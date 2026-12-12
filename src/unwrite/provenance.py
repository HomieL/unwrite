"""Write provenance for DynamoDB, as botocore event hooks on a low-level client.

Every write is stamped with a `_uw` map (write id, deploy, request, timestamp, the versions
the request read, and which attributes it changed relatively). Deletes, which cannot carry
a stamp, leave a receipt in the history table.

Usage:
    ddb = instrument(boto3.client("dynamodb"), receipts_table="unwrite-history")
    with request_context(deploy="v42"):
        ddb.update_item(...)
"""

from __future__ import annotations

import contextlib
import re
import time
import uuid
from contextvars import ContextVar
from dataclasses import dataclass, field
from typing import Any, Callable, Iterator

from .model import UW, from_ddb, item_ref, to_ddb

MAX_READS = 32
UW_NAME = "#__uw"
UW_VALUE = ":__uw"


@dataclass
class RequestContext:
    deploy: str
    request: str
    clock: Callable[[], int]
    new_id: Callable[[], str]
    reads: dict[str, None] = field(default_factory=dict)  # ordered set of write ids

    def stamp(self, relative: list[str] | None = None) -> dict[str, Any]:
        reads = list(self.reads)
        s: dict[str, Any] = {
            "w": self.new_id(),
            "d": self.deploy,
            "r": self.request,
            "t": self.clock(),
            "rs": reads[:MAX_READS],
        }
        if len(reads) > MAX_READS:
            s["ro"] = True
        if relative:
            s["rel"] = sorted(set(relative))
        return s


_current: ContextVar[RequestContext | None] = ContextVar("unwrite_ctx", default=None)


def _wall_ms() -> int:
    return int(time.time() * 1000)


def _uuid() -> str:
    return uuid.uuid4().hex


@contextlib.contextmanager
def request_context(
    deploy: str,
    request: str | None = None,
    clock: Callable[[], int] | None = None,
    new_id: Callable[[], str] | None = None,
) -> Iterator[RequestContext]:
    ctx = RequestContext(
        deploy=deploy,
        request=request or _uuid(),
        clock=clock or _wall_ms,
        new_id=new_id or _uuid,
    )
    token = _current.set(ctx)
    try:
        yield ctx
    finally:
        _current.reset(token)


def current() -> RequestContext | None:
    return _current.get()


# ---------------------------------------------------------------- update expressions

_CLAUSE = re.compile(r"\b(SET|REMOVE|ADD|DELETE)\b", re.IGNORECASE)


def _split_top_level(s: str) -> list[str]:
    parts, depth, buf = [], 0, []
    for ch in s:
        if ch == "(":
            depth += 1
        elif ch == ")":
            depth -= 1
        if ch == "," and depth == 0:
            parts.append("".join(buf))
            buf = []
        else:
            buf.append(ch)
    parts.append("".join(buf))
    return [p.strip() for p in parts if p.strip()]


def parse_update_expression(expr: str) -> dict[str, str]:
    """Split an UpdateExpression into its clauses: {'SET': '...', 'ADD': '...'}."""
    clauses: dict[str, str] = {}
    matches = list(_CLAUSE.finditer(expr))
    for i, m in enumerate(matches):
        end = matches[i + 1].start() if i + 1 < len(matches) else len(expr)
        clauses[m.group(1).upper()] = expr[m.end() : end].strip()
    return clauses


def _resolve(name: str, names: dict[str, str]) -> str:
    # top-level attribute of a path like "#a.b[0]"
    head = re.split(r"[.\[]", name.strip(), maxsplit=1)[0]
    return names.get(head, head)


def relative_attributes(expr: str, names: dict[str, str] | None) -> list[str]:
    """Attributes an update changes relative to their current value:
    `ADD x :n` and `SET x = x + :n` / `SET x = x - :n`."""
    names = names or {}
    clauses = parse_update_expression(expr)
    rel: list[str] = []
    for part in _split_top_level(clauses.get("ADD", "")):
        target = part.split()[0]
        rel.append(_resolve(target, names))
    for part in _split_top_level(clauses.get("SET", "")):
        if "=" not in part:
            continue
        lhs, rhs = (x.strip() for x in part.split("=", 1))
        m = re.fullmatch(r"(\S+)\s*[+-]\s*\S+", rhs)
        if m and _resolve(m.group(1), names) == _resolve(lhs, names):
            rel.append(_resolve(lhs, names))
    return rel


def inject_set(expr: str) -> str:
    """Add `#__uw = :__uw` to the SET clause, creating one if needed."""
    m = re.search(r"\bSET\b", expr, re.IGNORECASE)
    if m:
        return expr[: m.end()] + f" {UW_NAME} = {UW_VALUE}," + expr[m.end() :]
    return f"SET {UW_NAME} = {UW_VALUE} " + expr if expr.strip() else f"SET {UW_NAME} = {UW_VALUE}"


# ---------------------------------------------------------------------- the hooks


class Instrumentation:
    def __init__(self, client: Any, receipts_table: str | None, exclude_tables: set[str]):
        self.client = client
        self.receipts_table = receipts_table
        self.exclude = set(exclude_tables) | ({receipts_table} if receipts_table else set())
        self._pending_deletes: dict[int, tuple[str, dict[str, Any]]] = {}

    # ------------------------------------------------------------------ helpers
    def _ctx(self) -> RequestContext | None:
        return current()

    def _skip(self, table: str | None) -> bool:
        return table in self.exclude or self._ctx() is None

    def _stamp_update(self, params: dict[str, Any]) -> None:
        ctx = self._ctx()
        assert ctx is not None
        if "AttributeUpdates" in params:
            raise ValueError("unwrite: legacy AttributeUpdates is not supported; use UpdateExpression")
        expr = params.get("UpdateExpression", "")
        names = params.setdefault("ExpressionAttributeNames", {})
        rel = relative_attributes(expr, names)
        names[UW_NAME] = UW
        params.setdefault("ExpressionAttributeValues", {})[UW_VALUE] = to_ddb({"v": ctx.stamp(rel)})["v"]
        params["UpdateExpression"] = inject_set(expr)

    def _stamp_put(self, item: dict[str, Any]) -> None:
        ctx = self._ctx()
        assert ctx is not None
        item[UW] = to_ddb({"v": ctx.stamp()})["v"]

    def _write_receipt(self, table: str, key: dict[str, Any], deleted_w: str | None, how: str) -> None:
        ctx = self._ctx()
        if ctx is None or not self.receipts_table:
            return
        ref = item_ref(table, from_ddb(key))
        ts = ctx.clock()
        rid = ctx.new_id()
        rec: dict[str, Any] = {
            "pk": f"rc#{ref}",
            "sk": f"{ts:013d}#{rid}",
            "kind": "receipt",
            "ref": ref,
            "table": table,
            "key": from_ddb(key),
            "ts": ts,
            "d": ctx.deploy,
            "r": ctx.request,
            "how": how,
            "gpk": f"d#{ctx.deploy}",
            "gsk": f"{ts:013d}#{ref}#rc{rid}",
        }
        if deleted_w:
            rec["dw"] = deleted_w
        self.client.put_item(TableName=self.receipts_table, Item=to_ddb(rec))

    def _add_projection(self, params: dict[str, Any]) -> None:
        if "ProjectionExpression" in params:
            params["ProjectionExpression"] += f", {UW_NAME}"
            params.setdefault("ExpressionAttributeNames", {})[UW_NAME] = UW

    def _record_reads(self, items: list[dict[str, Any]]) -> None:
        ctx = self._ctx()
        if ctx is None:
            return
        for it in items:
            uw = it.get(UW, {}).get("M", {})
            w = uw.get("w", {}).get("S")
            if w:
                ctx.reads[w] = None

    # ------------------------------------------------------------- before hooks
    def before(self, params: dict[str, Any], model: Any, **_: Any) -> None:
        op = model.name
        if op == "PutItem" and not self._skip(params.get("TableName")):
            self._stamp_put(params["Item"])
        elif op == "UpdateItem" and not self._skip(params.get("TableName")):
            self._stamp_update(params)
        elif op == "DeleteItem" and not self._skip(params.get("TableName")):
            # exact attribution: learn which version we deleted
            params["ReturnValues"] = "ALL_OLD"
        elif op == "BatchWriteItem" and self._ctx() is not None:
            for table, reqs in params.get("RequestItems", {}).items():
                if table in self.exclude:
                    continue
                for r in reqs:
                    if "PutRequest" in r:
                        self._stamp_put(r["PutRequest"]["Item"])
                    elif "DeleteRequest" in r:
                        self._write_receipt(table, r["DeleteRequest"]["Key"], None, "batch")
        elif op == "TransactWriteItems" and self._ctx() is not None:
            for t in params.get("TransactItems", []):
                if "Put" in t and t["Put"]["TableName"] not in self.exclude:
                    self._stamp_put(t["Put"]["Item"])
                elif "Update" in t and t["Update"]["TableName"] not in self.exclude:
                    self._stamp_update(t["Update"])
                elif "Delete" in t and t["Delete"]["TableName"] not in self.exclude:
                    self._write_receipt(t["Delete"]["TableName"], t["Delete"]["Key"], None, "transact")
        elif op in ("GetItem", "Query", "Scan") and not self._skip(params.get("TableName")):
            self._add_projection(params)
        elif op == "BatchGetItem" and self._ctx() is not None:
            for table, spec in params.get("RequestItems", {}).items():
                if table not in self.exclude:
                    self._add_projection(spec)

    # -------------------------------------------------------------- after hooks
    def after(self, http_response: Any, parsed: dict[str, Any], model: Any, **_: Any) -> None:
        op = model.name
        if self._ctx() is None or parsed.get("Error"):
            return
        if op == "GetItem" and "Item" in parsed:
            self._record_reads([parsed["Item"]])
        elif op in ("Query", "Scan"):
            self._record_reads(parsed.get("Items", []))
        elif op == "BatchGetItem":
            for table, items in parsed.get("Responses", {}).items():
                if table not in self.exclude:
                    self._record_reads(items)
        elif op == "TransactGetItems":
            self._record_reads([r["Item"] for r in parsed.get("Responses", []) if "Item" in r])

    def provide_delete(self, params: dict[str, Any], **_: Any) -> None:
        pass


def instrument(client: Any, receipts_table: str | None = None, exclude_tables: set[str] | None = None) -> Any:
    """Register provenance hooks on a low-level DynamoDB client and return it."""
    inst = Instrumentation(client, receipts_table, exclude_tables or set())
    ev = client.meta.events
    ev.register("before-parameter-build.dynamodb", inst.before)
    ev.register("after-call.dynamodb", inst.after)

    # DeleteItem receipts need the request params and the response together.
    def _delete_after(http_response: Any, parsed: dict[str, Any], model: Any, context: dict, **_: Any) -> None:
        if model.name != "DeleteItem" or inst._ctx() is None or parsed.get("Error"):
            return
        pending = context.get("unwrite_delete")
        if not pending:
            return
        table, key = pending
        old = parsed.get("Attributes")
        if not old:
            return  # nothing was deleted
        deleted_w = old.get(UW, {}).get("M", {}).get("w", {}).get("S")
        inst._write_receipt(table, key, deleted_w, "exact" if deleted_w else "unversioned")

    def _delete_before(params: dict[str, Any], model: Any, context: dict, **_: Any) -> None:
        if model.name == "DeleteItem" and not inst._skip(params.get("TableName")):
            context["unwrite_delete"] = (params["TableName"], params["Key"])

    ev.register("before-parameter-build.dynamodb.DeleteItem", _delete_before)
    ev.register("after-call.dynamodb.DeleteItem", _delete_after)
    client._unwrite = inst  # noqa: SLF001  (handy for tests)
    return client
