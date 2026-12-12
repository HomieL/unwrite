"""Single-table history store in DynamoDB.

Layout (pk / sk):
    h#<item ref>   / <seq:040d>        one captured change, per-item stream order
    w#<write id>   / 0                 where a write id landed (item ref + seq)
    rd#<write id>  / <reader write id> reverse lineage: a later write that read this version
    rc#<item ref>  / <ts>#<id>         delete receipt written by the provenance hook
    ct#<item ref>  / <ts>#<event>#<n>  CloudTrail attribution record (unwrite.trail)
Sparse GSI `by_deploy` (gpk = d#<deploy> | p#<principal>, gsk = <ts>#<ref>#...) indexes changes,
receipts and CloudTrail records.
All keys are deterministic, so re-processing a stream record is idempotent.
"""

from __future__ import annotations

import time
from typing import Any, Iterable, Iterator

from boto3.dynamodb.conditions import Key  # noqa: F401  (documented for callers)

from .model import Change, from_ddb, to_ddb

SEQ_WIDTH = 40


def create_history_table(ddb: Any, name: str) -> None:
    ddb.create_table(
        TableName=name,
        BillingMode="PAY_PER_REQUEST",
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}, {"AttributeName": "sk", "KeyType": "RANGE"}],
        AttributeDefinitions=[
            {"AttributeName": a, "AttributeType": "S"} for a in ("pk", "sk", "gpk", "gsk")
        ],
        GlobalSecondaryIndexes=[
            {
                "IndexName": "by_deploy",
                "KeySchema": [{"AttributeName": "gpk", "KeyType": "HASH"}, {"AttributeName": "gsk", "KeyType": "RANGE"}],
                "Projection": {"ProjectionType": "ALL"},
            }
        ],
    )


def _change_to_item(c: Change) -> dict[str, Any]:
    it: dict[str, Any] = {
        "pk": f"h#{c.ref}",
        "sk": f"{c.seq:0{SEQ_WIDTH}d}",
        "kind": "change",
        "ref": c.ref,
        "table": c.table,
        "key": c.key,
        "seq": str(c.seq),
        "ts": c.ts,
        "op": c.op,
        "rs": c.reads,
        "rel": c.relative,
    }
    if c.old is not None:
        it["old"] = c.old
    if c.new is not None:
        it["new"] = c.new
    if c.reads_overflow:
        it["ro"] = True
    if c.version:
        it["ver"] = c.version
    if c.write_id:
        it["w"] = c.write_id
    if c.request:
        it["r"] = c.request
    if c.deploy:
        it["d"] = c.deploy
        it["gpk"] = f"d#{c.deploy}"
        it["gsk"] = f"{c.ts:013d}#{c.ref}#{c.seq:0{SEQ_WIDTH}d}"
    return it


def _item_to_change(it: dict[str, Any]) -> Change:
    return Change(
        table=it["table"],
        key=it["key"],
        ref=it["ref"],
        seq=int(it["seq"]),
        ts=int(it["ts"]),
        op=it["op"],
        old=it.get("old"),
        new=it.get("new"),
        write_id=it.get("w"),
        deploy=it.get("d"),
        request=it.get("r"),
        reads=list(it.get("rs", [])),
        reads_overflow=bool(it.get("ro", False)),
        relative=list(it.get("rel", [])),
        version=it.get("ver"),
    )


class HistoryStore:
    def __init__(self, ddb: Any, table: str):
        self.ddb = ddb
        self.table = table
        self.reads = 0  # request counter, for cost accounting
        self.writes = 0

    # ------------------------------------------------------------------ writes
    def put_changes(self, changes: Iterable[Change]) -> None:
        items: list[dict[str, Any]] = []
        now = int(time.time() * 1000)
        for c in changes:
            it = _change_to_item(c)
            it["cap"] = now  # wall-clock capture time; capture lag = cap - ts for stamped writes
            items.append(it)
            if c.write_id:
                items.append({"pk": f"w#{c.write_id}", "sk": "0", "ref": c.ref, "seq": str(c.seq)})
                for r in c.reads:
                    items.append(
                        {"pk": f"rd#{r}", "sk": c.write_id, "ref": c.ref, "seq": str(c.seq),
                         "table": c.table, "key": c.key, "d": c.deploy or ""}
                    )
        self._batch_put(items)

    def _batch_put(self, items: list[dict[str, Any]]) -> None:
        # de-duplicate by key within a batch (BatchWriteItem rejects duplicates)
        uniq = {(i["pk"], i["sk"]): i for i in items}
        rows = list(uniq.values())
        for i in range(0, len(rows), 25):
            req = {self.table: [{"PutRequest": {"Item": to_ddb(r)}} for r in rows[i : i + 25]]}
            while req:
                self.writes += 1
                resp = self.ddb.batch_write_item(RequestItems=req)
                req = resp.get("UnprocessedItems") or {}

    # ------------------------------------------------- incident watch (open incidents)
    def put_dirty(self, plan_id: str, dirty: dict[str, set]) -> None:
        """Register versions that carry bad values, so capture can flag new readers live."""
        self._batch_put([{"pk": f"dv#{w}", "sk": "0", "plan": plan_id,
                          "wrong": [[t, str(v)] for t, v in sorted(vals, key=str)]}
                         for w, vals in dirty.items()])

    def dirty_lookup(self, ids: list[str]) -> dict[str, tuple[str, set]]:
        out: dict[str, tuple[str, set]] = {}
        uniq = sorted(set(ids))
        for i in range(0, len(uniq), 100):
            keys = [{"pk": {"S": f"dv#{w}"}, "sk": {"S": "0"}} for w in uniq[i:i + 100]]
            req: dict[str, Any] = {self.table: {"Keys": keys, "ConsistentRead": True}}
            while req:
                self.reads += 1
                r = self.ddb.batch_get_item(RequestItems=req)
                for it in r["Responses"].get(self.table, []):
                    d = from_ddb(it)
                    out[d["pk"][3:]] = (d["plan"], {(t, v) for t, v in d.get("wrong", [])})
                req = r.get("UnprocessedKeys") or {}
        return out

    def put_alerts(self, alerts: list[dict[str, Any]]) -> None:
        self._batch_put([{"pk": f"ct#{a['plan']}", "sk": a["ref"], **a} for a in alerts])

    def alerts(self, plan_id: str) -> list[dict[str, Any]]:
        return list(self._query(KeyConditionExpression="pk = :p",
                                ExpressionAttributeValues={":p": {"S": f"ct#{plan_id}"}}))

    # ------------------------------------------------------------------- reads
    def _query(self, **kw: Any) -> Iterator[dict[str, Any]]:
        kw.setdefault("TableName", self.table)
        while True:
            self.reads += 1
            resp = self.ddb.query(**kw)
            for it in resp.get("Items", []):
                yield from_ddb(it)  # type: ignore[misc]
            lek = resp.get("LastEvaluatedKey")
            if not lek:
                return
            kw["ExclusiveStartKey"] = lek

    def history(self, ref: str) -> list[Change]:
        rows = self._query(
            KeyConditionExpression="pk = :p", ExpressionAttributeValues={":p": {"S": f"h#{ref}"}},
            ConsistentRead=True,
        )
        return [_item_to_change(r) for r in rows]

    def get_change(self, ref: str, seq: int) -> Change | None:
        self.reads += 1
        r = self.ddb.get_item(TableName=self.table, ConsistentRead=True,
                              Key={"pk": {"S": f"h#{ref}"}, "sk": {"S": f"{seq:0{SEQ_WIDTH}d}"}})
        it = from_ddb(r.get("Item"))
        return _item_to_change(it) if it else None

    def by_deploy(self, deploy: str) -> list[dict[str, Any]]:
        return list(
            self._query(
                IndexName="by_deploy",
                KeyConditionExpression="gpk = :g",
                ExpressionAttributeValues={":g": {"S": f"d#{deploy}"}},
            )
        )

    def by_principal(self, principal: str) -> list[dict[str, Any]]:
        return list(self._query(IndexName="by_deploy", KeyConditionExpression="gpk = :g",
                                ExpressionAttributeValues={":g": {"S": f"p#{principal}"}}))

    def trail_records(self, ref: str) -> list[dict[str, Any]]:
        return list(self._query(KeyConditionExpression="pk = :p", ConsistentRead=True,
                                ExpressionAttributeValues={":p": {"S": f"ct#{ref}"}}))

    def receipts(self, ref: str) -> list[dict[str, Any]]:
        return list(
            self._query(
                KeyConditionExpression="pk = :p",
                ExpressionAttributeValues={":p": {"S": f"rc#{ref}"}},
                ConsistentRead=True,
            )
        )

    def readers_of(self, write_id: str) -> list[dict[str, Any]]:
        return list(
            self._query(
                KeyConditionExpression="pk = :p",
                ExpressionAttributeValues={":p": {"S": f"rd#{write_id}"}},
                ConsistentRead=True,
            )
        )

    def all_changes(self, contains: str | None = None) -> list[Change]:
        """Full scan; used only by the window-based baselines and selectors. `contains` keeps
        only items whose ref contains it (the evaluation's per-run prefix)."""
        out: list[Change] = []
        kw: dict[str, Any] = {
            "TableName": self.table,
            "FilterExpression": "kind = :k",
            "ExpressionAttributeValues": {":k": {"S": "change"}},
            "ConsistentRead": True,
        }
        if contains:
            kw["FilterExpression"] += " AND contains(#ref, :c)"
            kw["ExpressionAttributeNames"] = {"#ref": "ref"}
            kw["ExpressionAttributeValues"][":c"] = {"S": contains}
        while True:
            self.reads += 1
            resp = self.ddb.scan(**kw)
            out.extend(_item_to_change(from_ddb(i)) for i in resp.get("Items", []))  # type: ignore[arg-type]
            if not resp.get("LastEvaluatedKey"):
                break
            kw["ExclusiveStartKey"] = resp["LastEvaluatedKey"]
        out.sort(key=lambda c: (c.ref, c.seq))
        return out
