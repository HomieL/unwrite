"""Execute a plan with version-guarded writes.

Each DynamoDB action is a compare-and-set on `_uw.w`; each S3 action is a server-side copy of
the target version (or a delete) guarded by the object's current ETag (`If-Match`, or
`If-None-Match: *` when the object must not exist). When the guard fails (a write landed after
the plan was computed), the item is re-planned from fresh history and retried; after
`max_attempts` it becomes a LATE_CONFLICT escalation. Repair writes carry their own stamp
(`d = unwrite:<plan>`), so a repair is itself revertible.
"""

from __future__ import annotations

import time
from dataclasses import dataclass, field
from typing import Any, Callable

from .model import UW, Action, Escalation, Plan, bucket_of, from_ddb, is_object_table, stamp_of, to_ddb
from .planner import ref_hash
from .provenance import S3_META, decode_stamp, encode_stamp

THROTTLE_CODES = {"ProvisionedThroughputExceededException", "ThrottlingException", "RequestLimitExceeded",
                  "SlowDown", "503"}
S3_GUARD_CODES = {"PreconditionFailed", "412", "ConditionalRequestConflict", "409"}
_COPY_HEADERS = ("ContentType", "ContentEncoding", "ContentLanguage", "ContentDisposition", "CacheControl")


class AIMD:
    """Additive-increase / multiplicative-decrease rate limiter (requests per second)."""

    def __init__(self, start: float = 50, floor: float = 1, ceiling: float = 2000, step: float = 5):
        self.rate, self.floor, self.ceiling, self.step = start, floor, ceiling, step
        self._next = 0.0

    def acquire(self) -> None:
        now = time.monotonic()
        if now < self._next:
            time.sleep(self._next - now)
        self._next = max(now, self._next) + 1.0 / self.rate

    def success(self) -> None:
        self.rate = min(self.ceiling, self.rate + self.step / self.rate)

    def throttled(self) -> None:
        self.rate = max(self.floor, self.rate / 2)


@dataclass
class Report:
    applied: int = 0
    already_applied: int = 0
    skipped_now_correct: int = 0
    replanned: int = 0
    writes: int = 0
    reads: int = 0
    throttles: int = 0
    escalations: list[Escalation] = field(default_factory=list)


class Executor:
    def __init__(
        self,
        ddb: Any,
        plan_id: str,
        clock: Callable[[], int] | None = None,
        replan: Callable[[str], tuple[Action | None, Escalation | None]] | None = None,
        between: Callable[[], None] | None = None,
        max_attempts: int = 3,
        limiter: AIMD | None = None,
        receipts_table: str | None = None,
        s3: Any | None = None,
    ):
        self.ddb = ddb
        self.s3 = s3
        self.plan_id = plan_id
        self.clock = clock or (lambda: int(time.time() * 1000))
        self.replan = replan
        self.between = between
        self.max_attempts = max_attempts
        self.limiter = limiter
        self.receipts_table = receipts_table
        self.report = Report()

    def _stamp(self, act: Action, attempt: int) -> dict[str, Any]:
        return {"w": f"uw:{self.plan_id}:{ref_hash(act.ref)}:{attempt}", "d": f"unwrite:{self.plan_id}",
                "r": self.plan_id, "t": self.clock(), "rs": []}

    def _mine(self, image: dict[str, Any] | None, act: Action) -> bool:
        return str(stamp_of(image).get("w", "")).startswith(f"uw:{self.plan_id}:{ref_hash(act.ref)}:")

    def _call(self, fn: Callable[..., Any], kw: dict[str, Any]) -> Any:
        while True:
            if self.limiter:
                self.limiter.acquire()
            try:
                self.report.writes += 1
                out = fn(**kw)
                if self.limiter:
                    self.limiter.success()
                return out
            except Exception as e:  # pragma: no cover - real AWS only
                code = getattr(e, "response", {}).get("Error", {}).get("Code")
                if code in THROTTLE_CODES and self.limiter:
                    self.report.throttles += 1
                    self.limiter.throttled()
                    continue
                raise

    def _send_object(self, act: Action, attempt: int) -> None:
        assert self.s3 is not None, "an S3 client is needed for object actions"
        bucket, key = bucket_of(act.table), act.key["key"]
        stamp = self._stamp(act, attempt)
        if act.kind == "DELETE":
            kw: dict[str, Any] = {"Bucket": bucket, "Key": key}
            if act.conditional and act.etag:
                kw["IfMatch"] = act.etag
            r = self._call(self.s3.delete_object, kw)
            if self.receipts_table:
                self._receipt(act, stamp, mv=r.get("VersionId") if r.get("DeleteMarker") else None)
            return
        src = {"Bucket": bucket, "Key": key, "VersionId": act.source_version}
        self.report.reads += 1
        h = self.s3.head_object(**src)
        meta = {k: v for k, v in h.get("Metadata", {}).items() if k != S3_META}
        meta[S3_META] = encode_stamp({**stamp, "cv": act.content or act.source_version})
        kw = {"Bucket": bucket, "Key": key, "CopySource": src, "MetadataDirective": "REPLACE", "Metadata": meta,
              **{k: h[k] for k in _COPY_HEADERS if h.get(k)}}
        if act.conditional:
            if act.expect_absent:
                kw["IfNoneMatch"] = "*"
            elif act.etag:
                kw["IfMatch"] = act.etag
        self._call(self.s3.copy_object, kw)

    def _send(self, act: Action, attempt: int) -> None:
        if is_object_table(act.table):
            return self._send_object(act, attempt)
        stamp = self._stamp(act, attempt)
        key = to_ddb(act.key)
        names: dict[str, str] = {}
        values: dict[str, Any] = {}
        cond = None
        if act.conditional:
            if act.expect_absent:
                k0 = next(iter(act.key))
                names["#k0"] = k0
                cond = "attribute_not_exists(#k0)"
            elif act.expect:
                names.update({"#uw": UW, "#w": "w"})
                values[":exp"] = {"S": act.expect}
                cond = "#uw.#w = :exp"
        kw: dict[str, Any] = {"TableName": act.table}
        if act.kind == "PUT":
            item = dict(act.item or {})
            item[UW] = stamp
            kw["Item"] = to_ddb(item)
            fn = self.ddb.put_item
        elif act.kind == "DELETE":
            kw["Key"] = key
            fn = self.ddb.delete_item
        else:
            sets, removes = [], []
            for i, (a, v) in enumerate(sorted(act.set_attrs.items())):
                names[f"#s{i}"] = a
                values[f":s{i}"] = to_ddb({"v": v})["v"]
                sets.append(f"#s{i} = :s{i}")
            names["#uw"] = UW
            values[":stamp"] = to_ddb({"v": stamp})["v"]
            sets.append("#uw = :stamp")
            for i, a in enumerate(act.remove_attrs):
                names[f"#r{i}"] = a
                removes.append(f"#r{i}")
            expr = "SET " + ", ".join(sets) + (" REMOVE " + ", ".join(removes) if removes else "")
            kw.update(Key=key, UpdateExpression=expr)
            fn = self.ddb.update_item
        if cond:
            kw["ConditionExpression"] = cond
        if names:
            kw["ExpressionAttributeNames"] = names
        if values:
            kw["ExpressionAttributeValues"] = values
        self._call(fn, kw)
        if act.kind == "DELETE" and self.receipts_table:
            self._receipt(act, stamp)

    def _receipt(self, act: Action, stamp: dict[str, Any], mv: str | None = None) -> None:
        ts = stamp["t"]
        rec = {"pk": f"rc#{act.ref}", "sk": f"{ts:013d}#{stamp['w']}", "kind": "receipt", "ref": act.ref,
               "table": act.table, "key": act.key, "ts": ts, "d": stamp["d"], "r": stamp["r"],
               "how": "exact", "gpk": f"d#{stamp['d']}", "gsk": f"{ts:013d}#{act.ref}#rc"}
        if act.expect:
            rec["dw"] = act.expect
        if mv:
            rec["mv"] = mv
        self.ddb.put_item(TableName=self.receipts_table, Item=to_ddb(rec))

    def _current(self, act: Action) -> dict[str, Any] | None:
        self.report.reads += 1
        if is_object_table(act.table):
            try:
                h = self.s3.head_object(Bucket=bucket_of(act.table), Key=act.key["key"])
            except self.s3.exceptions.ClientError as e:
                if e.response["Error"]["Code"] in ("404", "405", "NoSuchKey"):
                    return None
                raise
            return {UW: decode_stamp(h.get("Metadata"))}
        r = self.ddb.get_item(TableName=act.table, Key=to_ddb(act.key), ConsistentRead=True)
        return from_ddb(r.get("Item"))

    def _guard_failed(self, act: Action, e: Exception) -> bool:
        if is_object_table(act.table):
            return getattr(e, "response", {}).get("Error", {}).get("Code") in S3_GUARD_CODES
        return isinstance(e, self.ddb.exceptions.ConditionalCheckFailedException)

    def apply(self, act: Action) -> None:
        attempt = 0
        while True:
            try:
                self._send(act, attempt)
                self.report.applied += 1
                return
            except Exception as e:
                if not self._guard_failed(act, e):
                    raise
                cur = self._current(act)
                if self._mine(cur, act) or (act.kind == "DELETE" and cur is None and attempt > 0):
                    self.report.already_applied += 1
                    return
                attempt += 1
                if self.replan is None or attempt >= self.max_attempts:
                    self.report.escalations.append(Escalation(
                        kind="LATE_CONFLICT", table=act.table, key=act.key, ref=act.ref,
                        detail=f"version moved {attempt} time(s) during repair"))
                    return
                self.report.replanned += 1
                new_act, esc = self.replan(act.ref)
                if esc:
                    self.report.escalations.append(esc)
                if new_act is None:
                    self.report.skipped_now_correct += 1
                    return
                act = new_act

    def run(self, plan: Plan) -> Report:
        for act in plan.actions:
            if self.between:
                self.between()
            self.apply(act)
        return self.report
