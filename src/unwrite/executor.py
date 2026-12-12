"""Execute a plan with version-guarded writes.

Each action is a compare-and-set on `_uw.w`. When the guard fails (a write landed after the
plan was computed), the item is re-planned from fresh history and retried; after
`max_attempts` it becomes a LATE_CONFLICT escalation. Repair writes carry their own stamp
(`d = unwrite:<plan>`), so a repair is itself revertible.
"""

from __future__ import annotations

import time
from dataclasses import dataclass, field
from typing import Any, Callable

from .model import UW, Action, Escalation, Plan, from_ddb, stamp_of, to_ddb
from .planner import ref_hash

THROTTLE_CODES = {"ProvisionedThroughputExceededException", "ThrottlingException", "RequestLimitExceeded"}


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
    ):
        self.ddb = ddb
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

    def _send(self, act: Action, attempt: int) -> None:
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
        while True:
            if self.limiter:
                self.limiter.acquire()
            try:
                self.report.writes += 1
                fn(**kw)
                if self.limiter:
                    self.limiter.success()
                break
            except self.ddb.exceptions.ClientError as e:  # pragma: no cover - real AWS only
                if e.response["Error"]["Code"] in THROTTLE_CODES and self.limiter:
                    self.report.throttles += 1
                    self.limiter.throttled()
                    continue
                raise
        if act.kind == "DELETE" and self.receipts_table:
            self._receipt(act, stamp)

    def _receipt(self, act: Action, stamp: dict[str, Any]) -> None:
        ts = stamp["t"]
        rec = {"pk": f"rc#{act.ref}", "sk": f"{ts:013d}#{stamp['w']}", "kind": "receipt", "ref": act.ref,
               "table": act.table, "key": act.key, "ts": ts, "d": stamp["d"], "r": stamp["r"],
               "how": "exact", "gpk": f"d#{stamp['d']}", "gsk": f"{ts:013d}#{act.ref}#rc"}
        if act.expect:
            rec["dw"] = act.expect
        self.ddb.put_item(TableName=self.receipts_table, Item=to_ddb(rec))

    def _current(self, act: Action) -> dict[str, Any] | None:
        self.report.reads += 1
        r = self.ddb.get_item(TableName=act.table, Key=to_ddb(act.key), ConsistentRead=True)
        return from_ddb(r.get("Item"))

    def apply(self, act: Action) -> None:
        attempt = 0
        while True:
            try:
                self._send(act, attempt)
                self.report.applied += 1
                return
            except self.ddb.exceptions.ConditionalCheckFailedException:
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
                    return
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
