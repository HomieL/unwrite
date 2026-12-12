"""Baselines, re-implemented from their documented semantics so they run in the same harness.

* pitr(t0): DynamoDB point-in-time restore of each table to t0. Every item ends at its
  state as of t0 (writes after t0 are gone). Applied unconditionally; on AWS this is a restore
  into a new table plus a cutover, which we only charge as "items rewritten".
* revert_export(t0, t1): AWS Bulk Executor `revert-export`. An incremental export of
  [t0, t1) yields one record per changed item with its OldImage at t0; revert swaps
  new_image <- old_image and writes with BatchWriteItem ("no condition support"), i.e.
  unconditionally, at whatever time the operator runs it.
  Source: awslabs/amazon-dynamodb-tools tools/bulk_executor/.../revert_export/__init__.py

For S3 objects both reduce to the usual versioning playbook: copy each object's version as of
t0 back over it (or delete it if it did not exist at t0), unconditionally. pitr covers every
object changed after t0; revert_export (here: revert to window start) every object changed in
[t0, t1).
"""

from __future__ import annotations

from typing import Any

from .history import HistoryStore
from .model import Action, Change, Plan, data_attrs, is_object_table


def _state_at(hist: list[Change], t: int) -> dict[str, Any] | None:
    before = [c for c in hist if c.ts < t]
    if before:
        last = before[-1]
        return data_attrs(last.new) if last.op != "REMOVE" else None
    return data_attrs(hist[0].old) if hist else None


def _current(hist: list[Change]) -> dict[str, Any] | None:
    last = hist[-1]
    return data_attrs(last.new) if last.op != "REMOVE" else None


def _same(hist: list[Change], a: dict[str, Any] | None, b: dict[str, Any] | None) -> bool:
    if is_object_table(hist[0].table):
        return (a or {}).get("content") == (b or {}).get("content")
    return a == b


def _write(hist: list[Change], target: dict[str, Any] | None, why: str) -> Action:
    c0 = hist[0]
    if target is None:
        return Action(kind="DELETE", table=c0.table, key=c0.key, ref=c0.ref, conditional=False, reason=why)
    if is_object_table(c0.table):
        return Action(kind="PUT", table=c0.table, key=c0.key, ref=c0.ref, conditional=False, reason=why,
                      source_version=target["version"], content=target["content"])
    return Action(kind="PUT", table=c0.table, key=c0.key, ref=c0.ref, item=target, conditional=False, reason=why)


def _restore_action(hist: list[Change], target: dict[str, Any] | None, why: str) -> Action | None:
    if _same(hist, target, _current(hist)):
        return None
    return _write(hist, target, why)


def _group(changes: list[Change], tables: set[str]) -> dict[str, list[Change]]:
    by: dict[str, list[Change]] = {}
    for c in changes:
        if not tables or c.table in tables:
            by.setdefault(c.ref, []).append(c)
    return by


def pitr(store: HistoryStore, t0: int, tables: set[str]) -> Plan:
    plan = Plan(plan_id="pitr", selector={"pitr_to": t0})
    groups = _group(store.all_changes(), tables)
    for ref, hist in sorted(groups.items()):
        act = _restore_action(hist, _state_at(hist, t0), "restore table to t0")
        if act:
            plan.actions.append(act)
    plan.stats = {"items_rewritten": sum(1 for h in groups.values() if _state_at(h, 10**18) is not None),
                  "actions": len(plan.actions)}
    return plan


def revert_export(store: HistoryStore, t0: int, t1: int, tables: set[str], contains: str | None = None) -> Plan:
    plan = Plan(plan_id="revert-export", selector={"window": [t0, t1]})
    groups = _group(store.all_changes(contains), tables)
    for ref, hist in sorted(groups.items()):
        if not any(t0 <= c.ts < t1 for c in hist):
            continue
        # One export record per item: OldImage as of t0. Revert writes it back regardless of
        # what happened since (the export's NewImage is never compared with the live item).
        target = _state_at(hist, t0)
        if is_object_table(hist[0].table) and _same(hist, target, _current(hist)):
            continue  # a copy of the same version changes nothing; skip it
        # revert-export rewrites the item even when that is a no-op on the data
        plan.actions.append(_write(hist, target, "revert to window start"))
    plan.stats = {"actions": len(plan.actions)}
    return plan
