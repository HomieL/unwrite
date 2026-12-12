"""Incident watch: flag contamination as it happens, while an incident is still open.

A repair plan cannot stop the application from reading data that is still wrong, for example
an attribute left for a human to decide. While the incident is open, the planner registers
every version that carries bad values (`HistoryStore.put_dirty`). Capture then checks each new
write's read set against that registry:

  * a write that read a registered version is flagged (CONTAMINATED if it wrote one of the
    wrong values it read, POSSIBLY_CONTAMINATED otherwise), and
  * its own version is registered in turn, so propagation is followed transitively.

The cost is one BatchGetItem per captured batch that contains reads.
"""

from __future__ import annotations

from decimal import Decimal
from typing import Any

from .history import HistoryStore
from .model import Change, data_attrs


def canon_s(v: Any) -> tuple[str, str]:
    """Canonical (type, string) form, matching what put_dirty stores."""
    if isinstance(v, Decimal):
        return ("n", str(v.normalize()))
    if isinstance(v, (dict, list, set)):
        return ("j", repr(v))
    return ("s", str(v))


def register(store: HistoryStore, plan_id: str, dirty: dict[str, set]) -> None:
    """Open (or refresh) the watch for a plan: `dirty` is Planner.dirty."""
    store.put_dirty(plan_id, dirty)


def check(store: HistoryStore, changes: list[Change]) -> list[dict[str, Any]]:
    reads = [r for c in changes for r in c.reads]
    if not reads:
        return []
    dirty = store.dirty_lookup(reads)
    if not dirty:
        return []
    alerts: list[dict[str, Any]] = []
    newly: dict[str, dict[str, set]] = {}
    for c in changes:
        if not c.write_id or (c.deploy or "").startswith("unwrite:"):
            continue
        hits = [r for r in c.reads if r in dirty]
        if not hits:
            continue
        new_d = data_attrs(c.new) or {}
        written = {canon_s(v) for k, v in new_d.items() if k not in c.key}
        for r in hits:
            plan, wrong = dirty[r]
            carried = written & {(t, str(v)) for t, v in wrong}
            alerts.append({"plan": plan, "ref": c.ref, "table": c.table, "key": c.key, "w": c.write_id,
                           "read": r, "ts": c.ts,
                           "kind": "CONTAMINATED" if carried else "POSSIBLY_CONTAMINATED"})
            newly.setdefault(plan, {})[c.write_id] = carried
    if alerts:
        store.put_alerts(alerts)
        for plan, d in newly.items():
            store.put_dirty(plan, d)
    return alerts
