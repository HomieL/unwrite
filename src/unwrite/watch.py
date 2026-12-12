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
from .model import Change, data_attrs, stamp_of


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
    """Flag writes that read a registered version, and keep the registry current.

    Two ways a version becomes dirty after the plan was made:
      * a write *read* a dirty version (lineage): the reader is flagged and registered;
      * a write *replaced* a dirty version of the same item but carried its wrong values
        forward, e.g. a blind `SET price` on an item whose title is still awaiting review
        (succession): the new version is registered, no alert (the item is already known).
    Changes are processed in stream order, so chains inside one batch are followed.
    """
    olds = [stamp_of(c.old).get("w") for c in changes if c.old]
    ids = [r for c in changes for r in c.reads] + [w for w in olds if w]
    if not ids:
        return []
    known = store.dirty_lookup(ids)
    if not known:
        return []
    alerts: list[dict[str, Any]] = []
    newly: dict[str, dict[str, set]] = {}

    def add(plan: str, w: str, vals: set) -> None:
        newly.setdefault(plan, {})[w] = vals
        known[w] = (plan, vals)

    for c in changes:
        if not c.write_id or (c.deploy or "").startswith("unwrite:"):
            continue  # repair writes reset an item; they are not contamination
        new_d = data_attrs(c.new) or {}
        written = {canon_s(v) for k, v in new_d.items() if k not in c.key}
        old_w = stamp_of(c.old).get("w") if c.old else None
        if old_w in known:  # succession on the same item
            plan, wrong = known[old_w]
            wrong_s = {(t, str(v)) for t, v in wrong}
            old_d = data_attrs(c.old) or {}
            wrong_attrs = {a for a, v in old_d.items() if a not in c.key and canon_s(v) in wrong_s}
            read_dirty = any(r in known for r in c.reads)
            # A wrong attribute stays wrong if this write left it alone, or rewrote it after
            # reading the dirty version (a derived value such as "MUG" -> "MUG (sale)").
            # Only a write that saw no bad data settles it.
            carried = {canon_s(new_d[a]) for a in wrong_attrs
                       if a in new_d and (new_d[a] == old_d[a] or read_dirty)}
            if carried or (not wrong_s and set(new_d) <= set(old_d)):
                add(plan, c.write_id, carried)
        for r in c.reads:
            if r not in known or r == old_w:
                continue
            plan, wrong = known[r]
            carried = written & {(t, str(v)) for t, v in wrong}
            alerts.append({"plan": plan, "ref": c.ref, "table": c.table, "key": c.key, "w": c.write_id,
                           "read": r, "ts": c.ts,
                           "kind": "CONTAMINATED" if carried else "POSSIBLY_CONTAMINATED"})
            if c.write_id not in known:
                add(plan, c.write_id, carried)
    if alerts:
        store.put_alerts(alerts)
    for plan, d in newly.items():
        store.put_dirty(plan, d)
    return alerts
