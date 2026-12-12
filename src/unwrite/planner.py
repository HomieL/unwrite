"""Build a repair plan: replay each affected item's history without the bad changes.

Rules, per attribute, walking the item's changes from the first bad one:
  * bad change            -> skipped (its effect is removed)
  * good absolute write   -> sets the attribute
  * good relative write   -> rebased: corrected += (new - old)        e.g. stock -= 1
  * good write that read a bad version and touched an attribute a bad change touched
                          -> not trusted: DERIVED_CONFLICT (human decides)
  * item-level clash (bad delete, good re-create; bad create, good modify)
                          -> ITEM_CONFLICT
The resulting target is compared with the item's current state; the difference becomes one
version-guarded write. Lineage edges from the bad writes find CONTAMINATED items elsewhere.

S3 objects are items whose every write replaces the whole value: the replay keeps the content
of the last good write (or the version before the first bad one), a good write that read bad
data leaves the object for review (DERIVED_CONFLICT), and the repair is a server-side copy of
the target version guarded by the current ETag. Lineage is shared: a DynamoDB write that read a
bad object version, or an object built from a bad item, is found the same way.
"""

from __future__ import annotations

import hashlib
import threading
import uuid
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from decimal import Decimal
from typing import Any

from .history import HistoryStore
from .model import MISSING, Action, Change, Escalation, Plan, data_attrs, is_object_table, stamp_of

APPROX_WINDOW_MS = 2000


@dataclass
class Options:
    merge: bool = True  # attribute-level replay; False = escalate any item with later good writes
    lineage_depth: int = 2
    conditional: bool = True  # version-guarded writes (CAS)
    # Relaxed policy: a good write that read bad data and overwrote a bad attribute is trusted
    # when none of the wrong values it read appear in what it wrote (a fresh value, not a
    # derived one). Cuts human review, but a transformed derivation (lower-casing a bad title)
    # is then trusted silently. Off by default; measured as an ablation.
    trust_unrelated_overwrites: bool = False
    io_threads: int = 1  # parallel history reads; 1 keeps simulations deterministic
    approx_window_ms: int = APPROX_WINDOW_MS
    # CloudTrail and DynamoDB Streams both time-stamp to the second
    trail_window_ms: int = 2500


def ref_hash(ref: str) -> str:
    return hashlib.sha1(ref.encode()).hexdigest()[:12]


def _canon(v: Any) -> Any:
    if isinstance(v, Decimal):
        return ("n", v.normalize())
    if isinstance(v, (dict, list, set)):
        return ("j", repr(v))
    return ("s", v)


def _derived(new: dict[str, Any], attrs: set[str], wrong: set[Any]) -> bool:
    """Does any written value visibly carry a wrong value it read (equal, or containing it)?"""
    wrong_strs = [w[1] for w in wrong if w[0] == "s" and isinstance(w[1], str) and w[1]]
    for a in attrs:
        v = new.get(a, MISSING)
        if v is MISSING:
            continue
        if _canon(v) in wrong:
            return True
        if isinstance(v, str) and any(ws in v for ws in wrong_strs):
            return True
    return False


def _is_num(v: Any) -> bool:
    return isinstance(v, (int, Decimal)) and not isinstance(v, bool)


class Planner:
    def __init__(self, store: HistoryStore, selector: dict[str, Any], options: Options | None = None,
                 plan_id: str | None = None):
        self.store = store
        self.selector = selector
        self.opt = options or Options()
        self.plan_id = plan_id or uuid.uuid4().hex[:10]
        self.bad_ids: set[str] = set()
        self.bad_window: set[tuple[str, int]] = set()  # (ref, seq) when selecting by time window
        self.affected: set[str] = set()
        self.contaminated: dict[str, Escalation] = {}
        self.attribution: dict[str, int] = {"exact": 0, "approx": 0, "none": 0, "trail": 0, "trail_ambiguous": 0}
        self._lock = threading.Lock()
        self._select()

    def _map(self, fn, items):
        items = list(items)
        if self.opt.io_threads <= 1 or len(items) <= 1:
            return [fn(x) for x in items]
        with ThreadPoolExecutor(self.opt.io_threads) as pool:
            return list(pool.map(fn, items))

    # ------------------------------------------------------------- selection
    def _select(self) -> None:
        sel = self.selector
        if "deploy" in sel:
            for row in self.store.by_deploy(sel["deploy"]):
                self.affected.add(row["ref"])
                if row.get("kind") == "change" and row.get("w"):
                    self.bad_ids.add(row["w"])
        elif "principal" in sel:  # unstamped writes, attributed from CloudTrail (unwrite.trail)
            for row in self.store.by_principal(sel["principal"]):
                self.affected.add(row["ref"])
        elif "window" in sel:
            t0, t1 = sel["window"]
            tables = set(sel.get("tables") or [])
            for c in self.store.all_changes():
                if t0 <= c.ts < t1 and (not tables or c.table in tables):
                    self.affected.add(c.ref)
                    self.bad_window.add((c.ref, c.seq))
                    if c.write_id:
                        self.bad_ids.add(c.write_id)
        else:
            raise ValueError("selector needs 'deploy', 'principal' or 'window'")
        # versions that still carry bad effects -> the wrong values they carry
        self.dirty: dict[str, set[Any]] = {w: set() for w in self.bad_ids}

    def _walk_lineage(self) -> None:
        """Readers of dirty versions are contaminated; their writes are dirty in turn.

        A reader is CONTAMINATED (confirmed) when a value it wrote is one of the wrong values
        in the version it read (e.g. an order's unit_price of 0 copied from a bad price), and
        POSSIBLY_CONTAMINATED when it read a dirty version but wrote none of its wrong values
        (e.g. an order that read a product whose title was mangled). Both are escalated; the
        tiers let a human start with the confirmed list.
        """
        frontier = sorted(self.dirty)
        seen = set(frontier)
        for depth in range(1, self.opt.lineage_depth + 1):
            nxt: list[str] = []
            readers = self._map(self.store.readers_of, frontier)
            cand: list[tuple[str, dict]] = []
            for w, rows in zip(frontier, readers):
                for row in rows:
                    w2 = row["sk"]
                    if w2 in seen:
                        continue
                    seen.add(w2)
                    if row["ref"] not in self.affected:  # same-item effects are handled by the replay
                        cand.append((w, row))
            changes = self._map(lambda wr: self.store.get_change(wr[1]["ref"], int(wr[1]["seq"])), cand)
            for (w, row), ch in zip(cand, changes):
                wrong = self.dirty.get(w, set())
                w2, ref = row["sk"], row["ref"]
                written = {_canon(v) for k, v in (data_attrs(ch.new) or {}).items()
                           if k not in ch.key} if ch else set()
                carried = written & wrong
                self.dirty[w2] = carried
                nxt.append(w2)
                kind = "CONTAMINATED" if carried else "POSSIBLY_CONTAMINATED"
                prev = self.contaminated.get(ref)
                if prev is None or (prev.kind == "POSSIBLY_CONTAMINATED" and kind == "CONTAMINATED"):
                    self.contaminated[ref] = Escalation(
                        kind=kind, table=row["table"], key=row["key"], ref=ref, depth=depth,
                        detail=f"write {w2} read {w}" + (f" and copied {sorted(map(str, carried))}" if carried else ""))
            frontier = nxt

    # ------------------------------------------------------------- per item
    def _mark_by_trail(self, hist: list[Change]) -> list[bool]:
        """Join an item's changes with its CloudTrail records (see unwrite.trail).

        Stamped changes first consume the record of their own call, so an unstamped change can
        only be explained by a call that did not stamp. Objects join exactly on the request id;
        items by operation kind and time, nearest first, each record used once."""
        from .trail import kind_of

        recs = self.store.trail_records(hist[0].ref)
        used: set[str] = set()
        win = self.opt.trail_window_ms
        obj = is_object_table(hist[0].table)

        def candidates(c: Change) -> list[dict[str, Any]]:
            if obj:
                return [r for r in recs if r["sk"] not in used and r.get("req") and r["req"] == c.request]
            return [r for r in recs if r["sk"] not in used and r["op"] == kind_of(c.op)
                    and abs(int(r["ts"]) - c.ts) <= win]

        for c in hist:
            if c.write_id:
                own = min(candidates(c), key=lambda r: abs(int(r["ts"]) - c.ts), default=None)
                if own is not None:
                    used.add(own["sk"])
        flags: list[bool] = []
        for c in hist:
            if c.write_id:
                flags.append(False)  # stamped: its deploy is known
                continue
            cands = candidates(c)
            match = min(cands, key=lambda r: abs(int(r["ts"]) - c.ts), default=None)
            if match is None:
                c.attribution = "none"
                flags.append(False)
                continue
            used.add(match["sk"])
            c.attribution, c.principal = "trail", match["p"]
            bad = match["p"] == self.selector["principal"]
            if bad:
                with self._lock:
                    self.attribution["trail"] += 1
                    if len({r["p"] for r in cands}) > 1:
                        self.attribution["trail_ambiguous"] += 1
            flags.append(bad)
        return flags

    def _mark_bad(self, hist: list[Change]) -> list[bool]:
        """Decide which changes in an item's history are bad, attributing deletes."""
        if "principal" in self.selector:
            return self._mark_by_trail(hist)
        receipts = None
        flags: list[bool] = []
        used: set[str] = set()
        for c in hist:
            if self.bad_window:
                flags.append((c.ref, c.seq) in self.bad_window)
                continue
            if c.op != "REMOVE":
                flags.append(bool(c.write_id) and c.write_id in self.bad_ids)
                continue
            if receipts is None:
                receipts = self.store.receipts(c.ref)
            dw = c.deleted_write_id
            match = None
            if c.version:  # S3: the receipt names the delete marker this request created
                match = next((r for r in receipts if r.get("mv") == c.version and r["sk"] not in used), None)
                how = "exact"
            if match is None and dw:
                match = next((r for r in receipts if r.get("dw") == dw and r["sk"] not in used), None)
                how = "exact"
            if match is None:
                cands = [r for r in receipts if not r.get("dw") and r["sk"] not in used
                         and abs(int(r["ts"]) - c.ts) <= self.opt.approx_window_ms]
                match = min(cands, key=lambda r: abs(int(r["ts"]) - c.ts), default=None)
                how = "approx"
            if match is None:
                c.attribution = "none"
                flags.append(False)
                continue
            used.add(match["sk"])
            c.attribution = how
            c.deploy, c.request = match.get("d"), match.get("r")
            is_bad = "deploy" in self.selector and match.get("d") == self.selector["deploy"]
            if is_bad:
                with self._lock:
                    self.attribution[how] += 1
            flags.append(is_bad)
        return flags

    def plan_ref(self, ref: str) -> tuple[Action | None, Escalation | None]:
        hist = self.store.history(ref)
        if not hist:
            return None, None
        flags = self._mark_bad(hist)
        if not any(flags):
            return None, None
        b1 = flags.index(True)
        if is_object_table(hist[0].table):
            return self._plan_object(ref, hist, flags, b1)
        first = hist[b1]
        table, key = first.table, first.key
        last = hist[-1]
        current_full = last.new if last.op != "REMOVE" else None
        current = data_attrs(current_full)

        def esc(kind: str, detail: str) -> tuple[None, Escalation]:
            return None, Escalation(kind=kind, table=table, key=key, ref=ref, detail=detail)

        def bail(i: int, kind: str, detail: str) -> tuple[None, Escalation]:
            # The item goes to a human, but versions from here on still carry bad values
            # and must seed lineage, or its downstream contamination would go unreported.
            for c2 in hist[b1 + i:]:
                mark(c2)
            with self._lock:
                self.dirty.update(dirty)
            return esc(kind, detail)

        state: dict[str, Any] | None = dict(data_attrs(first.old) or {}) if first.old is not None else None
        bad_attrs: set[str] = set()
        # Attributes a human must decide: a good write read bad data and changed them. They are
        # left as they are; every other attribute is still repaired automatically.
        suspect: set[str] = set()
        notes: list[str] = []
        dirty: dict[str, set[Any]] = {}  # versions of this item that differ from the corrected ones

        def mark(c: Change) -> None:
            new_d = data_attrs(c.new)
            if not c.write_id or new_d is None:
                return
            cur = state or {}
            wrong = {_canon(v) for a, v in new_d.items()
                     if a not in key and (a in suspect or cur.get(a, MISSING) != v)}
            if wrong or new_d != state:
                dirty[c.write_id] = wrong

        for i, (c, bad) in enumerate(zip(hist[b1:], flags[b1:])):
            if bad:
                bad_attrs |= c.changed_attrs()
                mark(c)
                continue
            if not self.opt.merge:
                return bail(i, "ITEM_CONFLICT", f"good write {c.write_id} after the bad change (merge disabled)")
            if c.op == "REMOVE":
                state = None
                suspect.clear()
                continue
            if c.op == "INSERT":
                if state is not None and data_attrs(c.new) == state:
                    continue  # re-created exactly as it should be (e.g. by an earlier repair)
                if state is not None:
                    return bail(i, "ITEM_CONFLICT", f"item re-created by {c.write_id} after a bad delete")
                state = dict(data_attrs(c.new) or {})
                continue
            if state is None:
                return bail(i, "ITEM_CONFLICT", f"good write {c.write_id} modified an item the bad change created")
            diff = c.changed_attrs()
            old_d, new_d = data_attrs(c.old) or {}, data_attrs(c.new) or {}
            read_dirty = [r for r in c.reads if r in dirty or r in self.dirty]
            touched = diff & (bad_attrs | suspect)
            if touched and read_dirty:
                wrong: set[Any] = set()
                for r in read_dirty:
                    wrong |= dirty.get(r) or self.dirty.get(r) or set()
                if not (self.opt.trust_unrelated_overwrites and not _derived(new_d, touched, wrong)):
                    suspect |= touched
                    notes.append(f"{c.write_id} read bad data and changed {sorted(touched)}")
            for a in diff:
                nv, ov = new_d.get(a, MISSING), old_d.get(a, MISSING)
                if a in c.relative and _is_num(nv):
                    base = state.get(a, Decimal(0))
                    delta = nv - (ov if _is_num(ov) else Decimal(0))
                    state[a] = (base if _is_num(base) else Decimal(0)) + delta
                elif nv is MISSING:
                    state.pop(a, None)
                else:
                    state[a] = nv
                if not read_dirty:
                    suspect.discard(a)  # overwritten by a write that saw no bad data: settled
            mark(c)

        with self._lock:
            self.dirty.update(dirty)
        escalation = None
        if suspect:
            escalation = Escalation(kind="DERIVED_CONFLICT", table=table, key=key, ref=ref,
                                    detail=f"left for review: {sorted(suspect)}; " + "; ".join(notes[:3]))
        target = state
        if target is not None and current is not None:
            for a in suspect:  # keep what is there; a human decides
                if a in current:
                    target[a] = current[a]
                else:
                    target.pop(a, None)
        if target == current:
            return None, escalation
        expect = stamp_of(current_full).get("w") if current_full is not None else None
        if self.opt.conditional and current_full is not None and not expect:
            return esc("UNVERSIONED", "current version carries no write id; cannot guard the write")
        base = dict(kind="", table=table, key=key, ref=ref, expect=expect,
                    expect_absent=current_full is None, conditional=self.opt.conditional)
        if target is None:
            base.update(kind="DELETE", reason="bad change created this item")
            return Action(**base), escalation
        if current is None:
            base.update(kind="PUT", item=target, reason="bad change deleted this item")
            return Action(**base), escalation
        keys = set(key)
        set_attrs = {a: v for a, v in target.items() if a not in keys and current.get(a, MISSING) != v}
        remove = sorted(a for a in current if a not in keys and a not in target)
        base.update(kind="UPDATE", set_attrs=set_attrs, remove_attrs=remove,
                    reason=f"restore {sorted(set(set_attrs) | set(remove))}")
        return Action(**base), escalation

    def _plan_object(self, ref: str, hist: list[Change], flags: list[bool],
                     b1: int) -> tuple[Action | None, Escalation | None]:
        """Whole-value replay for an S3 object (see the module docstring)."""
        first = hist[b1]
        table, key = first.table, first.key

        def content(img: dict[str, Any] | None) -> dict[str, Any] | None:
            return None if img is None else {"content": img["content"], "version": img["version"],
                                             "etag": img["etag"]}

        state = content(first.old)
        dirty: dict[str, set[Any]] = {}
        suspect, notes = False, []
        for c, bad in zip(hist[b1:], flags[b1:]):
            if bad:
                cur = content(c.new)
                if c.write_id and (cur or {}).get("content") != (state or {}).get("content"):
                    dirty[c.write_id] = set()
                continue
            if not self.opt.merge:
                return None, Escalation(kind="ITEM_CONFLICT", table=table, key=key, ref=ref,
                                        detail=f"good write {c.write_id} after the bad change (merge disabled)")
            # A good write replaces the whole value. If it read bad data (this object's bad
            # version, or any other dirty version), its content may be derived from it.
            read_dirty = [r for r in c.reads if r in dirty or r in self.dirty]
            suspect = bool(read_dirty)
            if suspect:
                notes.append(f"{c.write_id} read bad data ({read_dirty[0]}) and rewrote the object")
                if c.write_id:
                    dirty[c.write_id] = set()
            state = None if c.op == "REMOVE" else content(c.new)
        with self._lock:
            self.dirty.update(dirty)
        if suspect:
            return None, Escalation(kind="DERIVED_CONFLICT", table=table, key=key, ref=ref,
                                    detail="left for review: object content; " + "; ".join(notes[-2:]))
        last = hist[-1]
        current = None if last.op == "REMOVE" else content(last.new)
        if (state or {}).get("content") == (current or {}).get("content"):
            return None, None
        base = dict(table=table, key=key, ref=ref, conditional=self.opt.conditional,
                    etag=current["etag"] if current else None, expect_absent=current is None)
        if state is None:
            return Action(kind="DELETE", reason="bad change created this object", **base), None
        return Action(kind="PUT", source_version=state["version"], content=state["content"],
                      reason="restore version " + state["version"], **base), None

    # ------------------------------------------------------------------ plan
    def compute(self) -> Plan:
        plan = Plan(plan_id=self.plan_id, selector=self.selector)
        refs = sorted(self.affected)
        for ref, (act, e) in zip(refs, self._map(self.plan_ref, refs)):
            if act:
                plan.actions.append(act)
            if e:
                plan.escalations.append(e)
        self._walk_lineage()
        plan.escalations.extend(e for _, e in sorted(self.contaminated.items()))
        kinds: dict[str, int] = {}
        for e in plan.escalations:
            kinds[e.kind] = kinds.get(e.kind, 0) + 1
        plan.stats = {
            "affected_items": len(self.affected),
            "bad_writes": len(self.bad_ids),
            "actions": len(plan.actions),
            "escalations": kinds,
            "delete_attribution": dict(self.attribution),
            "dirty_versions": len(self.dirty),
            "history_reads": self.store.reads,
        }
        return plan
