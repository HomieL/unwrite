"""Run incident scenarios against every repair method and score them against the oracle.

    uv run python -m eval.run --seeds 3 --out results/sim
"""

from __future__ import annotations

import argparse
import json
import random
import time
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any

from unwrite import baselines
from unwrite.executor import Executor
from unwrite.model import Escalation, item_ref
from unwrite.planner import Options, Planner
from unwrite.watch import register

from .shop import Shop
from .world import World

DEPLOYS = {"S1": "v42", "S2": "script:cleanup-1211", "S3": "migration-0007", "S4": "release-v43"}
METHODS = ["none", "pitr", "revert-export", "unwrite", "unwrite-window", "unwrite-nocas", "unwrite-nomerge",
           "unwrite-trust"]


@dataclass
class Params:
    scenario: str = "S1"
    seed: int = 0
    tenants: int = 8
    per_tenant: int = 25
    warm: int = 150
    window: int = 250
    post: int = 150
    repair_live: int = 150
    live_per_action: int = 1
    lag_ops: int = 20
    overlap: float = 0.5
    bad_rate: float = 0.3
    watch: bool = True


@dataclass
class Traffic:
    shop: Shop
    tenants: list[str]
    per_tenant: int
    overlap: float
    active: set[str] = field(default_factory=set)
    hot: list[tuple[str, str]] = field(default_factory=list)  # items the bad change touched
    oid: int = 0
    objects: bool = False  # S3 traffic too (S4)
    media_n: int = 0

    def pick(self, rnd: random.Random) -> tuple[str, str]:
        hot = [h for h in self.hot if h[0] in self.active]
        if hot and rnd.random() < self.overlap:
            return rnd.choice(hot)
        t = rnd.choice(sorted(self.active))
        return t, f"sku{rnd.randrange(self.per_tenant):03d}"

    def good_op(self, rnd: random.Random) -> None:
        t, sku = self.pick(rnd)
        if self.objects and rnd.random() < 0.4:
            r = rnd.random()
            if r < 0.4:
                self.media_n += 1
                self.shop.upload_media(t, sku, self.media_n)
            elif r < 0.8:
                self.shop.publish_listing(t, sku)
            else:
                self.shop.watermark(t, sku)
            return
        r = rnd.random()
        if r < 0.50:
            self.oid += 1
            self.shop.place_order(t, sku, rnd.randint(1, 3), f"o{self.oid:06d}-{rnd.randrange(10**6)}")
        elif r < 0.63:
            self.shop.set_price(t, sku, rnd.randint(5, 200))
        elif r < 0.78:
            mode = rnd.choice(["set", "append", "transform"])
            self.shop.edit_title(t, sku, "(sale)" if mode == "append" else f"New title {rnd.randrange(1000)}", mode)
        elif r < 0.90:
            self.shop.restock(t, sku, rnd.randint(1, 20))
        else:
            self.shop.index_product(t, sku)


def score(world: World, shop: Shop, escalations: list[Escalation]) -> dict[str, Any]:
    escalated = {e.ref for e in escalations}
    contaminated_flagged = {e.ref for e in escalations if e.kind == "CONTAMINATED"}
    act_now = {e.ref for e in escalations if e.kind != "POSSIBLY_CONTAMINATED"}
    watch = escalated - act_now
    final = {}
    for table in world.tables.values():
        for it in world.scan(table):
            final[item_ref(table, {"pk": it["pk"], "sk": it["sk"]})] = it
    for key, body in world.objects().items():
        final[item_ref(world.object_table, {"key": key})] = {"body": body}
    oracle = shop.oracle_state()
    refs = final.keys() | oracle.keys()
    mismatched = {r for r in refs if final.get(r) != oracle.get(r)}
    silent = mismatched - escalated
    cls = {"residual_bad": 0, "lost_good": 0, "derived_unflagged": 0}
    for r in silent:
        if r in shop.truth_contaminated:
            cls["derived_unflagged"] += 1
            continue
        fin, ora = final.get(r), oracle.get(r)
        residual = False
        if r in shop.bad_refs:
            if fin is None and (r, "*deleted*") in shop.bad_values:
                residual = True
            elif fin is not None and ora is not None:
                for a in fin.keys() | ora.keys():
                    if fin.get(a) != ora.get(a) and (r, a) in shop.bad_values and fin.get(a) in shop.bad_values[(r, a)]:
                        residual = True
        cls["residual_bad" if residual else "lost_good"] += 1
    truth = shop.truth_contaminated
    hit = len(contaminated_flagged & truth)
    hit_any = len(escalated & truth)
    return {
        "items": len(refs),
        "wrong_items": len(mismatched),
        "silent_errors": len(silent),
        **cls,
        "escalated": len(escalated),
        "escalated_justified": len(escalated & mismatched),
        "act_now": len(act_now),
        "act_now_justified": len(act_now & mismatched),
        "watchlist": len(watch),
        "watchlist_justified": len(watch & mismatched),
        "contaminated_truth": len(truth),
        "contaminated_flagged": len(contaminated_flagged),
        "contaminated_recall": round(hit / len(truth), 3) if truth else None,
        "contaminated_precision": round(hit / len(contaminated_flagged), 3) if contaminated_flagged else None,
        "contaminated_recall_any_tier": round(hit_any / len(truth), 3) if truth else None,
        "failed_app_ops": shop.failed_ops,
    }


def run_one(method: str, p: Params) -> dict[str, Any]:
    started = time.time()
    rnd = random.Random(p.seed)
    world = World(lag_ops=p.lag_ops)
    try:
        shop = Shop(world)
        tenants = [f"t{i:02d}" for i in range(p.tenants)]
        shop.seed(tenants, p.per_tenant, ["C1", "C2", "C3", "C4"], rnd)
        if p.scenario == "S4":
            shop.seed_objects(tenants, p.per_tenant)
        tr = Traffic(shop, tenants, p.per_tenant, p.overlap, active=set(tenants), objects=p.scenario == "S4")
        for _ in range(p.warm):
            tr.good_op(rnd)

        deploy = DEPLOYS[p.scenario]
        t0 = world.clock()
        if p.scenario == "S1":
            targets = [(t, f"sku{i:03d}") for t in tenants for i in range(p.per_tenant) if i % 4 == 0]
            for _ in range(p.window):
                if rnd.random() < p.bad_rate:
                    t, sku = rnd.choice(targets)
                    shop.bad_reprice(t, sku, deploy)
                    if (t, sku) not in tr.hot:
                        tr.hot.append((t, sku))
                else:
                    tr.good_op(rnd)
        elif p.scenario == "S2":
            wrong = tenants[:2]
            tr.hot = [(t, f"sku{i:03d}") for t in wrong for i in range(p.per_tenant)]
            shop.bad_cleanup(wrong, deploy)
            tr.active -= set(wrong)  # those customers are down, as in a real outage
            for _ in range(p.window):
                tr.good_op(rnd)
        elif p.scenario == "S3":
            targets = [(t, f"sku{i:03d}") for t in tenants[2:4] for i in range(p.per_tenant)]
            for _ in range(p.window):
                if rnd.random() < p.bad_rate:
                    t, sku = rnd.choice(targets)
                    shop.bad_migrate(t, sku, deploy)
                    if (t, sku) not in tr.hot:
                        tr.hot.append((t, sku))
                else:
                    tr.good_op(rnd)
        elif p.scenario == "S4":  # one release breaks prices in DynamoDB and media in S3
            targets = [(t, f"sku{i:03d}") for t in tenants for i in range(p.per_tenant) if i % 4 == 0]
            for _ in range(p.window):
                if rnd.random() < p.bad_rate:
                    t, sku = rnd.choice(targets)
                    r = rnd.random()
                    if r < 0.4:
                        shop.bad_reprice(t, sku, deploy)
                    elif r < 0.8:
                        shop.bad_media(t, sku, deploy)
                    else:
                        shop.bad_media_delete(t, sku, deploy)
                    if (t, sku) not in tr.hot:
                        tr.hot.append((t, sku))
                else:
                    tr.good_op(rnd)
        t1 = world.clock() + 1
        for _ in range(p.post):
            tr.good_op(rnd)

        # ---------------------------------------------------------------- repair
        live = random.Random(p.seed * 7919 + 1)
        budget = [p.repair_live]

        def between() -> None:
            for _ in range(p.live_per_action):
                if budget[0] > 0:
                    budget[0] -= 1
                    tr.good_op(live)

        escalations: list[Escalation] = []
        stats: dict[str, Any] = {}
        reads_before = world.store.reads
        writes = 0
        if method in ("pitr", "revert-export"):
            tables = set(world.tables.values()) | {world.object_table}
            plan = (baselines.pitr(world.store, t0, tables) if method == "pitr"
                    else baselines.revert_export(world.store, t0, t1, tables))
            ex = Executor(world.raw, plan.plan_id, clock=world.clock, between=between, s3=world.raw_s3)
            rep = ex.run(plan)
            writes = rep.writes
            stats = {"actions": len(plan.actions), **plan.stats}
        elif method.startswith("unwrite"):
            opts = Options(conditional=method != "unwrite-nocas", merge=method != "unwrite-nomerge",
                           trust_unrelated_overwrites=method == "unwrite-trust")
            selector = ({"window": [t0, t1], "tables": [*world.tables.values(), world.object_table]}
                        if method == "unwrite-window" else {"deploy": deploy})
            planner = Planner(world.store, selector, opts, plan_id="p1")
            plan = planner.compute()
            if p.watch:  # open the incident watch as soon as the plan exists
                register(world.store, "p1", planner.dirty)
                world.watch = True

            def replan(ref: str):
                world.capture(flush=True)
                return planner.plan_ref(ref)

            ex = Executor(world.raw, plan.plan_id, clock=world.clock, between=between,
                          replan=replan if opts.conditional else None, receipts_table=world.history_table,
                          s3=world.raw_s3)
            rep = ex.run(plan)
            escalations += plan.escalations + rep.escalations
            # verify pass: the same selector must now plan nothing; re-walk lineage
            world.capture(flush=True)
            vplanner = Planner(world.store, selector, opts, plan_id="p1v")
            vplan = vplanner.compute()
            if p.watch:
                register(world.store, "p1v", vplanner.dirty)
            vex = Executor(world.raw, vplan.plan_id, clock=world.clock, replan=vplanner.plan_ref
                           if opts.conditional else None, receipts_table=world.history_table, s3=world.raw_s3)
            vrep = vex.run(vplan)
            escalations += vplan.escalations + vrep.escalations
            writes = rep.writes + vrep.writes
            stats = {**plan.stats, "replanned": rep.replanned, "late_conflicts": sum(
                1 for e in rep.escalations if e.kind == "LATE_CONFLICT"), "verify_actions": len(vplan.actions)}
        while budget[0] > 0:
            budget[0] -= 1
            tr.good_op(live)
        world.capture(flush=True)
        if world.watch:  # contamination flagged live after the repair, while the incident is open
            for pid in ("p1", "p1v"):
                escalations += [Escalation(kind=a["kind"], table=a["table"], key=a["key"], ref=a["ref"])
                                for a in world.store.alerts(pid)]

        result = score(world, shop, escalations)
        result.update({"method": method, "scenario": p.scenario, "seed": p.seed, "repair_writes": writes,
                       "history_reads": world.store.reads - reads_before,
                       "escalations_by_kind": _count(escalations), "stats": stats,
                       "seconds": round(time.time() - started, 1)})
        return result
    finally:
        world.close()


def _count(es: list[Escalation]) -> dict[str, int]:
    out: dict[str, int] = {}
    for e in es:
        out[e.kind] = out.get(e.kind, 0) + 1
    return out


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--seeds", type=int, default=3)
    ap.add_argument("--scenarios", default="S1,S2,S3,S4")
    ap.add_argument("--methods", default=",".join(METHODS))
    ap.add_argument("--lag", type=int, default=Params.lag_ops)
    ap.add_argument("--overlap", type=float, default=Params.overlap)
    ap.add_argument("--live-per-action", type=int, default=Params.live_per_action)
    ap.add_argument("--repair-live", type=int, default=Params.repair_live)
    ap.add_argument("--out", default="results/sim")
    a = ap.parse_args()
    out = Path(a.out)
    out.mkdir(parents=True, exist_ok=True)
    rows = []
    for sc in a.scenarios.split(","):
        for seed in range(a.seeds):
            for m in a.methods.split(","):
                p = Params(scenario=sc, seed=seed, lag_ops=a.lag, overlap=a.overlap,
                           live_per_action=a.live_per_action, repair_live=a.repair_live)
                r = run_one(m, p)
                r["params"] = asdict(p)
                rows.append(r)
                print(f"{sc} seed={seed} {m:16s} wrong={r['wrong_items']:4d} silent={r['silent_errors']:4d} "
                      f"(bad {r['residual_bad']}, lost {r['lost_good']}, derived {r['derived_unflagged']}) "
                      f"escalated={r['escalated']:3d} writes={r['repair_writes']:4d} {r['seconds']}s", flush=True)
                (out / "runs.jsonl").open("a").write(json.dumps(r, default=str) + "\n")


if __name__ == "__main__":
    main()
