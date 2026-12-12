"""Run an incident end to end on real AWS and score it against the oracle.

Traffic runs on worker threads partitioned by item, so every item sees a single, ordered
stream of operations and the oracle stays exact, while the repair (Step Functions Distributed
Map + Lambda) races with live traffic for real.

    uv run python -m eval.aws_run --method unwrite --scenario S1
"""

from __future__ import annotations

import argparse
import json
import random
import statistics
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any

import boto3
from botocore.config import Config

from unwrite import baselines
from unwrite.executor import Executor
from unwrite.model import UW, Escalation, data_attrs, from_ddb
from unwrite.planner import Options, Planner
from unwrite.provenance import instrument, request_context
from unwrite.serde import action_to_json
from unwrite.watch import register

from .run import DEPLOYS, Traffic, score
from .shop import Shop

CFG = Config(max_pool_connections=64, retries={"mode": "adaptive", "max_attempts": 10})


def _pct(xs: list[float], p: float) -> float | None:
    if not xs:
        return None
    xs = sorted(xs)
    return round(xs[min(len(xs) - 1, int(p / 100 * len(xs)))], 1)


class AwsWorld:
    """Same interface as eval.world.World, backed by the deployed stack."""

    def __init__(self, outputs: dict[str, str], prefix: str):
        self.o = outputs
        self.prefix = prefix
        self.tables = {"products": outputs["ProductsTable"], "orders": outputs["OrdersTable"],
                       "search": outputs["SearchTable"]}
        self.history_table = outputs["HistoryTable"]
        self.raw = boto3.client("dynamodb", config=CFG)
        self.app = instrument(boto3.client("dynamodb", config=CFG), receipts_table=self.history_table)
        from unwrite.history import HistoryStore
        self.store = HistoryStore(self.raw, self.history_table)
        self._lock = threading.Lock()
        self.pending: set[str] = set()
        self.latency: list[tuple[float, float, str]] = []  # (wall time, ms, phase)
        self.phase = "setup"
        self.app.meta.events.register("before-parameter-build.dynamodb", self._collect)
        self.app.meta.events.register("after-call.dynamodb", self._confirm)

    def _collect(self, params: dict[str, Any], model: Any, context: dict, **_: Any) -> None:
        ids: list[str] = []
        if model.name == "PutItem":
            ids.append(params.get("Item", {}).get(UW, {}).get("M", {}).get("w", {}).get("S"))
        elif model.name == "UpdateItem":
            ids.append(params.get("ExpressionAttributeValues", {}).get(":__uw", {}).get("M", {}).get("w", {}).get("S"))
        context["uw_ids"] = [i for i in ids if i]

    def _confirm(self, http_response: Any, parsed: dict[str, Any], model: Any, context: dict, **_: Any) -> None:
        # only writes that succeeded will ever reach history
        if parsed.get("Error") or not context.get("uw_ids"):
            return
        with self._lock:
            self.pending.update(context["uw_ids"])

    # World interface
    def clock(self) -> int:
        return int(time.time() * 1000)

    def new_id(self) -> str:
        return uuid.uuid4().hex

    def ctx(self, deploy: str):
        return request_context(deploy, clock=self.clock, new_id=self.new_id)

    def step(self) -> None:
        pass

    def capture(self, flush: bool = False) -> None:
        if flush:
            self.wait_caught_up()

    def wait_caught_up(self, timeout: float = 300) -> float:
        """Block until every stamped write is in history (deletes get a grace period)."""
        start = time.time()
        while time.time() - start < timeout:
            with self._lock:
                todo = list(self.pending)[:100]
            if not todo:
                break
            r = self.raw.batch_get_item(RequestItems={self.history_table: {
                "Keys": [{"pk": {"S": f"w#{w}"}, "sk": {"S": "0"}} for w in todo], "ProjectionExpression": "pk"}})
            found = {i["pk"]["S"][2:] for i in r["Responses"].get(self.history_table, [])}
            with self._lock:
                self.pending -= found
            if not found:
                time.sleep(0.5)
        else:
            print(f"warning: {len(self.pending)} writes not captured after {timeout}s", flush=True)
        time.sleep(3)  # REMOVE records carry no write id
        return time.time() - start

    def scan(self, table: str) -> list[dict[str, Any]]:
        out, kw = [], {"TableName": table, "ConsistentRead": True, "FilterExpression": "begins_with(pk, :p)",
                       "ExpressionAttributeValues": {":p": {"S": self.prefix}}}
        while True:
            r = self.raw.scan(**kw)
            out.extend(data_attrs(from_ddb(i)) for i in r.get("Items", []))
            if not r.get("LastEvaluatedKey"):
                return out
            kw["ExclusiveStartKey"] = r["LastEvaluatedKey"]

    def timed(self, fn, *a, **kw):
        t = time.perf_counter()
        fn(*a, **kw)
        ms = (time.perf_counter() - t) * 1000
        with self._lock:
            self.latency.append((time.time(), ms, self.phase))


class PartTraffic(Traffic):
    """Traffic restricted to one partition of the items (one worker per partition)."""

    def __init__(self, *a, part: int, parts: int, **kw):
        super().__init__(*a, **kw)
        self.part, self.parts = part, parts
        self.oid = part * 1_000_000

    def mine(self, item: tuple[str, str]) -> bool:
        return hash(item) % self.parts == self.part

    def pick(self, rnd: random.Random) -> tuple[str, str]:
        while True:
            it = super().pick(rnd)
            if self.mine(it):
                return it


def run_execution(o: dict[str, str], plan_id: str, actions: list[dict], selector: dict, options: dict) -> dict:
    s3 = boto3.client("s3")
    sfn = boto3.client("stepfunctions")
    key = f"plans/{plan_id}/actions.jsonl"
    s3.put_object(Bucket=o["PlansBucket"], Key=key,
                  Body=("\n".join(json.dumps(a, default=str) for a in actions) + "\n").encode())
    t = time.time()
    arn = sfn.start_execution(stateMachineArn=o["StateMachine"], name=f"{plan_id}-{int(t)}", input=json.dumps(
        {"bucket": o["PlansBucket"], "key": key, "plan_id": plan_id, "selector": selector, "options": options},
        default=str))["executionArn"]
    while True:
        d = sfn.describe_execution(executionArn=arn)
        if d["status"] != "RUNNING":
            break
        time.sleep(1)
    out: dict[str, Any] = {"status": d["status"], "seconds": round(time.time() - t, 1), "escalations": [],
                           "writes": 0, "replanned": 0}
    if d["status"] == "SUCCEEDED":
        doc = json.loads(d["output"])
        results: list[dict] = []
        if isinstance(doc, list):  # results returned inline
            results = doc
        else:  # results written to S3: follow the manifest
            man = doc["ResultWriterDetails"]
            manifest = json.loads(s3.get_object(Bucket=man["Bucket"], Key=man["Key"])["Body"].read())
            for f in manifest.get("ResultFiles", {}).get("SUCCEEDED", []):
                for entry in json.loads(s3.get_object(Bucket=man["Bucket"], Key=f["Key"])["Body"].read()):
                    results.append(json.loads(entry["Output"]))
        for r in results:
            for k in ("writes", "replanned", "applied", "already_applied", "skipped_now_correct"):
                out[k] = out.get(k, 0) + r.get(k, 0)
            out["escalations"] += r["escalations"]
        out["batches"] = len(results)
    return out


def run(method: str, scenario: str, seed: int, outputs: dict[str, str], workers: int = 8,
        tenants_n: int = 10, per_tenant: int = 40, warm: int = 40, window: int = 60, post: int = 30) -> dict:
    prefix = f"r{uuid.uuid4().hex[:6]}"
    world = AwsWorld(outputs, prefix)
    shop = Shop(world)
    tenants = [f"{prefix}-t{i:02d}" for i in range(tenants_n)]
    deploy = f"{DEPLOYS[scenario]}-{prefix}"
    rnd = random.Random(seed)
    with ThreadPoolExecutor(workers) as pool:
        list(pool.map(lambda t: shop.seed([t], per_tenant, ["C1", "C2", "C3", "C4"], random.Random(f"{seed}{t}")),
                      tenants))
    trs = [PartTraffic(shop, tenants, per_tenant, 0.5, active=set(tenants), part=i, parts=workers)
           for i in range(workers)]
    targets = [(t, f"sku{i:03d}") for t in tenants for i in range(per_tenant) if i % 4 == 0]

    def phase(name: str, n: int, bad: bool = False) -> None:
        world.phase = name
        print(f"[{time.strftime('%X')}] phase {name}", flush=True)

        def work(i: int) -> None:
            r = random.Random(f"{seed}-{name}-{i}")
            mine = [x for x in targets if trs[i].mine(x)]
            for _ in range(n):
                if bad and mine and r.random() < 0.3:
                    t, sku = r.choice(mine)
                    world.timed(shop.bad_reprice, t, sku, deploy)
                    for tr in trs:
                        if (t, sku) not in tr.hot:
                            tr.hot.append((t, sku))
                else:
                    world.timed(trs[i].good_op, r)
        with ThreadPoolExecutor(workers) as pool:
            list(pool.map(work, range(workers)))

    phase("warm", warm)
    t0 = world.clock()
    phase("incident", window, bad=True)
    t1 = world.clock() + 1
    phase("post", post)
    catch_up = world.wait_caught_up()
    print(f"[{time.strftime('%X')}] history caught up in {catch_up:.1f}s; repairing under live traffic", flush=True)

    # ------------------------------------------------------------- repair, live
    stop = threading.Event()
    world.phase = "repair"

    def live(i: int) -> None:
        r = random.Random(f"{seed}-live-{i}")
        while not stop.is_set():
            world.timed(trs[i].good_op, r)

    pool = ThreadPoolExecutor(workers)
    futs = [pool.submit(live, i) for i in range(workers)]
    t_plan = time.time()
    escalations: list[Escalation] = []
    selector = {"deploy": deploy}
    if method == "unwrite":
        opts = Options(io_threads=32)
        planner = Planner(world.store, selector, opts, plan_id=f"{prefix}p")
        plan = planner.compute()
        register(world.store, plan.plan_id, planner.dirty)  # open the incident watch
    else:
        opts = Options(conditional=False)
        plan = baselines.revert_export(world.store, t0, t1, set(world.tables.values()))
        plan.actions = [a for a in plan.actions if prefix in a.ref]  # other runs share the tables
        plan.plan_id = f"{prefix}x"
    plan_s = round(time.time() - t_plan, 1)
    print(f"[{time.strftime('%X')}] planned {len(plan.actions)} actions in {plan_s}s", flush=True)
    escalations += plan.escalations
    ex = run_execution(outputs, plan.plan_id, [action_to_json(a) for a in plan.actions], selector,
                       {"conditional": opts.conditional, "merge": opts.merge})
    time.sleep(5)  # live traffic keeps going after the repair
    stop.set()
    for f in futs:
        f.result()
    pool.shutdown()
    world.phase = "done"
    world.wait_caught_up()
    verify_actions = 0
    if method == "unwrite":
        vplanner = Planner(world.store, selector, opts, plan_id=f"{prefix}v")
        vplan = vplanner.compute()
        register(world.store, vplan.plan_id, vplanner.dirty)
        verify_actions = len(vplan.actions)
        rep = Executor(world.raw, vplan.plan_id, replan=vplanner.plan_ref).run(vplan)
        escalations += vplan.escalations + rep.escalations
    escalations += [Escalation(kind=e["kind"], table=e["table"], key=from_ddb(e["key"]), ref=e["ref"])
                    for e in ex["escalations"]]
    if method == "unwrite":  # keep traffic going a little longer, then collect live watch alerts
        world.phase = "after"
        with ThreadPoolExecutor(workers) as p2:
            fs = [p2.submit(lambda i: [world.timed(trs[i].good_op, random.Random(f"{seed}-after-{i}"))
                                       for _ in range(10)], i) for i in range(workers)]
            for f in fs:
                f.result()
        world.wait_caught_up()
        for pid in (plan.plan_id, f"{prefix}v"):
            escalations += [Escalation(kind=a["kind"], table=a["table"], key=a["key"], ref=a["ref"])
                            for a in world.store.alerts(pid)]

    result = score(world, shop, escalations)
    lat = {ph: [ms for _, ms, p in world.latency if p == ph] for ph in ("warm", "post", "repair")}
    caps = [c for c in world.store.all_changes() if prefix in c.ref]
    result.update({
        "method": method, "scenario": scenario, "seed": seed, "prefix": prefix, "workers": workers,
        "plan_actions": len(plan.actions), "plan_seconds": plan_s, "execution": {k: v for k, v in ex.items()
                                                                               if k != "escalations"},
        "verify_actions": verify_actions, "capture_wait_seconds": round(catch_up, 1),
        "app_op_ms": {ph: {"n": len(v), "p50": _pct(v, 50), "p99": _pct(v, 99)} for ph, v in lat.items()},
        "changes_captured": len(caps),
    })
    return result


def capture_lag(outputs: dict[str, str], prefix: str) -> dict[str, Any]:
    ddb = boto3.client("dynamodb", config=CFG)
    lags: list[float] = []
    kw: dict[str, Any] = {"TableName": outputs["HistoryTable"], "FilterExpression": "kind = :k AND contains(#r, :p)",
                          "ExpressionAttributeNames": {"#r": "ref"},
                          "ExpressionAttributeValues": {":k": {"S": "change"}, ":p": {"S": prefix}},
                          "ProjectionExpression": "ts, cap, w"}
    while True:
        r = ddb.scan(**kw)
        for i in r["Items"]:
            if "cap" in i and "w" in i:
                lags.append(int(i["cap"]["N"]) - int(i["ts"]["N"]))
        if not r.get("LastEvaluatedKey"):
            break
        kw["ExclusiveStartKey"] = r["LastEvaluatedKey"]
    return {"n": len(lags), "p50_ms": _pct(lags, 50), "p90_ms": _pct(lags, 90), "p99_ms": _pct(lags, 99),
            "max_ms": max(lags) if lags else None}


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--method", default="unwrite", choices=["unwrite", "revert-export"])
    ap.add_argument("--scenario", default="S1", choices=["S1"])
    ap.add_argument("--seed", type=int, default=0)
    ap.add_argument("--outputs", default="results/aws-outputs.json")
    ap.add_argument("--out", default="results/aws/runs.jsonl")
    a = ap.parse_args()
    o = json.load(open(a.outputs))["UnwriteDemo"]
    r = run(a.method, a.scenario, a.seed, o)
    r["capture_lag"] = capture_lag(o, r["prefix"])
    Path(a.out).parent.mkdir(parents=True, exist_ok=True)
    with open(a.out, "a") as f:
        f.write(json.dumps(r, default=str) + "\n")
    print(json.dumps({k: r[k] for k in ("method", "silent_errors", "residual_bad", "lost_good", "derived_unflagged",
                                         "act_now", "act_now_justified", "watchlist", "contaminated_recall",
                                         "contaminated_recall_any_tier", "plan_actions", "plan_seconds",
                                         "execution", "verify_actions", "app_op_ms", "capture_lag")}, indent=1,
                     default=str))


if __name__ == "__main__":
    main()
