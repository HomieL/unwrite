"""unwrite command line.

    unwrite plan   --history HIST --deploy v42 [--out plan.json]
    unwrite plan   --history HIST --principal arn:aws:sts::123:assumed-role/cleanup/run-7
    unwrite apply  --history HIST --plan plan.json (--local | --state-machine ARN --bucket B)
    unwrite verify --history HIST --deploy v42
"""

from __future__ import annotations

import argparse
import json
import sys
import time
import uuid
from collections import Counter
from typing import Any

import boto3

from .executor import AIMD, Executor
from .history import HistoryStore
from .planner import Options, Planner
from .serde import action_from_json, actions_jsonl, plan_to_json


def _selector(a: argparse.Namespace) -> dict[str, Any]:
    if a.deploy:
        return {"deploy": a.deploy}
    if a.principal:
        return {"principal": a.principal}
    if a.window:
        return {"window": [int(a.window[0]), int(a.window[1])], "tables": a.tables.split(",") if a.tables else []}
    sys.exit("give --deploy, --principal or --window T0 T1")


def _summary(plan: dict[str, Any]) -> str:
    acts = Counter(a["kind"] for a in plan["actions"])
    escs = Counter(e["kind"] for e in plan["escalations"])
    lines = [f"plan {plan['plan_id']}  selector={plan['selector']}",
             f"  affected items : {plan['stats'].get('affected_items')}",
             f"  repair writes  : {sum(acts.values())}  {dict(acts)}",
             f"  for a human    : {sum(escs.values())}  {dict(escs)}"]
    return "\n".join(lines)


def cmd_plan(a: argparse.Namespace) -> None:
    ddb = boto3.client("dynamodb")
    store = HistoryStore(ddb, a.history)
    opts = Options(merge=not a.no_merge, lineage_depth=a.depth, io_threads=32)
    t = time.time()
    plan = Planner(store, _selector(a), opts, plan_id=a.plan_id or uuid.uuid4().hex[:10]).compute()
    doc = plan_to_json(plan)
    doc["options"] = {"merge": opts.merge, "lineage_depth": opts.lineage_depth, "conditional": True}
    doc["stats"]["plan_seconds"] = round(time.time() - t, 2)
    with open(a.out, "w") as f:
        json.dump(doc, f, indent=1, default=str)
    print(_summary(doc))
    print(f"  written to     : {a.out}")


def cmd_apply(a: argparse.Namespace) -> None:
    doc = json.load(open(a.plan))
    if a.local:
        ddb = boto3.client("dynamodb")
        store = HistoryStore(ddb, a.history)
        opts = Options(**doc.get("options", {}))
        planner = Planner(store, doc["selector"], opts, plan_id=doc["plan_id"])
        ex = Executor(ddb, doc["plan_id"], replan=planner.plan_ref, limiter=AIMD(), receipts_table=a.history,
                      s3=boto3.client("s3"))
        for raw in doc["actions"]:
            ex.apply(action_from_json(raw))
        r = ex.report
        print(f"applied={r.applied} already={r.already_applied} replanned={r.replanned} "
              f"late_conflicts={len(r.escalations)} writes={r.writes}")
        return
    s3 = boto3.client("s3")
    from .serde import Plan  # noqa: F401
    key = f"plans/{doc['plan_id']}/actions.jsonl"
    body = "\n".join(json.dumps(x, default=str) for x in doc["actions"]) + "\n"
    s3.put_object(Bucket=a.bucket, Key=key, Body=body.encode())
    sfn = boto3.client("stepfunctions")
    arn = sfn.start_execution(stateMachineArn=a.state_machine, name=f"{doc['plan_id']}-{int(time.time())}",
                              input=json.dumps({"bucket": a.bucket, "key": key, "plan_id": doc["plan_id"],
                                                "selector": doc["selector"], "options": doc.get("options", {})})
                              )["executionArn"]
    print(f"started {arn}")
    while True:
        d = sfn.describe_execution(executionArn=arn)
        if d["status"] != "RUNNING":
            print(d["status"], d.get("output", "")[:2000])
            return
        time.sleep(2)


def cmd_verify(a: argparse.Namespace) -> None:
    store = HistoryStore(boto3.client("dynamodb"), a.history)
    plan = Planner(store, _selector(a), plan_id="verify").compute()
    print(_summary(plan_to_json(plan)))
    sys.exit(0 if not plan.actions else 1)


def main(argv: list[str] | None = None) -> None:
    ap = argparse.ArgumentParser(prog="unwrite")
    sub = ap.add_subparsers(dest="cmd", required=True)
    for name in ("plan", "verify"):
        p = sub.add_parser(name)
        p.add_argument("--history", required=True)
        p.add_argument("--deploy")
        p.add_argument("--principal", help="IAM principal ARN (unstamped writes, from CloudTrail)")
        p.add_argument("--window", nargs=2)
        p.add_argument("--tables")
        p.add_argument("--no-merge", action="store_true")
        p.add_argument("--depth", type=int, default=2)
        p.add_argument("--plan-id")
        p.add_argument("--out", default="plan.json")
    p = sub.add_parser("apply")
    p.add_argument("--history", required=True)
    p.add_argument("--plan", required=True)
    p.add_argument("--local", action="store_true")
    p.add_argument("--state-machine")
    p.add_argument("--bucket")
    a = ap.parse_args(argv)
    {"plan": cmd_plan, "apply": cmd_apply, "verify": cmd_verify}[a.cmd](a)


if __name__ == "__main__":
    main()
