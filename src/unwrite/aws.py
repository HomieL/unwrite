"""Lambda entry points for the AWS deployment.

capture  : DynamoDB Streams -> history (see unwrite.capture.lambda_handler)
execute  : one Distributed Map batch of plan actions -> guarded writes
"""

from __future__ import annotations

import os
from typing import Any

import boto3

from .executor import AIMD, Executor
from .history import HistoryStore
from .planner import Options, Planner
from .serde import action_from_json, escalation_to_json

_ddb = None


def _client():
    global _ddb
    if _ddb is None:
        _ddb = boto3.client("dynamodb")
    return _ddb


def execute_handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    """Event from a Distributed Map with an ItemBatcher:
    {"Items": [action, ...], "BatchInput": {"plan_id": ..., "selector": {...}, "options": {...}}}
    """
    ddb = _client()
    history = os.environ["UNWRITE_HISTORY_TABLE"]
    bi = event.get("BatchInput", {})
    plan_id = bi["plan_id"]
    opts = Options(**bi.get("options", {}))
    store = HistoryStore(ddb, history)
    planner: list[Planner] = []

    def replan(ref: str):
        if not planner:  # built lazily: most batches never need it
            planner.append(Planner(store, bi["selector"], opts, plan_id=plan_id))
        return planner[0].plan_ref(ref)

    ex = Executor(ddb, plan_id, replan=replan if opts.conditional else None,
                  limiter=AIMD(start=float(os.environ.get("UNWRITE_START_RATE", "200"))),
                  receipts_table=history)
    for raw in event.get("Items", []):
        ex.apply(action_from_json(raw))
    r = ex.report
    return {
        "applied": r.applied, "already_applied": r.already_applied, "replanned": r.replanned,
        "skipped_now_correct": r.skipped_now_correct, "writes": r.writes, "throttles": r.throttles,
        "escalations": [escalation_to_json(e) for e in r.escalations],
    }
