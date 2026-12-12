"""JSON forms of actions and plans. Attribute values travel as DynamoDB JSON so numbers,
sets and binaries survive the round trip through S3 and Step Functions."""

from __future__ import annotations

import json
from dataclasses import asdict
from typing import Any

from .model import Action, Escalation, Plan, from_ddb, to_ddb


def action_to_json(a: Action) -> dict[str, Any]:
    d = asdict(a)
    d["key"] = to_ddb(a.key)
    d["set_attrs"] = to_ddb(a.set_attrs)
    d["item"] = to_ddb(a.item) if a.item is not None else None
    return d


def action_from_json(d: dict[str, Any]) -> Action:
    d = dict(d)
    d["key"] = from_ddb(d["key"])
    d["set_attrs"] = from_ddb(d.get("set_attrs") or {})
    d["item"] = from_ddb(d["item"]) if d.get("item") else None
    return Action(**d)


def escalation_to_json(e: Escalation) -> dict[str, Any]:
    d = asdict(e)
    d["key"] = to_ddb(e.key)
    return d


def plan_to_json(p: Plan) -> dict[str, Any]:
    return {
        "plan_id": p.plan_id,
        "selector": p.selector,
        "stats": p.stats,
        "actions": [action_to_json(a) for a in p.actions],
        "escalations": [escalation_to_json(e) for e in p.escalations],
    }


def actions_jsonl(p: Plan) -> str:
    return "\n".join(json.dumps(action_to_json(a), default=str) for a in p.actions) + ("\n" if p.actions else "")
