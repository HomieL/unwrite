"""Attribute unstamped writes from CloudTrail data events.

A script that writes with a plain boto3 client leaves no stamp and no delete receipt, so its
changes in history carry no deploy. CloudTrail data events still record who made each call: the
IAM principal (for an assumed role, the ARN names the role session), the time, and the item's key.
This module stores one attribution record per written key, and the planner joins them with
unstamped changes:

  * DynamoDB: stream records carry no request id, so the join is by table, key, operation kind
    (put / delete) and time. Both timestamps have one-second precision, so a record matches a
    change within `window_ms`; each record explains at most one change, nearest first.
  * S3: the object event carries the request id that CloudTrail logs, so the join is exact.

Records live in the history table: pk = ct#<ref>, sk = <ts>#<event id>#<n>, indexed by principal
in the `by_deploy` GSI (gpk = p#<principal>), so `{"principal": arn}` selects like `{"deploy": d}`.
"""

from __future__ import annotations

import datetime as dt
import json
from typing import Any, Iterable

from .model import item_ref, object_table

PUT, DELETE = "put", "delete"
_SIMPLE = {"PutItem": PUT, "UpdateItem": PUT, "DeleteItem": DELETE}
_OBJECT = {"PutObject": PUT, "CopyObject": PUT, "CompleteMultipartUpload": PUT, "DeleteObject": DELETE}


def _ms(t: str) -> int:
    return int(dt.datetime.fromisoformat(t.replace("Z", "+00:00")).timestamp() * 1000)


def _table(name: str) -> str:
    return name.split(":table/", 1)[1].split("/", 1)[0] if ":table/" in name else name


def _get(d: dict[str, Any], *names: str) -> Any:
    for n in names:  # CloudTrail's casing varies between operations
        if n in d:
            return d[n]
        if n[:1].upper() + n[1:] in d:
            return d[n[:1].upper() + n[1:]]
    return None


def principal_of(record: dict[str, Any]) -> str:
    ui = record.get("userIdentity") or {}
    return ui.get("arn") or ui.get("principalId") or ui.get("invokedBy") or "unknown"


def writes_in(record: dict[str, Any]) -> list[tuple[str, dict[str, Any], str]]:
    """(table, key, put|delete) for each item or object a CloudTrail record wrote."""
    if record.get("errorCode"):
        return []  # a failed call changed nothing
    name = record.get("eventName", "")
    rp = record.get("requestParameters") or {}
    out: list[tuple[str, dict[str, Any], str]] = []
    if record.get("eventSource") == "s3.amazonaws.com":
        if name in _OBJECT and rp.get("key"):
            out.append((object_table(rp["bucketName"]), {"key": rp["key"]}, _OBJECT[name]))
        return out
    if name in _SIMPLE:
        key = _get(rp, "key")
        if key:
            out.append((_table(_get(rp, "tableName")), key, _SIMPLE[name]))
    elif name in ("BatchWriteItem", "TransactWriteItems"):
        # Logged shape (checked on AWS): requestItems = [{"operation": "Put" | "Update" | "Delete",
        # "tableName": ..., "key": {...}}, ...]. The API's own shape ({table: [{"DeleteRequest":
        # {"Key": ...}}]}) is accepted too.
        items = _get(rp, "requestItems", "transactItems") or []
        if isinstance(items, dict):
            items = [{"tableName": t, **r} for t, reqs in items.items() for r in reqs]
        for r in items:
            op = _get(r, "operation")
            body = r
            if op is None:
                for req, o in (("deleteRequest", "Delete"), ("putRequest", "Put"), ("delete", "Delete"),
                               ("put", "Put"), ("update", "Update")):
                    if isinstance(_get(r, req), dict):
                        op, body = o, {**_get(r, req), "tableName": _get(r, "tableName")}
                        break
            key, table = _get(body, "key"), _get(body, "tableName") or _get(r, "tableName")
            if key and table and op in ("Put", "Update", "Delete"):
                out.append((_table(table), key, DELETE if op == "Delete" else PUT))
    return out


def attribution_records(event: dict[str, Any]) -> list[dict[str, Any]]:
    """History rows for one CloudTrail record (or an EventBridge event wrapping one)."""
    rec = event.get("detail", event)
    if rec.get("eventCategory") not in (None, "Data"):
        return []
    ts, principal = _ms(rec["eventTime"]), principal_of(rec)
    eid = rec.get("eventID") or rec.get("requestID") or "x"
    rows = []
    for n, (table, key, kind) in enumerate(writes_in(rec)):
        ref = item_ref(table, key)
        rows.append({"pk": f"ct#{ref}", "sk": f"{ts:013d}#{eid}#{n}", "kind": "trail", "ref": ref, "table": table,
                     "key": key, "ts": ts, "op": kind, "p": principal, "ev": rec.get("eventName"),
                     "req": rec.get("requestID") or "", "gpk": f"p#{principal}", "gsk": f"{ts:013d}#{ref}#{n}"})
    return rows


def process(store: Any, events: Iterable[dict[str, Any]]) -> int:
    import time

    now = int(time.time() * 1000)
    rows = [{**r, "cap": now} for e in events for r in attribution_records(e)]  # cap - ts = CloudTrail delay
    if rows:
        store._batch_put(rows)  # noqa: SLF001  (same idempotent batch writer as capture)
    return len(rows)


def lambda_handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    """CloudTrail data events: EventBridge -> SQS -> Lambda (or EventBridge -> Lambda)."""
    import os

    import boto3

    from .history import HistoryStore

    store = HistoryStore(boto3.client("dynamodb"), os.environ["UNWRITE_HISTORY_TABLE"])
    events = [event] if "detail" in event else [json.loads(r["body"]) for r in event.get("Records", [])]
    return {"records": process(store, events)}


def kind_of(op: str) -> str:
    """The CloudTrail kind a history change must have to match a record."""
    return DELETE if op == "REMOVE" else PUT
