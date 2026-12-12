"""Unstamped writes selected by IAM principal, from CloudTrail data events.

moto does not deliver CloudTrail data events, so the test builds the records CloudTrail logs
for each call (key, principal, whole-second time); their shape is checked on AWS separately."""

import datetime as dt
from decimal import Decimal

import boto3

from unwrite import trail
from unwrite.executor import Executor
from unwrite.model import data_attrs, to_ddb
from unwrite.planner import Planner

SCRIPT = "arn:aws:sts::111122223333:assumed-role/cleanup/cleanup-1211"
LEGACY = "arn:aws:sts::111122223333:assumed-role/legacy-inventory/i-0abc"


def record(env, principal, name, params, n=[0]):  # noqa: B006  (event ids)
    n[0] += 1
    t = dt.datetime.fromtimestamp(env.t // 1000, dt.UTC).strftime("%Y-%m-%dT%H:%M:%SZ")  # whole seconds
    return {"detail-type": "AWS API Call via CloudTrail", "source": "aws.dynamodb", "detail": {
        "eventCategory": "Data", "eventSource": "dynamodb.amazonaws.com", "eventName": name, "eventTime": t,
        "eventID": f"e{n[0]}", "requestID": f"r{n[0]}", "userIdentity": {"type": "AssumedRole", "arn": principal},
        "requestParameters": params}}


def test_batch_write_record_as_cloudtrail_logs_it():
    # requestParameters of a real BatchWriteItem data event (table name shortened)
    rows = trail.attribution_records({"detail": {
        "eventCategory": "Data", "eventName": "BatchWriteItem", "eventTime": "2026-12-12T20:41:53Z",
        "eventID": "e", "userIdentity": {"arn": SCRIPT},
        "requestParameters": {"requestItems": [
            {"operation": "Put", "tableName": "Products", "key": {"sk": "b", "pk": "p"}, "items": ["sk", "v", "pk"]},
            {"operation": "Delete", "tableName": "Products", "key": {"sk": "c", "pk": "p"}}]}}})
    assert [(r["table"], r["key"]["sk"], r["op"]) for r in rows] == [("Products", "b", "put"), ("Products", "c", "delete")]


def test_records_are_parsed_from_each_write_shape():
    rows = trail.attribution_records({"detail": {
        "eventCategory": "Data", "eventName": "BatchWriteItem", "eventTime": "2026-12-12T10:00:01Z",
        "eventID": "e", "userIdentity": {"arn": SCRIPT},
        "requestParameters": {"requestItems": [
            {"tableName": "arn:aws:dynamodb:us-east-1:1:table/orders", "deleteRequest": {"key": {"pk": "t", "sk": "o"}}},
            {"tableName": "orders", "putRequest": {"key": {"pk": "t", "sk": "p"}}}]}}})
    assert [(r["table"], r["key"]["sk"], r["op"]) for r in rows] == [("orders", "o", "delete"), ("orders", "p", "put")]
    assert rows[0]["gpk"] == f"p#{SCRIPT}" and rows[0]["ts"] == 1_797_069_601_000


def test_script_deletes_are_selected_by_principal_and_legacy_writes_are_kept(env):
    env.put("seed", pk="t", sk="a", stock=Decimal(5))
    env.put("seed", pk="t", sk="b", stock=Decimal(7))
    env.put("seed", pk="t", sk="c", stock=Decimal(9))
    env.t = 1_700_000_000_000  # a realistic epoch, so whole-second rounding matters
    raw = boto3.client("dynamodb", region_name="us-east-1")  # uninstrumented: no stamps, no receipts
    events = []
    # a legacy service restocks `a` and `c` moments before the script runs
    for sk in ("a", "c"):
        raw.update_item(TableName="products", Key=to_ddb({"pk": "t", "sk": sk}),
                        UpdateExpression="ADD stock :n", ExpressionAttributeValues=to_ddb({":n": 10}))
        events.append(record(env, LEGACY, "UpdateItem", {"tableName": "products", "key": {"pk": "t", "sk": sk}}))
    env.t += 400
    # the cleanup script deletes `a` and `b` (wrong tenant list) in one batch
    raw.batch_write_item(RequestItems={"products": [{"DeleteRequest": {"Key": to_ddb({"pk": "t", "sk": k})}}
                                                    for k in ("a", "b")]})
    events.append(record(env, SCRIPT, "BatchWriteItem", {"requestItems": {"products": [
        {"deleteRequest": {"key": {"pk": "t", "sk": k}}} for k in ("a", "b")]}}))
    trail.process(env.store, events)
    env.capture()

    pl = Planner(env.store, {"principal": SCRIPT}, plan_id="p")
    plan = pl.compute()
    assert plan.stats["delete_attribution"]["trail"] == 2
    Executor(env.raw, plan.plan_id, clock=env.clock, replan=pl.plan_ref, receipts_table="hist").run(plan)
    a = data_attrs(env.get("products", "t", "a"))
    assert a["stock"] == 15  # restored with the legacy restock, which was not the script's
    assert data_attrs(env.get("products", "t", "b"))["stock"] == 7
    assert data_attrs(env.get("products", "t", "c"))["stock"] == 19  # never the script's
