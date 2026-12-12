"""A deterministic simulated AWS world: moto DynamoDB + Streams and a versioned S3 bucket, a sim
clock, seeded ids, and history capture with a configurable lag (measured in operations). S3
events are produced by a tap on every S3 client (S3 -> EventBridge on AWS)."""

from __future__ import annotations

import itertools
import os
from collections import deque
from typing import Any

import boto3
from moto import mock_aws

from unwrite.capture import StreamPoller, change_from_object_event, change_from_record
from unwrite.history import HistoryStore, create_history_table
from unwrite.local import ObjectEventTap, guard_copy
from unwrite.model import object_table
from unwrite.provenance import instrument, instrument_s3, request_context

REGION = "us-east-1"
HISTORY = "unwrite-history"
TABLES = ("products", "orders", "search")
BUCKET = "assets"


class World:
    def __init__(self, lag_ops: int = 0, step_ms: int = 10):
        os.environ.setdefault("AWS_ACCESS_KEY_ID", "testing")
        os.environ.setdefault("AWS_SECRET_ACCESS_KEY", "testing")
        os.environ["AWS_DEFAULT_REGION"] = REGION
        self.mock = mock_aws()
        self.mock.start()
        self.raw = boto3.client("dynamodb", region_name=REGION)
        self.pollers: list[StreamPoller] = []
        streams = boto3.client("dynamodbstreams", region_name=REGION)
        for t in TABLES:
            desc = self.raw.create_table(
                TableName=t, BillingMode="PAY_PER_REQUEST",
                KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}, {"AttributeName": "sk", "KeyType": "RANGE"}],
                AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"},
                                      {"AttributeName": "sk", "AttributeType": "S"}],
                StreamSpecification={"StreamEnabled": True, "StreamViewType": "NEW_AND_OLD_IMAGES"},
            )["TableDescription"]
            self.pollers.append(StreamPoller(streams, desc["LatestStreamArn"], t))
        self.tables = {t: t for t in TABLES}
        self.history_table = HISTORY
        create_history_table(self.raw, HISTORY)
        self.app = instrument(boto3.client("dynamodb", region_name=REGION), receipts_table=HISTORY)
        self.store = HistoryStore(self.raw, HISTORY)
        self.t = 1_000_000
        self.step_ms = step_ms
        self._ids = itertools.count()
        self.lag_ops = lag_ops
        self.op_index = 0
        self.tap = ObjectEventTap(clock=self.clock)
        self.raw_s3 = guard_copy(self.tap.attach(boto3.client("s3", region_name=REGION)))
        self.raw_s3.create_bucket(Bucket=BUCKET)
        self.raw_s3.put_bucket_versioning(Bucket=BUCKET, VersioningConfiguration={"Status": "Enabled"})
        self.app_s3 = self.tap.attach(instrument_s3(boto3.client("s3", region_name=REGION), self.raw, HISTORY))
        self.bucket = BUCKET
        self.object_table = object_table(BUCKET)
        self.watch = False  # incident watch: flag new readers of registered dirty versions
        self._queue: deque[tuple[int, Any]] = deque()

    # ----------------------------------------------------------------- time & ids
    def clock(self) -> int:
        return self.t

    def new_id(self) -> str:
        return f"x{next(self._ids):07d}"

    def ctx(self, deploy: str):
        return request_context(deploy, request=self.new_id(), clock=self.clock, new_id=self.new_id)

    def step(self) -> None:
        """Advance one operation: tick the clock and run capture."""
        self.t += self.step_ms
        self.op_index += 1
        self.capture()

    # -------------------------------------------------------------------- capture
    def capture(self, flush: bool = False) -> None:
        for p in self.pollers:
            recs = p.poll()
            if recs:
                changes = [change_from_record(t, r, clock=self.clock) for t, r in recs]
                self._queue.append((self.op_index + self.lag_ops, changes))
        events = self.tap.drain()
        if events:
            objs = [c for c in (change_from_object_event(self.raw_s3, e) for e in events) if c]
            if objs:
                self._queue.append((self.op_index + self.lag_ops, objs))
        ready: list[Any] = []
        while self._queue and (flush or self._queue[0][0] <= self.op_index):
            ready.extend(self._queue.popleft()[1])
        if ready:
            self.store.put_changes(ready)
            if self.watch:
                from unwrite.watch import check

                check(self.store, ready)

    def scan(self, table: str) -> list[dict[str, Any]]:
        from unwrite.model import data_attrs, from_ddb

        out, kw = [], {"TableName": table, "ConsistentRead": True}
        while True:
            r = self.raw.scan(**kw)
            out.extend(data_attrs(from_ddb(i)) for i in r.get("Items", []))
            if not r.get("LastEvaluatedKey"):
                return out
            kw["ExclusiveStartKey"] = r["LastEvaluatedKey"]

    def objects(self) -> dict[str, str]:
        """Current object bodies by key."""
        out: dict[str, str] = {}
        for page in self.raw_s3.get_paginator("list_objects_v2").paginate(Bucket=self.bucket):
            for o in page.get("Contents", []):
                out[o["Key"]] = self.raw_s3.get_object(Bucket=self.bucket, Key=o["Key"])["Body"].read().decode()
        return out

    def close(self) -> None:
        self.mock.stop()
