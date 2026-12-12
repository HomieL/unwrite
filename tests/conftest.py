import itertools
import os

import boto3
import pytest
from moto import mock_aws

from unwrite.capture import StreamPoller, change_from_record, process_objects
from unwrite.history import HistoryStore, create_history_table
from unwrite.local import ObjectEventTap, guard_copy
from unwrite.model import from_ddb, to_ddb
from unwrite.provenance import instrument, instrument_s3, request_context

HIST = "hist"
BUCKET = "assets"


class Env:
    def __init__(self):
        self.raw = boto3.client("dynamodb", region_name="us-east-1")
        streams = boto3.client("dynamodbstreams", region_name="us-east-1")
        self.pollers = []
        for t in ("products", "orders"):
            d = self.raw.create_table(
                TableName=t, BillingMode="PAY_PER_REQUEST",
                KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}, {"AttributeName": "sk", "KeyType": "RANGE"}],
                AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"},
                                      {"AttributeName": "sk", "AttributeType": "S"}],
                StreamSpecification={"StreamEnabled": True, "StreamViewType": "NEW_AND_OLD_IMAGES"},
            )["TableDescription"]
            self.pollers.append(StreamPoller(streams, d["LatestStreamArn"], t))
        create_history_table(self.raw, HIST)
        self.app = instrument(boto3.client("dynamodb", region_name="us-east-1"), receipts_table=HIST)
        self.store = HistoryStore(self.raw, HIST)
        self.t = 1000
        self._ids = itertools.count()
        # S3: a versioned bucket; every S3 client is tapped so writes produce events
        self.tap = ObjectEventTap(clock=lambda: self.t)
        self.raw_s3 = guard_copy(self.tap.attach(boto3.client("s3", region_name="us-east-1")))
        self.raw_s3.create_bucket(Bucket=BUCKET)
        self.raw_s3.put_bucket_versioning(Bucket=BUCKET, VersioningConfiguration={"Status": "Enabled"})
        self.s3 = self.tap.attach(instrument_s3(boto3.client("s3", region_name="us-east-1"), self.raw, HIST))

    def clock(self):
        self.t += 10
        return self.t

    def new_id(self):
        return f"w{next(self._ids):04d}"

    def ctx(self, deploy):
        return request_context(deploy, request=self.new_id(), clock=self.clock, new_id=self.new_id)

    def capture(self):
        recs = [r for p in self.pollers for r in p.poll()]
        self.store.put_changes([change_from_record(t, r, clock=self.clock) for t, r in recs])
        process_objects(self.store, self.raw_s3, self.tap.drain())
        return recs

    def put_obj(self, deploy, key, body):
        with self.ctx(deploy):
            return self.s3.put_object(Bucket=BUCKET, Key=key, Body=body.encode())

    def del_obj(self, deploy, key):
        with self.ctx(deploy):
            return self.s3.delete_object(Bucket=BUCKET, Key=key)

    def body(self, key):
        try:
            return self.raw_s3.get_object(Bucket=BUCKET, Key=key)["Body"].read().decode()
        except self.raw_s3.exceptions.NoSuchKey:
            return None

    def put(self, deploy, table="products", **item):
        with self.ctx(deploy):
            self.app.put_item(TableName=table, Item=to_ddb(item))

    def get(self, table, pk, sk):
        r = self.raw.get_item(TableName=table, Key=to_ddb({"pk": pk, "sk": sk}), ConsistentRead=True)
        return from_ddb(r.get("Item"))

    def update(self, deploy, pk, sk, expr, values, names=None):
        kw = dict(TableName="products", Key=to_ddb({"pk": pk, "sk": sk}), UpdateExpression=expr,
                  ExpressionAttributeValues=to_ddb(values))
        if names:
            kw["ExpressionAttributeNames"] = names
        with self.ctx(deploy):
            self.app.update_item(**kw)


@pytest.fixture
def env():
    os.environ.setdefault("AWS_ACCESS_KEY_ID", "testing")
    os.environ.setdefault("AWS_SECRET_ACCESS_KEY", "testing")
    os.environ["AWS_DEFAULT_REGION"] = "us-east-1"
    with mock_aws():
        yield Env()
