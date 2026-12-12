"""Turn DynamoDB Stream records and S3 events into history changes.

DynamoDB: works for both the Lambda event shape (Streams trigger) and records fetched with
GetRecords (local polling / tests).

S3: object events arrive through EventBridge (here via SQS, in batches). They are unordered and
carry neither the old nor the new object's metadata, so capture reads both: the new version's
stamp with HeadObject, and the version it replaced with one ListObjectVersions call that starts
right after the new version (versions of a key are listed newest first). The event's
`sequencer` orders changes per key, which is all the planner needs.

Processing is idempotent: keys in the history store are derived from the item (or object) and
its sequence number, so redelivered or reordered events are safe.
"""

from __future__ import annotations

import datetime as dt
import json
from typing import Any, Callable, Iterable

from .history import HistoryStore
from .model import UW, Change, from_ddb, item_ref, object_table, stamp_of
from .provenance import decode_stamp


def _approx_ms(v: Any) -> int:
    if isinstance(v, dt.datetime):
        return int(v.timestamp() * 1000)
    return int(float(v) * 1000)


def change_from_record(table: str, rec: dict[str, Any], clock: Callable[[], int] | None = None) -> Change:
    d = rec["dynamodb"]
    key = from_ddb(d["Keys"]) or {}
    old = from_ddb(d.get("OldImage"))
    new = from_ddb(d.get("NewImage"))
    op = rec["eventName"]
    seq = int(d["SequenceNumber"])
    stamp = stamp_of(new) if op != "REMOVE" else {}
    if stamp:
        ts = int(stamp["t"])
    elif clock is not None:
        ts = clock()
    else:
        ts = _approx_ms(d.get("ApproximateCreationDateTime", 0))
    return Change(
        table=table,
        key=key,
        ref=item_ref(table, key),
        seq=seq,
        ts=ts,
        op=op,
        old=old,
        new=new,
        write_id=stamp.get("w"),
        deploy=stamp.get("d"),
        request=stamp.get("r"),
        reads=list(stamp.get("rs", [])),
        reads_overflow=bool(stamp.get("ro", False)),
        relative=list(stamp.get("rel", [])),
        attribution="stamp" if stamp else ("none" if op != "REMOVE" else "pending"),
    )


def table_from_arn(arn: str) -> str:
    # arn:aws:dynamodb:region:acct:table/NAME/stream/LABEL
    return arn.split(":table/", 1)[1].split("/", 1)[0]


def process(store: HistoryStore, records: Iterable[tuple[str, dict[str, Any]]],
            clock: Callable[[], int] | None = None, watch: bool = False) -> int:
    changes = [change_from_record(t, r, clock) for t, r in records]
    store.put_changes(changes)
    if watch:
        from .watch import check

        check(store, changes)
    return len(changes)


def lambda_handler(event: dict[str, Any], context: Any, store: HistoryStore | None = None) -> dict[str, Any]:
    """Entry point for a DynamoDB Streams-triggered Lambda."""
    import os

    import boto3

    store = store or HistoryStore(boto3.client("dynamodb"), os.environ["UNWRITE_HISTORY_TABLE"])
    recs = [(table_from_arn(r["eventSourceARN"]), r) for r in event.get("Records", [])]
    n = process(store, recs, watch=os.environ.get("UNWRITE_WATCH", "1") != "0")
    return {"processed": n}


class StreamPoller:
    """Local stand-in for the Streams → Lambda trigger: polls every shard of a stream."""

    def __init__(self, streams: Any, stream_arn: str, table: str):
        self.streams = streams
        self.arn = stream_arn
        self.table = table
        self.iterators: dict[str, str | None] = {}
        self._polls = 0

    def _refresh_shards(self) -> None:
        self._polls += 1
        if self.iterators and self._polls % 200:
            return  # shards change rarely; re-describe periodically
        desc = self.streams.describe_stream(StreamArn=self.arn)["StreamDescription"]
        for sh in desc["Shards"]:
            sid = sh["ShardId"]
            if sid not in self.iterators:
                self.iterators[sid] = self.streams.get_shard_iterator(
                    StreamArn=self.arn, ShardId=sid, ShardIteratorType="TRIM_HORIZON"
                )["ShardIterator"]

    def poll(self, limit: int | None = None) -> list[tuple[str, dict[str, Any]]]:
        self._refresh_shards()
        out: list[tuple[str, dict[str, Any]]] = []
        for sid, it in list(self.iterators.items()):
            while it:
                kw: dict[str, Any] = {"ShardIterator": it}
                if limit is not None:
                    kw["Limit"] = max(1, limit - len(out))
                resp = self.streams.get_records(**kw)
                recs = resp.get("Records", [])
                out.extend((self.table, r) for r in recs)
                it = resp.get("NextShardIterator")
                self.iterators[sid] = it
                if not recs or (limit is not None and len(out) >= limit):
                    break
        return out


# ------------------------------------------------------------------------------ S3

SEQUENCER_HEX = 32  # sequencers are compared after right-padding with zeros (S3 docs)


def sequence_of(sequencer: str) -> int:
    return int(sequencer.ljust(SEQUENCER_HEX, "0")[:SEQUENCER_HEX], 16)


def _iso_ms(t: str) -> int:
    return int(dt.datetime.fromisoformat(t.replace("Z", "+00:00")).timestamp() * 1000)


def object_image(s3: Any, bucket: str, key: str, version: str) -> dict[str, Any] | None:
    """One object version as a history image. `content` identifies the bytes: a repair copy
    carries the content id of the version it restored, so comparing contents is exact even
    where ETags are not content hashes (SSE-KMS, multipart)."""
    try:
        h = s3.head_object(Bucket=bucket, Key=key, VersionId=version)
    except s3.exceptions.ClientError as e:
        if e.response["Error"]["Code"] in ("404", "405", "NoSuchKey", "NoSuchVersion", "MethodNotAllowed"):
            return None  # a delete marker, or a version deleted permanently
        raise
    stamp = decode_stamp(h.get("Metadata"))
    img: dict[str, Any] = {"key": key, "content": stamp.get("cv") or version, "etag": h["ETag"],
                           "size": h.get("ContentLength", 0), "version": version}
    if stamp:
        img[UW] = stamp
    return img


def predecessor(s3: Any, bucket: str, key: str, version: str) -> dict[str, Any] | None:
    """The version this one replaced: None if it was the first, or followed a delete marker."""
    r = s3.list_object_versions(Bucket=bucket, Prefix=key, KeyMarker=key, VersionIdMarker=version, MaxKeys=1)
    for v in r.get("Versions", []):
        if v["Key"] == key:
            return object_image(s3, bucket, key, v["VersionId"])
    return None


def change_from_object_event(s3: Any, event: dict[str, Any]) -> Change | None:
    """An EventBridge S3 event ("Object Created" / "Object Deleted") as a history change."""
    d = event["detail"]
    bucket, obj = d["bucket"]["name"], d["object"]
    key, version = obj["key"], obj.get("version-id")
    if not version:
        return None  # versioning is off: there is nothing to restore from
    kind = event.get("detail-type")
    if kind == "Object Created":
        new = object_image(s3, bucket, key, version) or {
            "key": key, "content": version, "etag": obj.get("etag"), "size": obj.get("size", 0), "version": version}
        old = predecessor(s3, bucket, key, version)
        op = "MODIFY" if old else "INSERT"
    elif kind == "Object Deleted" and d.get("deletion-type") == "Delete Marker Created":
        new, old, op = None, predecessor(s3, bucket, key, version), "REMOVE"
        if old is None:
            return None  # deleting a key that did not exist changes nothing
    else:
        return None  # permanent deletion of a version: outside what can be reverted
    stamp = stamp_of(new)
    table, k = object_table(bucket), {"key": key}
    return Change(
        table=table, key=k, ref=item_ref(table, k), seq=sequence_of(obj["sequencer"]),
        ts=int(stamp["t"]) if stamp.get("t") else _iso_ms(event["time"]),
        op=op, old=old, new=new, write_id=stamp.get("w"), deploy=stamp.get("d"),
        request=stamp.get("r") or d.get("request-id"),  # unstamped: S3's id, which CloudTrail logs too
        reads=list(stamp.get("rs", [])), reads_overflow=bool(stamp.get("ro", False)),
        attribution="stamp" if stamp else ("none" if op != "REMOVE" else "pending"), version=version,
    )


def process_objects(store: HistoryStore, s3: Any, events: Iterable[dict[str, Any]], watch: bool = False,
                    threads: int = 1) -> int:
    """Each event costs two or three S3 calls; a Lambda batch runs them on `threads` threads."""
    events = list(events)
    if threads > 1 and len(events) > 1:
        from concurrent.futures import ThreadPoolExecutor

        with ThreadPoolExecutor(min(threads, len(events))) as pool:
            found = list(pool.map(lambda e: change_from_object_event(s3, e), events))
    else:
        found = [change_from_object_event(s3, e) for e in events]
    changes = [c for c in found if c is not None]
    if changes:
        store.put_changes(changes)
        if watch:
            from .watch import check

            check(store, sorted(changes, key=lambda c: (c.ref, c.seq)))
    return len(changes)


def s3_lambda_handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    """Entry point for S3 events: EventBridge -> SQS -> Lambda (or EventBridge -> Lambda)."""
    import os

    import boto3
    from botocore.config import Config

    store = HistoryStore(boto3.client("dynamodb"), os.environ["UNWRITE_HISTORY_TABLE"])
    if "detail-type" in event:
        events = [event]
    else:
        events = [json.loads(r["body"]) for r in event.get("Records", [])]
    s3 = boto3.client("s3", config=Config(max_pool_connections=32))
    n = process_objects(store, s3, events, watch=os.environ.get("UNWRITE_WATCH", "1") != "0", threads=16)
    return {"processed": n}
