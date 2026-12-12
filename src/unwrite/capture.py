"""Turn DynamoDB Stream records into history changes.

Works for both the Lambda event shape (Streams trigger) and records fetched with
GetRecords (local polling / tests). Processing is idempotent: keys in the history store
are derived from the item and its stream sequence number.
"""

from __future__ import annotations

import datetime as dt
from typing import Any, Callable, Iterable

from .history import HistoryStore
from .model import Change, from_ddb, item_ref, stamp_of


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
