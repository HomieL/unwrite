"""Provenance overhead on real DynamoDB: latency of instrumented vs plain writes, and stamp size.

    uv run python bench/overhead.py results/aws-outputs.json
"""
import json, statistics, sys, time, uuid
from decimal import Decimal

import boto3

from unwrite.model import to_ddb
from unwrite.provenance import instrument, request_context

N = 400


def pct(xs, p):
    xs = sorted(xs)
    return xs[min(len(xs) - 1, int(p / 100 * len(xs)))]


def main(outputs: str) -> None:
    o = json.load(open(outputs))["UnwriteDemo"]
    table, hist = o["ProductsTable"], o["HistoryTable"]
    plain = boto3.client("dynamodb")
    inst = instrument(boto3.client("dynamodb"), receipts_table=hist)
    run = uuid.uuid4().hex[:6]
    res = {}
    for name, client in (("plain", plain), ("instrumented", inst)):
        for op in ("put", "update", "get_then_update"):
            lat = []
            for i in range(N):
                k = {"pk": f"bench-{run}", "sk": f"{name}-{i % 50}"}
                with request_context("bench"):
                    t = time.perf_counter()
                    if op == "put":
                        client.put_item(TableName=table, Item=to_ddb({**k, "price": Decimal(i), "title": "x" * 40}))
                    elif op == "update":
                        client.update_item(TableName=table, Key=to_ddb(k), UpdateExpression="ADD stock :d",
                                           ExpressionAttributeValues={":d": {"N": "1"}})
                    else:
                        client.get_item(TableName=table, Key=to_ddb(k))
                        client.update_item(TableName=table, Key=to_ddb(k), UpdateExpression="SET price = :p",
                                           ExpressionAttributeValues={":p": {"N": str(i)}})
                    lat.append((time.perf_counter() - t) * 1000)
            res[f"{name}/{op}"] = {"p50_ms": round(statistics.median(lat), 2), "p99_ms": round(pct(lat, 99), 2)}
    with request_context("bench") as ctx:
        ctx.reads.update({uuid.uuid4().hex: None for _ in range(3)})
        stamp = ctx.stamp(["stock"])
    res["stamp_bytes_with_3_reads"] = len(json.dumps(stamp))
    print(json.dumps(res, indent=1))
    json.dump(res, open("results/aws-overhead.json", "w"), indent=1)


if __name__ == "__main__":
    main(sys.argv[1])
