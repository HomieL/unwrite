"""Client-side CPU cost of the provenance hooks, with the network removed (botocore Stubber).

    uv run python bench/hook_cost.py
"""

import json
import time

import boto3
from botocore.stub import Stubber

from unwrite.model import to_ddb
from unwrite.provenance import instrument, request_context

N = 3000
ITEM = to_ddb({"pk": "t01", "sk": "sku001", "price": 42, "stock": 17, "title": "Blue ceramic mug, 12 oz",
               "desc": "Dishwasher safe. " * 4, "category": "C1"})


def bench(client, op: str) -> float:
    stub = Stubber(client)
    for _ in range(N):
        if op == "put":
            stub.add_response("put_item", {})
        else:
            stub.add_response("get_item", {"Item": {**ITEM, "_uw": {"M": {"w": {"S": "abc"}}}}})
            stub.add_response("update_item", {})
    stub.activate()
    t = time.perf_counter()
    for i in range(N):
        with request_context("bench"):
            if op == "put":
                client.put_item(TableName="t", Item=dict(ITEM))
            else:
                client.get_item(TableName="t", Key={"pk": {"S": "t01"}, "sk": {"S": "sku001"}})
                client.update_item(TableName="t", Key={"pk": {"S": "t01"}, "sk": {"S": "sku001"}},
                                   UpdateExpression="ADD stock :d", ExpressionAttributeValues={":d": {"N": "-1"}})
    stub.deactivate()
    return (time.perf_counter() - t) / N * 1e6  # microseconds per op


def main() -> None:
    res = {}
    for op in ("put", "get_then_update"):
        plain = bench(boto3.client("dynamodb", region_name="us-east-1"), op)
        inst = bench(instrument(boto3.client("dynamodb", region_name="us-east-1"), receipts_table="h"), op)
        res[op] = {"plain_us": round(plain), "instrumented_us": round(inst), "overhead_us": round(inst - plain)}
    print(json.dumps(res, indent=1))
    json.dump(res, open("results/hook-cost.json", "w"), indent=1)


if __name__ == "__main__":
    main()
