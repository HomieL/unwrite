"""Time a real DynamoDB point-in-time restore of the demo Products table, then delete the copy.

This is the PITR baseline's time-to-repair *before* any cutover: the restore lands in a new
table, and the application still has to be pointed at it (or the data copied back).

    uv run python bench/pitr_restore.py results/aws-outputs.json
"""

import json
import sys
import time

import boto3


def main(outputs: str) -> None:
    o = json.load(open(outputs))["UnwriteDemo"]
    src = o["ProductsTable"]
    ddb = boto3.client("dynamodb")
    desc = ddb.describe_table(TableName=src)["Table"]
    target = f"unwrite-pitr-restore-{int(time.time())}"
    t = time.time()
    ddb.restore_table_to_point_in_time(SourceTableName=src, TargetTableName=target,
                                       UseLatestRestorableTime=True, BillingModeOverride="PAY_PER_REQUEST")
    try:
        while ddb.describe_table(TableName=target)["Table"]["TableStatus"] != "ACTIVE":
            time.sleep(5)
        secs = round(time.time() - t, 1)
        res = {"source_items_approx": desc.get("ItemCount"), "source_bytes_approx": desc.get("TableSizeBytes"),
               "restore_seconds": secs, "restore_minutes": round(secs / 60, 1)}
        print(json.dumps(res, indent=1))
        json.dump(res, open("results/aws-pitr-restore.json", "w"), indent=1)
    finally:
        try:
            ddb.delete_table(TableName=target)
        except ddb.exceptions.ResourceNotFoundException:
            pass


if __name__ == "__main__":
    main(sys.argv[1])
