# Unwrite

**Undo a bad deploy's writes to DynamoDB and S3, keep every legitimate write, and flag the data
that was derived from the bad writes.**

| | |
|---|---|
| **Engineering** | Write provenance on every write · selective recovery by replay · compare-and-set repair under concurrent writes · read lineage across DynamoDB and S3 · event-driven capture on AWS (Streams, S3 events, CloudTrail, Step Functions) |
| **Result** | On real AWS, a bad deploy under live traffic: 0 items left silently wrong, vs. 723–861 for AWS revert-export (2 seeds per method, simulated shop workload). [docs/evaluation.md](docs/evaluation.md#real-aws) |
| **Run it** | [Quick start](#quick-start) · tests: `uv run pytest` · design: [docs/design.md](docs/design.md) · limits: [docs/evaluation.md](docs/evaluation.md#limits-and-threats-to-validity) |

A bad deploy, script or migration writes wrong data while real traffic keeps flowing. The
tools you have today all trade one loss for another:

- **DynamoDB point-in-time restore** rewinds the whole table into a new table. Every
  legitimate write after the restore point is gone, and you still have to cut over.
- **AWS Bulk Executor `revert-export`** (2026) writes each changed item back to its image
  from the start of a time window, with `BatchWriteItem` and no condition. Legitimate writes
  inside the window, and later writes to the same items, are silently overwritten.
- **A fix script written during the incident** is only as good as the person on call.

On S3 the playbook is the same trade: copy back each object's version from before the
incident, and lose every legitimate upload since. None of them knows *which* writes were bad,
none is safe to run while traffic continues, and none notices that an order placed at a price
of $0 was derived from the bad data.

Unwrite does three things differently:

1. **It knows who wrote what.** A botocore hook stamps every DynamoDB item and S3 object write
   with its deploy, request, and the versions the request read, in either store. Provenance
   rides on the write itself, at about 25 µs of client CPU per call. Scripts that bypass the
   hook are attributed from CloudTrail data events, by IAM principal.
2. **It replays instead of rewinding.** For each item the bad deploy touched, Unwrite replays
   the item's history with the bad changes removed. Later absolute writes are kept, relative
   writes (`stock -= 1`) are rebased onto the corrected value, and writes that visibly depend
   on bad data are escalated rather than guessed.
3. **It never overwrites what it has not seen.** Every repair is a compare-and-set on the
   version it planned against: a condition on the item's write id, or `If-Match` on the
   object's ETag. When a write lands mid-repair, the item is re-planned instead of clobbered. Lineage from the bad versions finds downstream items and sorts them into an
   *act-now* list (they copied a wrong value) and a *watchlist* (they read bad data but carry
   no visible trace of it).

## How it runs on AWS

```
app (boto3 + unwrite.provenance)
   │ items stamped with _uw, objects with x-amz-meta-uw = {write id, deploy, request, reads}
   ▼
DynamoDB tables ──Streams (NEW_AND_OLD_IMAGES)──────────▶ capture Lambda ──────┐
versioned S3 bucket ──EventBridge──▶ SQS ──▶ object capture Lambda ────────────┤
                                (HeadObject + ListObjectVersions per event)    ▼
CloudTrail data events ──EventBridge──▶ SQS ──▶ attribution Lambda ──▶ history table
                                                 (per-item history, by-deploy and by-principal index,
                                                  reverse lineage edges, delete receipts)
unwrite plan --deploy v42 | --principal <role session ARN>  ──▶ plan.json (actions + escalations)
unwrite apply   ──▶ S3 JSONL ──▶ Step Functions Distributed Map ──▶ executor Lambdas
                     (CAS on _uw.w or If-Match on the ETag, re-plan on conflict, AIMD rate limit)
unwrite verify  ──▶ re-plan must be empty; lineage re-walked for stragglers
```

Everything is AWS-native and defined in [`infra/app.py`](infra/app.py) (CDK).

## Quick start

```bash
uv sync --all-groups
uv run pytest                                   # unit tests (moto)
uv run python -m eval.run --seeds 5             # simulation matrix -> results/sim/runs.jsonl
uv run python -m eval.report results/main       # tables

cd infra && cdk deploy UnwriteDemo              # AWS stack (history, capture, executor, demo tables)
uv run python -m eval.aws_run --method unwrite --scenario S4   # an incident end to end on real AWS
uv run unwrite plan --history <HistoryTable> --deploy v42 --out plan.json
uv run unwrite apply --history <HistoryTable> --plan plan.json --state-machine <arn> --bucket <bucket>
```

Instrumenting an application:

```python
from unwrite.provenance import instrument, instrument_s3, request_context
ddb = instrument(boto3.client("dynamodb"), receipts_table=HISTORY_TABLE)
s3 = instrument_s3(boto3.client("s3"), ddb, receipts_table=HISTORY_TABLE)
with request_context(deploy=os.environ["DEPLOY_ID"]):
    handle(request, ddb, s3)
```

## Evaluation

<!-- results:start -->
| silent errors (items left wrong, unflagged) | S1 bad deploy | S2 wrong-tenant script | S3 bad migration | S4 DynamoDB + S3 release |
|---|---|---|---|---|
| DynamoDB PITR restore (S3: copy back versions) | 315 | 356.8 | 290.8 | 281.4 |
| AWS Bulk Executor revert-export | 245.6 | 266.6 | 198.8 | 212.2 |
| **Unwrite** | **0** | **0** | **0** | **0** |

Simulation, mean of 5 seeds, repair running while traffic continues. On the deployed AWS stack
(8 concurrent traffic threads, repair through Step Functions), items left silently wrong per run:
S1 bad deploy: revert-export 723–861, Unwrite 0; S2 wrong-tenant script: revert-export 520–560, Unwrite 0; S4 one release breaks DynamoDB items and S3 objects: revert-export 490–510, Unwrite 0. Details: [docs/evaluation.md](docs/evaluation.md).
<!-- results:end -->

Design and rationale: [docs/design.md](docs/design.md).
