# Unwrite

**Undo a bad deploy's writes to DynamoDB, keep every legitimate write, and flag the data that
was derived from the bad writes.**

A bad deploy, script or migration writes wrong data while real traffic keeps flowing. The
tools you have today all trade one loss for another:

- **DynamoDB point-in-time restore** rewinds the whole table into a new table. Every
  legitimate write after the restore point is gone, and you still have to cut over.
- **AWS Bulk Executor `revert-export`** (2026) writes each changed item back to its image
  from the start of a time window, with `BatchWriteItem` and no condition. Legitimate writes
  inside the window, and later writes to the same items, are silently overwritten.
- **A fix script written during the incident** is only as good as the person on call.

None of them knows *which* writes were bad, none is safe to run while traffic continues, and
none notices that an order placed at a price of $0 was derived from the bad data.

Unwrite does three things differently:

1. **It knows who wrote what.** A botocore hook stamps every write with its deploy, request,
   and the versions the request read. Provenance rides on the write itself, at about 25 µs of
   client CPU per call.
2. **It replays instead of rewinding.** For each item the bad deploy touched, Unwrite replays
   the item's history with the bad changes removed. Later absolute writes are kept, relative
   writes (`stock -= 1`) are rebased onto the corrected value, and writes that visibly depend
   on bad data are escalated rather than guessed.
3. **It never overwrites what it has not seen.** Every repair is a compare-and-set on the
   version it planned against. When a write lands mid-repair, the item is re-planned instead of
   clobbered. Lineage from the bad versions finds downstream items and sorts them into an
   *act-now* list (they copied a wrong value) and a *watchlist* (they read bad data but carry
   no visible trace of it).

## How it runs on AWS

```
app (boto3 + unwrite.provenance)
   │ writes stamped with _uw = {write id, deploy, request, reads, relative attrs}
   ▼
DynamoDB tables ──Streams (NEW_AND_OLD_IMAGES)──▶ capture Lambda ──▶ history table
                                                                  (per-item history, by-deploy index,
                                                                   reverse lineage edges, delete receipts)
unwrite plan --deploy v42  ──▶ plan.json (reviewable: actions + escalations)
unwrite apply              ──▶ S3 JSONL ──▶ Step Functions Distributed Map ──▶ executor Lambdas
                                                     (CAS on _uw.w, re-plan on conflict, AIMD rate limit)
unwrite verify             ──▶ re-plan must be empty; lineage re-walked for stragglers
```

Everything is AWS-native and defined in [`infra/app.py`](infra/app.py) (CDK).

## Quick start

```bash
uv sync --all-groups
uv run pytest                                   # unit tests (moto)
uv run python -m eval.run --seeds 5             # simulation matrix -> results/sim/runs.jsonl
uv run python -m eval.report results/main       # tables

cd infra && cdk deploy UnwriteDemo              # AWS stack (history, capture, executor, demo tables)
uv run python -m eval.aws_run --method unwrite  # an incident end to end on real AWS
uv run unwrite plan --history <HistoryTable> --deploy v42 --out plan.json
uv run unwrite apply --history <HistoryTable> --plan plan.json --state-machine <arn> --bucket <bucket>
```

Instrumenting an application:

```python
from unwrite.provenance import instrument, request_context
ddb = instrument(boto3.client("dynamodb"), receipts_table=HISTORY_TABLE)
with request_context(deploy=os.environ["DEPLOY_ID"]):
    handle(request, ddb)
```

## Evaluation

<!-- results:start -->
| silent errors (items left wrong, unflagged) | S1 bad deploy | S2 wrong-tenant script | S3 bad migration |
|---|---|---|---|
| DynamoDB PITR restore | 315 | 356.8 | 290.8 |
| AWS Bulk Executor revert-export | 245.6 | 266.6 | 198.8 |
| **Unwrite** | **0** | **0** | **0** |

Simulation, mean of 5 seeds, repair running while traffic continues. On the deployed AWS stack
(S1, 8 concurrent traffic threads, repair through Step Functions): revert-export left
723–861 items silently wrong, Unwrite 0. Details: [docs/evaluation.md](docs/evaluation.md).
<!-- results:end -->

Design and rationale: [docs/design.md](docs/design.md).
