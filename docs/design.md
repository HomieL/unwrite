# Unwrite: design

## Problem

A bad deploy, script, or migration writes wrong data into production. Today a team on
AWS serverless has three options, and all of them lose something:

| Option | What it does | What it loses |
|---|---|---|
| DynamoDB point-in-time restore | Restores the whole table to time T into a **new** table | Every legitimate write after T, plus a cutover |
| AWS Bulk Executor `revert-export` (2026) | For every item changed in a time window, writes back its image from the start of the window, unconditionally (`BatchWriteItem`, "no condition support") | Legitimate writes inside the window, and later writes to the same items, are silently overwritten |
| A hand-written fix script during the incident | Whatever the on-call engineer gets right at 3 a.m. | Unknown; nothing checks it |

None of them can say **which** writes were bad, none of them is safe while traffic keeps
flowing, and none of them knows that an order placed at a price of $0 was *derived* from
the bad data. Atlassian's April 2022 outage is the shape of the problem: a script with the
wrong IDs deleted ~400 customers' sites, and because the data shared stores with healthy
customers, restoring it took up to two weeks of manual extraction.

## Goal

After a bad change, undo **exactly** that change's effects on DynamoDB, keep every
legitimate write, flag downstream data derived from the bad writes, and never silently
overwrite anything. Do it in minutes, with a plan a human can review before it runs.

**Primary metric: silent errors** — items that end in a wrong state *without* being flagged
for a human. A tool may escalate; it may not be silently wrong.

Non-goals (v1): S3 objects (planned next), cross-account, undoing external side effects
(charges, emails). Those become a compensation list, never an automatic action.

## How it works

### 1. Provenance at write time (`unwrite.provenance`)
A botocore event hook stamps every write with a reserved map attribute `_uw`:

| field | meaning |
|---|---|
| `w` | unique write id |
| `d` | deploy / job id (e.g. `v42`, `script:cleanup-1211`) |
| `r` | request id |
| `t` | client timestamp (ms) |
| `rs` | write ids of the item versions this request **read** before writing (lineage) |
| `rel` | attributes this write changed *relatively* (`ADD x :n`, `SET x = x + :n`) |

No extra round trips: the stamp rides on the write itself, so provenance is atomic with the
data. Reads add `_uw` to projections and record the version ids they saw.

Deletes cannot carry a stamp, so the hook writes a **delete receipt**. Single-item deletes
use `ReturnValues=ALL_OLD` and record the exact version deleted (exact attribution). Batch
and transactional deletes record key + time and are matched approximately; the plan says so.

### 2. History (`unwrite.capture`, `unwrite.history`)
DynamoDB Streams (`NEW_AND_OLD_IMAGES`) → Lambda → a single-table history store in
DynamoDB:

- `h#<item>` / `<sequence>`: every change, ordered per item (Streams guarantees per-item order
  and exactly-once delivery; Lambda retries are absorbed because keys are deterministic).
- `d#<deploy>` (sparse GSI): every change and delete receipt made by a deploy.
- `rd#<write id>`: reverse lineage edges, "who read this version".

### 3. Plan (`unwrite.planner`)
Input: a selector (deploy id, request ids, or a time window when nothing better exists).
For each item the bad writes touched, replay its history **skipping the bad changes**:

- an absolute good write sets the attribute;
- a relative good write (`stock -= 1`) is **rebased** onto the corrected value;
- a good write that read a bad version *and* changed an attribute the bad change also changed
  is not trusted: the item is escalated (`DERIVED_CONFLICT`);
- item-level clashes (bad delete then good re-create) are escalated.

The result is the target state per item. If it differs from the current state, the plan
contains a minimal `UpdateItem` / `PutItem` / `DeleteItem` guarded by the current version.
Lineage edges are followed from the bad write ids to find **contaminated** items written by
requests that read bad data; those go on a compensation list.

### 4. Execute (`unwrite.executor`)
Every action is a compare-and-set on `_uw.w`. If a new write lands between planning and
execution, the write fails instead of clobbering it, the item is re-planned from fresh
history, and retried. Repair writes carry their own provenance (`d = unwrite:<plan>`), so a
repair can itself be reverted with the same tool. On AWS, plans are sharded to S3 and run by
a Step Functions Distributed Map with adaptive (AIMD) rate limiting.

### 5. Verify
After execution the same selector is planned again: it must produce no actions, and lineage
is re-walked to catch contaminated writes that happened during the repair.

## Evaluation protocol

Code is cheap; the evaluation is the product. Everything below is reproducible from a seed.

**World.** A multi-tenant shop on DynamoDB (`products`, `orders`) driven through the real
botocore stack (moto locally, real AWS for latency and scale numbers). Good traffic:
customers place orders (read price → write order → `ADD stock -qty`), merchants set prices,
edit titles by read-modify-write `PutItem` (half set a new title, half append to the
current one), restock.

**Oracle.** A model of the *intended* state that applies only the good operations' intents
(e.g. an order's price is the true price at that moment). It also records ground truth:
which writes were bad and which orders were derived from bad reads.

**Incidents.**
- `S1 bad-deploy`: deploy `v42` sets `price = 0` for one category; traffic continues.
- `S2 wrong-id-script`: a cleanup script deletes products and orders of the wrong tenants
  with `BatchWriteItem`.
- `S3 bad-migration`: a migration rewrites titles and drops an attribute, while merchants
  keep editing the same items.

**Repair under fire.** The incident is detected after more traffic; the repair runs while
live traffic keeps writing (interleaved deterministically). History capture can lag.

**Methods.** `pitr` (state at incident start, whole table), `revert-export` (faithful
re-implementation: items changed in the incident window go back to their window-start image,
unconditionally), `unwrite`, and ablations `unwrite-nocas`, `unwrite-nomerge`. The
baselines are given the exact incident window; `unwrite` is given only the deploy id.

**Metrics.** silent errors (split into residual bad data and lost good writes),
escalations and how many were justified, recall and precision of contaminated orders,
repair writes and collateral writes, attribution accuracy for deletes.
