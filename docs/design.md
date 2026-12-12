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

After a bad change, undo **exactly** that change's effects on DynamoDB and S3, keep every
legitimate write, flag downstream data derived from the bad writes, and never silently
overwrite anything. Do it in minutes, with a plan a human can review before it runs.

**Primary metric: silent errors** — items that end in a wrong state *without* being flagged
for a human. A tool may escalate; it may not be silently wrong.

Non-goals (v1): cross-account, unversioned buckets, undoing external side effects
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

**S3.** The same hook, registered on an S3 client, puts the stamp in user metadata
(`x-amz-meta-uw`, compact JSON, read set capped to stay inside the 2 KB metadata limit). A
`CopyObject` reads its source first, so a copy's lineage includes the version it came from,
and keeps the source's metadata and content headers as `COPY` would. `GetObject` and
`HeadObject` add the version's write id to the request's read set, so lineage crosses stores:
an order that read a broken media file, or a listing page built from a bad price, is found
the same way as an order that read a bad price. A delete on a versioned bucket creates a
delete marker; its receipt names the marker's version id, so S3 deletes are attributed
exactly.

**Writes that bypass the hook.** A script run with a plain boto3 client leaves no stamp and
no receipt. CloudTrail data events still record each call's IAM principal (for an assumed
role, the role session), time and key. A trail scoped to the watched tables and bucket sends
them through EventBridge to a Lambda that stores one attribution record per written key
(`unwrite.trail`). A plan can then select `--principal <session ARN>`. DynamoDB stream
records carry no request id, so records are joined to unstamped changes by key, operation
kind and time (both clocks have one-second precision; each record explains one change,
nearest first, and stamped changes consume their own records first). S3 events carry the
request id that CloudTrail logs, so object writes are joined exactly.

### 2. History (`unwrite.capture`, `unwrite.history`)
DynamoDB Streams (`NEW_AND_OLD_IMAGES`) → Lambda → a single-table history store in
DynamoDB:

- `h#<item>` / `<sequence>`: every change, ordered per item (Streams guarantees per-item order
  and exactly-once delivery; Lambda retries are absorbed because keys are deterministic).
- `d#<deploy>` (sparse GSI): every change and delete receipt made by a deploy.
- `rd#<write id>`: reverse lineage edges, "who read this version".
- `ct#<item>` and `p#<principal>` (same GSI): CloudTrail attribution records.

S3: object events reach the same store through EventBridge → SQS → Lambda. They arrive out
of order and carry no metadata, so capture reads the new version's stamp with `HeadObject`,
and finds the version it replaced with one `ListObjectVersions` call that starts right after
the new version (a key's versions are listed newest first). The event's `sequencer` orders
changes per key. An object's history image records its version id and a content id: a
repair copy carries the content id of the version it restored, so "is this the right
content" never depends on ETags, which are not content hashes under SSE-KMS or multipart.

### 3. Plan (`unwrite.planner`)
Input: a selector (deploy id, request ids, or a time window when nothing better exists).
For each item the bad writes touched, replay its history **skipping the bad changes**:

- an absolute good write sets the attribute;
- a relative good write (`stock -= 1`) is **rebased** onto the corrected value;
- a good write that read a bad version *and* changed an attribute the bad change also changed
  is not trusted: the item is escalated (`DERIVED_CONFLICT`);
- item-level clashes (bad delete then good re-create) are escalated.

An S3 object is an item whose every write replaces the whole value. Its replay keeps the
content of the last good write, or of the version before the first bad one; a later good write
that read bad data leaves the object for a human (`DERIVED_CONFLICT`), since its content may be
derived from the bad version.

The result is the target state per item. If it differs from the current state, the plan
contains a minimal `UpdateItem` / `PutItem` / `DeleteItem` guarded by the current version.
For an object, the action is a server-side `CopyObject` of the target version, or a
`DeleteObject`.
Lineage edges are followed from the bad write ids to find **contaminated** items written by
requests that read bad data; those go on a compensation list.

### 4. Execute (`unwrite.executor`)
Every action is a compare-and-set on `_uw.w`. For S3 the guard is the object's current
ETag: `CopyObject` and `DeleteObject` with `If-Match`, or `If-None-Match: *` to restore a
deleted object (a delete marker counts as absent). Both were checked on a real bucket: a
mismatch returns 412. If a new write lands between planning and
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
- `S4 cross-store release`: release `v43` zeroes prices in DynamoDB, overwrites merchant
  media in S3 with broken files and deletes some of them, while merchants keep uploading and
  watermarking media (read-modify-write) and a catalog publisher keeps building listing pages
  in S3 from product items.
- `S2` on AWS is also run with the script uninstrumented, as its own IAM role, next to an
  uninstrumented legacy service that restocks the same items moments earlier; Unwrite selects
  the script's writes by principal from CloudTrail.

**Repair under fire.** The incident is detected after more traffic; the repair runs while
live traffic keeps writing (interleaved deterministically). History capture can lag.

**Methods.** `pitr` (state at incident start, whole table), `revert-export` (faithful
re-implementation: items changed in the incident window go back to their window-start image,
unconditionally), `unwrite`, and ablations `unwrite-nocas`, `unwrite-nomerge`. The
baselines are given the exact incident window; `unwrite` is given only the deploy id.

**Metrics.** silent errors (split into residual bad data and lost good writes),
escalations and how many were justified, recall and precision of contaminated orders,
repair writes and collateral writes, attribution accuracy for deletes.
