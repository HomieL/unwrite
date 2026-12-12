# Status — 2026-12-12

Public at https://github.com/HomieL/unwrite.

## Done
- Library: provenance hooks for DynamoDB and S3 (stamp in `_uw` / `x-amz-meta-uw`, reads recorded
  across both stores), Streams capture and S3 event capture (EventBridge → SQS → Lambda, predecessor
  version via `ListObjectVersions`, per-key order via `sequencer`), history store, planner (replay
  without bad changes, relative-write rebase, attribute-level escalation of derived values,
  whole-value replay for objects, dirty-version lineage with act-now/watchlist tiers, parallel
  history reads), CAS executor with re-plan (DynamoDB condition on `_uw.w`; S3 `CopyObject` /
  `DeleteObject` with `If-Match` or `If-None-Match: *`, checked on a real bucket), incident watch,
  PITR and revert-export baselines (S3: copy back versions), CLI. 39 unit tests.
- CloudTrail attribution (`unwrite.trail`): data events for the watched tables and bucket →
  EventBridge → SQS → Lambda → `ct#` records indexed by principal; `--principal <session ARN>`
  selects an uninstrumented script's writes (DynamoDB joined by key, operation kind and time;
  S3 joined exactly by request id). Record shapes checked against real CloudTrail logs
  (BatchWriteItem logs `requestItems` as a list of `{operation, tableName, key}`).
- Simulation (`eval/`): products/orders/search plus a versioned bucket (media uploads, in-place
  watermarking, listing pages built from products), S1–S4, 8 methods, 160 runs in `results/main`,
  race sweep in `results/race`.
- AWS: `UnwriteDemo` deployed (us-east-1): Streams and S3 events → capture Lambdas → history;
  CloudTrail → attribution Lambda; Step Functions Distributed Map (concurrency 8, throttle retry)
  → executor Lambdas. Real runs in `results/aws` (S1, S2 uninstrumented, S4; 2 seeds per method).
- Reports are generated, never hand-copied: `uv run python -m eval.write_report` writes
  `docs/evaluation.md` and the README results block.

## Headline (all from the current code)
- Simulation, silent errors (mean of 5 seeds): PITR 315 / 357 / 291 / 281, revert-export
  246 / 267 / 199 / 212, Unwrite 0 / 0 / 0 / 0 for S1 / S2 / S3 / S4; Unwrite loses 0 good writes;
  contamination recall 100% (any tier). S4 without CAS: 1.8.
- Concurrent repair: Unwrite 0 at every pressure; without CAS 5.2 → 8.6 → 15.6 (S1).
- Real AWS, S1: revert-export 723–861 silent errors, Unwrite 0; plan 5–10 s, execution ~5 s.
- Real AWS, S4 (one release breaks DynamoDB items and S3 objects): revert-export 490–510 silent
  errors, Unwrite 0; plan 3.6–4.0 s, execution 4.8–6.0 s, 37–40 races re-planned, 29–35 object
  repairs per run.
- Real AWS, S2 with the cleanup script uninstrumented, as its own IAM role, next to an
  uninstrumented legacy service that restocks the same items moments earlier: all 230 deletes
  (119 + 111) attributed to the script's role session from CloudTrail, none confused with the
  legacy writes; Unwrite 0 silent errors and keeps every legacy restock, revert-export 520–560.
  CloudTrail event → attribution record p50 6–12 s.
- Capture lag: DynamoDB Streams p50 ~250 ms, p99 0.6–1.1 s; S3 events p50 6–12 s, p99 22–30 s
  (most of it is S3 → EventBridge delivery). PITR restore of a small table: 3.0 min before any
  cutover. Hook cost ~25 µs per call.

## Next
- Shorten the watchlist (record the attributes a request used, not just the items it read).
- Cut S3 capture lag (event notifications straight to SQS instead of through EventBridge).
- Multipart copy for objects over 5 GB.

## Known limits
1. The S3 (bad migration) watchlist is long (≈131 items, ≈13 really wrong). Ideas: record the attributes a
   request projected; age items off the watchlist once their readers are re-derived.
2. Relaxed trust cuts the S3 act-now list 22.6 → 8.2 but costs 7 silent errors; off by default.
3. Objects: a cross-store derivation (a listing page built from a bad price) is only on the
   watchlist, because object contents are not compared by value. ETag guards miss a concurrent
   upload of byte-identical content. Objects over 5 GB need a multipart copy (not implemented).
4. CloudTrail joins for DynamoDB are by key, kind and time at one-second precision; an item whose
   current version is unstamped cannot be guarded by write id and is escalated (`UNVERSIONED`).

## AWS resources
Idle cost is near zero. Remove with `cd infra && cdk destroy UnwriteDemo`. The Lambda account
concurrency limit is 10 (new-account default); the map is capped at 8.
