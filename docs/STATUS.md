# Status — 2026-12-12

Public at https://github.com/HomieL/unwrite.

## Done
- Library: provenance hooks, Streams capture, history store, planner (replay without bad changes,
  relative-write rebase, attribute-level escalation of derived values, dirty-version lineage with
  act-now/watchlist tiers, parallel history reads), CAS executor with re-plan, incident watch
  (live contamination flags, followed through reads and same-item succession), PITR and
  revert-export baselines, CLI. 27 unit tests.
- Simulation (`eval/`): products/orders/search, three title-edit modes, a search indexer with
  transformed derivations, S1/S2/S3, 8 methods, 120 runs in `results/main`, race sweep in
  `results/race`.
- AWS: `UnwriteDemo` deployed (us-east-1): Streams → capture Lambda (watch on) → history;
  Step Functions Distributed Map (concurrency 8, throttle retry) → executor Lambdas. Real runs in
  `results/aws` (2 seeds per method), PITR restore timing, hook cost.
- Reports are generated, never hand-copied: `uv run python -m eval.write_report` writes
  `docs/evaluation.md` and the README results block.

## Headline (all from the current code)
- Simulation, silent errors (mean of 5 seeds): PITR 315 / 357 / 291, revert-export 246 / 267 / 199,
  Unwrite 0 / 0 / 0 for S1 / S2 / S3; Unwrite loses 0 good writes; contamination recall 100%.
- Concurrent repair: Unwrite 0 at every pressure; without CAS 5.2 → 8.6 → 15.6 (S1).
- Real AWS (S1): revert-export 723–861 silent errors, Unwrite 0; plan 5–10 s, Step Functions
  execution ~5 s, 38–52 races re-planned; capture lag p50 ~255 ms, p99 0.6–0.9 s.
- PITR restore of a small table: 3.0 min before any cutover. Hook cost ~25 µs per call.

## Next: finish by 2026-12-13 (the resume already describes this)
The resume sent on 2026-12-12 describes the finished project. These must be built and measured,
end to end on AWS, before the claims are true:
1. **S3 objects.** Versioned buckets; provenance in object metadata via the same botocore hook;
   history captured from S3 events (EventBridge) next to the Streams history; the planner treats an
   object as an item with whole-value writes; repairs are conditional writes (`If-Match` on the
   current ETag, re-plan on 412). One plan covers a deploy that wrote to both stores. Add an S3
   incident to the simulation and a revert-to-window-start baseline.
2. **Unstamped writes via CloudTrail.** A script that bypasses the instrumented client is still
   selectable: CloudTrail data events (EventBridge) are joined to unstamped stream records by table,
   key and time, and attributed by IAM principal/session. Measure attribution accuracy and silent
   errors for S2 run as an uninstrumented script.
3. Update the README, docs/evaluation.md (generated), the portfolio case study and the GitHub
   profile once 1–2 land; then they may mention S3 and CloudTrail.

## Known limits
1. The S3-scenario watchlist is long (≈131 items, ≈13 really wrong). Ideas: record the attributes a
   request projected; age items off the watchlist once their readers are re-derived.
2. Relaxed trust cuts the S3 act-now list 22.6 → 8.2 but costs 7 silent errors; off by default.

## AWS resources
Idle cost is near zero. Remove with `cd infra && cdk destroy UnwriteDemo`. The Lambda account
concurrency limit is 10 (new-account default); the map is capped at 8.
