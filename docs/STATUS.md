# Status — checkpoint 2026-12-11

## Done
- Design and evaluation protocol: `docs/design.md`.
- Library (`src/unwrite`): provenance hooks, Streams capture, history store, planner
  (replay without bad changes, relative-write rebase, derived-conflict escalation, dirty-version
  lineage with confirmed/possible contamination tiers), CAS executor with re-plan, PITR and
  revert-export baselines, CLI (`unwrite plan|apply|verify`). 19 unit tests pass.
- Simulation harness (`eval/`): moto world, shop + oracle, incidents S1/S2/S3, 7 methods, scoring,
  `eval/report.py`.
- AWS: stack `UnwriteDemo` **is deployed** in us-east-1. End-to-end smoke
  test passed on real AWS (Streams → capture Lambda → plan → Step Functions Distributed Map →
  guarded write; the bad price was restored and a concurrent sale was kept).

## Results so far (partial; runs were stopped at the checkpoint)
`results/main` — S1 complete (5 seeds); S2 has 1 seed; S3 not run yet.

S1 (bad deploy sets price = 0 while traffic continues), mean of 5 seeds:

| method | silent errors | good writes lost | derived orders unflagged | repair writes |
|---|---|---|---|---|
| PITR restore | 325.4 | 224 | 101.4 | 297 |
| AWS revert-export | 256.4 | 153.4 | 103 | 196.6 |
| Unwrite, time window only | 169 | 96.6 | 72.4 | 176 |
| **Unwrite** | **0** | **0** | **0** (recall 100%, precision 100%) | 36.8 |
| Unwrite without CAS | 2.2 | 1 | 1.2 | 27.6 |
| Unwrite without replay | 70.4 | 0 | 70.4 | 1.4 |

S2 seed 0 (wrong-tenant cleanup script with BatchWriteItem): PITR lost 354 good writes,
revert-export 259, Unwrite 0 with 0 escalations (35/35 batch deletes attributed approximately).

`results/race/lpa0` (overlap 0.9, capture lag 50 ops) is complete; `lpa2` and `lpa5` are not.
Without CAS, S1 had up to 24 silent errors in one seed; with CAS, 0 in every seed.

`results/aws-overhead.json` — provenance overhead on real DynamoDB, **measured from a laptop in
the Bay Area** (so ~70 ms is network). p50 +3.5 ms put, +4.3 ms update; stamp ≈ 250 bytes with 3
reads. Re-measure in-region (from a Lambda) before quoting.

## Known issues / next
1. Finish runs: `uv run python -m eval.run --seeds 5 --out results/main` (S2, S3), then the race
   sweep for live-per-action 2 and 5 (see the loop in the commit history / below).
2. S3 sends ~107 items to a human but only ~27 needed one: the POSSIBLY_CONTAMINATED tier and
   title edits that set a fresh value after the migration. Ideas: record which attributes a request
   read (projection) to sharpen lineage; treat RMW writes whose changed attribute does not depend
   on the bad value as trusted.
3. AWS evaluation (`eval/aws_run.py`, not written): make `Shop` take real table names; drive S1
   with threads partitioned by item; run the repair through the state machine; measure capture
   lag (`cap - ts` in history rows), repair time, live p99 during repair; one real PITR restore
   for time-to-repair comparison.
4. S3 objects (versioning + If-Match) are not implemented.
5. Write the evaluation report and README; push to GitHub (not pushed yet; no remote).

Race sweep command:
```
for lpa in 2 5; do uv run python -m eval.run --seeds 5 --scenarios S1,S3 \
  --methods unwrite,unwrite-nocas,revert-export --overlap 0.9 --lag 50 \
  --live-per-action $lpa --repair-live 400 --out results/race/lpa$lpa; done
```

## AWS resources
Idle cost is near zero (on-demand DynamoDB, Lambda, Step Functions, S3). To remove everything:
`cd infra && cdk destroy UnwriteDemo`.
