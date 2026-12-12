# Evaluation

Every number below is generated from `results/` by `eval/write_report.py`. Simulation runs are
deterministic given a seed (`uv run python -m eval.run --seeds 5`); AWS runs use the deployed stack
(`uv run python -m eval.aws_run`).

## What is measured

The world is a multi-tenant shop on DynamoDB (`products`, `orders`, `search`) and a versioned
S3 bucket, driven through the real botocore stack. Customers place orders (read the price, write
the order, `ADD stock -qty`); merchants set prices, restock, and edit titles by read-modify-write,
in one of three ways (a fresh title, appending to the current one, or transforming it); a search
indexer derives a lower-cased title and a price band from each product. In S4, merchants also
upload media files to S3 and watermark them in place (read-modify-write), and a catalog publisher
builds a JSON listing page in S3 from each product item (a derivation that crosses stores).

An **oracle** applies only the intent of each good operation to an intended state, and records
which downstream items were derived from bad reads. After the repair, every item is compared with
the oracle.

- **Silent errors** (primary metric): items that end wrong and were *not* flagged for a human.
  Split into bad data left, good writes lost, and derived items left unflagged.
- **Act-now list / watchlist**: what Unwrite hands to a human, and how many of those items really
  needed one (they were wrong after the automatic repair).
- **Contamination recall/precision**: over the derived items in the ground truth.

Incidents. **S1 bad deploy**: `v42` sets `price = 0` for one category while traffic continues.
**S2 wrong-tenant script**: a cleanup script deletes two healthy tenants' products and orders with
`BatchWriteItem`. **S3 bad migration**: titles are truncated and upper-cased and `desc` is dropped,
while merchants keep editing the same items. **S4 cross-store release**: `v43` zeroes prices in
DynamoDB, overwrites media files in S3 with broken ones and deletes some, while merchants keep
uploading and watermarking media and listings keep being rebuilt. For S3 objects, PITR and
revert-export stand for the usual versioning playbook: copy each object's version as of the window
start back over it.

The repair runs while live traffic keeps writing, with history capture lagging 20 operations. The
baselines get the exact incident window; Unwrite gets only the deploy id.

## Headline

| | S1 bad deploy | S2 wrong-tenant script | S3 bad migration | S4 DynamoDB + S3 release |
|---|---|---|---|---|
| PITR restore, silent errors | 315 | 356.8 | 290.8 | 281.4 |
| AWS revert-export, silent errors | 245.6 | 266.6 | 198.8 | 212.2 |
| **Unwrite, silent errors** | **0** | **0** | **0** | **0** |
| Unwrite, good writes lost | 0 | 0 | 0 | 0 |
| Unwrite, contamination recall (any tier) | 100% | – | 100% | 100% |

Means over 5 seeds. Full tables, with min–max across seeds, follow.

## Simulation: all methods

#### S1  (5 seeds)

| method | silent errors | bad data left | good writes lost | derived, unflagged | act-now list | …needed a human | watchlist | …needed a human | confirmed recall | confirmed precision | recall, any tier | repair writes |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| no repair | 123.2 (100–141) | 18.6 (14–21) | 0 | 104.6 (86–121) | 0 | 0 | 0 | 0 | 0% | – | 0% | 0 |
| PITR restore | 315 (302–330) | 0 | 211 (198–225) | 104 (86–121) | 0 | 0 | 0 | 0 | 0% | – | 0% | 287.8 (276–299) |
| AWS revert-export | 245.6 (235–258) | 0 | 140.4 (130–152) | 105.2 (85–119) | 0 | 0 | 0 | 0 | 0% | – | 0% | 188.2 (174–193) |
| Unwrite (time window only) | 136 (120–145) | 0 | 91.8 (81–105) | 44.2 (37–54) | 104 (98–113) | 66 (55–71) | 43.8 (30–52) | 4.8 (2–10) | 50% (46%–56%) | 80% (68%–84%) | 56% (51%–63%) | 205.6 (197–214) |
| **Unwrite** | 0 | 0 | 0 | 0 | 74.8 (62–90) | 74.8 (62–90) | 12.4 (11–14) | 7.4 (5–9) | 91% (89%–94%) | 100% | 100% | 36.2 (28–42) |
| Unwrite without CAS | 1.8 (0–3) | 0 | 1.2 (0–2) | 0.6 (0–1) | 74.8 (62–90) | 74.8 (62–90) | 12.4 (11–14) | 7.4 (5–9) | 90% (88%–94%) | 100% | 99% (98%–100%) | 28 (21–33) |
| Unwrite without replay | 0 | 0 | 0 | 0 | 171.4 (160–187) | 111.2 (89–130) | 23 (16–32) | 8.8 (5–12) | 92% (89%–94%) | 74% (64%–85%) | 100% | 3 (1–6) |
| Unwrite, relaxed trust | 0 | 0 | 0 | 0 | 74.8 (62–90) | 74.8 (62–90) | 12.4 (11–14) | 7.4 (5–9) | 91% (89%–94%) | 100% | 100% | 36.2 (28–42) |

#### S2  (5 seeds)

| method | silent errors | bad data left | good writes lost | derived, unflagged | act-now list | …needed a human | watchlist | …needed a human | confirmed recall | confirmed precision | recall, any tier | repair writes |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| no repair | 69.8 (65–74) | 69.8 (65–74) | 0 | 0 | 0 | 0 | 0 | 0 | – | – | – | 0 |
| PITR restore | 356.8 (346–367) | 0 | 356.8 (346–367) | 0 | 0 | 0 | 0 | 0 | – | – | – | 427.2 (412–436) |
| AWS revert-export | 266.6 (259–273) | 0 | 266.6 (259–273) | 0 | 0 | 0 | 0 | 0 | – | – | – | 338.6 (330–349) |
| Unwrite (time window only) | 192.8 (189–196) | 0 | 192.8 (189–196) | 0 | 97.4 (80–108) | 21.2 (15–28) | 108.2 (99–117) | 0 | – | 0% | – | 351.4 (337–368) |
| **Unwrite** | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | – | – | – | 69.8 (65–74) |
| Unwrite without CAS | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | – | – | – | 69.8 (65–74) |
| Unwrite without replay | 0 | 0 | 0 | 0 | 69.8 (65–74) | 0 | 0 | 0 | – | – | – | 69.8 (65–74) |
| Unwrite, relaxed trust | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | – | – | – | 69.8 (65–74) |

#### S3  (5 seeds)

| method | silent errors | bad data left | good writes lost | derived, unflagged | act-now list | …needed a human | watchlist | …needed a human | confirmed recall | confirmed precision | recall, any tier | repair writes |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| no repair | 60 (57–65) | 39.8 (38–42) | 0 | 20.2 (19–23) | 0 | 0 | 0 | 0 | 0% | – | 0% | 0 |
| PITR restore | 290.8 (276–305) | 0 | 271.4 (257–286) | 19.4 (18–21) | 0 | 0 | 0 | 0 | 0% | – | 0% | 285.8 (271–297) |
| AWS revert-export | 198.8 (189–210) | 0 | 174.2 (163–189) | 24.6 (20–29) | 0 | 0 | 0 | 0 | 0% | – | 0% | 184.4 (172–197) |
| Unwrite (time window only) | 134 (125–144) | 0 | 127.4 (118–140) | 6.6 (4–9) | 71 (60–83) | 25 (20–28) | 93.2 (80–105) | 11 (6–17) | 5% (0%–10%) | 5% (0%–11%) | 66% (52%–78%) | 216.4 (201–229) |
| **Unwrite** | 0 | 0 | 0 | 0 | 22.6 (21–24) | 17.8 (14–19) | 131.2 (116–146) | 13 (9–16) | 18% (11%–25%) | 95% (75%–100%) | 100% | 55.8 (53–61) |
| Unwrite without CAS | 1.6 (0–3) | 0 | 1.4 (0–3) | 0.2 (0–1) | 21.2 (19–24) | 16.8 (13–19) | 129.6 (114–145) | 12.8 (9–16) | 18% (11%–25%) | 95% (75%–100%) | 99% (94%–100%) | 39.8 (38–42) |
| Unwrite without replay | 0 | 0 | 0 | 0 | 90 (85–94) | 41.4 (39–44) | 102.8 (91–122) | 16.8 (14–20) | 15% (10%–22%) | 6% (4%–9%) | 100% | 1.4 (0–2) |
| Unwrite, relaxed trust | 7 (3–13) | 0 | 6.6 (3–11) | 0.4 (0–2) | 8.2 (6–10) | 7.4 (5–10) | 123.2 (114–136) | 15 (12–17) | 1% (0%–6%) | 100% | 98% (88%–100%) | 55.8 (53–61) |

#### S4  (5 seeds)

| method | silent errors | bad data left | good writes lost | derived, unflagged | act-now list | …needed a human | watchlist | …needed a human | confirmed recall | confirmed precision | recall, any tier | repair writes |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| no repair | 81.2 (68–99) | 26.2 (18–35) | 1.2 (0–2) | 53.8 (43–64) | 0 | 0 | 0 | 0 | 0% | – | 0% | 0 |
| PITR restore | 281.4 (271–295) | 3.4 (3–4) | 231 (221–238) | 47 (35–54) | 0 | 0 | 0 | 0 | 0% | – | 0% | 295.6 (289–301) |
| AWS revert-export | 212.2 (204–219) | 2.8 (2–3) | 158.4 (156–164) | 51 (41–60) | 0 | 0 | 0 | 0 | 0% | – | 0% | 201.2 (198–204) |
| Unwrite (time window only) | 130 (120–138) | 1.2 (0–2) | 110.6 (108–113) | 18.2 (10–25) | 53.2 (49–64) | 26 (21–29) | 41.6 (39–45) | 10.4 (4–13) | 35% (27%–42%) | 65% (48%–96%) | 59% (51%–71%) | 197.6 (190–203) |
| **Unwrite** | 0 | 0 | 0 | 0 | 28.2 (22–36) | 27.2 (22–35) | 17 (14–25) | 11 (8–17) | 70% (60%–76%) | 100% | 100% | 39 (31–47) |
| Unwrite without CAS | 1.8 (0–5) | 0 | 1.6 (0–5) | 0.2 (0–1) | 28.2 (22–36) | 27.2 (22–35) | 17 (14–25) | 11.2 (8–17) | 70% (58%–76%) | 100% | 100% (98%–100%) | 34.6 (27–43) |
| Unwrite without replay | 0 | 0 | 0 | 0 | 98.8 (85–104) | 50.4 (39–60) | 25.4 (19–34) | 16.8 (14–25) | 68% (59%–75%) | 81% (69%–90%) | 100% | 20 (16–24) |
| Unwrite, relaxed trust | 0 | 0 | 0 | 0 | 28.2 (22–36) | 27.2 (22–35) | 17 (14–25) | 11 (8–17) | 70% (60%–76%) | 100% | 100% | 39 (31–47) |

Reading the ablations:
- **Without CAS** the repair writes unconditionally from a plan that is already stale; the
  difference grows with concurrent traffic (next section).
- **Without replay** every item that saw a later good write goes to a human. It has no silent
  errors only because it repairs almost nothing itself: in S1 the act-now list grows from
  74.8 to 171.4 items and repair writes drop from 36.2 to 3.
- **Relaxed trust** trusts a write that read bad data when its new value shows no trace of it. In
  S3 it shortens the act-now list from 22.6 to 8.2 items but
  produces 7 silent errors per run (transformed titles trusted). It is therefore off by default.
- **Time window only** is Unwrite without attribution: it cannot tell good writes inside the
  window from bad ones, so it loses them, but still keeps every write after the window.
- **The watchlist is long by design.** In S3 it holds 131.2 items per run on average, of which
  13 were really wrong: readers of a mangled product version whose own values show no
  trace of it. It exists so that transformed derivations are not silently missed (they are the
  part of 100% recall that value matching alone cannot confirm).

## Repair under concurrent writes

Same incidents with 90% of traffic on the affected items, capture lagging 50 operations, and 0, 2
or 5 live writes interleaved between consecutive repair writes. Mean silent errors over 5 seeds:

| live writes per repair action | scenario | AWS revert-export | Unwrite without CAS | **Unwrite** |
|---|---|---|---|---|
| 0 | S1 | 271 | 5.2 | 0 |
| 0 | S3 | 230 | 1.6 | 0 |
| 2 | S1 | 290.2 | 8.6 | 0 |
| 2 | S3 | 222.6 | 3 | 0 |
| 5 | S1 | 242.6 | 15.6 | 0 |
| 5 | S3 | 171 | 4.4 | 0 |

## Real AWS

On the deployed stack: 8 traffic threads (each item owned by one thread so the oracle stays
exact) keep writing while the plan runs through Step Functions Distributed Map and executor
Lambdas. Planning runs from a laptop in the Bay Area against `us-east-1`. The baseline plans
from a scan of the history table, standing in for an incremental export; in the S1 runs that scan
covered a table shared with earlier runs, from S4 on it is filtered to the run's own items. Live
traffic keeps writing while either method plans, so a slower plan leaves more writes to clobber.

#### S1 bad deploy (DynamoDB)

| method | seed | items | silent errors | good writes lost | derived, unflagged | act-now (needed) | watchlist (needed) | plan s | repair writes | execution s | CAS re-plans |
|---|---|---|---|---|---|---|---|---|---|---|---|
| revert-export | 0 | 3483 | 861 | 299 | 562 | 0 (0) | 0 (0) | 97.7 | 387 | 8.0 | 0 |
| revert-export | 1 | 3461 | 723 | 302 | 421 | 0 (0) | 0 (0) | 98.3 | 382 | 5.9 | 0 |
| unwrite | 0 | 1381 | 0 | 0 | 0 | 182 (182) | 31 (19) | 5.0 | 66 | 4.8 | 38 |
| unwrite | 1 | 1484 | 0 | 0 | 0 | 245 (240) | 31 (15) | 10.1 | 84 | 4.9 | 52 |

#### S2 wrong-tenant script, run uninstrumented as its own IAM role (selected from CloudTrail)

| method | seed | items | silent errors | good writes lost | derived, unflagged | act-now (needed) | watchlist (needed) | plan s | repair writes | execution s | CAS re-plans |
|---|---|---|---|---|---|---|---|---|---|---|---|
| unwrite | 0 | 1349 | 0 | 0 | 0 | 0 (0) | 0 (0) | 1.6 | 119 | 8.2 | 0 |
| unwrite | 1 | 1291 | 0 | 0 | 0 | 0 (0) | 0 (0) | 1.8 | 111 | 14.9 | 0 |
| revert-export | 0 | 2131 | 560 | 448 | 112 | 0 (0) | 0 (0) | 30.9 | 562 | 9.1 | 0 |
| revert-export | 1 | 2074 | 520 | 438 | 82 | 0 (0) | 0 (0) | 31.9 | 557 | 6.0 | 0 |

About 30% of the deleted products had been restocked by the legacy service (another IAM role, also unstamped) moments before the script ran. Attribution from CloudTrail, per Unwrite run: the script deleted 119 items and 119 were attributed to its role session (0 ambiguous, i.e. another principal made the same kind of write to the item within the join window); the script deleted 111 items and 111 were attributed to its role session (0 ambiguous, i.e. another principal made the same kind of write to the item within the join window), CloudTrail delay p50 11 s, max 11 s.

#### S4 one release breaks DynamoDB items and S3 objects

| method | seed | items | silent errors | good writes lost | derived, unflagged | act-now (needed) | watchlist (needed) | plan s | repair writes | execution s | CAS re-plans |
|---|---|---|---|---|---|---|---|---|---|---|---|
| unwrite | 0 | 1770 | 0 | 0 | 0 | 86 (77) | 43 (23) | 4.0 | 86 | 6.0 | 40 |
| unwrite | 1 | 1717 | 0 | 0 | 0 | 62 (51) | 34 (18) | 3.6 | 88 | 4.8 | 37 |
| revert-export | 1 | 2104 | 490 | 301 | 189 | 0 (0) | 0 (0) | 31.0 | 390 | 9.2 | 0 |
| revert-export | 0 | 2117 | 510 | 262 | 248 | 0 (0) | 0 (0) | 29.4 | 366 | 8.2 | 0 |

Objects per run: 1541 object changes captured, 29 object repairs planned (unwrite); 1556 object changes captured, 35 object repairs planned (unwrite); 2148 object changes captured, 149 object repairs planned (revert-export); 2087 object changes captured, 138 object repairs planned (revert-export).

Capture lag (client write timestamp → row in the history table), DynamoDB Streams: p50 305 ms, p99 657 ms (n=9275); p50 319 ms, p99 663 ms (n=9133); p50 261 ms, p99 911 ms (n=3136); p50 253 ms, p99 598 ms (n=3448); p50 225 ms, p99 1062 ms (n=1959); p50 247 ms, p99 599 ms (n=1830); p50 268 ms, p99 744 ms (n=2925); p50 265 ms, p99 727 ms (n=2991); p50 264 ms, p99 16602 ms (n=3049); p50 270 ms, p99 19383 ms (n=2875); p50 224 ms, p99 7593 ms (n=5406); p50 214 ms, p99 8645 ms (n=5284).

S3 events (EventBridge → SQS → Lambda, including the HeadObject and ListObjectVersions calls): p50 7526 ms, p99 23518 ms (n=1520); p50 9084 ms, p99 29759 ms (n=1528); p50 11584 ms, p99 27558 ms (n=2127); p50 5773 ms, p99 22027 ms (n=2057).

- **PITR time to restore**: a real `RestoreTableToPointInTime` of the demo Products table (a few thousand items) took **3.0 minutes** to become ACTIVE, into a new table, before any cutover; writes made during those minutes are not in it.
- **Provenance cost on the client**: 25 µs per `PutItem` and 27 µs per read-then-update (botocore Stubber, network removed). The stamp adds about 250 bytes per item with 3 reads recorded.

## Limits and threats to validity

- The oracle knows intent because the workload generator does. Real incidents have no oracle; the
  act-now list and watchlist are what a human would review.
- Contamination is confirmed by value. A derivation that transforms a wrong value (lower-casing a
  title, bucketing a price) is only on the watchlist; the watchlist is long (it errs toward
  recall).
- Deletes made by `BatchWriteItem` and transactions are attributed by key and time, not by version.
- Writes that bypass the instrumented client are attributed from CloudTrail by key, operation
  kind and time at one-second precision: two uninstrumented writers of the same kind on the
  same item within the join window can be confused (S3 objects join exactly by request id).
  CloudTrail data events reach EventBridge minutes after the write, so planning waits for them.
  An item whose current version was written unstamped cannot be guarded by write id; the plan
  escalates it (`UNVERSIONED`) instead of writing blind.
- S3 repairs are guarded by ETag, which compares content: a concurrent upload of byte-identical
  content is not detected. Objects over 5 GB need a multipart copy, which is not implemented.
- Lineage is per request: a value carried across requests through application memory or another
  store is not seen.
- AWS results are a few seeds per scenario; the simulation is where the methods are compared
  at scale.
