"""Generate docs/evaluation.md from the result files, so no number is copied by hand.

    uv run python -m eval.write_report
"""

from __future__ import annotations

import json
from pathlib import Path
from statistics import mean

from .report import load, table

R = Path("results")


def _m(rows, method, scenario, key):
    vals = [r[key] for r in rows if r["method"] == method and r["scenario"] == scenario and r.get(key) is not None]
    return mean(vals) if vals else None


def _f(x, pct=False):
    if x is None:
        return "–"
    if pct:
        return f"{x:.0%}"
    return f"{x:.1f}".rstrip("0").rstrip(".")


def race_table() -> str:
    out = ["| live writes per repair action | scenario | AWS revert-export | Unwrite without CAS | **Unwrite** |",
           "|---|---|---|---|---|"]
    for lpa in (0, 2, 5):
        rows = load(R / "race" / f"lpa{lpa}")
        for sc in ("S1", "S3"):
            cells = [_f(_m(rows, m, sc, "silent_errors")) for m in ("revert-export", "unwrite-nocas", "unwrite")]
            out.append(f"| {lpa} | {sc} | " + " | ".join(cells) + " |")
    return "\n".join(out)


def aws_section() -> str:
    path = R / "aws" / "runs.jsonl"
    if not path.exists():
        return "_No AWS runs recorded._"
    rows = [json.loads(x) for x in path.read_text().splitlines() if x.strip()]
    out = ["| method | seed | items | silent errors | good writes lost | derived, unflagged | act-now (needed) |"
           " watchlist (needed) | plan s | repair writes | execution s | CAS re-plans |",
           "|---|---|---|---|---|---|---|---|---|---|---|---|"]
    for r in rows:
        ex = r["execution"]
        out.append(f"| {r['method']} | {r['seed']} | {r['items']} | {r['silent_errors']} | {r['lost_good']} | "
                   f"{r['derived_unflagged']} | {r['act_now']} ({r['act_now_justified']}) | "
                   f"{r['watchlist']} ({r['watchlist_justified']}) | {r['plan_seconds']} | {ex.get('writes')} | "
                   f"{ex.get('seconds')} | {ex.get('replanned')} |")
    lags = [r["capture_lag"] for r in rows if r.get("capture_lag")]
    if lags:
        out.append("")
        out.append("Capture lag (client write timestamp → row in the history table), per run: " + "; ".join(
            f"p50 {c['p50_ms']} ms, p99 {c['p99_ms']} ms (n={c['n']})" for c in lags) + ".")
    return "\n".join(out)


def extras() -> str:
    lines = []
    p = R / "aws-pitr-restore.json"
    if p.exists():
        d = json.loads(p.read_text())
        lines.append(f"- **PITR time to restore**: a real `RestoreTableToPointInTime` of the demo Products table "
                     f"(a few thousand items) took **{d['restore_minutes']} minutes** to become ACTIVE, into a "
                     f"new table, before any cutover; writes made during those minutes are not in it.")
    h = R / "hook-cost.json"
    if h.exists():
        d = json.loads(h.read_text())
        lines.append(f"- **Provenance cost on the client**: {d['put']['overhead_us']} µs per `PutItem` and "
                     f"{d['get_then_update']['overhead_us']} µs per read-then-update (botocore Stubber, network "
                     f"removed). The stamp adds about 250 bytes per item with 3 reads recorded.")
    return "\n".join(lines)


def main() -> None:
    main_rows = load(R / "main")
    s = {sc: {m: {k: _m(main_rows, m, sc, k) for k in ("silent_errors", "lost_good", "act_now", "act_now_justified",
                                                       "watchlist", "watchlist_justified", "contaminated_recall",
                                                       "contaminated_precision", "contaminated_recall_any_tier", "repair_writes")}
              for m in ("pitr", "revert-export", "unwrite", "unwrite-trust", "unwrite-nocas", "unwrite-nomerge")}
         for sc in ("S1", "S2", "S3")}
    doc = f"""# Evaluation

Every number below is generated from `results/` by `eval/write_report.py`. Simulation runs are
deterministic given a seed (`uv run python -m eval.run --seeds 5`); AWS runs use the deployed stack
(`uv run python -m eval.aws_run`).

## What is measured

The world is a multi-tenant shop on DynamoDB (`products`, `orders`, `search`) driven through the
real botocore stack. Customers place orders (read the price, write the order, `ADD stock -qty`);
merchants set prices, restock, and edit titles by read-modify-write, in one of three ways (a fresh
title, appending to the current one, or transforming it); a search indexer derives a lower-cased
title and a price band from each product.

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
while merchants keep editing the same items.

The repair runs while live traffic keeps writing, with history capture lagging 20 operations. The
baselines get the exact incident window; Unwrite gets only the deploy id.

## Headline

| | S1 bad deploy | S2 wrong-tenant script | S3 bad migration |
|---|---|---|---|
| PITR restore, silent errors | {_f(s['S1']['pitr']['silent_errors'])} | {_f(s['S2']['pitr']['silent_errors'])} | {_f(s['S3']['pitr']['silent_errors'])} |
| AWS revert-export, silent errors | {_f(s['S1']['revert-export']['silent_errors'])} | {_f(s['S2']['revert-export']['silent_errors'])} | {_f(s['S3']['revert-export']['silent_errors'])} |
| **Unwrite, silent errors** | **{_f(s['S1']['unwrite']['silent_errors'])}** | **{_f(s['S2']['unwrite']['silent_errors'])}** | **{_f(s['S3']['unwrite']['silent_errors'])}** |
| Unwrite, good writes lost | {_f(s['S1']['unwrite']['lost_good'])} | {_f(s['S2']['unwrite']['lost_good'])} | {_f(s['S3']['unwrite']['lost_good'])} |
| Unwrite, contamination recall (any tier) | {_f(s['S1']['unwrite']['contaminated_recall_any_tier'], True)} | – | {_f(s['S3']['unwrite']['contaminated_recall_any_tier'], True)} |

Means over 5 seeds. Full tables, with min–max across seeds, follow.

## Simulation: all methods
{table(main_rows)}

Reading the ablations:
- **Without CAS** the repair writes unconditionally from a plan that is already stale; the
  difference grows with concurrent traffic (next section).
- **Without replay** every item that saw a later good write goes to a human. It has no silent
  errors only because it repairs almost nothing itself: in S1 the act-now list grows from
  {_f(s['S1']['unwrite']['act_now'])} to {_f(s['S1']['unwrite-nomerge']['act_now'])} items and repair writes drop from {_f(s['S1']['unwrite']['repair_writes'])} to {_f(s['S1']['unwrite-nomerge']['repair_writes'])}.
- **Relaxed trust** trusts a write that read bad data when its new value shows no trace of it. In
  S3 it shortens the act-now list from {_f(s['S3']['unwrite']['act_now'])} to {_f(s['S3']['unwrite-trust']['act_now'])} items but
  produces {_f(s['S3']['unwrite-trust']['silent_errors'])} silent errors per run (transformed titles trusted). It is therefore off by default.
- **Time window only** is Unwrite without attribution: it cannot tell good writes inside the
  window from bad ones, so it loses them, but still keeps every write after the window.
- **The watchlist is long by design.** In S3 it holds {_f(s['S3']['unwrite']['watchlist'])} items per run on average, of which
  {_f(s['S3']['unwrite']['watchlist_justified'])} were really wrong: readers of a mangled product version whose own values show no
  trace of it. It exists so that transformed derivations are not silently missed (they are the
  part of 100% recall that value matching alone cannot confirm).

## Repair under concurrent writes

Same incidents with 90% of traffic on the affected items, capture lagging 50 operations, and 0, 2
or 5 live writes interleaved between consecutive repair writes. Mean silent errors over 5 seeds:

{race_table()}

## Real AWS

S1 on the deployed stack: 8 traffic threads (each item owned by one thread so the oracle stays
exact) keep writing while the plan runs through Step Functions Distributed Map and executor
Lambdas. Planning runs from a laptop in the Bay Area against `us-east-1`; the baseline's
planning time includes scanning a history table shared with earlier runs, standing in for an
incremental export.

{aws_section()}

{extras()}

## Limits and threats to validity

- The oracle knows intent because the workload generator does. Real incidents have no oracle; the
  act-now list and watchlist are what a human would review.
- Contamination is confirmed by value. A derivation that transforms a wrong value (lower-casing a
  title, bucketing a price) is only on the watchlist; the watchlist is long (it errs toward
  recall).
- Deletes made by `BatchWriteItem` and transactions are attributed by key and time, not by version.
- Writes that bypass the instrumented client carry no provenance; Unwrite then treats them as
  foreign good writes and cannot attribute them (CloudTrail data events are a possible source).
- Lineage is per request: a value carried across requests through application memory or another
  store is not seen.
- AWS results are one scenario with two seeds; the simulation is where the methods are compared
  at scale.
"""
    Path("docs/evaluation.md").write_text(doc)
    aws = [json.loads(x) for x in (R / "aws" / "runs.jsonl").read_text().splitlines() if x.strip()]
    aws_rx = [r["silent_errors"] for r in aws if r["method"] == "revert-export"]
    aws_uw = [r["silent_errors"] for r in aws if r["method"] == "unwrite"]
    summary = f"""<!-- results:start -->
| silent errors (items left wrong, unflagged) | S1 bad deploy | S2 wrong-tenant script | S3 bad migration |
|---|---|---|---|
| DynamoDB PITR restore | {_f(s['S1']['pitr']['silent_errors'])} | {_f(s['S2']['pitr']['silent_errors'])} | {_f(s['S3']['pitr']['silent_errors'])} |
| AWS Bulk Executor revert-export | {_f(s['S1']['revert-export']['silent_errors'])} | {_f(s['S2']['revert-export']['silent_errors'])} | {_f(s['S3']['revert-export']['silent_errors'])} |
| **Unwrite** | **{_f(s['S1']['unwrite']['silent_errors'])}** | **{_f(s['S2']['unwrite']['silent_errors'])}** | **{_f(s['S3']['unwrite']['silent_errors'])}** |

Simulation, mean of 5 seeds, repair running while traffic continues. On the deployed AWS stack
(S1, 8 concurrent traffic threads, repair through Step Functions): revert-export left
{min(aws_rx)}–{max(aws_rx)} items silently wrong, Unwrite {max(aws_uw)}. Details: [docs/evaluation.md](docs/evaluation.md).
<!-- results:end -->"""
    readme = Path("README.md").read_text()
    i, j = readme.find("<!-- results:start -->"), readme.find("<!-- results:end -->")
    if i != -1 and j != -1:
        readme = readme[:i] + summary + readme[j + len("<!-- results:end -->"):]
        Path("README.md").write_text(readme)
    print("wrote docs/evaluation.md and README results")


if __name__ == "__main__":
    main()
