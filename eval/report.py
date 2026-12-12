"""Aggregate runs.jsonl files into markdown tables (mean, with min–max across seeds)."""

from __future__ import annotations

import json
import sys
from collections import defaultdict
from pathlib import Path
from statistics import mean

COLUMNS = [
    ("silent_errors", "silent errors"),
    ("residual_bad", "bad data left"),
    ("lost_good", "good writes lost"),
    ("derived_unflagged", "derived, unflagged"),
    ("act_now", "act-now list"),
    ("act_now_justified", "…needed a human"),
    ("watchlist", "watchlist"),
    ("watchlist_justified", "…needed a human"),
    ("contaminated_recall", "confirmed recall"),
    ("contaminated_precision", "confirmed precision"),
    ("contaminated_recall_any_tier", "recall, any tier"),
    ("repair_writes", "repair writes"),
]
ORDER = ["none", "pitr", "revert-export", "unwrite-window", "unwrite", "unwrite-nocas", "unwrite-nomerge",
         "unwrite-trust"]
NAMES = {"none": "no repair", "pitr": "PITR restore", "revert-export": "AWS revert-export",
         "unwrite-window": "Unwrite (time window only)", "unwrite": "**Unwrite**",
         "unwrite-nocas": "Unwrite without CAS", "unwrite-nomerge": "Unwrite without replay",
         "unwrite-trust": "Unwrite, relaxed trust"}


def load(path: Path) -> list[dict]:
    rows = []
    for f in sorted(path.rglob("runs.jsonl")):
        rows += [json.loads(line) for line in f.read_text().splitlines() if line.strip()]
    return rows


def fmt(vals: list) -> str:
    vals = [v for v in vals if v is not None]
    if not vals:
        return "–"
    m, lo, hi = mean(vals), min(vals), max(vals)
    is_ratio = all(isinstance(v, float) for v in vals) and hi <= 1
    if is_ratio:
        return f"{m:.0%}" if lo == hi else f"{m:.0%} ({lo:.0%}–{hi:.0%})"
    s = f"{m:.1f}".rstrip("0").rstrip(".")
    return s if lo == hi else f"{s} ({lo}–{hi})"


def table(rows: list[dict], group_key=lambda r: r["scenario"]) -> str:
    out = []
    groups: dict = defaultdict(lambda: defaultdict(list))
    for r in rows:
        groups[group_key(r)][r["method"]].append(r)
    for g in sorted(groups):
        n = len(next(iter(groups[g].values())))
        out.append(f"\n#### {g}  ({n} seeds)\n")
        out.append("| method | " + " | ".join(c[1] for c in COLUMNS) + " |")
        out.append("|---|" + "---|" * len(COLUMNS))
        for m in ORDER:
            rs = groups[g].get(m)
            if not rs:
                continue
            out.append(f"| {NAMES[m]} | " + " | ".join(fmt([r.get(c[0]) for r in rs]) for c in COLUMNS) + " |")
    return "\n".join(out)


if __name__ == "__main__":
    print(table(load(Path(sys.argv[1]))))
