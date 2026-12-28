#!/usr/bin/env python3
"""Aggregate Apache JMeter JTL files into a structured summary CSV and JSON."""

import csv
import json
import math
import sys
from collections import defaultdict
from pathlib import Path


def percentile(sorted_vals: list[float], p: float) -> float:
    if not sorted_vals:
        return 0.0
    rank = max(1, math.ceil((p / 100.0) * len(sorted_vals)))
    return sorted_vals[min(rank - 1, len(sorted_vals) - 1)]


def summarize_jtl(jtl_path: Path, run_label: str) -> list[dict]:
    by_label: dict[str, list[dict]] = defaultdict(list)
    all_rows: list[dict] = []
    with jtl_path.open("r", encoding="utf-8", newline="") as f:
        reader = csv.DictReader(f)
        for row in reader:
            rec = {
                "ts": int(row["timeStamp"]),
                "elapsed": float(row["elapsed"]),
                "label": row["label"],
                "success": row["success"].lower() == "true",
            }
            by_label[rec["label"]].append(rec)
            all_rows.append(rec)

    if not all_rows:
        return []

    t_min = min(r["ts"] for r in all_rows)
    t_max = max(r["ts"] + int(r["elapsed"]) for r in all_rows)
    duration_s = max((t_max - t_min) / 1000.0, 0.001)

    rows_out = []
    for label in sorted(by_label.keys()) + ["TOTAL"]:
        items = all_rows if label == "TOTAL" else by_label[label]
        elapsed = sorted(r["elapsed"] for r in items)
        errors = sum(1 for r in items if not r["success"])
        rows_out.append(
            {
                "run": run_label,
                "label": label,
                "samples": len(items),
                "errors": errors,
                "error_pct": round(errors * 100.0 / len(items), 2),
                "throughput_rps": round(len(items) / duration_s, 2),
                "avg_ms": round(sum(elapsed) / len(elapsed), 2),
                "p50_ms": round(percentile(elapsed, 50), 2),
                "p95_ms": round(percentile(elapsed, 95), 2),
                "p99_ms": round(percentile(elapsed, 99), 2),
                "max_ms": round(elapsed[-1], 2),
                "duration_s": round(duration_s, 2),
            }
        )
    return rows_out


def main() -> None:
    if len(sys.argv) < 3:
        print("Usage: summarize.py <out_csv> <label1:file1.jtl> [label2:file2.jtl ...]", file=sys.stderr)
        sys.exit(1)

    out_csv = Path(sys.argv[1])
    out_json = out_csv.with_suffix(".json")
    all_summary: list[dict] = []
    for arg in sys.argv[2:]:
        label, path_str = arg.split(":", 1)
        all_summary.extend(summarize_jtl(Path(path_str), label))

    fieldnames = [
        "run",
        "label",
        "samples",
        "errors",
        "error_pct",
        "throughput_rps",
        "avg_ms",
        "p50_ms",
        "p95_ms",
        "p99_ms",
        "max_ms",
        "duration_s",
    ]
    with out_csv.open("w", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(all_summary)

    out_json.write_text(json.dumps(all_summary, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"Wrote {len(all_summary)} summary rows to {out_csv} and {out_json}")


if __name__ == "__main__":
    main()
