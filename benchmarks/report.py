"""Render JSONL runs into a Markdown table, optionally applying user-supplied prices."""

from __future__ import annotations

import argparse
import json
from pathlib import Path
from typing import Any


def cost(row: dict[str, Any], prices: dict[str, float]) -> float | None:
    """Cost per million items from prices per thousand billable SDK calls."""
    methods = {
        "get_object",
        "put_object",
        "delete_object",
        "delete_objects",
        "list_objects_v2",
        "head_object",
    }
    calls = {k: v for k, v in row["io"].items() if k in methods}
    if not calls or not calls.keys() <= prices.keys():
        return None
    return sum(prices[key] * count for key, count in calls.items()) * 1000 / row["items"]


def table(rows: list[dict[str, Any]], prices: dict[str, float]) -> str:
    lines = [
        "| Backend | Phase | Workers | Bytes/item¹ | Items | Items/s | "
        "p50 ms | p95 ms | p99 ms | Calls/item² | Cost/M |",
        "|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|",
    ]
    storage = []
    for row in rows:
        if row["phase"] == "storage":
            storage.append(f"{row['backend']} storage growth {row['growth_bytes']:,} bytes")
            continue
        io = row["io"]
        calls = sum(
            io.get(k, 0)
            for k in (
                "sql_statements",
                "get_object",
                "put_object",
                "delete_object",
                "delete_objects",
                "list_objects_v2",
                "head_object",
            )
        )
        estimate = cost(row, prices)
        speed = row["items_s"]
        phase = row["phase"]
        if "first" in row:
            phase += f" {row['first']}-{row['last']}"
        if "rejected" in row:
            phase += f" {row['target_rate']:g}/s ({row['rejected']} rejected)"
        if "read_pct" in row:
            phase += f" {row['read_pct']}% reads"
        if row.get("batch", 1) > 1:
            phase += f" x{row['batch']} ({row['mode']})"
        for metric, values in (row["ms"] or {"operation": {}}).items():
            label = phase if metric == "operation" else f"{phase} / {metric}"
            fields = [
                row["backend"],
                label,
                row["workers"],
                row.get("payload", "-"),
                row["items"],
                f"{speed:.1f}" if speed is not None else "FAILED",
                *(values.get(f"p{p}", "-") for p in (50, 95, 99)),
                f"{calls / row['items']:.3f}",
                f"{estimate:.3f}" if estimate is not None else "-",
            ]
            lines.append("| " + " | ".join(map(str, fields)) + " |")
    lines.extend(
        [
            "",
            "¹ User payload setting. ² SQL statements or SDK calls per item. "
            "Latency is per operation, including a whole batch. "
            "Secondary timings share phase throughput.",
            "",
            *storage,
        ]
    )
    return "\n".join(lines)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("paths", type=Path, nargs="+")
    parser.add_argument("--prices", type=Path)
    args = parser.parse_args()
    prices = json.loads(args.prices.read_text()) if args.prices else {}
    for path in args.paths:
        with path.open() as stream:
            rows = [json.loads(line) for line in stream if line.strip()]
        print(f"## {path.stem}\n")
        print(table(rows, prices))
        print()


if __name__ == "__main__":
    main()
