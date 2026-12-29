"""CLI runner that regenerates docs/rubikfs.csv and prints a JSON receipt."""

from __future__ import annotations

import argparse
import csv
from dataclasses import asdict
import json
from pathlib import Path
import sys

from .planner import run_sweep


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Run the clean-room RubikFS packing and GetRange study for hanzoai/vfs#61."
    )
    parser.add_argument("--seed", type=int, default=20261229, help="Deterministic PRNG seed.")
    parser.add_argument(
        "--csv",
        type=Path,
        default=Path("docs/rubikfs.csv"),
        help="Destination path for raw CSV rows.",
    )
    parser.add_argument(
        "--json",
        action="store_true",
        help="Print JSON summary to stdout.",
    )
    args = parser.parse_args(argv)

    rows = run_sweep(
        seed=args.seed,
        on_progress=(None if args.json else lambda msg: print(msg, file=sys.stderr)),
    )

    args.csv.parent.mkdir(parents=True, exist_ok=True)
    fieldnames = list(asdict(rows[0]).keys())
    with args.csv.open("w", encoding="utf-8", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=fieldnames)
        writer.writeheader()
        for row in rows:
            writer.writerow(asdict(row))

    summary = {
        "rows_written": len(rows),
        "csv_path": str(args.csv),
        "seed": args.seed,
        "cross_tenant_packs_total": sum(r.cross_tenant_packs for r in rows),
    }
    if args.json:
        print(json.dumps({"summary": summary, "rows": [asdict(r) for r in rows]}, indent=2))
    else:
        print(json.dumps(summary, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
