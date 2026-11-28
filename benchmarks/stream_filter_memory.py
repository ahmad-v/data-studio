#!/usr/bin/env python3
"""Reproducible Linux peak-RSS check for Data Studio's bounded CSV stream path.

The fixture is generated incrementally and the tested process is measured with
/usr/bin/time (maximum resident set size, KiB). Nothing is downloaded. The
source file is hashed before/after and the output row count is checked so a
fast or low-memory failure cannot be mistaken for a successful benchmark.
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
from pathlib import Path
import platform
import resource
import subprocess
import tempfile


def sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def generate(path: Path, rows: int) -> int:
    filler = "x" * 80
    with path.open("w", encoding="utf-8", newline="") as stream:
        writer = csv.writer(stream, lineterminator="\n")
        writer.writerow(("id", "score", "payload"))
        for index in range(rows):
            writer.writerow((index, index % 1000, filler))
    return path.stat().st_size


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path, help="headless data-studio executable")
    parser.add_argument("--rows", type=int, default=1_500_000)
    parser.add_argument("--max-rss-kib", type=int, default=256 * 1024)
    args = parser.parse_args()
    binary = args.binary.resolve()
    if not binary.is_file() or args.rows < 1 or args.rows > 2_000_000:
        parser.error("binary must exist and rows must be between 1 and 2,000,000")
    if platform.system() != "Linux":
        parser.error("peak-RSS measurement currently requires Linux")

    with tempfile.TemporaryDirectory(prefix="data-studio-stream-bench-") as temporary:
        root = Path(temporary)
        source, output = root / "input.csv", root / "selected.csv"
        input_bytes = generate(source, args.rows)
        if input_bytes > 256 * 1024 * 1024:
            parser.error("generated input exceeds the operation's 256 MiB safety bound")
        original_hash = sha256(source)
        settings = json.dumps(
            {"columns": ["id", "score"], "filters": [
                {"column": "score", "comparison": "gte", "value": "500"}
            ]}, separators=(",", ":")
        )
        command = [str(binary), "--cli", "stream-filter-export", str(source), str(output), settings]
        completed = subprocess.run(command, check=True, text=True, capture_output=True)
        maximum_rss_kib = resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss
        with output.open("r", encoding="utf-8", newline="") as stream:
            result_rows = sum(1 for _ in csv.reader(stream)) - 1
        expected_rows = sum(1 for index in range(args.rows) if index % 1000 >= 500)
        after_hash = sha256(source)
        if result_rows != expected_rows or original_hash != after_hash:
            raise SystemExit(
                f"functional verification failed: output rows={result_rows}, "
                f"expected={expected_rows}, source_unchanged={original_hash == after_hash}"
            )
        if maximum_rss_kib > args.max_rss_kib:
            raise SystemExit(
                f"peak RSS {maximum_rss_kib} KiB exceeds budget {args.max_rss_kib} KiB"
            )
        result = {
            "benchmark": "stream-filter-export",
            "rows_in": args.rows,
            "rows_out": result_rows,
            "input_bytes": input_bytes,
            "input_sha256_before": original_hash,
            "input_unchanged": True,
            "max_rss_kib": maximum_rss_kib,
            "measurement_method": "getrusage(RUSAGE_CHILDREN).ru_maxrss",
            "rss_budget_kib": args.max_rss_kib,
            "platform": platform.platform(),
            "binary": str(binary),
            "command": [
                "data-studio", "--cli", "stream-filter-export", "<input.csv>",
                "<output.csv>", "<settings-json>",
            ],
            "operation_report": json.loads(completed.stdout),
        }
        print(json.dumps(result, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
