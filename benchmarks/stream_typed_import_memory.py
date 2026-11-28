#!/usr/bin/env python3
"""Measure peak child RSS for streaming typed CSV-to-Parquet import.

The generated file is larger than Data Studio's 16 MiB materializing input
limit. The script hashes the source, checks the emitted operation report, then
independently summarizes the Parquet output and compares its row count/mean.
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
import platform
from pathlib import Path
import resource
import subprocess
import tempfile


def sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def run(
    binary: Path, operation: str, source: Path, output: Path | None, parameter: str
) -> dict:
    completed = subprocess.run(
        [str(binary), "--cli", operation, str(source), str(output) if output else "", parameter],
        check=True,
        text=True,
        capture_output=True,
    )
    return json.loads(completed.stdout)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path, help="headless data-studio executable")
    parser.add_argument("--rows", type=int, default=68_000)
    parser.add_argument("--max-rss-kib", type=int, default=256 * 1024)
    args = parser.parse_args()
    binary = args.binary.resolve()
    if not binary.is_file() or not 1 <= args.rows <= 2_000_000:
        parser.error("binary must exist and rows must be between 1 and 2,000,000")
    if platform.system() != "Linux":
        parser.error("peak-RSS measurement currently requires Linux")

    with tempfile.TemporaryDirectory(prefix="data-studio-typed-stream-") as temporary:
        root = Path(temporary)
        source, output = root / "input.csv", root / "typed.parquet"
        payload = "x" * 512
        with source.open("w", encoding="utf-8", newline="") as stream:
            writer = csv.writer(stream, lineterminator="\n")
            writer.writerow(("id", "score", "group", "payload"))
            for index in range(args.rows):
                writer.writerow((index, (index % 17) / 2, f"g{index % 23}", payload))
        input_bytes = source.stat().st_size
        if input_bytes <= 16 * 1024 * 1024 or input_bytes > 256 * 1024 * 1024:
            parser.error("fixture must exceed 16 MiB and stay within the 256 MiB streaming bound")
        before = sha256(source)
        settings = json.dumps(
            {
                "overrides": {"group": "categorical"},
                "metadata": {"score": {"label": "Score", "unit": "points"}},
            },
            separators=(",", ":"),
        )
        import_result = run(binary, "stream-import-parquet", source, output, settings)
        maximum_rss_kib = resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss
        report = json.loads(import_result["preview"])
        if report["rows"] != args.rows or not output.is_file():
            raise SystemExit("streaming import report or Parquet output is incomplete")
        expected_mean = (sum(range(17)) / 17) / 2
        summary_result = run(binary, "stream-numeric-summary", output, None, "score")
        summary = json.loads(summary_result["preview"])
        if summary["rows"] != args.rows or abs(summary["mean"] - expected_mean) > 1e-12:
            raise SystemExit("independent Parquet summary does not match the generated reference")
        if before != sha256(source):
            raise SystemExit("streaming typed import modified its source")
        if maximum_rss_kib > args.max_rss_kib:
            raise SystemExit(
                f"peak RSS {maximum_rss_kib} KiB exceeds budget {args.max_rss_kib} KiB"
            )
        print(
            json.dumps(
                {
                    "benchmark": "stream-import-parquet",
                    "rows": args.rows,
                    "input_bytes": input_bytes,
                    "output_bytes": output.stat().st_size,
                    "input_unchanged": True,
                    "output_mean": summary["mean"],
                    "expected_mean": expected_mean,
                    "max_rss_kib": maximum_rss_kib,
                    "rss_budget_kib": args.max_rss_kib,
                    "measurement_method": "resource.getrusage(RUSAGE_CHILDREN).ru_maxrss",
                    "platform": platform.platform(),
                    "binary": str(binary),
                    "operation_report": report,
                },
                indent=2,
            )
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
