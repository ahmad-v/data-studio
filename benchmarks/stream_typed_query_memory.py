#!/usr/bin/env python3
"""Measure peak child RSS for a large CSV/TSV-to-typed-query route.

The benchmark creates an incompressible delimited source above the in-memory
materialization limit, runs `stream-typed-query`, checks the typed predicate
result against an independent row reference, verifies source preservation,
and reports peak RSS for the single child process.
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


def run(binary: Path, operation: str, source: Path, output: Path, parameter: str) -> dict:
    completed = subprocess.run(
        [str(binary), "--cli", operation, str(source), str(output), parameter],
        check=True,
        text=True,
        capture_output=True,
    )
    try:
        outcome = json.loads(completed.stdout)
    except json.JSONDecodeError as error:
        raise RuntimeError(f"{operation} returned invalid CLI JSON: {error}") from error
    if not isinstance(outcome, dict):
        raise RuntimeError(f"{operation} CLI response must be a JSON object")
    preview = outcome.get("preview")
    if not isinstance(preview, str):
        raise RuntimeError(f"{operation} CLI response is missing its string preview report")
    try:
        report = json.loads(preview)
    except json.JSONDecodeError as error:
        raise RuntimeError(f"{operation} preview contains invalid report JSON: {error}") from error
    if not isinstance(report, dict):
        raise RuntimeError(f"{operation} preview report must be a JSON object")
    return report


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path, help="headless data-studio executable")
    parser.add_argument("--rows", type=int, default=24_000)
    parser.add_argument("--payload-chars", type=int, default=800)
    parser.add_argument("--max-rss-kib", type=int, default=512 * 1024)
    args = parser.parse_args()
    binary = args.binary.resolve()
    if not binary.is_file() or not 1 <= args.rows <= 2_000_000:
        parser.error("binary must exist and rows must be between 1 and 2,000,000")
    if not 128 <= args.payload_chars <= 8 * 1024 * 1024:
        parser.error("payload-chars must be between 128 and 8 MiB")
    if platform.system() != "Linux":
        parser.error("peak-RSS measurement currently requires Linux")

    with tempfile.TemporaryDirectory(prefix="data-studio-typed-query-") as temporary:
        root = Path(temporary)
        source, output = root / "large.tsv", root / "result.csv"
        with source.open("w", encoding="utf-8", newline="") as stream:
            writer = csv.writer(stream, delimiter="\t", lineterminator="\n")
            writer.writerow(("id", "score", "bucket", "payload"))
            for row in range(args.rows):
                seed = row + 0x517C_C1B7
                payload_chars = []
                for _ in range(args.payload_chars):
                    seed = (seed * 6_364_136_223_846_793_005 + 1) & 0xFFFF_FFFF_FFFF_FFFF
                    payload_chars.append(chr(ord("a") + ((seed >> 32) % 26)))
                writer.writerow((row, row / 4, row % 16, "".join(payload_chars)))
        input_bytes = source.stat().st_size
        if input_bytes <= 16 * 1024 * 1024 or input_bytes > 256 * 1024 * 1024:
            parser.error("fixture must exceed 16 MiB and remain within the 256 MiB delimited bound")
        before = sha256(source)
        settings = json.dumps(
            {
                "columns": ["id", "score"],
                "filters": [
                    {"column": "id", "comparison": "gte", "value": str(args.rows - 2)},
                    {"column": "score", "comparison": "gte", "value": str((args.rows - 2) / 4)},
                ],
                "schema": {"overrides": {"id": "int64", "score": "float64"}},
            },
            separators=(",", ":"),
        )
        result = run(binary, "stream-typed-query", source, output, settings)
        peak_rss_kib = resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss
        with output.open("r", encoding="utf-8", newline="") as stream:
            rows = list(csv.DictReader(stream))
        expected_ids = [str(args.rows - 2), str(args.rows - 1)]
        if [row["id"] for row in rows] != expected_ids:
            raise SystemExit("streamed query output does not match the independent generated-row reference")
        if result["typed_stage_rows"] != args.rows or result["output_rows"] != len(expected_ids):
            raise SystemExit("streamed query report has unexpected row counts")

        grouped_output = root / "grouped.csv"
        grouped_settings = json.dumps(
            {
                "columns": [],
                "group_by": ["bucket"],
                "aggregations": [
                    {"name": "rows", "column": "id", "function": "count"},
                    {"name": "score_sum", "column": "score", "function": "sum"},
                ],
                "schema": {
                    "overrides": {
                        "id": "int64",
                        "score": "float64",
                        "bucket": "int64",
                        "payload": "string",
                    }
                },
            },
            separators=(",", ":"),
        )
        grouped_result = run(
            binary, "stream-typed-query", source, grouped_output, grouped_settings
        )
        with grouped_output.open("r", encoding="utf-8", newline="") as stream:
            grouped_rows = list(csv.DictReader(stream))
        actual_groups = {
            int(row["bucket"]): (int(row["rows"]), float(row["score_sum"]))
            for row in grouped_rows
        }
        expected_groups = {
            bucket: (
                len(range(bucket, args.rows, 16)),
                sum(row / 4 for row in range(bucket, args.rows, 16)),
            )
            for bucket in range(min(16, args.rows))
        }
        if actual_groups.keys() != expected_groups.keys():
            raise SystemExit("streamed grouped output has unexpected keys")
        for bucket, (expected_count, expected_sum) in expected_groups.items():
            actual_count, actual_sum = actual_groups[bucket]
            if actual_count != expected_count or abs(actual_sum - expected_sum) > 1e-8:
                raise SystemExit("streamed grouped output differs from the independent reference")
        if grouped_result["input_rows"] != args.rows or grouped_result["output_rows"] != len(expected_groups):
            raise SystemExit("streamed grouped query report has unexpected row counts")
        if before != sha256(source):
            raise SystemExit("streamed query modified its input")
        if peak_rss_kib > args.max_rss_kib:
            raise SystemExit(f"peak RSS {peak_rss_kib} KiB exceeds budget {args.max_rss_kib} KiB")
        print(json.dumps({
            "benchmark": "stream-typed-query-and-grouped-aggregation",
            "rows": args.rows,
            "input_bytes": input_bytes,
            "output_rows": len(rows),
            "output_bytes": output.stat().st_size,
            "grouped_output_rows": len(grouped_rows),
            "grouped_output_bytes": grouped_output.stat().st_size,
            "source_unchanged": True,
            "peak_rss_kib": peak_rss_kib,
            "rss_budget_kib": args.max_rss_kib,
            "measurement_method": "resource.getrusage(RUSAGE_CHILDREN).ru_maxrss",
            "platform": platform.platform(),
            "operation_report": result,
            "grouped_operation_report": grouped_result,
        }, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
