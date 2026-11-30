#!/usr/bin/env python3
"""Measure a complete duplicate-heavy typed join pipeline on Linux.

Inputs are larger than the in-memory sample table cap. The application stages
both CSV files to typed Parquet, builds an indexed SQLite join spool, and
streams a result while this script samples child RSS and temporary files. Every
output pair is compared with an independently generated reference. Reported
budgets are application limits; RSS and temporary bytes are observations, not
OS-enforced quotas.
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
import os
from pathlib import Path
import platform
import stat
import subprocess
import tempfile
import time


def sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def tree_bytes(root: Path) -> int:
    total = 0

    def ignore_walk_error(_: OSError) -> None:
        # Scratch files can be atomically removed while the child is running.
        return None

    for directory, _, files in os.walk(root, onerror=ignore_walk_error, followlinks=False):
        for name in files:
            try:
                info = os.stat(Path(directory) / name, follow_symlinks=False)
            except FileNotFoundError:
                continue
            if stat.S_ISREG(info.st_mode):
                total += info.st_size
    return total


def rss_kib(pid: int) -> int:
    try:
        status = Path(f"/proc/{pid}/status").read_text(encoding="ascii")
    except (FileNotFoundError, ProcessLookupError):
        return 0
    for line in status.splitlines():
        if line.startswith("VmRSS:"):
            return int(line.split()[1])
    return 0


def payload(row: int, salt: int, width: int) -> str:
    value = (row + salt) & 0xFFFF_FFFF_FFFF_FFFF
    result: list[str] = []
    for _ in range(width):
        value ^= value >> 12
        value ^= (value << 25) & 0xFFFF_FFFF_FFFF_FFFF
        value ^= value >> 27
        value = (value * 0x2545_F491_4F6C_DD1D) & 0xFFFF_FFFF_FFFF_FFFF
        result.append(chr(ord("a") + value % 26))
    return "".join(result)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path, help="headless data-studio executable")
    parser.add_argument("--rows", type=int, default=60_000)
    parser.add_argument("--payload-chars", type=int, default=280)
    parser.add_argument("--max-rss-kib", type=int, default=768 * 1024)
    parser.add_argument("--max-temp-bytes", type=int, default=512 * 1024 * 1024)
    parser.add_argument(
        "--transformed-pipeline",
        action="store_true",
        help="benchmark a join followed by typed dataset filtering and projection",
    )
    args = parser.parse_args()
    binary = args.binary.resolve()
    if not binary.is_file() or not 20_000 <= args.rows <= 200_000:
        parser.error("binary must exist and rows must be between 20,000 and 200,000")
    if not 128 <= args.payload_chars <= 2_048:
        parser.error("payload-chars must be between 128 and 2,048")
    if platform.system() != "Linux" or not Path("/proc/self/status").exists():
        parser.error("process RSS measurement currently requires Linux /proc")

    with tempfile.TemporaryDirectory(prefix="data-studio-typed-join-") as temporary:
        root = Path(temporary)
        scratch = root / "scratch"
        scratch.mkdir(mode=0o700)
        left = root / "left.csv"
        right = root / "right.csv"
        output = root / "joined.csv"
        with left.open("w", encoding="utf-8", newline="") as stream:
            writer = csv.writer(stream, lineterminator="\n")
            writer.writerow(("key", "left_id", "left_payload"))
            for row in range(args.rows):
                writer.writerow((row // 2, row, payload(row, 0xA5A5, args.payload_chars)))
        with right.open("w", encoding="utf-8", newline="") as stream:
            writer = csv.writer(stream, lineterminator="\n")
            writer.writerow(("lookup_key", "right_id", "right_payload"))
            for row in range(args.rows):
                writer.writerow((row // 3, row, payload(row, 0x5A5A, args.payload_chars)))

        left_bytes = left.stat().st_size
        right_bytes = right.stat().st_size
        if max(left_bytes, right_bytes) <= 16 * 1024 * 1024:
            parser.error("generated CSV fixtures must exceed the 16 MiB materialization cap")
        left_hash, right_hash = sha256(left), sha256(right)
        join_settings = {
            "right_path": str(right),
            "left_keys": ["key"],
            "right_keys": ["lookup_key"],
            "kind": "left",
            "memory_budget_bytes": 16 * 1024 * 1024,
            "temporary_storage_budget_bytes": args.max_temp_bytes,
            "output_row_limit": 2_000_000,
        }
        if args.transformed_pipeline:
            operation = "stream-typed-join-pipeline"
            settings_value = {
                "join": join_settings,
                "query": {
                    "columns": ["key", "left_id", "right.right_id"],
                    "filter": {
                        "column": "left_id",
                        "comparison": "gte",
                        "value": str(args.rows // 2),
                    },
                },
            }
        else:
            operation = "stream-typed-join"
            settings_value = join_settings
        settings = json.dumps(settings_value, separators=(",", ":"))
        env = os.environ.copy()
        env["TMPDIR"] = str(scratch)
        process = subprocess.Popen(
            [str(binary), "--cli", operation, str(left), str(output), settings],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            env=env,
        )
        peak_rss = 0
        peak_temp = 0
        started = time.perf_counter()
        while process.poll() is None:
            peak_rss = max(peak_rss, rss_kib(process.pid))
            peak_temp = max(peak_temp, tree_bytes(scratch))
            time.sleep(0.005)
        stdout, stderr = process.communicate()
        elapsed = time.perf_counter() - started
        if process.returncode:
            raise RuntimeError(f"typed join failed ({process.returncode}): {stderr}")
        outer = json.loads(stdout)
        report = json.loads(outer["preview"])

        # Check every output row against a generated many-to-many reference.
        with output.open("r", encoding="utf-8", newline="") as stream:
            observed = iter(csv.DictReader(stream))
            expected_count = 0
            first_left_id = args.rows // 2 if args.transformed_pipeline else 0
            for left_id in range(first_left_id, args.rows):
                key = left_id // 2
                item_base = {
                    "key": str(key),
                    "left_id": str(left_id),
                }
                if not args.transformed_pipeline:
                    item_base["left_payload"] = payload(left_id, 0xA5A5, args.payload_chars)
                first_right = key * 3
                if first_right < args.rows:
                    for right_id in range(first_right, min(first_right + 3, args.rows)):
                        item = next(observed)
                        if (
                            any(item[name] != value for name, value in item_base.items())
                            or item["right.right_id"] != str(right_id)
                            or (
                                not args.transformed_pipeline
                                and item["right.right_payload"]
                                != payload(right_id, 0x5A5A, args.payload_chars)
                            )
                        ):
                            raise SystemExit("many-to-many output differs from independent reference")
                        expected_count += 1
                else:
                    item = next(observed)
                    if (
                        any(item[name] != value for name, value in item_base.items())
                        or item["right.right_id"] != ""
                        or (
                            not args.transformed_pipeline
                            and item["right.right_payload"] != ""
                        )
                    ):
                        raise SystemExit("unmatched left row differs from independent reference")
                    expected_count += 1
            if next(observed, None) is not None:
                raise SystemExit("join output contains unexpected additional rows")

        join_report = report["join"] if args.transformed_pipeline else report
        query_report = report["query"] if args.transformed_pipeline else report
        intermediate_bytes = report.get("intermediate_bytes")
        if query_report["output_rows"] != expected_count:
            raise SystemExit("join row count differs from independent reference")
        if join_report["combined_temporary_peak_bytes"] > args.max_temp_bytes:
            raise SystemExit("reported staged inputs and join spool exceeded the configured budget")
        if args.transformed_pipeline and (intermediate_bytes is None or intermediate_bytes <= 0):
            raise SystemExit("typed join pipeline did not produce its private Parquet stage")
        if peak_temp > args.max_temp_bytes:
            raise SystemExit("observed temporary files exceeded the configured budget")
        if peak_rss > args.max_rss_kib:
            raise SystemExit("observed child RSS exceeded the benchmark threshold")
        if sha256(left) != left_hash or sha256(right) != right_hash:
            raise SystemExit("typed join modified an input source")
        if list(scratch.iterdir()):
            raise SystemExit("private join scratch files were not cleaned")

        print(json.dumps({
            "benchmark": "disk-backed-typed-many-to-many-join-with-query" if args.transformed_pipeline else "disk-backed-typed-many-to-many-join",
            "left_source_bytes": left_bytes,
            "right_source_bytes": right_bytes,
            "left_rows": args.rows,
            "right_rows": args.rows,
            "output_rows": expected_count,
            "join_output_rows": join_report["output_rows"],
            "intermediate_parquet_bytes": intermediate_bytes,
            "temporary_storage_budget_bytes": args.max_temp_bytes,
            "reported_join_temp_peak_bytes": join_report["combined_temporary_peak_bytes"],
            "observed_peak_temp_bytes": peak_temp,
            "peak_child_rss_kib": peak_rss,
            "runtime_seconds": elapsed,
            "output_bytes": output.stat().st_size,
            "reference_correct": True,
            "source_unchanged": True,
            "scratch_cleaned": True,
            "measurement_scope": "Linux /proc RSS and private TMPDIR sampled every 5 ms; application budgets are not OS quotas",
            "platform": platform.platform(),
            "join_report": join_report,
            "query_report": report.get("query"),
        }, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
