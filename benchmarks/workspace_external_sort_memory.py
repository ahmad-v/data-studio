#!/usr/bin/env python3
"""Measure the existing multi-run typed CSV workspace sort.

The benchmark generates a delimited source larger than the materialization
limit, sorts the complete dataset using three typed keys, and independently
checks pages at the beginning, middle, and end against a Python reference.
It samples the child process RSS and private temporary files while each sort
runs. These application budgets and observations are not OS-enforced quotas.
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
import os
from pathlib import Path
import platform
import subprocess
import tempfile
import time


def sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def process_rss_kib(pid: int) -> int:
    try:
        status = Path(f"/proc/{pid}/status").read_text(encoding="ascii")
    except (FileNotFoundError, ProcessLookupError):
        return 0
    for line in status.splitlines():
        if line.startswith("VmRSS:"):
            return int(line.split()[1])
    return 0


def tree_bytes(root: Path) -> int:
    total = 0
    for path in root.rglob("*"):
        if path.is_file():
            try:
                total += path.stat().st_size
            except FileNotFoundError:
                continue
    return total


def run_query(binary: Path, source: Path, scratch: Path, offset: int,
              rows: int, env: dict[str, str]) -> tuple[dict, int, int, float]:
    settings = json.dumps(
        {
            "offset": offset,
            "limit": 100,
            "sort_keys": [
                {"column": "bucket"},
                {"column": "rank", "descending": True},
                {"column": "id"},
            ],
        },
        separators=(",", ":"),
    )
    process = subprocess.Popen(
        [str(binary), "--cli", "inspect-table", str(source), "", settings],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        env=env,
    )
    peak_rss = 0
    peak_scratch = 0
    started = time.perf_counter()
    while process.poll() is None:
        peak_rss = max(peak_rss, process_rss_kib(process.pid))
        peak_scratch = max(peak_scratch, tree_bytes(scratch))
        time.sleep(0.005)
    stdout, stderr = process.communicate()
    elapsed = time.perf_counter() - started
    if process.returncode:
        raise RuntimeError(f"external typed sort failed: {stderr}")
    try:
        outer = json.loads(stdout)
        report = json.loads(outer["preview"])
    except (json.JSONDecodeError, KeyError, TypeError) as error:
        raise RuntimeError(f"external sort returned an invalid report: {error}") from error
    if not isinstance(report, dict):
        raise RuntimeError("external sort report must be a JSON object")
    if report.get("source_rows") != rows or report.get("total_rows") != rows:
        raise RuntimeError("external sort did not cover the complete source dataset")
    if report.get("row_offset") != offset or report.get("displayed_rows") != min(100, rows - offset):
        raise RuntimeError("external sort returned an incorrect page boundary")
    if report.get("external_sort_run_count", 0) <= 1:
        raise RuntimeError("fixture did not force multiple external sort runs")
    if peak_scratch == 0:
        raise RuntimeError("sort completed without observable private external-run files")
    return report, peak_rss, peak_scratch, elapsed


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path, help="headless data-studio executable")
    parser.add_argument("--rows", type=int, default=400_000)
    parser.add_argument("--max-rss-kib", type=int, default=512 * 1024)
    parser.add_argument("--max-spool-bytes", type=int, default=1024 * 1024 * 1024)
    args = parser.parse_args()
    binary = args.binary.resolve()
    if not binary.is_file() or not 100_001 <= args.rows <= 2_000_000:
        parser.error("binary must exist and rows must be 100,001 to 2,000,000")
    if platform.system() != "Linux" or not Path("/proc/self/status").exists():
        parser.error("peak process RSS measurement currently requires Linux /proc")

    with tempfile.TemporaryDirectory(prefix="data-studio-sort-bench-") as temporary:
        root = Path(temporary)
        scratch = root / "private-temp"
        scratch.mkdir(mode=0o700)
        source = root / "large-sort.csv"
        with source.open("w", encoding="utf-8", newline="") as stream:
            writer = csv.writer(stream, lineterminator="\n")
            writer.writerow(("id", "bucket", "rank", "payload"))
            for row in range(args.rows):
                writer.writerow((row, (row * 17) % 131, row % 19, f"row-{row:09}-" + "x" * 48))
        source_bytes = source.stat().st_size
        if source_bytes <= 16 * 1024 * 1024 or source_bytes > 256 * 1024 * 1024:
            parser.error("fixture must exceed the 16 MiB materialization limit and stay within 256 MiB")
        source_hash = sha256(source)

        # The independent reference is held only by this benchmark driver. The
        # Rust child is measured separately and must order every fetched page.
        reference = sorted(range(args.rows), key=lambda row: ((row * 17) % 131, -(row % 19), row))
        offsets = sorted({0, args.rows // 2, max(0, args.rows - 100)})
        env = os.environ.copy()
        env["TMPDIR"] = str(scratch)
        peak_rss = 0
        peak_temp = 0
        max_spool = 0
        elapsed = 0.0
        run_counts = []
        page_results = []
        for offset in offsets:
            report, child_rss, scratch_bytes, seconds = run_query(
                binary, source, scratch, offset, args.rows, env
            )
            ids = [row[0] for row in report["rows"]]
            if ids != reference[offset : offset + 100]:
                raise SystemExit(f"typed external sort page at offset {offset} differs from reference")
            peak_rss = max(peak_rss, child_rss)
            peak_temp = max(peak_temp, scratch_bytes)
            max_spool = max(max_spool, report["external_sort_spool_bytes"])
            run_counts.append(report["external_sort_run_count"])
            elapsed += seconds
            page_results.append({"offset": offset, "rows_verified": len(ids)})
            if list(scratch.iterdir()):
                raise SystemExit("external sort did not clean private run files")

        if source_hash != sha256(source):
            raise SystemExit("external sort modified its source file")
        if peak_rss > args.max_rss_kib or max_spool > args.max_spool_bytes:
            raise SystemExit("observed process RSS or application spool bytes exceeded the configured budget")
        print(json.dumps({
            "benchmark": "typed-csv-external-multi-key-sort",
            "source_bytes": source_bytes,
            "input_rows": args.rows,
            "verified_page_rows": sum(item["rows_verified"] for item in page_results),
            "page_results": page_results,
            "sort_keys": ["bucket ASC", "rank DESC", "id ASC"],
            "sort_run_counts": run_counts,
            "peak_serialized_spool_bytes": max_spool,
            "sampled_peak_private_temp_bytes": peak_temp,
            "sampled_peak_child_rss_kib": peak_rss,
            "configured_max_spool_bytes": args.max_spool_bytes,
            "configured_max_rss_kib": args.max_rss_kib,
            "runtime_seconds_for_three_full_sorts": elapsed,
            "source_unchanged": True,
            "private_temp_cleaned_after_each_run": True,
            "reference_correct": True,
            "measurement_scope": "Linux /proc RSS sampled every 5 ms; private file bytes sampled every 5 ms; configured budgets are application limits, not OS-enforced quotas",
            "platform": platform.platform(),
        }, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
