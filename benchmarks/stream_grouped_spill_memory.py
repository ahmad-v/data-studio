#!/usr/bin/env python3
"""Exercise disk-backed typed grouping and measure its actual child resources.

The generated fixture has 120,000 unique groups followed by a heavily skewed
hot group. A 1 MiB application state budget forces aggregation spills. The
script measures child RSS from /proc and peak scratch-directory file bytes,
then checks every output row against an independent generated reference.
These are observed process/filesystem measurements, not OS-enforced limits.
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


def report_from_cli(binary: Path, operation: str, source: Path, output: Path,
                    settings: str, env: dict[str, str]) -> dict:
    result = subprocess.run(
        [str(binary), "--cli", operation, str(source), str(output), settings],
        check=True,
        text=True,
        capture_output=True,
        env=env,
    )
    outer = json.loads(result.stdout)
    return json.loads(outer["preview"])


def tree_bytes(root: Path) -> int:
    return sum(path.stat().st_size for path in root.rglob("*") if path.is_file())


def rss_kib(pid: int) -> int:
    try:
        status = Path(f"/proc/{pid}/status").read_text(encoding="ascii")
    except (FileNotFoundError, ProcessLookupError):
        return 0
    for line in status.splitlines():
        if line.startswith("VmRSS:"):
            return int(line.split()[1])
    return 0


def run_measured(binary: Path, source: Path, output: Path, settings: str,
                 scratch: Path, env: dict[str, str]) -> tuple[dict, int, int, float]:
    process = subprocess.Popen(
        [str(binary), "--cli", "stream-typed-query", str(source), str(output), settings],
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
        raise RuntimeError(f"streamed grouping failed ({process.returncode}): {stderr}")
    outer = json.loads(stdout)
    return json.loads(outer["preview"]), peak_rss, peak_temp, elapsed


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path, help="headless data-studio executable")
    parser.add_argument("--unique-groups", type=int, default=120_000)
    parser.add_argument("--max-rss-kib", type=int, default=768 * 1024)
    parser.add_argument("--max-spool-bytes", type=int, default=1024 * 1024 * 1024)
    args = parser.parse_args()
    binary = args.binary.resolve()
    if not binary.is_file() or not 100_001 <= args.unique_groups <= 500_000:
        parser.error("binary must exist and unique-groups must be 100,001 to 500,000")
    if platform.system() != "Linux" or not Path("/proc/self/status").exists():
        parser.error("process RSS measurement currently requires Linux /proc")

    with tempfile.TemporaryDirectory(prefix="data-studio-spill-bench-") as temporary:
        root = Path(temporary)
        scratch = root / "scratch"
        scratch.mkdir(mode=0o700)
        source = root / "groups.csv"
        parquet = root / "groups.parquet"
        output = root / "groups-result.csv"
        with source.open("w", encoding="utf-8", newline="") as stream:
            writer = csv.writer(stream, lineterminator="\n")
            writer.writerow(("group", "value"))
            for row in range(args.unique_groups):
                writer.writerow((f"key-{row:06}", row % 3))
            for row in range(args.unique_groups):
                writer.writerow(("hot", row % 3))
        input_bytes = source.stat().st_size
        source_hash = sha256(source)
        child_env = os.environ.copy()
        child_env["TMPDIR"] = str(scratch)

        import_settings = json.dumps(
            {"overrides": {"group": "string", "value": "int64"}},
            separators=(",", ":"),
        )
        import_report = report_from_cli(
            binary, "stream-import-parquet", source, parquet, import_settings, child_env
        )
        query_settings = json.dumps(
            {
                "columns": [],
                "group_by": ["group"],
                "aggregations": [
                    {"name": "n", "column": "value", "function": "count"},
                    {"name": "sum", "column": "value", "function": "sum"},
                    {"name": "mean", "column": "value", "function": "mean"},
                    {"name": "variance", "column": "value", "function": "variance"},
                ],
                "memory_budget_bytes": 1_048_576,
                "temporary_storage_budget_bytes": args.max_spool_bytes,
            },
            separators=(",", ":"),
        )
        query_report, peak_rss, peak_temp, elapsed = run_measured(
            binary, parquet, output, query_settings, scratch, child_env
        )
        expected_groups = args.unique_groups + 1
        rows = 0
        hot_observed = None
        with output.open("r", encoding="utf-8", newline="") as stream:
            for record in csv.DictReader(stream):
                group = record["group"]
                if group == "hot":
                    hot_observed = record
                else:
                    index = int(group.removeprefix("key-"))
                    if record["n"] != "1" or record["sum"] != str(index % 3):
                        raise SystemExit(f"incorrect aggregate for {group}")
                    if float(record["mean"]) != float(index % 3) or record["variance"] != "":
                        raise SystemExit(f"incorrect singleton statistics for {group}")
                rows += 1
        ones = (args.unique_groups + 1) // 3
        twos = args.unique_groups // 3
        expected_sum = ones + 2 * twos
        expected_mean = expected_sum / args.unique_groups
        expected_variance = (
            (ones + 4 * twos) - expected_sum * expected_sum / args.unique_groups
        ) / (args.unique_groups - 1)
        if hot_observed is None or int(hot_observed["n"]) != args.unique_groups:
            raise SystemExit("skewed hot-group count differs from independent reference")
        if int(hot_observed["sum"]) != expected_sum or abs(float(hot_observed["mean"]) - expected_mean) > 1e-12:
            raise SystemExit("skewed hot-group sum/mean differs from independent reference")
        if abs(float(hot_observed["variance"]) - expected_variance) > 1e-10:
            raise SystemExit("merged sample variance differs from independent reference")
        if rows != expected_groups or query_report["output_rows"] != expected_groups:
            raise SystemExit("result group count differs from independent reference")
        if query_report["group_spill_runs"] == 0:
            raise SystemExit("configured fixture did not exercise disk-backed spill")
        if peak_rss > args.max_rss_kib or peak_temp > args.max_spool_bytes:
            raise SystemExit("observed RSS or temporary storage exceeded the benchmark limit")
        if source_hash != sha256(source):
            raise SystemExit("aggregation modified the source CSV")
        if list(scratch.iterdir()):
            raise SystemExit("private aggregation scratch artifacts were not cleaned")

        print(json.dumps({
            "benchmark": "spillable-typed-grouped-aggregation",
            "source_bytes": input_bytes,
            "input_parquet_bytes": parquet.stat().st_size,
            "input_rows": query_report["input_rows"],
            "unique_groups": rows,
            "group_memory_budget_bytes": query_report["group_memory_budget_bytes"],
            "configured_temp_budget_bytes": args.max_spool_bytes,
            "observed_peak_temp_bytes": peak_temp,
            "serialized_spill_bytes": query_report["group_spill_serialized_bytes"],
            "spill_runs": query_report["group_spill_runs"],
            "peak_child_rss_kib": peak_rss,
            "rss_limit_kib": args.max_rss_kib,
            "runtime_seconds": elapsed,
            "output_bytes": output.stat().st_size,
            "reference_correct": True,
            "source_unchanged": True,
            "spill_scratch_cleaned": True,
            "measurement_scope": "process RSS sampled from Linux /proc; private temporary file bytes sampled every 5 ms; budgets are application limits, not OS quotas",
            "platform": platform.platform(),
            "import_report": import_report,
            "query_report": query_report,
        }, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
