# Streaming execution benchmark

Run on Linux after a headless build:

```sh
cargo build --locked --no-default-features --bin data-studio
python3 benchmarks/stream_filter_memory.py target/debug/data-studio
```

The script generates a deterministic CSV incrementally, measures the CLI
process's peak resident set with Linux `getrusage`, validates the exact filtered
row count, and confirms the source hash is unchanged. It defaults to 1.5 million
rows and fails if RSS exceeds 256 MiB or the generated input crosses the
operation's 256 MiB input bound. Override `--rows` or `--max-rss-kib` only when
recording a clearly identified different benchmark profile. Keep the emitted
JSON with CI artifacts when comparing toolchains or implementation revisions.

This measurement covers `stream-filter-export` on CSV only. It does not imply
that materialized transforms are out-of-core, nor does it establish a maximum
dataset size beyond this bounded route.

Measure the typed, two-pass CSV-to-Parquet importer separately:

```sh
python3 benchmarks/stream_typed_import_memory.py target/debug/data-studio
```

This creates a CSV larger than the 16 MiB materialization limit, checks typed
Parquet row count and schema output, independently summarizes the Parquet
numeric column against a generated reference, confirms source preservation,
and records the import process peak RSS. Its default 68,000-row fixture is
subject to the operation's 256 MiB input bound and the same 256 MiB RSS budget.
The measurement covers this streaming import route only; downstream joins,
sorting, and other transformations retain their separately documented limits.

Local Linux x86_64 development measurement on 2026-11-28: 68,000 rows,
35,795,343-byte CSV, 767,806-byte Parquet, independently checked mean 4.0,
source unchanged, and 37,880 KiB peak child RSS. This is one local development
measurement, not native-matrix or package verification.

Exercise spillable typed grouped aggregation separately:

```sh
python3 benchmarks/stream_grouped_spill_memory.py target/debug/data-studio
```

This generates 120,000 unique groups plus a 120,000-row skewed group, imports
them to typed Parquet, and runs count, sum, mean, and sample variance with a
1 MiB estimated in-memory aggregation budget. It independently checks every
group and the skewed sample variance, measures the query process RSS from
`/proc`, samples peak private temporary-file bytes, records spill runs/runtime/
output size, and verifies that the source is unchanged and temporary files are
cleaned. It is an observed Linux x64 benchmark, not an OS resource sandbox or a
claim of generalized out-of-core joins/sorting. CI runs it in the Integration
workflow; preserve that output as the actual evidence for each verified code
head.

Local Linux x86_64 measurement on 2026-11-30 for code head `09709a9`: 240,000
rows, 2,280,012-byte CSV and 2,734,033-byte Parquet input; 120,001 groups;
1 MiB configured group-state budget; 88 spill runs; 35,285,405 serialized spill
bytes and 43,470,848 observed peak temporary-file bytes; 44,004 KiB sampled
peak child RSS; 4.887 seconds; 2,400,081-byte output. All aggregate values
matched the independent reference, the source hash was unchanged, and the
private scratch directory was empty after completion. This is a single local
development measurement; hosted Integration and other-platform behavior remain
separate verification.

Measure the bounded external workspace sorter separately:

```sh
python3 benchmarks/workspace_external_sort_memory.py target/debug/data-studio
```

The benchmark generates a 120,000-row CSV larger than the materialization
byte limit while remaining below the typed cell-count limit, performs
complete-dataset ordering with three typed keys, and verifies
the first, middle, and last 100-row pages against an independently sorted
reference. It records sort-run count, encoded spool bytes, sampled child RSS,
sampled temporary-file usage, runtime and source preservation. The sorter is
bounded by its existing source, run, chunk and spool limits. This is paginated
workspace inspection, not an out-of-core transformed-output route or a claim
of unlimited dataset support. CI executes the benchmark in Integration.

The disk-backed join Integration benchmark also accepts `--transformed-pipeline`.
That variant uses the same generated duplicate-heavy CSV inputs, performs the
many-to-many join into a private Parquet stage, then applies a dataset-wide typed
filter and projection before CSV output. It verifies every retained row against
an independent reference and samples process RSS and private temporary bytes.
This demonstrates one complete bounded join/query composition; it does not
claim that arbitrary processing stages avoid disk materialization.
