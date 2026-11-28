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
