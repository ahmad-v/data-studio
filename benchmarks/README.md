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
