# Format and operation compatibility

No capability is marked device-verified or released. The merged typed-processing baseline passed the five-target native matrix and Integration. The typed CSV/TSV route expansion in this development change adds numeric comparisons and null-aware row selection; its hosted verification is pending. The machine-readable registry is a development inventory, not an advertised capability list.

| Operation | Route | Evidence status |
|---|---|---|
| drop-missing | Drop rows missing a selected value; CSV/TSV and supported scalar Parquet use typed nulls | Typed route regression added; hosted verification pending |
| fill-missing | Fill blanks in a selected column | Linux fixture-tested |
| rename-column | Typed CSV/TSV and supported flat Parquet rename with preview and supported output | New regression route; hosted verification pending |
| preview | CSV / first XLSX sheet text preview | implemented-unverified |
| stream-filter-export | CSV/TSV only: infer Boolean, Int64, UInt64, finite Float64, date, time, datetime or string predicates; apply up to eight `eq`/`ne`/`lt`/`lte`/`gt`/`gte` comparisons and stream selected original-text columns to a new file in source order; bounded to 256 MiB input/output, 8 MiB records and 2 million rows | Large-file projection, typed filter, null, formula-guard, cancellation, output-bound and no-clobber fixtures added; hosted verification pending |
| stream-numeric-summary | CSV/TSV two-pass inference or Parquet projected-column batches for Int64/UInt64/Float64; reports null count and Welford mean, sample variance/SD and range. Delimited inputs: 256 MiB, 8 MiB/record and 2 million rows. Parquet: 2 GiB file, 512 MiB selected decoded bytes and 8,192 row groups | Independent-reference fixture over a >16 MiB Parquet file, cancellation, unsafe-integer precision rejection, source preservation and delimited large-file tests pass locally; hosted verification pending |
| stream-typed-query | CSV/TSV typed import via temporary Parquet stage or direct Parquet source; up to eight typed predicates combined with AND by default or OR using `filter_logic: "any"`; up to 32 nullable Float64 add/sub/mul/div expressions; optional bounded incremental grouped count/sum/mean/unbiased sample variance/sample standard deviation/min/max over Boolean/Int64/UInt64/Float64/UTF-8 keys and numeric values. Min/max preserve Int64, UInt64 or Float64 source types, including exact large integer extrema. Group state spills typed partial runs to private SQLite under an estimated-memory and temporary-storage budget. Parquet/CSV/TSV output is written in bounded batches. Delimited source: 256 MiB, 8 MiB/record, 2 million rows; temp/final output: 512 MiB; Parquet source: 2 GiB, 512 MiB projected decoded bytes and 8,192 row groups | Existing grouped and expression fixtures; the new join work does not alter this route |
| stream-typed-join | New `stream-typed-join` operation accepts CSV/TSV (bounded typed Parquet staging) and flat Parquet inputs. Supports inner/left/right/full joins over one to eight typed keys, including composite keys, duplicate and many-to-many expansion, exact Int64/UInt64/Float64, dates, times, timestamps and UTF-8/categorical labels. Any null component prevents a match. Output retains left key columns, coalescing the right keys into them for unmatched right rows; right non-key fields are prefixed `right.`. The build side is stored in an indexed private SQLite database and result batches stream to Parquet/CSV/TSV. Source, row, decoded-column, row-payload, output-row, output-byte, memory-estimate and combined staging/spool limits apply; configured budgets are not OS quotas. | Implementation and unit regressions added; hosted Check/Integration plus large-file RSS/temp benchmark pending |
| inspect-schema | Infer or validate scalar types and metadata | Linux fixture-tested; native matrix pending |
| export-typed-parquet | Arrow scalar, temporal and categorical Parquet export with import round-trip | Linux fixture-tested; native matrix pending |
| filter | Type-aware equality and inequality for supported CSV/TSV and scalar Parquet inputs, with preview and delimited or Parquet output | Regression route added; hosted verification pending |
| filter-number-* | Typed finite numeric comparisons and inclusive ranges; nulls are excluded, integer comparisons outside the exact float range fail explicitly | Regression route added; hosted verification pending |
| sort | Stable typed ascending order with nulls last for supported CSV/TSV and scalar Parquet inputs | Regression route added; hosted verification pending |
| drop-rows-any-missing | Drop rows with one or more typed null cells | Typed route regression added; hosted verification pending |
| head-rows / tail-rows / reverse-rows | Preserve typed values while selecting or reordering row windows | Typed route regression added; hosted verification pending |
| deduplicate | Keep the first occurrence of each exact row | Linux fixture-tested |
| mask-column | Replace nonempty cells in one selected column | Linux fixture and CLI-tested |
| inner-join | Typed join for CSV/TSV and supported scalar Parquet; text fallback for other supported inputs | Typed regression route added; hosted verification pending |
| left-join | Exact text key left outer join; duplicate matches expand; blank keys do not match | Linux fixture-tested |
| right-join | Exact text key right outer join; right row order and unmatched blank-key rows retained | Linux fixture-tested |
| full-join | Exact text full outer join; unmatched rows from both sides retained | Linux fixture-tested |
| run-project | Legacy text projects plus typed numeric, string and null-aware Boolean expressions, typed filtering, sorting, joins, aggregation and Parquet output | New Boolean project fixture covers nullable Boolean output and three-valued filter semantics; hosted verification pending |
| select-sql | One read-only SQLite SELECT over the imported text table | Linux fixture and reference CLI-tested |
| group-summary | CSV/TSV use bounded two-pass typed aggregation without retaining rows; XLSX and scalar Parquet use typed materialized aggregation; null counts and numeric result types are preserved | New >16 MiB streaming regression added; local Cargo verification withheld due workspace storage |
| summary | Numeric column n, missing, mean, sample SD, min/max | implemented-unverified |
| export | CSV formula guard; Parquet UTF-8 columns | implemented-unverified |
| linear-regression | Ordinary least squares with intercept and complete numeric pairs | Linux fixture and CLI-tested |
| correlation | Pearson coefficient on complete numeric pairs | Linux fixture-tested |
| line-chart | Labeled vector SVG/PDF lines in table order; native Parameter JSON supports Localwright linear/log10 axes, 2–12 ticks, fixed/scientific labels and legend choice for single/multi-series; log axes require positive inputs | Route fixtures cover reproducible log ticks, labels, legend control and invalid scales; hosted Check/Integration pending |
| scatter | Labeled vector SVG/PDF with the same optional axis/tick/legend JSON controls as line-chart; log axes require positive inputs | Route fixtures cover multi-series configured rendering and invalid scales/ticks; hosted Check/Integration pending |
| error-bar-chart | Labeled uncertainty SVG/PDF; accepts the same optional axis/tick/legend controls; supplied bounds must contain estimates and log axes require positive input values | Configured log-axis/error-bar fixture added alongside existing invalid-bound and source-preservation checks; hosted Check/Integration pending |

See section 04-07 and 10 of the master specification for complete targets.

| colored-scatter | Typed numeric x/y/value columns; Localwright scientific palette and accessible colorbar; fixed limits and linear/log axes; SVG or physical-size vector PDF | Added native operation fixtures for palette labels, limits, log axes, PDF dimensions, invalid configuration, no-overwrite and source preservation; hosted verification pending |
