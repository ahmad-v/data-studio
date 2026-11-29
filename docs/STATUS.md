# Status | 0.1.0-alpha.1

Alpha source is on GitHub. The initial Rust integration checks ran on Linux x86_64.

| Operation | Scope | Status |
|---|---|---|
| drop-missing | Drop typed nulls from CSV/TSV and supported scalar Parquet routes | New regression fixture; hosted verification pending |
| fill-missing | Fill blanks in a selected column | Legacy route Linux fixture-tested; typed project replacement validates against the existing column type (new targeted tests pending CI) |
| rename-column | Typed CSV/TSV and supported flat Parquet rename; typed preview, CSV/TSV and Parquet output | Regression route added; new hosted verification pending |
| select-columns | Typed CSV/TSV and supported flat Parquet selection; typed preview, CSV/TSV and Parquet output | Regression route added; new hosted verification pending |
| counts | Exact value counts for a column | Linux fixture-tested |
| preview | CSV, TSV, named or first XLSX sheet, or supported flat scalar Parquet cast to text | Linux fixture-tested |
| inspect-schema | Infer or explicitly validate a columnar schema; report types, nulls, categorical dictionary counts, labels and units without modifying input; CSV/TSV parses directly to typed columns | Linux unit and route fixtures passed; five-target hosted verification pending |
| inspect-table | Native typed table with filtered/sorted bounded page navigation; two-pass CSV/TSV filtering and stable external multi-key CSV/TSV sorting | Rust 1.95 local test suite passes 126/126, including a >materialized-limit CSV exercising multiple sorted runs, mixed directions, page offsets and null/stable ordering; hosted Check 46313238994, Integration 46313238986 and five-target Native run 46313238923 all passed for PR #80 code commit `d787fdd`. CSV/TSV sort is bounded to 2 million rows, 8 MiB chunks, 64 runs and 1 GiB temporary spool; XLSX/Parquet sorting remains in-memory; not general out-of-core. |
| stream-filter-export | Two-pass typed predicate inference followed by CSV/TSV projection to a new file; preserves source row order and text, with formula guard | Local headless build plus 1.5 million row benchmark passed 2026-11-28: 138,223,907-byte input, 750,000 expected/output rows, source SHA-256 unchanged, peak child RSS 14,456 KiB; see `benchmarks/` |
| stream-import-parquet | Two-pass typed CSV/TSV inference and bounded Arrow batches to a new Parquet file; supports schema overrides, metadata, nulls and temporal values | Linux headless end-to-end benchmark passed: 68,000 rows, 35,795,343-byte CSV, 767,806-byte Parquet, independently checked mean 4.0, source unchanged, peak child RSS 37,880 KiB; two focused large-file/temporal/cancellation tests pass. Hosted matrix pending. |
| stream-typed-query | Typed CSV/TSV staging through bounded Parquet batches or direct Parquet reads; typed projection/filter/expressions; grouped count/sum/mean/sample variance/stddev/min/max with spill; stable external CSV/TSV sorting with up to eight keys | PR #80 at `91dcfa5` adds configurable aggregation-memory and temporary-storage budgets, private SQLite partial-state runs, incremental state merges, bounded output batches, exact wide integer sums and high-cardinality/skew/null/categorical/cancellation/cleanup regressions. Rust 1.95 local tests before this follow-on were 125/125; the Linux x86_64 benchmark on source head `09709a9` measured 44,004 KiB peak child RSS, 43,470,848 peak temporary-file bytes, 88 runs and 4.887 s for 240,000 rows/120,001 groups, matching independent references. On the exact PR head `91dcfa5`, hosted Check 46310913361 passed, Integration 46310739494 passed on the identical source code before a docs-only commit, and manual five-target Native 46311934404 passed. The current local follow-on adds multi-key external sorting (up to eight keys; nulls last, stable row-order tie break), and has Rust 1.95 `cargo check`, strict Clippy and all 126 library tests passing; hosted checks for this unpushed follow-on remain pending. This does not provide general out-of-core joins/grouping or editable native data cells; memory, input, row, run and spool caps remain application limits, not OS-enforced limits. |
| stream-numeric-summary | Typed Welford summary for one numeric column: CSV/TSV use two-pass inference; Parquet projects a single Int64/UInt64/Float64 column into 8,192-row batches, bounded to 2 GiB input, 512 MiB selected decoded column and 8,192 row groups | CSV reference fixture and Parquet fixture larger than the 16 MiB materialization cap both pass with cancellation, precision and source-preservation checks; hosted verification pending. The existing RSS benchmark covers CSV stream-filter-export only; other analyses remain materialized |
| export-typed-parquet | Write a validated or inferred typed Arrow schema, including nulls, temporal types, category dictionaries and label/unit metadata | Linux round-trip/rejection fixtures passed; hosted native matrix pending |
| filter | Type-aware equality and inequality for CSV/TSV and supported flat Parquet; typed preview and supported CSV/TSV/Parquet output | Regression route added; hosted verification pending |
| filter-number-* | Typed finite numeric comparisons and inclusive range; nulls excluded and unsafe integer precision rejected | Regression route added; hosted verification pending |
| sort | Stable type-aware ascending sort, nulls last, for CSV/TSV and supported flat Parquet; typed preview and supported output | Regression route added; new hosted verification pending |
| head-rows / tail-rows / reverse-rows | Typed row selection and ordering for supported CSV/TSV and scalar Parquet | Regression route added; hosted verification pending |
| deduplicate | Keep the first occurrence of each full row; common CSV/TSV/Parquet routes compare typed values and retain nulls | Legacy Linux fixture passed; typed regression added, hosted verification pending |
| mask-column | Replace nonempty cells in one selected column | Linux fixture and CLI-tested |
| inner-join | Bounded exact-text fallback plus type-aware joins for CSV/TSV, first-sheet XLSX and supported scalar Parquet, with typed output | Regression routes preserve types and source; hosted check pending |
| left-join | Typed outer join for CSV/TSV, first-sheet XLSX and supported scalar Parquet; preserves unmatched left rows and null side values | Local typed fixture passed; hosted check pending |
| right-join | Typed outer join preserving right order and omitting the right key per the existing output contract | Local typed fixture passed; hosted check pending |
| full-join | Typed outer join preserving both unmatched sides, nulls and source schema | Local typed fixture passed; hosted check pending |
| run-project | Version 1 retains text behavior unless a typed schema or typed-only step is present; version 2 infers typed columns by default. Typed pipelines support null-aware Boolean derivation, dataset-wide expression filtering, typed inner/left/right/full joins, numeric/string expressions and existing typed transforms, and reproducible grouped descriptive summaries | End-to-end Parquet regression covers typed left/right/full joins and grouped descriptive summaries, nullable results, integer counts, schema preservation and unchanged source; hosted verification pending |
| select-sql | One read-only SQLite SELECT over the imported text table | Linux fixture and reference CLI-tested |
| group-summary | CSV/TSV are inferred and aggregated in two passes without retaining input rows, with 256 MiB file, 8 MiB record, group-count and key-text bounds; XLSX/Parquet retain the typed materialized path | Large-file regression added (>16 MiB materialization limit); local Cargo verification withheld because only 855 MiB remained free |
| summary | Numeric column n, missing, mean, sample SD, min/max | Linux fixture-tested |
| quantiles | R7 quartiles, median and IQR; typed CSV/TSV, first-sheet XLSX and Parquet input excludes nulls and rejects lossy integer conversion | Linux interpolation and typed end-to-end fixtures; local suite passed 2026-11-28 |
| standard-error | Sample standard error; typed numeric values reject lossy large-integer conversion | Linux sample-SD reference and precision-guard fixtures; local suite passed 2026-11-28 |
| mean-ci | Two-sided 95% Student-t mean interval on typed inputs | Linux critical-value and typed operation fixtures; local suite passed 2026-11-28 |
| bootstrap-mean-ci | Deterministic percentile bootstrap mean interval, 2,000 resamples; typed scalar inputs | Linux deterministic fixture, 5,000-row cap; local suite passed 2026-11-28 |
| bootstrap-median-ci | Deterministic percentile bootstrap median interval, 2,000 resamples; typed scalar inputs | Linux deterministic fixture, 5,000-row cap; local suite passed 2026-11-28 |
| welch-t-test | Unequal-variance two-sample t test using typed numeric columns; null and blank groups excluded | Linux t-distribution reference and grouped typed route fixtures; local suite passed 2026-11-28 |
| paired-t-test | Paired two-sided Student-t test using typed columns and aligned complete pairs | Linux difference-vector and aligned-null fixtures; local suite passed 2026-11-28 |
| one-way-anova | Independent-groups one-way ANOVA using typed numeric columns | Linux reference fixture; local suite passed 2026-11-28 |
| spearman | Rank correlation using typed complete numeric pairs, average ties and approximate p value | Linux tied-rank fixture; local suite passed 2026-11-28 |
| correlation-interval | Pearson Fisher-z interval using typed complete numeric pairs | Linux bounded-interval fixture; local suite passed 2026-11-28 |
| recode-values | Exact cell mapping with unchanged fallback values | Linux route and project fixtures |
| convert-number | Validate and normalize finite numeric text | Linux route and project fixtures |
| convert-integer | Validate exact signed 64-bit integer text | Linux route and project fixtures |
| convert-boolean | Normalize accepted boolean spellings to true/false | Linux route and project fixtures |
| split-column | Literal exact-arity split into named columns | Linux route and project fixtures |
| merge-columns | Append a delimited column while retaining source columns | Linux route and project fixtures |
| pivot | Long-to-wide reshape with duplicate-pair rejection | Linux route and project fixtures |
| unpivot | Wide-to-long reshape with selected id/value columns | Linux route and project fixtures |
| group-sum | Typed standalone and project sum for CSV/TSV, first-sheet XLSX and supported scalar Parquet; preserves group schema and metadata | Typed Parquet round-trip fixture added; hosted validation pending |
| group-mean | Typed standalone and project mean for CSV/TSV, first-sheet XLSX and supported scalar Parquet; preserves group schema and metadata | Typed Parquet round-trip fixture added; hosted validation pending |
| filter-contains | Case-sensitive literal substring inclusion | Linux route and versioned-project fixtures passed; hosted matrix pending |
| filter-not-contains | Case-sensitive literal substring exclusion | Linux route and versioned-project fixtures passed; hosted matrix pending |
| head-rows | Keep first N rows in source order | Linux route and versioned-project fixtures passed; hosted matrix pending |
| tail-rows | Keep last N rows in source order | Linux route and versioned-project fixtures passed; hosted matrix pending |
| drop-duplicates-by-columns | Keep first typed key occurrence in selected columns; null keys compare equal | Legacy Linux route and project fixtures passed; typed regression added, hosted verification pending |
| add-index-column | Add sequential signed 64-bit row index; typed CSV/TSV/XLSX/Parquet input retains other scalar types | Typed versioned-project and standalone Parquet round-trip fixtures passed locally; hosted matrix pending |
| add-constant-column | Add inferred or explicitly typed constant; typed supported inputs retain other scalar types | Typed versioned-project and standalone Parquet round-trip fixtures passed locally; hosted matrix pending |
| normalize-text | Trim, Unicode case change, or collapse whitespace; typed String/Categorical CSV/TSV/XLSX/Parquet and typed projects preserve type/null/metadata | Regression tests added for categorical mapping, null preservation, standalone and project routes; hosted verification pending |
| derive-string-column | Bounded composable expressions over String/Categorical columns; null-aware concat/coalesce; standalone and version 1/2 project routes; new String output | Unit, standalone Parquet and project-route fixtures added; hosted Check/Integration pending |
| rename-columns | Atomically rename multiple columns while preserving types on typed supported inputs | Typed versioned-project and standalone Parquet round-trip fixtures passed locally; hosted matrix pending |
| drop-columns | Drop selected columns while retaining at least one and preserving remaining types on typed supported inputs | Typed versioned-project and standalone Parquet round-trip fixtures passed locally; hosted matrix pending |
| filter-not-equal | Exact-text inequality filter | Linux route and project fixtures passed; hosted matrix pending |
| filter-contains-insensitive | Unicode lowercase substring filter | Linux route and project fixtures passed; hosted matrix pending |
| filter-starts-with | Case-sensitive literal prefix filter | Linux route and project fixtures passed; hosted matrix pending |
| filter-ends-with | Case-sensitive literal suffix filter | Linux route and project fixtures passed; hosted matrix pending |
| replace-literal | Bounded non-overlapping literal text replacement; typed String/Categorical inputs preserve type/null/metadata | Regression tests added for project and standalone routes; hosted verification pending |
| drop-rows-any-missing | Remove rows with any blank or whitespace-only cell | Linux route and project fixtures passed; hosted matrix pending |
| fill-forward | Fill blanks from nearest preceding value | Legacy route and project fixtures passed; typed project implementation preserves scalar type (new tests pending CI) |
| fill-backward | Fill blanks from nearest following value | Linux route and project fixtures passed; hosted matrix pending |
| drop-empty-columns | Remove all-blank columns, retaining at least one | Linux route and project fixtures passed; hosted matrix pending |
| reverse-rows | Reverse table row order | Linux route and project fixtures passed; hosted matrix pending |
| filter-number-greater | Keep finite numeric values strictly above a threshold | Linux route and project fixtures passed; hosted matrix pending |
| filter-number-greater-equal | Keep finite numeric values at or above a threshold | Linux route and project fixtures passed; hosted matrix pending |
| filter-number-less | Keep finite numeric values strictly below a threshold | Linux route and project fixtures passed; hosted matrix pending |
| filter-number-less-equal | Keep finite numeric values at or below a threshold | Linux route and project fixtures passed; hosted matrix pending |
| filter-number-between | Keep finite numeric values within inclusive bounds | Linux route and project fixtures passed; hosted matrix pending |
| add-numeric-columns | Add finite numeric columns | Linux route and project fixtures passed; hosted matrix pending |
| subtract-numeric-columns | Subtract finite numeric columns | Linux route and project fixtures passed; hosted matrix pending |
| multiply-numeric-columns | Multiply finite numeric columns | Linux route and project fixtures passed; hosted matrix pending |
| divide-numeric-columns | Divide finite numeric columns; zero is rejected | Linux route and project fixtures passed; hosted matrix pending |
| percent-change-column | Compute percent change; zero baseline is rejected | Linux route and project fixtures passed; hosted matrix pending |
| absolute-value-column | Add absolute value column | Linux route and project fixtures passed; hosted matrix pending |
| square-root-column | Add square root column for nonnegative values | Linux route and project fixtures passed; hosted matrix pending |
| log10-column | Add base-10 logarithm column for positive values | Linux route and project fixtures passed; hosted matrix pending |
| round-numeric-column | Round numeric text at precision -12 through 12 | Linux route and project fixtures passed; hosted matrix pending |
| clip-numeric-column | Clamp finite numeric values to inclusive bounds | Linux route and project fixtures passed; hosted matrix pending |
| export | CSV formula guard; Parquet UTF-8 columns | Linux fixture-tested |
| linear-regression | Ordinary least squares with intercept and complete numeric pairs | Linux fixture and CLI-tested |
| correlation | Pearson coefficient on complete numeric pairs | Linux fixture-tested |
| line-chart | Labeled vector SVG/PDF; legacy parameters preserved; JSON adds Localwright linear/log10 axes, tick count/format and legend controls for single/multi-series routes | Added deterministic log ticks, units, legend suppression and invalid-log/tick route fixtures; Check/Integration pending |
| scatter | Labeled vector SVG/PDF; JSON accepts the same Localwright axis, tick and legend controls for single/multi-series routes | Added invalid-log/tick route fixture; Check/Integration pending |
| error-bar-chart | Shared-axis SVG/vector PDF from finite estimate/lower/upper columns; optional Localwright linear/log10 scales, tick count/format and legend controls; log axes validate positive inputs | Added configured log-axis/tick route fixture alongside existing interval validation; hosted Check/Integration pending |

## Known gaps

Data Studio pins Localwright core and UI to `bfe1291c03a3a72a7f32b7d57f47166346cef98c`, which provides reusable figure axes and configured uncertainty renderers. Native chart Parameter JSON supports linear/log10 axes, tick count/format and legend selection for line, scatter and error-bar charts; log axes reject nonpositive data. Data Studio's multi-series chart renderer still accepts only the qualitative `batlowS` palette. Most transformations still run on the legacy in-memory string table; String/Categorical `normalize-text` and `replace-literal` now use the typed model on supported file inputs and typed projects. Versioned projects can opt into a typed columnar pipeline with schema-aware comparisons, bounded arithmetic expression columns, stable typed sorting, column selection and row windows/removal; the pipeline preserves Arrow values, nulls, categorical dictionaries, labels and units through typed Parquet output. The native typed table route now supports up to 100-row page requests, typed dataset-wide filtering and sorting before slicing, while clearly limiting header sorting and search to the returned page. Standalone CSV/TSV `group-summary` now performs two bounded passes and retains only capped group aggregates. Other accepted table inputs are still loaded in memory. The numeric summary now streams a single projected Parquet column, but this and the existing delimited streaming routes are not a general out-of-core engine. Joins, aggregation, typed editing and broad standalone transformation migration remain open. True lazy/out-of-core loading, editable cells, regex transforms, multi-key/duplicate-aggregating pivots, project editor, undo, batch runs, other formats, sequential/diverging palette selection in Data Studio charts and full scientific export remain open. XLSX ZIP expansion and worksheet references are now preflighted against archive and cell budgets before Calamine parses a workbook; the new hostile-range regression tests still require hosted checks. CSV guard alters potentially formula-like cells, including negative numbers; it is not a proof of spreadsheet safety.

Hosted matrix, device, and packaging verification remain open. See [verification evidence](VERIFICATION.md) and [dependency review](DEPENDENCIES.md).
