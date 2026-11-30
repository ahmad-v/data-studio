#![forbid(unsafe_code)]
mod join;
mod project;
mod sql;
mod statistics;
mod transform;
mod typed;
mod xlsx_safety;
use arrow_array::{
    Array, ArrayRef, Float64Array, Int64Array, RecordBatch, StringArray, UInt64Array,
};
use arrow_schema::{DataType, Field, Schema};
use calamine::{Reader, Xlsx};
use localwright_core::*;
use parquet::{
    arrow::{arrow_reader::ParquetRecordBatchReaderBuilder, ArrowWriter, ProjectionMask},
    basic::Compression,
};
use project::{Project, Step};
use std::{io::Cursor, path::Path, sync::Arc};

/// Return the supported typed Parquet editor kind without coercing source schema.
/// This is exposed for the native GUI binary, which is a separate crate target.
pub fn native_editor_parquet_type(field: &Field) -> Result<&'static str> {
    typed::parquet_editor_type(field)
}

pub const OPERATIONS: &[Operation] = &[
    Operation {
        id: "preview",
        label: "Preview",
        hint: "Preview CSV, TSV, XLSX or supported flat scalar Parquet columns as text. For XLSX, enter a worksheet name or leave blank for the first sheet.",
    },
    Operation {
        id: "inspect-schema",
        label: "Inspect typed schema",
        hint: r#"Optional JSON: {"overrides":{"score":"float64"},"metadata":{"score":{"label":"Score","unit":"points"}}}. Infers or validates per-column types and missing values without changing source data. Optional new .json report."#,
    },
    Operation {
        id: "inspect-table",
        label: "Inspect typed table",
        hint: r#"Optional JSON query: {"worksheet":"Data","filters":[{"column":"score","comparison":"gte","value":"10"}],"sort":{"column":"date","descending":true},"offset":0,"limit":100}. `worksheet` is optional for XLSX (leave blank/default for the first sheet); a plain worksheet name remains supported. Up to eight typed filters apply to the complete dataset before page selection. CSV/TSV queries stream two passes from disk and retain schema state, bounded category dictionaries, counters and the requested page. Dataset-wide CSV/TSV sorting uses stable typed external runs (8 MiB memory chunks, 1 GiB private temporary spool). Source limit is 256 MiB, records 8 MiB, categories 32 MiB/100,000 values. XLSX and Parquet table inspection still use the bounded in-memory route. This is bounded query execution, not a general unlimited out-of-core transformation engine. Table header sort and search apply only to the displayed page. Optional output is not supported."#,
    },
    Operation {
        id: "export-typed-parquet",
        label: "Export typed Parquet",
        hint: r#"Required JSON schema options: {"overrides":{"score":"float64"},"metadata":{"score":{"label":"Score","unit":"points"}}}. Infers or validates primitive types, nulls and categoricals, then writes a new typed .parquet file."#,
    },
    Operation {
        id: "stream-import-parquet",
        label: "Stream typed CSV/TSV to Parquet",
        hint: r#"Stream a CSV or TSV source through typed Arrow record batches into a new Parquet file. Optional schema JSON supports type overrides and labels/units. Two passes infer/validate types then write bounded batches. Limits: 256 MiB input, 8 MiB per record, 2 million rows, 8 MiB text per batch and 512 MiB output. Preserves nulls and Arrow types, refuses existing outputs, supports cancellation and verifies the input did not change between passes. XLSX/Parquet input, global sorting and arbitrary expressions are not part of this streaming route."#,
    },
    Operation {
        id: "stream-typed-query",
        label: "Stream typed query",
        hint: r#"JSON: {"columns":["site"],"expressions":[{"name":"adjusted","op":"add","left":"score","right":1.5}],"string_expressions":[{"name":"label","expression":{"op":"lower","value":{"op":"trim","value":{"op":"column","name":"site"}}}}],"filters":[{"column":"score","comparison":"gte","value":"10"}],"filter_logic":"all","schema":{"overrides":{"score":"float64"}}}. CSV/TSV input is typed and staged to temporary Parquet; Parquet inputs are read directly. Query output may be CSV, TSV or Parquet. Filters are optional; when supplied, up to eight support AND by default or OR with filter_logic=any. Up to 32 arithmetic and string expressions total. String expressions use a nested `expression` object and support literal, UTF-8/categorical column, concat (null propagates), null-skipping coalesce, trim, Unicode lower/upper, whitespace collapse and literal replacement; expression trees are limited to 128 nodes/16 levels and generated cells to 1 MiB and generated text per batch to 32 MiB. String outputs are nullable UTF-8. Grouped mode instead supports up to eight keys and 32 incremental count/sum/mean aggregates with a 100,000-group / estimated 64 MiB state cap. Limits: 256 MiB delimited source, 8 MiB/record, 2 million rows, 2 GiB Parquet source, 512 MiB projected decoded bytes/output and 8,192 row groups. Existing outputs are never overwritten."#,
    },
    Operation {
        id: "stream-typed-join",
        label: "Stream typed join",
        hint: r#"JSON: {"right_path":"lookup.parquet","left_keys":["site","period"],"right_keys":["site_id","period"],"kind":"left","memory_budget_bytes":67108864,"temporary_storage_budget_bytes":1073741824,"output_row_limit":2000000}. Accepts CSV/TSV (typed to temporary Parquet first) or Parquet inputs and writes a new Parquet, CSV or TSV file. Supports inner, left, right and full joins with up to eight typed keys, duplicate keys and deterministic probe/build ordering. Any null key component does not match. Application limits: 2 million rows per side, 512 MiB declared decoded columns per side, bounded SQLite build-side storage, 8 MiB stored rows, 2 million output rows by default, and 512 MiB output. Existing files are never overwritten; source files are checked for change and private scratch files are cleaned. Resource budgets are application limits, not OS-enforced quotas."#,
    },
    Operation {
        id: "stream-typed-join-pipeline",
        label: "Stream typed join and transform",
        hint: r#"JSON: {"join":{"right_path":"lookup.parquet","left_keys":["site"],"right_keys":["site"],"kind":"left"},"query":{"columns":["site","score","right.label"],"filters":[{"column":"score","comparison":"gte","value":"10"}],"expressions":[{"name":"adjusted","op":"mul","left":"score","right":1.1}]}}. Runs a bounded disk-backed typed join into a private Parquet stage, then applies the existing streaming projection/filter/expression/group query and writes a new Parquet, CSV or TSV result. Join and query limits remain in force; their scratch budgets plus the intermediate stage are additive, application-managed limits (not hard OS quotas). Original inputs and existing destinations are preserved."#,
    },
    Operation {
        id: "filter",
        label: "Filter",
        hint: "Enter column=value. CSV, TSV, XLSX (first worksheet) and supported scalar Parquet inputs use inferred typed equality for previews and supported outputs; numeric 010 matches numeric 10. CSV/TSV output serializes nulls as empty fields.",
    },
    Operation {
        id: "select-columns",
        label: "Select columns",
        hint: "Enter comma-separated column names in output order. CSV, TSV, XLSX (first worksheet) and supported scalar Parquet inputs use typed columns for previews and supported outputs. CSV/TSV output serializes nulls as empty fields.",
    },
    Operation {
        id: "sort",
        label: "Sort rows",
        hint: "Enter a column name. CSV, TSV, XLSX (first worksheet) and supported scalar Parquet inputs use stable typed order for previews and supported outputs; nulls sort last. CSV/TSV output serializes nulls as empty fields.",
    },
    Operation {
        id: "deduplicate",
        label: "Deduplicate rows",
        hint: "Keep the first occurrence of each exact row. Optional CSV, TSV or Parquet output.",
    },
    Operation {
        id: "mask-column",
        label: "Mask a column",
        hint: "Enter the exact column name. Replace its nonempty cells with [MASKED]. Optional new CSV, TSV or Parquet output.",
    },
    Operation {
        id: "inner-join",
        label: "Inner join tables",
        hint: r#"Enter JSON with right_path, left_key and right_key. CSV, TSV, first-sheet XLSX and supported scalar Parquet use type-matched keys (nulls never match); other formats retain exact nonblank text matching. Typed output preserves column types."#,
    },
    Operation {
        id: "left-join",
        label: "Left join tables",
        hint: r#"Enter JSON with right_path, left_key and right_key. Typed CSV/TSV/XLSX/Parquet joins preserve unmatched left rows and nullable right columns. Null keys never match."#,
    },
    Operation {
        id: "right-join",
        label: "Right join tables",
        hint: r#"Enter JSON with right_path, left_key and right_key. Typed CSV/TSV/XLSX/Parquet joins preserve right-row order and unmatched right rows; the right key remains omitted for compatibility."#,
    },
    Operation {
        id: "full-join",
        label: "Full outer join tables",
        hint: r#"Enter JSON with right_path, left_key and right_key. Typed CSV/TSV/XLSX/Parquet joins preserve both unmatched sides and keep nulls in missing-side columns."#,
    },
    Operation {
        id: "drop-missing",
        label: "Drop rows with missing values",
        hint: "Enter a column name. Removes rows where that column is blank after trimming whitespace.",
    },
    Operation {
        id: "fill-missing",
        label: "Fill missing values",
        hint: "Enter column=value. Replaces blank or whitespace-only cells in the selected column.",
    },
    Operation {
        id: "rename-column",
        label: "Rename a column",
        hint: "Enter old=new. The new name must be unique and nonblank. CSV, TSV, XLSX (first worksheet) and supported scalar Parquet inputs preserve inferred types in previews and Parquet output; CSV/TSV output serializes nulls as empty fields.",
    },
    Operation {
        id: "run-project",
        label: "Run data project",
        hint: r#"Enter the project JSON path. Version 1 projects keep their original text behavior unless they include `typed_schema` or use a typed-only step such as `group-summary`. Version 2 projects use the typed pipeline with inferred columns by default; optional `typed_schema` provides overrides and metadata. Typed projects support reusable arithmetic, null-aware Boolean and bounded string expressions, dataset-wide expression filters, typed comparisons, type-preserving joins and grouped aggregation, grouped descriptive summaries, sorting, missing-value handling and column selection. Boolean filter expressions use SQL-style null semantics and retain only true rows. Typed results are saved to a new .parquet file. Join paths are relative to the project file unless absolute."#,
    },
    Operation {
        id: "counts",
        label: "Value counts",
        hint: "Enter a column name to count exact values, including blanks. Preview shows up to 30 groups.",
    },
    Operation {
        id: "select-sql",
        label: "Run a local SQL query",
        hint: "Enter one SQLite SELECT over the input table. Use explicit numeric casts for imported text.",
    },
    Operation {
        id: "stream-filter-export",
        label: "Stream filter and project to CSV/TSV",
        hint: r#"Parameter JSON: {"columns":["site","score"],"filters":[{"column":"score","comparison":"gte","value":"10"}]}. CSV/TSV only. Predicate columns infer boolean, int64, uint64, finite float64, date, time, datetime or string; all-null columns accept only blank equality. Supports typed eq, ne, lt, lte, gt and gte conjunctions; preserves row order; writes only selected columns to a new CSV/TSV. Limits: 256 MiB input/output, 8 MiB record, 2 million input rows, 16 KiB settings, 8 predicates. Source files and existing outputs are preserved. This is a focused streaming route, not a general out-of-core engine."#,
    },
    Operation {
        id: "group-summary",
        label: "Grouped numeric summary",
        hint: "Enter group-column,value-column. CSV/TSV are scanned in two bounded passes (256 MiB input maximum) and retain only capped group aggregates; XLSX and Parquet use the existing materialized typed path. Reports counts, missing values, mean, sample SD and range. This streaming operation does not make other processing out-of-core.",
    },
    Operation {
        id: "stream-numeric-summary",
        label: "Streaming numeric summary",
        hint: "Enter one numeric column name. CSV/TSV are scanned twice (maximum 256 MiB, 8 MiB record and 2 million rows) with typed schema inference; Parquet reads only the selected Int64/UInt64/Float64 column in batches (maximum 2 GiB and 8,192 row groups). Both use Welford mean/sample variance and report row, missing, n, min, max, mean, sample variance and SD. Supports cooperative cancellation and row progress; no output file is written. This scoped operation does not make other processing out-of-core.",
    },
    Operation {
        id: "summary",
        label: "Summary",
        hint: "Parameter: column name. Finite numeric values only; blanks excluded, invalid values rejected.",
    },
    Operation {
        id: "quantiles",
        label: "Quantiles and IQR",
        hint: "Parameter: inferred numeric column. CSV, TSV, first-worksheet XLSX and Parquet values use typed columns; nulls are excluded and unsafe integer-to-float conversions are rejected.",
    },
    Operation {
        id: "standard-error",
        label: "Standard error",
        hint: "Parameter: inferred numeric column. CSV, TSV, first-worksheet XLSX and Parquet use typed columns; nulls are excluded.",
    },
    Operation {
        id: "mean-ci",
        label: "Mean confidence interval",
        hint: "Parameter: inferred numeric column. Typed CSV, TSV, first-worksheet XLSX and Parquet; reports a two-sided 95% Student-t interval.",
    },
    Operation {
        id: "bootstrap-mean-ci",
        label: "Bootstrap mean interval",
        hint: "Parameter: inferred numeric column. Typed CSV, TSV, first-worksheet XLSX and Parquet; deterministic 95% percentile bootstrap.",
    },
    Operation {
        id: "bootstrap-median-ci",
        label: "Bootstrap median interval",
        hint: "Parameter: inferred numeric column. Typed CSV, TSV, first-worksheet XLSX and Parquet; deterministic 95% percentile bootstrap.",
    },
    Operation {
        id: "welch-t-test",
        label: "Welch two-sample test",
        hint: "Enter group-column,value-column. Typed numeric values; null values and blank/null groups are excluded. Requires two groups with at least two observations each.",
    },
    Operation {
        id: "paired-t-test",
        label: "Paired t test",
        hint: "Enter first-column,second-column. Typed numeric columns; incomplete pairs are excluded while preserving row alignment.",
    },
    Operation {
        id: "one-way-anova",
        label: "One-way ANOVA",
        hint: "Enter group-column,value-column. Typed numeric values; null values and blank/null groups are excluded.",
    },
    Operation {
        id: "spearman",
        label: "Spearman rank correlation",
        hint: "Enter x-column,y-column. Typed numeric columns; complete pairs only, average ranks for ties and approximate p value.",
    },
    Operation {
        id: "correlation-interval",
        label: "Pearson correlation interval",
        hint: "Enter x-column,y-column. Typed numeric columns; complete pairs only. Reports a two-sided 95% Fisher-z interval.",
    },
    Operation {
        id: "adjust-bonferroni",
        label: "Adjust p-values (Bonferroni)",
        hint: "Parameter: numeric p-value column. Requires finite values in 0..=1; preserves hypothesis order and reports family-wise error-rate adjusted values.",
    },
    Operation {
        id: "adjust-holm",
        label: "Adjust p-values (Holm)",
        hint: "Parameter: numeric p-value column. Holm step-down family-wise error-rate adjustment; finite values in 0..=1; preserves input order.",
    },
    Operation {
        id: "adjust-benjamini-hochberg",
        label: "Adjust p-values (Benjamini–Hochberg)",
        hint: "Parameter: numeric p-value column. Benjamini–Hochberg false-discovery-rate adjustment (independent or positively dependent tests); finite values in 0..=1; preserves input order.",
    },
    Operation {
        id: "recode-values",
        label: "Recode exact values",
        hint: r#"Parameter JSON: {"column":"status","mapping":{"old":"new"}}. Unlisted values remain unchanged."#,
    },
    Operation {
        id: "convert-number",
        label: "Convert to numeric text",
        hint: r#"Parameter JSON: {"column":"amount"}. Validates finite numbers and normalizes their text; blanks remain blank."#,
    },
    Operation {
        id: "convert-integer",
        label: "Convert to integer text",
        hint: r#"Parameter JSON: {"column":"count"}. Requires exact signed 64-bit whole numbers; blanks remain blank."#,
    },
    Operation {
        id: "convert-boolean",
        label: "Convert to boolean text",
        hint: r#"Parameter JSON: {"column":"active"}. Accepts true/false, yes/no or 1/0 and writes true/false."#,
    },
    Operation {
        id: "split-column",
        label: "Split a column",
        hint: r#"Parameter JSON: {"column":"name","delimiter":" ","new_columns":["first","last"]}. Every nonblank row must split into exactly the declared parts."#,
    },
    Operation {
        id: "merge-columns",
        label: "Merge columns",
        hint: r#"Parameter JSON: {"columns":["first","last"],"name":"full","delimiter":" "}. Source columns remain unchanged."#,
    },
    Operation {
        id: "pivot",
        label: "Pivot long to wide",
        hint: r#"Parameter JSON: {"id_column":"id","pivot_column":"year","value_column":"value"}. Duplicate id/category pairs are rejected."#,
    },
    Operation {
        id: "unpivot",
        label: "Unpivot wide to long",
        hint: r#"Parameter JSON: {"id_columns":["id"],"value_columns":["2024","2025"],"variable_name":"year","value_name":"value"}."#,
    },
    Operation {
        id: "group-sum",
        label: "Group and sum",
        hint: r#"Parameter JSON: {"group_column":"site","value_column":"count"}. Supported CSV, TSV, first-sheet XLSX and scalar Parquet use the typed aggregator; null numeric values are excluded and output schema is preserved."#,
    },
    Operation {
        id: "group-mean",
        label: "Group and average",
        hint: r#"Parameter JSON: {"group_column":"site","value_column":"score"}. Supported CSV, TSV, first-sheet XLSX and scalar Parquet use the typed aggregator; null numeric values are excluded and output schema is preserved."#,
    },
    Operation {
        id: "filter-contains",
        label: "Filter literal contains",
        hint: r#"Parameter JSON: {"column":"name","value":"Ada"}. Case-sensitive literal substring match; empty search terms are rejected."#,
    },
    Operation {
        id: "filter-not-contains",
        label: "Filter literal does not contain",
        hint: r#"Parameter JSON: {"column":"name","value":"test"}. Case-sensitive literal substring exclusion."#,
    },
    Operation {
        id: "head-rows",
        label: "Keep first rows",
        hint: r#"Parameter JSON: {"rows":100}. Keeps the first N rows in their existing order."#,
    },
    Operation {
        id: "tail-rows",
        label: "Keep last rows",
        hint: r#"Parameter JSON: {"rows":100}. Keeps the last N rows in their existing order."#,
    },
    Operation {
        id: "drop-duplicates-by-columns",
        label: "Drop duplicates by columns",
        hint: r#"Parameter JSON: {"columns":["email"]}. Keeps the first exact key occurrence in input order."#,
    },
    Operation {
        id: "add-index-column",
        label: "Add row index",
        hint: r#"Parameter JSON: {"name":"row_number","start":1}. Adds sequential signed 64-bit indices in row order."#,
    },
    Operation {
        id: "add-constant-column",
        label: "Add constant column",
        hint: r#"Parameter JSON: {"name":"cohort","value":"pilot"}. Adds the specified text to every row."#,
    },
    Operation {
        id: "normalize-text",
        label: "Normalize text column",
        hint: r#"Parameter JSON: {"column":"name","mode":"trim"}. Modes: trim, lower, upper, collapse-whitespace."#,
    },
    Operation {
        id: "rename-columns",
        label: "Rename columns",
        hint: r#"Parameter JSON: {"mapping":{"old_name":"new_name"}}. Renames several columns atomically; names must remain unique."#,
    },
    Operation {
        id: "drop-columns",
        label: "Drop columns",
        hint: r#"Parameter JSON: {"columns":["temporary"]}. Keeps at least one column and preserves the remaining order."#,
    },
    Operation {
        id: "filter-not-equal",
        label: "Filter not equal",
        hint: r#"Parameter JSON: {"column":"status","value":"closed"}. Keeps rows whose exact text differs."#,
    },
    Operation {
        id: "filter-contains-insensitive",
        label: "Filter contains (case-insensitive)",
        hint: r#"Parameter JSON: {"column":"name","value":"ada"}. Uses Unicode lowercase matching; search text cannot be empty."#,
    },
    Operation {
        id: "filter-starts-with",
        label: "Filter starts with",
        hint: r#"Parameter JSON: {"column":"code","value":"AB"}. Case-sensitive literal prefix match."#,
    },
    Operation {
        id: "filter-ends-with",
        label: "Filter ends with",
        hint: r#"Parameter JSON: {"column":"file","value":".csv"}. Case-sensitive literal suffix match."#,
    },
    Operation {
        id: "filter-number-greater",
        label: "Filter number greater than",
        hint: r#"Parameter JSON: {"column":"score","value":10}. Finite numeric cells only; blanks are excluded."#,
    },
    Operation {
        id: "filter-number-greater-equal",
        label: "Filter number greater than or equal",
        hint: r#"Parameter JSON: {"column":"score","value":10}. Inclusive finite numeric threshold; blanks are excluded."#,
    },
    Operation {
        id: "filter-number-less",
        label: "Filter number less than",
        hint: r#"Parameter JSON: {"column":"score","value":10}. Finite numeric cells only; blanks are excluded."#,
    },
    Operation {
        id: "filter-number-less-equal",
        label: "Filter number less than or equal",
        hint: r#"Parameter JSON: {"column":"score","value":10}. Inclusive finite numeric threshold; blanks are excluded."#,
    },
    Operation {
        id: "filter-number-between",
        label: "Filter number between",
        hint: r#"Parameter JSON: {"column":"score","lower":10,"upper":20}. Inclusive finite bounds; lower must not exceed upper."#,
    },
    Operation {
        id: "add-numeric-columns",
        label: "Add numeric columns",
        hint: r#"Parameter JSON: {"left":"income","right":"bonus","name":"total"}. Adds finite numeric values; blank inputs yield blank results."#,
    },
    Operation {
        id: "subtract-numeric-columns",
        label: "Subtract numeric columns",
        hint: r#"Parameter JSON: {"left":"income","right":"cost","name":"net"}. Computes left minus right; blank inputs yield blank results."#,
    },
    Operation {
        id: "multiply-numeric-columns",
        label: "Multiply numeric columns",
        hint: r#"Parameter JSON: {"left":"quantity","right":"price","name":"amount"}. Blank inputs yield blank results."#,
    },
    Operation {
        id: "divide-numeric-columns",
        label: "Divide numeric columns",
        hint: r#"Parameter JSON: {"left":"amount","right":"quantity","name":"unit_price"}. Division by zero fails; blank inputs yield blank results."#,
    },
    Operation {
        id: "percent-change-column",
        label: "Calculate percent change",
        hint: r#"Parameter JSON: {"current":"after","baseline":"before","name":"change_pct"}. Computes (current-baseline)/baseline*100; zero baselines fail."#,
    },
    Operation {
        id: "absolute-value-column",
        label: "Add absolute values",
        hint: r#"Parameter JSON: {"column":"difference","name":"magnitude"}. Blank cells remain blank."#,
    },
    Operation {
        id: "square-root-column",
        label: "Add square roots",
        hint: r#"Parameter JSON: {"column":"area","name":"side"}. Negative inputs fail; blanks remain blank."#,
    },
    Operation {
        id: "log10-column",
        label: "Add base-10 logarithms",
        hint: r#"Parameter JSON: {"column":"amount","name":"log_amount"}. Inputs must be positive; blanks remain blank."#,
    },
    Operation {
        id: "round-numeric-column",
        label: "Round numeric column",
        hint: r#"Parameter JSON: {"column":"amount","name":"rounded","decimal_places":2}. Precision must be from -12 to 12; blanks remain blank."#,
    },
    Operation {
        id: "clip-numeric-column",
        label: "Clip numeric column",
        hint: r#"Parameter JSON: {"column":"score","name":"bounded","minimum":0,"maximum":100}. Bounds are inclusive, finite, and ordered."#,
    },
    Operation {
        id: "replace-literal",
        label: "Replace literal text",
        hint: r#"Parameter JSON: {"column":"notes","find":"old","replace":"new"}. Replaces all non-overlapping literal matches in one column."#,
    },
    Operation {
        id: "derive-string-column",
        label: "Derive string column",
        hint: r#"Typed expression JSON: {"name":"label","expression":{"op":"concat","values":[{"op":"column","name":"group"},{"op":"literal","value":" / "},{"op":"upper","value":{"op":"column","name":"site"}}]}}. Supports null-aware concat/coalesce, trim, Unicode case conversion, whitespace collapse and bounded literal replacement on String/Categorical columns. New output name; source columns are unchanged."#,
    },
    Operation {
        id: "derive-boolean-column",
        label: "Derive Boolean column",
        hint: r#"Typed expression JSON: {"name":"eligible","expression":{"op":"compare_numbers","left":{"op":"column","name":"score"},"right":{"op":"literal","value":5.0},"comparison":"gte"}}. Supports numeric and typed-column comparisons, null checks, literal text matching, and/or/not. Null comparisons stay null; source columns are unchanged."#,
    },
    Operation {
        id: "filter-expression",
        label: "Filter with expression",
        hint: r#"Enter a Boolean expression JSON object, for example {"op":"and","left":{"op":"is_null","column":"score"},"right":{"op":"contains","column":"group","value":"case","case_insensitive":true}}. Dataset-wide; null results are excluded."#,
    },
    Operation {
        id: "drop-rows-any-missing",
        label: "Drop rows with any missing cells",
        hint: "Removes a row when any cell is blank or whitespace-only.",
    },
    Operation {
        id: "fill-forward",
        label: "Fill forward",
        hint: r#"Parameter JSON: {"column":"group"}. Fills blank cells from the nearest preceding nonblank value; leading blanks remain blank."#,
    },
    Operation {
        id: "fill-backward",
        label: "Fill backward",
        hint: r#"Parameter JSON: {"column":"group"}. Fills blank cells from the nearest following nonblank value; trailing blanks remain blank."#,
    },
    Operation {
        id: "drop-empty-columns",
        label: "Drop empty columns",
        hint: "Removes columns whose cells are all blank or whitespace-only. At least one nonempty column must remain.",
    },
    Operation {
        id: "reverse-rows",
        label: "Reverse row order",
        hint: "Reverses table rows without changing their cell values.",
    },
    Operation {
        id: "correlation",
        label: "Pearson correlation",
        hint: "Enter x-column,y-column. Blank pairs excluded; numeric values must be finite.",
    },
    Operation {
        id: "linear-regression",
        label: "Simple linear regression",
        hint: "Enter predictor,response. Fits an intercept and slope to finite numeric complete pairs.",
    },
    Operation {
        id: "line-chart",
        label: "Line chart",
        hint: r#"Enter x-column,y-column or JSON {"x":"time","y":"signal","title":"…","x_axis":"Time (s)","y_axis":"Signal","x_scale":"log10","y_scale":"linear","tick_count":4,"tick_format":{"format":"scientific","significant_digits":3},"show_legend":false,"width_mm":210,"height_mm":148}. Scales are linear or log10; log axes require positive data. Multi-series JSON uses the same axis fields alongside x, series and an optional qualitative palette. The native form accepts this JSON in Parameter; keep it with the dataset to reproduce the figure settings. Writes a new vector .svg or .pdf; PDF sizes are in millimeters."#,
    },
    Operation {
        id: "error-bar-chart",
        label: "Uncertainty / error-bar chart",
        hint: r#"Parameter JSON: {"x":"dose","series":[{"label":"Treatment","estimate":"mean","lower":"ci_low","upper":"ci_high"}],"palette":"batlowS","title":"Response","x_axis":"Dose (mg)","y_axis":"Mean response","x_scale":"log10","y_scale":"linear","tick_count":4,"tick_format":{"format":"scientific","significant_digits":3},"show_legend":true,"width_mm":210,"height_mm":148}. Axis controls are optional; scales are linear/log10 and log axes require positive data. Bounds must be finite and contain each estimate; missing rows are skipped. Writes new SVG or physical-size vector PDF."#,
    },
    Operation {
        id: "scatter",
        label: "Scatter plot",
        hint: r#"Enter x-column,y-column or JSON with x, y, title, x_axis, y_axis, x_scale, y_scale, tick_count, tick_format, show_legend, width_mm and height_mm. Axis scales are linear or log10; log axes require positive data. Multi-series JSON accepts the same axis fields with x, series and an optional qualitative palette. The native form accepts this JSON in Parameter; keep it with the dataset to reproduce the figure settings. Writes a new vector .svg or .pdf."#,
    },
    Operation {
        id: "colored-scatter",
        label: "Scientific scalar-color scatter",
        hint: r#"JSON: {"x":"time","y":"response","value":"temperature","palette":"viridis","colorbar_label":"Temperature (°C)","minimum":0,"maximum":100,"x_scale":"linear","y_scale":"linear","width_mm":210,"height_mm":148}. Sequential palette defaults to viridis; diverging palettes require an explicit meaningful center. Optional fixed limits must be supplied together. Missing x/y/value cells are skipped; nonnumeric or nonfinite values fail. Export to a new SVG or vector PDF; PDF dimensions are in millimeters. Figure settings and palettes are reproducible from this JSON."#,
    },
    Operation {
        id: "configure-scientific-figure",
        label: "Open scientific figure configuration",
        hint: "GUI action: open the native figure form to select data, columns, palette, color limits and vector output. The CLI reports this action as GUI-only.",
    },
    Operation {
        id: "export",
        label: "Export",
        hint: "Export to .csv, .tsv or .parquet as text. For XLSX, enter a worksheet name or leave blank for the first sheet.",
    },
    Operation {
        id: "open-typed-parquet-editor",
        label: "Open typed Parquet editor",
        hint: "Native workspace action: choose a Parquet file with the existing Input picker. Opens the source-preserving typed editor; it writes only a new Parquet copy and refuses overwrite.",
    },
    Operation {
        id: "open-streaming-pipeline-editor",
        label: "Open streaming pipeline editor",
        hint: "Native workspace action: use the existing Input picker for CSV, TSV, or Parquet and Output picker for a new CSV, TSV, or Parquet destination. Opens the typed streaming pipeline editor. Save the pipeline JSON path in that workspace before execution.",
    },
];
#[derive(Debug)]
pub(crate) struct Table {
    pub(crate) headers: Vec<String>,
    pub(crate) rows: Vec<Vec<String>>,
}
const MAX_BYTES: u64 = 16 * 1024 * 1024;
pub(crate) const MAX_CELLS: usize = 500_000;
pub(crate) const MAX_COLS: usize = 256;
fn err(e: impl std::fmt::Display) -> Error {
    Error::input(e.to_string())
}
pub(crate) fn validate(headers: Vec<String>, rows: Vec<Vec<String>>) -> Result<Table> {
    validate_headers(&headers)?;
    if rows.len().saturating_mul(headers.len()) > MAX_CELLS
        || rows.iter().any(|r| r.len() != headers.len())
    {
        return Err(Error::input("Cell limit or inconsistent row width"));
    }
    Ok(Table { headers, rows })
}

pub(crate) fn validate_headers(headers: &[String]) -> Result<()> {
    let mut seen = std::collections::HashSet::new();
    if headers.is_empty()
        || headers.len() > MAX_COLS
        || headers
            .iter()
            .any(|h| h.is_empty() || !seen.insert(h.clone()))
    {
        return Err(Error::input(
            "Headers must be unique and nonempty (maximum 256)",
        ));
    }
    Ok(())
}
fn supported_parquet_type(data_type: &DataType) -> bool {
    match data_type {
        DataType::Dictionary(key, value) => {
            key.as_ref() == &DataType::Int32 && value.as_ref() == &DataType::Utf8
        }
        scalar => matches!(
            scalar,
            DataType::Utf8
                | DataType::Boolean
                | DataType::Int8
                | DataType::Int16
                | DataType::Int32
                | DataType::Int64
                | DataType::UInt8
                | DataType::UInt16
                | DataType::UInt32
                | DataType::UInt64
                | DataType::Float32
                | DataType::Float64
                | DataType::Date32
                | DataType::Date64
                | DataType::Time32(_)
                | DataType::Time64(_)
                | DataType::Timestamp(_, _)
        ),
    }
}

fn load_parquet(bytes: Vec<u8>, job: &Job) -> Result<Table> {
    const MAX_ROW_GROUPS: usize = 256;
    const MAX_DECODED_BYTES: u64 = 32 * 1024 * 1024;

    let builder =
        ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(bytes)).map_err(err)?;
    let fields = builder.schema().fields();
    if fields.is_empty() || fields.len() > MAX_COLS {
        return Err(Error::input("Invalid Parquet column count"));
    }
    if fields
        .iter()
        .any(|field| !supported_parquet_type(field.data_type()))
    {
        return Err(Error::input(
            "Parquet import supports flat scalar columns only; nested and binary columns are rejected",
        ));
    }
    let headers = fields
        .iter()
        .map(|field| field.name().clone())
        .collect::<Vec<_>>();
    let max_rows = MAX_CELLS / headers.len();
    let metadata = builder.metadata();
    let expected_rows = usize::try_from(metadata.file_metadata().num_rows())
        .map_err(|_| Error::input("Invalid Parquet row count"))?;
    if expected_rows > max_rows || metadata.num_row_groups() > MAX_ROW_GROUPS {
        return Err(Error::new(
            ErrorKind::Limit,
            "Parquet cell or row group limit exceeded",
        ));
    }
    let mut declared_bytes = 0u64;
    for group in metadata.row_groups() {
        job.check()?;
        for column in group.columns() {
            if column.compression() != Compression::UNCOMPRESSED {
                return Err(Error::input(
                    "Parquet import currently supports uncompressed columns only",
                ));
            }
            declared_bytes = u64::try_from(column.uncompressed_size())
                .ok()
                .and_then(|size| declared_bytes.checked_add(size))
                .filter(|size| *size <= MAX_DECODED_BYTES)
                .ok_or_else(|| {
                    Error::new(ErrorKind::Limit, "Parquet declared byte limit exceeded")
                })?;
        }
    }

    let reader = builder.with_batch_size(1024).build().map_err(err)?;
    let mut rows = Vec::new();
    let mut decoded_bytes = 0u64;
    for batch in reader {
        job.check()?;
        let batch = batch.map_err(err)?;
        if rows.len().saturating_add(batch.num_rows()) > expected_rows {
            return Err(Error::input("Parquet data exceeds declared row count"));
        }
        let converted = batch
            .columns()
            .iter()
            .map(|array| arrow_cast::cast(array.as_ref(), &DataType::Utf8).map_err(err))
            .collect::<Result<Vec<_>>>()?;
        let columns = converted
            .iter()
            .map(|array| {
                array
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .ok_or_else(|| Error::input("Arrow scalar conversion did not yield text"))
            })
            .collect::<Result<Vec<_>>>()?;
        for index in 0..batch.num_rows() {
            let mut row = Vec::with_capacity(columns.len());
            for column in &columns {
                let value = if column.is_null(index) {
                    ""
                } else {
                    column.value(index)
                };
                decoded_bytes = decoded_bytes.saturating_add(value.len() as u64);
                if decoded_bytes > MAX_DECODED_BYTES {
                    return Err(Error::new(ErrorKind::Limit, "Parquet text limit exceeded"));
                }
                row.push(value.into());
            }
            rows.push(row);
        }
    }
    if rows.len() != expected_rows {
        return Err(Error::input("Parquet row count does not match metadata"));
    }
    validate(headers, rows)
}

fn load(p: &Path, sheet: Option<&str>, j: &Job) -> Result<Table> {
    let bytes = read_bounded(p, MAX_BYTES)?;
    j.check()?;
    match p
        .extension()
        .and_then(|s| s.to_str())
        .map(str::to_ascii_lowercase)
        .as_deref()
    {
        Some(kind @ ("csv" | "tsv")) => {
            let delimiter = if kind == "tsv" { b'\t' } else { b',' };
            let mut r = csv::ReaderBuilder::new()
                .delimiter(delimiter)
                .from_reader(bytes.as_slice());
            let headers = r
                .headers()
                .map_err(err)?
                .iter()
                .map(str::to_owned)
                .collect::<Vec<_>>();
            if headers.is_empty() || headers.len() > MAX_COLS {
                return Err(Error::input("Invalid column count"));
            }
            let mut rows = vec![];
            for row in r.records() {
                j.check()?;
                if (rows.len() + 1) * headers.len() > MAX_CELLS {
                    return Err(Error::input("Cell limit exceeded"));
                }
                rows.push(row.map_err(err)?.iter().map(str::to_owned).collect());
            }
            validate(headers, rows)
        }
        Some("xlsx") => {
            xlsx_safety::validate_workbook(&bytes, j)?;
            let mut book: Xlsx<_> =
                calamine::open_workbook_from_rs(Cursor::new(bytes)).map_err(err)?;
            let names = book.sheet_names();
            let name = match sheet {
                Some(name) if names.iter().any(|item| item == name) => name,
                Some(name) => return Err(Error::input(format!("Worksheet not found: {name}"))),
                None => names.first().ok_or_else(|| Error::input("No worksheet"))?,
            };
            let range = book.worksheet_range(name).map_err(err)?;
            let (h, w) = range.get_size();
            if w > MAX_COLS || h.saturating_mul(w) > MAX_CELLS {
                return Err(Error::input("Worksheet exceeds cell limit"));
            }
            let mut rows = range.rows();
            let headers = rows
                .next()
                .ok_or_else(|| Error::input("Empty worksheet"))?
                .iter()
                .map(ToString::to_string)
                .collect();
            let mut records = vec![];
            for row in rows {
                j.check()?;
                records.push(row.iter().map(ToString::to_string).collect());
            }
            validate(headers, records)
        }
        Some("parquet") => load_parquet(bytes, j),
        _ => Err(Error::input("Expected CSV, TSV, XLSX or Parquet")),
    }
}
pub(crate) fn column(t: &Table, name: &str) -> Result<usize> {
    t.headers
        .iter()
        .position(|h| h == name)
        .ok_or_else(|| Error::input("Column not found"))
}
fn select_columns<'a>(
    table: Table,
    names: impl IntoIterator<Item = &'a str>,
    job: &Job,
) -> Result<Table> {
    let mut seen = std::collections::HashSet::new();
    let mut columns = Vec::new();
    for name in names {
        let index = column(&table, name)?;
        if !seen.insert(index) {
            return Err(Error::input("A column was selected more than once"));
        }
        columns.push(index);
    }
    let headers = columns
        .iter()
        .map(|&index| table.headers[index].clone())
        .collect();
    let rows = table
        .rows
        .into_iter()
        .map(|row| {
            job.check()?;
            Ok(columns.iter().map(|&index| row[index].clone()).collect())
        })
        .collect::<Result<Vec<_>>>()?;
    validate(headers, rows)
}

fn deduplicate(rows: Vec<Vec<String>>, job: &Job) -> Result<Vec<Vec<String>>> {
    let mut seen = std::collections::HashSet::new();
    let mut keep = Vec::with_capacity(rows.len());
    for row in &rows {
        job.check()?;
        keep.push(seen.insert(row));
    }
    drop(seen);
    Ok(rows
        .into_iter()
        .zip(keep)
        .filter_map(|(row, keep)| keep.then_some(row))
        .collect())
}

const MASK_WARNING: &str = "Only selected columns' nonempty text cells were masked. Headers, blank patterns and other columns can still identify people or reveal sensitive information.";

fn apply_step(mut table: Table, step: Step, job: &Job) -> Result<Table> {
    match step {
        step @ (Step::RecodeValues { .. }
        | Step::ConvertNumber { .. }
        | Step::ConvertInteger { .. }
        | Step::ConvertBoolean { .. }
        | Step::SplitColumn { .. }
        | Step::MergeColumns { .. }
        | Step::Pivot { .. }
        | Step::Unpivot { .. }
        | Step::GroupSum { .. }
        | Step::GroupMean { .. }
        | Step::FilterContains { .. }
        | Step::FilterNotContains { .. }
        | Step::HeadRows { .. }
        | Step::TailRows { .. }
        | Step::DropDuplicatesByColumns { .. }
        | Step::AddIndexColumn { .. }
        | Step::AddConstantColumn { .. }
        | Step::NormalizeText { .. }
        | Step::RenameColumns { .. }
        | Step::DropColumns { .. }
        | Step::FilterNotEqual { .. }
        | Step::FilterContainsInsensitive { .. }
        | Step::FilterStartsWith { .. }
        | Step::FilterEndsWith { .. }
        | Step::FilterNumberGreater { .. }
        | Step::FilterNumberGreaterEqual { .. }
        | Step::FilterNumberLess { .. }
        | Step::FilterNumberLessEqual { .. }
        | Step::FilterNumberBetween { .. }
        | Step::AddNumericColumns { .. }
        | Step::SubtractNumericColumns { .. }
        | Step::MultiplyNumericColumns { .. }
        | Step::DivideNumericColumns { .. }
        | Step::PercentChangeColumn { .. }
        | Step::AbsoluteValueColumn { .. }
        | Step::SquareRootColumn { .. }
        | Step::Log10Column { .. }
        | Step::RoundNumericColumn { .. }
        | Step::ClipNumericColumn { .. }
        | Step::ReplaceLiteral { .. }
        | Step::DropRowsAnyMissing { .. }
        | Step::FillForward { .. }
        | Step::FillBackward { .. }
        | Step::DropEmptyColumns { .. }
        | Step::ReverseRows { .. }) => return transform::apply(table, step, job),
        Step::FilterCompare { .. }
        | Step::DeriveStringColumn { .. }
        | Step::DeriveBooleanColumn { .. }
        | Step::FilterExpression { .. }
        | Step::DeriveNumericColumn { .. }
        | Step::TypedInnerJoin { .. }
        | Step::TypedLeftJoin { .. }
        | Step::TypedRightJoin { .. }
        | Step::TypedFullJoin { .. }
        | Step::GroupSummary { .. } => {
            return Err(Error::input(
                "Typed project steps require a project with typed_schema",
            ));
        }
        Step::SelectColumns { columns } => {
            return select_columns(table, columns.iter().map(String::as_str), job);
        }
        Step::Filter {
            column: name,
            value,
        } => {
            let index = column(&table, &name)?;
            let mut kept = Vec::new();
            for row in table.rows {
                job.check()?;
                if row[index] == value {
                    kept.push(row);
                }
            }
            table.rows = kept;
        }
        Step::Sort { column: name } => {
            let index = column(&table, &name)?;
            job.check()?;
            table.rows.sort_by(|a, b| a[index].cmp(&b[index]));
            job.check()?;
        }
        Step::Deduplicate {} => table.rows = deduplicate(table.rows, job)?,
        Step::DropMissing { column: name } => {
            let index = column(&table, &name)?;
            let mut kept = Vec::new();
            for row in table.rows {
                job.check()?;
                if !row[index].trim().is_empty() {
                    kept.push(row);
                }
            }
            table.rows = kept;
        }
        Step::FillMissing {
            column: name,
            value,
        } => {
            let index = column(&table, &name)?;
            if value.trim().is_empty() {
                return Err(Error::input(
                    "Replacement value must contain non-whitespace text",
                ));
            }
            let current_bytes = table.rows.iter().flatten().map(String::len).sum::<usize>();
            let mut total_bytes = current_bytes;
            for row in &mut table.rows {
                job.check()?;
                if row[index].trim().is_empty() {
                    total_bytes = total_bytes - row[index].len() + value.len();
                    if total_bytes > 32 * 1024 * 1024 {
                        return Err(Error::new(
                            ErrorKind::Limit,
                            "Filled table exceeds 32 MiB of cell text",
                        ));
                    }
                    row[index].clone_from(&value);
                }
            }
        }
        Step::RenameColumn { column: old, name } => {
            let index = column(&table, &old)?;
            if name.trim().is_empty() {
                return Err(Error::input("Column name must contain non-whitespace text"));
            }
            if table
                .headers
                .iter()
                .enumerate()
                .any(|(position, existing)| position != index && *existing == name)
            {
                return Err(Error::input("A column with this name already exists"));
            }
            table.headers[index] = name;
        }
        Step::MaskColumn { column: name } => {
            let index = column(&table, &name)?;
            for row in &mut table.rows {
                job.check()?;
                if !row[index].is_empty() {
                    row[index] = "[MASKED]".into();
                }
            }
        }
    }
    Ok(table)
}

fn request_step(operation: &str, parameter: &str) -> Result<Option<Step>> {
    if operation == "derive-boolean-column" {
        if parameter.len() > 16 * 1024 {
            return Err(Error::new(
                ErrorKind::Limit,
                "Boolean expression is limited to 16 KiB",
            ));
        }
        let request: typed::BooleanColumnRequest = serde_json::from_str(parameter)?;
        return Ok(Some(Step::DeriveBooleanColumn {
            name: request.name,
            expression: request.expression,
            label: request.label,
            unit: request.unit,
        }));
    }
    if operation == "filter-expression" {
        if parameter.len() > 16 * 1024 {
            return Err(Error::new(
                ErrorKind::Limit,
                "Boolean expression is limited to 16 KiB",
            ));
        }
        return Ok(Some(Step::FilterExpression {
            expression: serde_json::from_str(parameter)?,
        }));
    }
    if matches!(
        operation,
        "recode-values"
            | "convert-number"
            | "convert-integer"
            | "convert-boolean"
            | "split-column"
            | "merge-columns"
            | "pivot"
            | "unpivot"
            | "group-sum"
            | "group-mean"
            | "filter-contains"
            | "filter-not-contains"
            | "head-rows"
            | "tail-rows"
            | "drop-duplicates-by-columns"
            | "add-index-column"
            | "add-constant-column"
            | "normalize-text"
            | "rename-columns"
            | "drop-columns"
            | "filter-not-equal"
            | "filter-contains-insensitive"
            | "filter-starts-with"
            | "filter-ends-with"
            | "filter-number-greater"
            | "filter-number-greater-equal"
            | "filter-number-less"
            | "filter-number-less-equal"
            | "filter-number-between"
            | "add-numeric-columns"
            | "subtract-numeric-columns"
            | "multiply-numeric-columns"
            | "divide-numeric-columns"
            | "percent-change-column"
            | "absolute-value-column"
            | "square-root-column"
            | "log10-column"
            | "round-numeric-column"
            | "clip-numeric-column"
            | "replace-literal"
            | "derive-string-column"
            | "derive-boolean-column"
            | "filter-expression"
            | "fill-forward"
            | "fill-backward"
    ) {
        return transform::parse_step(operation, parameter).map(Some);
    }
    let step = match operation {
        "select-columns" => Step::SelectColumns {
            columns: parameter.split(',').map(str::to_owned).collect(),
        },
        "filter" => {
            let (name, value) = parameter
                .split_once('=')
                .ok_or_else(|| Error::input("Expected column=value"))?;
            Step::Filter {
                column: name.into(),
                value: value.into(),
            }
        }
        "sort" => Step::Sort {
            column: parameter.into(),
        },
        "deduplicate" => Step::Deduplicate {},
        "drop-missing" => Step::DropMissing {
            column: parameter.into(),
        },
        "fill-missing" | "rename-column" => {
            let (column, value) = parameter
                .split_once('=')
                .ok_or_else(|| Error::input("Expected column=value"))?;
            if operation == "fill-missing" {
                Step::FillMissing {
                    column: column.into(),
                    value: value.into(),
                }
            } else {
                Step::RenameColumn {
                    column: column.into(),
                    name: value.into(),
                }
            }
        }
        "mask-column" => Step::MaskColumn {
            column: parameter.into(),
        },
        "drop-rows-any-missing" => Step::DropRowsAnyMissing {},
        "drop-empty-columns" => Step::DropEmptyColumns {},
        "reverse-rows" => Step::ReverseRows {},
        _ => return Ok(None),
    };
    Ok(Some(step))
}

fn value_counts(table: &Table, index: usize, job: &Job) -> Result<String> {
    let mut counts = std::collections::BTreeMap::<&str, usize>::new();
    for row in &table.rows {
        job.check()?;
        *counts.entry(&row[index]).or_default() += 1;
    }
    let groups = counts.len();
    let mut ranked = counts.into_iter().collect::<Vec<_>>();
    ranked.sort_unstable_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(b.0)));
    let preview = ranked
        .into_iter()
        .take(30)
        .map(|(value, count)| serde_json::json!({"value":value,"count":count}))
        .collect::<Vec<_>>();
    Ok(serde_json::to_string_pretty(&serde_json::json!({
        "rows": table.rows.len(),
        "distinct_values": groups,
        "counts": preview,
    }))?)
}

struct NumericSummary {
    n: u64,
    missing: u64,
    mean: f64,
    m2: f64,
    min: f64,
    max: f64,
}

impl Default for NumericSummary {
    fn default() -> Self {
        Self {
            n: 0,
            missing: 0,
            mean: 0.0,
            m2: 0.0,
            min: f64::INFINITY,
            max: f64::NEG_INFINITY,
        }
    }
}

impl NumericSummary {
    fn add(&mut self, value: &str) -> Result<()> {
        let value = value.trim();
        if value.is_empty() {
            self.missing += 1;
            return Ok(());
        }
        let x: f64 = value.parse().map_err(err)?;
        if !x.is_finite() {
            return Err(Error::input("Nonfinite numeric value"));
        }
        self.n += 1;
        let delta = x - self.mean;
        self.mean += delta / self.n as f64;
        self.m2 += delta * (x - self.mean);
        self.min = self.min.min(x);
        self.max = self.max.max(x);
        if !self.mean.is_finite() || !self.m2.is_finite() {
            return Err(Error::input("Numerical overflow"));
        }
        Ok(())
    }

    fn sample_sd(&self) -> Option<f64> {
        (self.n > 1).then(|| (self.m2 / (self.n - 1) as f64).max(0.0).sqrt())
    }
}

fn summary(table: &Table, index: usize, job: &Job) -> Result<String> {
    let mut stats = NumericSummary::default();
    for row in &table.rows {
        job.check()?;
        stats.add(&row[index])?;
    }
    if stats.n == 0 {
        return Err(Error::input("No finite numeric observations"));
    }
    Ok(serde_json::to_string_pretty(&serde_json::json!({
        "n":stats.n, "missing":stats.missing, "mean":stats.mean, "sample_sd":stats.sample_sd(),
        "min":stats.min, "max":stats.max, "method":"Welford, sample denominator n-1",
    }))?)
}

fn grouped_summary(table: &Table, group: usize, value: usize, job: &Job) -> Result<Table> {
    use std::collections::{btree_map::Entry, BTreeMap};
    let headers = ["group", "n", "missing", "mean", "sample_sd", "min", "max"];
    let mut budget = MAX_CELLS / headers.len();
    let mut groups = BTreeMap::<&str, NumericSummary>::new();
    for row in &table.rows {
        job.check()?;
        let stats = match groups.entry(row[group].as_str()) {
            Entry::Occupied(entry) => entry.into_mut(),
            Entry::Vacant(entry) => {
                budget = budget
                    .checked_sub(1)
                    .ok_or_else(|| Error::input("Grouped summary exceeds the cell limit"))?;
                entry.insert(NumericSummary::default())
            }
        };
        stats.add(&row[value])?;
    }
    let mut rows = Vec::with_capacity(groups.len());
    for (key, stats) in groups {
        job.check()?;
        let display = |value: Option<f64>| value.map(|value| value.to_string()).unwrap_or_default();
        let observed = stats.n != 0;
        rows.push(vec![
            key.into(),
            stats.n.to_string(),
            stats.missing.to_string(),
            display(observed.then_some(stats.mean)),
            display(stats.sample_sd()),
            display(observed.then_some(stats.min)),
            display(observed.then_some(stats.max)),
        ]);
    }
    validate(headers.into_iter().map(str::to_owned).collect(), rows)
}

fn column_pair(table: &Table, parameter: &str) -> Result<(usize, usize)> {
    let (x, y) = parameter
        .split_once(',')
        .ok_or_else(|| Error::input("Expected x-column,y-column"))?;
    Ok((column(table, x)?, column(table, y)?))
}

#[derive(Debug, Clone, Copy, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
enum AxisScaleParameter {
    Linear,
    Log10,
}

#[derive(Debug, Clone, Copy, serde::Deserialize)]
#[serde(tag = "format", rename_all = "snake_case", deny_unknown_fields)]
enum TickFormatParameter {
    Fixed { decimals: u8 },
    Scientific { significant_digits: u8 },
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct FigureParameters {
    x: String,
    #[serde(default)]
    y: Option<String>,
    #[serde(default)]
    series: Option<Vec<String>>,
    #[serde(default)]
    palette: Option<String>,
    title: Option<String>,
    x_axis: Option<String>,
    y_axis: Option<String>,
    /// Physical PDF width; ignored for SVG exports.
    width_mm: Option<f64>,
    /// Physical PDF height; ignored for SVG exports.
    height_mm: Option<f64>,
    /// Reproducible axis configuration, also accepted by the native operation form's JSON parameter.
    x_scale: Option<AxisScaleParameter>,
    y_scale: Option<AxisScaleParameter>,
    tick_count: Option<u8>,
    tick_format: Option<TickFormatParameter>,
    show_legend: Option<bool>,
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct ColoredScatterParameters {
    x: String,
    y: String,
    value: String,
    palette: Option<String>,
    title: Option<String>,
    x_axis: Option<String>,
    y_axis: Option<String>,
    colorbar_label: Option<String>,
    minimum: Option<f64>,
    maximum: Option<f64>,
    center: Option<f64>,
    x_scale: Option<AxisScaleParameter>,
    y_scale: Option<AxisScaleParameter>,
    tick_count: Option<u8>,
    tick_format: Option<TickFormatParameter>,
    colorbar_tick_count: Option<u8>,
    colorbar_tick_format: Option<TickFormatParameter>,
    width_mm: Option<f64>,
    height_mm: Option<f64>,
}

impl FigureParameters {
    fn configured_axes(&self) -> bool {
        self.x_scale.is_some()
            || self.y_scale.is_some()
            || self.tick_count.is_some()
            || self.tick_format.is_some()
            || self.show_legend.is_some()
    }

    fn figure_config(&self) -> localwright_core::figure::FigureConfig {
        use localwright_core::figure::{AxisScale, FigureConfig, TickFormat};

        let defaults = FigureConfig::default();
        FigureConfig {
            x_scale: match self.x_scale {
                Some(AxisScaleParameter::Log10) => AxisScale::Log10,
                Some(AxisScaleParameter::Linear) | None => defaults.x_scale,
            },
            y_scale: match self.y_scale {
                Some(AxisScaleParameter::Log10) => AxisScale::Log10,
                Some(AxisScaleParameter::Linear) | None => defaults.y_scale,
            },
            tick_count: self.tick_count.unwrap_or(defaults.tick_count),
            tick_format: match self.tick_format {
                Some(TickFormatParameter::Fixed { decimals }) => TickFormat::Fixed { decimals },
                Some(TickFormatParameter::Scientific { significant_digits }) => {
                    TickFormat::Scientific { significant_digits }
                }
                None => defaults.tick_format,
            },
            show_legend: self.show_legend.unwrap_or(self.series.is_some()),
        }
    }
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct ErrorBarSeriesParameters {
    label: String,
    estimate: String,
    lower: String,
    upper: String,
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct ErrorBarFigureParameters {
    x: String,
    series: Vec<ErrorBarSeriesParameters>,
    palette: Option<String>,
    title: Option<String>,
    x_axis: Option<String>,
    y_axis: Option<String>,
    width_mm: Option<f64>,
    height_mm: Option<f64>,
    x_scale: Option<AxisScaleParameter>,
    y_scale: Option<AxisScaleParameter>,
    tick_count: Option<u8>,
    tick_format: Option<TickFormatParameter>,
    show_legend: Option<bool>,
}

impl ErrorBarFigureParameters {
    fn configured_axes(&self) -> bool {
        self.x_scale.is_some()
            || self.y_scale.is_some()
            || self.tick_count.is_some()
            || self.tick_format.is_some()
            || self.show_legend.is_some()
    }

    fn figure_config(&self) -> localwright_core::figure::FigureConfig {
        use localwright_core::figure::{AxisScale, FigureConfig, TickFormat};

        let defaults = FigureConfig::default();
        FigureConfig {
            x_scale: match self.x_scale {
                Some(AxisScaleParameter::Log10) => AxisScale::Log10,
                Some(AxisScaleParameter::Linear) | None => defaults.x_scale,
            },
            y_scale: match self.y_scale {
                Some(AxisScaleParameter::Log10) => AxisScale::Log10,
                Some(AxisScaleParameter::Linear) | None => defaults.y_scale,
            },
            tick_count: self.tick_count.unwrap_or(defaults.tick_count),
            tick_format: match self.tick_format {
                Some(TickFormatParameter::Fixed { decimals }) => TickFormat::Fixed { decimals },
                Some(TickFormatParameter::Scientific { significant_digits }) => {
                    TickFormat::Scientific { significant_digits }
                }
                None => defaults.tick_format,
            },
            show_legend: self.show_legend.unwrap_or(defaults.show_legend),
        }
    }
}

fn error_bar_figure_dimensions(
    request: &ErrorBarFigureParameters,
) -> localwright_core::figure::FigureDimensions {
    localwright_core::figure::FigureDimensions::new(
        request.width_mm.unwrap_or(210.0),
        request.height_mm.unwrap_or(148.0),
    )
}

fn export_error_bar_figure(
    table: &Table,
    request: &ErrorBarFigureParameters,
    output: &Path,
    job: &Job,
) -> Result<usize> {
    use localwright_core::{
        figure::{ErrorBarPoint, ErrorBarSeries, FigureLabels, Marker},
        palettes::{palette, PaletteKind},
    };

    if request.series.is_empty() || request.series.len() > 12 {
        return Err(Error::input(
            "Uncertainty figures require 1–12 named series",
        ));
    }
    let label_set = request
        .series
        .iter()
        .map(|series| &series.label)
        .collect::<std::collections::HashSet<_>>();
    if label_set.len() != request.series.len() {
        return Err(Error::input("Uncertainty series labels must be unique"));
    }
    let x_index = column(table, &request.x)?;
    let columns = request
        .series
        .iter()
        .map(|series| {
            Ok((
                column(table, &series.estimate)?,
                column(table, &series.lower)?,
                column(table, &series.upper)?,
            ))
        })
        .collect::<Result<Vec<_>>>()?;
    let palette_name = request.palette.as_deref().unwrap_or("batlowS");
    let colors = palette(palette_name)
        .ok_or_else(|| Error::input(format!("Unknown scientific palette {palette_name:?}")))?;
    if colors.kind() != PaletteKind::Qualitative {
        return Err(Error::input(
            "Error-bar figures require a qualitative palette",
        ));
    }
    let mut points = vec![Vec::new(); request.series.len()];
    let mut point_count = 0usize;
    for (row_index, row) in table.rows.iter().enumerate() {
        job.check()?;
        let Some(x) = numeric_value(&row[x_index])? else {
            continue;
        };
        for (index, (estimate_column, lower_column, upper_column)) in
            columns.iter().copied().enumerate()
        {
            let (Some(estimate), Some(lower), Some(upper)) = (
                numeric_value(&row[estimate_column])?,
                numeric_value(&row[lower_column])?,
                numeric_value(&row[upper_column])?,
            ) else {
                continue;
            };
            if lower > estimate || estimate > upper {
                return Err(Error::input(format!(
                    "Uncertainty bounds do not contain the estimate in row {} for series {:?}",
                    row_index + 2,
                    request.series[index].label
                )));
            }
            point_count += 1;
            if point_count > 10_000 {
                return Err(Error::input(
                    "Error-bar figure exceeds 10,000 complete points",
                ));
            }
            points[index].push(ErrorBarPoint {
                x,
                estimate,
                lower,
                upper,
            });
        }
    }
    let markers = [
        Marker::Circle,
        Marker::Square,
        Marker::Triangle,
        Marker::Diamond,
        Marker::Cross,
    ];
    let figures = request
        .series
        .iter()
        .zip(&points)
        .enumerate()
        .map(|(index, (series, data))| {
            Ok(ErrorBarSeries::new(
                &series.label,
                data,
                colors.series_style_on_white(
                    index,
                    markers[index % markers.len()],
                    index % 2 == 1,
                )?,
            ))
        })
        .collect::<Result<Vec<_>>>()?;
    let labels = FigureLabels {
        title: request
            .title
            .as_deref()
            .unwrap_or("Estimate with uncertainty intervals"),
        x_axis: request.x_axis.as_deref().unwrap_or(&table.headers[x_index]),
        y_axis: request
            .y_axis
            .as_deref()
            .unwrap_or("Estimate and uncertainty"),
    };
    let configured = request.configured_axes();
    let config = request.figure_config();
    if output.extension().and_then(|extension| extension.to_str()) == Some("pdf") {
        job.check()?;
        let pdf = if configured {
            localwright_core::figure::error_bar_series_pdf_configured(
                &figures,
                error_bar_figure_dimensions(request),
                labels,
                config,
            )?
        } else {
            localwright_core::figure::error_bar_series_pdf(
                &figures,
                error_bar_figure_dimensions(request),
                labels,
            )?
        };
        write_bytes(output, &pdf)?;
    } else {
        let svg = if configured {
            localwright_core::figure::error_bar_series_svg_configured(
                &figures, 1000, 640, labels, config,
            )?
        } else {
            localwright_core::figure::error_bar_series_svg_labeled(&figures, 1000, 640, labels)?
        };
        job.check()?;
        write_bytes(output, svg.as_bytes())?;
    }
    Ok(point_count)
}

fn figure_dimensions(
    request: Option<&FigureParameters>,
) -> localwright_core::figure::FigureDimensions {
    let (width_mm, height_mm) = request
        .map(|request| {
            (
                request.width_mm.unwrap_or(210.0),
                request.height_mm.unwrap_or(148.0),
            )
        })
        .unwrap_or((210.0, 148.0));
    localwright_core::figure::FigureDimensions::new(width_mm, height_mm)
}

fn figure_request(
    table: &Table,
    parameter: &str,
    operation: &str,
) -> Result<(usize, usize, String, String, String)> {
    let (x, y, title, x_axis, y_axis) = if parameter.trim_start().starts_with('{') {
        let request: FigureParameters = serde_json::from_str(parameter)
            .map_err(|error| Error::input(format!("Invalid figure parameter JSON: {error}")))?;
        let x_index = column(table, &request.x)?;
        let y_name = request
            .y
            .as_deref()
            .ok_or_else(|| Error::input("A single-series figure requires a y column"))?;
        if request.series.is_some() {
            return Err(Error::input(
                "Use either y or series in figure parameters, not both",
            ));
        }
        let y_index = column(table, y_name)?;
        (
            x_index,
            y_index,
            request.title.unwrap_or_else(|| {
                if operation == "line-chart" {
                    "Line chart".into()
                } else {
                    "Scatter plot".into()
                }
            }),
            request
                .x_axis
                .unwrap_or_else(|| table.headers[x_index].clone()),
            request
                .y_axis
                .unwrap_or_else(|| table.headers[y_index].clone()),
        )
    } else {
        let (x, y) = column_pair(table, parameter)?;
        (
            x,
            y,
            if operation == "line-chart" {
                "Line chart".into()
            } else {
                "Scatter plot".into()
            },
            table.headers[x].clone(),
            table.headers[y].clone(),
        )
    };
    Ok((x, y, title, x_axis, y_axis))
}

fn export_multi_series_figure(
    table: &Table,
    request: &FigureParameters,
    operation: &str,
    output: &std::path::Path,
    job: &Job,
) -> Result<usize> {
    use localwright_core::{
        figure::{FigureLabels, FigureSeries, Marker},
        palettes::{palette, PaletteKind},
    };

    let names = request
        .series
        .as_deref()
        .ok_or_else(|| Error::input("A multi-series figure requires series columns"))?;
    if request.y.is_some() {
        return Err(Error::input(
            "Use either y or series in figure parameters, not both",
        ));
    }
    if names.len() < 2 || names.len() > 12 {
        return Err(Error::input("Multi-series figures require 2–12 series"));
    }
    if names.iter().collect::<std::collections::HashSet<_>>().len() != names.len() {
        return Err(Error::input("Series columns must be unique"));
    }
    let x_index = column(table, &request.x)?;
    let series_indices = names
        .iter()
        .map(|name| column(table, name))
        .collect::<Result<Vec<_>>>()?;
    let palette_name = request.palette.as_deref().unwrap_or("batlowS");
    let colors = palette(palette_name)
        .ok_or_else(|| Error::input(format!("Unknown scientific palette {palette_name:?}")))?;
    if colors.kind() != PaletteKind::Qualitative || colors.len() < names.len() {
        return Err(Error::input(
            "Multi-series figures require a qualitative palette with enough distinct colors",
        ));
    }

    let mut points = vec![Vec::new(); names.len()];
    for row in &table.rows {
        job.check()?;
        let Some(x) = numeric_value(&row[x_index])? else {
            continue;
        };
        for (series_index, column_index) in series_indices.iter().enumerate() {
            let Some(y) = numeric_value(&row[*column_index])? else {
                continue;
            };
            if points[series_index].len() >= 10_000 {
                return Err(Error::input("Figure point limit"));
            }
            points[series_index].push((x, y));
        }
    }
    let markers = [
        Marker::Circle,
        Marker::Square,
        Marker::Triangle,
        Marker::Diamond,
        Marker::Cross,
    ];
    let figures = names
        .iter()
        .zip(points.iter())
        .enumerate()
        .map(|(index, (name, data))| {
            Ok(FigureSeries::new(
                name,
                data,
                colors.series_style_on_white(
                    index,
                    markers[index % markers.len()],
                    index % 2 == 1,
                )?,
            ))
        })
        .collect::<Result<Vec<_>>>()?;
    let title = request
        .title
        .as_deref()
        .unwrap_or(if operation == "line-chart" {
            "Multi-series line chart"
        } else {
            "Multi-series scatter plot"
        });
    let x_axis = request.x_axis.as_deref().unwrap_or(&table.headers[x_index]);
    let y_axis = request.y_axis.as_deref().unwrap_or("Value");
    let labels = FigureLabels {
        title,
        x_axis,
        y_axis,
    };
    let configured = request.configured_axes();
    let config = request.figure_config();
    if output.extension().and_then(|extension| extension.to_str()) == Some("pdf") {
        job.check()?;
        let dimensions = figure_dimensions(Some(request));
        let pdf = if operation == "line-chart" {
            if configured {
                localwright_core::figure::line_series_pdf_configured(
                    &figures, dimensions, labels, config,
                )?
            } else {
                localwright_core::figure::line_series_pdf(&figures, dimensions, labels)?
            }
        } else {
            if configured {
                localwright_core::figure::scatter_series_pdf_configured(
                    &figures, dimensions, labels, config,
                )?
            } else {
                localwright_core::figure::scatter_series_pdf(&figures, dimensions, labels)?
            }
        };
        write_bytes(output, &pdf)?;
    } else {
        let svg = if operation == "line-chart" {
            if configured {
                localwright_core::figure::line_series_svg_configured(
                    &figures, 1000, 640, labels, config,
                )?
            } else {
                localwright_core::figure::line_series_svg_labeled(&figures, 1000, 640, labels)?
            }
        } else {
            if configured {
                localwright_core::figure::scatter_series_svg_configured(
                    &figures, 1000, 640, labels, config,
                )?
            } else {
                localwright_core::figure::scatter_series_svg_labeled(&figures, 1000, 640, labels)?
            }
        };
        job.check()?;
        write_bytes(output, svg.as_bytes())?;
    }
    Ok(points.iter().map(Vec::len).sum())
}

fn numeric_value(value: &str) -> Result<Option<f64>> {
    if value.trim().is_empty() {
        return Ok(None);
    }
    let number: f64 = value.trim().parse().map_err(err)?;
    if !number.is_finite() {
        return Err(Error::input("Nonfinite numeric value"));
    }
    Ok(Some(number))
}

fn export_colored_scatter_figure(
    table: &Table,
    request: &ColoredScatterParameters,
    output: &Path,
    job: &Job,
) -> Result<usize> {
    use localwright_core::{
        figure::{
            AxisScale, ColorMappedPoint, ColorMappedScatterConfig, ColorbarConfig,
            FigureDimensions, FigureLabels, TickFormat,
        },
        palettes::palette,
    };

    let x_index = column(table, &request.x)?;
    let y_index = column(table, &request.y)?;
    let value_index = column(table, &request.value)?;
    let mut points = Vec::new();
    for (row_index, row) in table.rows.iter().enumerate() {
        job.check()?;
        job.progress((row_index + 1) as u64, table.rows.len() as u64);
        let (Some(x), Some(y), Some(value)) = (
            numeric_value(&row[x_index])?,
            numeric_value(&row[y_index])?,
            numeric_value(&row[value_index])?,
        ) else {
            continue;
        };
        if points.len() >= 10_000 {
            return Err(Error::input("Figure point limit is 10,000 complete cases"));
        }
        points.push(ColorMappedPoint { x, y, value });
    }

    let palette_name = request.palette.as_deref().unwrap_or("viridis");
    let colors = palette(palette_name)
        .ok_or_else(|| Error::input(format!("Unknown scientific palette {palette_name:?}")))?;
    let axis_scale = |scale: Option<AxisScaleParameter>| match scale {
        Some(AxisScaleParameter::Log10) => AxisScale::Log10,
        Some(AxisScaleParameter::Linear) | None => AxisScale::Linear,
    };
    let tick_format = |format: Option<TickFormatParameter>| match format {
        Some(TickFormatParameter::Fixed { decimals }) => TickFormat::Fixed { decimals },
        Some(TickFormatParameter::Scientific { significant_digits }) => {
            TickFormat::Scientific { significant_digits }
        }
        None => TickFormat::Fixed { decimals: 2 },
    };
    let axes = ColorMappedScatterConfig {
        x_scale: axis_scale(request.x_scale),
        y_scale: axis_scale(request.y_scale),
        axis_tick_count: request.tick_count.unwrap_or(4),
        axis_tick_format: tick_format(request.tick_format),
    };
    let colorbar = ColorbarConfig {
        palette: colors,
        label: request
            .colorbar_label
            .as_deref()
            .unwrap_or(&table.headers[value_index]),
        minimum: request.minimum,
        maximum: request.maximum,
        center: request.center,
        tick_count: request.colorbar_tick_count.unwrap_or(5),
        tick_format: tick_format(request.colorbar_tick_format),
    };
    let title = request
        .title
        .as_deref()
        .unwrap_or("Scalar-colored scatter plot");
    let labels = FigureLabels {
        title,
        x_axis: request.x_axis.as_deref().unwrap_or(&table.headers[x_index]),
        y_axis: request.y_axis.as_deref().unwrap_or(&table.headers[y_index]),
    };
    let dimensions = FigureDimensions::new(
        request.width_mm.unwrap_or(210.0),
        request.height_mm.unwrap_or(148.0),
    );
    let extension = output
        .extension()
        .and_then(|extension| extension.to_str())
        .map(str::to_ascii_lowercase);
    job.check()?;
    match extension.as_deref() {
        Some("svg") => {
            let width = css_pixels(dimensions.width_mm)?;
            let height = css_pixels(dimensions.height_mm)?;
            let svg = localwright_core::figure::color_mapped_scatter_svg(
                &points, width, height, labels, axes, colorbar,
            )?;
            job.check()?;
            write_bytes(output, svg.as_bytes())?;
        }
        Some("pdf") => {
            let pdf = localwright_core::figure::color_mapped_scatter_pdf(
                &points, dimensions, labels, axes, colorbar,
            )?;
            job.check()?;
            write_bytes(output, &pdf)?;
        }
        _ => return Err(Error::input("Choose a new .svg or .pdf output")),
    }
    Ok(points.len())
}

fn css_pixels(millimeters: f64) -> Result<u32> {
    let pixels = (millimeters * 96.0 / 25.4).round();
    if !pixels.is_finite() || !(200.0..=4000.0).contains(&pixels) {
        return Err(Error::input(
            "Figure dimensions must map to 200..=4000 CSS pixels at 96 DPI",
        ));
    }
    Ok(pixels as u32)
}

/// Summarize one numeric Parquet column through bounded, projected Arrow batches.
/// Only Int64, UInt64 and Float64 are accepted so integer-to-float conversion
/// follows the same exactness limit as the in-memory typed statistics routes.
fn stream_parquet_numeric_summary(
    path: &Path,
    column_name: &str,
    job: &Job,
) -> Result<serde_json::Value> {
    const MAX_FILE_BYTES: u64 = 2 * 1024 * 1024 * 1024;
    const MAX_SELECTED_DECODED_BYTES: u64 = 512 * 1024 * 1024;
    const MAX_ROW_GROUPS: usize = 8_192;
    const BATCH_ROWS: usize = 8_192;
    const MAX_EXACT_INTEGER: u64 = 9_007_199_254_740_991;

    if column_name.trim().is_empty() || column_name.chars().count() > 256 {
        return Err(Error::input(
            "Choose a column name of at most 256 characters",
        ));
    }
    let file = std::fs::File::open(path)
        .map_err(|error| Error::input(format!("Could not open Parquet source: {error}")))?;
    let initial_metadata = file
        .metadata()
        .map_err(|error| Error::input(format!("Could not inspect Parquet source: {error}")))?;
    if !initial_metadata.is_file() {
        return Err(Error::input("Parquet source must be a regular file"));
    }
    if initial_metadata.len() > MAX_FILE_BYTES {
        return Err(Error::new(
            ErrorKind::Limit,
            "Streaming Parquet summaries are limited to 2 GiB of source data",
        ));
    }
    let initial_len = initial_metadata.len();
    let initial_modified = initial_metadata.modified().ok();
    job.check()?;

    let reader_file = file
        .try_clone()
        .map_err(|error| Error::input(format!("Could not reopen Parquet source: {error}")))?;
    let builder = ParquetRecordBatchReaderBuilder::try_new(reader_file).map_err(err)?;
    let schema = builder.schema();
    if schema.fields().is_empty() || schema.fields().len() > MAX_COLS {
        return Err(Error::input("Invalid Parquet column count"));
    }
    if schema
        .fields()
        .iter()
        .any(|field| !supported_parquet_type(field.data_type()))
    {
        return Err(Error::input(
            "Streaming Parquet summaries require a flat scalar schema",
        ));
    }
    let mut names = std::collections::HashSet::new();
    if schema
        .fields()
        .iter()
        .any(|field| field.name().is_empty() || !names.insert(field.name()))
    {
        return Err(Error::input(
            "Parquet column names must be unique and nonempty",
        ));
    }
    let index = schema
        .fields()
        .iter()
        .position(|field| field.name() == column_name)
        .ok_or_else(|| Error::input(format!("Unknown numeric column: {column_name:?}")))?;
    let data_type = schema.field(index).data_type().clone();
    if !matches!(
        data_type,
        DataType::Int64 | DataType::UInt64 | DataType::Float64
    ) {
        return Err(Error::input(
            "Streaming Parquet summaries require an Int64, UInt64 or Float64 column",
        ));
    }
    if builder.metadata().num_row_groups() > MAX_ROW_GROUPS {
        return Err(Error::new(
            ErrorKind::Limit,
            "Streaming Parquet summary exceeds the 8,192 row-group limit",
        ));
    }
    let mut selected_decoded_bytes = 0u64;
    for group in builder.metadata().row_groups() {
        job.check()?;
        let column = group
            .columns()
            .get(index)
            .ok_or_else(|| Error::input("Invalid Parquet column metadata"))?;
        selected_decoded_bytes = selected_decoded_bytes
            .checked_add(
                u64::try_from(column.uncompressed_size())
                    .map_err(|_| Error::input("Invalid Parquet column size"))?,
            )
            .filter(|bytes| *bytes <= MAX_SELECTED_DECODED_BYTES)
            .ok_or_else(|| {
                Error::new(
                    ErrorKind::Limit,
                    "Selected Parquet column exceeds the 512 MiB decoded-size limit",
                )
            })?;
    }
    let expected_rows = u64::try_from(builder.metadata().file_metadata().num_rows())
        .map_err(|_| Error::input("Invalid Parquet row count"))?;
    let projection = ProjectionMask::roots(builder.parquet_schema(), [index]);
    let mut reader = builder
        .with_projection(projection)
        .with_batch_size(BATCH_ROWS)
        .build()
        .map_err(err)?;

    let (mut rows, mut observations, mut missing) = (0u64, 0u64, 0u64);
    let (mut mean, mut m2) = (0.0f64, 0.0f64);
    let (mut minimum, mut maximum) = (f64::INFINITY, f64::NEG_INFINITY);
    for batch in reader.by_ref() {
        job.check()?;
        let batch = batch.map_err(err)?;
        let array = batch.column(0);
        for row in 0..batch.num_rows() {
            job.check()?;
            rows = rows
                .checked_add(1)
                .filter(|count| *count <= expected_rows)
                .ok_or_else(|| Error::input("Parquet row count exceeds file metadata"))?;
            if array.is_null(row) {
                missing = missing
                    .checked_add(1)
                    .ok_or_else(|| Error::input("Missing-value count overflow"))?;
                continue;
            }
            let value = match &data_type {
                DataType::Int64 => {
                    let values = array
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .ok_or_else(|| Error::input("Parquet Int64 column type mismatch"))?;
                    let value = values.value(row);
                    if value.unsigned_abs() > MAX_EXACT_INTEGER {
                        return Err(Error::input(format!(
                            "Integer in column {column_name:?} exceeds the exact float64 statistics range"
                        )));
                    }
                    value as f64
                }
                DataType::UInt64 => {
                    let values = array
                        .as_any()
                        .downcast_ref::<UInt64Array>()
                        .ok_or_else(|| Error::input("Parquet UInt64 column type mismatch"))?;
                    let value = values.value(row);
                    if value > MAX_EXACT_INTEGER {
                        return Err(Error::input(format!(
                            "Integer in column {column_name:?} exceeds the exact float64 statistics range"
                        )));
                    }
                    value as f64
                }
                DataType::Float64 => {
                    let values = array
                        .as_any()
                        .downcast_ref::<Float64Array>()
                        .ok_or_else(|| Error::input("Parquet Float64 column type mismatch"))?;
                    let value = values.value(row);
                    if !value.is_finite() {
                        return Err(Error::input("Parquet numeric values must be finite"));
                    }
                    value
                }
                _ => unreachable!("validated numeric Parquet type"),
            };
            observations = observations
                .checked_add(1)
                .ok_or_else(|| Error::input("Observation count overflow"))?;
            let delta = value - mean;
            mean += delta / observations as f64;
            m2 += delta * (value - mean);
            if !mean.is_finite() || !m2.is_finite() {
                return Err(Error::input(
                    "Numerical overflow in streaming Parquet summary",
                ));
            }
            minimum = minimum.min(value);
            maximum = maximum.max(value);
        }
        job.progress(rows, expected_rows);
    }
    if rows != expected_rows {
        return Err(Error::input(
            "Parquet row count does not match file metadata",
        ));
    }
    drop(reader);
    let final_metadata = file
        .metadata()
        .map_err(|error| Error::input(format!("Could not recheck Parquet source: {error}")))?;
    let current_path_metadata = std::fs::metadata(path)
        .map_err(|error| Error::input(format!("Could not recheck Parquet path: {error}")))?;
    if final_metadata.len() != initial_len
        || initial_modified.is_some_and(|modified| final_metadata.modified().ok() != Some(modified))
        || current_path_metadata.len() != initial_len
        || initial_modified
            .is_some_and(|modified| current_path_metadata.modified().ok() != Some(modified))
    {
        return Err(Error::input(
            "Parquet source changed during summary; retry the operation",
        ));
    }
    if observations == 0 {
        return Err(Error::input("No finite numeric observations"));
    }
    let variance = (observations > 1).then(|| (m2 / (observations - 1) as f64).max(0.0));
    job.progress(rows, expected_rows);
    Ok(serde_json::json!({
        "column": column_name,
        "rows": rows,
        "n": observations,
        "missing": missing,
        "mean": mean,
        "sample_variance": variance,
        "sample_sd": variance.map(f64::sqrt),
        "min": minimum,
        "max": maximum,
        "method": "Projected Parquet record batches; Welford, sample denominator n-1",
        "batch_rows": BATCH_ROWS,
        "projected_columns": 1,
    }))
}

fn numeric_values(table: &Table, index: usize, job: &Job) -> Result<Vec<f64>> {
    let mut values = Vec::new();
    for row in &table.rows {
        job.check()?;
        if let Some(value) = numeric_value(&row[index])? {
            values.push(value);
        }
    }
    Ok(values)
}

fn complete_numeric_pairs(
    table: &Table,
    first: usize,
    second: usize,
    job: &Job,
) -> Result<(Vec<f64>, Vec<f64>)> {
    let mut a = Vec::new();
    let mut b = Vec::new();
    for row in &table.rows {
        job.check()?;
        let (Some(left), Some(right)) = (numeric_value(&row[first])?, numeric_value(&row[second])?)
        else {
            continue;
        };
        a.push(left);
        b.push(right);
    }
    Ok((a, b))
}

fn grouped_numeric_values(
    table: &Table,
    group_index: usize,
    value_index: usize,
    job: &Job,
) -> Result<Vec<statistics::GroupSample>> {
    let mut groups = std::collections::BTreeMap::<String, Vec<f64>>::new();
    for row in &table.rows {
        job.check()?;
        let label = &row[group_index];
        if label.trim().is_empty() {
            continue;
        }
        if let Some(value) = numeric_value(&row[value_index])? {
            groups.entry(label.clone()).or_default().push(value);
        }
    }
    Ok(groups
        .into_iter()
        .map(|(label, values)| statistics::GroupSample { label, values })
        .collect())
}

fn statistical_report(
    operation: &str,
    table: &Table,
    parameter: &str,
    job: &Job,
) -> Result<serde_json::Value> {
    match operation {
        "quantiles"
        | "standard-error"
        | "mean-ci"
        | "bootstrap-mean-ci"
        | "bootstrap-median-ci"
        | "adjust-bonferroni"
        | "adjust-holm"
        | "adjust-benjamini-hochberg" => {
            let values = numeric_values(table, column(table, parameter)?, job)?;
            match operation {
                "quantiles" => statistics::quantiles(&values),
                "standard-error" => statistics::standard_error(&values),
                "mean-ci" => statistics::mean_confidence_interval(&values),
                "bootstrap-mean-ci" => statistics::bootstrap_mean_interval(&values, job),
                "adjust-bonferroni" => statistics::adjust_p_values(&values, "bonferroni"),
                "adjust-holm" => statistics::adjust_p_values(&values, "holm"),
                "adjust-benjamini-hochberg" => {
                    statistics::adjust_p_values(&values, "benjamini-hochberg")
                }
                _ => statistics::bootstrap_median_interval(&values, job),
            }
        }
        "welch-t-test" | "one-way-anova" => {
            let (group_name, value_name) = parameter
                .split_once(',')
                .ok_or_else(|| Error::input("Expected group-column,value-column"))?;
            let groups = grouped_numeric_values(
                table,
                column(table, group_name)?,
                column(table, value_name)?,
                job,
            )?;
            if operation == "welch-t-test" {
                if groups.len() != 2 {
                    return Err(Error::input(
                        "Welch test requires exactly two nonblank groups",
                    ));
                }
                statistics::welch_t_test(&groups[0].values, &groups[1].values)
            } else {
                statistics::one_way_anova(&groups)
            }
        }
        "paired-t-test" | "spearman" => {
            let (first, second) = column_pair(table, parameter)?;
            let (a, b) = complete_numeric_pairs(table, first, second, job)?;
            if operation == "paired-t-test" {
                statistics::paired_t_test(&a, &b)
            } else {
                statistics::spearman(&a, &b)
            }
        }
        "correlation-interval" => {
            let (first, second) = column_pair(table, parameter)?;
            let moments = pair_moments(table, first, second, job)?;
            statistics::pearson_interval(moments.pearson_r()?, moments.n)
        }
        _ => Err(Error::input("Unknown statistical route")),
    }
}

struct PairMoments {
    n: usize,
    mean_x: f64,
    mean_y: f64,
    sum_xx: f64,
    sum_yy: f64,
    sum_xy: f64,
}

fn pair_moments_from_values(x: &[f64], y: &[f64], job: &Job) -> Result<PairMoments> {
    if x.len() != y.len() {
        return Err(Error::input(
            "Paired statistical inputs have different lengths",
        ));
    }
    let mut n = 0;
    let (mut mean_x, mut mean_y) = (0.0, 0.0);
    let (mut sum_xx, mut sum_yy, mut sum_xy) = (0.0, 0.0, 0.0);
    for (&a, &b) in x.iter().zip(y) {
        job.check()?;
        n += 1;
        let (dx, dy) = (a - mean_x, b - mean_y);
        mean_x += dx / n as f64;
        mean_y += dy / n as f64;
        sum_xx += dx * (a - mean_x);
        sum_yy += dy * (b - mean_y);
        sum_xy += dx * (b - mean_y);
        if !sum_xx.is_finite() || !sum_yy.is_finite() || !sum_xy.is_finite() {
            return Err(Error::input("Numerical overflow"));
        }
    }
    Ok(PairMoments {
        n,
        mean_x,
        mean_y,
        sum_xx,
        sum_yy,
        sum_xy,
    })
}

fn pair_moments(table: &Table, x: usize, y: usize, job: &Job) -> Result<PairMoments> {
    let mut n = 0;
    let (mut mean_x, mut mean_y) = (0.0, 0.0);
    let (mut sum_xx, mut sum_yy, mut sum_xy) = (0.0, 0.0, 0.0);
    for row in &table.rows {
        job.check()?;
        let (a, b) = (row[x].trim(), row[y].trim());
        if a.is_empty() || b.is_empty() {
            continue;
        }
        let (a, b): (f64, f64) = (a.parse().map_err(err)?, b.parse().map_err(err)?);
        if !a.is_finite() || !b.is_finite() {
            return Err(Error::input("Nonfinite numeric value in a complete pair"));
        }
        n += 1;
        let (dx, dy) = (a - mean_x, b - mean_y);
        mean_x += dx / n as f64;
        mean_y += dy / n as f64;
        sum_xx += dx * (a - mean_x);
        sum_yy += dy * (b - mean_y);
        sum_xy += dx * (b - mean_y);
        if !sum_xx.is_finite() || !sum_yy.is_finite() || !sum_xy.is_finite() {
            return Err(Error::input("Numerical overflow"));
        }
    }
    Ok(PairMoments {
        n,
        mean_x,
        mean_y,
        sum_xx,
        sum_yy,
        sum_xy,
    })
}

impl PairMoments {
    fn pearson_r(&self) -> Result<f64> {
        if self.n < 2 || self.sum_xx <= 0.0 || self.sum_yy <= 0.0 {
            return Err(Error::input(
                "Correlation requires at least two complete pairs and nonzero variance in both columns",
            ));
        }
        // Divide by the larger norm first to avoid an intermediate overflow.
        let (norm_x, norm_y) = (self.sum_xx.sqrt(), self.sum_yy.sqrt());
        Ok((self.sum_xy / norm_x.max(norm_y) / norm_x.min(norm_y)).clamp(-1.0, 1.0))
    }
}

fn correlation(table: &Table, x: usize, y: usize, job: &Job) -> Result<String> {
    let moments = pair_moments(table, x, y, job)?;
    Ok(serde_json::to_string_pretty(&serde_json::json!({
        "x": table.headers[x],
        "y": table.headers[y],
        "n": moments.n,
        "excluded_blank_pairs": table.rows.len() - moments.n,
        "r": moments.pearson_r()?,
        "method": "Pearson product-moment correlation, complete pairs",
    }))?)
}

fn linear_regression(table: &Table, x: usize, y: usize, job: &Job) -> Result<String> {
    let moments = pair_moments(table, x, y, job)?;
    if moments.n < 2 || moments.sum_xx <= 0.0 {
        return Err(Error::input(
            "Regression requires at least two complete pairs and nonzero predictor variance",
        ));
    }
    let slope = moments.sum_xy / moments.sum_xx;
    let intercept = (-slope).mul_add(moments.mean_x, moments.mean_y);
    if !slope.is_finite() || !intercept.is_finite() {
        return Err(Error::input(
            "Numerical overflow in regression coefficients",
        ));
    }
    let r_squared = if moments.sum_yy > 0.0 {
        Some(moments.pearson_r()?.powi(2))
    } else {
        None
    };
    Ok(serde_json::to_string_pretty(&serde_json::json!({
        "predictor": table.headers[x],
        "response": table.headers[y],
        "n": moments.n,
        "excluded_blank_pairs": table.rows.len() - moments.n,
        "intercept": intercept,
        "slope": slope,
        "r_squared": r_squared,
        "method": "Ordinary least squares with intercept, complete pairs",
    }))?)
}

fn safe(s: &str) -> String {
    if s.trim_start().starts_with(['=', '+', '-', '@']) || s.starts_with(['\t', '\r', '\n']) {
        format!("'{s}")
    } else {
        s.into()
    }
}
fn export(t: &Table, p: &Path, j: &Job) -> Result<()> {
    match p.extension().and_then(|s| s.to_str()) {
        Some(kind @ ("csv" | "tsv")) => write_new(p, |f| {
            let delimiter = if kind == "tsv" { b'\t' } else { b',' };
            let mut w = csv::WriterBuilder::new()
                .delimiter(delimiter)
                .from_writer(f);
            w.write_record(t.headers.iter().map(|s| safe(s)))
                .map_err(err)?;
            for row in &t.rows {
                j.check()?;
                w.write_record(row.iter().map(|s| safe(s))).map_err(err)?;
            }
            w.flush()?;
            Ok(())
        }),
        Some("parquet") => write_new(p, |f| {
            j.check()?;
            let schema = Arc::new(Schema::new(
                t.headers
                    .iter()
                    .map(|s| Field::new(s.as_str(), DataType::Utf8, false))
                    .collect::<Vec<_>>(),
            ));
            let arrays: Vec<ArrayRef> = (0..t.headers.len())
                .map(|i| {
                    Arc::new(StringArray::from_iter_values(
                        t.rows.iter().map(|r| r[i].as_str()),
                    )) as ArrayRef
                })
                .collect();
            let batch = RecordBatch::try_new(schema.clone(), arrays).map_err(err)?;
            let mut writer = ArrowWriter::try_new(f, schema, None).map_err(err)?;
            writer.write(&batch).map_err(err)?;
            j.check()?;
            writer.close().map_err(err)?;
            Ok(())
        }),
        _ => Err(Error::input("Output must be .csv, .tsv or .parquet")),
    }
}

fn try_typed_basic_operation(
    operation: &str,
    parameter: &str,
    input: &Path,
    output: &Path,
    job: &Job,
) -> Result<Option<Outcome>> {
    if operation == "stream-typed-join" {
        let report = typed::TypedTable::stream_typed_join_to_output(input, output, parameter, job)?;
        return Ok(Some(Outcome {
            preview: serde_json::to_string_pretty(&report)?,
            written: Some(output.to_path_buf()),
            warnings: vec!["The build side is stored in a private indexed SQLite spool and streamed into bounded Arrow output batches. CSV/TSV inputs are converted to temporary typed Parquet under the shared scratch budget. Outer-join nulls are explicit in Parquet and serialize as empty cells in CSV/TSV. Many-to-many expansion is limited by the configured row and output-byte budgets. SQLite caching, batch limits and output caps are application-managed limits, not an OS sandbox or hard resource quota.".into()],
            ..Outcome::default()
        }));
    }
    if operation == "stream-typed-join-pipeline" {
        let output_kind = output
            .extension()
            .and_then(|extension| extension.to_str())
            .map(str::to_ascii_lowercase);
        let output_delimiter = match output_kind.as_deref() {
            Some("csv") => b',',
            Some("tsv") => b'\t',
            Some("parquet") => b',',
            _ => return Err(Error::input("Choose a new Parquet, CSV or TSV output file")),
        };
        let report = typed::TypedTable::stream_typed_join_pipeline_to_output(
            input,
            output,
            output_delimiter,
            parameter,
            job,
        )?;
        return Ok(Some(Outcome {
            preview: serde_json::to_string_pretty(&report)?,
            written: Some(output.to_path_buf()),
            warnings: vec!["The pipeline streams sources through a disk-backed join, a private typed Parquet intermediate, and the bounded query engine. This avoids retaining complete datasets in process memory, but temporarily materializes the join on disk; join spool, intermediate, grouped spill and final output limits are application-managed and additive, not OS-enforced quotas. CSV/TSV output cannot distinguish null from empty text. Inputs are preserved and existing outputs are never overwritten.".into()],
            ..Outcome::default()
        }));
    }
    if operation == "stream-typed-query" {
        let input_kind = input
            .extension()
            .and_then(|extension| extension.to_str())
            .map(str::to_ascii_lowercase);
        let output_kind = output
            .extension()
            .and_then(|extension| extension.to_str())
            .map(str::to_ascii_lowercase);
        if !matches!(input_kind.as_deref(), Some("csv" | "tsv" | "parquet")) {
            return Err(Error::input(
                "Streaming typed query input must be CSV, TSV or Parquet",
            ));
        }
        if !matches!(output_kind.as_deref(), Some("csv" | "tsv" | "parquet")) {
            return Err(Error::input("Choose a new CSV, TSV or Parquet output file"));
        }
        let output_delimiter = if output_kind.as_deref() == Some("tsv") {
            b'\t'
        } else {
            b','
        };
        let report = match input_kind.as_deref() {
            Some("parquet") => typed::TypedTable::stream_typed_query_to_output(
                input,
                output,
                output_delimiter,
                parameter,
                job,
            )?,
            Some("csv") => typed::TypedTable::stream_delimited_query_to_output(
                input,
                b',',
                output,
                output_delimiter,
                parameter,
                job,
            )?,
            Some("tsv") => typed::TypedTable::stream_delimited_query_to_output(
                input,
                b'\t',
                output,
                output_delimiter,
                parameter,
                job,
            )?,
            _ => unreachable!("input kind validated"),
        };
        return Ok(Some(Outcome {
            preview: serde_json::to_string_pretty(&report)?,
            written: Some(output.to_path_buf()),
            warnings: vec!["Delimited sources are converted through a temporary typed Parquet stage, so processing uses bounded memory and additional temporary disk space. The query supports up to eight typed AND or OR predicates and bounded add/sub/mul/div Float64 expressions; joins, global sorting and unrestricted size are not included. CSV/TSV cannot distinguish nulls from empty strings in exported cells.".into()],
            ..Outcome::default()
        }));
    }
    if operation == "stream-import-parquet" {
        if output.as_os_str().is_empty()
            || !output
                .extension()
                .and_then(|extension| extension.to_str())
                .is_some_and(|extension| extension.eq_ignore_ascii_case("parquet"))
        {
            return Err(Error::input("Choose a new .parquet output file"));
        }
        let delimiter = match input
            .extension()
            .and_then(|extension| extension.to_str())
            .map(str::to_ascii_lowercase)
            .as_deref()
        {
            Some("csv") => b',',
            Some("tsv") => b'\t',
            _ => {
                return Err(Error::input(
                    "Streaming typed import requires CSV or TSV input",
                ))
            }
        };
        let report = typed::TypedTable::stream_import_delimited_to_parquet(
            input, delimiter, output, parameter, job,
        )?;
        return Ok(Some(Outcome {
            preview: serde_json::to_string_pretty(&report)?,
            written: Some(output.to_path_buf()),
            warnings: vec!["CSV/TSV are read twice into bounded typed Arrow batches and written to a new Parquet file. This route preserves the source and refuses overwrite, but is limited to 256 MiB input, 2 million rows, 8 MiB text per batch and 512 MiB output. Other transformations are not thereby out-of-core.".into()],
            ..Outcome::default()
        }));
    }
    if operation == "stream-numeric-summary" {
        if !output.as_os_str().is_empty() {
            return Err(Error::input(
                "Streaming numeric summaries return a report without writing an output file",
            ));
        }
        let input_kind = input
            .extension()
            .and_then(|extension| extension.to_str())
            .map(str::to_ascii_lowercase);
        let report = match input_kind.as_deref() {
            Some("csv") => typed::TypedTable::stream_numeric_summary_delimited_path(
                input, b',', parameter, job,
            )?,
            Some("tsv") => typed::TypedTable::stream_numeric_summary_delimited_path(
                input, b'\t', parameter, job,
            )?,
            Some("parquet") => stream_parquet_numeric_summary(input, parameter, job)?,
            _ => {
                return Err(Error::input(
                    "Streaming summaries require CSV, TSV or Parquet input",
                ));
            }
        };
        return Ok(Some(Outcome {
            preview: serde_json::to_string_pretty(&report)?,
            warnings: vec!["This report streams one numeric column: CSV/TSV use two-pass inference and Parquet uses a projected record-batch reader. Other table operations and formats retain their existing materialized routes; this does not make the workspace generally out-of-core.".into()],
            ..Outcome::default()
        }));
    }
    if operation == "stream-filter-export" {
        let input_kind = input
            .extension()
            .and_then(|extension| extension.to_str())
            .map(str::to_ascii_lowercase);
        let input_delimiter = match input_kind.as_deref() {
            Some("csv") => b',',
            Some("tsv") => b'\t',
            _ => return Err(Error::input("Streaming export requires CSV or TSV input")),
        };
        let output_kind = output
            .extension()
            .and_then(|extension| extension.to_str())
            .map(str::to_ascii_lowercase);
        let output_delimiter = match output_kind.as_deref() {
            Some("csv") => b',',
            Some("tsv") => b'\t',
            _ => {
                return Err(Error::input(
                    "Streaming export requires a new CSV or TSV output",
                ));
            }
        };
        if output.as_os_str().is_empty() {
            return Err(Error::input("Choose a new CSV or TSV output file"));
        }
        let report = typed::TypedTable::stream_filtered_projection_export(
            input,
            input_delimiter,
            output,
            output_delimiter,
            parameter,
            job,
        )?;
        return Ok(Some(Outcome {
            preview: serde_json::to_string_pretty(&report)?,
            written: Some(output.to_path_buf()),
            warnings: vec!["This CSV/TSV route infers types only for predicate columns, then streams the complete input into a new projected file. It is limited to 256 MiB input and output, 8 MiB records and 2 million input rows. Only typed comparison predicates are supported; the source is unchanged and existing destinations are never overwritten.".into()],
            ..Outcome::default()
        }));
    }
    if !matches!(
        operation,
        "filter"
            | "filter-not-equal"
            | "filter-number-greater"
            | "filter-number-greater-equal"
            | "filter-number-less"
            | "filter-number-less-equal"
            | "filter-number-between"
            | "filter-contains"
            | "filter-not-contains"
            | "filter-contains-insensitive"
            | "filter-starts-with"
            | "filter-ends-with"
            | "normalize-text"
            | "replace-literal"
            | "derive-string-column"
            | "derive-boolean-column"
            | "filter-expression"
            | "deduplicate"
            | "drop-duplicates-by-columns"
            | "sort"
            | "select-columns"
            | "rename-column"
            | "rename-columns"
            | "drop-columns"
            | "add-index-column"
            | "add-constant-column"
            | "drop-missing"
            | "drop-rows-any-missing"
            | "fill-missing"
            | "fill-forward"
            | "fill-backward"
            | "head-rows"
            | "tail-rows"
            | "reverse-rows"
            | "group-sum"
            | "group-mean"
            | "group-summary"
            | "inner-join"
            | "left-join"
            | "right-join"
            | "full-join"
    ) {
        return Ok(None);
    }
    let input_kind = input
        .extension()
        .and_then(|extension| extension.to_str())
        .map(str::to_ascii_lowercase);
    if !matches!(
        input_kind.as_deref(),
        Some("csv" | "tsv" | "xlsx" | "parquet")
    ) {
        return Ok(None);
    }
    let output_kind = output
        .extension()
        .and_then(|extension| extension.to_str())
        .map(str::to_ascii_lowercase);
    if !output.as_os_str().is_empty()
        && !matches!(output_kind.as_deref(), Some("csv" | "tsv" | "parquet"))
    {
        return Ok(None);
    }
    let join_request = if matches!(
        operation,
        "inner-join" | "left-join" | "right-join" | "full-join"
    ) {
        if parameter.len() > 32 * 1024 {
            return Err(Error::new(
                ErrorKind::Limit,
                "Join settings exceed the byte limit",
            ));
        }
        Some(serde_json::from_str::<join::JoinRequest>(parameter)?)
    } else {
        None
    };
    let summary_request = if operation == "group-summary" {
        let (group, value) = parameter
            .split_once(',')
            .ok_or_else(|| Error::input("Expected group-column,value-column"))?;
        Some((group, value))
    } else {
        None
    };
    let step = if join_request.is_none() && summary_request.is_none() {
        let Some(step) = request_step(operation, parameter)? else {
            return Ok(None);
        };
        Some(step)
    } else {
        None
    };
    let stream_summary =
        summary_request.is_some() && matches!(input_kind.as_deref(), Some("csv" | "tsv"));
    let mut table = if stream_summary {
        let (group, value) = summary_request.expect("streamed summary has a parsed column pair");
        typed::TypedTable::group_summary_delimited_path(
            input,
            if input_kind.as_deref() == Some("tsv") {
                b'\t'
            } else {
                b','
            },
            group,
            value,
            job,
        )?
    } else {
        typed::TypedTable::from_path(input, None, typed::SchemaRequest::default(), job)?
    };
    if let Some(options) = join_request {
        let right = typed::TypedTable::from_path(
            &options.right_path,
            None,
            typed::SchemaRequest::default(),
            job,
        )?;
        let kind = match operation {
            "left-join" => join::Kind::Left,
            "right-join" => join::Kind::Right,
            "full-join" => join::Kind::Full,
            _ => join::Kind::Inner,
        };
        table = table.join(right, &options.left_key, &options.right_key, kind, job)?;
    } else if let Some((group, value)) = summary_request {
        if !stream_summary {
            table = table.group_summary(group, value, job)?;
        }
    } else {
        match step.expect("non-join operations have a parsed typed step") {
            Step::Filter { column, value } => table.filter_equal(&column, &value, job)?,
            Step::FilterContains { column, value } => {
                table.filter_text(&column, &value, typed::TextMatch::Contains, job)?
            }
            Step::FilterNotContains { column, value } => {
                table.filter_text(&column, &value, typed::TextMatch::NotContains, job)?
            }
            Step::FilterContainsInsensitive { column, value } => {
                table.filter_text(&column, &value, typed::TextMatch::ContainsInsensitive, job)?
            }
            Step::FilterStartsWith { column, value } => {
                table.filter_text(&column, &value, typed::TextMatch::StartsWith, job)?
            }
            Step::FilterEndsWith { column, value } => {
                table.filter_text(&column, &value, typed::TextMatch::EndsWith, job)?
            }
            Step::NormalizeText { column, mode } => {
                if !table.supports_text_transform(&column)? {
                    return Ok(None);
                }
                table.normalize_text_column(&column, &mode, job)?;
            }
            Step::ReplaceLiteral {
                column,
                find,
                replace,
            } => {
                if !table.supports_text_transform(&column)? {
                    return Ok(None);
                }
                table.replace_literal_text(&column, &find, &replace, job)?;
            }
            Step::DeriveStringColumn {
                name,
                expression,
                label,
                unit,
            } => table.derive_string_column(
                name,
                &expression,
                typed::ColumnMetadata { label, unit },
                job,
            )?,
            Step::DeriveBooleanColumn {
                name,
                expression,
                label,
                unit,
            } => table.derive_boolean_column(
                name,
                &expression,
                typed::ColumnMetadata { label, unit },
                job,
            )?,
            Step::FilterExpression { expression } => table.filter_expression(&expression, job)?,
            Step::Deduplicate {} => table.deduplicate_rows(None, job)?,
            Step::DropDuplicatesByColumns { columns } => {
                table.deduplicate_rows(Some(&columns), job)?
            }
            Step::FilterNotEqual { column, value } => {
                table.filter_compare(&column, typed::TypedComparison::Ne, &value, job)?
            }
            Step::FilterNumberGreater { column, value } => {
                table.filter_number(&column, typed::TypedComparison::Gt, value, job)?
            }
            Step::FilterNumberGreaterEqual { column, value } => {
                table.filter_number(&column, typed::TypedComparison::Gte, value, job)?
            }
            Step::FilterNumberLess { column, value } => {
                table.filter_number(&column, typed::TypedComparison::Lt, value, job)?
            }
            Step::FilterNumberLessEqual { column, value } => {
                table.filter_number(&column, typed::TypedComparison::Lte, value, job)?
            }
            Step::FilterNumberBetween {
                column,
                lower,
                upper,
            } => {
                if lower > upper {
                    return Err(Error::input("Lower bound must not exceed upper bound"));
                }
                table.filter_number(&column, typed::TypedComparison::Gte, lower, job)?;
                table.filter_number(&column, typed::TypedComparison::Lte, upper, job)?;
            }
            Step::Sort { column } => table.sort_by(&column, job)?,
            Step::SelectColumns { columns } => table.select_columns(&columns, job)?,
            Step::RenameColumn { column, name } => table.rename_column(&column, name)?,
            Step::RenameColumns { mapping } => table.rename_columns(&mapping)?,
            Step::DropColumns { columns } => table.drop_columns(&columns, job)?,
            Step::AddIndexColumn { name, start } => table.add_index_column(name, start, job)?,
            Step::AddConstantColumn {
                name,
                value,
                value_type,
            } => table.add_constant_column(name, &value, value_type, job)?,
            Step::DropMissing { column } => table.drop_missing(&column, job)?,
            Step::FillMissing { column, value } => table.fill_missing(&column, &value, job)?,
            Step::FillForward { column } => table.fill_direction(&column, true, job)?,
            Step::FillBackward { column } => table.fill_direction(&column, false, job)?,
            Step::DropRowsAnyMissing {} => table.drop_rows_any_missing(job)?,
            Step::HeadRows { rows } => table.head_rows(rows, job)?,
            Step::TailRows { rows } => table.tail_rows(rows, job)?,
            Step::ReverseRows {} => table.reverse_rows(job)?,
            Step::GroupSum {
                group_column,
                value_column,
            } => table.group_numeric_operation(&group_column, &value_column, false, job)?,
            Step::GroupMean {
                group_column,
                value_column,
            } => table.group_numeric_operation(&group_column, &value_column, true, job)?,
            _ => return Ok(None),
        }
    }
    let mut written = None;
    if let Some(kind) = output_kind.as_deref() {
        match kind {
            "parquet" => table.write_parquet(output, job)?,
            "csv" => table.write_delimited(output, b',', job)?,
            "tsv" => table.write_delimited(output, b'\t', job)?,
            _ => unreachable!("output extension was validated"),
        }
        written = Some(output.to_path_buf());
    }
    let preview = serde_json::to_string_pretty(&table.preview_report())?;
    Ok(Some(Outcome {
        preview: preview.chars().take(24000).collect(),
        written,
        warnings: vec!["Applied the operation to typed columns. String and categorical text transforms preserve their type, nulls and metadata; text transforms on non-text columns retain the legacy string behavior. CSV/TSV cells are decoded directly; XLSX uses native worksheet cell types from the first sheet, preserving explicit empty text separately from blank cells. Whitespace-only values are null. Delimited output preserves original cell spellings where possible, including leading zeroes and whitespace-only tokens on retained rows. True nulls serialize as empty fields; reimport cannot distinguish an empty string from null. Parquet retains that distinction. Source inputs remain unchanged. Parquet input uses the supported-scalar decoder before type inference, so original dictionary and field metadata are not restored.".into()],
        ..Outcome::default()
    }))
}

fn try_typed_numeric_statistic(
    operation: &str,
    parameter: &str,
    input: &Path,
    output: &Path,
    job: &Job,
) -> Result<Option<Outcome>> {
    if !matches!(
        operation,
        "quantiles"
            | "standard-error"
            | "mean-ci"
            | "bootstrap-mean-ci"
            | "bootstrap-median-ci"
            | "adjust-bonferroni"
            | "adjust-holm"
            | "adjust-benjamini-hochberg"
            | "welch-t-test"
            | "one-way-anova"
            | "paired-t-test"
            | "spearman"
            | "correlation-interval"
    ) {
        return Ok(None);
    }
    let input_kind = input
        .extension()
        .and_then(|extension| extension.to_str())
        .map(str::to_ascii_lowercase);
    if !matches!(
        input_kind.as_deref(),
        Some("csv" | "tsv" | "xlsx" | "parquet")
    ) {
        return Ok(None);
    }
    if !output.as_os_str().is_empty()
        && !output
            .extension()
            .and_then(|extension| extension.to_str())
            .is_some_and(|extension| extension.eq_ignore_ascii_case("json"))
    {
        return Err(Error::input("Statistical reports require a .json output"));
    }
    let table = typed::TypedTable::from_path(input, None, typed::SchemaRequest::default(), job)?;
    let report = match operation {
        "quantiles"
        | "standard-error"
        | "mean-ci"
        | "bootstrap-mean-ci"
        | "bootstrap-median-ci"
        | "adjust-bonferroni"
        | "adjust-holm"
        | "adjust-benjamini-hochberg" => {
            let values = table.numeric_values(parameter, job)?;
            match operation {
                "quantiles" => statistics::quantiles(&values),
                "standard-error" => statistics::standard_error(&values),
                "mean-ci" => statistics::mean_confidence_interval(&values),
                "bootstrap-mean-ci" => statistics::bootstrap_mean_interval(&values, job),
                "adjust-bonferroni" => statistics::adjust_p_values(&values, "bonferroni"),
                "adjust-holm" => statistics::adjust_p_values(&values, "holm"),
                "adjust-benjamini-hochberg" => {
                    statistics::adjust_p_values(&values, "benjamini-hochberg")
                }
                _ => statistics::bootstrap_median_interval(&values, job),
            }
        }
        "welch-t-test" | "one-way-anova" => {
            let (group, value) = parameter
                .split_once(',')
                .ok_or_else(|| Error::input("Expected group-column,value-column"))?;
            let groups = table.grouped_numeric_values(group, value, job)?;
            if operation == "welch-t-test" {
                if groups.len() != 2 {
                    return Err(Error::input(
                        "Welch test requires exactly two nonblank groups",
                    ));
                }
                statistics::welch_t_test(&groups[0].values, &groups[1].values)
            } else {
                statistics::one_way_anova(&groups)
            }
        }
        "paired-t-test" | "spearman" => {
            let (left, right) = parameter
                .split_once(',')
                .ok_or_else(|| Error::input("Expected x-column,y-column"))?;
            let (left, right) = table.numeric_pairs(left, right, job)?;
            if operation == "paired-t-test" {
                statistics::paired_t_test(&left, &right)
            } else {
                statistics::spearman(&left, &right)
            }
        }
        "correlation-interval" => {
            let (left, right) = parameter
                .split_once(',')
                .ok_or_else(|| Error::input("Expected x-column,y-column"))?;
            let (left, right) = table.numeric_pairs(left, right, job)?;
            let moments = pair_moments_from_values(&left, &right, job)?;
            statistics::pearson_interval(moments.pearson_r()?, moments.n)
        }
        _ => unreachable!("supported typed statistic"),
    }?;
    let text = serde_json::to_string_pretty(&report)?;
    let written = if output.as_os_str().is_empty() {
        None
    } else {
        job.check()?;
        write_bytes(output, text.as_bytes())?;
        Some(output.to_path_buf())
    };
    Ok(Some(Outcome {
        preview: text,
        written,
        warnings: vec!["Statistical inputs are read from inferred typed numeric columns; null values are excluded, and paired tests retain row alignment before excluding incomplete pairs. Integer values outside the exact f64 range are rejected to prevent silent precision loss. The source data is unchanged.".into()],
        ..Outcome::default()
    }))
}

pub fn handle(r: Request, j: Job) -> Result<Outcome> {
    if r.operation == "configure-scientific-figure" {
        return Err(Error::input(
            "Scientific figure configuration is available from the native GUI workbench",
        ));
    }
    if matches!(
        r.operation.as_str(),
        "open-typed-parquet-editor" | "open-streaming-pipeline-editor"
    ) {
        return Err(Error::input(
            "Editor workspaces are available from the native Data Studio workbench",
        ));
    }
    let project = if r.operation == "run-project" {
        Some(Project::open(Path::new(&r.parameter))?)
    } else {
        None
    };
    let sheet = match &project {
        Some(project) => project.worksheet.as_deref(),
        None => (matches!(r.operation.as_str(), "preview" | "export") && !r.parameter.is_empty())
            .then_some(r.parameter.as_str()),
    };
    if project.is_some()
        && sheet.is_some()
        && !r
            .input
            .extension()
            .and_then(|ext| ext.to_str())
            .is_some_and(|ext| ext.eq_ignore_ascii_case("xlsx"))
    {
        return Err(Error::input(
            "Project worksheet selection requires XLSX input",
        ));
    }
    if let Some(outcome) =
        try_typed_numeric_statistic(&r.operation, &r.parameter, &r.input, &r.output, &j)?
    {
        return Ok(outcome);
    }
    if let Some(outcome) =
        try_typed_basic_operation(&r.operation, &r.parameter, &r.input, &r.output, &j)?
    {
        return Ok(outcome);
    }
    if r.operation == "inspect-table" {
        if !r.output.as_os_str().is_empty() {
            return Err(Error::input(
                "Inspect typed table does not write an output file",
            ));
        }
        if r.parameter.len() <= 16 * 1024 * 1024
            && serde_json::from_str::<serde_json::Value>(&r.parameter)
                .ok()
                .is_some_and(|value| value.get("editor_query").is_some())
        {
            let editor_query = serde_json::from_str::<serde_json::Value>(&r.parameter)?
                .get("editor_query")
                .cloned()
                .ok_or_else(|| Error::input("Native editor query payload is missing"))?;
            let request = typed::WorkspaceEditorQueryRequest::from_json(&serde_json::to_string(
                &editor_query,
            )?)?;
            if request.query.worksheet.is_some()
                || !r
                    .input
                    .extension()
                    .and_then(|extension| extension.to_str())
                    .is_some_and(|extension| extension.eq_ignore_ascii_case("parquet"))
            {
                return Err(Error::input(
                    "Pending editor overlays are supported only for Parquet editor projects",
                ));
            }
            let mut table =
                typed::TypedTable::from_path(&r.input, None, typed::SchemaRequest::default(), &j)?;
            let report = table.workspace_editor_query_report(request, &j)?;
            return Ok(Outcome {
                preview: serde_json::to_string(&report)?,
                warnings: vec!["Filtered and sorted editor views incorporate pending typed edits, inserted and removed rows, and added-column defaults before paging while retaining stable source identities. This route uses bounded in-memory Parquet query processing subject to typed-table cell limits; it is not out-of-core editing. The source remains unchanged.".into()],
                ..Outcome::default()
            });
        }
        let is_xlsx = r
            .input
            .extension()
            .and_then(|extension| extension.to_str())
            .is_some_and(|extension| extension.eq_ignore_ascii_case("xlsx"));
        let legacy_worksheet = if is_xlsx
            && !r.parameter.trim().is_empty()
            && !r.parameter.trim_start().starts_with('{')
        {
            Some(r.parameter.as_str())
        } else {
            None
        };
        let query = if legacy_worksheet.is_some() {
            typed::WorkspaceQuery::default()
        } else {
            typed::WorkspaceQuery::from_json(&r.parameter)?
        };
        if query.worksheet.is_some() && !is_xlsx {
            return Err(Error::input(
                "Table worksheet selection requires XLSX input",
            ));
        }
        let sheet = query.worksheet.as_deref().or(legacy_worksheet);
        let input_kind = r
            .input
            .extension()
            .and_then(|extension| extension.to_str())
            .map(str::to_ascii_lowercase);
        if sheet.is_none() {
            if let Some(delimiter) = match input_kind.as_deref() {
                Some("csv") => Some(b','),
                Some("tsv") => Some(b'\t'),
                _ => None,
            } {
                let report = typed::TypedTable::workspace_delimited_query_report(
                    &r.input,
                    delimiter,
                    typed::SchemaRequest::default(),
                    query,
                    &j,
                )?;
                return Ok(Outcome {
                    preview: serde_json::to_string(&report)?,
                    warnings: vec!["CSV/TSV table queries infer schema, apply filters to the complete accepted dataset, and apply dataset-wide sorting before pagination while retaining only the requested page. Sorting uses stable typed external runs with an 8 MiB chunk and a 1 GiB private spool limit; input remains bounded to 256 MiB and this does not make other transformations out-of-core. Header sort and search apply only to the displayed page. The source is unchanged.".into()],
                    ..Outcome::default()
                });
            }
        }
        let is_parquet = r
            .input
            .extension()
            .and_then(|extension| extension.to_str())
            .is_some_and(|extension| extension.eq_ignore_ascii_case("parquet"));
        if is_parquet
            && sheet.is_none()
            && query.filters.is_empty()
            && query.sort.is_none()
            && query.sort_keys.is_empty()
        {
            let report = typed::TypedTable::workspace_parquet_page_report(
                &r.input,
                query.offset,
                query.limit.unwrap_or(100),
                &j,
            )?;
            return Ok(Outcome {
                preview: serde_json::to_string(&report)?,
                warnings: vec!["Parquet page inspection reads record batches and retains only the requested page. Rows have stable source ordinals when no filter or sort is requested. This is page inspection, not an out-of-core transformation engine; the source is unchanged.".into()],
                ..Outcome::default()
            });
        }
        let mut typed =
            typed::TypedTable::from_path(&r.input, sheet, typed::SchemaRequest::default(), &j)?;
        let report =
            serde_json::to_string(&typed.workspace_query_report_with_source_rows(query, &j)?)?;
        return Ok(Outcome {
            preview: report,
            warnings: vec!["Typed filters and sorting run over the complete accepted dataset before page selection. Re-run with a different offset to navigate. Header sorting and table search apply only to the returned page. Inspection is in-memory and remains subject to input and cell limits; the source is unchanged.".into()],
            ..Outcome::default()
        });
    }
    if r.operation == "inspect-schema" {
        let schema_request = typed::SchemaRequest::from_json(&r.parameter)?;
        let typed = typed::TypedTable::from_path(&r.input, sheet, schema_request, &j)?;
        let report = serde_json::to_string_pretty(&typed.schema_report())?;
        let mut written = None;
        if !r.output.as_os_str().is_empty() {
            if !r
                .output
                .extension()
                .and_then(|extension| extension.to_str())
                .is_some_and(|extension| extension.eq_ignore_ascii_case("json"))
            {
                return Err(Error::input("Schema reports require a .json output"));
            }
            j.check()?;
            write_bytes(&r.output, report.as_bytes())?;
            written = Some(r.output);
        }
        return Ok(Outcome {
            preview: report,
            written,
            warnings: vec!["Delimited CSV/TSV inputs are parsed directly into typed columns. Other supported formats use the existing decoder before typed conversion. Whitespace-only cells are null; other text is preserved, and the source remains unchanged.".into()],
            ..Outcome::default()
        });
    }
    if r.operation == "export-typed-parquet" {
        if !r
            .output
            .extension()
            .and_then(|ext| ext.to_str())
            .is_some_and(|ext| ext.eq_ignore_ascii_case("parquet"))
        {
            return Err(Error::input("Typed data requires a new .parquet output"));
        }
        let schema_request = typed::SchemaRequest::from_json(&r.parameter)?;
        let table = typed::TypedTable::from_path(&r.input, sheet, schema_request, &j)?;
        table.write_parquet(&r.output, &j)?;
        let report = serde_json::to_string_pretty(&table.schema_report())?;
        return Ok(Outcome {
            preview: report,
            written: Some(r.output),
            warnings: vec!["Parquet columns carry inferred or explicitly validated Arrow types. Offset-aware datetimes normalize to UTC; columns that mix aware and naive timestamps are rejected. Labels and units are stored as field metadata. The source remains unchanged.".into()],
            ..Outcome::default()
        });
    }
    if r.operation == "run-project" {
        if let Some(schema_request) = project.as_ref().and_then(Project::typed_schema_request) {
            if !r.output.as_os_str().is_empty()
                && !r
                    .output
                    .extension()
                    .and_then(|extension| extension.to_str())
                    .is_some_and(|extension| extension.eq_ignore_ascii_case("parquet"))
            {
                return Err(Error::input(
                    "Typed project results require a new .parquet output",
                ));
            }
            let typed = typed::TypedTable::from_path(&r.input, sheet, schema_request, &j)?;
            let (typed, steps) = project
                .expect("a typed schema is read from a project")
                .run_typed(typed, &j)?;
            let mut written = None;
            if !r.output.as_os_str().is_empty() {
                typed.write_parquet(&r.output, &j)?;
                written = Some(r.output);
            }
            let preview = serde_json::to_string_pretty(&typed.preview_report())?;
            return Ok(Outcome {
                preview: preview.chars().take(24000).collect(),
                written,
                warnings: vec![format!(
                    "Applied {steps} typed project steps. Filters and sorts use declared or inferred types; nulls sort last. Numeric expressions create finite float64 columns, propagate nulls, reject non-finite results and require exact conversion of integer inputs. Boolean expressions compose null-aware logical operators, numeric and typed-column comparisons, null checks and bounded text matching; null predicates propagate and filters retain only true rows. String expressions compose bounded literals, text columns, concatenation, coalescing, trimming, Unicode case changes, whitespace collapse and literal replacement; concatenation propagates nulls and coalesce skips nulls. Typed group-sum/group-mean preserve key type and metadata, group null keys together, omit null values and return null for all-missing groups. Missing-value fills parse replacements against the existing column type and preserve source spellings in previews. Typed pipelines support filter, filter-compare, filter-expression, derive-boolean-column, normalize-text, replace-literal, derive-string-column, derive-numeric-column, rename-column, typed-inner-join, group-sum, group-mean, sort, select-columns, drop-missing, fill-missing, fill-forward, fill-backward, drop-rows-any-missing, head-rows, tail-rows and reverse-rows. Joins require matching key types and null keys do not match. The original source is unchanged. Parquet output retains Arrow types, nulls, categorical dictionaries, labels and units."
                )],
                ..Outcome::default()
            });
        }
    }
    let mut t = load(&r.input, sheet, &j)?;
    let mut written = None;
    let mut warnings = vec!["Transformation operations still use text cells: XLSX formatting, formulas, types and additional sheets are not preserved. Delimited-text export prefixes formula-like cells; Parquet import casts supported flat uncompressed scalar columns to text and represents nulls as blanks.".into()];
    let preview = match r.operation.as_str() {
        "counts" => value_counts(&t, column(&t, &r.parameter)?, &j)?,
        "summary" => summary(&t, column(&t, &r.parameter)?, &j)?,
        "quantiles"
        | "standard-error"
        | "mean-ci"
        | "bootstrap-mean-ci"
        | "bootstrap-median-ci"
        | "adjust-bonferroni"
        | "adjust-holm"
        | "adjust-benjamini-hochberg"
        | "welch-t-test"
        | "paired-t-test"
        | "one-way-anova"
        | "spearman"
        | "correlation-interval" => {
            let report = statistical_report(&r.operation, &t, &r.parameter, &j)?;
            let text = serde_json::to_string_pretty(&report)?;
            if !r.output.as_os_str().is_empty() {
                if r.output
                    .extension()
                    .and_then(|extension| extension.to_str())
                    != Some("json")
                {
                    return Err(Error::input("Statistical reports require a .json output"));
                }
                j.check()?;
                write_bytes(&r.output, text.as_bytes())?;
                written = Some(r.output);
            }
            text
        }
        "correlation" => {
            let (x, y) = column_pair(&t, &r.parameter)?;
            correlation(&t, x, y, &j)?
        }
        "linear-regression" => {
            let (x, y) = column_pair(&t, &r.parameter)?;
            linear_regression(&t, x, y, &j)?
        }
        "colored-scatter" => {
            if !r.parameter.trim_start().starts_with('{') {
                return Err(Error::input(
                    "Scientific scalar-color scatter requires JSON parameters",
                ));
            }
            let request: ColoredScatterParameters =
                serde_json::from_str(&r.parameter).map_err(|error| {
                    Error::input(format!("Invalid scalar-color figure JSON: {error}"))
                })?;
            let count = export_colored_scatter_figure(&t, &request, &r.output, &j)?;
            written = Some(r.output);
            format!(
                "{count} complete cases plotted using the {} scientific palette",
                request.palette.as_deref().unwrap_or("viridis")
            )
        }
        "error-bar-chart" => {
            if !r.parameter.trim_start().starts_with('{') {
                return Err(Error::input("Error-bar chart requires JSON parameters"));
            }
            if !matches!(
                r.output
                    .extension()
                    .and_then(|extension| extension.to_str()),
                Some("svg" | "pdf")
            ) {
                return Err(Error::input("Expected .svg or .pdf"));
            }
            let request: ErrorBarFigureParameters = serde_json::from_str(&r.parameter)
                .map_err(|error| Error::input(format!("Invalid error-bar figure JSON: {error}")))?;
            let count = export_error_bar_figure(&t, &request, &r.output, &j)?;
            written = Some(r.output);
            format!("{count} estimate and uncertainty intervals plotted; incomplete rows skipped")
        }
        "scatter" | "line-chart" => {
            let request = if r.parameter.trim_start().starts_with('{') {
                Some(
                    serde_json::from_str::<FigureParameters>(&r.parameter).map_err(|error| {
                        Error::input(format!("Invalid figure parameter JSON: {error}"))
                    })?,
                )
            } else {
                None
            };
            let output_ext = r
                .output
                .extension()
                .and_then(|extension| extension.to_str());
            if let Some(request) = request.as_ref().filter(|request| request.series.is_some()) {
                if !matches!(output_ext, Some("svg" | "pdf")) {
                    return Err(Error::input("Expected .svg or .pdf"));
                }
                let count = export_multi_series_figure(&t, request, &r.operation, &r.output, &j)?;
                written = Some(r.output);
                format!("{count} complete series cases plotted; missing pairs excluded")
            } else {
                let (a, b, title, x_axis, y_axis) = figure_request(&t, &r.parameter, &r.operation)?;
                if !matches!(output_ext, Some("svg" | "pdf")) {
                    return Err(Error::input("Expected .svg or .pdf"));
                }
                let mut points = vec![];
                for row in &t.rows {
                    j.check()?;
                    if row[a].trim().is_empty() || row[b].trim().is_empty() {
                        continue;
                    }
                    if points.len() >= 10000 {
                        return Err(Error::input("Figure point limit"));
                    }
                    points.push((
                        row[a].trim().parse().map_err(err)?,
                        row[b].trim().parse().map_err(err)?,
                    ));
                }
                let labels = localwright_core::figure::FigureLabels {
                    title: &title,
                    x_axis: &x_axis,
                    y_axis: &y_axis,
                };
                let configured_axes = request
                    .as_ref()
                    .is_some_and(FigureParameters::configured_axes);
                let config = request.as_ref().map_or_else(
                    localwright_core::figure::FigureConfig::default,
                    FigureParameters::figure_config,
                );
                let configured_series = [localwright_core::figure::FigureSeries::new(
                    "Data",
                    &points,
                    localwright_core::figure::SeriesStyle::MONOCHROME,
                )];
                if output_ext == Some("pdf") {
                    let dimensions = figure_dimensions(request.as_ref());
                    let pdf = if r.operation == "line-chart" {
                        if configured_axes {
                            localwright_core::figure::line_series_pdf_configured(
                                &configured_series,
                                dimensions,
                                labels,
                                config,
                            )?
                        } else {
                            localwright_core::figure::line_pdf(
                                &points,
                                dimensions,
                                localwright_core::figure::SeriesStyle::MONOCHROME,
                                labels,
                            )?
                        }
                    } else {
                        if configured_axes {
                            localwright_core::figure::scatter_series_pdf_configured(
                                &configured_series,
                                dimensions,
                                labels,
                                config,
                            )?
                        } else {
                            localwright_core::figure::scatter_pdf(
                                &points,
                                dimensions,
                                localwright_core::figure::SeriesStyle::MONOCHROME,
                                labels,
                            )?
                        }
                    };
                    write_bytes(&r.output, &pdf)?;
                } else if r.operation == "line-chart" {
                    if configured_axes {
                        let svg = localwright_core::figure::line_series_svg_configured(
                            &configured_series,
                            1000,
                            640,
                            labels,
                            config,
                        )?;
                        write_bytes(&r.output, svg.as_bytes())?;
                    } else {
                        localwright_core::figure::export_line_svg_labeled(
                            &r.output,
                            &points,
                            800,
                            600,
                            localwright_core::figure::SeriesStyle::MONOCHROME,
                            labels,
                        )?;
                    }
                } else {
                    if configured_axes {
                        let svg = localwright_core::figure::scatter_series_svg_configured(
                            &configured_series,
                            1000,
                            640,
                            labels,
                            config,
                        )?;
                        write_bytes(&r.output, svg.as_bytes())?;
                    } else {
                        localwright_core::figure::export_scatter_svg_labeled(
                            &r.output,
                            &points,
                            800,
                            600,
                            localwright_core::figure::SeriesStyle::MONOCHROME,
                            labels,
                        )?;
                    }
                }
                written = Some(r.output);
                format!(
                    "{} complete cases plotted; missing pairs excluded",
                    points.len()
                )
            }
        }
        "preview"
        | "filter"
        | "export"
        | "select-columns"
        | "sort"
        | "deduplicate"
        | "mask-column"
        | "run-project"
        | "inner-join"
        | "left-join"
        | "right-join"
        | "full-join"
        | "group-summary"
        | "select-sql"
        | "drop-missing"
        | "fill-missing"
        | "rename-column"
        | "recode-values"
        | "convert-number"
        | "convert-integer"
        | "convert-boolean"
        | "split-column"
        | "merge-columns"
        | "pivot"
        | "unpivot"
        | "group-sum"
        | "group-mean"
        | "filter-contains"
        | "filter-not-contains"
        | "head-rows"
        | "tail-rows"
        | "drop-duplicates-by-columns"
        | "add-index-column"
        | "add-constant-column"
        | "normalize-text"
        | "rename-columns"
        | "drop-columns"
        | "filter-not-equal"
        | "filter-contains-insensitive"
        | "filter-starts-with"
        | "filter-ends-with"
        | "filter-number-greater"
        | "filter-number-greater-equal"
        | "filter-number-less"
        | "filter-number-less-equal"
        | "filter-number-between"
        | "add-numeric-columns"
        | "subtract-numeric-columns"
        | "multiply-numeric-columns"
        | "divide-numeric-columns"
        | "percent-change-column"
        | "absolute-value-column"
        | "square-root-column"
        | "log10-column"
        | "round-numeric-column"
        | "clip-numeric-column"
        | "replace-literal"
        | "drop-rows-any-missing"
        | "fill-forward"
        | "fill-backward"
        | "drop-empty-columns"
        | "reverse-rows" => {
            if let Some(project) = project {
                let (result, steps, masked) = project.run(t, &j)?;
                t = result;
                warnings.push(format!("Applied {steps} declarative project steps."));
                if masked {
                    warnings.push(MASK_WARNING.into());
                }
            } else if r.operation == "select-sql" {
                t = sql::query(t, &r.parameter, &j)?;
                warnings.push("The local SQLite input table contains text. Use explicit casts for numeric work. NULL results become blank cells.".into());
            } else if r.operation == "group-summary" {
                let (group, value) = column_pair(&t, &r.parameter)?;
                t = grouped_summary(&t, group, value, &j)?;
                warnings.push("Group labels are exact text, including blanks. Blank numeric cells are excluded, undefined statistics are blank, and sample SD uses n-1.".into());
            } else if matches!(
                r.operation.as_str(),
                "inner-join" | "left-join" | "right-join" | "full-join"
            ) {
                let (kind, warning) = match r.operation.as_str() {
                    "left-join" => (
                        join::Kind::Left,
                        "Left join uses exact text keys. Blank keys do not match; unmatched left rows are preserved with blank right columns. Duplicate matches produce every matching pair.",
                    ),
                    "right-join" => (
                        join::Kind::Right,
                        "Right join uses exact text keys. Blank keys do not match; unmatched right rows are preserved with blank left columns. Results follow right input order, with duplicate left matches in left input order.",
                    ),
                    "full-join" => (
                        join::Kind::Full,
                        "Full outer join uses exact text keys. Blank keys do not match; unmatched rows from both tables are preserved with blank columns on the missing side.",
                    ),
                    _ => (
                        join::Kind::Inner,
                        "Inner join uses exact text keys. Blank and unmatched keys are excluded. Matching duplicate keys produce every matching pair.",
                    ),
                };
                t = join::run(t, &r.parameter, kind, &j)?;
                warnings.push(warning.into());
            } else if let Some(step) = request_step(&r.operation, &r.parameter)? {
                if matches!(step, Step::MaskColumn { .. }) {
                    warnings.push(MASK_WARNING.into());
                }
                t = apply_step(t, step, &j)?;
            }
            if r.operation == "export"
                || (r.operation != "preview" && !r.output.as_os_str().is_empty())
            {
                j.check()?;
                export(&t, &r.output, &j)?;
                written = Some(r.output);
            }
            let s = serde_json::to_string_pretty(
                &serde_json::json!({"rows":t.rows.len(),"headers":t.headers,"preview":t.rows.iter().take(30).collect::<Vec<_>>() }),
            )?;
            s.chars().take(24000).collect()
        }
        _ => return Err(Error::input("Unknown operation")),
    };
    Ok(Outcome {
        preview,
        written,
        warnings,
        ..Outcome::default()
    })
}
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn figure_configuration_is_listed_and_rejected_by_headless_handler() {
        assert!(OPERATIONS
            .iter()
            .any(|operation| operation.id == "configure-scientific-figure"));
        let error = handle(
            Request {
                operation: "configure-scientific-figure".into(),
                ..Request::default()
            },
            Job::new(),
        )
        .unwrap_err();
        assert!(error.message.contains("native GUI workbench"));
    }

    #[test]
    fn standalone_inner_join_uses_typed_keys_and_writes_typed_parquet() {
        let directory = tempfile::tempdir().unwrap();
        let left = directory.path().join("left.csv");
        let right = directory.path().join("right.csv");
        let output = directory.path().join("joined.parquet");
        std::fs::write(&left, "id,amount\n02,10\n1,20\n,30\n").unwrap();
        std::fs::write(&right, "key,label\n2,A\n1,B\n,missing\n").unwrap();
        let parameter = serde_json::json!({
            "right_path": right,
            "left_key": "id",
            "right_key": "key"
        })
        .to_string();
        let result = handle(
            Request {
                operation: "inner-join".into(),
                input: left.clone(),
                output: output.clone(),
                parameter,
                ..Request::default()
            },
            Job::new(),
        )
        .unwrap();
        assert!(result.preview.contains("\"rows\": 2"));
        assert_eq!(
            std::fs::read_to_string(&left).unwrap(),
            "id,amount\n02,10\n1,20\n,30\n"
        );

        let reader = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(
            localwright_core::read_bounded(&output, 16 * 1024 * 1024).unwrap(),
        ))
        .unwrap();
        assert_eq!(reader.schema().field(0).data_type(), &DataType::Int64);
        assert_eq!(reader.schema().field(2).name(), "right.label");
        let batch = reader.build().unwrap().next().unwrap().unwrap();
        let ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<arrow_array::Int64Array>()
            .unwrap();
        assert_eq!(ids.values(), &[2, 1]);
        let labels = batch
            .column(2)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(labels.value(0), "A");
        assert_eq!(labels.value(1), "B");
    }

    #[test]
    fn standalone_outer_joins_preserve_types_null_keys_and_unmatched_rows() {
        let directory = tempfile::tempdir().unwrap();
        let left = directory.path().join("left.csv");
        let right = directory.path().join("right.csv");
        std::fs::write(&left, "id,value\n1,A\n2,B\n2,C\n,\n").unwrap();
        std::fs::write(&right, "key,extra\n2,X\n3,Y\n,Z\n").unwrap();

        for (operation, expected_rows) in [("left-join", 4), ("right-join", 4), ("full-join", 6)] {
            let output = directory.path().join(format!("{operation}.parquet"));
            let parameter = serde_json::json!({
                "right_path": right,
                "left_key": "id",
                "right_key": "key"
            })
            .to_string();
            let outcome = handle(
                Request {
                    operation: operation.into(),
                    input: left.clone(),
                    output: output.clone(),
                    parameter,
                    ..Request::default()
                },
                Job::new(),
            )
            .unwrap();
            let report: serde_json::Value = serde_json::from_str(&outcome.preview).unwrap();
            assert_eq!(report["rows"], expected_rows, "{operation}");
            assert_eq!(report["schema"]["columns"][0]["type"], "int64");
            assert!(report["headers"]
                .as_array()
                .unwrap()
                .contains(&serde_json::json!("right.extra")));
            assert!(output.is_file());
        }

        let full = typed::TypedTable::from_path(
            &directory.path().join("full-join.parquet"),
            None,
            typed::SchemaRequest::default(),
            &Job::new(),
        )
        .unwrap();
        let rows = full.preview_report()["preview"].as_array().unwrap().clone();
        assert_eq!(rows[4][0], "");
        assert_eq!(rows[4][1], "");
        assert_eq!(rows[4][2], "Y");
        assert_eq!(rows[3][0], "");
        assert_eq!(rows[5][0], "");
        assert_eq!(
            std::fs::read_to_string(&left).unwrap(),
            "id,value\n1,A\n2,B\n2,C\n,\n"
        );
    }

    #[test]
    fn standalone_group_aggregations_keep_typed_schema_and_null_semantics() {
        let directory = tempfile::tempdir().unwrap();
        let input = directory.path().join("values.csv");
        std::fs::write(&input, "site,count\nnorth,2\nsouth,5\nnorth,\n,7\n").unwrap();
        let original = std::fs::read(&input).unwrap();

        for (operation, aggregate) in [("group-sum", "sum"), ("group-mean", "mean")] {
            let output = directory.path().join(format!("{operation}.parquet"));
            let parameter = serde_json::json!({
                "group_column": "site",
                "value_column": "count"
            })
            .to_string();
            let outcome = handle(
                Request {
                    operation: operation.into(),
                    input: input.clone(),
                    output,
                    parameter,
                    ..Request::default()
                },
                Job::new(),
            )
            .unwrap();
            let report: serde_json::Value = serde_json::from_str(&outcome.preview).unwrap();
            assert_eq!(report["rows"], 3);
            assert_eq!(report["headers"][1], "n");
            assert_eq!(report["headers"][2], aggregate);
            assert_eq!(report["schema"]["columns"][1]["type"], "int64");
            assert_eq!(report["schema"]["columns"][2]["type"], "float64");
            assert_eq!(std::fs::read(&input).unwrap(), original);
        }
    }

    #[test]
    fn filter_and_summary() {
        let d = tempfile::tempdir().unwrap();
        let p = d.path().join("input.csv");
        std::fs::write(&p, "group,x\na,1\nb,2\na,3\na,\n").unwrap();
        let t = load(&p, None, &Job::new()).unwrap();
        let v: serde_json::Value =
            serde_json::from_str(&summary(&t, 1, &Job::new()).unwrap()).unwrap();
        assert_eq!(v["mean"], 2.0);
        assert_eq!(v["sample_sd"], 1.0);
        assert_eq!(v["missing"], 1);
        let counts: serde_json::Value =
            serde_json::from_str(&value_counts(&t, 0, &Job::new()).unwrap()).unwrap();
        assert_eq!(counts["distinct_values"], 2);
        assert_eq!(
            counts["counts"][0],
            serde_json::json!({"value":"a","count":3})
        );
        let q = d.path().join("out.csv");
        handle(
            Request {
                operation: "filter".into(),
                input: p,
                output: q.clone(),
                parameter: "group=a".into(),
                ..Request::default()
            },
            Job::new(),
        )
        .unwrap();
        assert_eq!(load(&q, None, &Job::new()).unwrap().rows.len(), 3);
        let pq = d.path().join("out.parquet");
        export(&t, &pq, &Job::new()).unwrap();
        use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
        let mut reader =
            ParquetRecordBatchReaderBuilder::try_new(std::fs::File::open(&pq).unwrap())
                .unwrap()
                .build()
                .unwrap();
        assert_eq!(reader.next().unwrap().unwrap().num_rows(), 4);
        let imported = load(&pq, None, &Job::new()).unwrap();
        assert_eq!(imported.headers, t.headers);
        assert_eq!(imported.rows, t.rows);
    }
    #[test]
    fn selects_columns_in_requested_order() {
        let table = validate(
            vec!["one".into(), "two".into()],
            vec![vec!["x".into(), "y".into()]],
        )
        .unwrap();
        let reordered = select_columns(table, ["two", "one"], &Job::new()).unwrap();
        assert_eq!(reordered.headers, ["two", "one"]);
        assert_eq!(reordered.rows[0], ["y", "x"]);
        assert!(select_columns(reordered, ["two", "two"], &Job::new()).is_err());
    }

    #[test]
    fn select_sql_queries_the_table_and_denies_other_capabilities() {
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("input.csv");
        let output = dir.path().join("out.csv");
        std::fs::write(&input, "group,value\nA,2\nA,3\nB,4\n").unwrap();
        let request = |statement: &str| Request {
            operation: "select-sql".into(),
            parameter: statement.into(),
            input: input.clone(),
            output: output.clone(),
            ..Request::default()
        };
        for invalid in [
            "ATTACH DATABASE 'other.db' AS other",
            "DELETE FROM input",
            "SELECT * FROM sqlite_schema",
            "PRAGMA table_info(input)",
            "SELECT load_extension('forbidden')",
            "SELECT count(*) FROM input; SELECT 2",
            "SELECT random()",
            "SELECT X'00' AS binary",
        ] {
            assert!(handle(request(invalid), Job::new()).is_err(), "{invalid}");
            assert!(!output.exists());
        }
        handle(
            request("SELECT \"group\", SUM(CAST(value AS INTEGER)) AS total FROM input GROUP BY \"group\" ORDER BY \"group\""),
            Job::new(),
        ).unwrap();
        assert_eq!(
            std::fs::read_to_string(output).unwrap(),
            "group,total\nA,5\nB,4\n"
        );
    }

    #[test]
    fn grouped_summary_keeps_empty_groups_and_uses_sample_deviation() {
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("input.csv");
        let output = dir.path().join("out.tsv");
        std::fs::write(&input, "group,x\nA,1\nA,3\nA,\nB,2\nC,\n").unwrap();
        handle(
            Request {
                operation: "group-summary".into(),
                parameter: "group,x".into(),
                input,
                output: output.clone(),
                ..Request::default()
            },
            Job::new(),
        )
        .unwrap();
        let table = load(&output, None, &Job::new()).unwrap();
        assert_eq!(table.rows[0][..4], ["A", "2", "1", "2"]);
        let sample_sd = table.rows[0][4].parse::<f64>().unwrap();
        assert!((sample_sd - 2.0f64.sqrt()).abs() < 1e-12);
        assert_eq!(table.rows[1], ["B", "1", "0", "2", "", "2", "2"]);
        assert_eq!(table.rows[2], ["C", "0", "1", "", "", "", ""]);
    }

    #[test]
    fn grouped_summary_exports_typed_counts_and_statistics() {
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("input.csv");
        let output = dir.path().join("summary.parquet");
        let source = "group,x\nA,1\nA,3\nB,2\nC,\n";
        std::fs::write(&input, source).unwrap();
        let outcome = handle(
            Request {
                operation: "group-summary".into(),
                parameter: "group,x".into(),
                input: input.clone(),
                output: output.clone(),
                ..Request::default()
            },
            Job::new(),
        )
        .unwrap();
        let report: serde_json::Value = serde_json::from_str(&outcome.preview).unwrap();
        assert_eq!(
            report["headers"],
            serde_json::json!(["group", "n", "missing", "mean", "sample_sd", "min", "max"])
        );
        assert_eq!(report["schema"]["columns"][1]["type"], "int64");
        assert_eq!(report["schema"]["columns"][2]["type"], "int64");
        for column in ["mean", "sample_sd", "min", "max"] {
            let index = report["headers"]
                .as_array()
                .unwrap()
                .iter()
                .position(|header| header == column)
                .unwrap();
            assert_eq!(report["schema"]["columns"][index]["type"], "float64");
        }
        assert_eq!(std::fs::read_to_string(input).unwrap(), source);
        assert!(output.is_file());
    }

    #[test]
    fn grouped_summary_streams_csv_above_the_materialized_import_limit() {
        use std::io::Write as _;

        let directory = tempfile::tempdir().unwrap();
        let input = directory.path().join("large-groups.csv");
        let output = directory.path().join("summary.parquet");
        let mut file = std::fs::File::create(&input).unwrap();
        let payload = "x".repeat(1_024);
        writeln!(file, "group,value,payload").unwrap();
        let (
            mut a_count,
            mut a_missing,
            mut a_sum,
            mut a_sum_squares,
            mut b_count,
            mut b_missing,
            mut b_sum,
            mut b_sum_squares,
        ) = (0_i64, 0_i64, 0_f64, 0_f64, 0_i64, 0_i64, 0_f64, 0_f64);
        for row in 0..18_000 {
            let group = if row % 2 == 0 { "A" } else { "B" };
            let value = if row % 7 == 0 {
                "".to_owned()
            } else {
                (row % 17).to_string()
            };
            match (group, value.is_empty()) {
                ("A", true) => a_missing += 1,
                ("A", false) => {
                    a_count += 1;
                    let value = value.parse::<f64>().unwrap();
                    a_sum += value;
                    a_sum_squares += value * value;
                }
                ("B", false) => {
                    b_count += 1;
                    let value = value.parse::<f64>().unwrap();
                    b_sum += value;
                    b_sum_squares += value * value;
                }
                ("B", true) => b_missing += 1,
                _ => unreachable!(),
            }
            writeln!(file, "{group},{value},{payload}").unwrap();
        }
        writeln!(file, ",{},{payload}", 5).unwrap();
        file.flush().unwrap();
        drop(file);
        let input_len = std::fs::metadata(&input).unwrap().len();
        assert!(input_len > MAX_BYTES);

        let outcome = handle(
            Request {
                operation: "group-summary".into(),
                parameter: "group,value".into(),
                input: input.clone(),
                output: output.clone(),
                ..Request::default()
            },
            Job::new(),
        )
        .unwrap();
        let report: serde_json::Value = serde_json::from_str(&outcome.preview).unwrap();
        assert_eq!(report["rows"], 3);
        let result = load(&output, None, &Job::new()).unwrap();
        assert_eq!(result.rows[0][0], "");
        assert_eq!(result.rows[0][1], "1");
        assert!((result.rows[0][3].parse::<f64>().unwrap() - 5.0).abs() < 1e-12);
        assert_eq!(result.rows[1][0], "A");
        assert_eq!(result.rows[1][1], a_count.to_string());
        assert_eq!(result.rows[1][2], a_missing.to_string());
        assert!((result.rows[1][3].parse::<f64>().unwrap() - a_sum / a_count as f64).abs() < 1e-12);
        let a_expected_sd =
            ((a_sum_squares - a_sum * a_sum / a_count as f64) / (a_count - 1) as f64).sqrt();
        assert!((result.rows[1][4].parse::<f64>().unwrap() - a_expected_sd).abs() < 1e-12);
        assert_eq!(result.rows[2][0], "B");
        assert_eq!(result.rows[2][1], b_count.to_string());
        assert_eq!(result.rows[2][2], b_missing.to_string());
        assert!((result.rows[2][3].parse::<f64>().unwrap() - b_sum / b_count as f64).abs() < 1e-12);
        let b_expected_sd =
            ((b_sum_squares - b_sum * b_sum / b_count as f64) / (b_count - 1) as f64).sqrt();
        assert!((result.rows[2][4].parse::<f64>().unwrap() - b_expected_sd).abs() < 1e-12);
        assert_eq!(std::fs::metadata(input).unwrap().len(), input_len);
    }

    #[test]
    fn streaming_numeric_summary_matches_independent_reference_above_import_limit() {
        use std::io::Write as _;

        let directory = tempfile::tempdir().unwrap();
        let input = directory.path().join("large-numeric.csv");
        let payload = "x".repeat(1_024);
        let mut file = std::fs::File::create(&input).unwrap();
        writeln!(file, "value,payload").unwrap();
        let (mut n, mut missing, mut sum, mut sum_squares) = (0_u64, 0_u64, 0_f64, 0_f64);
        for row in 0..18_000_i64 {
            if row % 13 == 0 {
                writeln!(file, ",{payload}").unwrap();
                missing += 1;
            } else {
                let value = row % 97 - 48;
                writeln!(file, "{value},{payload}").unwrap();
                n += 1;
                sum += value as f64;
                sum_squares += (value * value) as f64;
            }
        }
        file.flush().unwrap();
        drop(file);
        let original_len = std::fs::metadata(&input).unwrap().len();
        assert!(original_len > MAX_BYTES);
        let job = Job::new();
        let outcome = handle(
            Request {
                operation: "stream-numeric-summary".into(),
                parameter: "value".into(),
                input: input.clone(),
                ..Request::default()
            },
            job.clone(),
        )
        .unwrap();
        let report: serde_json::Value = serde_json::from_str(&outcome.preview).unwrap();
        let expected_mean = sum / n as f64;
        let expected_variance = (sum_squares - sum * sum / n as f64) / (n - 1) as f64;
        assert_eq!(report["rows"], 18_000);
        assert_eq!(report["n"], n);
        assert_eq!(report["missing"], missing);
        assert!((report["mean"].as_f64().unwrap() - expected_mean).abs() < 1e-12);
        assert!((report["sample_variance"].as_f64().unwrap() - expected_variance).abs() < 1e-10);
        assert!((report["sample_sd"].as_f64().unwrap() - expected_variance.sqrt()).abs() < 1e-12);
        assert_eq!(report["min"].as_f64(), Some(-48.0));
        assert_eq!(report["max"].as_f64(), Some(48.0));
        assert_eq!(std::fs::metadata(&input).unwrap().len(), original_len);
        assert_eq!(job.fraction(), Some(1.0));
    }

    #[test]
    fn streaming_numeric_summary_rejects_nonnumeric_and_honors_cancellation() {
        let directory = tempfile::tempdir().unwrap();
        let input = directory.path().join("values.tsv");
        std::fs::write(&input, "value\n1\nnot-a-number\n").unwrap();
        let invalid = handle(
            Request {
                operation: "stream-numeric-summary".into(),
                parameter: "value".into(),
                input: input.clone(),
                ..Request::default()
            },
            Job::new(),
        )
        .unwrap_err();
        assert!(invalid.message.contains("numeric type"));

        let cancelled = Job::new();
        cancelled.cancel();
        let error = handle(
            Request {
                operation: "stream-numeric-summary".into(),
                parameter: "value".into(),
                input,
                ..Request::default()
            },
            cancelled,
        )
        .unwrap_err();
        assert_eq!(error.kind, ErrorKind::Cancelled);
    }

    #[test]
    fn streaming_parquet_summary_projects_one_column_from_large_file() {
        use arrow_array::Int64Array;

        let directory = tempfile::tempdir().unwrap();
        let input = directory.path().join("large.parquet");
        let rows = 18_000usize;
        let values = (0..rows)
            .map(|row| (row % 13 != 0).then_some(row as i64 - 9_000))
            .collect::<Vec<_>>();
        let payloads = (0..rows)
            .map(|row| format!("{row:08}-{}", "p".repeat(1_024)))
            .collect::<Vec<_>>();
        let schema = Arc::new(Schema::new(vec![
            Field::new("measure", DataType::Int64, true),
            Field::new("large_unselected_text", DataType::Utf8, false),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from(values.clone())),
                Arc::new(StringArray::from_iter_values(
                    payloads.iter().map(String::as_str),
                )),
            ],
        )
        .unwrap();
        let file = std::fs::File::create(&input).unwrap();
        let mut writer = ArrowWriter::try_new(file, schema, None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        let input_len = std::fs::metadata(&input).unwrap().len();
        assert!(input_len > MAX_BYTES);

        let selected = values.iter().flatten().map(|value| *value as f64);
        let selected = selected.collect::<Vec<_>>();
        let expected_mean = selected.iter().sum::<f64>() / selected.len() as f64;
        let expected_variance = selected
            .iter()
            .map(|value| (value - expected_mean).powi(2))
            .sum::<f64>()
            / (selected.len() - 1) as f64;
        let job = Job::new();
        let outcome = handle(
            Request {
                operation: "stream-numeric-summary".into(),
                parameter: "measure".into(),
                input: input.clone(),
                ..Request::default()
            },
            job.clone(),
        )
        .unwrap();
        let report: serde_json::Value = serde_json::from_str(&outcome.preview).unwrap();
        assert_eq!(report["rows"], rows);
        assert_eq!(report["n"], selected.len());
        assert_eq!(report["missing"], rows - selected.len());
        assert_eq!(report["projected_columns"], 1);
        assert!((report["mean"].as_f64().unwrap() - expected_mean).abs() < 1e-10);
        assert!(
            (report["sample_variance"].as_f64().unwrap() - expected_variance).abs()
                < expected_variance * 1e-10
        );
        assert_eq!(std::fs::metadata(&input).unwrap().len(), input_len);
        assert_eq!(job.fraction(), Some(1.0));
        assert!(outcome.warnings[0].contains("Parquet uses a projected record-batch reader"));
    }

    #[test]
    fn streaming_parquet_summary_rejects_unsafe_integer_precision_and_cancellation() {
        use arrow_array::UInt64Array;

        let directory = tempfile::tempdir().unwrap();
        let input = directory.path().join("wide-integer.parquet");
        let schema = Arc::new(Schema::new(vec![Field::new(
            "measure",
            DataType::UInt64,
            false,
        )]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(UInt64Array::from(vec![9_007_199_254_740_992_u64]))],
        )
        .unwrap();
        let mut writer =
            ArrowWriter::try_new(std::fs::File::create(&input).unwrap(), schema, None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        let error = handle(
            Request {
                operation: "stream-numeric-summary".into(),
                parameter: "measure".into(),
                input: input.clone(),
                ..Request::default()
            },
            Job::new(),
        )
        .unwrap_err();
        assert!(error.message.contains("exact float64 statistics range"));

        let cancelled = Job::new();
        cancelled.cancel();
        let error = handle(
            Request {
                operation: "stream-numeric-summary".into(),
                parameter: "measure".into(),
                input,
                ..Request::default()
            },
            cancelled,
        )
        .unwrap_err();
        assert_eq!(error.kind, ErrorKind::Cancelled);
    }

    #[test]
    fn streaming_filter_export_projects_typed_predicates_and_preserves_source() {
        let directory = tempfile::tempdir().unwrap();
        let input = directory.path().join("source.csv");
        let output = directory.path().join("projected.tsv");
        let payload = "x".repeat(1_024);
        let mut source_writer =
            csv::WriterBuilder::new().from_writer(std::fs::File::create(&input).unwrap());
        source_writer
            .write_record(["id", "group", "score", "payload"])
            .unwrap();
        let mut expected_rows = Vec::new();
        for row in 0..18_000_u32 {
            let id = format!("{row:05}");
            let group = if row == 6 {
                "=SUM(1,2)"
            } else if row % 2 == 0 {
                "keep"
            } else {
                "skip"
            };
            let score = if row % 7 == 0 {
                String::new()
            } else {
                (row % 10).to_string()
            };
            if !score.is_empty() && score.parse::<u8>().unwrap() >= 5 && group != "skip" {
                expected_rows.push(vec![
                    id.clone(),
                    if group.starts_with('=') {
                        format!("'{group}")
                    } else {
                        group.to_owned()
                    },
                ]);
            }
            source_writer
                .write_record([id.as_str(), group, score.as_str(), payload.as_str()])
                .unwrap();
        }
        source_writer.flush().unwrap();
        drop(source_writer);
        let original = std::fs::read(&input).unwrap();
        assert!(original.len() as u64 > MAX_BYTES);

        let outcome = handle(
            Request {
                operation: "stream-filter-export".into(),
                input: input.clone(),
                output: output.clone(),
                parameter: serde_json::json!({
                    "columns": ["id", "group"],
                    "filters": [
                        {"column": "score", "comparison": "gte", "value": "5"},
                        {"column": "group", "comparison": "ne", "value": "skip"}
                    ]
                })
                .to_string(),
                ..Request::default()
            },
            Job::new(),
        )
        .unwrap();
        let report: serde_json::Value = serde_json::from_str(&outcome.preview).unwrap();
        assert_eq!(report["source_rows"], 18_000);
        assert_eq!(report["exported_rows"], expected_rows.len());
        assert_eq!(report["filters"], 2);
        assert_eq!(
            report["output_bytes"],
            std::fs::metadata(&output).unwrap().len()
        );
        let mut result_reader = csv::ReaderBuilder::new()
            .delimiter(b'\t')
            .from_path(&output)
            .unwrap();
        assert_eq!(
            result_reader.headers().unwrap().iter().collect::<Vec<_>>(),
            vec!["id", "group"]
        );
        let actual_rows = result_reader
            .records()
            .collect::<std::result::Result<Vec<_>, _>>()
            .unwrap()
            .into_iter()
            .map(|record| record.iter().map(str::to_owned).collect::<Vec<_>>())
            .collect::<Vec<_>>();
        assert_eq!(actual_rows, expected_rows);
        assert_eq!(std::fs::read(input).unwrap(), original);
    }

    #[test]
    fn streaming_filter_export_cleans_up_on_cancellation_and_never_overwrites() {
        let directory = tempfile::tempdir().unwrap();
        let input = directory.path().join("source.tsv");
        let output = directory.path().join("result.csv");
        std::fs::write(
            &input,
            "id\tactive\tgroup\n1\ttrue\tA\n2\tfalse\tB\n3\t\tC\n",
        )
        .unwrap();
        let parameter = serde_json::json!({
            "columns": ["group"],
            "filters": [{"column": "active", "comparison": "eq", "value": "true"}]
        })
        .to_string();

        let cancelled = Job::new();
        cancelled.cancel();
        assert!(handle(
            Request {
                operation: "stream-filter-export".into(),
                input: input.clone(),
                output: output.clone(),
                parameter: parameter.clone(),
                ..Request::default()
            },
            cancelled,
        )
        .is_err());
        assert!(!output.exists());

        let null_filter = serde_json::json!({
            "columns": ["group"],
            "filters": [{"column": "active", "comparison": "eq", "value": ""}]
        })
        .to_string();
        handle(
            Request {
                operation: "stream-filter-export".into(),
                input: input.clone(),
                output: output.clone(),
                parameter: null_filter,
                ..Request::default()
            },
            Job::new(),
        )
        .unwrap();
        assert_eq!(std::fs::read_to_string(&output).unwrap(), "group\nC\n");
        let existing_output = std::fs::read(&output).unwrap();
        let error = handle(
            Request {
                operation: "stream-filter-export".into(),
                input,
                output: output.clone(),
                parameter,
                ..Request::default()
            },
            Job::new(),
        )
        .unwrap_err();
        assert_eq!(error.kind, ErrorKind::Collision);
        assert_eq!(std::fs::read(output).unwrap(), existing_output);
    }

    #[test]
    fn streaming_filter_export_supports_typed_comparison_operators() {
        let directory = tempfile::tempdir().unwrap();
        let input = directory.path().join("comparisons.csv");
        std::fs::write(&input, "id,value\n1,1\n2,2\n3,3\n4,\n").unwrap();
        for (comparison, expected_rows) in [
            ("eq", 1),
            ("ne", 2),
            ("lt", 1),
            ("lte", 2),
            ("gt", 1),
            ("gte", 2),
        ] {
            let output = directory.path().join(format!("{comparison}.csv"));
            let outcome = handle(
                Request {
                    operation: "stream-filter-export".into(),
                    input: input.clone(),
                    output,
                    parameter: serde_json::json!({
                        "columns": ["id"],
                        "filters": [{
                            "column": "value",
                            "comparison": comparison,
                            "value": "2"
                        }]
                    })
                    .to_string(),
                    ..Request::default()
                },
                Job::new(),
            )
            .unwrap();
            let report: serde_json::Value = serde_json::from_str(&outcome.preview).unwrap();
            assert_eq!(report["exported_rows"], expected_rows, "{comparison}");
        }
    }

    #[test]
    fn grouped_summary_accepts_typed_xlsx_and_parquet_inputs() {
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("source.xlsx");
        let fixture = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/table.xlsx");
        std::fs::copy(fixture, &input).unwrap();
        let parquet = dir.path().join("summary.parquet");
        let first = handle(
            Request {
                operation: "group-summary".into(),
                parameter: "group,x".into(),
                input,
                output: parquet.clone(),
                ..Request::default()
            },
            Job::new(),
        )
        .unwrap();
        let first_report: serde_json::Value = serde_json::from_str(&first.preview).unwrap();
        assert_eq!(first_report["rows"], 2);
        assert_eq!(first_report["schema"]["columns"][1]["type"], "int64");

        let second = handle(
            Request {
                operation: "group-summary".into(),
                parameter: "group,mean".into(),
                input: parquet,
                ..Request::default()
            },
            Job::new(),
        )
        .unwrap();
        let second_report: serde_json::Value = serde_json::from_str(&second.preview).unwrap();
        assert_eq!(second_report["rows"], 2);
        assert_eq!(second_report["schema"]["columns"][1]["type"], "int64");
        assert_eq!(second_report["preview"][0][0], "a");
        assert_eq!(second_report["preview"][0][3], "1");
    }

    #[test]
    fn thirteen_statistical_routes_return_reports_and_preserve_no_overwrite() {
        let directory = tempfile::tempdir().unwrap();
        let input = directory.path().join("measurements.csv");
        std::fs::write(
            &input,
            "group,x,y,p\nA,1,10,0.01\nA,2,9,0.04\nA,3,8,0.03\nB,5,5,0.1\nB,6,6,0.5\nB,7,3,0.8\n,8,4,1\n",
        )
        .unwrap();
        let operations = [
            ("quantiles", "x"),
            ("standard-error", "x"),
            ("mean-ci", "x"),
            ("bootstrap-mean-ci", "x"),
            ("bootstrap-median-ci", "x"),
            ("welch-t-test", "group,x"),
            ("paired-t-test", "x,y"),
            ("one-way-anova", "group,x"),
            ("spearman", "x,y"),
            ("correlation-interval", "x,y"),
            ("adjust-bonferroni", "p"),
            ("adjust-holm", "p"),
            ("adjust-benjamini-hochberg", "p"),
        ];
        for (operation, parameter) in operations {
            let outcome = handle(
                Request {
                    operation: operation.into(),
                    input: input.clone(),
                    parameter: parameter.into(),
                    ..Request::default()
                },
                Job::new(),
            )
            .unwrap_or_else(|error| panic!("{operation}: {error}"));
            let report: serde_json::Value = serde_json::from_str(&outcome.preview)
                .unwrap_or_else(|error| panic!("{operation}: {error}"));
            assert!(report.is_object(), "{operation} report must be JSON object");
        }

        let output = directory.path().join("confidence.json");
        let report = handle(
            Request {
                operation: "mean-ci".into(),
                input: input.clone(),
                output: output.clone(),
                parameter: "x".into(),
                ..Request::default()
            },
            Job::new(),
        )
        .unwrap();
        assert_eq!(report.written, Some(output.clone()));
        let saved: serde_json::Value =
            serde_json::from_slice(&std::fs::read(&output).unwrap()).unwrap();
        assert_eq!(saved["confidence_level"], 0.95);
        assert!(handle(
            Request {
                operation: "mean-ci".into(),
                input,
                output,
                parameter: "x".into(),
                ..Request::default()
            },
            Job::new(),
        )
        .is_err());
    }

    #[test]
    fn inner_join_preserves_match_order_and_excludes_blank_keys() {
        let dir = tempfile::tempdir().unwrap();
        let left = dir.path().join("left.csv");
        let right = dir.path().join("right.tsv");
        let output = dir.path().join("joined.csv");
        std::fs::write(&left, "key,name\na,First\nb,Second\n,Blank\na,Third\n").unwrap();
        std::fs::write(&right, "id\tname\na\tOne\na\tTwo\n\tBlank\n").unwrap();
        let request = Request {
            operation: "inner-join".into(),
            input: left,
            output: output.clone(),
            parameter: serde_json::json!({
                "right_path": right, "left_key": "key", "right_key": "id"
            })
            .to_string(),
            ..Request::default()
        };
        handle(request.clone(), Job::new()).unwrap();
        assert_eq!(
            std::fs::read_to_string(&output).unwrap(),
            "key,name,right.name\na,First,One\na,First,Two\na,Third,One\na,Third,Two\n"
        );
        assert!(handle(request, Job::new()).is_err());
    }

    #[test]
    fn project_runs_ordered_steps_and_withholds_partial_output() {
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("input.csv");
        let output = dir.path().join("project.tsv");
        let path = dir.path().join("pipeline.json");
        std::fs::write(
            &input,
            "name,group,id\nAda,a,2\nRen,a,1\nAda,a,2\nKai,b,3\n",
        )
        .unwrap();
        let request = Request {
            operation: "run-project".into(),
            input: input.clone(),
            output: output.clone(),
            parameter: path.to_str().unwrap().into(),
            ..Request::default()
        };
        std::fs::write(
            &path,
            r#"{
            "schema_version": 1,
            "steps": [
                {"operation":"filter","column":"group","value":"a"},
                {"operation":"sort","column":"unknown"}
            ]
        }"#,
        )
        .unwrap();
        assert!(handle(request.clone(), Job::new())
            .unwrap_err()
            .message
            .contains("Project step 2"));
        assert!(!output.exists());
        std::fs::write(
            &path,
            r#"{
            "schema_version": 1,
            "steps": [
                {"operation":"filter","column":"group","value":"a"},
                {"operation":"deduplicate"},
                {"operation":"sort","column":"id"},
                {"operation":"mask-column","column":"name"},
                {"operation":"select-columns","columns":["id","name"]}
            ]
        }"#,
        )
        .unwrap();
        let result = handle(request, Job::new()).unwrap();
        assert!(result
            .warnings
            .iter()
            .any(|warning| warning.contains("Applied 5")));
        assert_eq!(
            std::fs::read_to_string(output).unwrap(),
            "id\tname\n1\t[MASKED]\n2\t[MASKED]\n"
        );
    }

    #[test]
    fn typed_project_filters_and_sorts_by_schema_and_writes_typed_parquet() {
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("typed-input.csv");
        let project_path = dir.path().join("typed-project.json");
        let output = dir.path().join("typed-result.parquet");
        let original = concat!(
            "id,score,group\n",
            "10,2,first\n",
            "2,10,second\n",
            "1,10,first\n",
            "3,,missing\n",
        );
        std::fs::write(&input, original).unwrap();
        std::fs::write(
            &project_path,
            r#"{
                "schema_version": 1,
                "typed_schema": {
                    "overrides": {"group": "categorical"},
                    "metadata": {"score": {"label": "Response", "unit": "points"}}
                },
                "steps": [
                    {"operation": "filter", "column": "score", "value": "010"},
                    {"operation": "sort", "column": "id"},
                    {"operation": "select-columns", "columns": ["id", "score", "group"]}
                ]
            }"#,
        )
        .unwrap();

        let result = handle(
            Request {
                operation: "run-project".into(),
                input: input.clone(),
                output: output.clone(),
                parameter: project_path.to_string_lossy().into_owned(),
                ..Request::default()
            },
            Job::new(),
        )
        .unwrap();
        assert_eq!(result.written, Some(output.clone()));
        assert!(result.preview.contains("\"rows\": 2"));
        assert!(result
            .warnings
            .iter()
            .any(|warning| warning.contains("typed project steps")));
        assert_eq!(std::fs::read_to_string(&input).unwrap(), original);

        let bytes = localwright_core::read_bounded(&output, 16 * 1024 * 1024).unwrap();
        let reader = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(bytes)).unwrap();
        let schema = reader.schema();
        assert_eq!(schema.field(0).name(), "id");
        assert_eq!(schema.field(0).data_type(), &DataType::Int64);
        assert_eq!(schema.field(1).data_type(), &DataType::Int64);
        assert_eq!(
            schema.field(2).data_type(),
            &DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8))
        );
        assert_eq!(schema.field(1).metadata()["localwright.label"], "Response");
        assert_eq!(schema.field(1).metadata()["localwright.unit"], "points");
        let mut batches = reader.build().unwrap();
        let batch = batches.next().unwrap().unwrap();
        let ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<arrow_array::Int64Array>()
            .unwrap();
        assert_eq!(ids.values(), &[1, 2]);
        let scores = batch
            .column(1)
            .as_any()
            .downcast_ref::<arrow_array::Int64Array>()
            .unwrap();
        assert_eq!(scores.values(), &[10, 10]);
    }

    #[test]
    fn typed_projects_support_outer_joins_with_nullable_schema() {
        let directory = tempfile::tempdir().unwrap();
        let left = directory.path().join("left.csv");
        let right = directory.path().join("right.csv");
        let project = directory.path().join("project.json");
        let original_left = "id,value\n1,left-one\n2,left-two\n";
        let original_right = "key,value\n2,right-two\n3,right-three\n";
        std::fs::write(&left, original_left).unwrap();
        std::fs::write(&right, original_right).unwrap();

        for (operation, expected_rows, expected_left_nulls, expected_right_nulls) in [
            ("typed-left-join", 2, 0, 1),
            ("typed-right-join", 2, 1, 0),
            ("typed-full-join", 3, 1, 1),
        ] {
            let output = directory.path().join(format!("{operation}.parquet"));
            let definition = serde_json::json!({
                "schema_version": 2,
                "steps": [{
                    "operation": operation,
                    "right_path": "right.csv",
                    "left_key": "id",
                    "right_key": "key",
                    "right_schema": {"overrides": {"key": "int64"}}
                }]
            });
            std::fs::write(&project, serde_json::to_vec(&definition).unwrap()).unwrap();
            handle(
                Request {
                    operation: "run-project".into(),
                    input: left.clone(),
                    output: output.clone(),
                    parameter: project.to_string_lossy().into_owned(),
                    ..Request::default()
                },
                Job::new(),
            )
            .unwrap_or_else(|error| panic!("{operation}: {error}"));

            let bytes = localwright_core::read_bounded(&output, 16 * 1024 * 1024).unwrap();
            let reader = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(bytes))
                .unwrap()
                .build()
                .unwrap();
            let batches = reader.collect::<std::result::Result<Vec<_>, _>>().unwrap();
            assert_eq!(
                batches.iter().map(RecordBatch::num_rows).sum::<usize>(),
                expected_rows
            );
            let batch = &batches[0];
            assert_eq!(batch.schema().field(0).data_type(), &DataType::Int64);
            assert_eq!(batch.schema().field(2).name(), "right.value");
            let left_ids = batch
                .column(0)
                .as_any()
                .downcast_ref::<arrow_array::Int64Array>()
                .unwrap();
            let right_values = batch
                .column(2)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            assert_eq!(left_ids.null_count(), expected_left_nulls);
            assert_eq!(right_values.null_count(), expected_right_nulls);
            assert_eq!(std::fs::read_to_string(&left).unwrap(), original_left);
            assert_eq!(std::fs::read_to_string(&right).unwrap(), original_right);
        }
    }

    #[test]
    fn typed_project_runs_group_summary_and_writes_reproducible_statistics() {
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("summary-input.csv");
        let project = dir.path().join("summary-project.json");
        let output = dir.path().join("summary-output.parquet");
        let original = "group,value\nb,2\na,1\nb,4\na,\n,9\n, \n";
        std::fs::write(&input, original).unwrap();
        std::fs::write(
            &project,
            r#"{
                "schema_version": 1,
                "steps": [
                    {"operation":"group-summary","group_column":"group","value_column":"value"}
                ]
            }"#,
        )
        .unwrap();

        let result = handle(
            Request {
                operation: "run-project".into(),
                input: input.clone(),
                output: output.clone(),
                parameter: project.to_string_lossy().into_owned(),
                ..Request::default()
            },
            Job::new(),
        )
        .unwrap();
        assert_eq!(result.written.as_deref(), Some(output.as_path()));
        assert_eq!(std::fs::read_to_string(&input).unwrap(), original);

        let bytes = localwright_core::read_bounded(&output, 16 * 1024 * 1024).unwrap();
        let reader = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(bytes)).unwrap();
        assert_eq!(
            reader
                .schema()
                .fields()
                .iter()
                .map(|field| field.name().as_str())
                .collect::<Vec<_>>(),
            ["group", "n", "missing", "mean", "sample_sd", "min", "max"]
        );
        let batch = reader.build().unwrap().next().unwrap().unwrap();
        assert_eq!(batch.num_rows(), 3);
        let counts = batch
            .column(1)
            .as_any()
            .downcast_ref::<arrow_array::Int64Array>()
            .unwrap();
        assert_eq!(counts.values(), &[1, 1, 2]);
        let missing = batch
            .column(2)
            .as_any()
            .downcast_ref::<arrow_array::Int64Array>()
            .unwrap();
        assert_eq!(missing.values(), &[1, 1, 0]);
        let means = batch
            .column(3)
            .as_any()
            .downcast_ref::<arrow_array::Float64Array>()
            .unwrap();
        assert_eq!(means.values(), &[9.0, 1.0, 3.0]);
        let standard_deviations = batch
            .column(4)
            .as_any()
            .downcast_ref::<arrow_array::Float64Array>()
            .unwrap();
        assert_eq!(standard_deviations.null_count(), 2);
        assert!((standard_deviations.value(2) - 2.0_f64.sqrt()).abs() < 1e-12);
        let minimums = batch
            .column(5)
            .as_any()
            .downcast_ref::<arrow_array::Float64Array>()
            .unwrap();
        let maximums = batch
            .column(6)
            .as_any()
            .downcast_ref::<arrow_array::Float64Array>()
            .unwrap();
        assert_eq!(minimums.values(), &[9.0, 1.0, 2.0]);
        assert_eq!(maximums.values(), &[9.0, 1.0, 4.0]);
        assert!(handle(
            Request {
                operation: "run-project".into(),
                input: input.clone(),
                output: output.clone(),
                parameter: project.to_string_lossy().into_owned(),
                ..Request::default()
            },
            Job::new(),
        )
        .is_err());
    }

    #[test]
    fn typed_project_fills_missing_values_without_changing_schema_or_source() {
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("fill-input.csv");
        let project_path = dir.path().join("fill-project.json");
        let output = dir.path().join("filled.parquet");
        let original = "score,manual\n,alpha\n2,\n, \n4,last\n,\n";
        std::fs::write(&input, original).unwrap();
        std::fs::write(
            &project_path,
            r#"{
                "schema_version": 1,
                "typed_schema": {"overrides": {"score": "int64"}},
                "steps": [
                    {"operation": "fill-forward", "column": "score"},
                    {"operation": "fill-backward", "column": "score"},
                    {"operation": "fill-missing", "column": "manual", "value": "replacement"}
                ]
            }"#,
        )
        .unwrap();

        handle(
            Request {
                operation: "run-project".into(),
                input: input.clone(),
                output: output.clone(),
                parameter: project_path.to_string_lossy().into_owned(),
                ..Request::default()
            },
            Job::new(),
        )
        .unwrap();
        assert_eq!(std::fs::read_to_string(&input).unwrap(), original);

        let bytes = localwright_core::read_bounded(&output, 16 * 1024 * 1024).unwrap();
        let reader = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(bytes)).unwrap();
        assert_eq!(reader.schema().field(0).data_type(), &DataType::Int64);
        let batch = reader.build().unwrap().next().unwrap().unwrap();
        let scores = batch
            .column(0)
            .as_any()
            .downcast_ref::<arrow_array::Int64Array>()
            .unwrap();
        assert_eq!(scores.values(), &[2, 2, 2, 4, 4]);
        assert_eq!(scores.null_count(), 0);
        let labels = batch
            .column(1)
            .as_any()
            .downcast_ref::<arrow_array::StringArray>()
            .unwrap();
        assert_eq!(
            labels.iter().collect::<Vec<_>>(),
            [
                Some("alpha"),
                Some("replacement"),
                Some("replacement"),
                Some("last"),
                Some("replacement"),
            ]
        );
    }

    #[test]
    fn typed_project_rejects_incompatible_filter_without_creating_output() {
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("typed-input.csv");
        let project_path = dir.path().join("typed-project.json");
        let output = dir.path().join("typed-result.parquet");
        std::fs::write(&input, "score\n10\n").unwrap();
        std::fs::write(
            &project_path,
            r#"{
                "schema_version": 1,
                "typed_schema": {"overrides": {"score": "int64"}},
                "steps": [{"operation": "filter", "column": "score", "value": "ten"}]
            }"#,
        )
        .unwrap();
        let error = handle(
            Request {
                operation: "run-project".into(),
                input,
                output: output.clone(),
                parameter: project_path.to_string_lossy().into_owned(),
                ..Request::default()
            },
            Job::new(),
        )
        .unwrap_err();
        assert!(error.message.contains("incompatible with column"));
        assert!(!output.exists());
    }

    #[test]
    fn typed_boolean_project_expressions_preserve_nulls_and_filter_with_three_valued_logic() {
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("boolean-expression-input.csv");
        let project_path = dir.path().join("boolean-expression-project.json");
        let output = dir.path().join("boolean-expression-result.parquet");
        let original = "id,score,cohort\n1,4,Case\n2,5,case\n3,,case\n4,7,control\n";
        std::fs::write(&input, original).unwrap();
        std::fs::write(
            &project_path,
            r#"{
                "schema_version": 2,
                "typed_schema": {
                    "overrides": {"id": "int64", "score": "float64", "cohort": "categorical"}
                },
                "steps": [
                    {
                        "operation": "derive-boolean-column",
                        "name": "score_ok",
                        "expression": {
                            "op": "compare_numbers",
                            "left": {"op": "column", "name": "score"},
                            "right": {"op": "literal", "value": 5.0},
                            "comparison": "gte"
                        }
                    },
                    {
                        "operation": "derive-boolean-column",
                        "name": "cohort_case",
                        "expression": {
                            "op": "contains",
                            "column": "cohort",
                            "value": "case",
                            "case_insensitive": true
                        }
                    },
                    {
                        "operation": "filter-expression",
                        "expression": {
                            "op": "or",
                            "left": {
                                "op": "and",
                                "left": {"op": "column", "name": "score_ok"},
                                "right": {"op": "column", "name": "cohort_case"}
                            },
                            "right": {"op": "is_null", "column": "score"}
                        }
                    },
                    {"operation": "select-columns", "columns": ["id", "score_ok", "cohort_case"]}
                ]
            }"#,
        )
        .unwrap();

        let result = handle(
            Request {
                operation: "run-project".into(),
                input: input.clone(),
                output: output.clone(),
                parameter: project_path.to_string_lossy().into_owned(),
                ..Request::default()
            },
            Job::new(),
        )
        .unwrap();
        assert_eq!(result.written, Some(output.clone()));
        assert_eq!(std::fs::read_to_string(&input).unwrap(), original);

        let bytes = localwright_core::read_bounded(&output, 16 * 1024 * 1024).unwrap();
        let reader = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(bytes)).unwrap();
        let batch = reader.build().unwrap().next().unwrap().unwrap();
        assert_eq!(batch.num_rows(), 2);
        assert_eq!(batch.schema().field(1).data_type(), &DataType::Boolean);
        assert_eq!(batch.schema().field(2).data_type(), &DataType::Boolean);
        let ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<arrow_array::Int64Array>()
            .unwrap();
        assert_eq!(ids.values(), &[2, 3]);
        let score_ok = batch
            .column(1)
            .as_any()
            .downcast_ref::<arrow_array::BooleanArray>()
            .unwrap();
        assert!(score_ok.value(0));
        assert!(score_ok.is_null(1));
        let cohort_case = batch
            .column(2)
            .as_any()
            .downcast_ref::<arrow_array::BooleanArray>()
            .unwrap();
        assert!(cohort_case.value(0));
        assert!(cohort_case.value(1));
        assert!(result
            .warnings
            .iter()
            .any(|warning| warning.contains("null-aware logical operators")));
    }

    #[test]
    fn typed_project_derives_numeric_expression_and_filters_with_typed_comparison() {
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("expression-input.csv");
        let project_path = dir.path().join("expression-project.json");
        let output = dir.path().join("expression-result.parquet");
        let original = concat!(
            "id,base,delta\n",
            "3,2,4\n",
            "2,10,1\n",
            "1,,2\n",
            "4,20,0\n",
        );
        std::fs::write(&input, original).unwrap();
        std::fs::write(
            &project_path,
            r#"{
                "schema_version": 1,
                "typed_schema": {
                    "overrides": {"base": "float64", "delta": "float64"}
                },
                "steps": [
                    {
                        "operation": "derive-numeric-column",
                        "name": "total",
                        "label": "Total response",
                        "unit": "points",
                        "expression": {
                            "op": "add",
                            "left": {"op": "column", "name": "base"},
                            "right": {"op": "column", "name": "delta"}
                        }
                    },
                    {
                        "operation": "filter-compare",
                        "column": "total",
                        "comparison": "gte",
                        "value": "10"
                    },
                    {"operation": "sort", "column": "id"},
                    {"operation": "select-columns", "columns": ["id", "total"]}
                ]
            }"#,
        )
        .unwrap();

        let result = handle(
            Request {
                operation: "run-project".into(),
                input: input.clone(),
                output: output.clone(),
                parameter: project_path.to_string_lossy().into_owned(),
                ..Request::default()
            },
            Job::new(),
        )
        .unwrap();
        assert_eq!(result.written, Some(output.clone()));
        assert_eq!(std::fs::read_to_string(&input).unwrap(), original);
        let bytes = localwright_core::read_bounded(&output, 16 * 1024 * 1024).unwrap();
        let reader = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(bytes)).unwrap();
        let schema = reader.schema();
        assert_eq!(schema.field(0).data_type(), &DataType::Int64);
        assert_eq!(schema.field(1).data_type(), &DataType::Float64);
        assert_eq!(
            schema.field(1).metadata()["localwright.label"],
            "Total response"
        );
        assert_eq!(schema.field(1).metadata()["localwright.unit"], "points");
        let mut batches = reader.build().unwrap();
        let batch = batches.next().unwrap().unwrap();
        let ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<arrow_array::Int64Array>()
            .unwrap();
        let totals = batch
            .column(1)
            .as_any()
            .downcast_ref::<arrow_array::Float64Array>()
            .unwrap();
        assert_eq!(ids.values(), &[2, 4]);
        assert_eq!(totals.values(), &[11.0, 20.0]);
    }

    #[test]
    fn typed_project_text_filter_preserves_categorical_output() {
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("text-filter.csv");
        let project_path = dir.path().join("text-filter-project.json");
        let output = dir.path().join("text-filter.parquet");
        let original = "region,value\nNorth,1\nsouth,2\n,3\n";
        std::fs::write(&input, original).unwrap();
        std::fs::write(
            &project_path,
            r#"{
                "schema_version": 1,
                "typed_schema": {"overrides": {"region": "categorical"}},
                "steps": [
                    {"operation": "filter-contains-insensitive", "column": "region", "value": "NORTH"}
                ]
            }"#,
        )
        .unwrap();

        let result = handle(
            Request {
                operation: "run-project".into(),
                input: input.clone(),
                output: output.clone(),
                parameter: project_path.to_string_lossy().into_owned(),
                ..Request::default()
            },
            Job::new(),
        )
        .unwrap();
        assert_eq!(result.written, Some(output.clone()));
        assert_eq!(std::fs::read_to_string(&input).unwrap(), original);
        let bytes = localwright_core::read_bounded(&output, 16 * 1024 * 1024).unwrap();
        let reader = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(bytes)).unwrap();
        assert!(matches!(
            reader.schema().field(0).data_type(),
            DataType::Dictionary(_, _)
        ));
        let mut batches = reader.build().unwrap();
        let batch = batches.next().unwrap().unwrap();
        assert_eq!(batch.num_rows(), 1);
    }

    #[test]
    fn typed_project_text_transforms_preserve_categories_nulls_and_metadata() {
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("typed-text-input.csv");
        let project_path = dir.path().join("typed-text-project.json");
        let output = dir.path().join("typed-text-output.parquet");
        let original = "group,note,count\n alpha ,  Ada  ,1\nalpha,ada,2\nbeta,Straße,3\n,  ,4\n";
        std::fs::write(&input, original).unwrap();
        std::fs::write(
            &project_path,
            r#"{
                "schema_version": 2,
                "typed_schema": {
                    "overrides": {"group":"categorical", "note":"string"},
                    "metadata": {"note":{"label":"Notes"}}
                },
                "steps": [
                    {"operation":"normalize-text", "column":"group", "mode":"upper"},
                    {"operation":"normalize-text", "column":"group", "mode":"trim"},
                    {"operation":"normalize-text", "column":"note", "mode":"upper"},
                    {"operation":"replace-literal", "column":"note", "find":"A", "replace":"x"}
                ]
            }"#,
        )
        .unwrap();

        let outcome = handle(
            Request {
                operation: "run-project".into(),
                input: input.clone(),
                output: output.clone(),
                parameter: project_path.to_string_lossy().into_owned(),
                ..Request::default()
            },
            Job::new(),
        )
        .unwrap();
        assert!(outcome.warnings[0].contains("normalize-text, replace-literal"));
        assert_eq!(std::fs::read_to_string(&input).unwrap(), original);
        let bytes = localwright_core::read_bounded(&output, 16 * 1024 * 1024).unwrap();
        let reader = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(bytes)).unwrap();
        assert!(matches!(
            reader.schema().field(0).data_type(),
            DataType::Dictionary(_, _)
        ));
        assert_eq!(reader.schema().field(1).data_type(), &DataType::Utf8);
        assert_eq!(
            reader.schema().field(1).metadata()["localwright.label"],
            "Notes"
        );
        assert_eq!(reader.schema().field(2).data_type(), &DataType::Int64);
        let mut batches = reader.build().unwrap();
        let batch = batches.next().unwrap().unwrap();
        let group = batch
            .column(0)
            .as_any()
            .downcast_ref::<arrow_array::DictionaryArray<arrow_array::types::Int32Type>>()
            .unwrap();
        let group_labels = group
            .values()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(group_labels.value(0), "ALPHA");
        assert_eq!(group_labels.value(1), "BETA");
        let notes = batch
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(notes.value(0), "  xDx  ");
        assert_eq!(notes.value(2), "STRxSSE");
        assert!(notes.is_null(3));
        assert!(group.is_null(3));

        let invalid_project = dir.path().join("invalid-text-project.json");
        let invalid_output = dir.path().join("invalid-text-output.parquet");
        std::fs::write(
            &invalid_project,
            r#"{
                "schema_version": 2,
                "steps": [
                    {"operation":"normalize-text", "column":"count", "mode":"upper"}
                ]
            }"#,
        )
        .unwrap();
        let error = handle(
            Request {
                operation: "run-project".into(),
                input: input.clone(),
                output: invalid_output.clone(),
                parameter: invalid_project.to_string_lossy().into_owned(),
                ..Request::default()
            },
            Job::new(),
        )
        .unwrap_err();
        assert!(error.message.contains("Typed project step 1"));
        assert!(!invalid_output.exists());
    }

    #[test]
    fn standalone_typed_text_transforms_keep_numeric_columns_and_source_unchanged() {
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("text-ops.csv");
        let normalized = dir.path().join("normalized.parquet");
        let replaced = dir.path().join("replaced.parquet");
        let original = "note,count\n  Ada  ,1\nStraße,2\n ,3\n";
        std::fs::write(&input, original).unwrap();
        handle(
            Request {
                operation: "normalize-text".into(),
                parameter: r#"{"column":"note","mode":"upper"}"#.into(),
                input: input.clone(),
                output: normalized.clone(),
                ..Request::default()
            },
            Job::new(),
        )
        .unwrap();
        handle(
            Request {
                operation: "replace-literal".into(),
                parameter: r#"{"column":"note","find":"A","replace":"x"}"#.into(),
                input: normalized,
                output: replaced.clone(),
                ..Request::default()
            },
            Job::new(),
        )
        .unwrap();
        assert_eq!(std::fs::read_to_string(&input).unwrap(), original);
        let typed = typed::TypedTable::from_path(
            &replaced,
            None,
            typed::SchemaRequest::default(),
            &Job::new(),
        )
        .unwrap();
        assert_eq!(typed.schema_report()["columns"][0]["type"], "string");
        assert_eq!(typed.schema_report()["columns"][1]["type"], "int64");
        assert_eq!(typed.preview_report()["preview"][0][0], "  xDx  ");
        assert_eq!(typed.preview_report()["preview"][1][0], "STRxSSE");
        assert_eq!(typed.preview_report()["preview"][2][0], "");

        let legacy_output = dir.path().join("legacy-numeric-text.csv");
        let fallback = handle(
            Request {
                operation: "normalize-text".into(),
                parameter: r#"{"column":"count","mode":"trim"}"#.into(),
                input: input.clone(),
                output: legacy_output.clone(),
                ..Request::default()
            },
            Job::new(),
        )
        .unwrap();
        assert!(fallback.warnings[0].contains("Transformation operations still use text cells"));
        assert_eq!(std::fs::read_to_string(legacy_output).unwrap(), original);
    }

    #[test]
    fn derived_string_expression_is_available_standalone_and_in_legacy_projects() {
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("source.csv");
        let output = dir.path().join("derived.parquet");
        let project = dir.path().join("project.json");
        let project_output = dir.path().join("project-derived.parquet");
        let original = "name,site,count\n  Ada  , lab ,1\nGrace,,2\n";
        std::fs::write(&input, original).unwrap();
        let parameter = r#"{"name":"display","expression":{"op":"concat","values":[{"op":"trim","value":{"op":"column","name":"name"}},{"op":"literal","value":" / "},{"op":"coalesce","values":[{"op":"upper","value":{"op":"trim","value":{"op":"column","name":"site"}}},{"op":"literal","value":"Unknown"}]}]}}"#;
        let outcome = handle(
            Request {
                operation: "derive-string-column".into(),
                input: input.clone(),
                output: output.clone(),
                parameter: parameter.into(),
                ..Request::default()
            },
            Job::new(),
        )
        .unwrap();
        assert_eq!(outcome.written.as_deref(), Some(output.as_path()));
        let typed = typed::TypedTable::from_path(
            &output,
            None,
            typed::SchemaRequest::default(),
            &Job::new(),
        )
        .unwrap();
        assert_eq!(typed.schema_report()["columns"][3]["type"], "string");
        assert_eq!(typed.preview_report()["preview"][0][3], "Ada / LAB");
        assert_eq!(typed.preview_report()["preview"][1][3], "Grace / Unknown");
        assert_eq!(std::fs::read_to_string(&input).unwrap(), original);

        std::fs::write(
            &project,
            format!(
                r#"{{"schema_version":1,"steps":[{{"operation":"derive-string-column","name":"display","expression":{}}}]}}"#,
                serde_json::from_str::<serde_json::Value>(parameter)
                    .unwrap()["expression"]
            ),
        )
        .unwrap();
        let outcome = handle(
            Request {
                operation: "run-project".into(),
                input: input.clone(),
                output: project_output.clone(),
                parameter: project.to_string_lossy().into_owned(),
                ..Request::default()
            },
            Job::new(),
        )
        .unwrap();
        assert_eq!(outcome.written.as_deref(), Some(project_output.as_path()));
        let typed = typed::TypedTable::from_path(
            &project_output,
            None,
            typed::SchemaRequest::default(),
            &Job::new(),
        )
        .unwrap();
        assert_eq!(typed.preview_report()["preview"][0][3], "Ada / LAB");
        assert_eq!(std::fs::read_to_string(&input).unwrap(), original);
    }

    #[test]
    fn typed_project_renames_and_inner_joins_preserving_types_nulls_and_metadata() {
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("left.csv");
        let right = dir.path().join("right.csv");
        let project_path = dir.path().join("project.json");
        let output = dir.path().join("joined.parquet");
        std::fs::write(&input, "id,score\n2,1.5\n3,\n,9\n").unwrap();
        std::fs::write(&right, "key,site\n2,north\n2,south\n3,west\n,unknown\n").unwrap();
        std::fs::write(
            &project_path,
            r#"{
                "schema_version": 1,
                "typed_schema": {
                    "overrides": {"id": "int64", "score": "float64"},
                    "metadata": {"score": {"label": "Response", "unit": "points"}}
                },
                "steps": [
                    {"operation": "rename-column", "column": "score", "name": "response"},
                    {
                        "operation": "typed-inner-join",
                        "right_path": "right.csv",
                        "left_key": "id",
                        "right_key": "key",
                        "right_schema": {"overrides": {"key": "int64", "site": "categorical"}}
                    }
                ]
            }"#,
        )
        .unwrap();
        handle(
            Request {
                operation: "run-project".into(),
                input,
                output: output.clone(),
                parameter: project_path.to_string_lossy().into_owned(),
                ..Request::default()
            },
            Job::new(),
        )
        .unwrap();

        let bytes = localwright_core::read_bounded(&output, 16 * 1024 * 1024).unwrap();
        let reader = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(bytes)).unwrap();
        let schema = reader.schema();
        assert_eq!(schema.field(0).name(), "id");
        assert_eq!(schema.field(0).data_type(), &DataType::Int64);
        assert_eq!(schema.field(1).name(), "response");
        assert_eq!(schema.field(1).data_type(), &DataType::Float64);
        assert_eq!(schema.field(1).metadata()["localwright.label"], "Response");
        assert_eq!(schema.field(1).metadata()["localwright.unit"], "points");
        assert_eq!(schema.field(2).name(), "right.site");
        assert_eq!(
            schema.field(2).data_type(),
            &DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8))
        );
        let mut batches = reader.build().unwrap();
        let batch = batches.next().unwrap().unwrap();
        assert_eq!(batch.num_rows(), 3);
        let ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<arrow_array::Int64Array>()
            .unwrap();
        assert_eq!(ids.values(), &[2, 2, 3]);
        let scores = batch
            .column(1)
            .as_any()
            .downcast_ref::<arrow_array::Float64Array>()
            .unwrap();
        assert_eq!(scores.value(0), 1.5);
        assert_eq!(scores.value(1), 1.5);
        assert!(scores.is_null(2));
    }

    #[test]
    fn native_table_query_applies_dataset_filter_sort_and_page_parameters() {
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("table.csv");
        std::fs::write(&input, "id,score\n1,1\n2,5\n3,3\n4, \n5,4\n6,2\n").unwrap();
        let outcome = handle(
            Request {
                operation: "inspect-table".into(),
                input,
                parameter: r#"{"filters":[{"column":"score","comparison":"gte","value":"2"}],"sort":{"column":"score","descending":true},"offset":1,"limit":2}"#.into(),
                ..Request::default()
            },
            Job::new(),
        )
        .unwrap();
        let report: serde_json::Value = serde_json::from_str(&outcome.preview).unwrap();
        assert_eq!(report["source_rows"], 6);
        assert_eq!(report["total_rows"], 4);
        assert_eq!(report["row_offset"], 1);
        assert_eq!(report["rows"][0][0], 5);
        assert_eq!(report["rows"][1][0], 3);
        assert!(outcome.warnings[0].contains("complete accepted dataset"));
    }

    #[test]
    fn typed_join_rejects_incompatible_keys_without_creating_output() {
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("left.csv");
        let right = dir.path().join("right.csv");
        let project_path = dir.path().join("project.json");
        let output = dir.path().join("joined.parquet");
        std::fs::write(&input, "id\n2\n").unwrap();
        std::fs::write(&right, "key\n2\n").unwrap();
        std::fs::write(
            &project_path,
            r#"{
                "schema_version": 1,
                "typed_schema": {"overrides": {"id": "int64"}},
                "steps": [{
                    "operation": "typed-inner-join",
                    "right_path": "right.csv",
                    "left_key": "id",
                    "right_key": "key",
                    "right_schema": {"overrides": {"key": "string"}}
                }]
            }"#,
        )
        .unwrap();
        let error = handle(
            Request {
                operation: "run-project".into(),
                input,
                output: output.clone(),
                parameter: project_path.to_string_lossy().into_owned(),
                ..Request::default()
            },
            Job::new(),
        )
        .unwrap_err();
        assert!(error.message.contains("same typed column type"));
        assert!(!output.exists());
    }

    #[test]
    fn typed_project_group_sum_and_mean_preserve_group_schema_and_null_semantics() {
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("grouped.csv");
        std::fs::write(&input, "group,value\nA,1\nB,4\nA,3\n,9\nC,\nC, \n").unwrap();

        for (operation, aggregate_name, expected) in [
            ("group-sum", "sum_value", [4.0, 4.0, 9.0, 0.0]),
            ("group-mean", "mean_value", [2.0, 4.0, 9.0, 0.0]),
        ] {
            let project_path = dir.path().join(format!("{operation}.json"));
            let output = dir.path().join(format!("{operation}.parquet"));
            std::fs::write(
                &project_path,
                format!(
                    r#"{{
                        "schema_version": 1,
                        "typed_schema": {{
                            "overrides": {{"group": "categorical", "value": "int64"}},
                            "metadata": {{
                                "group": {{"label": "Study group"}},
                                "value": {{"unit": "items"}}
                            }}
                        }},
                        "steps": [{{
                            "operation": "{operation}",
                            "group_column": "group",
                            "value_column": "value"
                        }}]
                    }}"#
                ),
            )
            .unwrap();
            handle(
                Request {
                    operation: "run-project".into(),
                    input: input.clone(),
                    output: output.clone(),
                    parameter: project_path.to_string_lossy().into_owned(),
                    ..Request::default()
                },
                Job::new(),
            )
            .unwrap();

            let bytes = localwright_core::read_bounded(&output, 16 * 1024 * 1024).unwrap();
            let reader =
                ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(bytes)).unwrap();
            let schema = reader.schema();
            assert_eq!(schema.field(0).name(), "group");
            assert_eq!(
                schema.field(0).data_type(),
                &DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8))
            );
            assert_eq!(
                schema.field(0).metadata()["localwright.label"],
                "Study group"
            );
            assert_eq!(schema.field(1).name(), aggregate_name);
            assert_eq!(schema.field(1).data_type(), &DataType::Float64);
            assert_eq!(schema.field(1).metadata()["localwright.unit"], "items");
            let mut batches = reader.build().unwrap();
            let batch = batches.next().unwrap().unwrap();
            assert_eq!(batch.num_rows(), 4);
            assert!(batch.column(0).is_null(2)); // Missing keys form one group.
            let aggregate = batch
                .column(1)
                .as_any()
                .downcast_ref::<arrow_array::Float64Array>()
                .unwrap();
            assert_eq!(aggregate.value(0), expected[0]);
            assert_eq!(aggregate.value(1), expected[1]);
            assert_eq!(aggregate.value(2), expected[2]);
            assert!(aggregate.is_null(3)); // All-missing numeric group remains null.
        }
    }

    #[test]
    fn basic_operations_use_typed_columns_for_parquet_and_delimited_output() {
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("basic.csv");
        std::fs::write(&input, "id,score,label\n10,2,b\n2,10,a\n1,10,c\n, ,d\n").unwrap();

        let run = |operation: &str, parameter: &str, output: &Path| {
            handle(
                Request {
                    operation: operation.into(),
                    input: input.clone(),
                    output: output.to_path_buf(),
                    parameter: parameter.into(),
                    ..Request::default()
                },
                Job::new(),
            )
            .unwrap()
        };

        let filtered = dir.path().join("filtered.parquet");
        let result = run("filter", "score=010", &filtered);
        assert!(result.preview.contains("\"rows\": 2"));
        let bytes = localwright_core::read_bounded(&filtered, 16 * 1024 * 1024).unwrap();
        let reader = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(bytes)).unwrap();
        let mut batches = reader.build().unwrap();
        let batch = batches.next().unwrap().unwrap();
        assert_eq!(
            batch
                .column(0)
                .as_any()
                .downcast_ref::<arrow_array::Int64Array>()
                .unwrap()
                .values(),
            &[2, 1]
        );

        let text_filtered = dir.path().join("text-filtered.parquet");
        run(
            "filter-contains-insensitive",
            r#"{"column":"label","value":"A"}"#,
            &text_filtered,
        );
        let bytes = localwright_core::read_bounded(&text_filtered, 16 * 1024 * 1024).unwrap();
        let reader = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(bytes)).unwrap();
        assert_eq!(reader.schema().field(2).data_type(), &DataType::Utf8);
        let mut batches = reader.build().unwrap();
        assert_eq!(batches.next().unwrap().unwrap().num_rows(), 1);

        let unique = dir.path().join("unique-by-score.parquet");
        run(
            "drop-duplicates-by-columns",
            r#"{"columns":["score"]}"#,
            &unique,
        );
        let bytes = localwright_core::read_bounded(&unique, 16 * 1024 * 1024).unwrap();
        let reader = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(bytes)).unwrap();
        let mut batches = reader.build().unwrap();
        let batch = batches.next().unwrap().unwrap();
        assert_eq!(batch.num_rows(), 3);
        let ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<arrow_array::Int64Array>()
            .unwrap();
        assert_eq!(ids.value(0), 10);
        assert_eq!(ids.value(1), 2);
        assert!(ids.is_null(2));

        let sorted = dir.path().join("sorted.parquet");
        run("sort", "id", &sorted);
        let bytes = localwright_core::read_bounded(&sorted, 16 * 1024 * 1024).unwrap();
        let reader = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(bytes)).unwrap();
        assert_eq!(reader.schema().field(0).data_type(), &DataType::Int64);
        let mut batches = reader.build().unwrap();
        let batch = batches.next().unwrap().unwrap();
        let ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<arrow_array::Int64Array>()
            .unwrap();
        assert_eq!(&ids.values()[..3], &[1, 2, 10]);
        assert!(ids.is_null(3));

        let selected = dir.path().join("selected.parquet");
        run("select-columns", "score,id", &selected);
        let bytes = localwright_core::read_bounded(&selected, 16 * 1024 * 1024).unwrap();
        let reader = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(bytes)).unwrap();
        assert_eq!(reader.schema().field(0).name(), "score");
        assert_eq!(reader.schema().field(1).name(), "id");

        let renamed = dir.path().join("renamed.parquet");
        run("rename-column", "score=response", &renamed);
        let bytes = localwright_core::read_bounded(&renamed, 16 * 1024 * 1024).unwrap();
        let reader = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(bytes)).unwrap();
        assert_eq!(reader.schema().field(1).name(), "response");
        assert_eq!(reader.schema().field(1).data_type(), &DataType::Int64);

        let delimited_output = dir.path().join("filtered.csv");
        run("filter", "score=010", &delimited_output);
        assert_eq!(
            std::fs::read_to_string(delimited_output).unwrap(),
            "id,score,label\n2,10,a\n1,10,c\n"
        );
    }

    #[test]
    fn xlsx_basic_operations_use_typed_values_and_preserve_original() {
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("source.xlsx");
        let fixture = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/table.xlsx");
        std::fs::copy(&fixture, &input).unwrap();
        let original = std::fs::read(&input).unwrap();

        let run = |operation: &str, parameter: &str, output: &Path| {
            handle(
                Request {
                    operation: operation.into(),
                    input: input.clone(),
                    output: output.to_path_buf(),
                    parameter: parameter.into(),
                    ..Request::default()
                },
                Job::new(),
            )
            .unwrap()
        };

        let filtered = dir.path().join("filtered.parquet");
        let outcome = run("filter", "x=1", &filtered);
        assert!(outcome.preview.contains("\"rows\": 1"));
        let bytes = localwright_core::read_bounded(&filtered, 16 * 1024 * 1024).unwrap();
        let reader = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(bytes)).unwrap();
        assert_eq!(reader.schema().field(1).data_type(), &DataType::Float64);
        let mut batches = reader.build().unwrap();
        let batch = batches.next().unwrap().unwrap();
        let x = batch
            .column(1)
            .as_any()
            .downcast_ref::<arrow_array::Float64Array>()
            .unwrap();
        assert_eq!(x.values(), &[1.0]);

        let filtered_csv = dir.path().join("filtered.csv");
        run("filter", "x=1", &filtered_csv);
        assert_eq!(
            std::fs::read_to_string(filtered_csv).unwrap(),
            "group,x,y\na,1,2\n"
        );

        let sorted = dir.path().join("sorted.parquet");
        run("sort", "x", &sorted);
        let bytes = localwright_core::read_bounded(&sorted, 16 * 1024 * 1024).unwrap();
        let reader = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(bytes)).unwrap();
        let mut batches = reader.build().unwrap();
        let batch = batches.next().unwrap().unwrap();
        let x = batch
            .column(1)
            .as_any()
            .downcast_ref::<arrow_array::Float64Array>()
            .unwrap();
        assert_eq!(x.values(), &[1.0, 2.0]);

        let selected = dir.path().join("selected.parquet");
        run("select-columns", "x,group", &selected);
        let bytes = localwright_core::read_bounded(&selected, 16 * 1024 * 1024).unwrap();
        let reader = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(bytes)).unwrap();
        assert_eq!(reader.schema().field(0).name(), "x");
        assert_eq!(reader.schema().field(0).data_type(), &DataType::Float64);
        assert_eq!(reader.schema().field(1).name(), "group");

        let renamed = dir.path().join("renamed.parquet");
        run("rename-column", "x=measure", &renamed);
        let bytes = localwright_core::read_bounded(&renamed, 16 * 1024 * 1024).unwrap();
        let reader = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(bytes)).unwrap();
        assert_eq!(reader.schema().field(1).name(), "measure");
        assert_eq!(reader.schema().field(1).data_type(), &DataType::Float64);
        assert_eq!(std::fs::read(&input).unwrap(), original);
    }

    #[test]
    fn xlsx_basic_filter_distinguishes_empty_text_from_blank_null() {
        use std::io::{Read, Write};
        use zip::{write::SimpleFileOptions, ZipArchive, ZipWriter};

        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("empty-vs-blank.xlsx");
        let fixture = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/table.xlsx");
        let source = std::fs::read(fixture).unwrap();
        let mut archive = ZipArchive::new(Cursor::new(source)).unwrap();
        let mut writer = ZipWriter::new(Cursor::new(Vec::new()));
        for index in 0..archive.len() {
            let mut entry = archive.by_index(index).unwrap();
            let name = entry.name().unwrap().into_owned();
            let mut content = Vec::new();
            entry.read_to_end(&mut content).unwrap();
            if name == "xl/worksheets/sheet1.xml" {
                let xml = String::from_utf8(content).unwrap();
                let xml = xml.replace("A1:C3", "A1:D3");
                let xml = xml.replace(
                    "</row><row r=\"2\">",
                    "<c r=\"D1\" t=\"inlineStr\"><is><t>note</t></is></c></row><row r=\"2\">",
                );
                let xml = xml.replace(
                    "</row><row r=\"3\">",
                    "<c r=\"D2\" t=\"inlineStr\"><is><t></t></is></c></row><row r=\"3\">",
                );
                content = xml.into_bytes();
            }
            writer
                .start_file(name, SimpleFileOptions::default())
                .unwrap();
            writer.write_all(&content).unwrap();
        }
        std::fs::write(&input, writer.finish().unwrap().into_inner()).unwrap();
        let original = std::fs::read(&input).unwrap();

        let table = typed::TypedTable::from_path(
            &input,
            None,
            typed::SchemaRequest::default(),
            &Job::new(),
        )
        .unwrap();
        assert_eq!(table.schema_report()["columns"][3]["type"], "string");
        assert_eq!(table.schema_report()["columns"][3]["missing"], 1);
        assert_eq!(table.preview_report()["preview"][0][3], "");
        assert_eq!(table.preview_report()["preview"][1][3], "");

        let workspace = handle(
            Request {
                operation: "inspect-table".into(),
                input: input.clone(),
                ..Request::default()
            },
            Job::new(),
        )
        .unwrap();
        assert!(workspace.written.is_none());
        let report: serde_json::Value = serde_json::from_str(&workspace.preview).unwrap();
        assert_eq!(report["workspace_version"], 1);
        assert_eq!(report["schema"][3]["type"], "string");
        assert_eq!(report["schema"][3]["missing"], 1);
        assert_eq!(report["rows"][0][3], "");
        assert!(report["rows"][1][3].is_null());

        let output = dir.path().join("only-blank.parquet");
        let result = handle(
            Request {
                operation: "filter".into(),
                input: input.clone(),
                output: output.clone(),
                parameter: "note=".into(),
                ..Request::default()
            },
            Job::new(),
        )
        .unwrap();
        assert!(result.preview.contains("\"rows\": 1"));
        let bytes = localwright_core::read_bounded(&output, 16 * 1024 * 1024).unwrap();
        let reader = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(bytes)).unwrap();
        let mut batches = reader.build().unwrap();
        let batch = batches.next().unwrap().unwrap();
        let note = batch
            .column(3)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(batch.num_rows(), 1);
        assert!(note.is_null(0));
        assert_eq!(std::fs::read(&input).unwrap(), original);
    }

    #[test]
    fn typed_statistics_exclude_nulls_and_reject_lossy_integer_conversion() {
        let directory = tempfile::tempdir().unwrap();
        let input = directory.path().join("observations.csv");
        let report = directory.path().join("quantiles.json");
        let original = "score,label\n1,a\n2,b\n\"\",c\n3,d\n";
        std::fs::write(&input, original).unwrap();

        let outcome = handle(
            Request {
                operation: "quantiles".into(),
                input: input.clone(),
                output: report.clone(),
                parameter: "score".into(),
                ..Request::default()
            },
            Job::new(),
        )
        .unwrap();
        let value: serde_json::Value = serde_json::from_str(&outcome.preview).unwrap();
        assert_eq!(value["n"], 3);
        assert_eq!(value["median"], 2.0);
        assert_eq!(std::fs::read_to_string(&input).unwrap(), original);
        assert_eq!(std::fs::read_to_string(report).unwrap(), outcome.preview);

        let lossy = directory.path().join("lossy.csv");
        std::fs::write(&lossy, "score\n9007199254740993\n").unwrap();
        assert!(handle(
            Request {
                operation: "standard-error".into(),
                input: lossy,
                parameter: "score".into(),
                ..Request::default()
            },
            Job::new(),
        )
        .is_err());
    }

    #[test]
    fn grouped_and_paired_statistics_use_typed_columns_and_aligned_nulls() {
        let directory = tempfile::tempdir().unwrap();
        let input = directory.path().join("groups.csv");
        std::fs::write(
            &input,
            "group,x,y\nA,1,2\nA,2,4\nB,4,8\nB,5,10\n,9,18\nA,,6\n",
        )
        .unwrap();

        let grouped = handle(
            Request {
                operation: "welch-t-test".into(),
                input: input.clone(),
                parameter: "group,x".into(),
                ..Request::default()
            },
            Job::new(),
        )
        .unwrap();
        let grouped: serde_json::Value = serde_json::from_str(&grouped.preview).unwrap();
        assert_eq!(grouped["n_first"], 2);
        assert_eq!(grouped["n_second"], 2);

        let paired = handle(
            Request {
                operation: "paired-t-test".into(),
                input: input.clone(),
                parameter: "x,y".into(),
                ..Request::default()
            },
            Job::new(),
        )
        .unwrap();
        let paired: serde_json::Value = serde_json::from_str(&paired.preview).unwrap();
        assert_eq!(paired["n_pairs"], 5);

        let invalid = directory.path().join("not-numeric.csv");
        std::fs::write(&invalid, "label\nalpha\nbeta\n").unwrap();
        assert!(handle(
            Request {
                operation: "quantiles".into(),
                input: invalid,
                parameter: "label".into(),
                ..Request::default()
            },
            Job::new(),
        )
        .is_err());
    }

    #[test]
    fn basic_typed_sort_accepts_supported_parquet_input() {
        let dir = tempfile::tempdir().unwrap();
        let source = dir.path().join("source.parquet");
        let output = dir.path().join("sorted.parquet");
        let text = validate(
            vec!["id".into(), "value".into()],
            vec![vec!["10".into(), "a".into()], vec!["2".into(), "b".into()]],
        )
        .unwrap();
        typed::TypedTable::infer(&text, typed::SchemaRequest::default(), &Job::new())
            .unwrap()
            .write_parquet(&source, &Job::new())
            .unwrap();
        handle(
            Request {
                operation: "sort".into(),
                input: source,
                output: output.clone(),
                parameter: "id".into(),
                ..Request::default()
            },
            Job::new(),
        )
        .unwrap();
        let bytes = localwright_core::read_bounded(&output, 16 * 1024 * 1024).unwrap();
        let reader = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(bytes)).unwrap();
        let mut batches = reader.build().unwrap();
        let batch = batches.next().unwrap().unwrap();
        let ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<arrow_array::Int64Array>()
            .unwrap();
        assert_eq!(ids.values(), &[2, 10]);
    }

    #[test]
    fn typed_group_sum_overflow_does_not_create_output() {
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("overflow.csv");
        let project_path = dir.path().join("overflow.json");
        let output = dir.path().join("overflow.parquet");
        std::fs::write(&input, "group,value\na,1e308\na,1e308\n").unwrap();
        std::fs::write(
            &project_path,
            r#"{
                "schema_version": 1,
                "typed_schema": {"overrides": {"group": "categorical", "value": "float64"}},
                "steps": [{"operation": "group-sum", "group_column": "group", "value_column": "value"}]
            }"#,
        )
        .unwrap();
        let error = handle(
            Request {
                operation: "run-project".into(),
                input,
                output: output.clone(),
                parameter: project_path.to_string_lossy().into_owned(),
                ..Request::default()
            },
            Job::new(),
        )
        .unwrap_err();
        assert!(error.message.contains("Sum overflow"));
        assert!(!output.exists());
    }

    #[test]
    fn typed_project_numeric_expression_failure_does_not_write_output() {
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("expression-input.csv");
        let project_path = dir.path().join("expression-project.json");
        let output = dir.path().join("expression-result.parquet");
        std::fs::write(&input, "value\n4\n").unwrap();
        std::fs::write(
            &project_path,
            r#"{
                "schema_version": 1,
                "typed_schema": {},
                "steps": [{
                    "operation": "derive-numeric-column",
                    "name": "quotient",
                    "expression": {
                        "op": "divide",
                        "left": {"op": "column", "name": "value"},
                        "right": {"op": "literal", "value": 0.0}
                    }
                }]
            }"#,
        )
        .unwrap();
        let error = handle(
            Request {
                operation: "run-project".into(),
                input,
                output: output.clone(),
                parameter: project_path.to_string_lossy().into_owned(),
                ..Request::default()
            },
            Job::new(),
        )
        .unwrap_err();
        assert!(error.message.contains("division by zero"));
        assert!(!output.exists());
    }

    #[test]
    fn typed_steps_require_opt_in_without_changing_legacy_project_behavior() {
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("input.csv");
        let project_path = dir.path().join("project.json");
        let output = dir.path().join("result.csv");
        std::fs::write(&input, "score\n10\n").unwrap();
        std::fs::write(
            &project_path,
            r#"{
                "schema_version": 1,
                "steps": [{
                    "operation": "filter-compare",
                    "column": "score",
                    "comparison": "gte",
                    "value": "10"
                }]
            }"#,
        )
        .unwrap();
        let error = handle(
            Request {
                operation: "run-project".into(),
                input,
                output: output.clone(),
                parameter: project_path.to_string_lossy().into_owned(),
                ..Request::default()
            },
            Job::new(),
        )
        .unwrap_err();
        assert!(error
            .message
            .contains("require a project with typed_schema"));
        assert!(!output.exists());
    }

    #[test]
    fn version_two_projects_infer_typed_schema_without_explicit_overrides() {
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("input.csv");
        let project_path = dir.path().join("project.json");
        let output = dir.path().join("result.parquet");
        std::fs::write(&input, "score,label\n010,a\n2,b\n").unwrap();
        std::fs::write(
            &project_path,
            r#"{
                "schema_version": 2,
                "steps": [{
                    "operation": "filter-compare",
                    "column": "score",
                    "comparison": "gte",
                    "value": "10"
                }]
            }"#,
        )
        .unwrap();

        let outcome = handle(
            Request {
                operation: "run-project".into(),
                input,
                output: output.clone(),
                parameter: project_path.to_string_lossy().into_owned(),
                ..Request::default()
            },
            Job::new(),
        )
        .unwrap();
        assert_eq!(outcome.written.as_deref(), Some(output.as_path()));

        let builder =
            ParquetRecordBatchReaderBuilder::try_new(std::fs::File::open(output).unwrap()).unwrap();
        assert_eq!(builder.schema().field(0).data_type(), &DataType::Int64);
        let batches = builder
            .build()
            .unwrap()
            .collect::<std::result::Result<Vec<_>, _>>()
            .unwrap();
        assert_eq!(batches[0].num_rows(), 1);
        assert_eq!(
            batches[0]
                .column(0)
                .as_any()
                .downcast_ref::<arrow_array::Int64Array>()
                .unwrap()
                .value(0),
            10
        );
    }

    #[test]
    fn masks_only_nonempty_values_of_the_selected_column() {
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("input.csv");
        let output = dir.path().join("masked.csv");
        let original = "name,category\nAda,A\n,B\n ,C\n";
        std::fs::write(&input, original).unwrap();
        let request = Request {
            operation: "mask-column".into(),
            input: input.clone(),
            output: output.clone(),
            parameter: "name".into(),
            ..Request::default()
        };
        let result = handle(request.clone(), Job::new()).unwrap();
        assert!(result
            .warnings
            .iter()
            .any(|warning| warning.contains("blank patterns")));
        assert!(!result.preview.contains("Ada"));
        assert_eq!(
            std::fs::read_to_string(&output).unwrap(),
            "name,category\n[MASKED],A\n,B\n[MASKED],C\n"
        );
        assert_eq!(std::fs::read_to_string(&input).unwrap(), original);
        assert!(handle(request, Job::new()).is_err());
    }

    #[test]
    fn writes_a_vector_line_chart_in_table_order() {
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("series.csv");
        let output = dir.path().join("series.svg");
        std::fs::write(&input, "x,y\n3,0\n1,5\n2,2.5\n4,\n").unwrap();
        let result = handle(
            Request {
                operation: "line-chart".into(),
                input,
                output: output.clone(),
                parameter: "x,y".into(),
                ..Request::default()
            },
            Job::new(),
        )
        .unwrap();
        assert!(result.preview.contains("3 complete cases"));
        let chart = std::fs::read_to_string(output).unwrap();
        assert!(chart.contains(r#"points=" 776.000,534.000 72.000,40.000 424.000,287.000""#));
        assert!(chart.contains(">x</text>"));
        assert!(chart.contains(">y</text>"));
        assert!(!chart.contains("<image"));
    }

    #[test]
    fn scientific_figure_accepts_validated_labels_from_json() {
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("series.csv");
        let output = dir.path().join("series.svg");
        std::fs::write(&input, "x,y\n1,2\n2,3\n").unwrap();
        handle(
            Request {
                operation: "scatter".into(),
                input,
                output: output.clone(),
                parameter: r#"{"x":"x","y":"y","title":"Group <A>","x_axis":"Time (s)","y_axis":"Value <m>"}"#.into(),
                ..Request::default()
            },
            Job::new(),
        )
        .unwrap();
        let chart = std::fs::read_to_string(output).unwrap();
        assert!(chart.contains("Group &lt;A&gt;"));
        assert!(chart.contains("Time (s)"));
        assert!(chart.contains("Value &lt;m&gt;"));
    }

    #[test]
    fn scientific_scalar_color_scatter_exports_accessible_svg_and_physical_pdf() {
        let directory = tempfile::tempdir().unwrap();
        let input = directory.path().join("measurements.csv");
        let svg_path = directory.path().join("temperature.svg");
        let pdf_path = directory.path().join("temperature.pdf");
        let source = b"time,response,temperature\n1,5,10\n2,10,20\n3,8,30\n,2,40\n4,,50\n";
        std::fs::write(&input, source).unwrap();
        let parameter = r#"{"x":"time","y":"response","value":"temperature","palette":"cividis","title":"Response by temperature","x_axis":"Time (s)","y_axis":"Response (units)","colorbar_label":"Temperature (C)","minimum":0,"maximum":50,"x_scale":"log10","tick_count":3,"tick_format":{"format":"scientific","significant_digits":2},"colorbar_tick_count":4,"width_mm":210,"height_mm":148}"#;
        let result = handle(
            Request {
                operation: "colored-scatter".into(),
                input: input.clone(),
                output: svg_path.clone(),
                parameter: parameter.into(),
                ..Request::default()
            },
            Job::new(),
        )
        .unwrap();
        assert!(result.preview.contains("3 complete cases"));
        let svg = std::fs::read_to_string(&svg_path).unwrap();
        assert!(svg.contains("cividis palette"));
        assert!(svg.contains("Temperature (C) colorbar for cividis palette"));
        assert!(svg.contains("Time (s)"));
        assert!(svg.contains("Response (units)"));
        assert!(svg.contains("1.0e0"));
        assert_eq!(svg.matches("<circle").count(), 3);
        assert_eq!(std::fs::read(&input).unwrap(), source);

        let pdf_result = handle(
            Request {
                operation: "colored-scatter".into(),
                input: input.clone(),
                output: pdf_path.clone(),
                parameter: parameter.into(),
                ..Request::default()
            },
            Job::new(),
        )
        .unwrap();
        assert!(pdf_result.preview.contains("3 complete cases"));
        assert!(std::fs::read(&pdf_path).unwrap().starts_with(b"%PDF-"));
        let pdf_before = std::fs::read(&pdf_path).unwrap();
        assert!(handle(
            Request {
                operation: "colored-scatter".into(),
                input: input.clone(),
                output: pdf_path.clone(),
                parameter: parameter.into(),
                ..Request::default()
            },
            Job::new(),
        )
        .is_err());
        assert_eq!(std::fs::read(&pdf_path).unwrap(), pdf_before);
        assert_eq!(std::fs::read(input).unwrap(), source);
    }

    #[test]
    fn scientific_scalar_color_scatter_rejects_invalid_palette_settings_before_output() {
        let directory = tempfile::tempdir().unwrap();
        let input = directory.path().join("values.csv");
        std::fs::write(&input, "x,y,value\n1,2,-1\n2,3,0\n3,4,1\n").unwrap();
        let output = directory.path().join("diverging.svg");
        let result = handle(
            Request {
                operation: "colored-scatter".into(),
                input,
                output: output.clone(),
                parameter: r#"{"x":"x","y":"y","value":"value","palette":"vik"}"#.into(),
                ..Request::default()
            },
            Job::new(),
        )
        .unwrap_err();
        assert!(result.message.contains("center"));
        assert!(!output.exists());
    }

    #[test]
    fn configured_single_series_axes_emit_log_ticks_and_preserve_settings() {
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("log-series.csv");
        let output = dir.path().join("log-series.svg");
        std::fs::write(&input, "x,y\n1,1\n10,100\n100,10000\n").unwrap();
        let result = handle(
            Request {
                operation: "line-chart".into(),
                input,
                output: output.clone(),
                parameter: r#"{"x":"x","y":"y","title":"Growth","x_axis":"Time (s)","y_axis":"Count (items)","x_scale":"log10","y_scale":"log10","tick_count":3,"tick_format":{"format":"scientific","significant_digits":2},"show_legend":false}"#.into(),
                ..Request::default()
            },
            Job::new(),
        )
        .unwrap();
        assert!(result.preview.contains("3 complete cases"));
        let chart = std::fs::read_to_string(output).unwrap();
        assert!(chart.contains("1.0e0"));
        assert!(chart.contains("1.0e2"));
        assert!(chart.contains("Time (s)"));
        assert!(chart.contains("Count (items)"));
        assert!(!chart.contains("aria-label=\"Legend\""));
    }

    #[test]
    fn configured_figure_rejects_nonpositive_log_data_and_invalid_tick_settings() {
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("invalid-log.csv");
        std::fs::write(&input, "x,y\n0,1\n2,3\n").unwrap();
        let output = dir.path().join("invalid-log.svg");
        let log_error = handle(
            Request {
                operation: "scatter".into(),
                input: input.clone(),
                output: output.clone(),
                parameter: r#"{"x":"x","y":"y","x_scale":"log10"}"#.into(),
                ..Request::default()
            },
            Job::new(),
        )
        .unwrap_err();
        assert!(log_error.message.contains("strictly positive"));
        assert!(!output.exists());

        std::fs::write(&input, "x,y\n1,1\n2,3\n").unwrap();
        let tick_error = handle(
            Request {
                operation: "scatter".into(),
                input,
                output: output.clone(),
                parameter: r#"{"x":"x","y":"y","tick_count":1}"#.into(),
                ..Request::default()
            },
            Job::new(),
        )
        .unwrap_err();
        assert!(tick_error.message.contains("tick count"));
        assert!(!output.exists());
    }

    #[test]
    fn multi_series_figure_uses_licensed_palette_markers_and_legend() {
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("series.csv");
        let output = dir.path().join("series.svg");
        std::fs::write(&input, "time,control,treatment\n1,1,2\n10,2,4\n100,,6\n").unwrap();
        let result = handle(
            Request {
                operation: "line-chart".into(),
                input,
                output: output.clone(),
                parameter: r#"{"x":"time","series":["control","treatment"],"title":"Trial","x_axis":"Time (s)","y_axis":"Value","x_scale":"log10","y_scale":"log10","tick_count":3,"tick_format":{"format":"scientific","significant_digits":2}}"#.into(),
                ..Request::default()
            },
            Job::new(),
        )
        .unwrap();
        assert!(result.preview.contains("5 complete series cases"));
        let chart = std::fs::read_to_string(output).unwrap();
        assert!(chart.contains("control"));
        assert!(chart.contains("treatment"));
        assert!(chart.contains("Time (s)"));
        assert!(chart.contains("Value"));
        assert!(chart.contains("1.0e0"));
        assert!(chart.contains("1.0e2"));
        assert!(!chart.contains("<image"));
        let palette = localwright_core::palettes::palette("batlowS").unwrap();
        let expected_first = palette
            .series_style_on_white(0, localwright_core::figure::Marker::Circle, false)
            .unwrap()
            .color;
        let expected_second = palette
            .series_style_on_white(1, localwright_core::figure::Marker::Square, true)
            .unwrap()
            .color;
        assert!(chart.contains(expected_first));
        assert!(chart.contains(expected_second));
        assert!(chart.contains("<circle"));
        assert!(chart.contains("stroke-dasharray"));

        let scatter = dir.path().join("scatter.svg");
        handle(
            Request {
                operation: "scatter".into(),
                input: dir.path().join("series.csv"),
                output: scatter.clone(),
                parameter: r#"{"x":"time","series":["control","treatment"],"palette":"batlowS","x_scale":"log10","tick_count":3,"tick_format":{"format":"scientific","significant_digits":2}}"#
                    .into(),
                ..Request::default()
            },
            Job::new(),
        )
        .unwrap();
        let scatter_svg = std::fs::read_to_string(scatter).unwrap();
        assert!(scatter_svg.contains("control"));
        assert!(scatter_svg.contains("treatment"));
        assert!(scatter_svg.contains(expected_first));
        assert!(scatter_svg.contains(expected_second));
        assert!(scatter_svg.contains("1.0e0"));
    }

    #[test]
    fn uncertainty_chart_renders_complete_intervals_and_preserves_source() {
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("uncertainty.csv");
        let output = dir.path().join("uncertainty.svg");
        let source = "dose,mean,lower,upper\n0,1,0.5,1.5\n1,2,1.5,2.5\n2,,,\n";
        std::fs::write(&input, source).unwrap();
        let result = handle(
            Request {
                operation: "error-bar-chart".into(),
                input: input.clone(),
                output: output.clone(),
                parameter: r#"{"x":"dose","series":[{"label":"Treatment","estimate":"mean","lower":"lower","upper":"upper"}],"palette":"batlowS","title":"Estimate","x_axis":"Dose","y_axis":"Mean and 95% CI"}"#.into(),
                ..Request::default()
            },
            Job::new(),
        )
        .unwrap();
        assert!(result
            .preview
            .contains("2 estimate and uncertainty intervals"));
        let chart = std::fs::read_to_string(&output).unwrap();
        assert!(chart.contains("vertical bars show supplied lower and upper bounds"));
        assert!(chart.contains("Mean and 95% CI"));
        assert_eq!(chart.matches("stroke-width=\"1.5\"").count(), 2);
        assert_eq!(std::fs::read_to_string(&input).unwrap(), source);
        assert!(handle(
            Request {
                operation: "error-bar-chart".into(),
                input,
                output,
                parameter: r#"{"x":"dose","series":[{"label":"Treatment","estimate":"mean","lower":"lower","upper":"upper"}]}"#.into(),
                ..Request::default()
            },
            Job::new(),
        )
        .is_err());
    }

    #[test]
    fn uncertainty_chart_rejects_inverted_bounds_without_creating_output() {
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("invalid-uncertainty.csv");
        let output = dir.path().join("invalid-uncertainty.svg");
        std::fs::write(&input, "x,mean,lower,upper\n0,1,1.5,0.5\n1,2,1,3\n").unwrap();
        let error = handle(
            Request {
                operation: "error-bar-chart".into(),
                input,
                output: output.clone(),
                parameter: r#"{"x":"x","series":[{"label":"Series","estimate":"mean","lower":"lower","upper":"upper"}]}"#.into(),
                ..Request::default()
            },
            Job::new(),
        )
        .unwrap_err();
        assert!(error.message.contains("do not contain the estimate"));
        assert!(!output.exists());
    }

    #[test]
    fn configured_uncertainty_chart_uses_log_axes_and_tick_controls() {
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("log-uncertainty.csv");
        let output = dir.path().join("log-uncertainty.svg");
        std::fs::write(&input, "dose,mean,lower,upper\n1,2,1,3\n100,100,80,120\n").unwrap();
        handle(
            Request {
                operation: "error-bar-chart".into(),
                input,
                output: output.clone(),
                parameter: r#"{"x":"dose","series":[{"label":"Treatment","estimate":"mean","lower":"lower","upper":"upper"}],"x_axis":"Dose (mg)","y_axis":"Mean (units)","x_scale":"log10","y_scale":"log10","tick_count":3,"tick_format":{"format":"scientific","significant_digits":2},"show_legend":true}"#.into(),
                ..Request::default()
            },
            Job::new(),
        )
        .unwrap();
        let chart = std::fs::read_to_string(output).unwrap();
        assert!(chart.contains("1.0e0"));
        assert!(chart.contains("1.0e2"));
        assert!(chart.contains("Dose (mg)"));
        assert!(chart.contains("Mean (units)"));
        assert!(chart.contains("aria-label=\"Legend\""));
    }

    #[test]
    fn scientific_figure_exports_single_and_multi_series_pdf_without_overwrite() {
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("series.csv");
        std::fs::write(&input, "time,control,treatment\n0,1,2\n1,2,4\n2,3,6\n").unwrap();

        let single = dir.path().join("single.pdf");
        handle(
            Request {
                operation: "scatter".into(),
                input: input.clone(),
                output: single.clone(),
                parameter:
                    r#"{"x":"time","y":"control","title":"Control","width_mm":180,"height_mm":120}"#
                        .into(),
                ..Request::default()
            },
            Job::new(),
        )
        .unwrap();
        let single_bytes = std::fs::read(&single).unwrap();
        assert!(single_bytes.starts_with(b"%PDF-"));

        let multi = dir.path().join("multi.pdf");
        handle(
            Request {
                operation: "line-chart".into(),
                input: input.clone(),
                output: multi.clone(),
                parameter: r#"{"x":"time","series":["control","treatment"],"title":"Trial","width_mm":210,"height_mm":148,"tick_count":3,"tick_format":{"format":"fixed","decimals":1}}"#.into(),
                ..Request::default()
            },
            Job::new(),
        )
        .unwrap();
        let multi_bytes = std::fs::read(&multi).unwrap();
        assert!(multi_bytes.starts_with(b"%PDF-"));
        assert!(handle(
            Request {
                operation: "line-chart".into(),
                input: input.clone(),
                output: multi.clone(),
                parameter: r#"{"x":"time","series":["control","treatment"]}"#.into(),
                ..Request::default()
            },
            Job::new(),
        )
        .is_err());
        assert_eq!(std::fs::read(&multi).unwrap(), multi_bytes);

        let invalid = dir.path().join("invalid.pdf");
        assert!(handle(
            Request {
                operation: "scatter".into(),
                input,
                output: invalid.clone(),
                parameter: r#"{"x":"time","y":"control","width_mm":10}"#.into(),
                ..Request::default()
            },
            Job::new(),
        )
        .is_err());
        assert!(!invalid.exists());
    }

    #[test]
    fn correlation_uses_only_complete_pairs() {
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("pairs.csv");
        std::fs::write(&input, "x,y,constant\n1,6,1\n2,4,1\n3,2,1\n4,,1\n").unwrap();
        let request = |parameter: &str| Request {
            operation: "correlation".into(),
            input: input.clone(),
            parameter: parameter.into(),
            ..Request::default()
        };
        let outcome = handle(request("x,y"), Job::new()).unwrap();
        let report: serde_json::Value = serde_json::from_str(&outcome.preview).unwrap();
        assert_eq!(report["n"], 3);
        assert_eq!(report["excluded_blank_pairs"], 1);
        assert!((report["r"].as_f64().unwrap() + 1.0).abs() < 1e-12);
        assert!(handle(request("x,constant"), Job::new()).is_err());
    }

    #[test]
    fn fits_ordinary_least_squares_and_handles_constant_columns() {
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("fit.csv");
        std::fs::write(&input, "x,y,constant\n1,2,4\n2,4,4\n3,7,4\n4,,4\n").unwrap();
        let fit = |parameter: &str| {
            handle(
                Request {
                    operation: "linear-regression".into(),
                    input: input.clone(),
                    parameter: parameter.into(),
                    ..Request::default()
                },
                Job::new(),
            )
        };
        let report: serde_json::Value = serde_json::from_str(&fit("x,y").unwrap().preview).unwrap();
        assert_eq!(report["n"], 3);
        assert_eq!(report["excluded_blank_pairs"], 1);
        assert!((report["intercept"].as_f64().unwrap() + 2.0 / 3.0).abs() < 1e-12);
        assert!((report["slope"].as_f64().unwrap() - 2.5).abs() < 1e-12);
        assert!((report["r_squared"].as_f64().unwrap() - 75.0 / 76.0).abs() < 1e-12);
        let constant: serde_json::Value =
            serde_json::from_str(&fit("x,constant").unwrap().preview).unwrap();
        assert_eq!(constant["slope"], 0.0);
        assert_eq!(constant["intercept"], 4.0);
        assert!(constant["r_squared"].is_null());
        assert!(fit("constant,y").is_err());
    }

    #[test]
    fn sort_is_stable_and_deduplication_keeps_first_row() {
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("rows.csv");
        std::fs::write(&input, "key,name\nb,B\na,First\na,Second\na,First\n").unwrap();
        for (operation, parameter, expected) in [
            ("sort", "key", "key,name\na,First\na,Second\na,First\nb,B\n"),
            ("deduplicate", "", "key,name\nb,B\na,First\na,Second\n"),
        ] {
            let output = dir.path().join(format!("{operation}.csv"));
            let request = Request {
                operation: operation.into(),
                input: input.clone(),
                output: output.clone(),
                parameter: parameter.into(),
                ..Request::default()
            };
            handle(request.clone(), Job::new()).unwrap();
            assert_eq!(std::fs::read_to_string(&output).unwrap(), expected);
            assert!(handle(request, Job::new()).is_err());
        }
    }

    #[test]
    fn tsv_preserves_quoted_tabs_and_unicode() {
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("source.tsv");
        let output = dir.path().join("copy.tsv");
        std::fs::write(&input, "name\tvalue\nCafé\t\"a\tb\"\n").unwrap();
        let table = load(&input, None, &Job::new()).unwrap();
        assert_eq!(table.headers, ["name", "value"]);
        assert_eq!(table.rows[0], ["Café", "a\tb"]);
        export(&table, &output, &Job::new()).unwrap();
        let imported = load(&output, None, &Job::new()).unwrap();
        assert_eq!(imported.headers, table.headers);
        assert_eq!(imported.rows, table.rows);
    }

    #[test]
    fn schema_inspection_is_user_routed_and_never_modifies_source() {
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("measurements.csv");
        let output = dir.path().join("schema.json");
        let original = "score,site\n1.5,north\n2.5,south\n, north \n";
        std::fs::write(&input, original).unwrap();
        let request = Request {
            operation: "inspect-schema".into(),
            input: input.clone(),
            output: output.clone(),
            parameter: r#"{"overrides":{"score":"float64","site":"categorical"},"metadata":{"score":{"label":"Response","unit":"points"}}}"#.into(),
            ..Request::default()
        };
        let outcome = handle(request.clone(), Job::new()).unwrap();
        let report: serde_json::Value = serde_json::from_str(&outcome.preview).unwrap();
        assert_eq!(report["rows"], 3);
        assert_eq!(report["columns"][0]["type"], "float64");
        assert_eq!(report["columns"][0]["missing"], 1);
        assert_eq!(report["columns"][0]["unit"], "points");
        assert_eq!(report["columns"][1]["categories"], 3);
        assert_eq!(std::fs::read_to_string(&input).unwrap(), original);
        assert_eq!(std::fs::read_to_string(&output).unwrap(), outcome.preview);

        assert!(handle(request, Job::new()).is_err());
        assert_eq!(std::fs::read_to_string(&output).unwrap(), outcome.preview);
    }

    #[test]
    fn typed_parquet_export_roundtrips_arrow_types_nulls_and_metadata() {
        let directory = tempfile::tempdir().unwrap();
        let input = directory.path().join("typed.csv");
        let output = directory.path().join("typed.parquet");
        let source = concat!(
            "active,count,large,score,date,time,when,group,note,empty\n",
            "yes,-2,18446744073709551615,1.25,2024-02-29,12:30:01.25,2024-02-29T12:30:01+02:30,A,hello,\n",
            "no,4,8,2.5,2025-01-01,00:00:00,2025-01-01T00:00:00Z,B,world,\n",
        );
        std::fs::write(&input, source).unwrap();
        let outcome = handle(
            Request {
                operation: "export-typed-parquet".into(),
                input: input.clone(),
                output: output.clone(),
                parameter: r#"{"overrides":{"group":"categorical"},"metadata":{"score":{"label":"Measured score","unit":"points"}}}"#.into(),
                ..Request::default()
            },
            Job::new(),
        )
        .unwrap();
        assert_eq!(outcome.written, Some(output.clone()));
        assert_eq!(std::fs::read_to_string(&input).unwrap(), source);

        let bytes = localwright_core::read_bounded(&output, 16 * 1024 * 1024).unwrap();
        let reader = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(bytes)).unwrap();
        let schema = reader.schema();
        assert_eq!(schema.field(0).data_type(), &DataType::Boolean);
        assert_eq!(schema.field(1).data_type(), &DataType::Int64);
        assert_eq!(schema.field(2).data_type(), &DataType::UInt64);
        assert_eq!(schema.field(3).data_type(), &DataType::Float64);
        assert_eq!(schema.field(4).data_type(), &DataType::Date32);
        assert_eq!(
            schema.field(5).data_type(),
            &DataType::Time64(arrow_schema::TimeUnit::Nanosecond)
        );
        assert!(matches!(
            schema.field(6).data_type(),
            DataType::Timestamp(arrow_schema::TimeUnit::Nanosecond, Some(_))
        ));
        assert!(matches!(
            schema.field(7).data_type(),
            DataType::Dictionary(_, _)
        ));
        assert_eq!(
            schema.field(3).metadata()["localwright.label"],
            "Measured score"
        );
        assert_eq!(schema.field(3).metadata()["localwright.unit"], "points");

        let imported = load(&output, None, &Job::new()).unwrap();
        assert_eq!(
            imported.headers,
            [
                "active", "count", "large", "score", "date", "time", "when", "group", "note",
                "empty"
            ]
        );
        assert_eq!(imported.rows[0][2], "18446744073709551615");
        assert_eq!(imported.rows[0][4], "2024-02-29");
        assert_eq!(imported.rows[0][7], "A");
        assert_eq!(imported.rows[0][9], "");
        assert!(handle(
            Request {
                operation: "export-typed-parquet".into(),
                input,
                output,
                ..Request::default()
            },
            Job::new(),
        )
        .is_err());
    }

    #[test]
    fn formula_guard() {
        assert_eq!(safe(" =1+1"), "' =1+1");
    }
}
