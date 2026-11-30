use crate::{validate_headers, Table, MAX_BYTES, MAX_CELLS, MAX_COLS};
use arrow_array::{
    types::Int32Type, Array, ArrayRef, BooleanArray, Date32Array, DictionaryArray, Float64Array,
    Int32Array, Int64Array, StringArray, Time64NanosecondArray, TimestampNanosecondArray,
    UInt64Array,
};
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use localwright_core::{read_bounded, write_new, Error, ErrorKind, Job, Result};
use parquet::arrow::{arrow_reader::ParquetRecordBatchReaderBuilder, ArrowWriter, ProjectionMask};
use rusqlite::{params, Connection};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, HashMap},
    fs::File,
    hash::{BuildHasher, Hash, Hasher},
    io::{self, BufReader, BufWriter, Cursor, Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
    sync::Arc,
};

const MAX_SCHEMA_PARAMETER_BYTES: usize = 16 * 1024;
const MAX_METADATA_CHARS: usize = 256;
const MAX_EXAMPLE_CHARS: usize = 128;
const MAX_WORKSPACE_TEXT_CHARS: usize = 255;
const MAX_WORKSPACE_QUERY_BYTES: usize = 16 * 1024;
const MAX_WORKSPACE_QUERY_FILTERS: usize = 8;
const MAX_WORKSPACE_PAGE_ROWS: usize = 100;
const MAX_WORKSPACE_STREAM_BYTES: u64 = 256 * 1024 * 1024;
const MAX_WORKSPACE_RECORD_BYTES: usize = 8 * 1024 * 1024;
const MAX_WORKSPACE_SORT_CHUNK_BYTES: usize = 8 * 1024 * 1024;
const MAX_WORKSPACE_SORT_SPOOL_BYTES: u64 = 1024 * 1024 * 1024;
const MAX_WORKSPACE_SORT_RUNS: usize = 64;
const MAX_WORKSPACE_SORT_SCALAR_BYTES: usize = MAX_WORKSPACE_RECORD_BYTES;
const MAX_WORKSPACE_SORT_ROWS: usize = 2_000_000;
const MAX_WORKSPACE_CATEGORY_BYTES: usize = 32 * 1024 * 1024;
const MAX_WORKSPACE_CATEGORY_VALUES: usize = 100_000;
const INSERTED_EDITOR_ROW_ID: u64 = 1 << 63;
const MAX_GROUP_SUMMARY_STREAM_BYTES: u64 = 256 * 1024 * 1024;
const MAX_STREAM_EXPORT_ROWS: u64 = 2_000_000;
const MAX_STREAM_EXPORT_OUTPUT_BYTES: u64 = 256 * 1024 * 1024;
const MAX_STREAM_TYPED_BATCH_BYTES: usize = 8 * 1024 * 1024;
const MAX_STREAM_TYPED_OUTPUT_BYTES: u64 = 512 * 1024 * 1024;
const MAX_STREAM_STRING_BATCH_BYTES: usize = 32 * 1024 * 1024;
const MAX_STREAM_GROUPS: usize = 100_000;
const MAX_STREAM_GROUPED_STATE_BYTES: usize = 64 * 1024 * 1024;
const DEFAULT_STREAM_GROUP_MEMORY_BYTES: usize = MAX_STREAM_GROUPED_STATE_BYTES;
const DEFAULT_STREAM_GROUP_TEMP_BYTES: u64 = 1024 * 1024 * 1024;
const MIN_STREAM_GROUP_MEMORY_BYTES: usize = 1024 * 1024;
const MAX_STREAM_GROUP_MEMORY_BYTES: usize = 256 * 1024 * 1024;
const MAX_STREAM_GROUP_TEMP_BYTES: u64 = 4 * 1024 * 1024 * 1024;
const MAX_STREAM_JOIN_INPUT_BYTES: u64 = 2 * 1024 * 1024 * 1024;
const MAX_STREAM_JOIN_INPUT_ROWS: u64 = 2_000_000;
const MAX_STREAM_JOIN_OUTPUT_ROWS: u64 = 2_000_000;
const MAX_STREAM_JOIN_ROW_BYTES: usize = 8 * 1024 * 1024;
const DEFAULT_STREAM_JOIN_MEMORY_BYTES: usize = 64 * 1024 * 1024;
const MIN_STREAM_JOIN_MEMORY_BYTES: usize = 8 * 1024 * 1024;
const MAX_STREAM_JOIN_MEMORY_BYTES: usize = 256 * 1024 * 1024;
const DEFAULT_STREAM_JOIN_TEMP_BYTES: u64 = 1024 * 1024 * 1024;
const MIN_STREAM_JOIN_TEMP_BYTES: u64 = 8 * 1024 * 1024;
const MIN_STREAM_JOIN_DATABASE_BYTES: u64 = 16 * 1024;
const MAX_STREAM_JOIN_TEMP_BYTES: u64 = 4 * 1024 * 1024 * 1024;
const STREAM_JOIN_BATCH_ROWS: usize = 1_024;
const STREAM_GROUP_OUTPUT_BATCH_ROWS: usize = 8_192;
const STREAM_AGGREGATE_STATE_VERSION: u8 = 1;

// serde_json's portable JSON number range is narrower than these accumulators.
// Serialize wide integer sums as decimal strings so spill/reload never rounds.
mod stream_wide_integer {
    use serde::{de::Error as _, Deserialize, Deserializer, Serializer};

    pub(crate) mod i128_value {
        use super::*;
        pub(crate) fn serialize<S>(value: &i128, serializer: S) -> Result<S::Ok, S::Error>
        where
            S: Serializer,
        {
            serializer.serialize_str(&value.to_string())
        }
        pub(crate) fn deserialize<'de, D>(deserializer: D) -> Result<i128, D::Error>
        where
            D: Deserializer<'de>,
        {
            String::deserialize(deserializer)?
                .parse()
                .map_err(D::Error::custom)
        }
    }

    pub(crate) mod u128_value {
        use super::*;
        pub(crate) fn serialize<S>(value: &u128, serializer: S) -> Result<S::Ok, S::Error>
        where
            S: Serializer,
        {
            serializer.serialize_str(&value.to_string())
        }
        pub(crate) fn deserialize<'de, D>(deserializer: D) -> Result<u128, D::Error>
        where
            D: Deserializer<'de>,
        {
            String::deserialize(deserializer)?
                .parse()
                .map_err(D::Error::custom)
        }
    }
}

fn default_stream_group_memory_bytes() -> usize {
    DEFAULT_STREAM_GROUP_MEMORY_BYTES
}

fn default_stream_group_temp_bytes() -> u64 {
    DEFAULT_STREAM_GROUP_TEMP_BYTES
}

fn default_stream_join_memory_bytes() -> usize {
    DEFAULT_STREAM_JOIN_MEMORY_BYTES
}

fn default_stream_join_temp_bytes() -> u64 {
    DEFAULT_STREAM_JOIN_TEMP_BYTES
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct StreamExportRequest {
    columns: Vec<String>,
    #[serde(default)]
    filters: Vec<WorkspaceFilter>,
}

struct OutputLimitWriter<'a> {
    file: &'a mut File,
    bytes_written: u64,
    max_bytes: u64,
    exceeded: bool,
}

enum StreamingQuerySink<'a> {
    Parquet(ArrowWriter<OutputLimitWriter<'a>>),
    Delimited(csv::Writer<OutputLimitWriter<'a>>),
}

fn arrow_value_is_text(data_type: &DataType) -> bool {
    match data_type {
        DataType::Utf8 | DataType::LargeUtf8 => true,
        DataType::Dictionary(_, value_type) => arrow_value_is_text(value_type),
        _ => false,
    }
}

impl StreamingQuerySink<'_> {
    fn write_batch(&mut self, batch: &arrow_array::RecordBatch) -> Result<()> {
        match self {
            Self::Parquet(writer) => writer.write(batch).map_err(|error| {
                if writer.inner().exceeded {
                    Error::new(
                        ErrorKind::Limit,
                        "Streaming output exceeds the 512 MiB limit",
                    )
                } else {
                    Error::input(error.to_string())
                }
            }),
            Self::Delimited(writer) => {
                let mut string_columns = Vec::with_capacity(batch.num_columns());
                for column in batch.columns() {
                    let array = arrow_cast::cast(column, &DataType::Utf8).map_err(|error| {
                        Error::input(format!("Could not format typed output: {error}"))
                    })?;
                    string_columns.push(array);
                }
                let strings = string_columns
                    .iter()
                    .map(|array| {
                        array.as_any().downcast_ref::<StringArray>().ok_or_else(|| {
                            Error::input("Typed output formatter returned an unexpected array")
                        })
                    })
                    .collect::<Result<Vec<_>>>()?;
                for row in 0..batch.num_rows() {
                    let mut record = Vec::with_capacity(strings.len());
                    for (index, column) in strings.iter().enumerate() {
                        if column.is_null(row) {
                            record.push(String::new());
                            continue;
                        }
                        let value = column.value(row);
                        if arrow_value_is_text(batch.column(index).data_type()) {
                            record.push(safe_text(value));
                        } else {
                            record.push(value.to_owned());
                        }
                    }
                    writer.write_record(record).map_err(|error| {
                        if writer.get_ref().exceeded {
                            Error::new(
                                ErrorKind::Limit,
                                "Streaming output exceeds the 512 MiB limit",
                            )
                        } else {
                            Error::input(format!("Could not write delimited batch: {error}"))
                        }
                    })?;
                }
                Ok(())
            }
        }
    }

    fn finish(self) -> Result<u64> {
        match self {
            Self::Parquet(mut writer) => {
                if let Err(error) = writer.finish() {
                    if writer.inner().exceeded {
                        return Err(Error::new(
                            ErrorKind::Limit,
                            "Streaming output exceeds the 512 MiB limit",
                        ));
                    }
                    return Err(Error::input(error.to_string()));
                }
                if writer.inner().exceeded {
                    return Err(Error::new(
                        ErrorKind::Limit,
                        "Streaming output exceeds the 512 MiB limit",
                    ));
                }
                Ok(writer.inner().bytes_written)
            }
            Self::Delimited(mut writer) => {
                writer.flush().map_err(|error| {
                    if writer.get_ref().exceeded {
                        Error::new(
                            ErrorKind::Limit,
                            "Streaming output exceeds the 512 MiB limit",
                        )
                    } else {
                        Error::input(error.to_string())
                    }
                })?;
                let output = writer
                    .into_inner()
                    .map_err(|error| Error::input(error.error().to_string()))?;
                if output.exceeded {
                    return Err(Error::new(
                        ErrorKind::Limit,
                        "Streaming output exceeds the 512 MiB limit",
                    ));
                }
                Ok(output.bytes_written)
            }
        }
    }
}

impl Write for OutputLimitWriter<'_> {
    fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
        if buffer.is_empty() {
            return Ok(0);
        }
        let remaining = self.max_bytes.saturating_sub(self.bytes_written);
        if remaining == 0 {
            self.exceeded = true;
            return Err(io::Error::new(
                io::ErrorKind::WriteZero,
                "streamed output exceeds its configured byte limit",
            ));
        }
        let allowed = buffer
            .len()
            .min(usize::try_from(remaining).unwrap_or(usize::MAX));
        let written = self.file.write(&buffer[..allowed])?;
        self.bytes_written = self.bytes_written.saturating_add(written as u64);
        Ok(written)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.file.flush()
    }
}

struct BoundedReader<R> {
    inner: R,
    remaining: u64,
}

impl<R> BoundedReader<R> {
    fn new(inner: R, limit: u64) -> Self {
        Self {
            inner,
            remaining: limit,
        }
    }
}

impl<R: Read> Read for BoundedReader<R> {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        if buffer.is_empty() {
            return Ok(0);
        }
        if self.remaining == 0 {
            let mut probe = [0u8; 1];
            return match self.inner.read(&mut probe)? {
                0 => Ok(0),
                _ => Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "CSV/TSV source exceeds the streaming byte limit",
                )),
            };
        }
        let length = buffer.len().min(self.remaining as usize);
        let read = self.inner.read(&mut buffer[..length])?;
        self.remaining -= read as u64;
        Ok(read)
    }
}
const MAX_TYPED_TRANSFORM_TEXT_BYTES: usize = 32 * 1024 * 1024;
const MAX_STRING_EXPRESSION_NODES: usize = 128;
const MAX_STRING_EXPRESSION_DEPTH: usize = 16;
const MAX_STRING_EXPRESSION_LITERAL_BYTES: usize = 16 * 1024;
const MAX_STRING_EXPRESSION_CELL_BYTES: usize = 1024 * 1024;

/// Physical type selected for a column in a typed table.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum ColumnType {
    Null,
    Boolean,
    Int64,
    #[serde(rename = "uint64")]
    UInt64,
    Float64,
    Date,
    Time,
    #[serde(rename = "datetime")]
    DateTime,
    Categorical,
    String,
}

/// Optional descriptive metadata attached to a column.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ColumnMetadata {
    pub(crate) label: Option<String>,
    pub(crate) unit: Option<String>,
}

/// Explicit schema choices for inspection and validation.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct SchemaRequest {
    #[serde(default)]
    pub(crate) overrides: BTreeMap<String, ColumnType>,
    #[serde(default)]
    pub(crate) metadata: BTreeMap<String, ColumnMetadata>,
}

impl SchemaRequest {
    pub(crate) fn from_json(json: &str) -> Result<Self> {
        if json.len() > MAX_SCHEMA_PARAMETER_BYTES {
            return Err(Error::new(
                ErrorKind::Limit,
                "Schema options are limited to 16 KiB",
            ));
        }
        if json.trim().is_empty() {
            return Ok(Self::default());
        }
        serde_json::from_str(json).map_err(Into::into)
    }
}

#[derive(Debug, Clone, Copy, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum TypedComparison {
    Eq,
    Ne,
    Lt,
    Lte,
    Gt,
    Gte,
}

#[derive(Debug, Clone, Copy)]
pub(crate) enum TextMatch {
    Contains,
    NotContains,
    ContainsInsensitive,
    StartsWith,
    EndsWith,
}

/// A bounded query over the complete accepted dataset for a native table page.
/// Filters and sorting are applied before the requested page is sliced.
#[derive(Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct WorkspaceQuery {
    pub(crate) worksheet: Option<String>,
    pub(crate) offset: usize,
    pub(crate) limit: Option<usize>,
    pub(crate) filters: Vec<WorkspaceFilter>,
    pub(crate) sort: Option<WorkspaceSort>,
    /// Optional lexicographic sort. `sort` remains accepted for saved clients.
    #[serde(default)]
    pub(crate) sort_keys: Vec<WorkspaceSort>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct WorkspaceFilter {
    pub(crate) column: String,
    pub(crate) comparison: TypedComparison,
    pub(crate) value: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct WorkspaceSort {
    pub(crate) column: String,
    #[serde(default)]
    pub(crate) descending: bool,
}

/// Bounded, persisted editor changes supplied to a filtered or sorted editor
/// page. This route currently uses the existing materialized editor-query
/// limit; it preserves row identity but is not an out-of-core editor query.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct WorkspaceEditorQueryRequest {
    pub(crate) query: WorkspaceQuery,
    pub(crate) overlay: WorkspaceEditorOverlay,
}

impl WorkspaceEditorQueryRequest {
    pub(crate) fn from_json(json: &str) -> Result<Self> {
        const MAX_EDITOR_QUERY_BYTES: usize = 16 * 1024 * 1024;
        if json.len() > MAX_EDITOR_QUERY_BYTES {
            return Err(Error::new(
                ErrorKind::Limit,
                "Native editor query is limited to 16 MiB",
            ));
        }
        let request: Self = serde_json::from_str(json)?;
        if request.overlay.edits.len() > 50_000
            || request.overlay.inserted_rows.len() > 50_000
            || request.overlay.removed_rows.len() > 50_000
            || request.overlay.added_columns.len() > MAX_COLS
        {
            return Err(Error::new(
                ErrorKind::Limit,
                "Native editor query exceeds its structural overlay limits",
            ));
        }
        if request.query.filters.len() > MAX_WORKSPACE_QUERY_FILTERS
            || request.query.sort_keys.len() > 8
            || request.query.limit == Some(0)
            || request
                .query
                .limit
                .is_some_and(|limit| limit > MAX_WORKSPACE_PAGE_ROWS)
            || (request.query.sort.is_some() && !request.query.sort_keys.is_empty())
        {
            return Err(Error::input("Native editor query has invalid query bounds"));
        }
        Ok(request)
    }
}

#[derive(Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct WorkspaceEditorOverlay {
    pub(crate) edits: Vec<WorkspaceEditorEdit>,
    pub(crate) inserted_rows: Vec<WorkspaceEditorInsertedRow>,
    pub(crate) removed_rows: Vec<u64>,
    pub(crate) added_columns: Vec<WorkspaceEditorAddedColumn>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct WorkspaceEditorEdit {
    pub(crate) source_row: u64,
    pub(crate) column: String,
    pub(crate) value: WorkspaceEditorValue,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct WorkspaceEditorInsertedRow {
    pub(crate) id: u64,
    pub(crate) values: Vec<WorkspaceEditorValue>,
    pub(crate) after_row: Option<u64>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct WorkspaceEditorAddedColumn {
    pub(crate) id: u64,
    pub(crate) name: String,
    pub(crate) kind: ColumnType,
    pub(crate) nullable: bool,
    pub(crate) default_value: WorkspaceEditorValue,
}

#[derive(Debug, Deserialize)]
#[serde(
    tag = "type",
    content = "value",
    rename_all = "snake_case",
    deny_unknown_fields
)]
pub(crate) enum WorkspaceEditorValue {
    Null,
    Boolean(bool),
    Int64(i64),
    UInt64(u64),
    Float64(String),
    Text(String),
    Temporal(String),
}

impl WorkspaceQuery {
    pub(crate) fn from_json(json: &str) -> Result<Self> {
        if json.len() > MAX_WORKSPACE_QUERY_BYTES {
            return Err(Error::new(
                ErrorKind::Limit,
                "Table query is limited to 16 KiB",
            ));
        }
        let query: Self = if json.trim().is_empty() {
            Self::default()
        } else {
            serde_json::from_str(json)?
        };
        if query.filters.len() > MAX_WORKSPACE_QUERY_FILTERS {
            return Err(Error::new(
                ErrorKind::Limit,
                "A table query may contain at most eight filters",
            ));
        }
        if query.sort_keys.len() > 8 {
            return Err(Error::new(
                ErrorKind::Limit,
                "A table query may contain at most eight sort keys",
            ));
        }
        if query.sort.is_some() && !query.sort_keys.is_empty() {
            return Err(Error::input(
                "Use either the legacy sort field or sort_keys, not both",
            ));
        }
        let mut sort_columns = std::collections::HashSet::new();
        let sort_keys = query
            .sort
            .iter()
            .chain(query.sort_keys.iter())
            .collect::<Vec<_>>();
        if sort_keys
            .iter()
            .any(|sort| sort.column.is_empty() || !sort_columns.insert(sort.column.as_str()))
        {
            return Err(Error::input(
                "Sort columns must be named and may not be repeated",
            ));
        }
        if query
            .filters
            .iter()
            .any(|filter| filter.column.is_empty() || filter.value.len() > 1024)
            || query
                .sort
                .as_ref()
                .is_some_and(|sort| sort.column.is_empty())
        {
            return Err(Error::input(
                "Table query columns must be named and filter values are limited to 1 KiB",
            ));
        }
        if query.worksheet.as_ref().is_some_and(|worksheet| {
            worksheet.is_empty()
                || worksheet.chars().count() > MAX_METADATA_CHARS
                || worksheet.chars().any(char::is_control)
        }) {
            return Err(Error::input(
                "Worksheet names must be nonempty and at most 256 printable characters",
            ));
        }
        if query.limit == Some(0)
            || query
                .limit
                .is_some_and(|limit| limit > MAX_WORKSPACE_PAGE_ROWS)
        {
            return Err(Error::input(format!(
                "Table page size must be between 1 and {MAX_WORKSPACE_PAGE_ROWS} rows"
            )));
        }
        Ok(query)
    }
}

fn workspace_sort_plan(query: &WorkspaceQuery, columns: &[Column]) -> Result<Vec<(usize, bool)>> {
    if query.sort.is_some() && !query.sort_keys.is_empty() {
        return Err(Error::input(
            "Use either the legacy sort field or sort_keys, not both",
        ));
    }
    let requested = query
        .sort
        .iter()
        .chain(query.sort_keys.iter())
        .collect::<Vec<_>>();
    if requested.len() > 8 {
        return Err(Error::new(
            ErrorKind::Limit,
            "A table query may contain at most eight sort keys",
        ));
    }
    let mut seen = std::collections::HashSet::new();
    requested
        .into_iter()
        .map(|sort| {
            if !seen.insert(sort.column.as_str()) {
                return Err(Error::input("Sort columns may not be repeated"));
            }
            let index = columns
                .iter()
                .position(|column| column.name == sort.column)
                .ok_or_else(|| Error::input(format!("Unknown sort column: {:?}", sort.column)))?;
            validate_datetime_ordering(&columns[index])?;
            Ok((index, sort.descending))
        })
        .collect()
}

fn workspace_editor_scalar(
    value: &WorkspaceEditorValue,
    kind: ColumnType,
    categories: &mut Vec<String>,
) -> Result<Scalar> {
    let invalid = || Error::input(format!("Editor value does not match {kind:?}"));
    Ok(match (value, kind) {
        (WorkspaceEditorValue::Null, _) => Scalar::Null,
        (WorkspaceEditorValue::Boolean(value), ColumnType::Boolean) => Scalar::Boolean(*value),
        (WorkspaceEditorValue::Int64(value), ColumnType::Int64) => Scalar::Int64(*value),
        (WorkspaceEditorValue::UInt64(value), ColumnType::UInt64) => Scalar::UInt64(*value),
        (WorkspaceEditorValue::Float64(value), ColumnType::Float64) => {
            let parsed = value.parse::<f64>().map_err(|_| invalid())?;
            if !parsed.is_finite() {
                return Err(invalid());
            }
            Scalar::Float64(parsed)
        }
        (WorkspaceEditorValue::Text(value), ColumnType::String) => Scalar::String(value.clone()),
        (WorkspaceEditorValue::Text(value), ColumnType::Categorical) => {
            let index = if let Some(index) = categories.iter().position(|label| label == value) {
                index
            } else {
                categories.push(value.clone());
                categories.len() - 1
            };
            Scalar::Categorical(
                u32::try_from(index)
                    .map_err(|_| Error::new(ErrorKind::Limit, "Too many categories"))?,
            )
        }
        (WorkspaceEditorValue::Temporal(value), ColumnType::Date) => {
            Scalar::Date(parse_date(value).ok_or_else(invalid)?)
        }
        (WorkspaceEditorValue::Temporal(value), ColumnType::Time) => {
            Scalar::Time(parse_time(value).ok_or_else(invalid)?)
        }
        (WorkspaceEditorValue::Temporal(value), ColumnType::DateTime) => {
            Scalar::DateTime(parse_datetime(value).ok_or_else(invalid)?)
        }
        _ => return Err(invalid()),
    })
}

/// Bounded, declarative arithmetic expression used by typed project pipelines.
#[derive(Debug, Clone, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum NumericExpr {
    Literal {
        value: f64,
    },
    Column {
        name: String,
    },
    Add {
        left: Box<Self>,
        right: Box<Self>,
    },
    Subtract {
        left: Box<Self>,
        right: Box<Self>,
    },
    Multiply {
        left: Box<Self>,
        right: Box<Self>,
    },
    Divide {
        left: Box<Self>,
        right: Box<Self>,
    },
    Negate {
        value: Box<Self>,
    },
    Absolute {
        value: Box<Self>,
    },
    SquareRoot {
        value: Box<Self>,
    },
    Log10 {
        value: Box<Self>,
    },
    Round {
        value: Box<Self>,
        decimal_places: i32,
    },
    Clip {
        value: Box<Self>,
        minimum: f64,
        maximum: f64,
    },
}

/// Bounded string expression for typed pipelines. Null input semantics are
/// explicit: concatenation propagates nulls, while `coalesce` skips them.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum StringExpr {
    Literal {
        value: String,
    },
    Column {
        name: String,
    },
    Concat {
        values: Vec<Self>,
    },
    Coalesce {
        values: Vec<Self>,
    },
    Trim {
        value: Box<Self>,
    },
    Lower {
        value: Box<Self>,
    },
    Upper {
        value: Box<Self>,
    },
    CollapseWhitespace {
        value: Box<Self>,
    },
    ReplaceLiteral {
        value: Box<Self>,
        find: String,
        replace: String,
    },
}

/// Bounded, null-aware boolean expressions for typed project pipelines.
/// Comparisons against a null value evaluate to null; filters retain only true.
#[derive(Debug, Clone, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum BooleanExpr {
    Literal {
        value: bool,
    },
    Column {
        name: String,
    },
    IsNull {
        column: String,
    },
    CompareColumns {
        left: String,
        right: String,
        comparison: TypedComparison,
    },
    CompareNumbers {
        left: NumericExpr,
        right: NumericExpr,
        comparison: TypedComparison,
    },
    Contains {
        column: String,
        value: String,
        #[serde(default)]
        case_insensitive: bool,
    },
    Not {
        value: Box<Self>,
    },
    And {
        left: Box<Self>,
        right: Box<Self>,
    },
    Or {
        left: Box<Self>,
        right: Box<Self>,
    },
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct BooleanColumnRequest {
    pub(crate) name: String,
    pub(crate) expression: BooleanExpr,
    #[serde(default)]
    pub(crate) label: Option<String>,
    #[serde(default)]
    pub(crate) unit: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
enum Scalar {
    Null,
    Boolean(bool),
    Int64(i64),
    UInt64(u64),
    Float64(f64),
    Date(Date),
    Time(Time),
    DateTime(DateTime),
    Categorical(u32),
    String(String),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
struct Date {
    year: i32,
    month: u8,
    day: u8,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
struct Time {
    seconds: u32,
    nanoseconds: u32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
struct DateTime {
    date: Date,
    time: Time,
    offset_minutes: Option<i16>,
}

impl Date {
    fn days_since_epoch(self) -> i32 {
        let mut year = self.year;
        year -= i32::from(self.month <= 2);
        let era = year.div_euclid(400);
        let year_of_era = year - era * 400;
        let month = i32::from(self.month);
        let day_of_year =
            (153 * (month + if month > 2 { -3 } else { 9 }) + 2) / 5 + i32::from(self.day) - 1;
        let day_of_era = year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + day_of_year;
        era * 146_097 + day_of_era - 719_468
    }
}

/// Convert an Arrow epoch day to the four-digit Gregorian date range supported
/// by the typed text schema. Parquet can contain a wider Date32 range, so reject
/// values that cannot round-trip through the documented project representation.
fn date_from_days_since_epoch(days: i64) -> Result<Date> {
    let z = days
        .checked_add(719_468)
        .ok_or_else(|| Error::input("Date is outside the supported range"))?;
    let era = z.div_euclid(146_097);
    let day_of_era = z - era * 146_097;
    let year_of_era =
        (day_of_era - day_of_era / 1_460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let mut year = year_of_era + era * 400;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let month_prime = (5 * day_of_year + 2) / 153;
    let day = day_of_year - (153 * month_prime + 2) / 5 + 1;
    let month = month_prime + if month_prime < 10 { 3 } else { -9 };
    year += i64::from(month <= 2);
    if !(0..=9_999).contains(&year) {
        return Err(Error::input(
            "Date is outside the supported four-digit year range",
        ));
    }
    Ok(Date {
        year: i32::try_from(year).map_err(|_| Error::input("Date year is out of range"))?,
        month: u8::try_from(month).map_err(|_| Error::input("Date month is out of range"))?,
        day: u8::try_from(day).map_err(|_| Error::input("Date day is out of range"))?,
    })
}

fn datetime_from_epoch_nanoseconds(value: i64, timezone_aware: bool) -> Result<DateTime> {
    const NANOS_PER_SECOND: i64 = 1_000_000_000;
    const SECONDS_PER_DAY: i64 = 86_400;
    let seconds = value.div_euclid(NANOS_PER_SECOND);
    let nanoseconds = value.rem_euclid(NANOS_PER_SECOND);
    let days = seconds.div_euclid(SECONDS_PER_DAY);
    let seconds_of_day = seconds.rem_euclid(SECONDS_PER_DAY);
    Ok(DateTime {
        date: date_from_days_since_epoch(days)?,
        time: Time {
            seconds: u32::try_from(seconds_of_day)
                .map_err(|_| Error::input("Datetime time is out of range"))?,
            nanoseconds: u32::try_from(nanoseconds)
                .map_err(|_| Error::input("Datetime fraction is out of range"))?,
        },
        // Arrow stores timezone-aware timestamps as an absolute instant. UTC is
        // the canonical equivalent offset and preserves comparison semantics.
        offset_minutes: timezone_aware.then_some(0),
    })
}

impl Time {
    fn nanoseconds_since_midnight(self) -> i64 {
        i64::from(self.seconds) * 1_000_000_000 + i64::from(self.nanoseconds)
    }
}

impl DateTime {
    fn nanoseconds_since_epoch(self) -> Result<i64> {
        let seconds = i64::from(self.date.days_since_epoch())
            .checked_mul(86_400)
            .and_then(|seconds| seconds.checked_add(i64::from(self.time.seconds)))
            .and_then(|seconds| {
                seconds.checked_sub(i64::from(self.offset_minutes.unwrap_or(0)) * 60)
            })
            .ok_or_else(|| Error::input("Datetime is outside Arrow's timestamp range"))?;
        seconds
            .checked_mul(1_000_000_000)
            .and_then(|nanos| nanos.checked_add(i64::from(self.time.nanoseconds)))
            .ok_or_else(|| Error::input("Datetime is outside Arrow's nanosecond timestamp range"))
    }
}

#[derive(Debug, Clone)]
struct Column {
    name: String,
    kind: ColumnType,
    values: Vec<Scalar>,
    /// Preserve source spellings that differ from canonical typed serialization.
    raw_text: Vec<Option<String>>,
    categories: Vec<String>,
    metadata: ColumnMetadata,
}

fn validate_column_name(name: &str) -> Result<()> {
    if name.trim().is_empty()
        || name.chars().count() > MAX_METADATA_CHARS
        || name.chars().any(char::is_control)
    {
        return Err(Error::input(
            "Column name must be printable and at most 256 characters",
        ));
    }
    Ok(())
}

fn typed_join_key(column: &Column, value: &Scalar) -> Result<Option<String>> {
    let key = match value {
        Scalar::Null => return Ok(None),
        Scalar::Boolean(value) => format!("b:{value}"),
        Scalar::Int64(value) => format!("i:{value}"),
        Scalar::UInt64(value) => format!("u:{value}"),
        Scalar::Float64(value) => {
            format!("f:{:016x}", if *value == 0.0 { 0 } else { value.to_bits() })
        }
        Scalar::Date(value) => format!("d:{}", value.days_since_epoch()),
        Scalar::Time(value) => format!("t:{}", value.nanoseconds_since_midnight()),
        Scalar::DateTime(value) => format!(
            "z:{}:{}",
            value.offset_minutes.is_some(),
            datetime_order_value(*value)
        ),
        Scalar::Categorical(index) => {
            let label = column
                .categories
                .get(*index as usize)
                .ok_or_else(|| Error::input("Typed categorical index is outside its dictionary"))?;
            format!("c:{}", serde_json::to_string(label)?)
        }
        Scalar::String(value) => format!("s:{}", serde_json::to_string(value)?),
    };
    Ok(Some(key))
}

fn validate_schema_request(headers: &[String], request: &SchemaRequest) -> Result<()> {
    validate_headers(headers)?;
    let names = headers
        .iter()
        .map(String::as_str)
        .collect::<std::collections::HashSet<_>>();
    if request
        .overrides
        .keys()
        .chain(request.metadata.keys())
        .any(|name| !names.contains(name.as_str()))
    {
        return Err(Error::input("Schema options refer to an unknown column"));
    }
    for metadata in request.metadata.values() {
        validate_metadata(metadata)?;
    }
    Ok(())
}

#[derive(Clone, Copy)]
struct TypeInference {
    nonmissing: bool,
    all_boolean: bool,
    all_i64: bool,
    all_u64: bool,
    any_integer: bool,
    any_inexact_integer: bool,
    all_float: bool,
    all_datetime: bool,
    all_date: bool,
    all_time: bool,
}

impl Default for TypeInference {
    fn default() -> Self {
        Self {
            nonmissing: false,
            all_boolean: true,
            all_i64: true,
            all_u64: true,
            any_integer: false,
            any_inexact_integer: false,
            all_float: true,
            all_datetime: true,
            all_date: true,
            all_time: true,
        }
    }
}

impl TypeInference {
    fn observe(&mut self, value: &str) {
        if is_missing(value) {
            return;
        }
        self.nonmissing = true;
        self.all_boolean &= is_boolean_word(value);
        self.all_i64 &= value.parse::<i64>().is_ok();
        self.all_u64 &= value.parse::<u64>().is_ok();
        if is_integer_token(value) {
            self.any_integer = true;
            let token = value.trim();
            let exact_integer = token
                .parse::<i64>()
                .map(|integer| integer.unsigned_abs() <= MAX_EXACT_FLOAT64_INTEGER)
                .or_else(|_| {
                    token
                        .parse::<u64>()
                        .map(|integer| integer <= MAX_EXACT_FLOAT64_INTEGER)
                })
                .unwrap_or(false);
            self.any_inexact_integer |= !exact_integer;
        }
        self.all_float &= value.parse::<f64>().is_ok_and(f64::is_finite);
        self.all_datetime &= parse_datetime(value).is_some();
        self.all_date &= parse_date(value).is_some();
        self.all_time &= parse_time(value).is_some();
    }

    fn finish(self) -> ColumnType {
        if !self.nonmissing {
            ColumnType::Null
        } else if self.all_boolean {
            ColumnType::Boolean
        } else if self.all_i64 {
            ColumnType::Int64
        } else if self.all_u64 {
            ColumnType::UInt64
        } else if self.any_inexact_integer {
            ColumnType::String
        } else if self.all_float {
            ColumnType::Float64
        } else if self.any_integer {
            ColumnType::String
        } else if self.all_datetime {
            ColumnType::DateTime
        } else if self.all_date {
            ColumnType::Date
        } else if self.all_time {
            ColumnType::Time
        } else {
            ColumnType::String
        }
    }
}

fn parse_filter_value(column: &Column, literal: &str) -> Result<Scalar> {
    if is_missing(literal) {
        return Ok(Scalar::Null);
    }
    let invalid = || {
        Error::input(format!(
            "Filter literal is incompatible with column {:?} ({:?})",
            column.name, column.kind
        ))
    };
    let parsed = match column.kind {
        ColumnType::Null => return Err(invalid()),
        ColumnType::Boolean => Scalar::Boolean(parse_boolean(literal).ok_or_else(invalid)?),
        ColumnType::Int64 => Scalar::Int64(literal.trim().parse().map_err(|_| invalid())?),
        ColumnType::UInt64 => Scalar::UInt64(literal.trim().parse().map_err(|_| invalid())?),
        ColumnType::Float64 => {
            let number = literal.trim().parse::<f64>().map_err(|_| invalid())?;
            if !number.is_finite() {
                return Err(invalid());
            }
            Scalar::Float64(number)
        }
        ColumnType::Date => Scalar::Date(parse_date(literal.trim()).ok_or_else(invalid)?),
        ColumnType::Time => Scalar::Time(parse_time(literal.trim()).ok_or_else(invalid)?),
        ColumnType::DateTime => {
            Scalar::DateTime(parse_datetime(literal.trim()).ok_or_else(invalid)?)
        }
        ColumnType::Categorical => {
            let Some(index) = column
                .categories
                .iter()
                .position(|category| category == literal)
            else {
                return Ok(Scalar::String(literal.to_owned()));
            };
            Scalar::Categorical(
                u32::try_from(index)
                    .map_err(|_| Error::new(ErrorKind::Limit, "Too many categorical values"))?,
            )
        }
        ColumnType::String => Scalar::String(literal.to_owned()),
    };
    Ok(parsed)
}

fn validate_datetime_ordering(column: &Column) -> Result<()> {
    if column.kind != ColumnType::DateTime {
        return Ok(());
    }
    let mut aware = None;
    for value in &column.values {
        if let Scalar::DateTime(datetime) = value {
            let has_offset = datetime.offset_minutes.is_some();
            if aware.is_some_and(|previous| previous != has_offset) {
                return Err(Error::input(format!(
                    "Datetime column {:?} mixes timezone-aware and timezone-naive values",
                    column.name
                )));
            }
            aware = Some(has_offset);
        }
    }
    Ok(())
}

fn datetime_order_value(datetime: DateTime) -> i128 {
    let seconds = i128::from(datetime.date.days_since_epoch()) * 86_400
        + i128::from(datetime.time.seconds)
        - i128::from(datetime.offset_minutes.unwrap_or(0)) * 60;
    seconds * 1_000_000_000 + i128::from(datetime.time.nanoseconds)
}

fn compare_scalar(column: &Column, left: &Scalar, right: &Scalar) -> Result<std::cmp::Ordering> {
    use std::cmp::Ordering;
    if matches!(left, Scalar::Null) || matches!(right, Scalar::Null) {
        return Ok(match (left, right) {
            (Scalar::Null, Scalar::Null) => Ordering::Equal,
            (Scalar::Null, _) => Ordering::Greater,
            (_, Scalar::Null) => Ordering::Less,
            _ => unreachable!(),
        });
    }
    Ok(match (left, right) {
        (Scalar::Boolean(a), Scalar::Boolean(b)) => a.cmp(b),
        (Scalar::Int64(a), Scalar::Int64(b)) => a.cmp(b),
        (Scalar::UInt64(a), Scalar::UInt64(b)) => a.cmp(b),
        (Scalar::Float64(a), Scalar::Float64(b)) => {
            if a == b {
                Ordering::Equal
            } else {
                a.total_cmp(b)
            }
        }
        (Scalar::Date(a), Scalar::Date(b)) => a.days_since_epoch().cmp(&b.days_since_epoch()),
        (Scalar::Time(a), Scalar::Time(b)) => a
            .nanoseconds_since_midnight()
            .cmp(&b.nanoseconds_since_midnight()),
        (Scalar::DateTime(a), Scalar::DateTime(b)) => {
            if a.offset_minutes.is_some() != b.offset_minutes.is_some() {
                return Err(Error::input(format!(
                    "Filter datetime literal has different timezone semantics from column {:?}",
                    column.name
                )));
            }
            datetime_order_value(*a).cmp(&datetime_order_value(*b))
        }
        (Scalar::Categorical(a), Scalar::Categorical(b)) => {
            let a = column
                .categories
                .get(*a as usize)
                .ok_or_else(|| Error::input("Typed categorical index is outside its dictionary"))?;
            let b = column
                .categories
                .get(*b as usize)
                .ok_or_else(|| Error::input("Typed categorical index is outside its dictionary"))?;
            a.cmp(b)
        }
        (Scalar::Categorical(a), Scalar::String(b)) => column
            .categories
            .get(*a as usize)
            .ok_or_else(|| Error::input("Typed categorical index is outside its dictionary"))?
            .cmp(b),
        (Scalar::String(a), Scalar::Categorical(b)) => a.cmp(
            column
                .categories
                .get(*b as usize)
                .ok_or_else(|| Error::input("Typed categorical index is outside its dictionary"))?,
        ),
        (Scalar::String(a), Scalar::String(b)) => a.cmp(b),
        _ => {
            return Err(Error::input(format!(
                "Typed values do not match column {:?} schema",
                column.name
            )));
        }
    })
}

#[derive(Debug)]
struct WorkspaceSortRecord {
    row_index: u64,
    values: Vec<Scalar>,
}

fn compare_workspace_scalar(
    column: &Column,
    categories: &[String],
    left: &Scalar,
    right: &Scalar,
) -> Result<std::cmp::Ordering> {
    Ok(match (left, right) {
        (Scalar::Categorical(left), Scalar::Categorical(right)) => categories
            .get(*left as usize)
            .ok_or_else(|| Error::input("Typed category is outside its dictionary"))?
            .cmp(
                categories
                    .get(*right as usize)
                    .ok_or_else(|| Error::input("Typed category is outside its dictionary"))?,
            ),
        (Scalar::Categorical(left), Scalar::String(right)) => categories
            .get(*left as usize)
            .ok_or_else(|| Error::input("Typed category is outside its dictionary"))?
            .cmp(right),
        (Scalar::String(left), Scalar::Categorical(right)) => left.cmp(
            categories
                .get(*right as usize)
                .ok_or_else(|| Error::input("Typed category is outside its dictionary"))?,
        ),
        _ => compare_scalar(column, left, right)?,
    })
}

fn workspace_sort_compare(
    columns: &[Column],
    categories: &[Vec<String>],
    sort_keys: &[(usize, bool)],
    left: &WorkspaceSortRecord,
    right: &WorkspaceSortRecord,
) -> Result<std::cmp::Ordering> {
    use std::cmp::Ordering;
    for (column_index, descending) in sort_keys {
        let column = columns
            .get(*column_index)
            .ok_or_else(|| Error::input("External sort column index is invalid"))?;
        let category_values = categories
            .get(*column_index)
            .ok_or_else(|| Error::input("External sort category schema is invalid"))?;
        let left_value = left
            .values
            .get(*column_index)
            .ok_or_else(|| Error::input("External sort row has a missing column"))?;
        let right_value = right
            .values
            .get(*column_index)
            .ok_or_else(|| Error::input("External sort row has a missing column"))?;
        let mut ordering = match (left_value, right_value) {
            (Scalar::Null, Scalar::Null) => Ordering::Equal,
            (Scalar::Null, _) => Ordering::Greater,
            (_, Scalar::Null) => Ordering::Less,
            _ => compare_workspace_scalar(column, category_values, left_value, right_value)?,
        };
        if *descending
            && !matches!(left_value, Scalar::Null)
            && !matches!(right_value, Scalar::Null)
        {
            ordering = ordering.reverse();
        }
        if ordering != Ordering::Equal {
            return Ok(ordering);
        }
    }
    Ok(left.row_index.cmp(&right.row_index))
}

fn workspace_sort_memory_bytes(record: &WorkspaceSortRecord) -> Result<usize> {
    record.values.iter().try_fold(
        std::mem::size_of::<WorkspaceSortRecord>()
            .checked_add(
                record
                    .values
                    .len()
                    .saturating_mul(std::mem::size_of::<Scalar>()),
            )
            .ok_or_else(|| {
                Error::new(ErrorKind::Limit, "External sort memory estimate overflowed")
            })?,
        |total, value| {
            let text_bytes = match value {
                Scalar::String(text) => text.len(),
                _ => 0,
            };
            total.checked_add(text_bytes).ok_or_else(|| {
                Error::new(ErrorKind::Limit, "External sort memory estimate overflowed")
            })
        },
    )
}

fn workspace_sort_record_encoded_bytes(record: &WorkspaceSortRecord) -> Result<u64> {
    let mut bytes = 12u64;
    for value in &record.values {
        let additional = match value {
            Scalar::Null => 1,
            Scalar::Boolean(_) => 2,
            Scalar::Int64(_) | Scalar::UInt64(_) | Scalar::Float64(_) => 9,
            Scalar::Date(_) => 7,
            Scalar::Time(_) => 9,
            Scalar::DateTime(value) => 16 + u64::from(value.offset_minutes.is_some()) * 2,
            Scalar::Categorical(_) => 5,
            Scalar::String(value) => 9u64
                .checked_add(u64::try_from(value.len()).map_err(|_| {
                    Error::new(ErrorKind::Limit, "External sort string is too large")
                })?)
                .ok_or_else(|| Error::new(ErrorKind::Limit, "External sort row is too large"))?,
        };
        bytes = bytes
            .checked_add(additional)
            .ok_or_else(|| Error::new(ErrorKind::Limit, "External sort row is too large"))?;
    }
    Ok(bytes)
}

fn invalid_sort_run(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

fn write_sort_scalar(writer: &mut impl Write, value: &Scalar) -> io::Result<()> {
    match value {
        Scalar::Null => writer.write_all(&[0]),
        Scalar::Boolean(value) => writer.write_all(&[1, u8::from(*value)]),
        Scalar::Int64(value) => {
            writer.write_all(&[2])?;
            writer.write_all(&value.to_le_bytes())
        }
        Scalar::UInt64(value) => {
            writer.write_all(&[3])?;
            writer.write_all(&value.to_le_bytes())
        }
        Scalar::Float64(value) => {
            writer.write_all(&[4])?;
            writer.write_all(&value.to_bits().to_le_bytes())
        }
        Scalar::Date(value) => {
            writer.write_all(&[5])?;
            writer.write_all(&value.year.to_le_bytes())?;
            writer.write_all(&[value.month, value.day])
        }
        Scalar::Time(value) => {
            writer.write_all(&[6])?;
            writer.write_all(&value.seconds.to_le_bytes())?;
            writer.write_all(&value.nanoseconds.to_le_bytes())
        }
        Scalar::DateTime(value) => {
            writer.write_all(&[7])?;
            writer.write_all(&value.date.year.to_le_bytes())?;
            writer.write_all(&[value.date.month, value.date.day])?;
            writer.write_all(&value.time.seconds.to_le_bytes())?;
            writer.write_all(&value.time.nanoseconds.to_le_bytes())?;
            match value.offset_minutes {
                Some(offset) => {
                    writer.write_all(&[1])?;
                    writer.write_all(&offset.to_le_bytes())
                }
                None => writer.write_all(&[0]),
            }
        }
        Scalar::Categorical(value) => {
            writer.write_all(&[8])?;
            writer.write_all(&value.to_le_bytes())
        }
        Scalar::String(value) => {
            let length = u64::try_from(value.len())
                .map_err(|_| invalid_sort_run("External sort string exceeds its limit"))?;
            writer.write_all(&[9])?;
            writer.write_all(&length.to_le_bytes())?;
            writer.write_all(value.as_bytes())
        }
    }
}

fn read_sort_scalar(reader: &mut impl Read) -> Result<Scalar> {
    let mut tag = [0u8; 1];
    reader
        .read_exact(&mut tag)
        .map_err(|error| Error::input(format!("Could not read private sort run: {error}")))?;
    let read_exact = |reader: &mut dyn Read, target: &mut [u8]| {
        reader
            .read_exact(target)
            .map_err(|error| Error::input(format!("Could not read private sort run: {error}")))
    };
    Ok(match tag[0] {
        0 => Scalar::Null,
        1 => {
            let mut value = [0u8; 1];
            read_exact(reader, &mut value)?;
            match value[0] {
                0 => Scalar::Boolean(false),
                1 => Scalar::Boolean(true),
                _ => return Err(Error::input("Private sort run contains an invalid Boolean")),
            }
        }
        2..=4 => {
            let mut value = [0u8; 8];
            read_exact(reader, &mut value)?;
            match tag[0] {
                2 => Scalar::Int64(i64::from_le_bytes(value)),
                3 => Scalar::UInt64(u64::from_le_bytes(value)),
                _ => Scalar::Float64(f64::from_bits(u64::from_le_bytes(value))),
            }
        }
        5 => {
            let mut year = [0u8; 4];
            let mut month_day = [0u8; 2];
            read_exact(reader, &mut year)?;
            read_exact(reader, &mut month_day)?;
            Scalar::Date(Date {
                year: i32::from_le_bytes(year),
                month: month_day[0],
                day: month_day[1],
            })
        }
        6 => {
            let mut seconds = [0u8; 4];
            let mut nanoseconds = [0u8; 4];
            read_exact(reader, &mut seconds)?;
            read_exact(reader, &mut nanoseconds)?;
            Scalar::Time(Time {
                seconds: u32::from_le_bytes(seconds),
                nanoseconds: u32::from_le_bytes(nanoseconds),
            })
        }
        7 => {
            let mut year = [0u8; 4];
            let mut month_day = [0u8; 2];
            let mut seconds = [0u8; 4];
            let mut nanoseconds = [0u8; 4];
            let mut has_offset = [0u8; 1];
            read_exact(reader, &mut year)?;
            read_exact(reader, &mut month_day)?;
            read_exact(reader, &mut seconds)?;
            read_exact(reader, &mut nanoseconds)?;
            read_exact(reader, &mut has_offset)?;
            let offset_minutes = match has_offset[0] {
                0 => None,
                1 => {
                    let mut offset = [0u8; 2];
                    read_exact(reader, &mut offset)?;
                    Some(i16::from_le_bytes(offset))
                }
                _ => {
                    return Err(Error::input(
                        "Private sort run contains an invalid timezone flag",
                    ));
                }
            };
            Scalar::DateTime(DateTime {
                date: Date {
                    year: i32::from_le_bytes(year),
                    month: month_day[0],
                    day: month_day[1],
                },
                time: Time {
                    seconds: u32::from_le_bytes(seconds),
                    nanoseconds: u32::from_le_bytes(nanoseconds),
                },
                offset_minutes,
            })
        }
        8 => {
            let mut value = [0u8; 4];
            read_exact(reader, &mut value)?;
            Scalar::Categorical(u32::from_le_bytes(value))
        }
        9 => {
            let mut length = [0u8; 8];
            read_exact(reader, &mut length)?;
            let length = usize::try_from(u64::from_le_bytes(length))
                .map_err(|_| Error::input("Private sort string is outside platform limits"))?;
            if length > MAX_WORKSPACE_SORT_SCALAR_BYTES {
                return Err(Error::new(
                    ErrorKind::Limit,
                    "Private sort string exceeds its limit",
                ));
            }
            let mut bytes = vec![0u8; length];
            read_exact(reader, &mut bytes)?;
            Scalar::String(
                String::from_utf8(bytes)
                    .map_err(|_| Error::input("Private sort run contains invalid UTF-8"))?,
            )
        }
        _ => {
            return Err(Error::input(
                "Private sort run contains an invalid scalar tag",
            ));
        }
    })
}

fn write_workspace_sort_record(
    writer: &mut impl Write,
    record: &WorkspaceSortRecord,
) -> io::Result<()> {
    let row_index = record.row_index.to_le_bytes();
    let count = u32::try_from(record.values.len())
        .map_err(|_| invalid_sort_run("External sort row has too many columns"))?
        .to_le_bytes();
    writer.write_all(&row_index)?;
    writer.write_all(&count)?;
    for value in &record.values {
        write_sort_scalar(writer, value)?;
    }
    Ok(())
}

fn read_workspace_sort_record(
    reader: &mut impl Read,
    expected_columns: usize,
) -> Result<Option<WorkspaceSortRecord>> {
    let mut first = [0u8; 1];
    if reader
        .read(&mut first)
        .map_err(|error| Error::input(format!("Could not read private sort run: {error}")))?
        == 0
    {
        return Ok(None);
    }
    let mut remaining = [0u8; 7];
    reader
        .read_exact(&mut remaining)
        .map_err(|error| Error::input(format!("Truncated private sort run: {error}")))?;
    let mut row_index = [0u8; 8];
    row_index[0] = first[0];
    row_index[1..].copy_from_slice(&remaining);
    let row_index = u64::from_le_bytes(row_index);
    let mut count = [0u8; 4];
    reader
        .read_exact(&mut count)
        .map_err(|error| Error::input(format!("Truncated private sort run: {error}")))?;
    let count = usize::try_from(u32::from_le_bytes(count))
        .map_err(|_| Error::input("Private sort run column count is invalid"))?;
    if count != expected_columns {
        return Err(Error::input("Private sort run column count changed"));
    }
    let mut values = Vec::with_capacity(count);
    for _ in 0..count {
        values.push(read_sort_scalar(reader)?);
    }
    Ok(Some(WorkspaceSortRecord { row_index, values }))
}

fn workspace_sort_page_row(
    record: &WorkspaceSortRecord,
    categories: &[Vec<String>],
) -> Result<Vec<serde_json::Value>> {
    record
        .values
        .iter()
        .enumerate()
        .map(|(index, value)| {
            Ok(match value {
                Scalar::Null => serde_json::Value::Null,
                Scalar::Boolean(value) => serde_json::json!(value),
                Scalar::Int64(value) => serde_json::json!(value),
                Scalar::UInt64(value) => serde_json::json!(value),
                Scalar::Float64(value) => serde_json::json!(value),
                Scalar::Date(date) => serde_json::json!(format!(
                    "{:04}-{:02}-{:02}",
                    date.year, date.month, date.day
                )),
                Scalar::Time(time) => serde_json::json!(format_time(*time)),
                Scalar::DateTime(datetime) => serde_json::json!(format_datetime(*datetime)),
                Scalar::Categorical(category) => {
                    let category = categories
                        .get(index)
                        .and_then(|values| values.get(*category as usize))
                        .ok_or_else(|| {
                            Error::input("Table page category is outside its dictionary")
                        })?;
                    serde_json::json!(bounded_workspace_text(category))
                }
                Scalar::String(value) => serde_json::json!(bounded_workspace_text(value)),
            })
        })
        .collect::<Result<Vec<_>>>()
}

struct WorkspaceSortPage {
    record_count: usize,
    range: std::ops::Range<usize>,
}

struct WorkspaceSortContext<'a> {
    columns: &'a [Column],
    categories: &'a [Vec<String>],
    keys: &'a [(usize, bool)],
}

fn write_workspace_sort_run(
    directory: &Path,
    runs: &mut Vec<PathBuf>,
    records: &mut Vec<WorkspaceSortRecord>,
    context: &WorkspaceSortContext<'_>,
    spool_bytes: &mut u64,
    job: &Job,
) -> Result<()> {
    if records.is_empty() {
        return Ok(());
    }
    if runs.len() >= MAX_WORKSPACE_SORT_RUNS {
        return Err(Error::new(
            ErrorKind::Limit,
            "External workspace sort exceeded its 64-run limit",
        ));
    }
    job.check()?;
    let mut comparison_error = None;
    records.sort_unstable_by(|left, right| {
        match workspace_sort_compare(
            context.columns,
            context.categories,
            context.keys,
            left,
            right,
        ) {
            Ok(ordering) => ordering,
            Err(error) => {
                if comparison_error.is_none() {
                    comparison_error = Some(error);
                }
                std::cmp::Ordering::Equal
            }
        }
    });
    if let Some(error) = comparison_error {
        return Err(error);
    }
    let path = directory.join(format!("run-{:04}.bin", runs.len()));
    let mut writer = BufWriter::new(File::create(&path)?);
    for (index, record) in records.iter().enumerate() {
        if index % 256 == 0 {
            job.check()?;
        }
        *spool_bytes = (*spool_bytes)
            .checked_add(workspace_sort_record_encoded_bytes(record)?)
            .ok_or_else(|| Error::new(ErrorKind::Limit, "External sort spool size overflowed"))?;
        if *spool_bytes > MAX_WORKSPACE_SORT_SPOOL_BYTES {
            return Err(Error::new(
                ErrorKind::Limit,
                "External workspace sort exceeded its 1 GiB temporary spool limit",
            ));
        }
        write_workspace_sort_record(&mut writer, record)
            .map_err(|error| Error::input(format!("Could not write private sort run: {error}")))?;
    }
    writer.flush()?;
    runs.push(path);
    records.clear();
    Ok(())
}

fn merge_workspace_sort_runs(
    runs: &[PathBuf],
    columns: &[Column],
    categories: &[Vec<String>],
    sort_keys: &[(usize, bool)],
    page: WorkspaceSortPage,
    job: &Job,
) -> Result<Vec<Vec<serde_json::Value>>> {
    let mut readers = runs
        .iter()
        .map(|path| {
            File::open(path)
                .map(BufReader::new)
                .map_err(|error| Error::input(format!("Could not open private sort run: {error}")))
        })
        .collect::<Result<Vec<_>>>()?;
    let mut current = readers
        .iter_mut()
        .map(|reader| read_workspace_sort_record(reader, columns.len()))
        .collect::<Result<Vec<_>>>()?;
    let mut page_rows = Vec::with_capacity(page.range.end.saturating_sub(page.range.start));
    for position in 0..page.record_count {
        if position % 256 == 0 {
            job.check()?;
        }
        let mut best: Option<usize> = None;
        for (index, candidate) in current.iter().enumerate() {
            let Some(candidate) = candidate else { continue };
            let replace = match best {
                None => true,
                Some(best_index) => {
                    workspace_sort_compare(
                        columns,
                        categories,
                        sort_keys,
                        candidate,
                        current[best_index]
                            .as_ref()
                            .ok_or_else(|| Error::input("External sort merge state is invalid"))?,
                    )? == std::cmp::Ordering::Less
                }
            };
            if replace {
                best = Some(index);
            }
        }
        let best = best.ok_or_else(|| Error::input("Private sort run ended before all rows"))?;
        let record = current[best]
            .take()
            .ok_or_else(|| Error::input("External sort merge state is invalid"))?;
        if page.range.contains(&position) {
            page_rows.push(workspace_sort_page_row(&record, categories)?);
        }
        current[best] = read_workspace_sort_record(&mut readers[best], columns.len())?;
    }
    if current.iter().any(Option::is_some) {
        return Err(Error::input(
            "Private sort run contains unexpected extra rows",
        ));
    }
    Ok(page_rows)
}

const MAX_NUMERIC_EXPRESSION_DEPTH: usize = 16;
const MAX_NUMERIC_EXPRESSION_NODES: usize = 64;
const MAX_EXACT_FLOAT64_INTEGER: u64 = 9_007_199_254_740_992;

fn validate_metadata(metadata: &ColumnMetadata) -> Result<()> {
    for value in [&metadata.label, &metadata.unit].into_iter().flatten() {
        if value.chars().count() > MAX_METADATA_CHARS || value.chars().any(char::is_control) {
            return Err(Error::input(
                "Column labels and units must be printable and at most 256 characters",
            ));
        }
    }
    Ok(())
}

fn validate_numeric_expression(
    expression: &NumericExpr,
    table: &TypedTable,
    depth: usize,
    nodes: &mut usize,
) -> Result<()> {
    *nodes += 1;
    if depth > MAX_NUMERIC_EXPRESSION_DEPTH || *nodes > MAX_NUMERIC_EXPRESSION_NODES {
        return Err(Error::new(
            ErrorKind::Limit,
            "Numeric expressions are limited to depth 16 and 64 nodes",
        ));
    }
    match expression {
        NumericExpr::Literal { value } if !value.is_finite() => {
            return Err(Error::input("Numeric expression literals must be finite"));
        }
        NumericExpr::Column { name } => {
            let index = table.column_index(name)?;
            if !matches!(
                table.columns[index].kind,
                ColumnType::Int64 | ColumnType::UInt64 | ColumnType::Float64
            ) {
                return Err(Error::input(format!(
                    "Numeric expression column {name:?} must have a numeric type"
                )));
            }
        }
        NumericExpr::Add { left, right }
        | NumericExpr::Subtract { left, right }
        | NumericExpr::Multiply { left, right }
        | NumericExpr::Divide { left, right } => {
            validate_numeric_expression(left, table, depth + 1, nodes)?;
            validate_numeric_expression(right, table, depth + 1, nodes)?;
        }
        NumericExpr::Negate { value }
        | NumericExpr::Absolute { value }
        | NumericExpr::SquareRoot { value }
        | NumericExpr::Log10 { value } => {
            validate_numeric_expression(value, table, depth + 1, nodes)?;
        }
        NumericExpr::Round {
            value,
            decimal_places,
        } => {
            if !(-12..=12).contains(decimal_places) {
                return Err(Error::input(
                    "Numeric expression round precision must be from -12 through 12",
                ));
            }
            validate_numeric_expression(value, table, depth + 1, nodes)?;
        }
        NumericExpr::Clip {
            value,
            minimum,
            maximum,
        } => {
            if !minimum.is_finite() || !maximum.is_finite() || minimum > maximum {
                return Err(Error::input(
                    "Numeric expression clip bounds must be finite and ordered",
                ));
            }
            validate_numeric_expression(value, table, depth + 1, nodes)?;
        }
        NumericExpr::Literal { .. } => {}
    }
    Ok(())
}

fn scalar_to_f64(column: &Column, value: &Scalar) -> Result<Option<f64>> {
    match value {
        Scalar::Null => Ok(None),
        Scalar::Int64(value) if value.unsigned_abs() <= MAX_EXACT_FLOAT64_INTEGER => {
            Ok(Some(*value as f64))
        }
        Scalar::UInt64(value) if *value <= MAX_EXACT_FLOAT64_INTEGER => Ok(Some(*value as f64)),
        Scalar::Float64(value) if value.is_finite() => Ok(Some(*value)),
        Scalar::Int64(_) | Scalar::UInt64(_) => Err(Error::input(format!(
            "Integer in column {:?} exceeds the exact float64 expression range",
            column.name
        ))),
        _ => Err(Error::input(format!(
            "Value in column {:?} is not a finite numeric value",
            column.name
        ))),
    }
}

fn finite_numeric_result(value: f64) -> Result<f64> {
    value
        .is_finite()
        .then_some(value)
        .ok_or_else(|| Error::input("Numeric expression produced a non-finite result"))
}

fn evaluate_numeric_unary(
    expression: &NumericExpr,
    table: &TypedTable,
    row: usize,
    operation: impl Fn(f64) -> Result<f64>,
) -> Result<Option<f64>> {
    evaluate_numeric_expression(expression, table, row)?
        .map(|value| operation(value).and_then(finite_numeric_result))
        .transpose()
}

fn evaluate_numeric_binary(
    left: &NumericExpr,
    right: &NumericExpr,
    table: &TypedTable,
    row: usize,
    operation: impl Fn(f64, f64) -> f64,
) -> Result<Option<f64>> {
    let left = evaluate_numeric_expression(left, table, row)?;
    let Some(left) = left else {
        return Ok(None);
    };
    let right = evaluate_numeric_expression(right, table, row)?;
    right
        .map(|right| finite_numeric_result(operation(left, right)))
        .transpose()
}

fn evaluate_numeric_expression(
    expression: &NumericExpr,
    table: &TypedTable,
    row: usize,
) -> Result<Option<f64>> {
    match expression {
        NumericExpr::Literal { value } => finite_numeric_result(*value).map(Some),
        NumericExpr::Column { name } => {
            let index = table.column_index(name)?;
            scalar_to_f64(&table.columns[index], &table.columns[index].values[row])
        }
        NumericExpr::Add { left, right } => {
            evaluate_numeric_binary(left, right, table, row, |a, b| a + b)
        }
        NumericExpr::Subtract { left, right } => {
            evaluate_numeric_binary(left, right, table, row, |a, b| a - b)
        }
        NumericExpr::Multiply { left, right } => {
            evaluate_numeric_binary(left, right, table, row, |a, b| a * b)
        }
        NumericExpr::Divide { left, right } => {
            let left = evaluate_numeric_expression(left, table, row)?;
            let Some(left) = left else {
                return Ok(None);
            };
            let right = evaluate_numeric_expression(right, table, row)?;
            match right {
                Some(right) => {
                    if right == 0.0 {
                        Err(Error::input("Numeric expression division by zero"))
                    } else {
                        finite_numeric_result(left / right).map(Some)
                    }
                }
                None => Ok(None),
            }
        }
        NumericExpr::Negate { value } => {
            evaluate_numeric_unary(value, table, row, |value| Ok(-value))
        }
        NumericExpr::Absolute { value } => {
            evaluate_numeric_unary(value, table, row, |value| Ok(value.abs()))
        }
        NumericExpr::SquareRoot { value } => evaluate_numeric_unary(value, table, row, |value| {
            if value < 0.0 {
                Err(Error::input(
                    "Numeric expression square root requires a nonnegative value",
                ))
            } else {
                Ok(value.sqrt())
            }
        }),
        NumericExpr::Log10 { value } => evaluate_numeric_unary(value, table, row, |value| {
            if value <= 0.0 {
                Err(Error::input(
                    "Numeric expression log10 requires a positive value",
                ))
            } else {
                Ok(value.log10())
            }
        }),
        NumericExpr::Round {
            value,
            decimal_places,
        } => evaluate_numeric_unary(value, table, row, |value| {
            let factor = 10.0_f64.powi(*decimal_places);
            let scaled = value * factor;
            if !scaled.is_finite() {
                return Err(Error::input("Numeric expression rounding overflowed"));
            }
            Ok(scaled.round() / factor)
        }),
        NumericExpr::Clip {
            value,
            minimum,
            maximum,
        } => evaluate_numeric_unary(value, table, row, |value| {
            Ok(value.clamp(*minimum, *maximum))
        }),
    }
}

const MAX_BOOLEAN_EXPRESSION_DEPTH: usize = 16;
const MAX_BOOLEAN_EXPRESSION_NODES: usize = 64;

fn validate_boolean_expression(
    expression: &BooleanExpr,
    table: &TypedTable,
    depth: usize,
    nodes: &mut usize,
) -> Result<()> {
    *nodes += 1;
    if depth > MAX_BOOLEAN_EXPRESSION_DEPTH || *nodes > MAX_BOOLEAN_EXPRESSION_NODES {
        return Err(Error::new(
            ErrorKind::Limit,
            "Boolean expressions are limited to depth 16 and 64 nodes",
        ));
    }
    match expression {
        BooleanExpr::Column { name } => {
            let index = table.column_index(name)?;
            if table.columns[index].kind != ColumnType::Boolean {
                return Err(Error::input(format!(
                    "Boolean expression column {name:?} must have Boolean type"
                )));
            }
        }
        BooleanExpr::IsNull { column } => {
            table.column_index(column)?;
        }
        BooleanExpr::CompareColumns { left, right, .. } => {
            let left_index = table.column_index(left)?;
            let right_index = table.column_index(right)?;
            let left_kind = table.columns[left_index].kind;
            let right_kind = table.columns[right_index].kind;
            let text_pair = matches!(left_kind, ColumnType::String | ColumnType::Categorical)
                && matches!(right_kind, ColumnType::String | ColumnType::Categorical);
            if left_kind != right_kind && !text_pair {
                return Err(Error::input(format!(
                    "Boolean comparison columns {left:?} and {right:?} have incompatible types"
                )));
            }
            validate_datetime_ordering(&table.columns[left_index])?;
            validate_datetime_ordering(&table.columns[right_index])?;
        }
        BooleanExpr::CompareNumbers { left, right, .. } => {
            let mut numeric_nodes = 0;
            validate_numeric_expression(left, table, 1, &mut numeric_nodes)?;
            validate_numeric_expression(right, table, 1, &mut numeric_nodes)?;
            *nodes = (*nodes).saturating_add(numeric_nodes);
            if *nodes > MAX_BOOLEAN_EXPRESSION_NODES {
                return Err(Error::new(
                    ErrorKind::Limit,
                    "Boolean expressions are limited to depth 16 and 64 nodes",
                ));
            }
        }
        BooleanExpr::Contains { column, value, .. } => {
            if value.len() > MAX_STRING_EXPRESSION_CELL_BYTES {
                return Err(Error::new(
                    ErrorKind::Limit,
                    "Boolean text predicates are limited to 1 MiB",
                ));
            }
            let index = table.column_index(column)?;
            if !matches!(
                table.columns[index].kind,
                ColumnType::String | ColumnType::Categorical
            ) {
                return Err(Error::input(format!(
                    "Boolean contains column {column:?} must be string or categorical"
                )));
            }
        }
        BooleanExpr::Not { value } => {
            validate_boolean_expression(value, table, depth + 1, nodes)?;
        }
        BooleanExpr::And { left, right } | BooleanExpr::Or { left, right } => {
            validate_boolean_expression(left, table, depth + 1, nodes)?;
            validate_boolean_expression(right, table, depth + 1, nodes)?;
        }
        BooleanExpr::Literal { .. } => {}
    }
    Ok(())
}

fn compare_columns(
    left_column: &Column,
    left: &Scalar,
    right_column: &Column,
    right: &Scalar,
) -> Result<std::cmp::Ordering> {
    let text_value = |column: &Column, value: &Scalar| -> Result<Scalar> {
        match value {
            Scalar::Categorical(index) => column
                .categories
                .get(*index as usize)
                .cloned()
                .map(Scalar::String)
                .ok_or_else(|| Error::input("Typed categorical index is outside its dictionary")),
            Scalar::String(value) => Ok(Scalar::String(value.clone())),
            _ => Err(Error::input("Expected a text-compatible typed value")),
        }
    };
    if matches!(
        left_column.kind,
        ColumnType::String | ColumnType::Categorical
    ) && matches!(
        right_column.kind,
        ColumnType::String | ColumnType::Categorical
    ) {
        return compare_scalar(
            left_column,
            &text_value(left_column, left)?,
            &text_value(right_column, right)?,
        );
    }
    compare_scalar(left_column, left, right)
}

fn comparison_matches(ordering: std::cmp::Ordering, comparison: TypedComparison) -> bool {
    use std::cmp::Ordering;
    match comparison {
        TypedComparison::Eq => ordering == Ordering::Equal,
        TypedComparison::Ne => ordering != Ordering::Equal,
        TypedComparison::Lt => ordering == Ordering::Less,
        TypedComparison::Lte => ordering != Ordering::Greater,
        TypedComparison::Gt => ordering == Ordering::Greater,
        TypedComparison::Gte => ordering != Ordering::Less,
    }
}

fn evaluate_boolean_expression(
    expression: &BooleanExpr,
    table: &TypedTable,
    row: usize,
) -> Result<Option<bool>> {
    match expression {
        BooleanExpr::Literal { value } => Ok(Some(*value)),
        BooleanExpr::Column { name } => {
            let index = table.column_index(name)?;
            match &table.columns[index].values[row] {
                Scalar::Boolean(value) => Ok(Some(*value)),
                Scalar::Null => Ok(None),
                _ => Err(Error::input("Boolean expression column changed type")),
            }
        }
        BooleanExpr::IsNull { column } => {
            let index = table.column_index(column)?;
            Ok(Some(matches!(
                &table.columns[index].values[row],
                Scalar::Null
            )))
        }
        BooleanExpr::CompareColumns {
            left,
            right,
            comparison,
        } => {
            let left_index = table.column_index(left)?;
            let right_index = table.column_index(right)?;
            let left_value = &table.columns[left_index].values[row];
            let right_value = &table.columns[right_index].values[row];
            if matches!(left_value, Scalar::Null) || matches!(right_value, Scalar::Null) {
                Ok(None)
            } else {
                let ordering = compare_columns(
                    &table.columns[left_index],
                    left_value,
                    &table.columns[right_index],
                    right_value,
                )?;
                Ok(Some(comparison_matches(ordering, *comparison)))
            }
        }
        BooleanExpr::CompareNumbers {
            left,
            right,
            comparison,
        } => {
            let left_value = evaluate_numeric_expression(left, table, row)?;
            let right_value = evaluate_numeric_expression(right, table, row)?;
            match (left_value, right_value) {
                (Some(left), Some(right)) => {
                    let ordering = if left == right {
                        std::cmp::Ordering::Equal
                    } else {
                        left.total_cmp(&right)
                    };
                    Ok(Some(comparison_matches(ordering, *comparison)))
                }
                _ => Ok(None),
            }
        }
        BooleanExpr::Contains {
            column,
            value,
            case_insensitive,
        } => {
            let index = table.column_index(column)?;
            let column = &table.columns[index];
            let cell = match &column.values[row] {
                Scalar::Null => return Ok(None),
                Scalar::String(value) => value.as_str(),
                Scalar::Categorical(index) => column
                    .categories
                    .get(*index as usize)
                    .map(String::as_str)
                    .ok_or_else(|| {
                        Error::input("Typed categorical index is outside its dictionary")
                    })?,
                _ => return Err(Error::input("Boolean contains column is not textual")),
            };
            if *case_insensitive {
                Ok(Some(cell.to_lowercase().contains(&value.to_lowercase())))
            } else {
                Ok(Some(cell.contains(value)))
            }
        }
        BooleanExpr::Not { value } => {
            Ok(evaluate_boolean_expression(value, table, row)?.map(|value| !value))
        }
        BooleanExpr::And { left, right } => {
            let left = evaluate_boolean_expression(left, table, row)?;
            let right = evaluate_boolean_expression(right, table, row)?;
            Ok(match (left, right) {
                (Some(false), _) | (_, Some(false)) => Some(false),
                (Some(true), Some(true)) => Some(true),
                _ => None,
            })
        }
        BooleanExpr::Or { left, right } => {
            let left = evaluate_boolean_expression(left, table, row)?;
            let right = evaluate_boolean_expression(right, table, row)?;
            Ok(match (left, right) {
                (Some(true), _) | (_, Some(true)) => Some(true),
                (Some(false), Some(false)) => Some(false),
                _ => None,
            })
        }
    }
}

fn validate_string_expression(
    expression: &StringExpr,
    table: &TypedTable,
    depth: usize,
    nodes: &mut usize,
) -> Result<()> {
    *nodes = nodes
        .checked_add(1)
        .filter(|count| *count <= MAX_STRING_EXPRESSION_NODES)
        .ok_or_else(|| Error::input("String expression exceeds the 128-node limit"))?;
    if depth > MAX_STRING_EXPRESSION_DEPTH {
        return Err(Error::input(
            "String expression exceeds the 16-level depth limit",
        ));
    }
    match expression {
        StringExpr::Literal { value } => {
            if value.len() > MAX_STRING_EXPRESSION_LITERAL_BYTES {
                return Err(Error::input("String expression literal exceeds 16 KiB"));
            }
        }
        StringExpr::Column { name } => {
            let index = table.column_index(name)?;
            if !matches!(
                table.columns[index].kind,
                ColumnType::String | ColumnType::Categorical
            ) {
                return Err(Error::input(format!(
                    "String expression column {name:?} must be String or Categorical"
                )));
            }
        }
        StringExpr::Concat { values } | StringExpr::Coalesce { values } => {
            if !(2..=32).contains(&values.len()) {
                return Err(Error::input(
                    "String expression concat/coalesce requires 2–32 operands",
                ));
            }
            for value in values {
                validate_string_expression(value, table, depth + 1, nodes)?;
            }
        }
        StringExpr::Trim { value }
        | StringExpr::Lower { value }
        | StringExpr::Upper { value }
        | StringExpr::CollapseWhitespace { value } => {
            validate_string_expression(value, table, depth + 1, nodes)?;
        }
        StringExpr::ReplaceLiteral {
            value,
            find,
            replace,
        } => {
            if find.is_empty()
                || find.chars().count() > 1024
                || replace.len() > MAX_STRING_EXPRESSION_LITERAL_BYTES
            {
                return Err(Error::input(
                    "String replacement needs a nonempty search (up to 1,024 characters) and replacement up to 16 KiB",
                ));
            }
            validate_string_expression(value, table, depth + 1, nodes)?;
        }
    }
    Ok(())
}

fn evaluate_string_expression(
    expression: &StringExpr,
    table: &TypedTable,
    row: usize,
    byte_limit: usize,
) -> Result<Option<String>> {
    let checked = |value: String| {
        if value.len() <= byte_limit {
            Ok(Some(value))
        } else {
            Err(Error::new(
                ErrorKind::Limit,
                "String expression cell exceeds the 1 MiB limit",
            ))
        }
    };
    match expression {
        StringExpr::Literal { value } => checked(value.clone()),
        StringExpr::Column { name } => {
            let index = table.column_index(name)?;
            let column = &table.columns[index];
            match &column.values[row] {
                Scalar::Null => Ok(None),
                Scalar::String(value) => {
                    let text = column.raw_text[row].as_deref().unwrap_or(value);
                    if text.len() > byte_limit {
                        Err(Error::new(
                            ErrorKind::Limit,
                            "String expression source cell exceeds the 1 MiB limit",
                        ))
                    } else {
                        Ok(Some(text.to_owned()))
                    }
                }
                Scalar::Categorical(index) => {
                    let text = column.categories.get(*index as usize).ok_or_else(|| {
                        Error::input("Categorical expression index is outside its dictionary")
                    })?;
                    if text.len() > byte_limit {
                        Err(Error::new(
                            ErrorKind::Limit,
                            "String expression source cell exceeds the 1 MiB limit",
                        ))
                    } else {
                        Ok(Some(text.clone()))
                    }
                }
                _ => Err(Error::input(
                    "String expression encountered a non-text scalar",
                )),
            }
        }
        StringExpr::Concat { values } => {
            let mut output = String::new();
            for expression in values {
                let Some(value) = evaluate_string_expression(expression, table, row, byte_limit)?
                else {
                    return Ok(None);
                };
                let size = output
                    .len()
                    .checked_add(value.len())
                    .filter(|size| *size <= byte_limit)
                    .ok_or_else(|| {
                        Error::new(
                            ErrorKind::Limit,
                            "String expression cell exceeds the 1 MiB limit",
                        )
                    })?;
                output.reserve(size.saturating_sub(output.len()));
                output.push_str(&value);
            }
            Ok(Some(output))
        }
        StringExpr::Coalesce { values } => {
            for expression in values {
                if let Some(value) = evaluate_string_expression(expression, table, row, byte_limit)?
                {
                    return Ok(Some(value));
                }
            }
            Ok(None)
        }
        StringExpr::Trim { value } => evaluate_string_expression(value, table, row, byte_limit)?
            .map(|value| checked(value.trim().to_owned()))
            .transpose()
            .map(Option::flatten),
        StringExpr::Lower { value } => evaluate_string_expression(value, table, row, byte_limit)?
            .map(|value| checked(value.to_lowercase()))
            .transpose()
            .map(Option::flatten),
        StringExpr::Upper { value } => evaluate_string_expression(value, table, row, byte_limit)?
            .map(|value| checked(value.to_uppercase()))
            .transpose()
            .map(Option::flatten),
        StringExpr::CollapseWhitespace { value } => {
            evaluate_string_expression(value, table, row, byte_limit)?
                .map(|value| checked(value.split_whitespace().collect::<Vec<_>>().join(" ")))
                .transpose()
                .map(Option::flatten)
        }
        StringExpr::ReplaceLiteral {
            value,
            find,
            replace,
        } => evaluate_string_expression(value, table, row, byte_limit)?
            .map(|value| {
                let occurrences = value.matches(find).count();
                let removed = find.len().checked_mul(occurrences).ok_or_else(|| {
                    Error::new(ErrorKind::Limit, "String replacement size overflow")
                })?;
                let added = replace.len().checked_mul(occurrences).ok_or_else(|| {
                    Error::new(ErrorKind::Limit, "String replacement size overflow")
                })?;
                let size = value
                    .len()
                    .checked_sub(removed)
                    .and_then(|size| size.checked_add(added))
                    .filter(|size| *size <= byte_limit)
                    .ok_or_else(|| {
                        Error::new(
                            ErrorKind::Limit,
                            "String expression cell exceeds the 1 MiB limit",
                        )
                    })?;
                let mut output = String::with_capacity(size);
                output.push_str(&value.replace(find, replace));
                Ok(Some(output))
            })
            .transpose()
            .map(Option::flatten),
    }
}

/// A bounded columnar typed view built from a text import without modifying source cells.
#[derive(Debug)]
pub(crate) struct TypedTable {
    columns: Vec<Column>,
    rows: usize,
}

fn write_typed_parquet_batch(
    writer: &mut ArrowWriter<OutputLimitWriter<'_>>,
    records: &[csv::StringRecord],
    headers: &[String],
    kinds: &[ColumnType],
    metadata: &BTreeMap<String, ColumnMetadata>,
    schema: &Arc<Schema>,
    job: &Job,
) -> Result<()> {
    let mut arrays = Vec::with_capacity(headers.len());
    for (index, name) in headers.iter().enumerate() {
        job.check()?;
        let mut values = Vec::with_capacity(records.len());
        let mut categories = Vec::new();
        let mut category_ids = HashMap::new();
        for record in records {
            job.check()?;
            let value = convert_cell(
                name,
                kinds[index],
                &record[index],
                &mut categories,
                &mut category_ids,
            )
            .map_err(|error| {
                Error::input(format!("Row in typed import, column {name:?}: {error}"))
            })?;
            values.push(value);
        }
        let column = Column {
            name: name.clone(),
            kind: kinds[index],
            raw_text: vec![None; values.len()],
            values,
            categories,
            metadata: metadata.get(name).cloned().unwrap_or_default(),
        };
        let (_, array, _) = arrow_column(&column)?;
        arrays.push(array);
    }
    let batch = arrow_array::RecordBatch::try_new(schema.clone(), arrays)
        .map_err(|error| Error::input(error.to_string()))?;
    job.check()?;
    writer.write(&batch).map_err(|error| {
        if writer.inner().exceeded {
            Error::new(
                ErrorKind::Limit,
                "Typed Parquet output exceeds the 512 MiB limit",
            )
        } else {
            Error::input(error.to_string())
        }
    })
}

fn parquet_scalar_at(array: &ArrayRef, row: usize) -> Result<Scalar> {
    if array.is_null(row) {
        return Ok(Scalar::Null);
    }
    let invalid = || Error::input("Unsupported Parquet predicate value type");
    Ok(match array.data_type() {
        DataType::Boolean => Scalar::Boolean(
            array
                .as_any()
                .downcast_ref::<BooleanArray>()
                .ok_or_else(invalid)?
                .value(row),
        ),
        DataType::Int64 => Scalar::Int64(
            array
                .as_any()
                .downcast_ref::<Int64Array>()
                .ok_or_else(invalid)?
                .value(row),
        ),
        DataType::UInt64 => Scalar::UInt64(
            array
                .as_any()
                .downcast_ref::<UInt64Array>()
                .ok_or_else(invalid)?
                .value(row),
        ),
        DataType::Float64 => {
            let value = array
                .as_any()
                .downcast_ref::<Float64Array>()
                .ok_or_else(invalid)?
                .value(row);
            if !value.is_finite() {
                return Err(Error::input(
                    "Non-finite Parquet predicate values are rejected",
                ));
            }
            Scalar::Float64(value)
        }
        DataType::Date32 => {
            let days = array
                .as_any()
                .downcast_ref::<Date32Array>()
                .ok_or_else(invalid)?
                .value(row);
            Scalar::Date(date_from_days_since_epoch(i64::from(days))?)
        }
        DataType::Time64(TimeUnit::Nanosecond) => {
            let value = array
                .as_any()
                .downcast_ref::<Time64NanosecondArray>()
                .ok_or_else(invalid)?
                .value(row);
            const NANOS_PER_DAY: i64 = 86_400_000_000_000;
            if !(0..NANOS_PER_DAY).contains(&value) {
                return Err(Error::input("Parquet time value is outside one day"));
            }
            Scalar::Time(Time {
                seconds: u32::try_from(value / 1_000_000_000)
                    .map_err(|_| Error::input("Parquet time value is out of range"))?,
                nanoseconds: u32::try_from(value % 1_000_000_000)
                    .map_err(|_| Error::input("Parquet time fraction is out of range"))?,
            })
        }
        DataType::Timestamp(TimeUnit::Nanosecond, timezone) => {
            let array = array
                .as_any()
                .downcast_ref::<TimestampNanosecondArray>()
                .ok_or_else(invalid)?;
            Scalar::DateTime(datetime_from_epoch_nanoseconds(
                array.value(row),
                timezone.is_some(),
            )?)
        }
        DataType::Dictionary(key_type, value_type)
            if key_type.as_ref() == &DataType::Int32 && value_type.as_ref() == &DataType::Utf8 =>
        {
            let dictionary = array
                .as_any()
                .downcast_ref::<DictionaryArray<Int32Type>>()
                .ok_or_else(invalid)?;
            let key = usize::try_from(dictionary.keys().value(row))
                .map_err(|_| Error::input("Categorical dictionary key is negative"))?;
            let values = dictionary
                .values()
                .as_any()
                .downcast_ref::<StringArray>()
                .ok_or_else(invalid)?;
            if key >= values.len() {
                return Err(Error::input("Categorical dictionary key is out of range"));
            }
            Scalar::String(values.value(key).to_owned())
        }
        DataType::Utf8 => Scalar::String(
            array
                .as_any()
                .downcast_ref::<StringArray>()
                .ok_or_else(invalid)?
                .value(row)
                .to_owned(),
        ),
        _ => return Err(invalid()),
    })
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct StreamQueryFilter {
    column: String,
    comparison: String,
    #[serde(default)]
    value: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct StreamTypedQueryRequest {
    columns: Vec<String>,
    #[serde(default)]
    filter: Option<StreamQueryFilter>,
    #[serde(default)]
    filters: Vec<StreamQueryFilter>,
    #[serde(default)]
    filter_logic: StreamFilterLogic,
    #[serde(default)]
    expressions: Vec<StreamArithmeticExpression>,
    /// Composable bounded string expressions evaluated directly on batches.
    #[serde(default)]
    string_expressions: Vec<StreamStringExpression>,
    #[serde(default)]
    group_by: Vec<String>,
    #[serde(default)]
    aggregations: Vec<StreamAggregation>,
    #[serde(default)]
    schema: Option<serde_json::Value>,
    #[serde(default = "default_stream_group_memory_bytes")]
    memory_budget_bytes: usize,
    #[serde(default = "default_stream_group_temp_bytes")]
    temporary_storage_budget_bytes: u64,
}

#[derive(Debug, Clone, Copy, Deserialize)]
#[serde(rename_all = "snake_case")]
enum StreamJoinKind {
    Inner,
    Left,
    Right,
    Full,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct StreamTypedJoinRequest {
    right_path: PathBuf,
    left_keys: Vec<String>,
    right_keys: Vec<String>,
    kind: StreamJoinKind,
    #[serde(default)]
    left_schema: Option<serde_json::Value>,
    #[serde(default)]
    right_schema: Option<serde_json::Value>,
    #[serde(default = "default_stream_join_memory_bytes")]
    memory_budget_bytes: usize,
    #[serde(default = "default_stream_join_temp_bytes")]
    temporary_storage_budget_bytes: u64,
    #[serde(default = "default_stream_join_output_rows")]
    output_row_limit: u64,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct StreamTypedJoinPipelineRequest {
    join: serde_json::Value,
    query: serde_json::Value,
}

fn default_stream_join_output_rows() -> u64 {
    MAX_STREAM_JOIN_OUTPUT_ROWS
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct StreamAggregation {
    name: String,
    column: String,
    function: String,
}

#[derive(Clone, Copy)]
enum StreamAggregateFunction {
    Count,
    Sum,
    Mean,
    /// Unbiased sample variance (n - 1 denominator), accumulated with Welford's method.
    Variance,
    /// Sample standard deviation derived from the Welford sample variance.
    StdDev,
    Min,
    Max,
}

struct StreamAggregatePlan {
    batch_index: usize,
    function: StreamAggregateFunction,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct StreamAggregateState {
    version: u8,
    keys: Vec<Scalar>,
    accumulators: Vec<StreamAggregateAccumulator>,
}

impl StreamAggregateState {
    fn merge(&mut self, other: Self) -> Result<()> {
        if self.version != STREAM_AGGREGATE_STATE_VERSION
            || other.version != STREAM_AGGREGATE_STATE_VERSION
            || self.keys.len() != other.keys.len()
            || !self
                .keys
                .iter()
                .zip(&other.keys)
                .all(|(left, right)| group_scalars_equal(left, right))
            || self.accumulators.len() != other.accumulators.len()
        {
            return Err(Error::input("Spilled grouped state does not match its key"));
        }
        for (left, right) in self.accumulators.iter_mut().zip(other.accumulators) {
            left.merge(right)?;
        }
        Ok(())
    }
}

fn group_scalars_equal(left: &Scalar, right: &Scalar) -> bool {
    match (left, right) {
        (Scalar::DateTime(left), Scalar::DateTime(right)) => {
            let instant = |value: &DateTime| {
                i128::from(value.date.days_since_epoch()) * 86_400 + i128::from(value.time.seconds)
                    - i128::from(value.offset_minutes.unwrap_or(0)) * 60
            };
            instant(left) == instant(right) && left.time.nanoseconds == right.time.nanoseconds
        }
        (Scalar::Float64(left), Scalar::Float64(right)) => left == right,
        _ => left == right,
    }
}

/// Temporary SQLite-backed run store for partial typed aggregate states.
/// Each flush writes one bounded in-memory run; finalization reads sorted runs
/// by group key and merges states incrementally. SQLite's page cap bounds the
/// private spool, and TempDir removes database/journal files on every exit path.
struct DiskAggregateSpill {
    database: Connection,
    // Fields drop in declaration order: close SQLite before removing the
    // private directory, which is required on Windows.
    _directory: tempfile::TempDir,
    next_run: i64,
    bytes_written: u64,
    storage_limit: u64,
    runs: u64,
    state_rows: u64,
}

fn aggregate_spill_sql_error(context: &str, error: rusqlite::Error) -> Error {
    if matches!(
        &error,
        rusqlite::Error::SqliteFailure(code, _)
            if code.code == rusqlite::ErrorCode::DiskFull
    ) {
        Error::new(
            ErrorKind::Limit,
            "Disk-backed aggregation exhausted its temporary-storage budget",
        )
    } else {
        Error::input(format!("{context}: {error}"))
    }
}

impl DiskAggregateSpill {
    fn new(storage_limit: u64) -> Result<Self> {
        let directory = tempfile::tempdir().map_err(|error| {
            Error::input(format!(
                "Could not create private aggregation workspace: {error}"
            ))
        })?;
        let database =
            Connection::open(directory.path().join("aggregate-runs.sqlite")).map_err(|error| {
                Error::input(format!("Could not create aggregation spool: {error}"))
            })?;
        database
            .pragma_update(None, "page_size", 4096_i64)
            .map_err(|error| {
                Error::input(format!("Could not configure aggregation spool: {error}"))
            })?;
        database
            .pragma_update(None, "cache_size", -8192_i64)
            .map_err(|error| Error::input(format!("Could not bound aggregation cache: {error}")))?;
        database
            .pragma_update(None, "temp_store", "FILE")
            .map_err(|error| {
                Error::input(format!("Could not configure aggregation spool: {error}"))
            })?;
        database
            .pragma_update(None, "mmap_size", 0_i64)
            .map_err(|error| {
                Error::input(format!("Could not bound aggregation mapping: {error}"))
            })?;
        database
            .pragma_update(None, "journal_mode", "OFF")
            .map_err(|error| {
                Error::input(format!(
                    "Could not configure private aggregation journal: {error}"
                ))
            })?;
        let page_limit = i64::try_from((storage_limit / 4096).max(1)).map_err(|_| {
            Error::new(
                ErrorKind::Limit,
                "Temporary aggregation budget is too large",
            )
        })?;
        database
            .query_row(
                &format!("PRAGMA max_page_count = {page_limit}"),
                [],
                |row| row.get::<_, i64>(0),
            )
            .map_err(|error| {
                Error::input(format!(
                    "Could not enforce aggregation storage budget: {error}"
                ))
            })?;
        database
            .execute_batch(
                "CREATE TABLE partial_states(\
                    group_key TEXT NOT NULL,\
                    run_id INTEGER NOT NULL,\
                    state_json TEXT NOT NULL,\
                    PRIMARY KEY(group_key, run_id)\
                ) WITHOUT ROWID;",
            )
            .map_err(|error| {
                Error::input(format!("Could not initialize aggregation spool: {error}"))
            })?;
        Ok(Self {
            _directory: directory,
            database,
            next_run: 0,
            bytes_written: 0,
            storage_limit,
            runs: 0,
            state_rows: 0,
        })
    }

    fn flush(&mut self, groups: HashMap<String, StreamAggregateState>, job: &Job) -> Result<()> {
        if groups.is_empty() {
            return Ok(());
        }
        let run_id = self.next_run;
        let rows_in_run = groups.len() as u64;
        self.next_run = self.next_run.checked_add(1).ok_or_else(|| {
            Error::new(
                ErrorKind::Limit,
                "Aggregation spill run count exceeded its limit",
            )
        })?;
        let transaction = self.database.transaction().map_err(|error| {
            aggregate_spill_sql_error("Could not start aggregation spool run", error)
        })?;
        {
            let mut insert = transaction
                .prepare(
                    "INSERT INTO partial_states(group_key, run_id, state_json) VALUES (?1, ?2, ?3)",
                )
                .map_err(|error| {
                    aggregate_spill_sql_error("Could not prepare aggregation spool", error)
                })?;
            for (index, (key, state)) in groups.into_iter().enumerate() {
                if index.is_multiple_of(1_024) {
                    job.check()?;
                }
                let encoded = serde_json::to_string(&state).map_err(|error| {
                    Error::input(format!("Could not encode typed aggregate state: {error}"))
                })?;
                let row_bytes =
                    u64::try_from(key.len().saturating_add(encoded.len())).unwrap_or(u64::MAX);
                self.bytes_written =
                    self.bytes_written.checked_add(row_bytes).ok_or_else(|| {
                        Error::new(ErrorKind::Limit, "Temporary aggregation budget exceeded")
                    })?;
                if self.bytes_written > self.storage_limit {
                    return Err(Error::new(
                        ErrorKind::Limit,
                        "Disk-backed aggregation exceeded its temporary-storage budget",
                    ));
                }
                insert
                    .execute(params![key, run_id, encoded])
                    .map_err(|error| {
                        aggregate_spill_sql_error("Could not write aggregation spool", error)
                    })?;
            }
        }
        transaction.commit().map_err(|error| {
            aggregate_spill_sql_error("Could not commit aggregation spill run", error)
        })?;
        self.runs = self.runs.saturating_add(1);
        self.state_rows = self.state_rows.saturating_add(rows_in_run);
        Ok(())
    }

    fn for_each_merged_group(
        &self,
        job: &Job,
        input_rows: u64,
        mut emit: impl FnMut(String, StreamAggregateState) -> Result<()>,
        mut after_emit: impl FnMut() -> Result<()>,
    ) -> Result<()> {
        let mut statement = self
            .database
            .prepare("SELECT group_key, state_json FROM partial_states ORDER BY group_key, run_id")
            .map_err(|error| Error::input(format!("Could not read aggregation runs: {error}")))?;
        let mut rows = statement
            .query([])
            .map_err(|error| Error::input(format!("Could not read aggregation runs: {error}")))?;
        let mut pending: Option<(String, StreamAggregateState)> = None;
        let mut read = 0_u64;
        let total = input_rows.saturating_add(self.state_rows);
        job.progress(input_rows, total);
        while let Some(row) = rows
            .next()
            .map_err(|error| Error::input(format!("Could not read aggregation run: {error}")))?
        {
            if read.is_multiple_of(1_024) {
                job.check()?;
            }
            read = read.saturating_add(1);
            if read.is_multiple_of(1_024) {
                job.progress(input_rows.saturating_add(read), total);
            }
            let key = row.get::<_, String>(0).map_err(|error| {
                Error::input(format!("Malformed aggregation spool key: {error}"))
            })?;
            let encoded = row
                .get::<_, String>(1)
                .map_err(|error| Error::input(format!("Malformed aggregation state: {error}")))?;
            let state: StreamAggregateState = serde_json::from_str(&encoded).map_err(|error| {
                Error::input(format!("Malformed typed aggregation spill state: {error}"))
            })?;
            if state.version != STREAM_AGGREGATE_STATE_VERSION {
                return Err(Error::input(
                    "Unsupported typed aggregation spill-state version",
                ));
            }
            match pending.as_mut() {
                Some((pending_key, pending_state)) if pending_key == &key => {
                    pending_state.merge(state)?;
                }
                Some(_) => {
                    let (old_key, old_state) = pending.take().expect("pending state exists");
                    emit(old_key, old_state)?;
                    after_emit()?;
                    pending = Some((key, state));
                }
                None => pending = Some((key, state)),
            }
        }
        if let Some((key, state)) = pending {
            job.check()?;
            emit(key, state)?;
            after_emit()?;
        }
        job.progress(total, total);
        Ok(())
    }
}

#[derive(Clone)]
struct StreamJoinSource {
    path: PathBuf,
    schema: Arc<Schema>,
    rows: u64,
    declared_decoded_bytes: u64,
}

fn stream_join_batch_size(source: &StreamJoinSource, memory_budget_bytes: usize) -> usize {
    let estimated_row_bytes = source.declared_decoded_bytes / source.rows.max(1).max(1);
    let per_batch_budget = u64::try_from(memory_budget_bytes / 3).unwrap_or(u64::MAX);
    let conservative_row_estimate = estimated_row_bytes.saturating_mul(2).max(1);
    usize::try_from(per_batch_budget / conservative_row_estimate)
        .unwrap_or(STREAM_JOIN_BATCH_ROWS)
        .clamp(1, STREAM_JOIN_BATCH_ROWS)
}

fn inspect_stream_join_source(path: &Path) -> Result<StreamJoinSource> {
    let metadata = std::fs::metadata(path)
        .map_err(|error| Error::input(format!("Could not inspect join input: {error}")))?;
    if !metadata.is_file() || metadata.len() > MAX_STREAM_JOIN_INPUT_BYTES {
        return Err(Error::new(
            ErrorKind::Limit,
            "Streaming Parquet join inputs must be regular files no larger than 2 GiB",
        ));
    }
    let builder = ParquetRecordBatchReaderBuilder::try_new(
        File::open(path)
            .map_err(|error| Error::input(format!("Could not open typed join input: {error}")))?,
    )
    .map_err(|error| Error::input(format!("Could not read typed join schema: {error}")))?;
    let schema = builder.schema().clone();
    let rows = u64::try_from(builder.metadata().file_metadata().num_rows())
        .map_err(|_| Error::input("Invalid Parquet join row count"))?;
    if schema.fields().is_empty()
        || schema.fields().len() > MAX_COLS
        || builder.metadata().num_row_groups() > 8_192
        || rows > MAX_STREAM_JOIN_INPUT_ROWS
    {
        return Err(Error::new(
            ErrorKind::Limit,
            "Streaming Parquet joins allow at most 64 columns, 2 million rows and 8,192 row groups per input",
        ));
    }
    let mut names = std::collections::HashSet::new();
    if schema
        .fields()
        .iter()
        .any(|field| field.name().is_empty() || !names.insert(field.name()))
    {
        return Err(Error::input(
            "Typed join column names must be unique and nonempty",
        ));
    }
    let mut decoded_bytes = 0u64;
    for row_group in builder.metadata().row_groups() {
        for column in row_group.columns() {
            decoded_bytes = decoded_bytes
                .checked_add(
                    u64::try_from(column.uncompressed_size())
                        .map_err(|_| Error::input("Invalid Parquet decoded column size"))?,
                )
                .filter(|bytes| *bytes <= 512 * 1024 * 1024)
                .ok_or_else(|| {
                    Error::new(
                        ErrorKind::Limit,
                        "Each Parquet join input is limited to 512 MiB of declared decoded columns",
                    )
                })?;
        }
    }
    Ok(StreamJoinSource {
        path: path.to_path_buf(),
        schema,
        rows,
        declared_decoded_bytes: decoded_bytes,
    })
}

fn stream_join_key_type_compatible(left: &DataType, right: &DataType) -> bool {
    let is_text = |data_type: &DataType| match data_type {
        DataType::Utf8 => true,
        DataType::Dictionary(key, value) => {
            key.as_ref() == &DataType::Int32 && value.as_ref() == &DataType::Utf8
        }
        _ => false,
    };
    match (left, right) {
        (DataType::Boolean, DataType::Boolean)
        | (DataType::Int64, DataType::Int64)
        | (DataType::UInt64, DataType::UInt64)
        | (DataType::Float64, DataType::Float64)
        | (DataType::Date32, DataType::Date32)
        | (DataType::Time64(TimeUnit::Nanosecond), DataType::Time64(TimeUnit::Nanosecond)) => true,
        (
            DataType::Timestamp(TimeUnit::Nanosecond, left_timezone),
            DataType::Timestamp(TimeUnit::Nanosecond, right_timezone),
        ) => left_timezone.is_some() == right_timezone.is_some(),
        _ if is_text(left) && is_text(right) => true,
        _ => false,
    }
}

fn normalize_stream_join_field(field: &Field, nullable: bool) -> Field {
    let mut metadata = field.metadata().clone();
    let data_type = match field.data_type() {
        DataType::Dictionary(key, value)
            if key.as_ref() == &DataType::Int32 && value.as_ref() == &DataType::Utf8 =>
        {
            metadata.insert("localwright.logical_type".into(), "categorical".into());
            DataType::Utf8
        }
        other => other.clone(),
    };
    Field::new(field.name(), data_type, nullable).with_metadata(metadata)
}

/// Disk-backed build-side rows for typed joins. SQLite bounds its cache and
/// database pages; the temporary directory contains only staged inputs and
/// this private spool and is removed on every exit path.
struct DiskTypedJoin {
    database: Connection,
    _directory: tempfile::TempDir,
    max_database_bytes: u64,
    memory_budget_bytes: usize,
    peak_database_bytes: u64,
    stored_rows: u64,
}

impl DiskTypedJoin {
    fn new(
        directory: tempfile::TempDir,
        max_database_bytes: u64,
        memory_budget_bytes: usize,
    ) -> Result<Self> {
        let database_path = directory.path().join("typed-join.sqlite");
        let database = Connection::open(&database_path)
            .map_err(|error| Error::input(format!("Could not create join spool: {error}")))?;
        database
            .pragma_update(None, "page_size", 4096_i64)
            .map_err(|error| Error::input(format!("Could not configure join spool: {error}")))?;
        let cache_kib = (memory_budget_bytes / 8 / 1024).clamp(256, 8 * 1024);
        database
            .pragma_update(None, "cache_size", -(cache_kib as i64))
            .map_err(|error| Error::input(format!("Could not bound join cache: {error}")))?;
        database
            .pragma_update(None, "temp_store", "FILE")
            .map_err(|error| Error::input(format!("Could not configure join spool: {error}")))?;
        database
            .pragma_update(None, "mmap_size", 0_i64)
            .map_err(|error| Error::input(format!("Could not bound join mapping: {error}")))?;
        database
            .pragma_update(None, "journal_mode", "OFF")
            .map_err(|error| Error::input(format!("Could not configure join spool: {error}")))?;
        let page_limit = i64::try_from(max_database_bytes / 4096).map_err(|_| {
            Error::new(
                ErrorKind::Limit,
                "Typed join temporary-storage budget is too large",
            )
        })?;
        if max_database_bytes < MIN_STREAM_JOIN_DATABASE_BYTES || page_limit < 3 {
            return Err(Error::new(
                ErrorKind::Limit,
                "Typed join temporary-storage budget is too small for its private index",
            ));
        }
        database
            .query_row(
                &format!("PRAGMA max_page_count = {page_limit}"),
                [],
                |row| row.get::<_, i64>(0),
            )
            .map_err(|error| {
                Error::input(format!("Could not enforce join storage budget: {error}"))
            })?;
        database
            .execute_batch(
                "CREATE TABLE build_rows(\
                    id INTEGER PRIMARY KEY,\
                    join_key TEXT,\
                    payload TEXT NOT NULL,\
                    matched INTEGER NOT NULL DEFAULT 0\
                );\
                CREATE INDEX build_rows_key_order ON build_rows(join_key, id);",
            )
            .map_err(|error| aggregate_spill_sql_error("Could not initialize join spool", error))?;
        let mut store = Self {
            database,
            _directory: directory,
            max_database_bytes,
            memory_budget_bytes,
            peak_database_bytes: 0,
            stored_rows: 0,
        };
        store.refresh_size()?;
        Ok(store)
    }

    fn insert_source(
        &mut self,
        source: &StreamJoinSource,
        key_indices: &[usize],
        job: &Job,
        progress_base: u64,
        progress_total: u64,
    ) -> Result<()> {
        let builder =
            ParquetRecordBatchReaderBuilder::try_new(File::open(&source.path).map_err(
                |error| Error::input(format!("Could not open build-side data: {error}")),
            )?)
            .map_err(|error| Error::input(format!("Could not read build-side data: {error}")))?;
        let batch_size = stream_join_batch_size(source, self.memory_budget_bytes);
        let mut reader = builder
            .with_batch_size(batch_size)
            .build()
            .map_err(|error| Error::input(format!("Could not decode build-side data: {error}")))?;
        let mut rows_read = 0u64;
        for batch in &mut reader {
            job.check()?;
            let batch = batch.map_err(|error| Error::input(error.to_string()))?;
            let decoded_bytes = batch
                .columns()
                .iter()
                .map(|array| array.get_array_memory_size())
                .sum::<usize>();
            if decoded_bytes > self.memory_budget_bytes / 3 {
                return Err(Error::new(
                    ErrorKind::Limit,
                    "One decoded join batch exceeds one third of the configured application memory budget",
                ));
            }
            let transaction = self.database.transaction().map_err(|error| {
                aggregate_spill_sql_error("Could not start join spool batch", error)
            })?;
            {
                let mut insert = transaction
                    .prepare("INSERT INTO build_rows(join_key, payload) VALUES (?1, ?2)")
                    .map_err(|error| {
                        aggregate_spill_sql_error("Could not prepare join spool", error)
                    })?;
                for row in 0..batch.num_rows() {
                    if row % 128 == 0 {
                        job.check()?;
                    }
                    let values = batch
                        .columns()
                        .iter()
                        .map(|column| parquet_scalar_at(column, row))
                        .collect::<Result<Vec<_>>>()?;
                    let key_values = key_indices
                        .iter()
                        .map(|index| {
                            values.get(*index).cloned().ok_or_else(|| {
                                Error::input("Typed join key index is outside its row")
                            })
                        })
                        .collect::<Result<Vec<_>>>()?;
                    let key = if key_values.iter().any(|value| matches!(value, Scalar::Null)) {
                        None
                    } else {
                        Some(stream_group_key(&key_values)?)
                    };
                    let payload = serde_json::to_string(&values).map_err(|error| {
                        Error::input(format!("Could not encode typed join row: {error}"))
                    })?;
                    if payload.len() > MAX_STREAM_JOIN_ROW_BYTES {
                        return Err(Error::new(
                            ErrorKind::Limit,
                            "Typed join rows are limited to 8 MiB when stored in the private spool",
                        ));
                    }
                    insert.execute(params![key, payload]).map_err(|error| {
                        aggregate_spill_sql_error("Could not write typed join row", error)
                    })?;
                    self.stored_rows = self.stored_rows.saturating_add(1);
                    rows_read = rows_read.saturating_add(1);
                }
            }
            transaction.commit().map_err(|error| {
                aggregate_spill_sql_error("Could not commit typed join batch", error)
            })?;
            self.refresh_size()?;
            job.progress(progress_base.saturating_add(rows_read), progress_total);
        }
        if rows_read != source.rows {
            return Err(Error::input("Typed join build-side row count changed"));
        }
        Ok(())
    }

    fn refresh_size(&mut self) -> Result<u64> {
        let pages: i64 = self
            .database
            .query_row("PRAGMA page_count", [], |row| row.get(0))
            .map_err(|error| aggregate_spill_sql_error("Could not inspect join spool", error))?;
        let bytes = u64::try_from(pages)
            .ok()
            .and_then(|pages| pages.checked_mul(4096))
            .ok_or_else(|| Error::new(ErrorKind::Limit, "Typed join spool size overflowed"))?;
        if bytes > self.max_database_bytes {
            return Err(Error::new(
                ErrorKind::Limit,
                "Typed join exceeded its temporary-storage budget",
            ));
        }
        self.peak_database_bytes = self.peak_database_bytes.max(bytes);
        Ok(bytes)
    }

    fn for_each_match(
        &mut self,
        key: &str,
        job: &Job,
        mut emit: impl FnMut(i64, Vec<Scalar>) -> Result<()>,
    ) -> Result<u64> {
        let mut matched = 0u64;
        {
            let mut statement = self
                .database
                .prepare("SELECT id, payload FROM build_rows WHERE join_key = ?1 ORDER BY id")
                .map_err(|error| Error::input(format!("Could not query join index: {error}")))?;
            let mut rows = statement
                .query([key])
                .map_err(|error| Error::input(format!("Could not query join index: {error}")))?;
            while let Some(row) = rows
                .next()
                .map_err(|error| Error::input(format!("Could not read join index: {error}")))?
            {
                if matched.is_multiple_of(128) {
                    job.check()?;
                }
                let id = row
                    .get::<_, i64>(0)
                    .map_err(|error| Error::input(format!("Malformed join index: {error}")))?;
                let payload = row
                    .get::<_, String>(1)
                    .map_err(|error| Error::input(format!("Malformed join row: {error}")))?;
                let values = serde_json::from_str::<Vec<Scalar>>(&payload).map_err(|error| {
                    Error::input(format!(
                        "Malformed typed join row in private spool: {error}"
                    ))
                })?;
                emit(id, values)?;
                matched = matched.saturating_add(1);
            }
        }
        if matched > 0 {
            self.database
                .execute(
                    "UPDATE build_rows SET matched = 1 WHERE join_key = ?1",
                    [key],
                )
                .map_err(|error| aggregate_spill_sql_error("Could not mark join matches", error))?;
            self.refresh_size()?;
        }
        Ok(matched)
    }

    fn for_each_unmatched(
        &mut self,
        job: &Job,
        mut emit: impl FnMut(Vec<Scalar>) -> Result<()>,
    ) -> Result<u64> {
        let mut statement = self
            .database
            .prepare("SELECT payload FROM build_rows WHERE matched = 0 ORDER BY id")
            .map_err(|error| {
                Error::input(format!("Could not scan unmatched join rows: {error}"))
            })?;
        let mut rows = statement.query([]).map_err(|error| {
            Error::input(format!("Could not scan unmatched join rows: {error}"))
        })?;
        let mut count = 0u64;
        while let Some(row) = rows
            .next()
            .map_err(|error| Error::input(format!("Could not read unmatched join row: {error}")))?
        {
            if count.is_multiple_of(128) {
                job.check()?;
            }
            let payload = row
                .get::<_, String>(0)
                .map_err(|error| Error::input(format!("Malformed unmatched join row: {error}")))?;
            let values = serde_json::from_str::<Vec<Scalar>>(&payload).map_err(|error| {
                Error::input(format!(
                    "Malformed typed join row in private spool: {error}"
                ))
            })?;
            emit(values)?;
            count = count.saturating_add(1);
        }
        Ok(count)
    }
}

struct StreamJoinBatchSink<'a> {
    sink: StreamingQuerySink<'a>,
    schema: Arc<Schema>,
    pending: Vec<Vec<Scalar>>,
    pending_rows: usize,
    pending_bytes: usize,
    output_rows: u64,
    output_row_limit: u64,
    memory_budget_bytes: usize,
    join_key_pairs: Vec<(usize, usize)>,
}

impl StreamJoinBatchSink<'_> {
    fn push_pair(
        &mut self,
        left: Option<&[Scalar]>,
        right: Option<&[Scalar]>,
        right_output_indices: &[usize],
        job: &Job,
    ) -> Result<()> {
        if self.output_rows >= self.output_row_limit {
            return Err(Error::new(
                ErrorKind::Limit,
                "Typed join output exceeded its configured row limit",
            ));
        }
        let mut row = Vec::with_capacity(self.schema.fields().len());
        let mut estimated = 64usize;
        if let Some(values) = left {
            row.extend(values.iter().cloned());
        } else {
            row.extend(
                (0..self.schema.fields().len() - right_output_indices.len()).map(|_| Scalar::Null),
            );
            if let Some(right_values) = right {
                // The output schema retains one copy of the join keys under
                // their left-side names. Coalesce keys for unmatched right
                // rows so RIGHT/FULL joins do not lose their identifying key.
                for (left_index, right_index) in &self.join_key_pairs {
                    let Some(value) = right_values.get(*right_index) else {
                        return Err(Error::input("Typed join key index is outside its row"));
                    };
                    let Some(output) = row.get_mut(*left_index) else {
                        return Err(Error::input("Typed join output key index is invalid"));
                    };
                    *output = value.clone();
                }
            }
        }
        for index in right_output_indices {
            row.push(
                right
                    .and_then(|values| values.get(*index))
                    .cloned()
                    .unwrap_or(Scalar::Null),
            );
        }
        for value in &row {
            estimated = estimated
                .checked_add(match value {
                    Scalar::String(text) => text.len().saturating_mul(3),
                    _ => std::mem::size_of::<Scalar>(),
                })
                .ok_or_else(|| {
                    Error::new(ErrorKind::Limit, "Join batch memory estimate overflowed")
                })?;
        }
        let batch_budget = self.memory_budget_bytes / 3;
        if estimated > batch_budget {
            return Err(Error::new(
                ErrorKind::Limit,
                "One typed join output row exceeds one third of the configured application memory budget",
            ));
        }
        if self.pending_rows > 0 && self.pending_bytes.saturating_add(estimated) > batch_budget {
            self.flush(job)?;
        }
        self.pending_bytes = self.pending_bytes.saturating_add(estimated);
        self.pending_rows += 1;
        for (column, value) in self.pending.iter_mut().zip(row) {
            column.push(value);
        }
        self.output_rows = self.output_rows.saturating_add(1);
        if self.pending_rows >= STREAM_JOIN_BATCH_ROWS {
            self.flush(job)?;
        }
        Ok(())
    }

    fn flush(&mut self, job: &Job) -> Result<()> {
        if self.pending_rows == 0 {
            return Ok(());
        }
        job.check()?;
        let arrays = std::mem::take(&mut self.pending)
            .into_iter()
            .enumerate()
            .map(|(index, values)| {
                stream_scalar_array(values, self.schema.field(index).data_type())
            })
            .collect::<Result<Vec<_>>>()?;
        let batch =
            arrow_array::RecordBatch::try_new(self.schema.clone(), arrays).map_err(|error| {
                Error::input(format!("Could not assemble typed join output: {error}"))
            })?;
        if batch
            .columns()
            .iter()
            .map(|array| array.get_array_memory_size())
            .sum::<usize>()
            > self.memory_budget_bytes / 3
        {
            return Err(Error::new(
                ErrorKind::Limit,
                "Typed join output batch exceeded one third of the configured application memory budget",
            ));
        }
        self.sink.write_batch(&batch)?;
        self.pending = (0..self.schema.fields().len())
            .map(|_| Vec::with_capacity(STREAM_JOIN_BATCH_ROWS))
            .collect();
        self.pending_rows = 0;
        self.pending_bytes = 0;
        Ok(())
    }

    fn finish(mut self, job: &Job) -> Result<(u64, u64)> {
        self.flush(job)?;
        let bytes = self.sink.finish()?;
        Ok((self.output_rows, bytes))
    }
}

fn stream_join_source_guard(path: &Path) -> Result<(u64, Option<std::time::SystemTime>)> {
    let metadata = std::fs::metadata(path)
        .map_err(|error| Error::input(format!("Could not inspect join source: {error}")))?;
    if !metadata.is_file() {
        return Err(Error::input("Typed join sources must be regular files"));
    }
    Ok((metadata.len(), metadata.modified().ok()))
}

fn verify_stream_join_source_guard(
    path: &Path,
    expected: (u64, Option<std::time::SystemTime>),
) -> Result<()> {
    if stream_join_source_guard(path)? != expected {
        return Err(Error::input(
            "A typed join source changed during processing; retry the join",
        ));
    }
    Ok(())
}

fn stream_join_stage_input(
    input: &Path,
    schema_json: Option<&serde_json::Value>,
    staged_path: &Path,
    max_stage_bytes: u64,
    job: &Job,
) -> Result<PathBuf> {
    let kind = input
        .extension()
        .and_then(|extension| extension.to_str())
        .map(str::to_ascii_lowercase);
    match kind.as_deref() {
        Some("parquet") if schema_json.is_none() => Ok(input.to_path_buf()),
        Some("parquet") => Err(Error::input(
            "Explicit schema overrides are only accepted for delimited join inputs",
        )),
        Some("csv" | "tsv") => {
            let schema = if let Some(value) = schema_json {
                let encoded = serde_json::to_string(value)?;
                SchemaRequest::from_json(&encoded)?;
                value.clone()
            } else {
                serde_json::json!({})
            };
            let delimiter = if kind.as_deref() == Some("tsv") {
                b'\t'
            } else {
                b','
            };
            TypedTable::stream_import_delimited_to_parquet_with_limit(
                input,
                delimiter,
                staged_path,
                &serde_json::to_string(&schema)?,
                max_stage_bytes.min(MAX_STREAM_TYPED_OUTPUT_BYTES),
                job,
            )?;
            Ok(staged_path.to_path_buf())
        }
        _ => Err(Error::input(
            "Typed streaming joins accept CSV, TSV or Parquet sources",
        )),
    }
}

fn stream_join_output_schema(
    left: &StreamJoinSource,
    right: &StreamJoinSource,
    right_keys: &[usize],
    kind: &StreamJoinKind,
) -> Result<(Arc<Schema>, Vec<usize>)> {
    let mut fields = Vec::new();
    let mut names = std::collections::HashSet::new();
    for field in left.schema.fields() {
        if !stream_join_field_supported(field.data_type()) {
            return Err(Error::input(format!(
                "Unsupported typed join output column {:?} with type {:?}",
                field.name(),
                field.data_type()
            )));
        }
        names.insert(field.name().clone());
        fields.push(normalize_stream_join_field(
            field,
            field.is_nullable() || matches!(kind, StreamJoinKind::Right | StreamJoinKind::Full),
        ));
    }
    let mut right_output_indices = Vec::new();
    for (index, field) in right.schema.fields().iter().enumerate() {
        if right_keys.contains(&index) {
            continue;
        }
        if !stream_join_field_supported(field.data_type()) {
            return Err(Error::input(format!(
                "Unsupported typed join output column {:?} with type {:?}",
                field.name(),
                field.data_type()
            )));
        }
        let name = format!("right.{}", field.name());
        if !names.insert(name.clone()) {
            return Err(Error::input(format!(
                "Typed join result column {name:?} conflicts with an existing column"
            )));
        }
        let output = normalize_stream_join_field(
            field,
            field.is_nullable() || matches!(kind, StreamJoinKind::Left | StreamJoinKind::Full),
        );
        fields.push(
            Field::new(&name, output.data_type().clone(), output.is_nullable())
                .with_metadata(output.metadata().clone()),
        );
        right_output_indices.push(index);
    }
    if fields.is_empty() || fields.len() > MAX_COLS {
        return Err(Error::new(
            ErrorKind::Limit,
            "Typed join result must contain between one and 64 columns",
        ));
    }
    Ok((
        Arc::new(Schema::new_with_metadata(
            fields,
            left.schema.metadata().clone(),
        )),
        right_output_indices,
    ))
}

fn stream_join_field_supported(data_type: &DataType) -> bool {
    match data_type {
        DataType::Boolean
        | DataType::Int64
        | DataType::UInt64
        | DataType::Float64
        | DataType::Date32
        | DataType::Time64(TimeUnit::Nanosecond)
        | DataType::Timestamp(TimeUnit::Nanosecond, _)
        | DataType::Utf8 => true,
        DataType::Dictionary(key, value) => {
            key.as_ref() == &DataType::Int32 && value.as_ref() == &DataType::Utf8
        }
        _ => false,
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
enum StreamAggregateAccumulator {
    Count(u64),
    Sum {
        kind: Option<StreamSumKind>,
        #[serde(with = "stream_wide_integer::i128_value")]
        signed_sum: i128,
        #[serde(with = "stream_wide_integer::u128_value")]
        unsigned_sum: u128,
        sum: f64,
        compensation: f64,
        count: u64,
    },
    Mean {
        mean: f64,
        count: u64,
    },
    Variance {
        mean: f64,
        m2: f64,
        count: u64,
        standard_deviation: bool,
    },
    Extremum {
        value: Option<Scalar>,
        minimum: bool,
    },
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
enum StreamSumKind {
    Int64,
    UInt64,
    Float64,
}

fn add_compensated(sum: &mut f64, compensation: &mut f64, value: f64) -> Result<()> {
    let next = *sum + value;
    if sum.abs() >= value.abs() {
        *compensation += (*sum - next) + value;
    } else {
        *compensation += (value - next) + *sum;
    }
    *sum = next;
    if !sum.is_finite() || !compensation.is_finite() {
        return Err(Error::input("Grouped sum produced a non-finite result"));
    }
    Ok(())
}

impl StreamAggregateAccumulator {
    fn new(function: StreamAggregateFunction) -> Self {
        match function {
            StreamAggregateFunction::Count => Self::Count(0),
            StreamAggregateFunction::Sum => Self::Sum {
                kind: None,
                signed_sum: 0,
                unsigned_sum: 0,
                sum: 0.0,
                compensation: 0.0,
                count: 0,
            },
            StreamAggregateFunction::Mean => Self::Mean {
                mean: 0.0,
                count: 0,
            },
            StreamAggregateFunction::Variance => Self::Variance {
                mean: 0.0,
                m2: 0.0,
                count: 0,
                standard_deviation: false,
            },
            StreamAggregateFunction::StdDev => Self::Variance {
                mean: 0.0,
                m2: 0.0,
                count: 0,
                standard_deviation: true,
            },
            StreamAggregateFunction::Min => Self::Extremum {
                value: None,
                minimum: true,
            },
            StreamAggregateFunction::Max => Self::Extremum {
                value: None,
                minimum: false,
            },
        }
    }

    fn update(&mut self, scalar: Scalar) -> Result<()> {
        if matches!(self, Self::Count(_)) {
            if !matches!(scalar, Scalar::Null) {
                if let Self::Count(count) = self {
                    *count = count.checked_add(1).ok_or_else(|| {
                        Error::new(ErrorKind::Limit, "Grouped count exceeds UInt64")
                    })?;
                }
            }
            return Ok(());
        }
        if let Self::Sum {
            kind,
            signed_sum,
            unsigned_sum,
            sum,
            compensation,
            count,
        } = self
        {
            if matches!(&scalar, Scalar::Null) {
                return Ok(());
            }
            let incoming_kind = match &scalar {
                Scalar::Int64(_) => StreamSumKind::Int64,
                Scalar::UInt64(_) => StreamSumKind::UInt64,
                Scalar::Float64(value) if value.is_finite() => StreamSumKind::Float64,
                Scalar::Float64(_) => {
                    return Err(Error::input("Non-finite aggregate input is rejected"));
                }
                _ => return Err(Error::input("Grouped sum requires a numeric input column")),
            };
            if kind.is_some_and(|existing| existing != incoming_kind) {
                return Err(Error::input("Grouped sum input type changed while reading"));
            }
            *kind = Some(incoming_kind);
            match scalar {
                Scalar::Int64(value) => {
                    *signed_sum = signed_sum.checked_add(i128::from(value)).ok_or_else(|| {
                        Error::new(
                            ErrorKind::Limit,
                            "Grouped wide Int64 accumulator overflowed",
                        )
                    })?;
                }
                Scalar::UInt64(value) => {
                    *unsigned_sum =
                        unsigned_sum.checked_add(u128::from(value)).ok_or_else(|| {
                            Error::new(
                                ErrorKind::Limit,
                                "Grouped wide UInt64 accumulator overflowed",
                            )
                        })?;
                }
                Scalar::Float64(value) => add_compensated(sum, compensation, value)?,
                _ => unreachable!("numeric input kind validated"),
            }
            *count = count.checked_add(1).ok_or_else(|| {
                Error::new(ErrorKind::Limit, "Grouped aggregate count exceeds UInt64")
            })?;
            return Ok(());
        }
        if let Self::Extremum { value, minimum } = self {
            if matches!(&scalar, Scalar::Null) {
                return Ok(());
            }
            if !matches!(
                &scalar,
                Scalar::Boolean(_)
                    | Scalar::Int64(_)
                    | Scalar::UInt64(_)
                    | Scalar::Float64(_)
                    | Scalar::String(_)
            ) {
                return Err(Error::input(
                    "Minimum and maximum require Boolean, Int64, UInt64, Float64 or UTF-8 input columns",
                ));
            }
            if matches!(&scalar, Scalar::Float64(value) if !value.is_finite()) {
                return Err(Error::input("Non-finite aggregate input is rejected"));
            }
            let replace = match value.as_ref() {
                None => true,
                Some(previous) => {
                    let ordering = compare_stream_extrema_scalars(&scalar, previous)?;
                    if *minimum {
                        ordering.is_lt()
                    } else {
                        ordering.is_gt()
                    }
                }
            };
            if replace {
                *value = Some(scalar);
            }
            return Ok(());
        }
        let value = match scalar {
            Scalar::Null => return Ok(()),
            Scalar::Int64(value) if value.unsigned_abs() <= 9_007_199_254_740_992 => value as f64,
            Scalar::UInt64(value) if value <= 9_007_199_254_740_992 => value as f64,
            Scalar::Float64(value) if value.is_finite() => value,
            Scalar::Int64(_) | Scalar::UInt64(_) => {
                return Err(Error::input(
                    "Grouped numeric inputs must be exactly representable as Float64",
                ));
            }
            Scalar::Float64(_) => {
                return Err(Error::input("Non-finite aggregate input is rejected"));
            }
            _ => {
                return Err(Error::input(
                    "Numeric aggregations require Int64, UInt64 or Float64 input columns",
                ));
            }
        };
        match self {
            Self::Sum { .. } => unreachable!("sum inputs are handled with type preservation"),
            Self::Mean { mean, count } => {
                *count = count.checked_add(1).ok_or_else(|| {
                    Error::new(ErrorKind::Limit, "Grouped aggregate count exceeds UInt64")
                })?;
                *mean += (value - *mean) / (*count as f64);
                if !mean.is_finite() {
                    return Err(Error::input("Grouped mean produced a non-finite result"));
                }
            }
            Self::Variance {
                mean, m2, count, ..
            } => {
                *count = count.checked_add(1).ok_or_else(|| {
                    Error::new(ErrorKind::Limit, "Grouped aggregate count exceeds UInt64")
                })?;
                let delta = value - *mean;
                *mean += delta / (*count as f64);
                let delta_after = value - *mean;
                *m2 += delta * delta_after;
                if !mean.is_finite() || !m2.is_finite() {
                    return Err(Error::input(
                        "Grouped variance produced a non-finite result",
                    ));
                }
            }
            Self::Extremum { .. } => unreachable!("extrema are handled with typed comparison"),
            Self::Count(_) => unreachable!(),
        }
        Ok(())
    }

    fn merge(&mut self, other: Self) -> Result<()> {
        match (self, other) {
            (Self::Count(left), Self::Count(right)) => {
                *left = left
                    .checked_add(right)
                    .ok_or_else(|| Error::new(ErrorKind::Limit, "Grouped count exceeds UInt64"))?;
            }
            (
                Self::Sum {
                    kind: left_kind,
                    signed_sum: left_signed,
                    unsigned_sum: left_unsigned,
                    sum: left_sum,
                    compensation: left_compensation,
                    count: left_count,
                },
                Self::Sum {
                    kind: right_kind,
                    signed_sum: right_signed,
                    unsigned_sum: right_unsigned,
                    sum: right_sum,
                    compensation: right_compensation,
                    count: right_count,
                },
            ) => {
                match (*left_kind, right_kind) {
                    (None, Some(kind)) => *left_kind = Some(kind),
                    (Some(left), Some(right)) if left == right => {}
                    (None, None) | (Some(_), None) => {}
                    _ => return Err(Error::input("Grouped sum input type changed while merging")),
                }
                match *left_kind {
                    Some(StreamSumKind::Int64) => {
                        *left_signed = left_signed.checked_add(right_signed).ok_or_else(|| {
                            Error::new(
                                ErrorKind::Limit,
                                "Grouped wide Int64 accumulator overflowed",
                            )
                        })?;
                    }
                    Some(StreamSumKind::UInt64) => {
                        *left_unsigned =
                            left_unsigned.checked_add(right_unsigned).ok_or_else(|| {
                                Error::new(
                                    ErrorKind::Limit,
                                    "Grouped wide UInt64 accumulator overflowed",
                                )
                            })?;
                    }
                    Some(StreamSumKind::Float64) => {
                        add_compensated(left_sum, left_compensation, right_sum)?;
                        add_compensated(left_sum, left_compensation, right_compensation)?;
                    }
                    None => {}
                }
                *left_count = left_count.checked_add(right_count).ok_or_else(|| {
                    Error::new(ErrorKind::Limit, "Grouped aggregate count exceeds UInt64")
                })?;
            }
            (
                Self::Mean {
                    mean: left_mean,
                    count: left_count,
                },
                Self::Mean {
                    mean: right_mean,
                    count: right_count,
                },
            ) => {
                let total = left_count.checked_add(right_count).ok_or_else(|| {
                    Error::new(ErrorKind::Limit, "Grouped aggregate count exceeds UInt64")
                })?;
                if *left_count == 0 {
                    *left_mean = right_mean;
                } else if right_count > 0 {
                    *left_mean += (right_mean - *left_mean) * (right_count as f64 / total as f64);
                }
                *left_count = total;
                if !left_mean.is_finite() {
                    return Err(Error::input("Merged grouped mean is non-finite"));
                }
            }
            (
                Self::Variance {
                    mean: left_mean,
                    m2: left_m2,
                    count: left_count,
                    standard_deviation: left_sd,
                },
                Self::Variance {
                    mean: right_mean,
                    m2: right_m2,
                    count: right_count,
                    standard_deviation: right_sd,
                },
            ) => {
                if *left_sd != right_sd {
                    return Err(Error::input("Grouped variance state changed while merging"));
                }
                let total = left_count.checked_add(right_count).ok_or_else(|| {
                    Error::new(ErrorKind::Limit, "Grouped aggregate count exceeds UInt64")
                })?;
                if *left_count == 0 {
                    *left_mean = right_mean;
                    *left_m2 = right_m2;
                } else if right_count > 0 {
                    let delta = right_mean - *left_mean;
                    let cross_weight = *left_count as f64 * right_count as f64 / total as f64;
                    *left_m2 += right_m2 + delta * delta * cross_weight;
                    *left_mean += delta * (right_count as f64 / total as f64);
                }
                *left_count = total;
                if !left_mean.is_finite() || !left_m2.is_finite() {
                    return Err(Error::input("Merged grouped variance is non-finite"));
                }
            }
            (
                Self::Extremum {
                    value: left_value,
                    minimum: left_minimum,
                },
                Self::Extremum {
                    value: right_value,
                    minimum: right_minimum,
                },
            ) => {
                if left_minimum != &right_minimum {
                    return Err(Error::input("Grouped extremum state changed while merging"));
                }
                if let Some(right_value) = right_value {
                    let replace = match left_value.as_ref() {
                        None => true,
                        Some(left_value) => {
                            let order = compare_stream_extrema_scalars(&right_value, left_value)?;
                            if *left_minimum {
                                order.is_lt()
                            } else {
                                order.is_gt()
                            }
                        }
                    };
                    if replace {
                        *left_value = Some(right_value);
                    }
                }
            }
            _ => {
                return Err(Error::input(
                    "Grouped accumulator type changed while merging",
                ))
            }
        }
        Ok(())
    }

    fn finish(&self) -> Result<Scalar> {
        match self {
            Self::Count(count) => Ok(Scalar::Int64(i64::try_from(*count).map_err(|_| {
                Error::new(ErrorKind::Limit, "Grouped count exceeds Int64 output range")
            })?)),
            Self::Sum {
                kind: Some(StreamSumKind::Float64),
                sum,
                compensation,
                count,
                ..
            } if *count > 0 => {
                let total = *sum + *compensation;
                if total.is_finite() {
                    Ok(Scalar::Float64(total))
                } else {
                    Err(Error::input("Grouped sum produced a non-finite result"))
                }
            }
            Self::Sum {
                kind: Some(StreamSumKind::Int64),
                signed_sum,
                count,
                ..
            } if *count > 0 => Ok(Scalar::Int64(i64::try_from(*signed_sum).map_err(|_| {
                Error::new(ErrorKind::Limit, "Final grouped Int64 sum is out of range")
            })?)),
            Self::Sum {
                kind: Some(StreamSumKind::UInt64),
                unsigned_sum,
                count,
                ..
            } if *count > 0 => Ok(Scalar::UInt64(u64::try_from(*unsigned_sum).map_err(
                |_| Error::new(ErrorKind::Limit, "Final grouped UInt64 sum is out of range"),
            )?)),
            Self::Mean { mean, count } if *count > 0 => Ok(Scalar::Float64(*mean)),
            Self::Variance {
                m2,
                count,
                standard_deviation,
                ..
            } if *count > 1 => {
                // Welford's M2 is nonnegative in exact arithmetic. Negative
                // zero compares equal to zero; reject any genuinely negative
                // state rather than silently masking a numeric defect.
                if *m2 < 0.0 {
                    return Err(Error::input("Grouped variance state is negative"));
                }
                let variance = *m2 / ((*count - 1) as f64);
                let value = if *standard_deviation {
                    variance.sqrt()
                } else {
                    variance
                };
                if value.is_finite() {
                    Ok(Scalar::Float64(value))
                } else {
                    Err(Error::input(
                        "Grouped variance produced a non-finite result",
                    ))
                }
            }
            Self::Extremum {
                value: Some(value), ..
            } => Ok(value.clone()),
            Self::Sum { .. }
            | Self::Mean { .. }
            | Self::Variance { .. }
            | Self::Extremum { value: None, .. } => Ok(Scalar::Null),
        }
    }
}

fn compare_numeric_scalars(left: &Scalar, right: &Scalar) -> Result<std::cmp::Ordering> {
    match (left, right) {
        (Scalar::Int64(left), Scalar::Int64(right)) => Ok(left.cmp(right)),
        (Scalar::UInt64(left), Scalar::UInt64(right)) => Ok(left.cmp(right)),
        (Scalar::Float64(left), Scalar::Float64(right)) => left
            .partial_cmp(right)
            .ok_or_else(|| Error::input("Non-finite aggregate input is rejected")),
        _ => Err(Error::input(
            "Minimum and maximum values must have the same numeric type",
        )),
    }
}

fn compare_stream_extrema_scalars(left: &Scalar, right: &Scalar) -> Result<std::cmp::Ordering> {
    match (left, right) {
        (Scalar::Boolean(left), Scalar::Boolean(right)) => Ok(left.cmp(right)),
        (Scalar::String(left), Scalar::String(right)) => Ok(left.cmp(right)),
        _ => compare_numeric_scalars(left, right),
    }
}

fn stream_group_key(values: &[Scalar]) -> Result<String> {
    let mut key = String::new();
    for value in values {
        match value {
            Scalar::Null => key.push_str("n;"),
            Scalar::Boolean(value) => key.push_str(if *value { "b1;" } else { "b0;" }),
            Scalar::Int64(value) => key.push_str(&format!("i{value};")),
            Scalar::UInt64(value) => key.push_str(&format!("u{value};")),
            Scalar::Float64(value) => {
                if !value.is_finite() {
                    return Err(Error::input(
                        "Non-finite floating-point group keys are rejected",
                    ));
                }
                let bits = if *value == 0.0 { 0 } else { value.to_bits() };
                key.push_str(&format!("f{bits:016x};"));
            }
            Scalar::Date(value) => key.push_str(&format!("d{};", value.days_since_epoch())),
            Scalar::Time(value) => {
                key.push_str(&format!("t{}:{};", value.seconds, value.nanoseconds))
            }
            Scalar::DateTime(value) => {
                let offset_seconds = i128::from(value.offset_minutes.unwrap_or(0)) * 60;
                let epoch_seconds = i128::from(value.date.days_since_epoch()) * 86_400
                    + i128::from(value.time.seconds)
                    - offset_seconds;
                let epoch_nanos =
                    epoch_seconds * 1_000_000_000 + i128::from(value.time.nanoseconds);
                key.push_str(&format!("z{epoch_nanos};"));
            }
            Scalar::String(value) => key.push_str(&format!("s{}:{value};", value.len())),
            _ => return Err(Error::input("Unsupported typed grouped key")),
        }
    }
    Ok(key)
}

fn stream_scalar_array(values: Vec<Scalar>, data_type: &DataType) -> Result<ArrayRef> {
    Ok(match data_type {
        DataType::Boolean => Arc::new(BooleanArray::from(
            values
                .into_iter()
                .map(|value| match value {
                    Scalar::Boolean(value) => Ok(Some(value)),
                    Scalar::Null => Ok(None),
                    _ => Err(Error::input(
                        "Grouped Boolean key type changed unexpectedly",
                    )),
                })
                .collect::<Result<Vec<_>>>()?,
        )) as ArrayRef,
        DataType::Int64 => Arc::new(Int64Array::from(
            values
                .into_iter()
                .map(|value| match value {
                    Scalar::Int64(value) => Ok(Some(value)),
                    Scalar::Null => Ok(None),
                    _ => Err(Error::input("Grouped Int64 key type changed unexpectedly")),
                })
                .collect::<Result<Vec<_>>>()?,
        )) as ArrayRef,
        DataType::UInt64 => Arc::new(UInt64Array::from(
            values
                .into_iter()
                .map(|value| match value {
                    Scalar::UInt64(value) => Ok(Some(value)),
                    Scalar::Null => Ok(None),
                    _ => Err(Error::input("Grouped UInt64 key type changed unexpectedly")),
                })
                .collect::<Result<Vec<_>>>()?,
        )) as ArrayRef,
        DataType::Float64 => Arc::new(Float64Array::from(
            values
                .into_iter()
                .map(|value| match value {
                    Scalar::Float64(value) => Ok(Some(value)),
                    Scalar::Null => Ok(None),
                    _ => Err(Error::input(
                        "Grouped Float64 key type changed unexpectedly",
                    )),
                })
                .collect::<Result<Vec<_>>>()?,
        )) as ArrayRef,
        DataType::Date32 => Arc::new(Date32Array::from(
            values
                .into_iter()
                .map(|value| match value {
                    Scalar::Date(value) => Ok(Some(value.days_since_epoch())),
                    Scalar::Null => Ok(None),
                    _ => Err(Error::input("Typed date changed unexpectedly")),
                })
                .collect::<Result<Vec<_>>>()?,
        )) as ArrayRef,
        DataType::Time64(TimeUnit::Nanosecond) => Arc::new(Time64NanosecondArray::from(
            values
                .into_iter()
                .map(|value| match value {
                    Scalar::Time(value) => Ok(Some(value.nanoseconds_since_midnight())),
                    Scalar::Null => Ok(None),
                    _ => Err(Error::input("Typed time changed unexpectedly")),
                })
                .collect::<Result<Vec<_>>>()?,
        )) as ArrayRef,
        DataType::Timestamp(TimeUnit::Nanosecond, timezone) => {
            let values = values
                .into_iter()
                .map(|value| match value {
                    Scalar::DateTime(value) => value.nanoseconds_since_epoch().map(Some),
                    Scalar::Null => Ok(None),
                    _ => Err(Error::input("Typed datetime changed unexpectedly")),
                })
                .collect::<Result<Vec<_>>>()?;
            let array = TimestampNanosecondArray::from(values);
            match timezone {
                Some(timezone) => Arc::new(array.with_timezone(timezone.to_string())) as ArrayRef,
                None => Arc::new(array) as ArrayRef,
            }
        }
        DataType::Utf8 => Arc::new(StringArray::from(
            values
                .into_iter()
                .map(|value| match value {
                    Scalar::String(value) => Ok(Some(value)),
                    Scalar::Null => Ok(None),
                    _ => Err(Error::input("Grouped UTF-8 key type changed unexpectedly")),
                })
                .collect::<Result<Vec<_>>>()?,
        )) as ArrayRef,
        DataType::Dictionary(key_type, value_type)
            if key_type.as_ref() == &DataType::Int32 && value_type.as_ref() == &DataType::Utf8 =>
        {
            Arc::new(StringArray::from(
                values
                    .into_iter()
                    .map(|value| match value {
                        Scalar::String(value) => Ok(Some(value)),
                        Scalar::Null => Ok(None),
                        _ => Err(Error::input(
                            "Categorical string changed unexpectedly during streaming join",
                        )),
                    })
                    .collect::<Result<Vec<_>>>()?,
            )) as ArrayRef
        }
        _ => return Err(Error::input("Unsupported grouped output type")),
    })
}

#[derive(Debug, Clone, Copy, Default, Deserialize)]
#[serde(rename_all = "snake_case")]
enum StreamFilterLogic {
    #[default]
    All,
    Any,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct StreamArithmeticExpression {
    name: String,
    op: String,
    left: StreamArithmeticOperand,
    right: StreamArithmeticOperand,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct StreamStringExpression {
    name: String,
    expression: StringExpr,
}

#[derive(Debug, Deserialize)]
#[serde(untagged)]
enum StreamArithmeticOperand {
    Column(String),
    Constant(f64),
}

enum ResolvedArithmeticOperand {
    Column { index: usize, kind: ColumnType },
    Constant(f64),
}

struct ResolvedArithmeticExpression {
    name: String,
    op: String,
    left: ResolvedArithmeticOperand,
    right: ResolvedArithmeticOperand,
    source: String,
}

struct StreamArithmeticExpressionPlan {
    name: String,
    op: String,
    left: ResolvedArithmeticOperand,
    right: ResolvedArithmeticOperand,
    source: String,
}

struct StreamStringExpressionPlan {
    name: String,
    expression: ResolvedStreamStringExpr,
    source: String,
}

enum ResolvedStreamStringExpr {
    Literal(String),
    Column {
        index: usize,
    },
    Concat(Vec<Self>),
    Coalesce(Vec<Self>),
    Trim(Box<Self>),
    Lower(Box<Self>),
    Upper(Box<Self>),
    CollapseWhitespace(Box<Self>),
    ReplaceLiteral {
        value: Box<Self>,
        find: String,
        replace: String,
    },
}

impl ResolvedStreamStringExpr {
    fn evaluate(
        &self,
        batch: &arrow_array::RecordBatch,
        row: usize,
        byte_limit: usize,
    ) -> Result<Option<String>> {
        let checked = |value: String| {
            if value.len() <= byte_limit {
                Ok(Some(value))
            } else {
                Err(Error::new(
                    ErrorKind::Limit,
                    "Streaming string expression cell exceeds the 1 MiB limit",
                ))
            }
        };
        match self {
            Self::Literal(value) => checked(value.clone()),
            Self::Column { index } => {
                let array = batch.column(*index);
                if array.is_null(row) {
                    return Ok(None);
                }
                let text = array
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .ok_or_else(|| Error::input("Streaming string input is not UTF-8"))?
                    .value(row);
                if text.len() > byte_limit {
                    return Err(Error::new(
                        ErrorKind::Limit,
                        "Streaming string source cell exceeds the 1 MiB limit",
                    ));
                }
                Ok(Some(text.to_owned()))
            }
            Self::Concat(values) => {
                let mut output = String::new();
                for expression in values {
                    let Some(value) = expression.evaluate(batch, row, byte_limit)? else {
                        return Ok(None);
                    };
                    let size = output
                        .len()
                        .checked_add(value.len())
                        .filter(|size| *size <= byte_limit)
                        .ok_or_else(|| {
                            Error::new(
                                ErrorKind::Limit,
                                "Streaming string expression cell exceeds the 1 MiB limit",
                            )
                        })?;
                    output.reserve(size.saturating_sub(output.len()));
                    output.push_str(&value);
                }
                Ok(Some(output))
            }
            Self::Coalesce(values) => {
                for expression in values {
                    if let Some(value) = expression.evaluate(batch, row, byte_limit)? {
                        return Ok(Some(value));
                    }
                }
                Ok(None)
            }
            Self::Trim(value) => value
                .evaluate(batch, row, byte_limit)?
                .map(|text| checked(text.trim().to_owned()))
                .transpose()
                .map(Option::flatten),
            Self::Lower(value) => value
                .evaluate(batch, row, byte_limit)?
                .map(|text| bounded_case_transform(&text, false, byte_limit))
                .transpose(),
            Self::Upper(value) => value
                .evaluate(batch, row, byte_limit)?
                .map(|text| bounded_case_transform(&text, true, byte_limit))
                .transpose(),
            Self::CollapseWhitespace(value) => value
                .evaluate(batch, row, byte_limit)?
                .map(|text| {
                    let mut output = String::new();
                    for (index, part) in text.split_whitespace().enumerate() {
                        if index > 0 {
                            push_bounded(&mut output, " ", byte_limit)?;
                        }
                        push_bounded(&mut output, part, byte_limit)?;
                    }
                    Ok(Some(output))
                })
                .transpose()
                .map(Option::flatten),
            Self::ReplaceLiteral {
                value,
                find,
                replace,
            } => value
                .evaluate(batch, row, byte_limit)?
                .map(|text| {
                    let mut output = String::new();
                    let mut remaining = text.as_str();
                    while let Some(position) = remaining.find(find) {
                        push_bounded(&mut output, &remaining[..position], byte_limit)?;
                        push_bounded(&mut output, replace, byte_limit)?;
                        remaining = &remaining[position + find.len()..];
                    }
                    push_bounded(&mut output, remaining, byte_limit)?;
                    Ok(Some(output))
                })
                .transpose()
                .map(Option::flatten),
        }
    }
}

fn push_bounded(output: &mut String, value: &str, byte_limit: usize) -> Result<()> {
    let size = output
        .len()
        .checked_add(value.len())
        .filter(|size| *size <= byte_limit)
        .ok_or_else(|| {
            Error::new(
                ErrorKind::Limit,
                "Streaming string expression cell exceeds the 1 MiB limit",
            )
        })?;
    output.reserve(size.saturating_sub(output.len()));
    output.push_str(value);
    Ok(())
}

fn bounded_case_transform(value: &str, uppercase: bool, byte_limit: usize) -> Result<String> {
    let mut output = String::new();
    for character in value.chars() {
        if uppercase {
            for mapped in character.to_uppercase() {
                let mut encoded = [0; 4];
                push_bounded(&mut output, mapped.encode_utf8(&mut encoded), byte_limit)?;
            }
        } else {
            for mapped in character.to_lowercase() {
                let mut encoded = [0; 4];
                push_bounded(&mut output, mapped.encode_utf8(&mut encoded), byte_limit)?;
            }
        }
    }
    Ok(output)
}

fn resolve_stream_string_expression(
    expression: &StringExpr,
    schema: &Schema,
    needed: &mut Vec<usize>,
    depth: usize,
    nodes: &mut usize,
) -> Result<ResolvedStreamStringExpr> {
    *nodes = nodes
        .checked_add(1)
        .filter(|count| *count <= MAX_STRING_EXPRESSION_NODES)
        .ok_or_else(|| Error::input("String expression exceeds the 128-node limit"))?;
    if depth > MAX_STRING_EXPRESSION_DEPTH {
        return Err(Error::input(
            "String expression exceeds the 16-level depth limit",
        ));
    }
    Ok(match expression {
        StringExpr::Literal { value } => {
            if value.len() > MAX_STRING_EXPRESSION_LITERAL_BYTES {
                return Err(Error::input("String expression literal exceeds 16 KiB"));
            }
            ResolvedStreamStringExpr::Literal(value.clone())
        }
        StringExpr::Column { name } => {
            let index = schema
                .index_of(name)
                .map_err(|_| Error::input(format!("Unknown string expression column: {name:?}")))?;
            match schema.field(index).data_type() {
                DataType::Utf8 => {}
                DataType::Dictionary(_, value) if value.as_ref() == &DataType::Utf8 => {}
                _ => {
                    return Err(Error::input(format!(
                        "String expression column {name:?} must be UTF-8 or categorical"
                    )));
                }
            }
            if !needed.contains(&index) {
                needed.push(index);
            }
            ResolvedStreamStringExpr::Column { index }
        }
        StringExpr::Concat { values } | StringExpr::Coalesce { values } => {
            if !(2..=32).contains(&values.len()) {
                return Err(Error::input(
                    "String expression concat/coalesce requires 2–32 operands",
                ));
            }
            let resolved = values
                .iter()
                .map(|value| {
                    resolve_stream_string_expression(value, schema, needed, depth + 1, nodes)
                })
                .collect::<Result<Vec<_>>>()?;
            if matches!(expression, StringExpr::Concat { .. }) {
                ResolvedStreamStringExpr::Concat(resolved)
            } else {
                ResolvedStreamStringExpr::Coalesce(resolved)
            }
        }
        StringExpr::Trim { value } => ResolvedStreamStringExpr::Trim(Box::new(
            resolve_stream_string_expression(value, schema, needed, depth + 1, nodes)?,
        )),
        StringExpr::Lower { value } => ResolvedStreamStringExpr::Lower(Box::new(
            resolve_stream_string_expression(value, schema, needed, depth + 1, nodes)?,
        )),
        StringExpr::Upper { value } => ResolvedStreamStringExpr::Upper(Box::new(
            resolve_stream_string_expression(value, schema, needed, depth + 1, nodes)?,
        )),
        StringExpr::CollapseWhitespace { value } => {
            ResolvedStreamStringExpr::CollapseWhitespace(Box::new(
                resolve_stream_string_expression(value, schema, needed, depth + 1, nodes)?,
            ))
        }
        StringExpr::ReplaceLiteral {
            value,
            find,
            replace,
        } => {
            if find.is_empty()
                || find.chars().count() > 1024
                || replace.len() > MAX_STRING_EXPRESSION_LITERAL_BYTES
            {
                return Err(Error::input(
                    "String replacement needs a nonempty search (up to 1,024 characters) and replacement up to 16 KiB",
                ));
            }
            ResolvedStreamStringExpr::ReplaceLiteral {
                value: Box::new(resolve_stream_string_expression(
                    value,
                    schema,
                    needed,
                    depth + 1,
                    nodes,
                )?),
                find: find.clone(),
                replace: replace.clone(),
            }
        }
    })
}

fn remap_stream_string_expression(
    expression: ResolvedStreamStringExpr,
    source_columns: &[usize],
) -> Result<ResolvedStreamStringExpr> {
    Ok(match expression {
        ResolvedStreamStringExpr::Literal(value) => ResolvedStreamStringExpr::Literal(value),
        ResolvedStreamStringExpr::Column { index } => ResolvedStreamStringExpr::Column {
            index: source_columns
                .iter()
                .position(|source| *source == index)
                .ok_or_else(|| {
                    Error::input("String input is unavailable in projected record batch")
                })?,
        },
        ResolvedStreamStringExpr::Concat(values) => ResolvedStreamStringExpr::Concat(
            values
                .into_iter()
                .map(|value| remap_stream_string_expression(value, source_columns))
                .collect::<Result<_>>()?,
        ),
        ResolvedStreamStringExpr::Coalesce(values) => ResolvedStreamStringExpr::Coalesce(
            values
                .into_iter()
                .map(|value| remap_stream_string_expression(value, source_columns))
                .collect::<Result<_>>()?,
        ),
        ResolvedStreamStringExpr::Trim(value) => ResolvedStreamStringExpr::Trim(Box::new(
            remap_stream_string_expression(*value, source_columns)?,
        )),
        ResolvedStreamStringExpr::Lower(value) => ResolvedStreamStringExpr::Lower(Box::new(
            remap_stream_string_expression(*value, source_columns)?,
        )),
        ResolvedStreamStringExpr::Upper(value) => ResolvedStreamStringExpr::Upper(Box::new(
            remap_stream_string_expression(*value, source_columns)?,
        )),
        ResolvedStreamStringExpr::CollapseWhitespace(value) => {
            ResolvedStreamStringExpr::CollapseWhitespace(Box::new(remap_stream_string_expression(
                *value,
                source_columns,
            )?))
        }
        ResolvedStreamStringExpr::ReplaceLiteral {
            value,
            find,
            replace,
        } => ResolvedStreamStringExpr::ReplaceLiteral {
            value: Box::new(remap_stream_string_expression(*value, source_columns)?),
            find,
            replace,
        },
    })
}

/// Cast categorical dictionary columns to UTF-8 only for expression evaluation;
/// the projected source columns retain their original Arrow types.
fn utf8_expression_batch(batch: &arrow_array::RecordBatch) -> Result<arrow_array::RecordBatch> {
    let mut fields = Vec::with_capacity(batch.num_columns());
    let mut arrays = Vec::with_capacity(batch.num_columns());
    for (field, array) in batch.schema().fields().iter().zip(batch.columns()) {
        if matches!(array.data_type(), DataType::Dictionary(_, value) if value.as_ref() == &DataType::Utf8)
        {
            let mut metadata = field.metadata().clone();
            metadata.insert("localwright.logical_type".into(), "categorical".into());
            fields.push(
                Field::new(field.name(), DataType::Utf8, field.is_nullable())
                    .with_metadata(metadata),
            );
            arrays.push(arrow_cast::cast(array, &DataType::Utf8).map_err(|error| {
                Error::input(format!(
                    "Could not decode categorical string expression input: {error}"
                ))
            })?);
        } else {
            fields.push(field.as_ref().clone());
            arrays.push(array.clone());
        }
    }
    arrow_array::RecordBatch::try_new(
        Arc::new(Schema::new_with_metadata(
            fields,
            batch.schema().metadata().clone(),
        )),
        arrays,
    )
    .map_err(|error| Error::input(error.to_string()))
}

fn remap_arithmetic_operand(
    operand: ResolvedArithmeticOperand,
    source_columns: &[usize],
) -> Result<ResolvedArithmeticOperand> {
    Ok(match operand {
        ResolvedArithmeticOperand::Column { index, kind } => ResolvedArithmeticOperand::Column {
            index: source_columns
                .iter()
                .position(|source_index| *source_index == index)
                .ok_or_else(|| {
                    Error::input("Arithmetic input is unavailable in the projected record batch")
                })?,
            kind,
        },
        constant => constant,
    })
}

fn numeric_expression_value(
    batch: &arrow_array::RecordBatch,
    row: usize,
    operand: &ResolvedArithmeticOperand,
) -> Result<Option<f64>> {
    match operand {
        ResolvedArithmeticOperand::Constant(value) => Ok(Some(*value)),
        ResolvedArithmeticOperand::Column { index, kind } => {
            let scalar = parquet_scalar_at(batch.column(*index), row)?;
            match (kind, scalar) {
                (_, Scalar::Null) => Ok(None),
                (ColumnType::Int64, Scalar::Int64(value)) => {
                    if value.unsigned_abs() > 9_007_199_254_740_992 {
                        return Err(Error::input(
                            "Integer arithmetic operands must be exactly representable as Float64",
                        ));
                    }
                    Ok(Some(value as f64))
                }
                (ColumnType::UInt64, Scalar::UInt64(value)) => {
                    if value > 9_007_199_254_740_992 {
                        return Err(Error::input(
                            "Integer arithmetic operands must be exactly representable as Float64",
                        ));
                    }
                    Ok(Some(value as f64))
                }
                (ColumnType::Float64, Scalar::Float64(value)) if value.is_finite() => {
                    Ok(Some(value))
                }
                (ColumnType::Float64, Scalar::Float64(_)) => {
                    Err(Error::input("Non-finite arithmetic operands are rejected"))
                }
                _ => Err(Error::input(
                    "Arithmetic expression column type changed while reading",
                )),
            }
        }
    }
}

impl ResolvedArithmeticExpression {
    fn evaluate(&self, batch: &arrow_array::RecordBatch, row: usize) -> Result<Option<f64>> {
        let Some(left) = numeric_expression_value(batch, row, &self.left)? else {
            return Ok(None);
        };
        let Some(right) = numeric_expression_value(batch, row, &self.right)? else {
            return Ok(None);
        };
        let value = match self.op.as_str() {
            "add" => left + right,
            "sub" => left - right,
            "mul" => left * right,
            "div" if right != 0.0 => left / right,
            "div" => return Err(Error::input("Arithmetic expression division by zero")),
            _ => {
                return Err(Error::input(
                    "Arithmetic expression operator must be add, sub, mul or div",
                ));
            }
        };
        if !value.is_finite() {
            return Err(Error::input(
                "Arithmetic expression produced a non-finite result",
            ));
        }
        Ok(Some(value))
    }
}

struct StreamPredicate {
    batch_index: usize,
    column: Column,
    comparison: String,
    expected: Scalar,
}

impl StreamPredicate {
    fn matches(&self, batch: &arrow_array::RecordBatch, row: usize) -> Result<bool> {
        let actual = parquet_scalar_at(batch.column(self.batch_index), row)?;
        if self.comparison == "is_null" {
            return Ok(matches!(&actual, Scalar::Null));
        }
        if self.comparison == "is_not_null" {
            return Ok(!matches!(&actual, Scalar::Null));
        }
        if matches!(&actual, Scalar::Null) || matches!(&self.expected, Scalar::Null) {
            return Ok(self.comparison == "eq"
                && matches!(&actual, Scalar::Null)
                && matches!(&self.expected, Scalar::Null));
        }
        let ordering = compare_scalar(&self.column, &actual, &self.expected)?;
        Ok(match self.comparison.as_str() {
            "eq" => ordering.is_eq(),
            "ne" => !ordering.is_eq(),
            "lt" => ordering.is_lt(),
            "lte" => !ordering.is_gt(),
            "gt" => ordering.is_gt(),
            "gte" => !ordering.is_lt(),
            _ => false,
        })
    }
}

pub(super) fn parquet_editor_type(field: &Field) -> Result<&'static str> {
    let field_type = field.data_type();
    let kind = match field_type {
        DataType::Null => {
            return Err(Error::input(
                "Native editing requires null-only columns to use the documented UTF-8 logical-null representation",
            ))
        }
        DataType::Boolean => "boolean",
        DataType::Int64 => "int64",
        DataType::UInt64 => "uint64",
        DataType::Float64 => "float64",
        DataType::Date32 => "date",
        DataType::Time64(TimeUnit::Nanosecond) => "time",
        DataType::Timestamp(TimeUnit::Nanosecond, _) => "datetime",
        DataType::Utf8 => "string",
        DataType::Dictionary(key_type, value_type)
            if key_type.as_ref() == &DataType::Int32 && value_type.as_ref() == &DataType::Utf8 =>
        {
            "categorical"
        }
        other => {
            return Err(Error::input(format!(
                "Native editing does not support Parquet column type {other:?}"
            )))
        }
    };
    if let Some(logical) = field.metadata().get("localwright.logical_type") {
        let expected = match logical.as_str() {
            "null" => "null",
            "boolean" => "boolean",
            "int64" => "int64",
            "uint64" => "uint64",
            "float64" => "float64",
            "date" => "date",
            "time" => "time",
            "datetime" => "datetime",
            "categorical" => "categorical",
            "string" => "string",
            _ => kind,
        };
        if kind == "string" && matches!(expected, "categorical" | "null") {
            return Ok(expected);
        }
        if expected != kind {
            return Err(Error::input(format!(
                "Parquet logical type {expected:?} does not match physical type {kind:?}"
            )));
        }
        return Ok(expected);
    }
    Ok(kind)
}

fn parquet_editor_value(array: &ArrayRef, row: usize, kind: &str) -> Result<serde_json::Value> {
    use arrow_array::{Date32Array, Time64NanosecondArray, TimestampNanosecondArray};
    use arrow_schema::DataType;
    use serde_json::json;
    if array.is_null(row) {
        return Ok(serde_json::Value::Null);
    }
    let target = match kind {
        "null" => return Err(Error::input("Non-null value in a null Parquet column")),
        "boolean" => DataType::Boolean,
        "int64" => DataType::Int64,
        "uint64" => DataType::UInt64,
        "float64" => DataType::Float64,
        "date" => DataType::Date32,
        "time" => DataType::Time64(TimeUnit::Nanosecond),
        "datetime" => DataType::Timestamp(
            TimeUnit::Nanosecond,
            match array.data_type() {
                DataType::Timestamp(_, timezone) => timezone.clone(),
                _ => None,
            },
        ),
        "string" | "categorical" => DataType::Utf8,
        _ => return Err(Error::input("Unsupported native editor cell type")),
    };
    let converted = arrow_cast::cast(array.as_ref(), &target)
        .map_err(|error| Error::input(format!("Could not decode Parquet cell: {error}")))?;
    let value = match kind {
        "boolean" => converted
            .as_any()
            .downcast_ref::<BooleanArray>()
            .ok_or_else(|| Error::input("Invalid Boolean Parquet column"))?
            .value(row)
            .into(),
        "int64" => converted
            .as_any()
            .downcast_ref::<Int64Array>()
            .ok_or_else(|| Error::input("Invalid integer Parquet column"))?
            .value(row)
            .into(),
        "uint64" => converted
            .as_any()
            .downcast_ref::<UInt64Array>()
            .ok_or_else(|| Error::input("Invalid unsigned Parquet column"))?
            .value(row)
            .into(),
        "float64" => {
            let number = converted
                .as_any()
                .downcast_ref::<Float64Array>()
                .ok_or_else(|| Error::input("Invalid floating-point Parquet column"))?
                .value(row);
            if !number.is_finite() {
                return Err(Error::input("Non-finite Parquet values cannot be edited"));
            }
            json!(number)
        }
        "date" => {
            let date = date_from_days_since_epoch(i64::from(
                converted
                    .as_any()
                    .downcast_ref::<Date32Array>()
                    .ok_or_else(|| Error::input("Invalid date Parquet column"))?
                    .value(row),
            ))?;
            json!(format!(
                "{:04}-{:02}-{:02}",
                date.year, date.month, date.day
            ))
        }
        "time" => {
            let nanos = converted
                .as_any()
                .downcast_ref::<Time64NanosecondArray>()
                .ok_or_else(|| Error::input("Invalid time Parquet column"))?
                .value(row);
            if !(0..86_400_000_000_000).contains(&nanos) {
                return Err(Error::input("Parquet time is outside one day"));
            }
            json!(format_time(Time {
                seconds: u32::try_from(nanos / 1_000_000_000)
                    .map_err(|_| Error::input("Parquet time is out of range"))?,
                nanoseconds: (nanos % 1_000_000_000) as u32,
            }))
        }
        "datetime" => {
            let timestamp = converted
                .as_any()
                .downcast_ref::<TimestampNanosecondArray>()
                .ok_or_else(|| Error::input("Invalid datetime Parquet column"))?
                .value(row);
            let timezone_aware = matches!(array.data_type(), DataType::Timestamp(_, Some(_)));
            json!(format_datetime(datetime_from_epoch_nanoseconds(
                timestamp,
                timezone_aware
            )?))
        }
        "string" | "categorical" => {
            let value = converted
                .as_any()
                .downcast_ref::<StringArray>()
                .ok_or_else(|| Error::input("Invalid text Parquet column"))?
                .value(row);
            if value.len() > 64 * 1024 {
                return Err(Error::new(
                    ErrorKind::Limit,
                    "Native editor cells are limited to 64 KiB",
                ));
            }
            value.into()
        }
        _ => unreachable!(),
    };
    Ok(value)
}

impl TypedTable {
    /// Read one bounded native-editor page directly from Parquet record batches.
    /// Unlike `from_path`, this route does not materialize every row. It accepts
    /// no filtering or sorting so row ordinals remain stable source identities.
    pub(crate) fn workspace_parquet_page_report(
        path: &Path,
        offset: usize,
        limit: usize,
        job: &Job,
    ) -> Result<serde_json::Value> {
        if !(1..=100).contains(&limit) {
            return Err(Error::input(
                "Parquet editor page size must be from 1 to 100",
            ));
        }
        let metadata = std::fs::symlink_metadata(path)
            .map_err(|error| Error::input(format!("Could not inspect Parquet source: {error}")))?;
        if !metadata.is_file()
            || metadata.file_type().is_symlink()
            || metadata.len() > MAX_STREAM_JOIN_INPUT_BYTES
        {
            return Err(Error::new(
                ErrorKind::Limit,
                "Native Parquet editing requires a regular source file no larger than 2 GiB",
            ));
        }
        let file = File::open(path)
            .map_err(|error| Error::input(format!("Could not open Parquet source: {error}")))?;
        let builder = ParquetRecordBatchReaderBuilder::try_new(file)
            .map_err(|error| Error::input(format!("Could not read Parquet schema: {error}")))?;
        let schema = builder.schema().clone();
        let total_rows = usize::try_from(builder.metadata().file_metadata().num_rows())
            .map_err(|_| Error::input("Parquet row count exceeds this platform's limits"))?;
        if schema.fields().is_empty() || schema.fields().len() > MAX_COLS {
            return Err(Error::input("Parquet editor supports 1 to 128 columns"));
        }
        if builder.metadata().num_row_groups() > 8_192 {
            return Err(Error::new(
                ErrorKind::Limit,
                "Parquet editor source exceeds the 8,192 row-group limit",
            ));
        }
        for row_group in builder.metadata().row_groups() {
            let declared_bytes = row_group.columns().iter().try_fold(0u64, |total, column| {
                total.checked_add(u64::try_from(column.uncompressed_size()).ok()?)
            });
            if declared_bytes.is_none_or(|bytes| bytes > 512 * 1024 * 1024) {
                return Err(Error::new(
                    ErrorKind::Limit,
                    "A Parquet row group exceeds the native editor's 512 MiB declared decoded-size limit",
                ));
            }
        }
        let headers = schema
            .fields()
            .iter()
            .map(|field| field.name().clone())
            .collect::<Vec<_>>();
        let types = schema
            .fields()
            .iter()
            .map(|field| parquet_editor_type(field))
            .collect::<Result<Vec<_>>>()?;
        let end = offset.saturating_add(limit).min(total_rows);
        let mut rows = Vec::with_capacity(end.saturating_sub(offset));
        if offset < end {
            let mut reader = builder.with_batch_size(256).build().map_err(|error| {
                Error::input(format!("Could not read Parquet batches: {error}"))
            })?;
            let mut source_offset = 0usize;
            while source_offset < end {
                job.check()?;
                let batch = reader
                    .next()
                    .transpose()
                    .map_err(|error| {
                        Error::input(format!("Could not decode Parquet batch: {error}"))
                    })?
                    .ok_or_else(|| Error::input("Parquet row count changed during page read"))?;
                let batch_end = source_offset.saturating_add(batch.num_rows());
                let first = offset.saturating_sub(source_offset).min(batch.num_rows());
                let last = end.saturating_sub(source_offset).min(batch.num_rows());
                for row in first..last {
                    job.check()?;
                    let values = batch
                        .columns()
                        .iter()
                        .zip(&types)
                        .map(|(array, kind)| parquet_editor_value(array, row, kind))
                        .collect::<Result<Vec<_>>>()?;
                    rows.push(values);
                }
                source_offset = batch_end;
            }
        }
        let schema_report = schema
            .fields()
            .iter()
            .zip(&types)
            .enumerate()
            .map(|(index, (field, kind))| {
                let missing = rows
                    .iter()
                    .filter(|row| row.get(index).is_some_and(serde_json::Value::is_null))
                    .count();
                let metadata = field.metadata();
                serde_json::json!({
                    "name": field.name(),
                    "type": kind,
                    "nullable": field.is_nullable(),
                    "missing": missing,
                    "missing_scope": "current_page",
                    "label": metadata.get("localwright.label"),
                    "unit": metadata.get("localwright.unit"),
                })
            })
            .collect::<Vec<_>>();
        let source_row_indices = (offset.min(total_rows)..end)
            .map(|row| {
                u64::try_from(row)
                    .map_err(|_| Error::new(ErrorKind::Limit, "Source row identity overflow"))
            })
            .collect::<Result<Vec<_>>>()?;
        let report = serde_json::json!({
            "workspace_version": 1,
            "total_rows": total_rows,
            "source_rows": total_rows,
            "displayed_rows": rows.len(),
            "row_offset": offset.min(total_rows),
            "page_size": limit,
            "truncated": end < total_rows,
            "dataset_filtered": false,
            "headers": headers,
            "schema": schema_report,
            "rows": rows,
            "source_row_indices": source_row_indices,
        });
        if serde_json::to_vec(&report)
            .map_err(|error| Error::input(error.to_string()))?
            .len()
            > 4 * 1024 * 1024
        {
            return Err(Error::new(
                ErrorKind::Limit,
                "Native Parquet page exceeds the 4 MiB preview limit",
            ));
        }
        Ok(report)
    }

    /// Execute a bounded, typed projection/filter pipeline over Parquet batches.
    /// Only projected columns plus the predicate column are decoded; matching
    /// rows are emitted as typed Parquet batches without materializing the file.
    pub(crate) fn stream_typed_query_to_output(
        input: &Path,
        output: &Path,
        output_delimiter: u8,
        parameter: &str,
        job: &Job,
    ) -> Result<serde_json::Value> {
        Self::stream_typed_query_to_output_with_merge_hook(
            input,
            output,
            output_delimiter,
            parameter,
            job,
            None,
        )
    }

    fn stream_typed_query_to_output_with_merge_hook(
        input: &Path,
        output: &Path,
        output_delimiter: u8,
        parameter: &str,
        job: &Job,
        mut merge_hook: Option<&mut dyn FnMut() -> Result<()>>,
    ) -> Result<serde_json::Value> {
        const MAX_INPUT_BYTES: u64 = 2 * 1024 * 1024 * 1024;
        const MAX_DECODED_BYTES: u64 = 512 * 1024 * 1024;
        const MAX_ROW_GROUPS: usize = 8_192;
        if parameter.len() > MAX_WORKSPACE_QUERY_BYTES {
            return Err(Error::new(
                ErrorKind::Limit,
                "Streaming query settings exceed 16 KiB",
            ));
        }
        let request: StreamTypedQueryRequest = serde_json::from_str(parameter)?;
        if !(MIN_STREAM_GROUP_MEMORY_BYTES..=MAX_STREAM_GROUP_MEMORY_BYTES)
            .contains(&request.memory_budget_bytes)
        {
            return Err(Error::input(format!(
                "Grouped aggregation memory budget must be between {MIN_STREAM_GROUP_MEMORY_BYTES} and {MAX_STREAM_GROUP_MEMORY_BYTES} bytes"
            )));
        }
        if request.temporary_storage_budget_bytes < 8 * 1024
            || request.temporary_storage_budget_bytes > MAX_STREAM_GROUP_TEMP_BYTES
        {
            return Err(Error::input(format!(
                "Grouped aggregation temporary storage budget must be between 8192 and {MAX_STREAM_GROUP_TEMP_BYTES} bytes"
            )));
        }
        if request.schema.is_some() {
            return Err(Error::input(
                "Schema overrides apply to CSV/TSV sources only",
            ));
        }
        const MAX_STREAM_EXPRESSIONS: usize = 32;
        const MAX_STREAM_STRING_EXPRESSIONS: usize = 32;
        const MAX_STREAM_ROW_EXPRESSIONS: usize = 32;
        let grouped = !request.aggregations.is_empty();
        let row_expression_count = request.expressions.len() + request.string_expressions.len();
        if (request.columns.len() + row_expression_count == 0 && !grouped)
            || request.columns.len() + row_expression_count > MAX_COLS
            || request.expressions.len() > MAX_STREAM_EXPRESSIONS
            || request.string_expressions.len() > MAX_STREAM_STRING_EXPRESSIONS
            || row_expression_count > MAX_STREAM_ROW_EXPRESSIONS
        {
            return Err(Error::input(format!(
                "Select at least one output and no more than {MAX_COLS} columns, including at most {MAX_STREAM_ROW_EXPRESSIONS} total row expressions"
            )));
        }
        if grouped
            && (!request.columns.is_empty()
                || !request.expressions.is_empty()
                || !request.string_expressions.is_empty()
                || request.group_by.len() > 8
                || request.aggregations.len() > 32)
        {
            return Err(Error::input(
                "Grouped query accepts up to eight group keys and 32 aggregations, without projected columns or row expressions",
            ));
        }
        if !grouped && !request.group_by.is_empty() {
            return Err(Error::input(
                "group_by requires at least one grouped aggregation",
            ));
        }
        let filter_logic = request.filter_logic;
        let mut requested_filters = request.filter.into_iter().collect::<Vec<_>>();
        requested_filters.extend(request.filters);
        if requested_filters.len() > MAX_WORKSPACE_QUERY_FILTERS {
            return Err(Error::input(format!(
                "Choose no more than {MAX_WORKSPACE_QUERY_FILTERS} typed filters"
            )));
        }
        let metadata = std::fs::metadata(input)
            .map_err(|error| Error::input(format!("Could not inspect Parquet source: {error}")))?;
        if !metadata.is_file() || metadata.len() > MAX_INPUT_BYTES {
            return Err(Error::new(
                ErrorKind::Limit,
                "Parquet query requires a regular file no larger than 2 GiB",
            ));
        }
        let initial_len = metadata.len();
        let initial_modified = metadata.modified().ok();
        let file = File::open(input).map_err(|error| Error::input(error.to_string()))?;
        let builder = ParquetRecordBatchReaderBuilder::try_new(file)
            .map_err(|error| Error::input(error.to_string()))?;
        let source_schema = builder.schema().clone();
        if source_schema.fields().is_empty() || source_schema.fields().len() > MAX_COLS {
            return Err(Error::input("Invalid Parquet column count"));
        }
        if builder.metadata().num_row_groups() > MAX_ROW_GROUPS {
            return Err(Error::new(
                ErrorKind::Limit,
                "Parquet query exceeds the 8,192 row-group limit",
            ));
        }
        let mut names = std::collections::HashSet::new();
        if source_schema
            .fields()
            .iter()
            .any(|field| field.name().is_empty() || !names.insert(field.name()))
        {
            return Err(Error::input(
                "Parquet column names must be unique and nonempty",
            ));
        }
        let mut output_indices = Vec::with_capacity(request.columns.len());
        let mut output_names = std::collections::HashSet::new();
        let mut output_column_names = Vec::with_capacity(
            request.columns.len()
                + request.expressions.len()
                + request.string_expressions.len()
                + request.group_by.len()
                + request.aggregations.len(),
        );
        let mut group_source_indices = Vec::with_capacity(request.group_by.len());
        for name in &request.group_by {
            let index = source_schema
                .index_of(name)
                .map_err(|_| Error::input(format!("Unknown group column: {name:?}")))?;
            match source_schema.field(index).data_type() {
                DataType::Boolean
                | DataType::Int64
                | DataType::UInt64
                | DataType::Float64
                | DataType::Utf8 => {}
                DataType::Dictionary(_, value_type) if value_type.as_ref() == &DataType::Utf8 => {}
                _ => {
                    return Err(Error::input(
                        "Grouped keys support Boolean, Int64, UInt64, Float64 and UTF-8",
                    ));
                }
            }
            if !output_names.insert(name.clone()) {
                return Err(Error::input(format!(
                    "Group column {name:?} was selected more than once"
                )));
            }
            output_column_names.push(name.clone());
            group_source_indices.push(index);
        }
        for name in &request.columns {
            let index = source_schema
                .index_of(name)
                .map_err(|_| Error::input(format!("Unknown output column: {name:?}")))?;
            if !output_names.insert(name.clone()) {
                return Err(Error::input(format!(
                    "Output column {name:?} was selected more than once"
                )));
            }
            output_indices.push(index);
            output_column_names.push(name.clone());
        }
        let mut needed = output_indices.clone();
        for index in &group_source_indices {
            if !needed.contains(index) {
                needed.push(*index);
            }
        }
        let mut expression_sources = Vec::with_capacity(request.expressions.len());
        for expression in &request.expressions {
            validate_column_name(&expression.name)?;
            if source_schema.index_of(&expression.name).is_ok()
                || !output_names.insert(expression.name.clone())
            {
                return Err(Error::input(format!(
                    "Arithmetic output column {:?} conflicts with another column",
                    expression.name
                )));
            }
            if !matches!(expression.op.as_str(), "add" | "sub" | "mul" | "div") {
                return Err(Error::input(
                    "Arithmetic expression operator must be add, sub, mul or div",
                ));
            }
            let resolve = |operand: &StreamArithmeticOperand,
                           needed: &mut Vec<usize>|
             -> Result<ResolvedArithmeticOperand> {
                match operand {
                    StreamArithmeticOperand::Column(name) => {
                        let index = source_schema.index_of(name).map_err(|_| {
                            Error::input(format!("Unknown arithmetic input column: {name:?}"))
                        })?;
                        let kind = match source_schema.field(index).data_type() {
                            DataType::Int64 => ColumnType::Int64,
                            DataType::UInt64 => ColumnType::UInt64,
                            DataType::Float64 => ColumnType::Float64,
                            _ => {
                                return Err(Error::input(format!(
                                    "Arithmetic input column {name:?} must be Int64, UInt64 or Float64"
                                )));
                            }
                        };
                        if !needed.contains(&index) {
                            needed.push(index);
                        }
                        Ok(ResolvedArithmeticOperand::Column { index, kind })
                    }
                    StreamArithmeticOperand::Constant(value) if value.is_finite() => {
                        Ok(ResolvedArithmeticOperand::Constant(*value))
                    }
                    StreamArithmeticOperand::Constant(_) => {
                        Err(Error::input("Arithmetic constants must be finite numbers"))
                    }
                }
            };
            let left = resolve(&expression.left, &mut needed)?;
            let right = resolve(&expression.right, &mut needed)?;
            expression_sources.push(StreamArithmeticExpressionPlan {
                name: expression.name.clone(),
                op: expression.op.clone(),
                left,
                right,
                source: format!(
                    "{}({:?},{:?})",
                    expression.op, expression.left, expression.right
                ),
            });
            output_column_names.push(expression.name.clone());
        }
        let mut string_expression_sources = Vec::with_capacity(request.string_expressions.len());
        for expression in &request.string_expressions {
            validate_column_name(&expression.name)?;
            if source_schema.index_of(&expression.name).is_ok()
                || !output_names.insert(expression.name.clone())
            {
                return Err(Error::input(format!(
                    "String expression output column {:?} conflicts with another column",
                    expression.name
                )));
            }
            let mut nodes = 0;
            let resolved = resolve_stream_string_expression(
                &expression.expression,
                &source_schema,
                &mut needed,
                1,
                &mut nodes,
            )?;
            string_expression_sources.push(StreamStringExpressionPlan {
                name: expression.name.clone(),
                expression: resolved,
                source: serde_json::to_string(&expression.expression)?,
            });
            output_column_names.push(expression.name.clone());
        }
        let mut predicate_sources = Vec::with_capacity(requested_filters.len());
        for filter in requested_filters {
            let predicate_index = source_schema
                .index_of(&filter.column)
                .map_err(|_| Error::input(format!("Unknown filter column: {:?}", filter.column)))?;
            let predicate_type = source_schema.field(predicate_index).data_type();
            let predicate_kind = match predicate_type {
                DataType::Int64 => ColumnType::Int64,
                DataType::UInt64 => ColumnType::UInt64,
                DataType::Float64 => ColumnType::Float64,
                DataType::Boolean => ColumnType::Boolean,
                DataType::Utf8 => ColumnType::String,
                DataType::Dictionary(key_type, value_type)
                    if key_type.as_ref() == &DataType::Int32
                        && value_type.as_ref() == &DataType::Utf8 =>
                {
                    ColumnType::String
                }
                DataType::Date32 => ColumnType::Date,
                DataType::Time64(TimeUnit::Nanosecond) => ColumnType::Time,
                DataType::Timestamp(TimeUnit::Nanosecond, _) => ColumnType::DateTime,
                _ => {
                    return Err(Error::input(
                        "Streaming Parquet predicates support integer, floating-point, Boolean, UTF-8, Date32, nanosecond Time64 and nanosecond Timestamp columns",
                    ));
                }
            };
            if !matches!(
                filter.comparison.as_str(),
                "eq" | "ne" | "lt" | "lte" | "gt" | "gte" | "is_null" | "is_not_null"
            ) {
                return Err(Error::input(
                    "Comparison must be eq, ne, lt, lte, gt, gte, is_null or is_not_null",
                ));
            }
            let column = Column {
                name: filter.column,
                kind: predicate_kind,
                values: Vec::new(),
                raw_text: Vec::new(),
                categories: Vec::new(),
                metadata: ColumnMetadata::default(),
            };
            let expected = if matches!(filter.comparison.as_str(), "is_null" | "is_not_null") {
                Scalar::Null
            } else if predicate_kind == ColumnType::String {
                Scalar::String(filter.value)
            } else if is_missing(&filter.value) {
                Scalar::Null
            } else {
                parse_filter_value(&column, &filter.value)?
            };
            if !needed.contains(&predicate_index) {
                needed.push(predicate_index);
            }
            predicate_sources.push((predicate_index, column, filter.comparison, expected));
        }
        let mut aggregate_sources = Vec::with_capacity(request.aggregations.len());
        for aggregation in &request.aggregations {
            validate_column_name(&aggregation.name)?;
            if !output_names.insert(aggregation.name.clone()) {
                return Err(Error::input(format!(
                    "Aggregation output {:?} conflicts with another output column",
                    aggregation.name
                )));
            }
            let source_index = source_schema.index_of(&aggregation.column).map_err(|_| {
                Error::input(format!(
                    "Unknown aggregation column: {:?}",
                    aggregation.column
                ))
            })?;
            let source_type = source_schema.field(source_index).data_type();
            let function = match aggregation.function.as_str() {
                "count"
                    if matches!(
                        source_type,
                        DataType::Boolean
                            | DataType::Int64
                            | DataType::UInt64
                            | DataType::Float64
                            | DataType::Utf8
                    ) || matches!(source_type, DataType::Dictionary(_, value_type) if value_type.as_ref() == &DataType::Utf8) =>
                {
                    StreamAggregateFunction::Count
                }
                "count" => {
                    return Err(Error::input(
                        "Count supports Boolean, Int64, UInt64, Float64 and UTF-8 columns",
                    ));
                }
                "sum" | "mean" | "variance" | "stddev" => {
                    if !matches!(
                        source_type,
                        DataType::Int64 | DataType::UInt64 | DataType::Float64
                    ) {
                        return Err(Error::input(
                            "Numeric aggregations require Int64, UInt64 or Float64 columns",
                        ));
                    }
                    match aggregation.function.as_str() {
                        "sum" => StreamAggregateFunction::Sum,
                        "mean" => StreamAggregateFunction::Mean,
                        "variance" => StreamAggregateFunction::Variance,
                        "stddev" => StreamAggregateFunction::StdDev,
                        "min" => StreamAggregateFunction::Min,
                        "max" => StreamAggregateFunction::Max,
                        _ => unreachable!("matched supported numeric aggregate"),
                    }
                }
                "min" | "max" => {
                    if !matches!(
                        source_type,
                        DataType::Boolean
                            | DataType::Int64
                            | DataType::UInt64
                            | DataType::Float64
                            | DataType::Utf8
                    ) && !matches!(
                        source_type,
                        DataType::Dictionary(_, value_type)
                            if value_type.as_ref() == &DataType::Utf8
                    ) {
                        return Err(Error::input(
                            "Minimum and maximum support Boolean, numeric, UTF-8 and categorical columns",
                        ));
                    }
                    if aggregation.function == "min" {
                        StreamAggregateFunction::Min
                    } else {
                        StreamAggregateFunction::Max
                    }
                }
                _ => {
                    return Err(Error::input(
                        "Aggregation function must be count, sum, mean, variance, stddev, min or max",
                    ));
                }
            };
            if !needed.contains(&source_index) {
                needed.push(source_index);
            }
            output_column_names.push(aggregation.name.clone());
            aggregate_sources.push((aggregation.name.clone(), source_index, function));
        }
        needed.sort_unstable();
        let expressions = expression_sources
            .into_iter()
            .map(|plan| {
                Ok(ResolvedArithmeticExpression {
                    name: plan.name,
                    op: plan.op,
                    left: remap_arithmetic_operand(plan.left, &needed)?,
                    right: remap_arithmetic_operand(plan.right, &needed)?,
                    source: plan.source,
                })
            })
            .collect::<Result<Vec<_>>>()?;
        let string_expressions = string_expression_sources
            .into_iter()
            .map(|plan| {
                Ok(StreamStringExpressionPlan {
                    name: plan.name,
                    expression: remap_stream_string_expression(plan.expression, &needed)?,
                    source: plan.source,
                })
            })
            .collect::<Result<Vec<_>>>()?;
        let predicates = predicate_sources
            .into_iter()
            .map(
                |(source_index, column, comparison, expected)| StreamPredicate {
                    batch_index: needed
                        .iter()
                        .position(|index| *index == source_index)
                        .unwrap(),
                    column,
                    comparison,
                    expected,
                },
            )
            .collect::<Vec<_>>();
        let group_batch_indices = group_source_indices
            .iter()
            .map(|index| {
                needed
                    .iter()
                    .position(|needed_index| needed_index == index)
                    .unwrap()
            })
            .collect::<Vec<_>>();
        let aggregate_plans = aggregate_sources
            .into_iter()
            .map(|(_name, source_index, function)| StreamAggregatePlan {
                batch_index: needed
                    .iter()
                    .position(|needed_index| *needed_index == source_index)
                    .unwrap(),
                function,
            })
            .collect::<Vec<_>>();
        let output_batch_indices = output_indices
            .iter()
            .map(|index| {
                needed
                    .iter()
                    .position(|needed_index| needed_index == index)
                    .unwrap()
            })
            .collect::<Vec<_>>();
        let projection = ProjectionMask::roots(builder.parquet_schema(), needed.iter().copied());
        let expected_rows = u64::try_from(builder.metadata().file_metadata().num_rows())
            .map_err(|_| Error::input("Invalid Parquet row count"))?;
        let mut decoded_bytes = 0u64;
        for group in builder.metadata().row_groups() {
            for index in &needed {
                let column = group
                    .columns()
                    .get(*index)
                    .ok_or_else(|| Error::input("Invalid Parquet column metadata"))?;
                decoded_bytes = decoded_bytes
                    .checked_add(
                        u64::try_from(column.uncompressed_size())
                            .map_err(|_| Error::input("Invalid Parquet column size"))?,
                    )
                    .filter(|bytes| *bytes <= MAX_DECODED_BYTES)
                    .ok_or_else(|| {
                        Error::new(
                            ErrorKind::Limit,
                            "Projected Parquet columns exceed the 512 MiB decoded-size limit",
                        )
                    })?;
            }
        }
        let mut output_fields = if grouped {
            group_source_indices
                .iter()
                .map(|index| {
                    let field = source_schema.field(*index);
                    if matches!(field.data_type(), DataType::Dictionary(_, value_type) if value_type.as_ref() == &DataType::Utf8)
                    {
                        let mut metadata = field.metadata().clone();
                        metadata.insert("localwright.logical_type".into(), "categorical".into());
                        Field::new(field.name(), DataType::Utf8, field.is_nullable())
                            .with_metadata(metadata)
                    } else {
                        field.clone()
                    }
                })
                .collect::<Vec<_>>()
        } else {
            output_indices
                .iter()
                .map(|index| source_schema.field(*index).clone())
                .collect::<Vec<_>>()
        };
        for expression in &expressions {
            let mut metadata = std::collections::HashMap::new();
            metadata.insert("localwright.logical_type".into(), "float64".into());
            metadata.insert("localwright.expression".into(), expression.source.clone());
            output_fields.push(
                Field::new(&expression.name, DataType::Float64, true).with_metadata(metadata),
            );
        }
        for expression in &string_expressions {
            let mut metadata = std::collections::HashMap::new();
            metadata.insert("localwright.logical_type".into(), "string".into());
            metadata.insert("localwright.expression".into(), expression.source.clone());
            output_fields
                .push(Field::new(&expression.name, DataType::Utf8, true).with_metadata(metadata));
        }
        if grouped {
            for aggregation in &request.aggregations {
                let source_field = source_schema
                    .field_with_name(&aggregation.column)
                    .map_err(|_| Error::input("Unknown aggregation column"))?;
                let categorical_extremum = matches!(aggregation.function.as_str(), "min" | "max")
                    && matches!(
                        source_field.data_type(),
                        DataType::Dictionary(_, value_type)
                            if value_type.as_ref() == &DataType::Utf8
                    );
                let data_type = match aggregation.function.as_str() {
                    "count" => DataType::Int64,
                    "min" | "max" if categorical_extremum => DataType::Utf8,
                    "min" | "max" => source_field.data_type().clone(),
                    "sum" => source_field.data_type().clone(),
                    _ => DataType::Float64,
                };
                let mut metadata = source_field.metadata().clone();
                metadata.insert(
                    "localwright.aggregation".into(),
                    aggregation.function.clone(),
                );
                metadata.insert(
                    "localwright.source_column".into(),
                    aggregation.column.clone(),
                );
                if categorical_extremum {
                    metadata.insert("localwright.logical_type".into(), "categorical".into());
                }
                output_fields.push(
                    Field::new(
                        &aggregation.name,
                        data_type,
                        aggregation.function != "count",
                    )
                    .with_metadata(metadata),
                );
            }
        }
        let output_schema = Arc::new(Schema::new_with_metadata(
            output_fields,
            source_schema.metadata().clone(),
        ));
        let mut reader = builder
            .with_projection(projection)
            .with_batch_size(8_192)
            .build()
            .map_err(|error| Error::input(error.to_string()))?;
        let mut input_rows = 0u64;
        let mut output_rows = 0u64;
        let mut output_bytes = 0u64;
        let mut grouped_state = HashMap::<String, StreamAggregateState>::new();
        let mut grouped_state_bytes = 0usize;
        let mut spill_store: Option<DiskAggregateSpill> = None;
        let output_kind = output
            .extension()
            .and_then(|extension| extension.to_str())
            .map(str::to_ascii_lowercase);
        if !matches!(output_kind.as_deref(), Some("parquet" | "csv" | "tsv")) {
            return Err(Error::input(
                "Streaming typed query output must be Parquet, CSV or TSV",
            ));
        }
        write_new(output, |file| {
            let limited = OutputLimitWriter {
                file,
                bytes_written: 0,
                max_bytes: MAX_STREAM_TYPED_OUTPUT_BYTES,
                exceeded: false,
            };
            let mut writer = match output_kind.as_deref() {
                Some("parquet") => StreamingQuerySink::Parquet(
                    ArrowWriter::try_new(limited, output_schema.clone(), None)
                        .map_err(|error| Error::input(error.to_string()))?,
                ),
                Some("csv" | "tsv") => StreamingQuerySink::Delimited(
                    csv::WriterBuilder::new()
                        .delimiter(if output_kind.as_deref() == Some("tsv") {
                            b'\t'
                        } else {
                            output_delimiter
                        })
                        .from_writer(limited),
                ),
                _ => unreachable!("output kind validated"),
            };
            if let StreamingQuerySink::Delimited(writer) = &mut writer {
                let safe_headers = output_column_names
                    .iter()
                    .map(|name| safe_text(name))
                    .collect::<Vec<_>>();
                writer.write_record(&safe_headers).map_err(|error| {
                    Error::input(format!("Could not write delimited header: {error}"))
                })?;
            }
            if grouped && group_batch_indices.is_empty() {
                grouped_state.insert(
                    String::new(),
                    StreamAggregateState {
                        version: STREAM_AGGREGATE_STATE_VERSION,
                        keys: Vec::new(),
                        accumulators: aggregate_plans
                            .iter()
                            .map(|plan| StreamAggregateAccumulator::new(plan.function))
                            .collect(),
                    },
                );
                grouped_state_bytes = 256 + aggregate_plans.len() * 64;
            }
            for batch in reader.by_ref() {
                job.check()?;
                let mut batch = batch.map_err(|error| Error::input(error.to_string()))?;
                if grouped
                    && batch.schema().fields().iter().any(|field| {
                        matches!(field.data_type(), DataType::Dictionary(_, value_type) if value_type.as_ref() == &DataType::Utf8)
                    })
                {
                    let schema = batch.schema();
                    let fields = schema
                        .fields()
                        .iter()
                        .map(|field| {
                            if matches!(field.data_type(), DataType::Dictionary(_, value_type) if value_type.as_ref() == &DataType::Utf8)
                            {
                                let mut metadata = field.metadata().clone();
                                metadata.insert("localwright.logical_type".into(), "categorical".into());
                                Field::new(field.name(), DataType::Utf8, field.is_nullable())
                                    .with_metadata(metadata)
                            } else {
                                field.as_ref().clone()
                            }
                        })
                        .collect::<Vec<_>>();
                    let arrays = batch
                        .columns()
                        .iter()
                        .map(|array| {
                            if matches!(array.data_type(), DataType::Dictionary(_, value_type) if value_type.as_ref() == &DataType::Utf8)
                            {
                                arrow_cast::cast(array, &DataType::Utf8).map_err(|error| {
                                    Error::input(format!("Could not decode categorical batch: {error}"))
                                })
                            } else {
                                Ok(array.clone())
                            }
                        })
                        .collect::<Result<Vec<_>>>()?;
                    batch = arrow_array::RecordBatch::try_new(
                        Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone())),
                        arrays,
                    )
                    .map_err(|error| Error::input(error.to_string()))?;
                }
                let mut keep = Vec::with_capacity(batch.num_rows());
                for row in 0..batch.num_rows() {
                    if row % 1_024 == 0 {
                        job.check()?;
                    }
                    let mut matches =
                        predicates.is_empty() || matches!(filter_logic, StreamFilterLogic::All);
                    for predicate in &predicates {
                        let predicate_matches = predicate.matches(&batch, row)?;
                        match filter_logic {
                            StreamFilterLogic::All => {
                                if !predicate_matches {
                                    matches = false;
                                    break;
                                }
                            }
                            StreamFilterLogic::Any => {
                                if predicate_matches {
                                    matches = true;
                                    break;
                                }
                            }
                        }
                    }
                    keep.push(matches);
                }
                let mask = BooleanArray::from(keep);
                let filtered = arrow_select::filter::filter_record_batch(&batch, &mask)
                    .map_err(|error| Error::input(error.to_string()))?;
                input_rows = input_rows.saturating_add(batch.num_rows() as u64);
                if grouped {
                    for row in 0..filtered.num_rows() {
                        if row % 1_024 == 0 {
                            job.check()?;
                        }
                        let keys = group_batch_indices
                            .iter()
                            .map(|index| parquet_scalar_at(filtered.column(*index), row))
                            .collect::<Result<Vec<_>>>()?;
                        let key = stream_group_key(&keys)?;
                        if !grouped_state.contains_key(&key) {
                            // Account for the encoded HashMap key, retained typed key
                            // scalars, transient grouped output arrays, map overhead,
                            // and accumulator storage. This intentionally overcharges
                            // string keys because key text exists in both encodings.
                            let estimated = key
                                .len()
                                .saturating_mul(4)
                                .saturating_add(256)
                                .saturating_add(aggregate_plans.len().saturating_mul(64));
                            if estimated > request.memory_budget_bytes {
                                return Err(Error::new(
                                    ErrorKind::Limit,
                                    "One grouped key and its aggregate state exceed the configured memory budget",
                                ));
                            }
                            if grouped_state.len() >= MAX_STREAM_GROUPS
                                || grouped_state_bytes.saturating_add(estimated)
                                    > request.memory_budget_bytes
                            {
                                if spill_store.is_none() {
                                    spill_store = Some(DiskAggregateSpill::new(
                                        request.temporary_storage_budget_bytes,
                                    )?);
                                }
                                let pending_groups = std::mem::take(&mut grouped_state);
                                spill_store
                                    .as_mut()
                                    .expect("spill store created")
                                    .flush(pending_groups, job)?;
                                grouped_state_bytes = 0;
                            }
                            grouped_state_bytes = grouped_state_bytes.saturating_add(estimated);
                            grouped_state.insert(
                                key.clone(),
                                StreamAggregateState {
                                    version: STREAM_AGGREGATE_STATE_VERSION,
                                    keys,
                                    accumulators: aggregate_plans
                                        .iter()
                                        .map(|plan| StreamAggregateAccumulator::new(plan.function))
                                        .collect(),
                                },
                            );
                        }
                        let state = grouped_state
                            .get_mut(&key)
                            .expect("group state inserted before update");
                        for (index, plan) in aggregate_plans.iter().enumerate() {
                            state.accumulators[index].update(parquet_scalar_at(
                                filtered.column(plan.batch_index),
                                row,
                            )?)?;
                        }
                    }
                    if let Some(spill) = spill_store.as_mut() {
                        let pending_groups = std::mem::take(&mut grouped_state);
                        spill.flush(pending_groups, job)?;
                        grouped_state_bytes = 0;
                    }
                    job.progress(input_rows, expected_rows);
                    continue;
                }
                let mut output_arrays = output_batch_indices
                    .iter()
                    .map(|index| filtered.column(*index).clone())
                    .collect::<Vec<_>>();
                for expression in &expressions {
                    let mut values = Vec::with_capacity(filtered.num_rows());
                    for row in 0..filtered.num_rows() {
                        if row % 1_024 == 0 {
                            job.check()?;
                        }
                        values.push(expression.evaluate(&filtered, row)?);
                    }
                    output_arrays.push(Arc::new(Float64Array::from(values)) as ArrayRef);
                }
                if !string_expressions.is_empty() {
                    let expression_batch = utf8_expression_batch(&filtered)?;
                    let mut string_batch_bytes = 0usize;
                    for expression in &string_expressions {
                        let mut values = Vec::with_capacity(filtered.num_rows());
                        for row in 0..filtered.num_rows() {
                            if row % 1_024 == 0 {
                                job.check()?;
                            }
                            let value = expression.expression.evaluate(
                                &expression_batch,
                                row,
                                MAX_STRING_EXPRESSION_CELL_BYTES,
                            )?;
                            if let Some(text) = &value {
                                string_batch_bytes = string_batch_bytes
                                    .checked_add(text.len())
                                    .filter(|bytes| *bytes <= MAX_STREAM_STRING_BATCH_BYTES)
                                    .ok_or_else(|| {
                                        Error::new(
                                            ErrorKind::Limit,
                                            "Streaming string expression batch exceeds the 32 MiB generated-text budget",
                                        )
                                    })?;
                            }
                            values.push(value);
                        }
                        output_arrays.push(Arc::new(StringArray::from(values)) as ArrayRef);
                    }
                }
                let projected =
                    arrow_array::RecordBatch::try_new(output_schema.clone(), output_arrays)
                        .map_err(|error| Error::input(error.to_string()))?;
                output_rows = output_rows.saturating_add(projected.num_rows() as u64);
                job.check()?;
                writer.write_batch(&projected)?;
                job.progress(input_rows, expected_rows);
            }
            if input_rows != expected_rows {
                return Err(Error::input("Parquet row count changed while reading"));
            }
            let final_metadata =
                std::fs::metadata(input).map_err(|error| Error::input(error.to_string()))?;
            if final_metadata.len() != initial_len
                || initial_modified
                    .is_some_and(|modified| final_metadata.modified().ok() != Some(modified))
            {
                return Err(Error::input(
                    "Parquet source changed while querying; retry the operation",
                ));
            }
            job.check()?;
            if grouped {
                let mut column_values = (0..output_schema.fields().len())
                    .map(|_| Vec::with_capacity(STREAM_GROUP_OUTPUT_BATCH_ROWS))
                    .collect::<Vec<_>>();
                let mut batch_rows = 0usize;
                let mut groups_emitted = 0u64;
                {
                    let mut emit_state = |state: StreamAggregateState| -> Result<()> {
                        for (index, value) in state.keys.into_iter().enumerate() {
                            column_values[index].push(value);
                        }
                        for (index, accumulator) in state.accumulators.iter().enumerate() {
                            column_values[group_source_indices.len() + index]
                                .push(accumulator.finish()?);
                        }
                        batch_rows += 1;
                        groups_emitted = groups_emitted.saturating_add(1);
                        if batch_rows == STREAM_GROUP_OUTPUT_BATCH_ROWS {
                            let arrays = std::mem::take(&mut column_values)
                                .into_iter()
                                .enumerate()
                                .map(|(index, values)| {
                                    stream_scalar_array(
                                        values,
                                        output_schema.field(index).data_type(),
                                    )
                                })
                                .collect::<Result<Vec<_>>>()?;
                            let batch =
                                arrow_array::RecordBatch::try_new(output_schema.clone(), arrays)
                                    .map_err(|error| Error::input(error.to_string()))?;
                            job.check()?;
                            writer.write_batch(&batch)?;
                            column_values = (0..output_schema.fields().len())
                                .map(|_| Vec::with_capacity(STREAM_GROUP_OUTPUT_BATCH_ROWS))
                                .collect();
                            batch_rows = 0;
                        }
                        Ok(())
                    };
                    if let Some(spill) = spill_store.as_mut() {
                        let pending_groups = std::mem::take(&mut grouped_state);
                        spill.flush(pending_groups, job)?;
                        spill.for_each_merged_group(
                            job,
                            input_rows,
                            |_, state| emit_state(state),
                            || {
                                if let Some(hook) = merge_hook.as_deref_mut() {
                                    hook()?;
                                }
                                Ok(())
                            },
                        )?;
                    } else {
                        let mut groups = grouped_state.drain().collect::<Vec<_>>();
                        groups.sort_by(|left, right| left.0.cmp(&right.0));
                        for (group_index, (_, state)) in groups.into_iter().enumerate() {
                            if group_index.is_multiple_of(1_024) {
                                job.check()?;
                            }
                            emit_state(state)?;
                        }
                    }
                }
                if batch_rows > 0 {
                    let arrays = column_values
                        .into_iter()
                        .enumerate()
                        .map(|(index, values)| {
                            stream_scalar_array(values, output_schema.field(index).data_type())
                        })
                        .collect::<Result<Vec<_>>>()?;
                    let batch = arrow_array::RecordBatch::try_new(output_schema.clone(), arrays)
                        .map_err(|error| Error::input(error.to_string()))?;
                    job.check()?;
                    writer.write_batch(&batch)?;
                }
                output_rows = groups_emitted;
            }
            output_bytes = writer.finish()?;
            Ok(())
        })?;
        job.progress(expected_rows, expected_rows);
        Ok(serde_json::json!({
            "operation":"stream-typed-query",
            "input_rows":input_rows,
            "output_rows":output_rows,
            "output_bytes":output_bytes,
            "projected_columns":output_column_names,
            "expressions":expressions.iter().map(|expression| expression.source.clone()).collect::<Vec<_>>(),
            "string_expressions":string_expressions.iter().map(|expression| expression.source.clone()).collect::<Vec<_>>(),
            "predicate_columns":predicates.iter().map(|predicate| predicate.column.name.clone()).collect::<Vec<_>>(),
            "filter_logic": match filter_logic {
                StreamFilterLogic::All => "all",
                StreamFilterLogic::Any => "any",
            },
            "aggregations": aggregate_plans.len(),
            "group_spill_runs": spill_store.as_ref().map_or(0, |spill| spill.runs),
            "group_spill_serialized_bytes": spill_store.as_ref().map_or(0, |spill| spill.bytes_written),
            "group_memory_budget_bytes": request.memory_budget_bytes,
            "group_temporary_storage_budget_bytes": request.temporary_storage_budget_bytes,
            "memory_bound": if grouped {
                "one projected Parquet record batch (8,192 rows, at most 512 MiB declared decoded columns), a conservative configurable per-run aggregate-state estimate, an 8 MiB SQLite page cache for spill runs, and 8,192-row output batches; application-managed temporary limits are not OS-enforced memory or disk quotas"
            } else {
                "one projected Parquet record batch (8,192 rows); 512 MiB projected decoded-column budget"
            }
        }))
    }

    /// Compose a disk-backed join with the bounded typed batch query without
    /// materializing either source in memory. The join result is a private
    /// Parquet stage, then the streaming query applies projection, filters,
    /// expressions, or grouped aggregation into the final output. The private
    /// intermediate is removed on success, cancellation, and failure.
    pub(crate) fn stream_typed_join_pipeline_to_output(
        input: &Path,
        output: &Path,
        output_delimiter: u8,
        parameter: &str,
        job: &Job,
    ) -> Result<serde_json::Value> {
        const MAX_PARAMETER_BYTES: usize = 64 * 1024;
        if parameter.len() > MAX_PARAMETER_BYTES {
            return Err(Error::new(
                ErrorKind::Limit,
                "Typed join pipeline settings exceed 64 KiB",
            ));
        }
        if output.exists() {
            return Err(Error::input(format!(
                "Output already exists and will not be overwritten: {}",
                output.display()
            )));
        }
        if !matches!(output_delimiter, b',' | b'\t')
            || !matches!(
                output
                    .extension()
                    .and_then(|extension| extension.to_str())
                    .map(str::to_ascii_lowercase)
                    .as_deref(),
                Some("parquet" | "csv" | "tsv")
            )
        {
            return Err(Error::input(
                "Typed join pipeline output must be Parquet, CSV or TSV",
            ));
        }
        let request: StreamTypedJoinPipelineRequest = serde_json::from_str(parameter)?;
        if !request.join.is_object() || !request.query.is_object() {
            return Err(Error::input(
                "Typed join pipeline requires join and query JSON objects",
            ));
        }
        let join_parameter = serde_json::to_string(&request.join)?;
        let query_parameter = serde_json::to_string(&request.query)?;
        let temporary = tempfile::tempdir().map_err(|error| {
            Error::input(format!(
                "Could not create private pipeline workspace: {error}"
            ))
        })?;
        let joined_path = temporary.path().join("joined.parquet");
        let join_report =
            Self::stream_typed_join_to_output(input, &joined_path, &join_parameter, job)?;
        job.check()?;
        let joined_bytes = std::fs::metadata(&joined_path)
            .map_err(|error| Error::input(format!("Could not inspect join stage: {error}")))?
            .len();
        let query_report = Self::stream_typed_query_to_output(
            &joined_path,
            output,
            output_delimiter,
            &query_parameter,
            job,
        )?;
        Ok(serde_json::json!({
            "operation":"stream-typed-join-pipeline",
            "join":join_report,
            "query":query_report,
            "intermediate_bytes":joined_bytes,
            "pipeline":"disk-backed join to private typed Parquet stage, followed by bounded streaming query output",
            "scratch_note":"The join stage is removed automatically. Join and query retain their own configured temporary-storage and output limits; total scratch usage is their sum plus the intermediate Parquet file. These application limits are not OS-enforced quotas."
        }))
    }

    /// Run a disk-backed typed join over Arrow/Parquet record batches. The
    /// selected build side is indexed in a bounded private SQLite database;
    /// only one input batch, one output batch and the SQLite page cache are
    /// retained at a time. CSV/TSV inputs are staged through the existing
    /// typed Parquet importer.
    pub(crate) fn stream_typed_join_to_output(
        input: &Path,
        output: &Path,
        parameter: &str,
        job: &Job,
    ) -> Result<serde_json::Value> {
        const MAX_PARAMETER_BYTES: usize = 32 * 1024;
        const MAX_OUTPUT_ROW_LIMIT: u64 = 10_000_000;
        if parameter.len() > MAX_PARAMETER_BYTES {
            return Err(Error::new(
                ErrorKind::Limit,
                "Typed join settings exceed 32 KiB",
            ));
        }
        let request: StreamTypedJoinRequest = serde_json::from_str(parameter)?;
        if request.left_keys.is_empty()
            || request.left_keys.len() > 8
            || request.left_keys.len() != request.right_keys.len()
            || request.output_row_limit == 0
            || request.output_row_limit > MAX_OUTPUT_ROW_LIMIT
        {
            return Err(Error::input(
                "Typed joins require one to eight matching key columns and an output row limit from 1 to 10 million",
            ));
        }
        if !(MIN_STREAM_JOIN_MEMORY_BYTES..=MAX_STREAM_JOIN_MEMORY_BYTES)
            .contains(&request.memory_budget_bytes)
        {
            return Err(Error::input(format!(
                "Typed join memory budget must be between {MIN_STREAM_JOIN_MEMORY_BYTES} and {MAX_STREAM_JOIN_MEMORY_BYTES} bytes"
            )));
        }
        if !(MIN_STREAM_JOIN_TEMP_BYTES..=MAX_STREAM_JOIN_TEMP_BYTES)
            .contains(&request.temporary_storage_budget_bytes)
        {
            return Err(Error::input(format!(
                "Typed join temporary-storage budget must be between {MIN_STREAM_JOIN_TEMP_BYTES} and {MAX_STREAM_JOIN_TEMP_BYTES} bytes"
            )));
        }
        let output_kind = output
            .extension()
            .and_then(|extension| extension.to_str())
            .map(str::to_ascii_lowercase);
        if !matches!(output_kind.as_deref(), Some("parquet" | "csv" | "tsv")) {
            return Err(Error::input(
                "Typed streaming join output must be Parquet, CSV or TSV",
            ));
        }
        let right_input = if request.right_path.is_absolute() {
            request.right_path.clone()
        } else {
            input
                .parent()
                .unwrap_or_else(|| Path::new("."))
                .join(&request.right_path)
        };
        let left_guard = stream_join_source_guard(input)?;
        let right_guard = stream_join_source_guard(&right_input)?;
        job.check()?;

        let temporary = tempfile::tempdir().map_err(|error| {
            Error::input(format!(
                "Could not create private typed join workspace: {error}"
            ))
        })?;
        let left_schema = request.left_schema.as_ref();
        let right_schema = request.right_schema.as_ref();
        let left_staged = temporary.path().join("left-staged.parquet");
        let right_staged = temporary.path().join("right-staged.parquet");
        let left_path = stream_join_stage_input(
            input,
            left_schema,
            &left_staged,
            request.temporary_storage_budget_bytes,
            job,
        )?;
        let staged_left_bytes = if left_path.starts_with(temporary.path()) {
            std::fs::metadata(&left_path)
                .map_err(|error| {
                    Error::input(format!("Could not inspect typed join stage: {error}"))
                })?
                .len()
        } else {
            0
        };
        let right_stage_budget = request
            .temporary_storage_budget_bytes
            .checked_sub(staged_left_bytes)
            .ok_or_else(|| Error::new(ErrorKind::Limit, "Typed join staging budget overflowed"))?;
        let right_path = stream_join_stage_input(
            &right_input,
            right_schema,
            &right_staged,
            right_stage_budget,
            job,
        )?;
        let left = inspect_stream_join_source(&left_path)?;
        let right = inspect_stream_join_source(&right_path)?;

        let resolve_keys = |schema: &Schema, names: &[String]| -> Result<Vec<usize>> {
            let mut seen = std::collections::HashSet::new();
            names
                .iter()
                .map(|name| {
                    if !seen.insert(name.as_str()) {
                        return Err(Error::input("Join key columns may not be repeated"));
                    }
                    schema
                        .index_of(name)
                        .map_err(|_| Error::input(format!("Unknown typed join key: {name:?}")))
                })
                .collect()
        };
        let left_key_indices = resolve_keys(&left.schema, &request.left_keys)?;
        let right_key_indices = resolve_keys(&right.schema, &request.right_keys)?;
        for (left_index, right_index) in left_key_indices.iter().zip(&right_key_indices) {
            let left_type = left.schema.field(*left_index).data_type();
            let right_type = right.schema.field(*right_index).data_type();
            if !stream_join_key_type_compatible(left_type, right_type) {
                return Err(Error::input(format!(
                    "Typed join keys {:?} and {:?} have incompatible types {:?} and {:?}",
                    left.schema.field(*left_index).name(),
                    right.schema.field(*right_index).name(),
                    left_type,
                    right_type
                )));
            }
        }
        let (output_schema, right_output_indices) =
            stream_join_output_schema(&left, &right, &right_key_indices, &request.kind)?;
        let left_is_probe = !matches!(request.kind, StreamJoinKind::Right);
        let (build, build_keys, probe, probe_keys) = if left_is_probe {
            (&right, &right_key_indices, &left, &left_key_indices)
        } else {
            (&left, &left_key_indices, &right, &right_key_indices)
        };
        let mut staged_bytes = 0u64;
        for path in [&left_path, &right_path] {
            if path.starts_with(temporary.path()) {
                staged_bytes = staged_bytes
                    .checked_add(
                        std::fs::metadata(path)
                            .map_err(|error| Error::input(error.to_string()))?
                            .len(),
                    )
                    .ok_or_else(|| {
                        Error::new(ErrorKind::Limit, "Typed join workspace size overflowed")
                    })?;
            }
        }
        let database_budget = request
            .temporary_storage_budget_bytes
            .checked_sub(staged_bytes)
            .filter(|bytes| *bytes >= MIN_STREAM_JOIN_DATABASE_BYTES)
            .ok_or_else(|| {
                Error::new(
                    ErrorKind::Limit,
                    "Typed join staging consumed its configured temporary-storage budget",
                )
            })?;
        let mut spool =
            DiskTypedJoin::new(temporary, database_budget, request.memory_budget_bytes)?;
        let input_rows = left.rows.saturating_add(right.rows);
        spool.insert_source(build, build_keys, job, 0, input_rows)?;

        let probe_builder =
            ParquetRecordBatchReaderBuilder::try_new(File::open(&probe.path).map_err(|error| {
                Error::input(format!("Could not open typed join probe: {error}"))
            })?)
            .map_err(|error| Error::input(format!("Could not read typed join probe: {error}")))?;
        let mut probe_reader = probe_builder
            .with_batch_size(stream_join_batch_size(probe, request.memory_budget_bytes))
            .build()
            .map_err(|error| Error::input(format!("Could not decode typed join probe: {error}")))?;
        let mut output_metrics = None;
        write_new(output, |file| {
            let limited = OutputLimitWriter {
                file,
                bytes_written: 0,
                max_bytes: MAX_STREAM_TYPED_OUTPUT_BYTES,
                exceeded: false,
            };
            let sink = match output_kind.as_deref() {
                Some("parquet") => StreamingQuerySink::Parquet(
                    ArrowWriter::try_new(limited, output_schema.clone(), None)
                        .map_err(|error| Error::input(error.to_string()))?,
                ),
                Some("csv" | "tsv") => {
                    let mut writer = csv::WriterBuilder::new()
                        .delimiter(if output_kind.as_deref() == Some("tsv") {
                            b'\t'
                        } else {
                            b','
                        })
                        .from_writer(limited);
                    let headers = output_schema
                        .fields()
                        .iter()
                        .map(|field| safe_text(field.name()))
                        .collect::<Vec<_>>();
                    writer.write_record(headers).map_err(|error| {
                        Error::input(format!("Could not write typed join headers: {error}"))
                    })?;
                    StreamingQuerySink::Delimited(writer)
                }
                _ => unreachable!("validated typed join output kind"),
            };
            let mut output_sink = StreamJoinBatchSink {
                sink,
                schema: output_schema.clone(),
                pending: (0..output_schema.fields().len())
                    .map(|_| Vec::with_capacity(STREAM_JOIN_BATCH_ROWS))
                    .collect(),
                pending_rows: 0,
                pending_bytes: 0,
                output_rows: 0,
                output_row_limit: request.output_row_limit,
                memory_budget_bytes: request.memory_budget_bytes,
                join_key_pairs: left_key_indices
                    .iter()
                    .copied()
                    .zip(right_key_indices.iter().copied())
                    .collect(),
            };
            let mut probe_rows = 0u64;
            for batch in &mut probe_reader {
                job.check()?;
                let batch = batch.map_err(|error| Error::input(error.to_string()))?;
                let decoded_bytes = batch
                    .columns()
                    .iter()
                    .map(|array| array.get_array_memory_size())
                    .sum::<usize>();
                if decoded_bytes > request.memory_budget_bytes / 3 {
                    return Err(Error::new(
                        ErrorKind::Limit,
                        "One decoded join probe batch exceeds one third of the configured application memory budget",
                    ));
                }
                for row in 0..batch.num_rows() {
                    if row % 128 == 0 {
                        job.check()?;
                    }
                    let values = batch
                        .columns()
                        .iter()
                        .map(|column| parquet_scalar_at(column, row))
                        .collect::<Result<Vec<_>>>()?;
                    let key_values = probe_keys
                        .iter()
                        .map(|index| {
                            values.get(*index).cloned().ok_or_else(|| {
                                Error::input("Typed join probe key index is outside its row")
                            })
                        })
                        .collect::<Result<Vec<_>>>()?;
                    let key = if key_values.iter().any(|value| matches!(value, Scalar::Null)) {
                        None
                    } else {
                        Some(stream_group_key(&key_values)?)
                    };
                    let matched = if let Some(key) = key {
                        spool.for_each_match(&key, job, |_, build_values| {
                            if left_is_probe {
                                output_sink.push_pair(
                                    Some(&values),
                                    Some(&build_values),
                                    &right_output_indices,
                                    job,
                                )
                            } else {
                                output_sink.push_pair(
                                    Some(&build_values),
                                    Some(&values),
                                    &right_output_indices,
                                    job,
                                )
                            }
                        })?
                    } else {
                        0
                    };
                    if matched == 0 {
                        match (&request.kind, left_is_probe) {
                            (StreamJoinKind::Left | StreamJoinKind::Full, true) => {
                                output_sink.push_pair(
                                    Some(&values),
                                    None,
                                    &right_output_indices,
                                    job,
                                )?;
                            }
                            (StreamJoinKind::Right, false) => {
                                output_sink.push_pair(
                                    None,
                                    Some(&values),
                                    &right_output_indices,
                                    job,
                                )?;
                            }
                            _ => {}
                        }
                    }
                    probe_rows = probe_rows.saturating_add(1);
                }
                job.progress(build.rows.saturating_add(probe_rows), input_rows.max(1));
            }
            if probe_rows != probe.rows {
                return Err(Error::input("Typed join probe row count changed"));
            }
            if matches!(request.kind, StreamJoinKind::Full) {
                spool.for_each_unmatched(job, |build_values| {
                    output_sink.push_pair(None, Some(&build_values), &right_output_indices, job)
                })?;
            }
            verify_stream_join_source_guard(input, left_guard)?;
            verify_stream_join_source_guard(&right_input, right_guard)?;
            job.check()?;
            let combined_temporary_bytes = staged_bytes.saturating_add(spool.peak_database_bytes);
            if combined_temporary_bytes > request.temporary_storage_budget_bytes {
                return Err(Error::new(
                    ErrorKind::Limit,
                    "Typed join exceeded its combined temporary-storage budget",
                ));
            }
            output_metrics = Some(output_sink.finish(job)?);
            Ok(())
        })?;
        let (output_rows, output_bytes) = output_metrics
            .ok_or_else(|| Error::input("Typed join did not finalize its output metrics"))?;
        let temporary_bytes = staged_bytes.saturating_add(spool.peak_database_bytes);
        job.progress(input_rows, input_rows);
        Ok(serde_json::json!({
            "operation":"stream-typed-join",
            "join_kind":match request.kind {
                StreamJoinKind::Inner => "inner",
                StreamJoinKind::Left => "left",
                StreamJoinKind::Right => "right",
                StreamJoinKind::Full => "full",
            },
            "left_rows":left.rows,
            "right_rows":right.rows,
            "build_rows":spool.stored_rows,
            "output_rows":output_rows,
            "output_bytes":output_bytes,
            "left_keys":request.left_keys,
            "right_keys":request.right_keys,
            "temporary_database_peak_bytes":spool.peak_database_bytes,
            "staged_input_bytes":staged_bytes,
            "combined_temporary_peak_bytes":temporary_bytes,
            "temporary_storage_budget_bytes":request.temporary_storage_budget_bytes,
            "memory_budget_bytes":request.memory_budget_bytes,
            "output_row_limit":request.output_row_limit,
            "ordering":"probe-side input order; build-side duplicates retain build input order; full-join unmatched build rows follow probe rows",
            "null_keys":"any key tuple containing null does not match; outer joins preserve it as unmatched",
            "memory_bound":"one decoded Parquet batch per active side (at most one third of the configured application budget), an output batch (at most one third), and a bounded SQLite cache; configured limits are application budgets, not OS-enforced quotas",
            "source_unchanged":true,
            "temporary_files_cleaned":true
        }))
    }

    /// Stream a CSV/TSV source through typed batch conversion, then execute the
    /// same projected record-batch query and stream a Parquet/CSV/TSV result.
    /// The typed Parquet stage is disk-backed and temporary, so input size does
    /// not imply full-table memory materialization.
    pub(crate) fn stream_delimited_query_to_output(
        input: &Path,
        input_delimiter: u8,
        output: &Path,
        output_delimiter: u8,
        parameter: &str,
        job: &Job,
    ) -> Result<serde_json::Value> {
        if parameter.len() > MAX_WORKSPACE_QUERY_BYTES {
            return Err(Error::new(
                ErrorKind::Limit,
                "Streaming query settings exceed 16 KiB",
            ));
        }
        let mut query: serde_json::Value = serde_json::from_str(parameter)?;
        let schema = query
            .as_object_mut()
            .and_then(|object| object.remove("schema"));
        let schema_json = match schema {
            Some(value) => serde_json::to_string(&value)?,
            None => String::new(),
        };
        SchemaRequest::from_json(&schema_json)?;
        let query_json = serde_json::to_string(&query)?;
        let temporary = tempfile::tempdir()?;
        let intermediate = temporary.path().join("typed-query.parquet");
        let import = Self::stream_import_delimited_to_parquet(
            input,
            input_delimiter,
            &intermediate,
            &schema_json,
            job,
        )?;
        let mut report = Self::stream_typed_query_to_output(
            &intermediate,
            output,
            output_delimiter,
            &query_json,
            job,
        )?;
        if let Some(object) = report.as_object_mut() {
            object.insert("source_format".into(), serde_json::json!("csv/tsv"));
            object.insert("typed_stage_rows".into(), import["rows"].clone());
            object.insert("temporary_parquet_stage".into(), serde_json::json!(true));
        }
        Ok(report)
    }

    /// Infer a complete delimited schema, then convert rows to typed Arrow batches
    /// and write Parquet without retaining the full table. The two passes compare
    /// a bounded row fingerprint as well as file metadata before accepting output.
    pub(crate) fn stream_import_delimited_to_parquet(
        input: &Path,
        delimiter: u8,
        output: &Path,
        schema_json: &str,
        job: &Job,
    ) -> Result<serde_json::Value> {
        Self::stream_import_delimited_to_parquet_with_limit(
            input,
            delimiter,
            output,
            schema_json,
            MAX_STREAM_TYPED_OUTPUT_BYTES,
            job,
        )
    }

    fn stream_import_delimited_to_parquet_with_limit(
        input: &Path,
        delimiter: u8,
        output: &Path,
        schema_json: &str,
        max_output_bytes: u64,
        job: &Job,
    ) -> Result<serde_json::Value> {
        if max_output_bytes == 0 || max_output_bytes > MAX_STREAM_TYPED_OUTPUT_BYTES {
            return Err(Error::new(
                ErrorKind::Limit,
                "Typed Parquet output budget must be between 1 byte and 512 MiB",
            ));
        }
        let request = SchemaRequest::from_json(schema_json)?;
        let mut source = File::open(input)
            .map_err(|error| Error::input(format!("Could not open table source: {error}")))?;
        let initial = source
            .metadata()
            .map_err(|error| Error::input(format!("Could not inspect table source: {error}")))?;
        if !initial.is_file() {
            return Err(Error::input("Table source must be a regular file"));
        }
        if initial.len() > MAX_WORKSPACE_STREAM_BYTES {
            return Err(Error::new(
                ErrorKind::Limit,
                "Streaming typed import is limited to 256 MiB of CSV/TSV input",
            ));
        }
        let initial_len = initial.len();
        let initial_modified = initial.modified().ok();
        job.check()?;

        let (headers, kinds, metadata, datetime_awareness, source_rows, fingerprint) = {
            let mut reader = csv::ReaderBuilder::new()
                .delimiter(delimiter)
                .from_reader(BoundedReader::new(&mut source, MAX_WORKSPACE_STREAM_BYTES));
            let headers = reader
                .headers()
                .map_err(|error| Error::input(error.to_string()))?
                .iter()
                .map(str::to_owned)
                .collect::<Vec<_>>();
            validate_schema_request(&headers, &request)?;
            if headers
                .iter()
                .try_fold(0usize, |total, header| total.checked_add(header.len()))
                .is_none_or(|bytes| bytes > 64 * 1024)
            {
                return Err(Error::new(
                    ErrorKind::Limit,
                    "CSV/TSV import headers are limited to 64 KiB",
                ));
            }
            let mut inference = vec![TypeInference::default(); headers.len()];
            // 0 = unseen, 1 = naive, 2 = offset-aware, 3 = mixed.
            let mut datetime_awareness = vec![0u8; headers.len()];
            let mut rows = 0u64;
            let mut fingerprint = std::collections::hash_map::DefaultHasher::new();
            for record in reader.records() {
                job.check()?;
                let record = record.map_err(|error| Error::input(error.to_string()))?;
                if record.len() != headers.len() {
                    return Err(Error::input("Cell limit or inconsistent row width"));
                }
                if record
                    .iter()
                    .try_fold(0usize, |total, cell| total.checked_add(cell.len()))
                    .is_none_or(|bytes| bytes > MAX_WORKSPACE_RECORD_BYTES)
                {
                    return Err(Error::new(
                        ErrorKind::Limit,
                        "CSV/TSV import records are limited to 8 MiB",
                    ));
                }
                rows = rows
                    .checked_add(1)
                    .filter(|rows| *rows <= MAX_STREAM_EXPORT_ROWS)
                    .ok_or_else(|| {
                        Error::new(
                            ErrorKind::Limit,
                            "Streaming typed import is limited to 2 million rows",
                        )
                    })?;
                for index in 0..headers.len() {
                    let cell = &record[index];
                    inference[index].observe(cell);
                    if let Some(datetime) = parse_datetime(cell) {
                        let awareness = if datetime.offset_minutes.is_some() {
                            2
                        } else {
                            1
                        };
                        datetime_awareness[index] = match datetime_awareness[index] {
                            0 => awareness,
                            previous if previous == awareness || previous == 3 => previous,
                            _ => 3,
                        }
                    }
                    cell.hash(&mut fingerprint);
                }
                if rows.is_multiple_of(1_024) {
                    job.progress(rows, 0);
                }
            }
            let kinds = headers
                .iter()
                .zip(inference)
                .map(|(name, state)| {
                    request
                        .overrides
                        .get(name)
                        .copied()
                        .unwrap_or_else(|| state.finish())
                })
                .collect::<Vec<_>>();
            for (index, kind) in kinds.iter().enumerate() {
                if *kind == ColumnType::DateTime && datetime_awareness[index] == 3 {
                    return Err(Error::input(format!(
                        "Datetime column {:?} mixes timezone-aware and timezone-naive values",
                        headers[index]
                    )));
                }
            }
            (
                headers,
                kinds,
                request.metadata,
                datetime_awareness,
                rows,
                fingerprint.finish(),
            )
        };
        let mut fields = Vec::with_capacity(headers.len());
        for (index, name) in headers.iter().enumerate() {
            job.check()?;
            let mut template = Column {
                name: name.clone(),
                kind: kinds[index],
                values: Vec::new(),
                raw_text: Vec::new(),
                categories: Vec::new(),
                metadata: metadata.get(name).cloned().unwrap_or_default(),
            };
            if kinds[index] == ColumnType::DateTime && datetime_awareness[index] == 2 {
                template.values.push(Scalar::DateTime(DateTime {
                    date: Date {
                        year: 1970,
                        month: 1,
                        day: 1,
                    },
                    time: Time {
                        seconds: 0,
                        nanoseconds: 0,
                    },
                    offset_minutes: Some(0),
                }));
            }
            let (data_type, _, mut field_metadata) = arrow_column(&template)?;
            field_metadata.insert(
                "localwright.logical_type".into(),
                format!("{:?}", kinds[index]).to_ascii_lowercase(),
            );
            if let Some(label) = &template.metadata.label {
                field_metadata.insert("localwright.label".into(), label.clone());
            }
            if let Some(unit) = &template.metadata.unit {
                field_metadata.insert("localwright.unit".into(), unit.clone());
            }
            fields.push(Field::new(name, data_type, true).with_metadata(field_metadata));
        }
        let schema = Arc::new(Schema::new(fields));
        source
            .seek(SeekFrom::Start(0))
            .map_err(|error| Error::input(format!("Could not rewind table source: {error}")))?;
        let after_inference = source
            .metadata()
            .map_err(|error| Error::input(format!("Could not inspect table source: {error}")))?;
        if after_inference.len() != initial_len
            || initial_modified
                .is_some_and(|modified| after_inference.modified().ok() != Some(modified))
        {
            return Err(Error::input(
                "Table source changed during typed schema inference; retry the import",
            ));
        }

        let mut scanned_rows = 0u64;
        let mut second_fingerprint = std::collections::hash_map::DefaultHasher::new();
        let mut batch = Vec::<csv::StringRecord>::new();
        let mut batch_bytes = 0usize;
        let mut output_bytes = 0u64;
        write_new(output, |file| {
            let mut writer = ArrowWriter::try_new(
                OutputLimitWriter {
                    file,
                    bytes_written: 0,
                    max_bytes: max_output_bytes,
                    exceeded: false,
                },
                schema.clone(),
                None,
            )
            .map_err(|error| Error::input(error.to_string()))?;
            let mut reader = csv::ReaderBuilder::new()
                .delimiter(delimiter)
                .from_reader(BoundedReader::new(&mut source, MAX_WORKSPACE_STREAM_BYTES));
            let second_headers = reader
                .headers()
                .map_err(|error| Error::input(error.to_string()))?
                .iter()
                .map(str::to_owned)
                .collect::<Vec<_>>();
            if second_headers != headers {
                return Err(Error::input(
                    "Table headers changed between typed import passes; retry the operation",
                ));
            }
            for record in reader.records() {
                job.check()?;
                let record = record.map_err(|error| Error::input(error.to_string()))?;
                if record.len() != headers.len() {
                    return Err(Error::input("Cell limit or inconsistent row width"));
                }
                let record_bytes = record.iter().map(str::len).sum::<usize>();
                if record_bytes > MAX_WORKSPACE_RECORD_BYTES {
                    return Err(Error::new(
                        ErrorKind::Limit,
                        "CSV/TSV import records are limited to 8 MiB",
                    ));
                }
                if !batch.is_empty()
                    && (batch.len() >= 8_192
                        || batch_bytes.saturating_add(record_bytes) > MAX_STREAM_TYPED_BATCH_BYTES)
                {
                    write_typed_parquet_batch(
                        &mut writer,
                        &batch,
                        &headers,
                        &kinds,
                        &metadata,
                        &schema,
                        job,
                    )?;
                    batch.clear();
                    batch_bytes = 0;
                    job.progress(scanned_rows, source_rows);
                }
                scanned_rows = scanned_rows
                    .checked_add(1)
                    .filter(|rows| *rows <= MAX_STREAM_EXPORT_ROWS)
                    .ok_or_else(|| {
                        Error::new(
                            ErrorKind::Limit,
                            "Streaming typed import is limited to 2 million rows",
                        )
                    })?;
                for cell in record.iter() {
                    cell.hash(&mut second_fingerprint);
                }
                batch_bytes = batch_bytes.saturating_add(record_bytes);
                batch.push(record);
            }
            if !batch.is_empty() {
                write_typed_parquet_batch(
                    &mut writer,
                    &batch,
                    &headers,
                    &kinds,
                    &metadata,
                    &schema,
                    job,
                )?;
            }
            if scanned_rows != source_rows || second_fingerprint.finish() != fingerprint {
                return Err(Error::input(
                    "Table contents changed between typed import passes; retry the operation",
                ));
            }
            let final_metadata = source.metadata().map_err(|error| {
                Error::input(format!("Could not inspect table source: {error}"))
            })?;
            let path_metadata = std::fs::metadata(input)
                .map_err(|error| Error::input(format!("Could not recheck table path: {error}")))?;
            if final_metadata.len() != initial_len
                || path_metadata.len() != initial_len
                || initial_modified.is_some_and(|modified| {
                    final_metadata.modified().ok() != Some(modified)
                        || path_metadata.modified().ok() != Some(modified)
                })
            {
                return Err(Error::input(
                    "Table source changed during typed import; retry the operation",
                ));
            }
            job.check()?;
            if let Err(error) = writer.finish() {
                if writer.inner().exceeded {
                    return Err(Error::new(
                        ErrorKind::Limit,
                        format!("Typed Parquet output exceeds its {max_output_bytes}-byte limit"),
                    ));
                }
                return Err(Error::input(error.to_string()));
            }
            if writer.inner().exceeded {
                return Err(Error::new(
                    ErrorKind::Limit,
                    format!("Typed Parquet output exceeds its {max_output_bytes}-byte limit"),
                ));
            }
            output_bytes = writer.inner().bytes_written;
            Ok(())
        })?;
        job.progress(source_rows, source_rows);
        Ok(serde_json::json!({
            "operation": "stream-import-parquet",
            "rows": scanned_rows,
            "columns": headers.len(),
            "output_bytes": output_bytes,
            "batch_row_limit": 8_192,
            "batch_text_bytes": MAX_STREAM_TYPED_BATCH_BYTES,
            "schema": headers.into_iter().zip(kinds).map(|(name, kind)| (name, format!("{:?}", kind).to_ascii_lowercase())).collect::<BTreeMap<_, _>>(),
        }))
    }

    /// Summarize one numeric CSV/TSV column in two bounded passes. The first
    /// pass infers its type; the second computes Welford statistics without
    /// retaining rows.
    pub(crate) fn stream_numeric_summary_delimited_path(
        path: &Path,
        delimiter: u8,
        column_name: &str,
        job: &Job,
    ) -> Result<serde_json::Value> {
        if column_name.trim().is_empty() || column_name.chars().count() > MAX_METADATA_CHARS {
            return Err(Error::input(
                "Choose a column name of at most 256 characters",
            ));
        }
        let mut source = File::open(path)
            .map_err(|error| Error::input(format!("Could not open table source: {error}")))?;
        let initial_metadata = source
            .metadata()
            .map_err(|error| Error::input(format!("Could not inspect table source: {error}")))?;
        if !initial_metadata.is_file() {
            return Err(Error::input("Table source must be a regular file"));
        }
        if initial_metadata.len() > MAX_WORKSPACE_STREAM_BYTES {
            return Err(Error::new(
                ErrorKind::Limit,
                "Streaming numeric summaries are limited to 256 MiB of CSV/TSV input",
            ));
        }
        let initial_len = initial_metadata.len();
        let initial_modified = initial_metadata.modified().ok();
        job.check()?;

        let (headers, value_index, kind, source_rows, source_fingerprint) = {
            let mut reader = csv::ReaderBuilder::new()
                .delimiter(delimiter)
                .from_reader(BoundedReader::new(&mut source, MAX_WORKSPACE_STREAM_BYTES));
            let headers = reader
                .headers()
                .map_err(|error| Error::input(error.to_string()))?
                .iter()
                .map(str::to_owned)
                .collect::<Vec<_>>();
            validate_headers(&headers)?;
            if headers
                .iter()
                .try_fold(0usize, |total, header| total.checked_add(header.len()))
                .is_none_or(|bytes| bytes > 64 * 1024)
            {
                return Err(Error::new(
                    ErrorKind::Limit,
                    "CSV/TSV summary headers are limited to 64 KiB",
                ));
            }
            let value_index = headers
                .iter()
                .position(|header| header == column_name)
                .ok_or_else(|| Error::input(format!("Unknown numeric column: {column_name:?}")))?;
            let mut inference = TypeInference::default();
            let mut rows = 0u64;
            let mut fingerprint = std::collections::hash_map::DefaultHasher::new();
            for record in reader.records() {
                job.check()?;
                let record = record.map_err(|error| Error::input(error.to_string()))?;
                if record.len() != headers.len() {
                    return Err(Error::input("Cell limit or inconsistent row width"));
                }
                if record
                    .iter()
                    .try_fold(0usize, |total, cell| total.checked_add(cell.len()))
                    .is_none_or(|bytes| bytes > MAX_WORKSPACE_RECORD_BYTES)
                {
                    return Err(Error::new(
                        ErrorKind::Limit,
                        "CSV/TSV summary records are limited to 8 MiB",
                    ));
                }
                rows = rows
                    .checked_add(1)
                    .filter(|rows| *rows <= MAX_STREAM_EXPORT_ROWS)
                    .ok_or_else(|| {
                        Error::new(
                            ErrorKind::Limit,
                            "Streaming numeric summaries are limited to 2 million rows",
                        )
                    })?;
                inference.observe(&record[value_index]);
                for cell in record.iter() {
                    cell.hash(&mut fingerprint);
                }
                if rows.is_multiple_of(1_024) {
                    job.progress(rows, 0);
                }
            }
            (
                headers,
                value_index,
                inference.finish(),
                rows,
                fingerprint.finish(),
            )
        };
        if !matches!(
            kind,
            ColumnType::Null | ColumnType::Int64 | ColumnType::UInt64 | ColumnType::Float64
        ) {
            return Err(Error::input(format!(
                "Summary column {column_name:?} must infer as a numeric type"
            )));
        }
        source
            .seek(SeekFrom::Start(0))
            .map_err(|error| Error::input(format!("Could not rewind table source: {error}")))?;
        let after_inference = source
            .metadata()
            .map_err(|error| Error::input(format!("Could not inspect table source: {error}")))?;
        if after_inference.len() != initial_len
            || initial_modified
                .is_some_and(|modified| after_inference.modified().ok() != Some(modified))
        {
            return Err(Error::input(
                "Table source changed during numeric schema inference; retry the summary",
            ));
        }

        let column = Column {
            name: column_name.to_owned(),
            kind,
            values: Vec::new(),
            raw_text: Vec::new(),
            categories: Vec::new(),
            metadata: ColumnMetadata::default(),
        };
        let mut categories = Vec::new();
        let mut category_ids = HashMap::new();
        let mut observations = 0u64;
        let mut missing = 0u64;
        let mut mean = 0.0f64;
        let mut m2 = 0.0f64;
        let mut minimum = f64::INFINITY;
        let mut maximum = f64::NEG_INFINITY;
        let mut second_fingerprint = std::collections::hash_map::DefaultHasher::new();
        job.progress(0, source_rows);
        {
            let mut reader = csv::ReaderBuilder::new()
                .delimiter(delimiter)
                .from_reader(BoundedReader::new(&mut source, MAX_WORKSPACE_STREAM_BYTES));
            let second_headers = reader
                .headers()
                .map_err(|error| Error::input(error.to_string()))?
                .iter()
                .map(str::to_owned)
                .collect::<Vec<_>>();
            if second_headers != headers {
                return Err(Error::input(
                    "Table headers changed between numeric summary passes; retry the summary",
                ));
            }
            for (row_index, record) in reader.records().enumerate() {
                job.check()?;
                let record = record.map_err(|error| Error::input(error.to_string()))?;
                if record.len() != headers.len() {
                    return Err(Error::input("Cell limit or inconsistent row width"));
                }
                if record
                    .iter()
                    .try_fold(0usize, |total, cell| total.checked_add(cell.len()))
                    .is_none_or(|bytes| bytes > MAX_WORKSPACE_RECORD_BYTES)
                {
                    return Err(Error::new(
                        ErrorKind::Limit,
                        "CSV/TSV summary records are limited to 8 MiB",
                    ));
                }
                for cell in record.iter() {
                    cell.hash(&mut second_fingerprint);
                }
                let value = convert_cell(
                    column_name,
                    kind,
                    &record[value_index],
                    &mut categories,
                    &mut category_ids,
                )
                .map_err(|error| {
                    Error::input(format!(
                        "Row {}, column {column_name:?}: {error}",
                        row_index + 2
                    ))
                })?;
                let Some(value) = scalar_to_f64(&column, &value)? else {
                    missing = missing.checked_add(1).ok_or_else(|| {
                        Error::new(ErrorKind::Limit, "Missing-value count overflow")
                    })?;
                    continue;
                };
                observations = observations.checked_add(1).ok_or_else(|| {
                    Error::new(ErrorKind::Limit, "Numeric observation count overflow")
                })?;
                let delta = value - mean;
                mean += delta / observations as f64;
                m2 += delta * (value - mean);
                minimum = minimum.min(value);
                maximum = maximum.max(value);
                if !mean.is_finite() || !m2.is_finite() {
                    return Err(Error::input("Numerical overflow in streaming summary"));
                }
                if (row_index + 1).is_multiple_of(1_024) {
                    job.progress(row_index as u64 + 1, source_rows);
                }
            }
        }
        if source_rows != observations + missing
            || second_fingerprint.finish() != source_fingerprint
        {
            return Err(Error::input(
                "Table contents changed between numeric summary passes; retry the summary",
            ));
        }
        let final_metadata = source
            .metadata()
            .map_err(|error| Error::input(format!("Could not inspect table source: {error}")))?;
        if final_metadata.len() != initial_len
            || initial_modified
                .is_some_and(|modified| final_metadata.modified().ok() != Some(modified))
        {
            return Err(Error::input(
                "Table source changed during numeric summary; retry the operation",
            ));
        }
        if observations == 0 {
            return Err(Error::input("No finite numeric observations"));
        }
        let sample_variance = (observations > 1).then(|| (m2 / (observations - 1) as f64).max(0.0));
        job.progress(source_rows, source_rows);
        Ok(serde_json::json!({
            "column": column_name,
            "rows": source_rows,
            "n": observations,
            "missing": missing,
            "mean": mean,
            "sample_variance": sample_variance,
            "sample_sd": sample_variance.map(f64::sqrt),
            "min": minimum,
            "max": maximum,
            "method": "Welford, sample denominator n-1",
        }))
    }

    /// Stream a typed conjunction of comparisons and project selected columns
    /// directly to a new delimited file. The operation retains only filter
    /// schema, one input record and the CSV writer buffer.
    pub(crate) fn stream_filtered_projection_export(
        input: &Path,
        input_delimiter: u8,
        output: &Path,
        output_delimiter: u8,
        parameter: &str,
        job: &Job,
    ) -> Result<serde_json::Value> {
        if parameter.len() > MAX_WORKSPACE_QUERY_BYTES {
            return Err(Error::new(
                ErrorKind::Limit,
                "Streaming export settings are limited to 16 KiB",
            ));
        }
        let request: StreamExportRequest = serde_json::from_str(parameter)?;
        if request.columns.is_empty() || request.columns.len() > MAX_COLS {
            return Err(Error::input(format!(
                "Select between 1 and {MAX_COLS} output columns"
            )));
        }
        if request.filters.len() > MAX_WORKSPACE_QUERY_FILTERS
            || request
                .filters
                .iter()
                .any(|filter| filter.column.is_empty() || filter.value.len() > 1024)
        {
            return Err(Error::input(
                "Streaming export supports up to eight filters with named columns and 1 KiB values",
            ));
        }

        let mut source = File::open(input)
            .map_err(|error| Error::input(format!("Could not open table source: {error}")))?;
        let initial_metadata = source
            .metadata()
            .map_err(|error| Error::input(format!("Could not inspect table source: {error}")))?;
        if !initial_metadata.is_file() {
            return Err(Error::input("Table source must be a regular file"));
        }
        if initial_metadata.len() > MAX_WORKSPACE_STREAM_BYTES {
            return Err(Error::new(
                ErrorKind::Limit,
                "Streaming CSV/TSV exports are limited to 256 MiB of input",
            ));
        }
        let initial_len = initial_metadata.len();
        let initial_modified = initial_metadata.modified().ok();
        job.check()?;

        let (headers, projection, predicates, inferred_source_rows) = {
            let mut reader = csv::ReaderBuilder::new()
                .delimiter(input_delimiter)
                .from_reader(BoundedReader::new(&mut source, MAX_WORKSPACE_STREAM_BYTES));
            let headers = reader
                .headers()
                .map_err(|error| Error::input(error.to_string()))?
                .iter()
                .map(str::to_owned)
                .collect::<Vec<_>>();
            validate_headers(&headers)?;
            let header_bytes = headers
                .iter()
                .try_fold(0usize, |total, header| total.checked_add(header.len()));
            if header_bytes.is_none_or(|bytes| bytes > 64 * 1024) {
                return Err(Error::new(
                    ErrorKind::Limit,
                    "CSV/TSV export headers are limited to 64 KiB",
                ));
            }
            let mut selected = std::collections::HashSet::new();
            let projection = request
                .columns
                .iter()
                .map(|name| {
                    let index = headers
                        .iter()
                        .position(|header| header == name)
                        .ok_or_else(|| Error::input(format!("Unknown output column: {name:?}")))?;
                    if !selected.insert(index) {
                        return Err(Error::input(format!(
                            "Output column {name:?} was selected more than once"
                        )));
                    }
                    Ok(index)
                })
                .collect::<Result<Vec<_>>>()?;
            let filter_indices = request
                .filters
                .iter()
                .map(|filter| {
                    headers
                        .iter()
                        .position(|header| header == &filter.column)
                        .ok_or_else(|| {
                            Error::input(format!("Unknown filter column: {:?}", filter.column))
                        })
                })
                .collect::<Result<Vec<_>>>()?;
            let mut inference = vec![TypeInference::default(); filter_indices.len()];
            let mut source_rows = 0u64;
            for record in reader.records() {
                job.check()?;
                let record = record.map_err(|error| Error::input(error.to_string()))?;
                if record.len() != headers.len() {
                    return Err(Error::input("Cell limit or inconsistent row width"));
                }
                if record
                    .iter()
                    .try_fold(0usize, |total, cell| total.checked_add(cell.len()))
                    .is_none_or(|bytes| bytes > MAX_WORKSPACE_RECORD_BYTES)
                {
                    return Err(Error::new(
                        ErrorKind::Limit,
                        "CSV/TSV export records are limited to 8 MiB",
                    ));
                }
                source_rows = source_rows
                    .checked_add(1)
                    .filter(|rows| *rows <= MAX_STREAM_EXPORT_ROWS)
                    .ok_or_else(|| {
                        Error::new(
                            ErrorKind::Limit,
                            "Streaming CSV/TSV exports are limited to 2 million input rows",
                        )
                    })?;
                for (state, index) in inference.iter_mut().zip(&filter_indices) {
                    state.observe(&record[*index]);
                }
            }
            let predicates = request
                .filters
                .into_iter()
                .zip(filter_indices)
                .zip(inference)
                .map(|((filter, index), inference)| {
                    let column = Column {
                        name: filter.column,
                        kind: inference.finish(),
                        values: Vec::new(),
                        raw_text: Vec::new(),
                        categories: Vec::new(),
                        metadata: ColumnMetadata::default(),
                    };
                    let expected = if column.kind == ColumnType::Null && is_missing(&filter.value) {
                        Scalar::Null
                    } else {
                        parse_filter_value(&column, &filter.value)?
                    };
                    Ok((index, column, filter.comparison, expected))
                })
                .collect::<Result<Vec<_>>>()?;
            (headers, projection, predicates, source_rows)
        };

        source
            .seek(SeekFrom::Start(0))
            .map_err(|error| Error::input(format!("Could not rewind table source: {error}")))?;
        let after_inference = source
            .metadata()
            .map_err(|error| Error::input(format!("Could not inspect table source: {error}")))?;
        if after_inference.len() != initial_len
            || initial_modified
                .is_some_and(|modified| after_inference.modified().ok() != Some(modified))
        {
            return Err(Error::input(
                "Table source changed during streaming schema inference; retry the export",
            ));
        }

        let mut scanned_rows = 0u64;
        let mut exported_rows = 0u64;
        let mut output_bytes = 0u64;
        write_new(output, |file| {
            let mut output_writer = csv::WriterBuilder::new()
                .delimiter(output_delimiter)
                .from_writer(OutputLimitWriter {
                    file,
                    bytes_written: 0,
                    max_bytes: MAX_STREAM_EXPORT_OUTPUT_BYTES,
                    exceeded: false,
                });
            let write_record = |writer: &mut csv::Writer<OutputLimitWriter<'_>>,
                                record: &[String]| {
                if let Err(error) = writer.write_record(record.iter().map(String::as_str)) {
                    if writer.get_ref().exceeded {
                        Err(Error::new(
                            ErrorKind::Limit,
                            "Streaming CSV/TSV export exceeds the 256 MiB output limit",
                        ))
                    } else {
                        Err(Error::new(ErrorKind::Io, error.to_string()))
                    }
                } else {
                    Ok(())
                }
            };
            let output_headers = projection
                .iter()
                .map(|index| safe_text(&headers[*index]))
                .collect::<Vec<_>>();
            write_record(&mut output_writer, &output_headers)?;
            let mut filter_categories = predicates
                .iter()
                .map(|_| (Vec::<String>::new(), HashMap::<String, u32>::new()))
                .collect::<Vec<_>>();
            {
                let mut reader = csv::ReaderBuilder::new()
                    .delimiter(input_delimiter)
                    .from_reader(BoundedReader::new(&mut source, MAX_WORKSPACE_STREAM_BYTES));
                let second_headers = reader
                    .headers()
                    .map_err(|error| Error::input(error.to_string()))?
                    .iter()
                    .map(str::to_owned)
                    .collect::<Vec<_>>();
                if second_headers != headers {
                    return Err(Error::input(
                        "Table headers changed between streaming passes; retry the export",
                    ));
                }
                for record in reader.records() {
                    job.check()?;
                    let record = record.map_err(|error| Error::input(error.to_string()))?;
                    if record.len() != headers.len() {
                        return Err(Error::input("Cell limit or inconsistent row width"));
                    }
                    if record
                        .iter()
                        .try_fold(0usize, |total, cell| total.checked_add(cell.len()))
                        .is_none_or(|bytes| bytes > MAX_WORKSPACE_RECORD_BYTES)
                    {
                        return Err(Error::new(
                            ErrorKind::Limit,
                            "CSV/TSV export records are limited to 8 MiB",
                        ));
                    }
                    scanned_rows = scanned_rows
                        .checked_add(1)
                        .filter(|rows| *rows <= MAX_STREAM_EXPORT_ROWS)
                        .ok_or_else(|| {
                            Error::new(
                                ErrorKind::Limit,
                                "Streaming CSV/TSV exports are limited to 2 million input rows",
                            )
                        })?;
                    let mut matches = true;
                    for (filter_index, (column_index, column, comparison, expected)) in
                        predicates.iter().enumerate()
                    {
                        if !matches {
                            break;
                        }
                        let (categories, category_ids) = &mut filter_categories[filter_index];
                        let actual = convert_cell(
                            &column.name,
                            column.kind,
                            &record[*column_index],
                            categories,
                            category_ids,
                        )
                        .map_err(|error| {
                            Error::input(format!(
                                "Row {}, column {:?}: {error}",
                                scanned_rows + 1,
                                column.name
                            ))
                        })?;
                        let actual_null = matches!(&actual, &Scalar::Null);
                        let expected_null = matches!(expected, &Scalar::Null);
                        matches = if actual_null || expected_null {
                            matches!(comparison, TypedComparison::Eq)
                                && actual_null
                                && expected_null
                        } else {
                            comparison_matches(
                                compare_scalar(column, &actual, expected)?,
                                *comparison,
                            )
                        };
                    }
                    if matches {
                        let values = projection
                            .iter()
                            .map(|index| safe_text(&record[*index]))
                            .collect::<Vec<_>>();
                        write_record(&mut output_writer, &values)?;
                        exported_rows = exported_rows.checked_add(1).ok_or_else(|| {
                            Error::new(ErrorKind::Limit, "Export row count overflow")
                        })?;
                    }
                }
            }
            if let Err(error) = output_writer.flush() {
                if output_writer.get_ref().exceeded {
                    return Err(Error::new(
                        ErrorKind::Limit,
                        "Streaming CSV/TSV export exceeds the 256 MiB output limit",
                    ));
                }
                return Err(Error::new(ErrorKind::Io, error.to_string()));
            }
            output_bytes = output_writer.get_ref().bytes_written;
            if scanned_rows != inferred_source_rows {
                return Err(Error::input(
                    "Table source changed between streaming passes; retry the export",
                ));
            }
            let final_metadata = source.metadata().map_err(|error| {
                Error::input(format!("Could not inspect table source: {error}"))
            })?;
            if final_metadata.len() != initial_len
                || initial_modified
                    .is_some_and(|modified| final_metadata.modified().ok() != Some(modified))
            {
                return Err(Error::input(
                    "Table source changed during streaming export; retry the operation",
                ));
            }
            Ok(())
        })?;

        Ok(serde_json::json!({
            "operation": "stream-filter-export",
            "source_rows": scanned_rows,
            "exported_rows": exported_rows,
            "output_bytes": output_bytes,
            "columns": request.columns,
            "filters": predicates.len(),
        }))
    }

    /// Run a bounded two-pass CSV/TSV query with optional external typed sorting.
    /// Unsorted queries retain only the requested page. Sorted queries spill
    /// stable, typed runs into a private temporary directory and merge only the
    /// requested page; source, memory-chunk, run-count and spool limits apply.
    /// Summarize a delimited file in two bounded passes without retaining its
    /// rows. Memory use is proportional to the number and size of distinct
    /// group keys, capped by the typed-table group and text limits.
    pub(crate) fn group_summary_delimited_path(
        path: &Path,
        delimiter: u8,
        group_name: &str,
        value_name: &str,
        job: &Job,
    ) -> Result<Self> {
        struct Summary {
            key: Scalar,
            raw_text: Option<String>,
            n: i64,
            missing: i64,
            mean: f64,
            m2: f64,
            min: f64,
            max: f64,
        }

        let mut source = File::open(path)
            .map_err(|error| Error::input(format!("Could not open table source: {error}")))?;
        let initial_metadata = source
            .metadata()
            .map_err(|error| Error::input(format!("Could not inspect table source: {error}")))?;
        if !initial_metadata.is_file() {
            return Err(Error::input("Table source must be a regular file"));
        }
        if initial_metadata.len() > MAX_GROUP_SUMMARY_STREAM_BYTES {
            return Err(Error::new(
                ErrorKind::Limit,
                "Streaming grouped summaries are limited to 256 MiB of CSV/TSV input",
            ));
        }
        let initial_len = initial_metadata.len();
        let initial_modified = initial_metadata.modified().ok();
        job.check()?;

        let (headers, group_column_index, value_index, group_kind, value_kind) = {
            let mut reader =
                csv::ReaderBuilder::new()
                    .delimiter(delimiter)
                    .from_reader(BoundedReader::new(
                        &mut source,
                        MAX_GROUP_SUMMARY_STREAM_BYTES,
                    ));
            let headers = reader
                .headers()
                .map_err(|error| Error::input(error.to_string()))?
                .iter()
                .map(str::to_owned)
                .collect::<Vec<_>>();
            validate_headers(&headers)?;
            let group_index = headers
                .iter()
                .position(|header| header == group_name)
                .ok_or_else(|| Error::input(format!("Unknown group column: {group_name:?}")))?;
            let value_index = headers
                .iter()
                .position(|header| header == value_name)
                .ok_or_else(|| Error::input(format!("Unknown value column: {value_name:?}")))?;
            if group_index == value_index {
                return Err(Error::input("Group and numeric columns must be different"));
            }
            let mut group_inference = TypeInference::default();
            let mut value_inference = TypeInference::default();
            for record in reader.records() {
                job.check()?;
                let record = record.map_err(|error| Error::input(error.to_string()))?;
                if record.len() != headers.len() {
                    return Err(Error::input("Cell limit or inconsistent row width"));
                }
                if record
                    .iter()
                    .try_fold(0usize, |total, cell| total.checked_add(cell.len()))
                    .is_none_or(|bytes| bytes > MAX_WORKSPACE_RECORD_BYTES)
                {
                    return Err(Error::new(
                        ErrorKind::Limit,
                        "CSV/TSV records are limited to 8 MiB",
                    ));
                }
                group_inference.observe(&record[group_index]);
                value_inference.observe(&record[value_index]);
            }
            (
                headers,
                group_index,
                value_index,
                group_inference.finish(),
                value_inference.finish(),
            )
        };
        if !matches!(
            value_kind,
            ColumnType::Null | ColumnType::Int64 | ColumnType::UInt64 | ColumnType::Float64
        ) {
            return Err(Error::input(format!(
                "Summary column {value_name:?} must have a numeric type"
            )));
        }
        source
            .seek(SeekFrom::Start(0))
            .map_err(|error| Error::input(format!("Could not rewind table source: {error}")))?;
        let after_inference = source
            .metadata()
            .map_err(|error| Error::input(format!("Could not inspect table source: {error}")))?;
        if after_inference.len() != initial_len
            || initial_modified
                .is_some_and(|modified| after_inference.modified().ok() != Some(modified))
        {
            return Err(Error::input(
                "Table source changed during typed schema inference; retry the summary",
            ));
        }

        let mut group_schema = Column {
            name: group_name.to_owned(),
            kind: group_kind,
            values: Vec::new(),
            raw_text: Vec::new(),
            categories: Vec::new(),
            metadata: ColumnMetadata::default(),
        };
        let value_schema = Column {
            name: value_name.to_owned(),
            kind: value_kind,
            values: Vec::new(),
            raw_text: Vec::new(),
            categories: Vec::new(),
            metadata: ColumnMetadata::default(),
        };
        let mut group_categories = Vec::new();
        let mut group_category_ids = HashMap::new();
        let mut value_categories = Vec::new();
        let mut value_category_ids = HashMap::new();
        let mut lookup = HashMap::<String, usize>::new();
        let mut groups = Vec::<Summary>::new();
        let mut retained_group_text_bytes = 0usize;
        {
            let mut reader =
                csv::ReaderBuilder::new()
                    .delimiter(delimiter)
                    .from_reader(BoundedReader::new(
                        &mut source,
                        MAX_GROUP_SUMMARY_STREAM_BYTES,
                    ));
            for (row_index, record) in reader.records().enumerate() {
                job.check()?;
                let record = record.map_err(|error| Error::input(error.to_string()))?;
                if record.len() != headers.len() {
                    return Err(Error::input("Cell limit or inconsistent row width"));
                }
                if record
                    .iter()
                    .try_fold(0usize, |total, cell| total.checked_add(cell.len()))
                    .is_none_or(|bytes| bytes > MAX_WORKSPACE_RECORD_BYTES)
                {
                    return Err(Error::new(
                        ErrorKind::Limit,
                        "CSV/TSV records are limited to 8 MiB",
                    ));
                }
                let key_value = convert_cell(
                    group_name,
                    group_kind,
                    &record[group_column_index],
                    &mut group_categories,
                    &mut group_category_ids,
                )
                .map_err(|error| {
                    Error::input(format!(
                        "Row {}, column {group_name:?}: {error}",
                        row_index + 2
                    ))
                })?;
                group_schema.categories = std::mem::take(&mut group_categories);
                let typed_key =
                    typed_join_key(&group_schema, &key_value)?.unwrap_or_else(|| "n:".to_owned());
                group_categories = std::mem::take(&mut group_schema.categories);
                let group_state_index = if let Some(index) = lookup.get(&typed_key) {
                    *index
                } else {
                    if groups.len() >= MAX_CELLS / 7 {
                        return Err(Error::new(
                            ErrorKind::Limit,
                            "Grouped summary exceeds the typed cell limit",
                        ));
                    }
                    let raw_text = preserved_raw_text(&record[group_column_index], &key_value);
                    let key_text_bytes = match &key_value {
                        Scalar::String(value) => value.len(),
                        Scalar::Categorical(id) => {
                            group_categories.get(*id as usize).map_or(0, String::len)
                        }
                        _ => 0,
                    };
                    let text_bytes =
                        key_text_bytes + raw_text.as_ref().map_or(0, String::len) + typed_key.len();
                    retained_group_text_bytes = retained_group_text_bytes
                        .checked_add(text_bytes)
                        .filter(|bytes| *bytes <= MAX_WORKSPACE_CATEGORY_BYTES)
                        .ok_or_else(|| {
                            Error::new(
                                ErrorKind::Limit,
                                "Grouped summary keys exceed the 32 MiB text limit",
                            )
                        })?;
                    let index = groups.len();
                    lookup.insert(typed_key, index);
                    groups.push(Summary {
                        key: key_value,
                        raw_text,
                        n: 0,
                        missing: 0,
                        mean: 0.0,
                        m2: 0.0,
                        min: f64::INFINITY,
                        max: f64::NEG_INFINITY,
                    });
                    index
                };
                let value = convert_cell(
                    value_name,
                    value_kind,
                    &record[value_index],
                    &mut value_categories,
                    &mut value_category_ids,
                )
                .map_err(|error| {
                    Error::input(format!(
                        "Row {}, column {value_name:?}: {error}",
                        row_index + 2
                    ))
                })?;
                let group = &mut groups[group_state_index];
                let Some(value) = scalar_to_f64(&value_schema, &value)? else {
                    group.missing = group.missing.checked_add(1).ok_or_else(|| {
                        Error::new(
                            ErrorKind::Limit,
                            "Missing-value count exceeds the supported range",
                        )
                    })?;
                    continue;
                };
                let next_n = group.n.checked_add(1).ok_or_else(|| {
                    Error::new(ErrorKind::Limit, "Group count exceeds the supported range")
                })?;
                let delta = value - group.mean;
                group.mean += delta / next_n as f64;
                group.m2 += delta * (value - group.mean);
                group.min = group.min.min(value);
                group.max = group.max.max(value);
                if !group.mean.is_finite() || !group.m2.is_finite() {
                    return Err(Error::input("Numerical overflow in grouped summary"));
                }
                group.n = next_n;
            }
        }
        let final_metadata = source
            .metadata()
            .map_err(|error| Error::input(format!("Could not inspect table source: {error}")))?;
        if final_metadata.len() != initial_len
            || initial_modified
                .is_some_and(|modified| final_metadata.modified().ok() != Some(modified))
        {
            return Err(Error::input(
                "Table source changed during typed grouped summary; retry the operation",
            ));
        }

        let mut order = (0..groups.len()).collect::<Vec<_>>();
        order.sort_by(|left, right| {
            let label = |index: usize| {
                let group = &groups[index];
                scalar_text(&group.key, &group_categories, group.raw_text.as_deref())
            };
            label(*left).cmp(&label(*right))
        });
        let groups = order
            .iter()
            .map(|index| &groups[*index])
            .collect::<Vec<_>>();
        let group_output = Column {
            name: "group".into(),
            kind: group_kind,
            values: groups.iter().map(|group| group.key.clone()).collect(),
            raw_text: groups.iter().map(|group| group.raw_text.clone()).collect(),
            categories: group_categories,
            metadata: ColumnMetadata::default(),
        };
        let count_column = |name: &str, select: fn(&Summary) -> i64| Column {
            name: name.into(),
            kind: ColumnType::Int64,
            values: groups
                .iter()
                .map(|group| Scalar::Int64(select(group)))
                .collect(),
            raw_text: vec![None; groups.len()],
            categories: Vec::new(),
            metadata: ColumnMetadata {
                label: Some(name.into()),
                unit: None,
            },
        };
        let numeric_column = |name: &str, select: fn(&Summary) -> Option<f64>| Column {
            name: name.into(),
            kind: ColumnType::Float64,
            values: groups
                .iter()
                .map(|group| select(group).map_or(Scalar::Null, Scalar::Float64))
                .collect(),
            raw_text: vec![None; groups.len()],
            categories: Vec::new(),
            metadata: ColumnMetadata {
                label: Some(name.into()),
                unit: None,
            },
        };
        let columns = vec![
            group_output,
            count_column("n", |group| group.n),
            count_column("missing", |group| group.missing),
            numeric_column("mean", |group| (group.n > 0).then_some(group.mean)),
            numeric_column("sample_sd", |group| {
                (group.n > 1).then(|| (group.m2 / (group.n - 1) as f64).max(0.0).sqrt())
            }),
            numeric_column("min", |group| (group.n > 0).then_some(group.min)),
            numeric_column("max", |group| (group.n > 0).then_some(group.max)),
        ];
        Ok(Self {
            columns,
            rows: groups.len(),
        })
    }

    /// Run a bounded two-pass CSV/TSV query with optional external typed sorting.
    /// Unsorted queries retain only the requested page. Sorted queries spill
    /// stable typed runs to a private directory and merge only the requested
    /// page, subject to source, chunk, run-count and spool limits.
    pub(crate) fn workspace_delimited_query_report(
        path: &Path,
        delimiter: u8,
        request: SchemaRequest,
        query: WorkspaceQuery,
        job: &Job,
    ) -> Result<serde_json::Value> {
        let mut source = File::open(path)
            .map_err(|error| Error::input(format!("Could not open table source: {error}")))?;
        let initial_metadata = source
            .metadata()
            .map_err(|error| Error::input(format!("Could not inspect table source: {error}")))?;
        if !initial_metadata.is_file() {
            return Err(Error::input("Table source must be a regular file"));
        }
        if initial_metadata.len() > MAX_WORKSPACE_STREAM_BYTES {
            return Err(Error::new(
                ErrorKind::Limit,
                "CSV/TSV workspace queries are limited to 256 MiB",
            ));
        }
        let initial_len = initial_metadata.len();
        let initial_modified = initial_metadata.modified().ok();
        job.check()?;

        let (headers, inference, source_rows) = {
            let mut inference_reader = csv::ReaderBuilder::new()
                .delimiter(delimiter)
                .from_reader(BoundedReader::new(&mut source, MAX_WORKSPACE_STREAM_BYTES));
            let headers = inference_reader
                .headers()
                .map_err(|error| Error::input(error.to_string()))?
                .iter()
                .map(str::to_owned)
                .collect::<Vec<_>>();
            validate_schema_request(&headers, &request)?;
            let mut inference = vec![TypeInference::default(); headers.len()];
            let mut source_rows = 0usize;
            for record in inference_reader.records() {
                job.check()?;
                let record = record.map_err(|error| Error::input(error.to_string()))?;
                if record.len() != headers.len() {
                    return Err(Error::input("Cell limit or inconsistent row width"));
                }
                source_rows = source_rows
                    .checked_add(1)
                    .filter(|rows| rows.saturating_mul(headers.len()) <= MAX_CELLS)
                    .ok_or_else(|| Error::input("Cell limit exceeded"))?;
                for (state, value) in inference.iter_mut().zip(record.iter()) {
                    state.observe(value);
                }
            }
            (headers, inference, source_rows)
        };
        source
            .seek(SeekFrom::Start(0))
            .map_err(|error| Error::input(format!("Could not rewind table source: {error}")))?;
        let after_inference = source
            .metadata()
            .map_err(|error| Error::input(format!("Could not inspect table source: {error}")))?;
        if after_inference.len() != initial_len
            || initial_modified
                .is_some_and(|modified| after_inference.modified().ok() != Some(modified))
        {
            return Err(Error::input(
                "Table source changed during typed schema inference; retry the query",
            ));
        }
        let kinds = headers
            .iter()
            .zip(inference)
            .map(|(name, state)| {
                request
                    .overrides
                    .get(name)
                    .copied()
                    .unwrap_or_else(|| state.finish())
            })
            .collect::<Vec<_>>();
        let columns = headers
            .iter()
            .enumerate()
            .map(|(index, name)| Column {
                name: name.clone(),
                kind: kinds[index],
                values: Vec::new(),
                raw_text: Vec::new(),
                categories: Vec::new(),
                metadata: request.metadata.get(name).cloned().unwrap_or_default(),
            })
            .collect::<Vec<_>>();
        let filters = query
            .filters
            .iter()
            .map(|filter| {
                let index = columns
                    .iter()
                    .position(|column| column.name == filter.column)
                    .ok_or_else(|| Error::input(format!("Unknown column: {:?}", filter.column)))?;
                let expected = parse_filter_value(&columns[index], &filter.value)?;
                Ok((index, filter.comparison, expected))
            })
            .collect::<Result<Vec<_>>>()?;
        let sort_plan = workspace_sort_plan(&query, &columns)?;
        if !sort_plan.is_empty() && source_rows > MAX_WORKSPACE_SORT_ROWS {
            return Err(Error::new(
                ErrorKind::Limit,
                "External CSV/TSV table sorting is limited to 2 million input rows",
            ));
        }
        let sort_workspace = if !sort_plan.is_empty() {
            Some(tempfile::tempdir()?)
        } else {
            None
        };
        let mut sort_runs = Vec::<PathBuf>::new();
        let mut sort_records = Vec::<WorkspaceSortRecord>::new();
        let mut sort_buffer_bytes = 0usize;
        let mut sort_spool_bytes = 0u64;
        let mut datetime_awareness = vec![None; headers.len()];
        let mut categories = (0..headers.len())
            .map(|_| Vec::<String>::new())
            .collect::<Vec<_>>();
        let mut category_ids = (0..headers.len())
            .map(|_| HashMap::<String, u32>::new())
            .collect::<Vec<_>>();
        let mut category_bytes = vec![0usize; headers.len()];
        let mut matched_rows = 0usize;
        let mut missing = vec![0usize; headers.len()];
        let mut page_rows = Vec::with_capacity(query.limit.unwrap_or(MAX_WORKSPACE_PAGE_ROWS));
        let page_end = query
            .offset
            .saturating_add(query.limit.unwrap_or(MAX_WORKSPACE_PAGE_ROWS));
        {
            let mut reader = csv::ReaderBuilder::new()
                .delimiter(delimiter)
                .from_reader(BoundedReader::new(&mut source, MAX_WORKSPACE_STREAM_BYTES));
            for (row_index, record) in reader.records().enumerate() {
                job.check()?;
                let record = record.map_err(|error| Error::input(error.to_string()))?;
                if record.len() != headers.len() {
                    return Err(Error::input("Cell limit or inconsistent row width"));
                }
                if record
                    .iter()
                    .try_fold(0usize, |total, value| total.checked_add(value.len()))
                    .is_none_or(|bytes| bytes > MAX_WORKSPACE_RECORD_BYTES)
                {
                    return Err(Error::new(
                        ErrorKind::Limit,
                        "CSV/TSV workspace records are limited to 8 MiB",
                    ));
                }
                let mut values = Vec::with_capacity(headers.len());
                for index in 0..headers.len() {
                    let previous_categories = categories[index].len();
                    let value = convert_cell(
                        &headers[index],
                        kinds[index],
                        &record[index],
                        &mut categories[index],
                        &mut category_ids[index],
                    )
                    .map_err(|error| {
                        Error::input(format!(
                            "Row {}, column {:?}: {}",
                            row_index + 2,
                            headers[index],
                            error
                        ))
                    })?;
                    if categories[index].len() > previous_categories {
                        let label = categories[index]
                            .last()
                            .ok_or_else(|| Error::input("Missing categorical dictionary value"))?;
                        category_bytes[index] = category_bytes[index]
                            .checked_add(label.len())
                            .filter(|bytes| {
                                *bytes <= MAX_WORKSPACE_CATEGORY_BYTES
                                    && categories[index].len() <= MAX_WORKSPACE_CATEGORY_VALUES
                            })
                            .ok_or_else(|| {
                                Error::new(
                                    ErrorKind::Limit,
                                    "Typed table categorical dictionary exceeds workspace limits",
                                )
                            })?;
                    }
                    if let Scalar::DateTime(datetime) = &value {
                        let aware = datetime.offset_minutes.is_some();
                        if datetime_awareness[index].is_some_and(|previous| previous != aware) {
                            return Err(Error::input(format!(
                                "Datetime column {:?} mixes timezone-aware and timezone-naive values",
                                headers[index]
                            )));
                        }
                        datetime_awareness[index] = Some(aware);
                    }
                    values.push(value);
                }
                let matches = filters.iter().try_fold(
                    true,
                    |matches, (index, comparison, expected)| -> Result<bool> {
                        if !matches {
                            return Ok(false);
                        }
                        let value = &values[*index];
                        let value_is_null = matches!(value, Scalar::Null);
                        let expected_is_null = matches!(expected, Scalar::Null);
                        if value_is_null || expected_is_null {
                            return Ok(matches!(comparison, TypedComparison::Eq)
                                && value_is_null
                                && expected_is_null);
                        }
                        let ordering = compare_workspace_scalar(
                            &columns[*index],
                            &categories[*index],
                            value,
                            expected,
                        )?;
                        Ok(match comparison {
                            TypedComparison::Eq => ordering == std::cmp::Ordering::Equal,
                            TypedComparison::Ne => ordering != std::cmp::Ordering::Equal,
                            TypedComparison::Lt => ordering == std::cmp::Ordering::Less,
                            TypedComparison::Lte => ordering != std::cmp::Ordering::Greater,
                            TypedComparison::Gt => ordering == std::cmp::Ordering::Greater,
                            TypedComparison::Gte => ordering != std::cmp::Ordering::Less,
                        })
                    },
                )?;
                if !matches {
                    continue;
                }
                for (index, value) in values.iter().enumerate() {
                    missing[index] += usize::from(matches!(value, Scalar::Null));
                }
                if !sort_plan.is_empty() {
                    let sort_context = WorkspaceSortContext {
                        columns: &columns,
                        categories: &categories,
                        keys: &sort_plan,
                    };
                    let record = WorkspaceSortRecord {
                        row_index: u64::try_from(row_index).map_err(|_| {
                            Error::new(ErrorKind::Limit, "Workspace row index exceeds UInt64")
                        })?,
                        values,
                    };
                    let record_bytes = workspace_sort_memory_bytes(&record)?;
                    if !sort_records.is_empty()
                        && sort_buffer_bytes.saturating_add(record_bytes)
                            > MAX_WORKSPACE_SORT_CHUNK_BYTES
                    {
                        write_workspace_sort_run(
                            sort_workspace
                                .as_ref()
                                .ok_or_else(|| {
                                    Error::input("Private sort workspace is unavailable")
                                })?
                                .path(),
                            &mut sort_runs,
                            &mut sort_records,
                            &sort_context,
                            &mut sort_spool_bytes,
                            job,
                        )?;
                        sort_buffer_bytes = 0;
                    }
                    sort_buffer_bytes =
                        sort_buffer_bytes.checked_add(record_bytes).ok_or_else(|| {
                            Error::new(ErrorKind::Limit, "External sort chunk size overflowed")
                        })?;
                    sort_records.push(record);
                    if sort_buffer_bytes >= MAX_WORKSPACE_SORT_CHUNK_BYTES {
                        write_workspace_sort_run(
                            sort_workspace
                                .as_ref()
                                .ok_or_else(|| {
                                    Error::input("Private sort workspace is unavailable")
                                })?
                                .path(),
                            &mut sort_runs,
                            &mut sort_records,
                            &sort_context,
                            &mut sort_spool_bytes,
                            job,
                        )?;
                        sort_buffer_bytes = 0;
                    }
                } else if matched_rows >= query.offset && matched_rows < page_end {
                    page_rows.push(
                        values
                            .iter()
                            .enumerate()
                            .map(|(index, value)| match value {
                                Scalar::Null => serde_json::Value::Null,
                                Scalar::Boolean(value) => serde_json::json!(value),
                                Scalar::Int64(value) => serde_json::json!(value),
                                Scalar::UInt64(value) => serde_json::json!(value),
                                Scalar::Float64(value) => serde_json::json!(value),
                                Scalar::Date(date) => serde_json::json!(format!(
                                    "{:04}-{:02}-{:02}",
                                    date.year, date.month, date.day
                                )),
                                Scalar::Time(time) => serde_json::json!(format_time(*time)),
                                Scalar::DateTime(datetime) => {
                                    serde_json::json!(format_datetime(*datetime))
                                }
                                Scalar::Categorical(category) => {
                                    serde_json::json!(bounded_workspace_text(
                                        categories[index]
                                            .get(*category as usize)
                                            .map(String::as_str)
                                            .unwrap_or("")
                                    ))
                                }
                                Scalar::String(value) => {
                                    serde_json::json!(bounded_workspace_text(value))
                                }
                            })
                            .collect::<Vec<_>>(),
                    );
                }
                matched_rows += 1;
                if row_index % 1_024 == 0 {
                    job.progress(row_index as u64, source_rows as u64);
                }
            }
        }
        let final_metadata = source
            .metadata()
            .map_err(|error| Error::input(format!("Could not inspect table source: {error}")))?;
        if final_metadata.len() != initial_len
            || initial_modified
                .is_some_and(|modified| final_metadata.modified().ok() != Some(modified))
        {
            return Err(Error::input(
                "Table source changed during typed query; retry the operation",
            ));
        }
        if !sort_plan.is_empty() {
            let temporary = sort_workspace
                .as_ref()
                .ok_or_else(|| Error::input("Private sort workspace is unavailable"))?;
            let sort_context = WorkspaceSortContext {
                columns: &columns,
                categories: &categories,
                keys: &sort_plan,
            };
            write_workspace_sort_run(
                temporary.path(),
                &mut sort_runs,
                &mut sort_records,
                &sort_context,
                &mut sort_spool_bytes,
                job,
            )?;
            page_rows = merge_workspace_sort_runs(
                &sort_runs,
                &columns,
                &categories,
                &sort_plan,
                WorkspaceSortPage {
                    record_count: matched_rows,
                    range: query.offset..page_end,
                },
                job,
            )?;
        }
        let displayed_rows = page_rows.len();
        let row_offset = query.offset.min(matched_rows);
        let schema = columns
            .iter()
            .enumerate()
            .map(|(index, column)| {
                serde_json::json!({
                    "name": column.name,
                    "type": column.kind,
                    "nullable": missing[index] > 0,
                    "missing": missing[index],
                    "label": column.metadata.label,
                    "unit": column.metadata.unit,
                })
            })
            .collect::<Vec<_>>();
        let report = serde_json::json!({
            "workspace_version": 1,
            "rows": page_rows,
            "total_rows": matched_rows,
            "source_rows": source_rows,
            "row_offset": row_offset,
            "displayed_rows": displayed_rows,
            "page_size": query.limit.unwrap_or(MAX_WORKSPACE_PAGE_ROWS),
            "truncated": row_offset.saturating_add(displayed_rows) < matched_rows,
            "headers": headers,
            "schema": schema,
            "dataset_filtered": !query.filters.is_empty(),
            "dataset_sort_column": query.sort.as_ref().or_else(|| query.sort_keys.first()).map_or(serde_json::Value::Null, |sort| serde_json::json!(sort.column)),
            "dataset_sort_descending": query.sort.as_ref().or_else(|| query.sort_keys.first()).is_some_and(|sort| sort.descending),
            "dataset_sort_keys": query.sort.iter().chain(query.sort_keys.iter()).map(|sort| serde_json::json!({"column": sort.column, "descending": sort.descending})).collect::<Vec<_>>(),
            "external_sort_run_count": sort_runs.len(),
            "external_sort_spool_bytes": sort_spool_bytes,
        });
        if serde_json::to_vec(&report)
            .map_err(|error| Error::input(error.to_string()))?
            .len()
            > 4 * 1024 * 1024
        {
            return Err(Error::new(
                ErrorKind::Limit,
                "Native table preview exceeds the 4 MiB payload limit",
            ));
        }
        Ok(report)
    }

    /// Load supported inputs directly into typed columns without creating a
    /// row-oriented text `Table` where the format exposes native cell values.
    pub(crate) fn from_path(
        path: &Path,
        sheet: Option<&str>,
        request: SchemaRequest,
        job: &Job,
    ) -> Result<Self> {
        match path
            .extension()
            .and_then(|extension| extension.to_str())
            .map(str::to_ascii_lowercase)
            .as_deref()
        {
            Some(kind @ ("csv" | "tsv")) => {
                let bytes = read_bounded(path, MAX_BYTES)?;
                job.check()?;
                Self::from_delimited_bytes(
                    &bytes,
                    if kind == "tsv" { b'\t' } else { b',' },
                    request,
                    job,
                )
            }
            Some("xlsx") => Self::from_xlsx(path, sheet, request, job),
            _ => {
                let source = super::load(path, sheet, job)?;
                Self::infer(&source, request, job)
            }
        }
    }

    fn from_xlsx(
        path: &Path,
        sheet: Option<&str>,
        request: SchemaRequest,
        job: &Job,
    ) -> Result<Self> {
        use calamine::{Data, Reader, Xlsx};

        let bytes = read_bounded(path, MAX_BYTES)?;
        job.check()?;
        super::xlsx_safety::validate_workbook(&bytes, job)?;

        let mut workbook: Xlsx<_> =
            calamine::open_workbook_from_rs::<Xlsx<_>, _>(Cursor::new(bytes))
                .map_err(|error| Error::input(error.to_string()))?;
        let names = workbook.sheet_names();
        let name = match sheet {
            Some(name) if names.iter().any(|candidate| candidate == name) => name,
            Some(name) => return Err(Error::input(format!("Worksheet not found: {name}"))),
            None => names
                .first()
                .ok_or_else(|| Error::input("Workbook has no worksheets"))?,
        };
        let range = workbook
            .worksheet_range(name)
            .map_err(|error| Error::input(error.to_string()))?;
        let (height, width) = range.get_size();
        if height == 0 || width == 0 || width > MAX_COLS || height.saturating_mul(width) > MAX_CELLS
        {
            return Err(Error::input("Worksheet exceeds typed table limits"));
        }
        let rows = range.rows().collect::<Vec<_>>();
        let headers = rows[0].iter().map(ToString::to_string).collect::<Vec<_>>();
        validate_schema_request(&headers, &request)?;

        let mut inference = vec![TypeInference::default(); width];
        let mut explicit_empty_text = vec![false; width];
        for (row_index, row) in rows.iter().enumerate().skip(1) {
            job.check()?;
            for (column_index, cell) in row.iter().enumerate() {
                if let Data::Error(error) = cell {
                    return Err(Error::input(format!(
                        "Worksheet cell error at row {}, column {}: {error}",
                        row_index + 1,
                        column_index + 1
                    )));
                }
                match cell {
                    Data::Empty => {}
                    Data::String(value) if value.is_empty() => {
                        explicit_empty_text[column_index] = true;
                    }
                    Data::Float(value) if !value.is_finite() => {
                        return Err(Error::input("Worksheet contains a non-finite number"));
                    }
                    Data::Float(value) => {
                        let token = if value.fract() == 0.0 {
                            format!("{value:.1}")
                        } else {
                            value.to_string()
                        };
                        inference[column_index].observe(&token);
                    }
                    Data::DateTime(value) if value.is_duration() => {
                        inference[column_index].observe(&value.to_string());
                    }
                    Data::DateTime(value) => {
                        let (year, month, day, hour, minute, second, millis) =
                            value.to_ymd_hms_milli();
                        let token = format!(
                            "{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}.{millis:03}"
                        );
                        inference[column_index].observe(&token);
                    }
                    Data::DateTimeIso(value) => inference[column_index].observe(value),
                    Data::DurationIso(value) | Data::String(value) => {
                        inference[column_index].observe(value)
                    }
                    _ => inference[column_index].observe(&cell.to_string()),
                }
            }
        }
        let kinds = headers
            .iter()
            .enumerate()
            .map(|(index, name)| {
                request.overrides.get(name).copied().unwrap_or_else(|| {
                    if explicit_empty_text[index] {
                        ColumnType::String
                    } else {
                        inference[index].finish()
                    }
                })
            })
            .collect::<Vec<_>>();
        let mut values = (0..width)
            .map(|_| Vec::with_capacity(height - 1))
            .collect::<Vec<_>>();
        let mut raw_text = (0..width)
            .map(|_| Vec::with_capacity(height - 1))
            .collect::<Vec<Vec<Option<String>>>>();
        let mut categories = (0..width).map(|_| Vec::new()).collect::<Vec<_>>();
        let mut category_ids = (0..width)
            .map(|_| HashMap::<String, u32>::new())
            .collect::<Vec<_>>();

        for (row_index, row) in rows.iter().enumerate().skip(1) {
            job.check()?;
            for column_index in 0..width {
                let cell = &row[column_index];
                let value = xlsx_scalar(
                    &headers[column_index],
                    kinds[column_index],
                    cell,
                    &mut categories[column_index],
                    &mut category_ids[column_index],
                )
                .map_err(|error| {
                    Error::input(format!(
                        "Worksheet row {}, column {:?}: {}",
                        row_index + 2,
                        headers[column_index],
                        error
                    ))
                })?;
                let lexical = match cell {
                    Data::Empty => String::new(),
                    Data::String(value) => value.clone(),
                    Data::DateTime(value) if !value.is_duration() => {
                        let (y, m, d, h, min, s, ms) = value.to_ymd_hms_milli();
                        format!("{y:04}-{m:02}-{d:02}T{h:02}:{min:02}:{s:02}.{ms:03}")
                    }
                    _ => cell.to_string(),
                };
                raw_text[column_index].push(
                    if matches!(cell, Data::String(text) if text.is_empty())
                        && matches!(value, Scalar::String(_))
                    {
                        None
                    } else {
                        preserved_raw_text(&lexical, &value)
                    },
                );
                values[column_index].push(value);
            }
        }
        let columns = headers
            .into_iter()
            .enumerate()
            .map(|(index, name)| Column {
                metadata: request.metadata.get(&name).cloned().unwrap_or_default(),
                name,
                kind: kinds[index],
                values: std::mem::take(&mut values[index]),
                raw_text: std::mem::take(&mut raw_text[index]),
                categories: std::mem::take(&mut categories[index]),
            })
            .collect();
        Ok(Self {
            columns,
            rows: height - 1,
        })
    }

    fn from_delimited_bytes(
        bytes: &[u8],
        delimiter: u8,
        request: SchemaRequest,
        job: &Job,
    ) -> Result<Self> {
        let mut reader = csv::ReaderBuilder::new()
            .delimiter(delimiter)
            .from_reader(bytes);
        let headers = reader
            .headers()
            .map_err(|error| Error::input(error.to_string()))?
            .iter()
            .map(str::to_owned)
            .collect::<Vec<_>>();
        validate_schema_request(&headers, &request)?;

        let mut inference = vec![TypeInference::default(); headers.len()];
        let mut row_count = 0usize;
        for record in reader.records() {
            job.check()?;
            let record = record.map_err(|error| Error::input(error.to_string()))?;
            if record.len() != headers.len() {
                return Err(Error::input("Cell limit or inconsistent row width"));
            }
            row_count = row_count
                .checked_add(1)
                .filter(|rows| rows.saturating_mul(headers.len()) <= MAX_CELLS)
                .ok_or_else(|| Error::input("Cell limit exceeded"))?;
            for (state, value) in inference.iter_mut().zip(record.iter()) {
                state.observe(value);
            }
        }

        let kinds = headers
            .iter()
            .zip(inference)
            .map(|(name, state)| {
                request
                    .overrides
                    .get(name)
                    .copied()
                    .unwrap_or_else(|| state.finish())
            })
            .collect::<Vec<_>>();
        let mut values = (0..headers.len())
            .map(|_| Vec::with_capacity(row_count))
            .collect::<Vec<Vec<Scalar>>>();
        let mut raw_text = (0..headers.len())
            .map(|_| Vec::with_capacity(row_count))
            .collect::<Vec<Vec<Option<String>>>>();
        let mut categories = (0..headers.len())
            .map(|_| Vec::new())
            .collect::<Vec<Vec<String>>>();
        let mut category_ids = (0..headers.len())
            .map(|_| HashMap::<String, u32>::new())
            .collect::<Vec<_>>();
        let mut reader = csv::ReaderBuilder::new()
            .delimiter(delimiter)
            .from_reader(bytes);
        for record in reader.records() {
            job.check()?;
            let record = record.map_err(|error| Error::input(error.to_string()))?;
            if record.len() != headers.len() {
                return Err(Error::input("Cell limit or inconsistent row width"));
            }
            for index in 0..headers.len() {
                let cell = &record[index];
                let value = convert_cell(
                    &headers[index],
                    kinds[index],
                    cell,
                    &mut categories[index],
                    &mut category_ids[index],
                )?;
                raw_text[index].push(preserved_raw_text(cell, &value));
                values[index].push(value);
            }
        }

        let columns = headers
            .into_iter()
            .enumerate()
            .map(|(index, name)| Column {
                metadata: request.metadata.get(&name).cloned().unwrap_or_default(),
                name,
                kind: kinds[index],
                values: std::mem::take(&mut values[index]),
                raw_text: std::mem::take(&mut raw_text[index]),
                categories: std::mem::take(&mut categories[index]),
            })
            .collect();
        Ok(Self {
            columns,
            rows: row_count,
        })
    }

    pub(crate) fn infer(source: &Table, request: SchemaRequest, job: &Job) -> Result<Self> {
        if source.headers.is_empty()
            || source.headers.len() > MAX_COLS
            || source.rows.len().saturating_mul(source.headers.len()) > MAX_CELLS
        {
            return Err(Error::input("Typed table exceeds the schema limits"));
        }

        validate_schema_request(&source.headers, &request)?;

        let mut columns = Vec::with_capacity(source.headers.len());
        for (index, name) in source.headers.iter().enumerate() {
            job.check()?;
            let cells = source
                .rows
                .iter()
                .map(|row| row[index].as_str())
                .collect::<Vec<_>>();
            let kind = request
                .overrides
                .get(name)
                .copied()
                .unwrap_or_else(|| infer_type(&cells));
            let metadata = request.metadata.get(name).cloned().unwrap_or_default();
            let (values, categories) = convert_column(name, kind, &cells, job)?;
            let raw_text = cells
                .iter()
                .zip(&values)
                .map(|(cell, value)| preserved_raw_text(cell, value))
                .collect();
            columns.push(Column {
                name: name.clone(),
                kind,
                values,
                raw_text,
                categories,
                metadata,
            });
        }
        Ok(Self {
            columns,
            rows: source.rows.len(),
        })
    }

    /// Keep rows whose selected cell equals a literal parsed using that column's type.
    pub(crate) fn filter_equal(&mut self, name: &str, literal: &str, job: &Job) -> Result<()> {
        self.filter_compare(name, TypedComparison::Eq, literal, job)
    }

    /// Filter a typed column using a case-sensitive or insensitive text predicate.
    /// Values are formatted only for matching; the retained scalar values and schema
    /// remain typed and unchanged.
    pub(crate) fn filter_text(
        &mut self,
        name: &str,
        needle: &str,
        mode: TextMatch,
        job: &Job,
    ) -> Result<()> {
        if needle.is_empty() {
            return Err(Error::input("Text filter value must not be empty"));
        }
        if needle.len() > MAX_EXAMPLE_CHARS * 8 {
            return Err(Error::new(
                ErrorKind::Limit,
                "Text filter exceeds the 1 KiB limit",
            ));
        }
        let index = self.column_index(name)?;
        let column = &self.columns[index];
        let needle_folded = needle.to_lowercase();
        let mut keep = Vec::with_capacity(self.rows);
        for value in &column.values {
            job.check()?;
            let text = match value {
                Scalar::Null => {
                    keep.push(false);
                    continue;
                }
                Scalar::Categorical(id) => column
                    .categories
                    .get(*id as usize)
                    .ok_or_else(|| Error::input("Invalid categorical value"))?
                    .clone(),
                value => scalar_text(value, &column.categories, None),
            };
            let matched = match mode {
                TextMatch::Contains => text.contains(needle),
                TextMatch::NotContains => !text.contains(needle),
                TextMatch::ContainsInsensitive => text.to_lowercase().contains(&needle_folded),
                TextMatch::StartsWith => text.starts_with(needle),
                TextMatch::EndsWith => text.ends_with(needle),
            };
            keep.push(matched);
        }
        self.retain_rows(&keep, job)
    }

    /// Whether the selected column has text semantics suitable for an
    /// in-place, type-preserving text transform.
    pub(crate) fn supports_text_transform(&self, name: &str) -> Result<bool> {
        let column = &self.columns[self.column_index(name)?];
        Ok(matches!(
            column.kind,
            ColumnType::String | ColumnType::Categorical | ColumnType::Null
        ))
    }

    /// Normalize a string or categorical column while preserving nulls,
    /// categorical dictionaries, labels, units, and all other typed columns.
    pub(crate) fn normalize_text_column(
        &mut self,
        name: &str,
        mode: &str,
        job: &Job,
    ) -> Result<()> {
        if !matches!(mode, "trim" | "lower" | "upper" | "collapse-whitespace") {
            return Err(Error::input(
                "Choose trim, lower, upper or collapse-whitespace",
            ));
        }
        self.transform_text_column(name, job, |text, max_bytes| {
            let transformed = match mode {
                "trim" => text.trim().to_owned(),
                "lower" => text.to_lowercase(),
                "upper" => text.to_uppercase(),
                "collapse-whitespace" => text.split_whitespace().collect::<Vec<_>>().join(" "),
                _ => unreachable!("normalization mode was validated"),
            };
            if safe_text_len(&transformed) > max_bytes {
                return Err(Error::new(
                    ErrorKind::Limit,
                    "Normalized table exceeds 32 MiB of cell text",
                ));
            }
            Ok(transformed)
        })
    }

    /// Replace literal, non-overlapping text matches without changing the
    /// selected column's string or categorical type.
    pub(crate) fn replace_literal_text(
        &mut self,
        name: &str,
        find: &str,
        replace: &str,
        job: &Job,
    ) -> Result<()> {
        if find.is_empty() {
            return Err(Error::input("Find text must not be empty"));
        }
        self.transform_text_column(name, job, |text, max_bytes| {
            let matches = text.matches(find).count();
            let removed = find
                .len()
                .checked_mul(matches)
                .ok_or_else(|| Error::new(ErrorKind::Limit, "Replacement size overflow"))?;
            let added = replace
                .len()
                .checked_mul(matches)
                .ok_or_else(|| Error::new(ErrorKind::Limit, "Replacement size overflow"))?;
            let new_len = text
                .len()
                .checked_sub(removed)
                .and_then(|size| size.checked_add(added))
                .ok_or_else(|| Error::new(ErrorKind::Limit, "Replacement size overflow"))?;
            if new_len > max_bytes {
                return Err(Error::new(
                    ErrorKind::Limit,
                    "Replaced table exceeds 32 MiB of cell text",
                ));
            }
            let transformed = text.replace(find, replace);
            if safe_text_len(&transformed) > max_bytes {
                return Err(Error::new(
                    ErrorKind::Limit,
                    "Replaced table exceeds 32 MiB of cell text",
                ));
            }
            Ok(transformed)
        })
    }

    fn transform_text_column(
        &mut self,
        name: &str,
        job: &Job,
        mut transform: impl FnMut(&str, usize) -> Result<String>,
    ) -> Result<()> {
        let column_index = self.column_index(name)?;
        let kind = self.columns[column_index].kind;
        if kind == ColumnType::Null {
            return Ok(());
        }
        if !matches!(kind, ColumnType::String | ColumnType::Categorical) {
            return Err(Error::input(format!(
                "Text transforms require a string or categorical column; {name:?} has type {kind:?}"
            )));
        }
        let mut text_bytes = self.serialized_text_bytes(job)?;
        if text_bytes > MAX_TYPED_TRANSFORM_TEXT_BYTES {
            return Err(Error::new(
                ErrorKind::Limit,
                "Typed table exceeds 32 MiB of cell text",
            ));
        }

        let (values, raw_text, categories) = {
            let column = &self.columns[column_index];
            match kind {
                ColumnType::String => {
                    let mut values = Vec::with_capacity(self.rows);
                    let mut raw_text = Vec::with_capacity(self.rows);
                    for (value, raw) in column.values.iter().zip(&column.raw_text) {
                        job.check()?;
                        match value {
                            Scalar::Null => {
                                values.push(Scalar::Null);
                                raw_text.push(raw.clone());
                            }
                            Scalar::String(text) => {
                                let old_bytes =
                                    scalar_text(value, &column.categories, raw.as_deref()).len();
                                let max_bytes = MAX_TYPED_TRANSFORM_TEXT_BYTES
                                    .saturating_sub(text_bytes.saturating_sub(old_bytes));
                                let transformed = transform(text, max_bytes)?;
                                let new_bytes = safe_text_len(&transformed);
                                text_bytes = text_bytes
                                    .checked_sub(old_bytes)
                                    .and_then(|size| size.checked_add(new_bytes))
                                    .filter(|size| *size <= MAX_TYPED_TRANSFORM_TEXT_BYTES)
                                    .ok_or_else(|| {
                                        Error::new(
                                            ErrorKind::Limit,
                                            "Transformed table exceeds 32 MiB of cell text",
                                        )
                                    })?;
                                values.push(Scalar::String(transformed));
                                raw_text.push(None);
                            }
                            _ => {
                                return Err(Error::input(
                                    "Typed string column contains an incompatible scalar",
                                ));
                            }
                        }
                    }
                    (values, raw_text, column.categories.clone())
                }
                ColumnType::Categorical => {
                    let mut counts = vec![0usize; column.categories.len()];
                    let mut old_bytes = vec![0usize; column.categories.len()];
                    for (value, raw) in column.values.iter().zip(&column.raw_text) {
                        job.check()?;
                        if let Scalar::Categorical(index) = value {
                            let index = *index as usize;
                            let _label = column
                                .categories
                                .get(index)
                                .ok_or_else(|| Error::input("Invalid categorical value"))?;
                            counts[index] = counts[index].checked_add(1).ok_or_else(|| {
                                Error::new(ErrorKind::Limit, "Category count overflow")
                            })?;
                            old_bytes[index] = old_bytes[index]
                                .checked_add(
                                    scalar_text(value, &column.categories, raw.as_deref()).len(),
                                )
                                .ok_or_else(|| {
                                    Error::new(ErrorKind::Limit, "Category size overflow")
                                })?;
                        }
                    }
                    let mut category_map = vec![None; column.categories.len()];
                    let mut new_categories = Vec::new();
                    let mut new_category_ids = HashMap::<String, u32>::new();
                    for (index, label) in column.categories.iter().enumerate() {
                        job.check()?;
                        let count = counts[index];
                        if count == 0 {
                            continue;
                        }
                        let available = MAX_TYPED_TRANSFORM_TEXT_BYTES
                            .saturating_sub(text_bytes.saturating_sub(old_bytes[index]));
                        let max_bytes_per_cell = available / count;
                        let transformed = transform(label, max_bytes_per_cell)?;
                        let per_cell_bytes = safe_text_len(&transformed);
                        let transformed_bytes =
                            per_cell_bytes.checked_mul(count).ok_or_else(|| {
                                Error::new(ErrorKind::Limit, "Category size overflow")
                            })?;
                        text_bytes = text_bytes
                            .checked_sub(old_bytes[index])
                            .and_then(|size| size.checked_add(transformed_bytes))
                            .filter(|size| *size <= MAX_TYPED_TRANSFORM_TEXT_BYTES)
                            .ok_or_else(|| {
                                Error::new(
                                    ErrorKind::Limit,
                                    "Transformed table exceeds 32 MiB of cell text",
                                )
                            })?;
                        let id = if let Some(id) = new_category_ids.get(&transformed) {
                            *id
                        } else {
                            let id = u32::try_from(new_categories.len()).map_err(|_| {
                                Error::new(ErrorKind::Limit, "Too many categorical values")
                            })?;
                            new_categories.push(transformed.clone());
                            new_category_ids.insert(transformed, id);
                            id
                        };
                        category_map[index] = Some(id);
                    }
                    let mut values = Vec::with_capacity(self.rows);
                    let mut raw_text = Vec::with_capacity(self.rows);
                    for (value, raw) in column.values.iter().zip(&column.raw_text) {
                        job.check()?;
                        match value {
                            Scalar::Null => {
                                values.push(Scalar::Null);
                                raw_text.push(raw.clone());
                            }
                            Scalar::Categorical(index) => {
                                let mapped = category_map
                                    .get(*index as usize)
                                    .and_then(|value| *value)
                                    .ok_or_else(|| Error::input("Invalid categorical value"))?;
                                values.push(Scalar::Categorical(mapped));
                                raw_text.push(None);
                            }
                            _ => {
                                return Err(Error::input(
                                    "Typed categorical column contains an incompatible scalar",
                                ));
                            }
                        }
                    }
                    (values, raw_text, new_categories)
                }
                _ => unreachable!("text column type was validated"),
            }
        };
        let column = &mut self.columns[column_index];
        column.values = values;
        column.raw_text = raw_text;
        column.categories = categories;
        Ok(())
    }

    fn serialized_text_bytes(&self, job: &Job) -> Result<usize> {
        let mut bytes = self
            .columns
            .iter()
            .try_fold(0usize, |total, column| total.checked_add(column.name.len()))
            .ok_or_else(|| Error::new(ErrorKind::Limit, "Typed text size overflow"))?;
        for column in &self.columns {
            for (value, raw_text) in column.values.iter().zip(&column.raw_text) {
                job.check()?;
                bytes = bytes
                    .checked_add(scalar_text(value, &column.categories, raw_text.as_deref()).len())
                    .filter(|size| *size <= MAX_TYPED_TRANSFORM_TEXT_BYTES)
                    .ok_or_else(|| {
                        Error::new(ErrorKind::Limit, "Typed table exceeds 32 MiB of cell text")
                    })?;
            }
        }
        Ok(bytes)
    }

    /// Filter a numeric column by a finite real threshold. Integer columns are
    /// rejected outside the exact f64 integer range rather than silently
    /// rounding values during comparison.
    pub(crate) fn filter_number(
        &mut self,
        name: &str,
        comparison: TypedComparison,
        threshold: f64,
        job: &Job,
    ) -> Result<()> {
        if !threshold.is_finite() {
            return Err(Error::input("Numeric filter threshold must be finite"));
        }
        let index = self.column_index(name)?;
        let column = &self.columns[index];
        if !matches!(
            column.kind,
            ColumnType::Int64 | ColumnType::UInt64 | ColumnType::Float64
        ) {
            return Err(Error::input(format!(
                "Numeric filter column {name:?} must have an integer or floating-point type"
            )));
        }
        let mut keep = Vec::with_capacity(self.rows);
        for value in &column.values {
            job.check()?;
            let ordering = match value {
                Scalar::Null => None,
                Scalar::Float64(value) => value.partial_cmp(&threshold),
                Scalar::Int64(value) if value.unsigned_abs() <= MAX_EXACT_FLOAT64_INTEGER => {
                    (*value as f64).partial_cmp(&threshold)
                }
                Scalar::UInt64(value) if *value <= MAX_EXACT_FLOAT64_INTEGER => {
                    (*value as f64).partial_cmp(&threshold)
                }
                Scalar::Int64(_) | Scalar::UInt64(_) => {
                    return Err(Error::input(format!(
                        "Numeric comparison for {name:?} exceeds the exact floating-point range"
                    )));
                }
                _ => {
                    return Err(Error::input(
                        "Typed numeric column contains an invalid value",
                    ));
                }
            };
            keep.push(ordering.is_some_and(|ordering| match comparison {
                TypedComparison::Eq => ordering == std::cmp::Ordering::Equal,
                TypedComparison::Ne => ordering != std::cmp::Ordering::Equal,
                TypedComparison::Lt => ordering == std::cmp::Ordering::Less,
                TypedComparison::Lte => ordering != std::cmp::Ordering::Greater,
                TypedComparison::Gt => ordering == std::cmp::Ordering::Greater,
                TypedComparison::Gte => ordering != std::cmp::Ordering::Less,
            }));
        }
        self.retain_rows(&keep, job)
    }

    /// Keep rows by a type-aware literal comparison. Nulls match only `eq` with a null literal.
    pub(crate) fn filter_compare(
        &mut self,
        name: &str,
        comparison: TypedComparison,
        literal: &str,
        job: &Job,
    ) -> Result<()> {
        let index = self.column_index(name)?;
        let column = &self.columns[index];
        let expected = parse_filter_value(column, literal)?;
        let mut keep = Vec::with_capacity(self.rows);
        for value in &column.values {
            job.check()?;
            let value_is_null = matches!(value, Scalar::Null);
            let literal_is_null = matches!(&expected, &Scalar::Null);
            let retain = if value_is_null || literal_is_null {
                matches!(comparison, TypedComparison::Eq) && value_is_null && literal_is_null
            } else {
                let ordering = compare_scalar(column, value, &expected)?;
                match comparison {
                    TypedComparison::Eq => ordering == std::cmp::Ordering::Equal,
                    TypedComparison::Ne => ordering != std::cmp::Ordering::Equal,
                    TypedComparison::Lt => ordering == std::cmp::Ordering::Less,
                    TypedComparison::Lte => ordering != std::cmp::Ordering::Greater,
                    TypedComparison::Gt => ordering == std::cmp::Ordering::Greater,
                    TypedComparison::Gte => ordering != std::cmp::Ordering::Less,
                }
            };
            keep.push(retain);
        }
        self.retain_rows(&keep, job)
    }

    pub(crate) fn derive_numeric_column(
        &mut self,
        name: String,
        expression: &NumericExpr,
        metadata: ColumnMetadata,
        job: &Job,
    ) -> Result<()> {
        if name.trim().is_empty()
            || name.chars().count() > MAX_METADATA_CHARS
            || name.chars().any(char::is_control)
            || self.columns.iter().any(|column| column.name == name)
        {
            return Err(Error::input(
                "Derived column name must be printable, unique and at most 256 characters",
            ));
        }
        if self.columns.len() >= MAX_COLS
            || self
                .rows
                .saturating_mul(self.columns.len().saturating_add(1))
                > MAX_CELLS
        {
            return Err(Error::new(
                ErrorKind::Limit,
                "Derived column would exceed the typed table limits",
            ));
        }
        validate_metadata(&metadata)?;
        let mut nodes = 0;
        validate_numeric_expression(expression, self, 1, &mut nodes)?;
        let mut values = Vec::with_capacity(self.rows);
        for row in 0..self.rows {
            job.check()?;
            let value = evaluate_numeric_expression(expression, self, row).map_err(|error| {
                Error::new(
                    error.kind,
                    format!(
                        "Numeric expression failed on row {}: {}",
                        row + 1,
                        error.message
                    ),
                )
            })?;
            values.push(value.map_or(Scalar::Null, Scalar::Float64));
        }
        self.columns.push(Column {
            name,
            kind: ColumnType::Float64,
            values,
            raw_text: vec![None; self.rows],
            categories: Vec::new(),
            metadata,
        });
        Ok(())
    }

    pub(crate) fn derive_boolean_column(
        &mut self,
        name: String,
        expression: &BooleanExpr,
        metadata: ColumnMetadata,
        job: &Job,
    ) -> Result<()> {
        validate_column_name(&name)?;
        if self.columns.iter().any(|column| column.name == name) {
            return Err(Error::input("Derived column name must be unique"));
        }
        if self.columns.len() >= MAX_COLS
            || self
                .rows
                .saturating_mul(self.columns.len().saturating_add(1))
                > MAX_CELLS
        {
            return Err(Error::new(
                ErrorKind::Limit,
                "Derived column would exceed the typed table limits",
            ));
        }
        validate_metadata(&metadata)?;
        let mut nodes = 0;
        validate_boolean_expression(expression, self, 1, &mut nodes)?;
        let mut values = Vec::with_capacity(self.rows);
        for row in 0..self.rows {
            job.check()?;
            let value = evaluate_boolean_expression(expression, self, row).map_err(|error| {
                Error::new(
                    error.kind,
                    format!(
                        "Boolean expression failed on row {}: {}",
                        row + 1,
                        error.message
                    ),
                )
            })?;
            values.push(value.map_or(Scalar::Null, Scalar::Boolean));
        }
        self.columns.push(Column {
            name,
            kind: ColumnType::Boolean,
            values,
            raw_text: vec![None; self.rows],
            categories: Vec::new(),
            metadata,
        });
        Ok(())
    }

    /// Filter all rows using a typed, null-aware boolean expression. Unknown
    /// (null) predicates are excluded, matching standard SQL WHERE semantics.
    pub(crate) fn filter_expression(&mut self, expression: &BooleanExpr, job: &Job) -> Result<()> {
        let mut nodes = 0;
        validate_boolean_expression(expression, self, 1, &mut nodes)?;
        let mut keep = Vec::with_capacity(self.rows);
        for row in 0..self.rows {
            job.check()?;
            keep.push(evaluate_boolean_expression(expression, self, row)? == Some(true));
        }
        self.retain_rows(&keep, job)
    }

    pub(crate) fn derive_string_column(
        &mut self,
        name: String,
        expression: &StringExpr,
        metadata: ColumnMetadata,
        job: &Job,
    ) -> Result<()> {
        validate_column_name(&name)?;
        if self.columns.iter().any(|column| column.name == name) {
            return Err(Error::input("Derived column name must be unique"));
        }
        if self.columns.len() >= MAX_COLS
            || self
                .rows
                .saturating_mul(self.columns.len().saturating_add(1))
                > MAX_CELLS
        {
            return Err(Error::new(
                ErrorKind::Limit,
                "Derived column would exceed the typed table limits",
            ));
        }
        validate_metadata(&metadata)?;
        let mut nodes = 0;
        validate_string_expression(expression, self, 1, &mut nodes)?;
        let mut values = Vec::with_capacity(self.rows);
        let mut total_bytes = 0usize;
        for row in 0..self.rows {
            job.check()?;
            let value =
                evaluate_string_expression(expression, self, row, MAX_STRING_EXPRESSION_CELL_BYTES)
                    .map_err(|error| {
                        Error::new(
                            error.kind,
                            format!(
                                "String expression failed on row {}: {}",
                                row + 1,
                                error.message
                            ),
                        )
                    })?;
            if let Some(text) = &value {
                total_bytes = total_bytes
                    .checked_add(text.len())
                    .filter(|size| *size <= MAX_TYPED_TRANSFORM_TEXT_BYTES)
                    .ok_or_else(|| {
                        Error::new(
                            ErrorKind::Limit,
                            "String expression result exceeds the 32 MiB text limit",
                        )
                    })?;
            }
            values.push(value.map_or(Scalar::Null, Scalar::String));
        }
        self.columns.push(Column {
            name,
            kind: ColumnType::String,
            values,
            raw_text: vec![None; self.rows],
            categories: Vec::new(),
            metadata,
        });
        Ok(())
    }

    /// Rename a column without changing its physical type, values or metadata.
    pub(crate) fn rename_column(&mut self, old: &str, new: String) -> Result<()> {
        let index = self.column_index(old)?;
        validate_column_name(&new)?;
        if self
            .columns
            .iter()
            .enumerate()
            .any(|(i, column)| i != index && column.name == new)
        {
            return Err(Error::input("Renamed column must have a unique name"));
        }
        self.columns[index].name = new;
        Ok(())
    }

    /// Rename multiple columns atomically while preserving values and metadata.
    pub(crate) fn rename_columns(
        &mut self,
        mapping: &std::collections::BTreeMap<String, String>,
    ) -> Result<()> {
        for old in mapping.keys() {
            self.column_index(old)?;
        }
        let mut names = std::collections::HashSet::with_capacity(self.columns.len());
        let proposed = self
            .columns
            .iter()
            .map(|column| {
                let name = mapping
                    .get(&column.name)
                    .cloned()
                    .unwrap_or_else(|| column.name.clone());
                validate_column_name(&name)?;
                if !names.insert(name.clone()) {
                    return Err(Error::input(
                        "Renamed columns must have unique names; no partial rename was applied",
                    ));
                }
                Ok(name)
            })
            .collect::<Result<Vec<_>>>()?;
        for (column, name) in self.columns.iter_mut().zip(proposed) {
            column.name = name;
        }
        Ok(())
    }

    /// Drop named columns while retaining source order and at least one column.
    pub(crate) fn drop_columns(&mut self, names: &[String], job: &Job) -> Result<()> {
        if names.is_empty() {
            return Err(Error::input("Select at least one column to drop"));
        }
        let mut dropped = std::collections::HashSet::with_capacity(names.len());
        for name in names {
            job.check()?;
            self.column_index(name)?;
            if !dropped.insert(name.as_str()) {
                return Err(Error::input("A column was selected more than once"));
            }
        }
        if dropped.len() >= self.columns.len() {
            return Err(Error::input("At least one typed column must remain"));
        }
        self.columns
            .retain(|column| !dropped.contains(column.name.as_str()));
        Ok(())
    }

    /// Add a checked signed integer row index without changing existing columns.
    pub(crate) fn add_index_column(&mut self, name: String, start: i64, job: &Job) -> Result<()> {
        self.validate_new_column(&name)?;
        let mut values = Vec::with_capacity(self.rows);
        for row in 0..self.rows {
            job.check()?;
            let offset = i64::try_from(row)
                .map_err(|_| Error::new(ErrorKind::Limit, "Index exceeds signed integer range"))?;
            let value = start.checked_add(offset).ok_or_else(|| {
                Error::input(format!(
                    "Index column overflows signed integer at row {}",
                    row + 1
                ))
            })?;
            values.push(Scalar::Int64(value));
        }
        self.columns.push(Column {
            name,
            kind: ColumnType::Int64,
            values,
            raw_text: vec![None; self.rows],
            categories: Vec::new(),
            metadata: ColumnMetadata::default(),
        });
        Ok(())
    }

    /// Add a constant column using inferred or explicitly requested scalar type.
    pub(crate) fn add_constant_column(
        &mut self,
        name: String,
        literal: &str,
        requested_type: Option<ColumnType>,
        job: &Job,
    ) -> Result<()> {
        self.validate_new_column(&name)?;
        let kind = requested_type.unwrap_or_else(|| infer_type(&[literal]));
        let (one_value, categories) = convert_column(&name, kind, &[literal], job)?;
        let value = one_value
            .first()
            .cloned()
            .ok_or_else(|| Error::input("Constant column has no value"))?;
        let raw = preserved_raw_text(literal, &value);
        let values = (0..self.rows)
            .map(|_| {
                job.check()?;
                Ok(value.clone())
            })
            .collect::<Result<Vec<_>>>()?;
        self.columns.push(Column {
            name,
            kind,
            values,
            raw_text: vec![raw; self.rows],
            categories,
            metadata: ColumnMetadata::default(),
        });
        Ok(())
    }

    fn validate_new_column(&self, name: &str) -> Result<()> {
        validate_column_name(name)?;
        if self.columns.len() >= MAX_COLS
            || self
                .rows
                .saturating_mul(self.columns.len().saturating_add(1))
                > MAX_CELLS
        {
            return Err(Error::new(
                ErrorKind::Limit,
                "Added column would exceed the typed table limits",
            ));
        }
        if self.columns.iter().any(|column| column.name == name) {
            return Err(Error::input("Added column name must be unique"));
        }
        Ok(())
    }

    /// Join typed tables with type-aware keys; null keys never match. Outer
    /// joins preserve unmatched rows while missing-side columns remain
    /// explicitly nullable. The right key remains omitted for compatibility
    /// with the existing join output contract.
    pub(crate) fn join(
        mut self,
        right: TypedTable,
        left_key: &str,
        right_key: &str,
        kind: crate::join::Kind,
        job: &Job,
    ) -> Result<Self> {
        let left_index = self.column_index(left_key)?;
        let right_index = right.column_index(right_key)?;
        let left_column = &self.columns[left_index];
        let right_column = &right.columns[right_index];
        if left_column.kind != right_column.kind {
            return Err(Error::input(
                "Join keys must have the same typed column type",
            ));
        }
        if left_column.kind == ColumnType::DateTime {
            validate_datetime_ordering(left_column)?;
            validate_datetime_ordering(right_column)?;
            let left_aware = left_column.values.iter().find_map(|value| match value {
                Scalar::DateTime(value) => Some(value.offset_minutes.is_some()),
                _ => None,
            });
            let right_aware = right_column.values.iter().find_map(|value| match value {
                Scalar::DateTime(value) => Some(value.offset_minutes.is_some()),
                _ => None,
            });
            if left_aware.is_some() && right_aware.is_some() && left_aware != right_aware {
                return Err(Error::input(
                    "Join datetime keys have different timezone semantics",
                ));
            }
        }

        let mut names = self
            .columns
            .iter()
            .map(|column| column.name.clone())
            .collect::<Vec<_>>();
        let right_columns = right
            .columns
            .iter()
            .enumerate()
            .filter(|(index, _)| *index != right_index)
            .map(|(_, column)| column)
            .collect::<Vec<_>>();
        for column in &right_columns {
            let name = format!("right.{}", column.name);
            if names.contains(&name) {
                return Err(Error::input(format!(
                    "Join result column {name:?} conflicts with an existing column"
                )));
            }
            validate_column_name(&name)?;
            names.push(name);
        }
        if names.is_empty() || names.len() > MAX_COLS {
            return Err(Error::new(ErrorKind::Limit, "Joined column limit exceeded"));
        }

        let mut right_index = HashMap::<String, Vec<usize>>::new();
        for (row, value) in right_column.values.iter().enumerate() {
            job.check()?;
            if let Some(key) = typed_join_key(right_column, value)? {
                right_index.entry(key).or_default().push(row);
            }
        }
        let mut left_index = HashMap::<String, Vec<usize>>::new();
        if matches!(kind, crate::join::Kind::Right) {
            for (row, value) in left_column.values.iter().enumerate() {
                job.check()?;
                if let Some(key) = typed_join_key(left_column, value)? {
                    left_index.entry(key).or_default().push(row);
                }
            }
        }

        let mut pairs = Vec::<(Option<usize>, Option<usize>)>::new();
        let max_rows = MAX_CELLS / names.len();
        let mut matched_right = vec![false; right.rows];
        let mut append_pair = |left_row, right_row| -> Result<()> {
            if pairs.len() >= max_rows {
                return Err(Error::new(
                    ErrorKind::Limit,
                    "Typed join exceeds the cell limit",
                ));
            }
            pairs.push((left_row, right_row));
            Ok(())
        };

        if matches!(kind, crate::join::Kind::Right) {
            for (right_row, value) in right_column.values.iter().enumerate() {
                job.check()?;
                let matches =
                    typed_join_key(right_column, value)?.and_then(|key| left_index.get(&key));
                if let Some(matches) = matches {
                    for left_row in matches {
                        append_pair(Some(*left_row), Some(right_row))?;
                        matched_right[right_row] = true;
                    }
                } else {
                    append_pair(None, Some(right_row))?;
                }
            }
        } else {
            for (left_row, value) in left_column.values.iter().enumerate() {
                job.check()?;
                let matches =
                    typed_join_key(left_column, value)?.and_then(|key| right_index.get(&key));
                if let Some(matches) = matches {
                    for right_row in matches {
                        append_pair(Some(left_row), Some(*right_row))?;
                        matched_right[*right_row] = true;
                    }
                } else if matches!(kind, crate::join::Kind::Left | crate::join::Kind::Full) {
                    append_pair(Some(left_row), None)?;
                }
            }
            if matches!(kind, crate::join::Kind::Full) {
                for (right_row, matched) in matched_right.iter().enumerate() {
                    job.check()?;
                    if !matched {
                        append_pair(None, Some(right_row))?;
                    }
                }
            }
        }

        let left_column_count = self.columns.len();
        let mut output_columns = Vec::with_capacity(names.len());
        for (column, name) in self
            .columns
            .drain(..)
            .zip(names.iter().take(left_column_count))
        {
            let mut values = Vec::with_capacity(pairs.len());
            let mut raw_text = Vec::with_capacity(pairs.len());
            for (left_row, _) in &pairs {
                job.check()?;
                if let Some(left_row) = left_row {
                    values.push(column.values[*left_row].clone());
                    raw_text.push(column.raw_text[*left_row].clone());
                } else {
                    values.push(Scalar::Null);
                    raw_text.push(None);
                }
            }
            output_columns.push(Column {
                name: name.clone(),
                values,
                raw_text,
                ..column
            });
        }
        for (column, name) in right_columns
            .into_iter()
            .zip(names.iter().skip(output_columns.len()))
        {
            let mut values = Vec::with_capacity(pairs.len());
            let mut raw_text = Vec::with_capacity(pairs.len());
            for (_, right_row) in &pairs {
                job.check()?;
                if let Some(right_row) = right_row {
                    values.push(column.values[*right_row].clone());
                    raw_text.push(column.raw_text[*right_row].clone());
                } else {
                    values.push(Scalar::Null);
                    raw_text.push(None);
                }
            }
            output_columns.push(Column {
                name: name.clone(),
                values,
                raw_text,
                ..(*column).clone()
            });
        }
        Ok(Self {
            columns: output_columns,
            rows: pairs.len(),
        })
    }

    pub(crate) fn inner_join(
        self,
        right: TypedTable,
        left_key: &str,
        right_key: &str,
        job: &Job,
    ) -> Result<Self> {
        self.join(right, left_key, right_key, crate::join::Kind::Inner, job)
    }

    /// Aggregate one numeric column by typed key, retaining first-seen group order.
    /// Null keys form one group; null values are omitted, and all-null groups yield null.
    pub(crate) fn group_numeric(
        &mut self,
        group_name: &str,
        value_name: &str,
        mean: bool,
        job: &Job,
    ) -> Result<()> {
        struct Accumulator {
            key: Scalar,
            raw_text: Option<String>,
            sum: f64,
            mean: f64,
            count: usize,
        }

        let group_index = self.column_index(group_name)?;
        let value_index = self.column_index(value_name)?;
        let group_column = &self.columns[group_index];
        let value_column = &self.columns[value_index];
        if !matches!(
            value_column.kind,
            ColumnType::Int64 | ColumnType::UInt64 | ColumnType::Float64
        ) {
            return Err(Error::input(format!(
                "Aggregation column {value_name:?} must have a numeric type"
            )));
        }
        let aggregate_name = format!("{}_{}", if mean { "mean" } else { "sum" }, value_name);
        validate_column_name(&aggregate_name)?;
        if aggregate_name == group_name {
            return Err(Error::input(
                "Generated aggregation column conflicts with the group column",
            ));
        }

        let mut lookup = HashMap::<String, usize>::new();
        let mut groups = Vec::<Accumulator>::new();
        for row in 0..self.rows {
            job.check()?;
            let key_value = &group_column.values[row];
            let key = typed_join_key(group_column, key_value)?.unwrap_or_else(|| "n:".into());
            let group_index = if let Some(index) = lookup.get(&key) {
                *index
            } else {
                if groups.len() >= MAX_CELLS / 2 {
                    return Err(Error::new(
                        ErrorKind::Limit,
                        "Grouped output exceeds the typed table cell limit",
                    ));
                }
                let index = groups.len();
                lookup.insert(key, index);
                groups.push(Accumulator {
                    key: key_value.clone(),
                    raw_text: group_column.raw_text[row].clone(),
                    sum: 0.0,
                    mean: 0.0,
                    count: 0,
                });
                index
            };
            let Some(value) =
                scalar_to_f64(value_column, &value_column.values[row]).map_err(|error| {
                    Error::new(
                        error.kind,
                        format!("Aggregation failed on row {}: {}", row + 1, error.message),
                    )
                })?
            else {
                continue;
            };
            let group = &mut groups[group_index];
            let next_count = group.count.checked_add(1).ok_or_else(|| {
                Error::new(
                    ErrorKind::Limit,
                    "Grouped value count exceeds the supported range",
                )
            })?;
            if mean {
                let result = if group.count == 0 {
                    value
                } else {
                    let divisor = next_count as f64;
                    group.mean * (group.count as f64 / divisor) + value / divisor
                };
                group.mean = finite_numeric_result(result).map_err(|error| {
                    Error::new(
                        error.kind,
                        format!("Mean overflow in group on row {}", row + 1),
                    )
                })?;
            } else {
                group.sum = finite_numeric_result(group.sum + value).map_err(|error| {
                    Error::new(
                        error.kind,
                        format!("Sum overflow in group on row {}", row + 1),
                    )
                })?;
            }
            group.count = next_count;
        }

        let mut key_output = group_column.clone();
        key_output.values = groups.iter().map(|group| group.key.clone()).collect();
        key_output.raw_text = groups.iter().map(|group| group.raw_text.clone()).collect();
        let aggregate_values = groups
            .iter()
            .map(|group| {
                if group.count == 0 {
                    Scalar::Null
                } else {
                    Scalar::Float64(if mean { group.mean } else { group.sum })
                }
            })
            .collect::<Vec<_>>();
        let metadata = ColumnMetadata {
            label: Some(aggregate_name.clone()),
            unit: value_column.metadata.unit.clone(),
        };
        validate_metadata(&metadata)?;
        let aggregate_column = Column {
            name: aggregate_name,
            kind: ColumnType::Float64,
            values: aggregate_values,
            raw_text: vec![None; groups.len()],
            categories: Vec::new(),
            metadata,
        };
        *self = Self {
            columns: vec![key_output, aggregate_column],
            rows: groups.len(),
        };
        Ok(())
    }

    /// Standalone command form of grouped sum/mean. Keep the established
    /// `group, n, sum|mean` output shape while using typed keys and values.
    pub(crate) fn group_numeric_operation(
        &mut self,
        group_name: &str,
        value_name: &str,
        mean: bool,
        job: &Job,
    ) -> Result<()> {
        let group_index = self.column_index(group_name)?;
        let value_index = self.column_index(value_name)?;
        let group_column = &self.columns[group_index];
        let value_column = &self.columns[value_index];
        if !matches!(
            value_column.kind,
            ColumnType::Int64 | ColumnType::UInt64 | ColumnType::Float64
        ) {
            return Err(Error::input(format!(
                "Aggregation column {value_name:?} must have a numeric type"
            )));
        }
        let aggregate_name = if mean { "mean" } else { "sum" };
        if [group_name, "n", aggregate_name]
            .iter()
            .enumerate()
            .any(|(index, name)| {
                [group_name, "n", aggregate_name]
                    .iter()
                    .skip(index + 1)
                    .any(|other| name == other)
            })
        {
            return Err(Error::input(
                "Group aggregation output names conflict with the group column",
            ));
        }

        let mut counts = HashMap::<String, i64>::new();
        for row in 0..self.rows {
            job.check()?;
            if scalar_to_f64(value_column, &value_column.values[row])?.is_some() {
                let key = typed_join_key(group_column, &group_column.values[row])?
                    .unwrap_or_else(|| "n:".into());
                let count = counts.entry(key).or_default();
                *count = count.checked_add(1).ok_or_else(|| {
                    Error::new(
                        ErrorKind::Limit,
                        "Grouped value count exceeds the supported range",
                    )
                })?;
            }
        }

        self.group_numeric(group_name, value_name, mean, job)?;
        let group = self.columns[0].clone();
        let mut order = (0..self.rows).collect::<Vec<_>>();
        order.sort_by(|left, right| {
            let label = |row: usize| {
                scalar_text(
                    &group.values[row],
                    &group.categories,
                    group.raw_text[row].as_deref(),
                )
            };
            label(*left).cmp(&label(*right))
        });
        self.reorder_rows(&order, job)?;

        let group = self.columns[0].clone();
        let mut aggregate = self.columns[1].clone();
        let counts = group
            .values
            .iter()
            .map(|value| {
                let key = typed_join_key(&group, value)?.unwrap_or_else(|| "n:".into());
                Ok(Scalar::Int64(*counts.get(&key).unwrap_or(&0)))
            })
            .collect::<Result<Vec<_>>>()?;
        let count_column = Column {
            name: "n".into(),
            kind: ColumnType::Int64,
            values: counts,
            raw_text: vec![None; self.rows],
            categories: Vec::new(),
            metadata: ColumnMetadata {
                label: Some("n".into()),
                unit: None,
            },
        };
        aggregate.name = aggregate_name.into();
        aggregate.metadata.label = Some(aggregate_name.into());
        validate_metadata(&aggregate.metadata)?;
        self.columns = vec![group, count_column, aggregate];
        Ok(())
    }

    /// Build the descriptive grouped-statistics result using typed key and
    /// numeric columns while retaining the established output header contract.
    pub(crate) fn group_summary(
        &self,
        group_name: &str,
        value_name: &str,
        job: &Job,
    ) -> Result<Self> {
        struct Summary {
            key: Scalar,
            raw_text: Option<String>,
            n: i64,
            missing: i64,
            mean: f64,
            m2: f64,
            min: f64,
            max: f64,
        }

        let group_column = &self.columns[self.column_index(group_name)?];
        let value_column = &self.columns[self.column_index(value_name)?];
        if !matches!(
            value_column.kind,
            ColumnType::Null | ColumnType::Int64 | ColumnType::UInt64 | ColumnType::Float64
        ) {
            return Err(Error::input(format!(
                "Summary column {value_name:?} must have a numeric type"
            )));
        }

        let mut lookup = HashMap::<String, usize>::new();
        let mut groups = Vec::<Summary>::new();
        for row in 0..self.rows {
            job.check()?;
            let key_value = &group_column.values[row];
            let key = typed_join_key(group_column, key_value)?.unwrap_or_else(|| "n:".into());
            let group_index = if let Some(index) = lookup.get(&key) {
                *index
            } else {
                if groups.len() >= MAX_CELLS / 7 {
                    return Err(Error::new(
                        ErrorKind::Limit,
                        "Grouped summary exceeds the typed cell limit",
                    ));
                }
                let index = groups.len();
                lookup.insert(key, index);
                groups.push(Summary {
                    key: key_value.clone(),
                    raw_text: group_column.raw_text[row].clone(),
                    n: 0,
                    missing: 0,
                    mean: 0.0,
                    m2: 0.0,
                    min: f64::INFINITY,
                    max: f64::NEG_INFINITY,
                });
                index
            };
            let group = &mut groups[group_index];
            let Some(value) = scalar_to_f64(value_column, &value_column.values[row])? else {
                group.missing = group.missing.checked_add(1).ok_or_else(|| {
                    Error::new(
                        ErrorKind::Limit,
                        "Missing-value count exceeds the supported range",
                    )
                })?;
                continue;
            };
            let next_n = group.n.checked_add(1).ok_or_else(|| {
                Error::new(ErrorKind::Limit, "Group count exceeds the supported range")
            })?;
            let delta = value - group.mean;
            group.mean += delta / next_n as f64;
            group.m2 += delta * (value - group.mean);
            group.min = group.min.min(value);
            group.max = group.max.max(value);
            if !group.mean.is_finite() || !group.m2.is_finite() {
                return Err(Error::input("Numerical overflow in grouped summary"));
            }
            group.n = next_n;
        }

        let mut order = (0..groups.len()).collect::<Vec<_>>();
        order.sort_by(|left, right| {
            let label = |index: usize| {
                let group = &groups[index];
                scalar_text(
                    &group.key,
                    &group_column.categories,
                    group.raw_text.as_deref(),
                )
            };
            label(*left).cmp(&label(*right))
        });
        let groups = order
            .iter()
            .map(|index| &groups[*index])
            .collect::<Vec<_>>();

        let mut group_output = group_column.clone();
        group_output.name = "group".into();
        group_output.values = groups.iter().map(|group| group.key.clone()).collect();
        group_output.raw_text = groups.iter().map(|group| group.raw_text.clone()).collect();
        let count_column = |name: &str, select: fn(&Summary) -> i64| Column {
            name: name.into(),
            kind: ColumnType::Int64,
            values: groups
                .iter()
                .map(|group| Scalar::Int64(select(group)))
                .collect(),
            raw_text: vec![None; groups.len()],
            categories: Vec::new(),
            metadata: ColumnMetadata {
                label: Some(name.into()),
                unit: None,
            },
        };
        let numeric_column =
            |name: &str, unit: Option<String>, select: fn(&Summary) -> Option<f64>| Column {
                name: name.into(),
                kind: ColumnType::Float64,
                values: groups
                    .iter()
                    .map(|group| select(group).map_or(Scalar::Null, Scalar::Float64))
                    .collect(),
                raw_text: vec![None; groups.len()],
                categories: Vec::new(),
                metadata: ColumnMetadata {
                    label: Some(name.into()),
                    unit,
                },
            };
        let columns = vec![
            group_output,
            count_column("n", |group| group.n),
            count_column("missing", |group| group.missing),
            numeric_column("mean", value_column.metadata.unit.clone(), |group| {
                (group.n > 0).then_some(group.mean)
            }),
            numeric_column("sample_sd", value_column.metadata.unit.clone(), |group| {
                (group.n > 1).then(|| (group.m2 / (group.n - 1) as f64).max(0.0).sqrt())
            }),
            numeric_column("min", value_column.metadata.unit.clone(), |group| {
                (group.n > 0).then_some(group.min)
            }),
            numeric_column("max", value_column.metadata.unit.clone(), |group| {
                (group.n > 0).then_some(group.max)
            }),
        ];
        Ok(Self {
            columns,
            rows: groups.len(),
        })
    }

    /// Stable, ascending sort using the typed value; nulls always sort after values.
    pub(crate) fn sort_by(&mut self, name: &str, job: &Job) -> Result<()> {
        self.sort_by_direction(name, false, job)
    }

    /// Stable typed sort that keeps nulls last in both directions.
    pub(crate) fn sort_by_direction(
        &mut self,
        name: &str,
        descending: bool,
        job: &Job,
    ) -> Result<()> {
        let index = self.column_index(name)?;
        let column = &self.columns[index];
        validate_datetime_ordering(column)?;
        let mut order = (0..self.rows).collect::<Vec<_>>();
        let mut cancelled = false;
        let mut comparison_error = None;
        order.sort_by(|left, right| {
            if job.check().is_err() {
                cancelled = true;
                return std::cmp::Ordering::Equal;
            }
            let left_value = &column.values[*left];
            let right_value = &column.values[*right];
            match (left_value, right_value) {
                (Scalar::Null, Scalar::Null) => std::cmp::Ordering::Equal,
                (Scalar::Null, _) => std::cmp::Ordering::Greater,
                (_, Scalar::Null) => std::cmp::Ordering::Less,
                _ => match compare_scalar(column, left_value, right_value) {
                    Ok(ordering) if descending => ordering.reverse(),
                    Ok(ordering) => ordering,
                    Err(error) => {
                        if comparison_error.is_none() {
                            comparison_error = Some(error);
                        }
                        std::cmp::Ordering::Equal
                    }
                },
            }
        });
        if cancelled {
            job.check()?;
        }
        if let Some(error) = comparison_error {
            return Err(error);
        }
        self.reorder_rows(&order, job)
    }

    pub(crate) fn select_columns(&mut self, names: &[String], job: &Job) -> Result<()> {
        if names.is_empty() {
            return Err(Error::input("Select at least one column"));
        }
        let mut selected = Vec::with_capacity(names.len());
        for name in names {
            job.check()?;
            let index = self.column_index(name)?;
            if selected.contains(&index) {
                return Err(Error::input("A column was selected more than once"));
            }
            selected.push(index);
        }
        let old = std::mem::take(&mut self.columns);
        let mut slots = old.into_iter().map(Some).collect::<Vec<_>>();
        self.columns = selected
            .into_iter()
            .map(|index| slots[index].take().expect("selected columns are unique"))
            .collect();
        Ok(())
    }

    pub(crate) fn drop_missing(&mut self, name: &str, job: &Job) -> Result<()> {
        let index = self.column_index(name)?;
        let mut keep = Vec::with_capacity(self.rows);
        for value in &self.columns[index].values {
            job.check()?;
            keep.push(!matches!(value, Scalar::Null));
        }
        self.retain_rows(&keep, job)
    }

    /// Fill null cells with one literal parsed using the column's existing type.
    /// The source spelling is retained for delimited output, while Parquet keeps
    /// the original Arrow type and nullability semantics.
    pub(crate) fn fill_missing(&mut self, name: &str, literal: &str, job: &Job) -> Result<()> {
        if is_missing(literal) {
            return Err(Error::input("Replacement value must not be blank"));
        }
        let index = self.column_index(name)?;
        let column = &mut self.columns[index];
        let mut category_ids = HashMap::with_capacity(column.categories.len());
        for (index, category) in column.categories.iter().enumerate() {
            let id = u32::try_from(index)
                .map_err(|_| Error::new(ErrorKind::Limit, "Too many categories"))?;
            category_ids.insert(category.clone(), id);
        }
        let mut categories = column.categories.clone();
        let replacement = convert_cell(
            &column.name,
            column.kind,
            literal,
            &mut categories,
            &mut category_ids,
        )?;
        if matches!(&replacement, Scalar::Null) {
            return Err(Error::input("Replacement value must not be blank"));
        }
        for row in 0..self.rows {
            job.check()?;
            if matches!(&column.values[row], Scalar::Null) {
                column.values[row] = replacement.clone();
                column.raw_text[row] = Some(literal.to_owned());
            }
        }
        column.categories = categories;
        Ok(())
    }

    /// Propagate the nearest non-null scalar forward or backward without
    /// changing the column type or the original order of any non-null values.
    pub(crate) fn fill_direction(&mut self, name: &str, forward: bool, job: &Job) -> Result<()> {
        let index = self.column_index(name)?;
        let column = &mut self.columns[index];
        let mut previous: Option<(Scalar, Option<String>)> = None;
        if forward {
            for row in 0..self.rows {
                job.check()?;
                if matches!(&column.values[row], Scalar::Null) {
                    if let Some((value, raw)) = &previous {
                        column.values[row] = value.clone();
                        column.raw_text[row] = raw.clone();
                    }
                } else {
                    previous = Some((column.values[row].clone(), column.raw_text[row].clone()));
                }
            }
        } else {
            for row in (0..self.rows).rev() {
                job.check()?;
                if matches!(&column.values[row], Scalar::Null) {
                    if let Some((value, raw)) = &previous {
                        column.values[row] = value.clone();
                        column.raw_text[row] = raw.clone();
                    }
                } else {
                    previous = Some((column.values[row].clone(), column.raw_text[row].clone()));
                }
            }
        }
        Ok(())
    }

    /// Extract finite numeric observations for statistics while preserving null
    /// semantics. Integer-to-float conversion is limited to the exact f64 range
    /// so statistics never silently merge distinct large integer values.
    pub(crate) fn numeric_values(&self, name: &str, job: &Job) -> Result<Vec<f64>> {
        Ok(self
            .numeric_values_with_nulls(name, job)?
            .into_iter()
            .flatten()
            .collect())
    }

    pub(crate) fn drop_rows_any_missing(&mut self, job: &Job) -> Result<()> {
        let mut keep = vec![true; self.rows];
        for column in &self.columns {
            for (row, value) in column.values.iter().enumerate() {
                job.check()?;
                if matches!(value, Scalar::Null) {
                    keep[row] = false;
                }
            }
        }
        self.retain_rows(&keep, job)
    }

    pub(crate) fn head_rows(&mut self, count: usize, job: &Job) -> Result<()> {
        if count > MAX_CELLS {
            return Err(Error::new(
                ErrorKind::Limit,
                "Row window exceeds the 500,000-row limit",
            ));
        }
        let count = count.min(self.rows);
        self.reorder_rows(&(0..count).collect::<Vec<_>>(), job)
    }

    pub(crate) fn tail_rows(&mut self, count: usize, job: &Job) -> Result<()> {
        if count > MAX_CELLS {
            return Err(Error::new(
                ErrorKind::Limit,
                "Row window exceeds the 500,000-row limit",
            ));
        }
        let start = self.rows.saturating_sub(count);
        self.reorder_rows(&(start..self.rows).collect::<Vec<_>>(), job)
    }

    pub(crate) fn reverse_rows(&mut self, job: &Job) -> Result<()> {
        self.reorder_rows(&(0..self.rows).rev().collect::<Vec<_>>(), job)
    }

    /// Keep the first occurrence of each typed key. Nulls compare equal for
    /// deduplication; categorical values compare by label, not dictionary id.
    pub(crate) fn deduplicate_rows(&mut self, names: Option<&[String]>, job: &Job) -> Result<()> {
        let selected = match names {
            Some([]) => {
                return Err(Error::input("Select at least one duplicate key column"));
            }
            Some(names) => {
                let mut indexes = Vec::with_capacity(names.len());
                for name in names {
                    let index = self.column_index(name)?;
                    if indexes.contains(&index) {
                        return Err(Error::input("A duplicate key column was selected twice"));
                    }
                    indexes.push(index);
                }
                indexes
            }
            None => (0..self.columns.len()).collect(),
        };
        let mut buckets = HashMap::<u64, Vec<usize>>::new();
        let hash_builder = std::collections::hash_map::RandomState::new();
        let mut keep = vec![false; self.rows];
        for (row, keep_row) in keep.iter_mut().enumerate() {
            job.check()?;
            let mut hasher = hash_builder.build_hasher();
            for &column_index in &selected {
                let column = &self.columns[column_index];
                typed_join_key(column, &column.values[row])?.hash(&mut hasher);
            }
            let hash = hasher.finish();
            let candidates = buckets.entry(hash).or_default();
            let duplicate = candidates.iter().copied().any(|candidate| {
                selected.iter().all(|&column_index| {
                    self.columns[column_index].values[row]
                        == self.columns[column_index].values[candidate]
                })
            });
            if !duplicate {
                *keep_row = true;
                candidates.push(row);
            }
        }
        self.retain_rows(&keep, job)
    }

    fn column_index(&self, name: &str) -> Result<usize> {
        self.columns
            .iter()
            .position(|column| column.name == name)
            .ok_or_else(|| Error::input(format!("Column {name:?} not found")))
    }

    fn retain_rows(&mut self, keep: &[bool], job: &Job) -> Result<()> {
        if keep.len() != self.rows {
            return Err(Error::input("Typed row selection has an invalid length"));
        }
        for column in &mut self.columns {
            let mut values = Vec::with_capacity(keep.iter().filter(|value| **value).count());
            let mut raw_text = Vec::with_capacity(values.capacity());
            for (index, (value, raw)) in column
                .values
                .drain(..)
                .zip(column.raw_text.drain(..))
                .enumerate()
            {
                job.check()?;
                if keep[index] {
                    values.push(value);
                    raw_text.push(raw);
                }
            }
            column.values = values;
            column.raw_text = raw_text;
        }
        self.rows = keep.iter().filter(|retain| **retain).count();
        Ok(())
    }

    fn reorder_rows(&mut self, order: &[usize], job: &Job) -> Result<()> {
        if order.iter().any(|index| *index >= self.rows) {
            return Err(Error::input("Typed row order contains an invalid index"));
        }
        for column in &mut self.columns {
            let old = std::mem::take(&mut column.values);
            let mut slots = old.into_iter().map(Some).collect::<Vec<_>>();
            let old_missing = std::mem::take(&mut column.raw_text);
            let mut missing_slots = old_missing.into_iter().map(Some).collect::<Vec<_>>();
            let mut reordered = Vec::with_capacity(order.len());
            let mut reordered_missing = Vec::with_capacity(order.len());
            for index in order {
                job.check()?;
                reordered.push(
                    slots[*index].take().ok_or_else(|| {
                        Error::input("Typed row order contains a duplicate index")
                    })?,
                );
                reordered_missing.push(
                    missing_slots[*index].take().ok_or_else(|| {
                        Error::input("Typed row order contains a duplicate index")
                    })?,
                );
            }
            column.values = reordered;
            column.raw_text = reordered_missing;
        }
        self.rows = order.len();
        Ok(())
    }

    pub(crate) fn schema_report(&self) -> serde_json::Value {
        let columns = self
            .columns
            .iter()
            .map(|column| {
                let missing = column
                    .values
                    .iter()
                    .filter(|value| matches!(value, Scalar::Null))
                    .count();
                serde_json::json!({
                    "name": &column.name,
                    "type": column.kind,
                    "nullable": missing > 0,
                    "missing": missing,
                    "categories": (column.kind == ColumnType::Categorical)
                        .then_some(column.categories.len()),
                    "example": column.values.iter().find_map(|value| value_json(value, &column.categories)),
                    "label": column.metadata.label.as_deref(),
                    "unit": column.metadata.unit.as_deref(),
                })
            })
            .collect::<Vec<_>>();
        serde_json::json!({
            "schema_version": 1,
            "rows": self.rows,
            "columns": columns,
            "missing_semantics": "empty or whitespace-only cells are null; other text is preserved",
        })
    }

    /// Apply a typed, dataset-wide table query and return only its requested page.
    pub(crate) fn workspace_query_report(
        &mut self,
        query: WorkspaceQuery,
        job: &Job,
    ) -> Result<serde_json::Value> {
        let source_rows = self.rows;
        for filter in &query.filters {
            job.check()?;
            self.filter_compare(&filter.column, filter.comparison, &filter.value, job)?;
        }
        let sort_plan = workspace_sort_plan(&query, &self.columns)?;
        for (index, descending) in sort_plan.into_iter().rev() {
            job.check()?;
            let name = self.columns[index].name.clone();
            self.sort_by_direction(&name, descending, job)?;
        }
        let limit = query.limit.unwrap_or(MAX_WORKSPACE_PAGE_ROWS);
        let mut report = self.workspace_page_report(query.offset, limit, job)?;
        let object = report
            .as_object_mut()
            .ok_or_else(|| Error::input("Unable to construct table query report"))?;
        object.insert("source_rows".into(), serde_json::json!(source_rows));
        object.insert(
            "dataset_filtered".into(),
            serde_json::json!(!query.filters.is_empty()),
        );
        object.insert(
            "dataset_sort_column".into(),
            query
                .sort
                .as_ref()
                .or_else(|| query.sort_keys.first())
                .map_or(serde_json::Value::Null, |sort| {
                    serde_json::json!(sort.column)
                }),
        );
        object.insert(
            "dataset_sort_descending".into(),
            serde_json::json!(query
                .sort
                .as_ref()
                .or_else(|| query.sort_keys.first())
                .is_some_and(|sort| sort.descending)),
        );
        object.insert(
            "dataset_sort_keys".into(),
            serde_json::json!(query
                .sort
                .iter()
                .chain(query.sort_keys.iter())
                .map(|sort| {
                    serde_json::json!({"column": sort.column, "descending": sort.descending})
                })
                .collect::<Vec<_>>()),
        );
        Ok(report)
    }

    /// Apply a bounded materialized query while retaining source-row identities.
    /// This is used by the native editor's filtered/sorted view so edits still
    /// address the original Parquet record, not its position in the view.
    pub(crate) fn workspace_query_report_with_source_rows(
        &mut self,
        query: WorkspaceQuery,
        job: &Job,
    ) -> Result<serde_json::Value> {
        let identities = (0..self.rows)
            .map(|row| {
                u64::try_from(row)
                    .map_err(|_| Error::new(ErrorKind::Limit, "Source row identity overflow"))
            })
            .collect::<Result<Vec<_>>>()?;
        self.workspace_query_report_with_identities(query, identities, job)
    }

    /// Apply a pending native-editor overlay before filtering, sorting and
    /// pagination. The editor currently uses the existing bounded materialized
    /// table path; this method does not claim general out-of-core editing.
    pub(crate) fn workspace_editor_query_report(
        &mut self,
        query: WorkspaceEditorQueryRequest,
        job: &Job,
    ) -> Result<serde_json::Value> {
        let source_rows = self.rows;
        let base_columns = self.columns.len();
        if source_rows.saturating_mul(base_columns) > MAX_CELLS {
            return Err(Error::new(
                ErrorKind::Limit,
                "Filtered editor views exceed the typed materialization limit",
            ));
        }

        let mut identities = (0..source_rows)
            .map(|row| {
                u64::try_from(row)
                    .map_err(|_| Error::new(ErrorKind::Limit, "Source row identity overflow"))
            })
            .collect::<Result<Vec<_>>>()?;
        let mut seen_edits = std::collections::HashSet::new();
        let added_ids = query
            .overlay
            .added_columns
            .iter()
            .map(|column| column.id)
            .collect::<std::collections::HashSet<_>>();
        if added_ids.len() != query.overlay.added_columns.len() {
            return Err(Error::input(
                "Editor overlay repeats an added-column identity",
            ));
        }

        for edit in &query.overlay.edits {
            job.check()?;
            if !seen_edits.insert((edit.source_row, edit.column.as_str())) {
                return Err(Error::input("Editor overlay repeats a cell identity"));
            }
            if edit.source_row >= INSERTED_EDITOR_ROW_ID
                && !query
                    .overlay
                    .inserted_rows
                    .iter()
                    .any(|row| row.id == edit.source_row)
            {
                return Err(Error::input(
                    "Editor overlay references an unknown inserted-row identity",
                ));
            }
            if edit.source_row < INSERTED_EDITOR_ROW_ID && edit.source_row >= source_rows as u64 {
                return Err(Error::input(
                    "Editor overlay references an unknown source-row identity",
                ));
            }
            if edit.source_row < source_rows as u64 {
                if let Some(column_id) = edit
                    .column
                    .strip_prefix("\u{001f}localwright-added-column:")
                {
                    let id = column_id.parse::<u64>().map_err(|_| {
                        Error::input("Editor overlay has an invalid added-column identity")
                    })?;
                    if !added_ids.contains(&id) {
                        return Err(Error::input(
                            "Editor overlay references an inactive added column",
                        ));
                    }
                } else {
                    let column_index = self.column_index(&edit.column)?;
                    let column = &mut self.columns[column_index];
                    column.values[edit.source_row as usize] =
                        workspace_editor_scalar(&edit.value, column.kind, &mut column.categories)?;
                    column.raw_text[edit.source_row as usize] = None;
                }
            }
        }

        let removed = query
            .overlay
            .removed_rows
            .iter()
            .copied()
            .collect::<std::collections::HashSet<_>>();
        if removed.len() != query.overlay.removed_rows.len() {
            return Err(Error::input(
                "Editor overlay repeats a removed-row identity",
            ));
        }
        let mut inserted = std::collections::HashMap::new();
        let mut children = std::collections::HashMap::<Option<u64>, Vec<u64>>::new();
        for row in &query.overlay.inserted_rows {
            if row.id < INSERTED_EDITOR_ROW_ID
                || row.values.len() != base_columns
                || inserted.insert(row.id, row).is_some()
            {
                return Err(Error::input(
                    "Editor overlay contains an invalid inserted row",
                ));
            }
            children.entry(row.after_row).or_default().push(row.id);
        }
        for siblings in children.values_mut() {
            siblings.sort_unstable();
        }
        for row in &query.overlay.inserted_rows {
            if row.after_row.is_some_and(|parent| {
                parent < INSERTED_EDITOR_ROW_ID && parent >= source_rows as u64
                    || parent >= INSERTED_EDITOR_ROW_ID && !inserted.contains_key(&parent)
            }) {
                return Err(Error::input(
                    "Editor insertion anchor is outside the source project",
                ));
            }
        }

        // Added columns are temporarily present while the query runs so their
        // values can participate in typed filters and sorting. They are
        // removed from the returned report; the native editor renders them
        // from its same validated overlay after loading the page.
        for added in &query.overlay.added_columns {
            validate_column_name(&added.name)?;
            if self.columns.iter().any(|column| column.name == added.name) {
                return Err(Error::input(
                    "Added-column name conflicts with the source schema",
                ));
            }
            let mut categories = Vec::new();
            let default =
                workspace_editor_scalar(&added.default_value, added.kind, &mut categories)?;
            if !added.nullable && matches!(default, Scalar::Null) {
                return Err(Error::input(
                    "A non-nullable added column requires a default value",
                ));
            }
            self.columns.push(Column {
                name: added.name.clone(),
                kind: added.kind,
                values: vec![default; source_rows],
                raw_text: vec![None; source_rows],
                categories,
                metadata: ColumnMetadata::default(),
            });
        }

        let mut edit_added_columns =
            std::collections::HashMap::<(u64, u64), &WorkspaceEditorValue>::new();
        for edit in &query.overlay.edits {
            let Some(suffix) = edit
                .column
                .strip_prefix("\u{001f}localwright-added-column:")
            else {
                continue;
            };
            let column_id = suffix
                .parse::<u64>()
                .map_err(|_| Error::input("Editor overlay has an invalid added-column identity"))?;
            if !added_ids.contains(&column_id)
                || edit_added_columns
                    .insert((edit.source_row, column_id), &edit.value)
                    .is_some()
            {
                return Err(Error::input(
                    "Editor overlay has a duplicate or inactive added-column edit",
                ));
            }
        }
        for added in &query.overlay.added_columns {
            let index = self.column_index(&added.name)?;
            for row in 0..source_rows {
                if let Some(value) = edit_added_columns.get(&(row as u64, added.id)) {
                    let column = &mut self.columns[index];
                    column.values[row] =
                        workspace_editor_scalar(value, column.kind, &mut column.categories)?;
                }
            }
        }

        let mut insertion_values = std::collections::HashMap::<u64, Vec<Scalar>>::new();
        for row in &query.overlay.inserted_rows {
            let mut values = row
                .values
                .iter()
                .enumerate()
                .map(|(index, value)| {
                    workspace_editor_scalar(
                        value,
                        self.columns[index].kind,
                        &mut self.columns[index].categories,
                    )
                })
                .collect::<Result<Vec<_>>>()?;
            for added in &query.overlay.added_columns {
                let column_index = self
                    .columns
                    .iter()
                    .position(|column| column.name == added.name)
                    .ok_or_else(|| Error::input("Added-column query schema is incomplete"))?;
                let column = &mut self.columns[column_index];
                values.push(workspace_editor_scalar(
                    &added.default_value,
                    column.kind,
                    &mut column.categories,
                )?);
            }
            insertion_values.insert(row.id, values);
        }
        for edit in &query.overlay.edits {
            if edit.source_row < INSERTED_EDITOR_ROW_ID {
                continue;
            }
            let inserted_values = insertion_values
                .get_mut(&edit.source_row)
                .ok_or_else(|| Error::input("Editor overlay references an unknown inserted row"))?;
            let index = if let Some(suffix) = edit
                .column
                .strip_prefix("\u{001f}localwright-added-column:")
            {
                let id = suffix
                    .parse::<u64>()
                    .map_err(|_| Error::input("Invalid added-column identity"))?;
                base_columns
                    + query
                        .overlay
                        .added_columns
                        .iter()
                        .position(|column| column.id == id)
                        .ok_or_else(|| {
                            Error::input("Editor overlay references an inactive added column")
                        })?
            } else {
                self.column_index(&edit.column)?
            };
            let kind = self
                .columns
                .get(index)
                .map(|column| column.kind)
                .ok_or_else(|| Error::input("Editor overlay column is outside the schema"))?;
            inserted_values[index] =
                workspace_editor_scalar(&edit.value, kind, &mut self.columns[index].categories)?;
        }

        let mut order = Vec::<(usize, u64)>::with_capacity(source_rows + inserted.len());
        let mut visited = std::collections::HashSet::new();
        fn emit_inserted(
            id: u64,
            inserted: &std::collections::HashMap<u64, &WorkspaceEditorInsertedRow>,
            children: &std::collections::HashMap<Option<u64>, Vec<u64>>,
            removed: &std::collections::HashSet<u64>,
            visited: &mut std::collections::HashSet<u64>,
            order: &mut Vec<(usize, u64)>,
            source_rows: usize,
        ) -> Result<()> {
            if !visited.insert(id) {
                return Err(Error::input(
                    "Editor insertion anchors contain a cycle or duplicate identity",
                ));
            }
            if !removed.contains(&id) {
                let index =
                    source_rows + inserted.keys().filter(|candidate| **candidate < id).count();
                order.push((index, id));
            }
            if let Some(descendants) = children.get(&Some(id)) {
                for child in descendants {
                    emit_inserted(
                        *child,
                        inserted,
                        children,
                        removed,
                        visited,
                        order,
                        source_rows,
                    )?;
                }
            }
            Ok(())
        }
        for source_id in 0..source_rows as u64 {
            if !removed.contains(&source_id) {
                order.push((source_id as usize, source_id));
            }
            if let Some(descendants) = children.get(&Some(source_id)) {
                for child in descendants {
                    emit_inserted(
                        *child,
                        &inserted,
                        &children,
                        &removed,
                        &mut visited,
                        &mut order,
                        source_rows,
                    )?;
                }
            }
        }
        if let Some(roots) = children.get(&None) {
            for root in roots {
                emit_inserted(
                    *root,
                    &inserted,
                    &children,
                    &removed,
                    &mut visited,
                    &mut order,
                    source_rows,
                )?;
            }
        }
        if visited.len() != inserted.len() {
            return Err(Error::input(
                "Editor insertion anchors reference a missing parent or cycle",
            ));
        }

        let mut appended = Vec::<Vec<Scalar>>::with_capacity(inserted.len());
        let mut appended_ids = Vec::<u64>::with_capacity(inserted.len());
        // Append inserted values in identity order; `order` indexes this
        // stable append section for inserted rows.
        let mut insertion_ids = inserted.keys().copied().collect::<Vec<_>>();
        insertion_ids.sort_unstable();
        for id in insertion_ids {
            appended.push(
                insertion_values
                    .remove(&id)
                    .ok_or_else(|| Error::input("Editor insertion values are missing"))?,
            );
            appended_ids.push(id);
        }
        for column_index in 0..self.columns.len() {
            for values in &appended {
                self.columns[column_index]
                    .values
                    .push(values[column_index].clone());
                self.columns[column_index].raw_text.push(None);
            }
        }
        identities.extend(appended_ids);
        self.rows = identities.len();
        let mut physical_order = Vec::with_capacity(order.len());
        let mut ordered_identities = Vec::with_capacity(order.len());
        for (physical, identity) in order {
            physical_order.push(physical);
            ordered_identities.push(identity);
        }
        self.reorder_rows(&physical_order, job)?;
        identities = ordered_identities;

        if !removed.is_empty() {
            if removed
                .iter()
                .any(|id| *id < INSERTED_EDITOR_ROW_ID && *id >= source_rows as u64)
                || removed
                    .iter()
                    .any(|id| *id >= INSERTED_EDITOR_ROW_ID && !inserted.contains_key(id))
            {
                return Err(Error::input(
                    "Editor overlay removes an unknown row identity",
                ));
            }
            let keep = identities
                .iter()
                .map(|id| !removed.contains(id))
                .collect::<Vec<_>>();
            // Removed inserted rows were omitted above, while their children
            // remain in their anchor position. Source removals are applied here.
            if keep.iter().any(|retain| !retain) {
                self.retain_rows(&keep, job)?;
                identities = identities
                    .into_iter()
                    .zip(keep)
                    .filter_map(|(id, retain)| retain.then_some(id))
                    .collect();
            }
        }

        if identities.len() != self.rows {
            return Err(Error::input(
                "Editor row identities do not match the query table",
            ));
        }
        let identity_name = "__data_studio_editor_row_identity";
        if self
            .columns
            .iter()
            .any(|column| column.name == identity_name)
        {
            return Err(Error::input(
                "Source uses a reserved editor identity column name",
            ));
        }
        self.columns.push(Column {
            name: identity_name.to_owned(),
            kind: ColumnType::UInt64,
            values: identities.iter().copied().map(Scalar::UInt64).collect(),
            raw_text: vec![None; identities.len()],
            categories: Vec::new(),
            metadata: ColumnMetadata::default(),
        });
        let mut report = self.workspace_query_report(query.query, job)?;
        let object = report
            .as_object_mut()
            .ok_or_else(|| Error::input("Unable to construct editor query report"))?;
        let headers = object
            .get("headers")
            .and_then(serde_json::Value::as_array)
            .ok_or_else(|| Error::input("Editor query report has no headers"))?;
        let identity_index = headers
            .iter()
            .position(|header| header.as_str() == Some(identity_name))
            .ok_or_else(|| Error::input("Editor query lost stable row identities"))?;
        let mut source_row_indices = Vec::new();
        let rows = object
            .get_mut("rows")
            .and_then(serde_json::Value::as_array_mut)
            .ok_or_else(|| Error::input("Editor query report has no rows"))?;
        for row in rows {
            let row = row
                .as_array_mut()
                .ok_or_else(|| Error::input("Editor query contains an invalid row"))?;
            source_row_indices.push(
                row.get(identity_index)
                    .and_then(serde_json::Value::as_u64)
                    .ok_or_else(|| Error::input("Editor query contains an invalid row identity"))?,
            );
            row.remove(identity_index);
        }
        object
            .get_mut("headers")
            .and_then(serde_json::Value::as_array_mut)
            .ok_or_else(|| Error::input("Editor query report has no headers"))?
            .remove(identity_index);
        object
            .get_mut("schema")
            .and_then(serde_json::Value::as_array_mut)
            .ok_or_else(|| Error::input("Editor query report has no schema"))?
            .remove(identity_index);
        for index in (0..base_columns + query.overlay.added_columns.len()).rev() {
            if index >= base_columns {
                for row in object
                    .get_mut("rows")
                    .and_then(serde_json::Value::as_array_mut)
                    .ok_or_else(|| Error::input("Editor query report has no rows"))?
                {
                    row.as_array_mut()
                        .ok_or_else(|| Error::input("Editor query contains an invalid row"))?
                        .remove(index);
                }
                object
                    .get_mut("headers")
                    .and_then(serde_json::Value::as_array_mut)
                    .ok_or_else(|| Error::input("Editor query report has no headers"))?
                    .remove(index);
                object
                    .get_mut("schema")
                    .and_then(serde_json::Value::as_array_mut)
                    .ok_or_else(|| Error::input("Editor query report has no schema"))?
                    .remove(index);
            }
        }
        object.insert(
            "source_row_indices".into(),
            serde_json::json!(source_row_indices),
        );
        object.insert("source_rows".into(), serde_json::json!(source_rows));
        object.insert(
            "editor_overlay_applied".into(),
            serde_json::Value::Bool(true),
        );
        Ok(report)
    }

    fn workspace_query_report_with_identities(
        &mut self,
        query: WorkspaceQuery,
        identities: Vec<u64>,
        job: &Job,
    ) -> Result<serde_json::Value> {
        if identities.len() != self.rows {
            return Err(Error::input("Source row identities do not match the table"));
        }
        let mut identity_name = "__data_studio_source_row_identity".to_owned();
        while self
            .columns
            .iter()
            .any(|column| column.name == identity_name)
        {
            identity_name.push('_');
        }
        self.columns.push(Column {
            name: identity_name.clone(),
            kind: ColumnType::UInt64,
            values: identities.into_iter().map(Scalar::UInt64).collect(),
            raw_text: vec![None; self.rows],
            categories: Vec::new(),
            metadata: ColumnMetadata::default(),
        });
        let result = (|| {
            let mut report = self.workspace_query_report(query, job)?;
            let object = report
                .as_object_mut()
                .ok_or_else(|| Error::input("Unable to construct table query report"))?;
            let identity_index = object
                .get("headers")
                .and_then(serde_json::Value::as_array)
                .and_then(|headers| {
                    headers
                        .iter()
                        .position(|header| header.as_str() == Some(identity_name.as_str()))
                })
                .ok_or_else(|| Error::input("Query report lost source-row identities"))?;
            let rows = object
                .get_mut("rows")
                .and_then(serde_json::Value::as_array_mut)
                .ok_or_else(|| Error::input("Query report has no rows"))?;
            let mut source_row_indices = Vec::with_capacity(rows.len());
            for row in rows.iter_mut() {
                let values = row
                    .as_array_mut()
                    .ok_or_else(|| Error::input("Query report contains an invalid row"))?;
                let identity = values
                    .get(identity_index)
                    .and_then(serde_json::Value::as_u64)
                    .ok_or_else(|| Error::input("Query report contains an invalid row identity"))?;
                source_row_indices.push(identity);
                values.remove(identity_index);
            }
            object
                .get_mut("headers")
                .and_then(serde_json::Value::as_array_mut)
                .ok_or_else(|| Error::input("Query report has no headers"))?
                .remove(identity_index);
            object
                .get_mut("schema")
                .and_then(serde_json::Value::as_array_mut)
                .ok_or_else(|| Error::input("Query report has no schema"))?
                .remove(identity_index);
            object.insert(
                "source_row_indices".into(),
                serde_json::json!(source_row_indices),
            );
            Ok(report)
        })();
        self.columns.pop();
        result
    }

    fn workspace_page_report(
        &self,
        offset: usize,
        limit: usize,
        job: &Job,
    ) -> Result<serde_json::Value> {
        let row_offset = offset.min(self.rows);
        let displayed_rows = limit.min(self.rows.saturating_sub(row_offset));
        let row_end = row_offset + displayed_rows;
        let mut rows = Vec::with_capacity(displayed_rows);
        for row in row_offset..row_end {
            job.check()?;
            rows.push(
                self.columns
                    .iter()
                    .map(|column| match &column.values[row] {
                        Scalar::Null => serde_json::Value::Null,
                        Scalar::Boolean(value) => serde_json::json!(value),
                        Scalar::Int64(value) => serde_json::json!(value),
                        Scalar::UInt64(value) => serde_json::json!(value),
                        Scalar::Float64(value) => serde_json::json!(value),
                        Scalar::Date(date) => serde_json::json!(format!(
                            "{:04}-{:02}-{:02}",
                            date.year, date.month, date.day
                        )),
                        Scalar::Time(time) => serde_json::json!(format_time(*time)),
                        Scalar::DateTime(datetime) => {
                            serde_json::json!(format_datetime(*datetime))
                        }
                        Scalar::Categorical(index) => serde_json::json!(bounded_workspace_text(
                            column
                                .categories
                                .get(*index as usize)
                                .map(String::as_str)
                                .unwrap_or("")
                        )),
                        Scalar::String(value) => serde_json::json!(bounded_workspace_text(value)),
                    })
                    .collect::<Vec<_>>(),
            );
        }
        let mut schema = Vec::with_capacity(self.columns.len());
        for column in &self.columns {
            let mut missing = 0usize;
            for value in &column.values {
                job.check()?;
                missing += usize::from(matches!(value, Scalar::Null));
            }
            schema.push(serde_json::json!({
                "name": column.name,
                "type": column.kind,
                "nullable": missing > 0,
                "missing": missing,
                "label": column.metadata.label,
                "unit": column.metadata.unit,
            }));
        }
        let report = serde_json::json!({
            "workspace_version": 1,
            "rows": rows,
            "total_rows": self.rows,
            "row_offset": row_offset,
            "displayed_rows": displayed_rows,
            "page_size": limit,
            "truncated": row_end < self.rows,
            "headers": self.columns.iter().map(|column| &column.name).collect::<Vec<_>>(),
            "schema": schema,
        });
        if serde_json::to_vec(&report)
            .map_err(|error| Error::input(error.to_string()))?
            .len()
            > 4 * 1024 * 1024
        {
            return Err(Error::new(
                ErrorKind::Limit,
                "Native table preview exceeds the 4 MiB payload limit",
            ));
        }
        Ok(report)
    }

    pub(crate) fn preview_report(&self) -> serde_json::Value {
        let preview = (0..self.rows.min(30))
            .map(|row| {
                self.columns
                    .iter()
                    .map(|column| match &column.values[row] {
                        Scalar::String(value) => {
                            column.raw_text[row].as_ref().unwrap_or(value).clone()
                        }
                        Scalar::Categorical(index) => column.raw_text[row]
                            .as_ref()
                            .or_else(|| column.categories.get(*index as usize))
                            .cloned()
                            .unwrap_or_default(),
                        value => {
                            scalar_text(value, &column.categories, column.raw_text[row].as_deref())
                        }
                    })
                    .collect::<Vec<_>>()
            })
            .collect::<Vec<_>>();
        serde_json::json!({
            "rows": self.rows,
            "headers": self.columns.iter().map(|column| &column.name).collect::<Vec<_>>(),
            "preview": preview,
            "schema": self.schema_report(),
        })
    }

    /// Return a numeric column as one optional value per row. The declared
    /// physical type is checked before reading values, nulls remain absent,
    /// and integers outside float64's exact range are rejected.
    pub(crate) fn numeric_values_with_nulls(
        &self,
        name: &str,
        job: &Job,
    ) -> Result<Vec<Option<f64>>> {
        let index = self.column_index(name)?;
        let column = &self.columns[index];
        if !matches!(
            column.kind,
            ColumnType::Int64 | ColumnType::UInt64 | ColumnType::Float64
        ) {
            return Err(Error::input(format!(
                "Statistical input column {name:?} must have a numeric type"
            )));
        }
        column
            .values
            .iter()
            .map(|value| {
                job.check()?;
                scalar_to_f64(column, value)
            })
            .collect()
    }

    /// Return row-wise complete numeric pairs while preserving source row
    /// alignment until null exclusion has been applied.
    pub(crate) fn numeric_pairs(
        &self,
        left_name: &str,
        right_name: &str,
        job: &Job,
    ) -> Result<(Vec<f64>, Vec<f64>)> {
        let left = self.numeric_values_with_nulls(left_name, job)?;
        let right = self.numeric_values_with_nulls(right_name, job)?;
        let mut left_values = Vec::with_capacity(left.len().min(right.len()));
        let mut right_values = Vec::with_capacity(left.len().min(right.len()));
        for (left, right) in left.into_iter().zip(right) {
            job.check()?;
            if let (Some(left), Some(right)) = (left, right) {
                left_values.push(left);
                right_values.push(right);
            }
        }
        Ok((left_values, right_values))
    }

    /// Group finite numeric values by typed keys. Empty text group labels and
    /// null labels are excluded to match the existing statistical contract.
    pub(crate) fn grouped_numeric_values(
        &self,
        group_name: &str,
        value_name: &str,
        job: &Job,
    ) -> Result<Vec<crate::statistics::GroupSample>> {
        let group_index = self.column_index(group_name)?;
        let group_column = &self.columns[group_index];
        let values = self.numeric_values_with_nulls(value_name, job)?;
        let mut groups = BTreeMap::<String, Vec<f64>>::new();
        for (row, value) in values.into_iter().enumerate() {
            job.check()?;
            let Some(value) = value else { continue };
            let key = &group_column.values[row];
            if matches!(key, Scalar::Null) {
                continue;
            }
            let label = scalar_text(
                key,
                &group_column.categories,
                group_column.raw_text[row].as_deref(),
            );
            if label.trim().is_empty() {
                continue;
            }
            groups.entry(label).or_default().push(value);
        }
        Ok(groups
            .into_iter()
            .map(|(label, values)| crate::statistics::GroupSample { label, values })
            .collect())
    }

    pub(crate) fn write_parquet(&self, path: &std::path::Path, job: &Job) -> Result<()> {
        let mut fields = Vec::with_capacity(self.columns.len());
        let mut arrays = Vec::with_capacity(self.columns.len());
        for column in &self.columns {
            job.check()?;
            let (data_type, array, mut metadata) = arrow_column(column)?;
            let nullable = column
                .values
                .iter()
                .any(|value| matches!(value, Scalar::Null));
            metadata.insert(
                "localwright.logical_type".into(),
                format!("{:?}", column.kind).to_ascii_lowercase(),
            );
            if let Some(label) = &column.metadata.label {
                metadata.insert("localwright.label".into(), label.clone());
            }
            if let Some(unit) = &column.metadata.unit {
                metadata.insert("localwright.unit".into(), unit.clone());
            }
            fields.push(Field::new(&column.name, data_type, nullable).with_metadata(metadata));
            arrays.push(array);
        }
        let schema = Arc::new(Schema::new(fields));
        let batch = arrow_array::RecordBatch::try_new(schema.clone(), arrays)
            .map_err(|error| Error::input(error.to_string()))?;
        job.check()?;
        write_new(path, |file| {
            let mut writer = ArrowWriter::try_new(file, schema, None)
                .map_err(|error| Error::input(error.to_string()))?;
            writer
                .write(&batch)
                .map_err(|error| Error::input(error.to_string()))?;
            job.check()?;
            writer
                .close()
                .map_err(|error| Error::input(error.to_string()))?;
            Ok(())
        })
    }

    /// Write typed processing results as delimited text. Original spellings are retained where
    /// they differ from canonical typed serialization. True nulls serialize as empty fields;
    /// empty strings and nulls still cannot be distinguished after reimport.
    pub(crate) fn write_delimited(
        &self,
        path: &std::path::Path,
        delimiter: u8,
        job: &Job,
    ) -> Result<()> {
        write_new(path, |file| {
            let mut writer = csv::WriterBuilder::new()
                .delimiter(delimiter)
                .from_writer(file);
            writer
                .write_record(self.columns.iter().map(|column| safe_text(&column.name)))
                .map_err(|error| Error::input(error.to_string()))?;
            for row in 0..self.rows {
                job.check()?;
                let values = self
                    .columns
                    .iter()
                    .map(|column| {
                        scalar_text(
                            &column.values[row],
                            &column.categories,
                            column.raw_text[row].as_deref(),
                        )
                    })
                    .collect::<Vec<_>>();
                writer
                    .write_record(values)
                    .map_err(|error| Error::input(error.to_string()))?;
            }
            writer.flush()?;
            Ok(())
        })
    }
}

fn scalar_text(value: &Scalar, categories: &[String], raw_text: Option<&str>) -> String {
    match value {
        Scalar::Null => raw_text.unwrap_or_default().to_owned(),
        Scalar::Boolean(value) => raw_text.map_or_else(|| value.to_string(), str::to_owned),
        Scalar::Int64(value) => raw_text.map_or_else(|| value.to_string(), str::to_owned),
        Scalar::UInt64(value) => raw_text.map_or_else(|| value.to_string(), str::to_owned),
        Scalar::Float64(value) => raw_text.map_or_else(|| value.to_string(), str::to_owned),
        Scalar::Date(date) => raw_text.map_or_else(
            || format!("{:04}-{:02}-{:02}", date.year, date.month, date.day),
            str::to_owned,
        ),
        Scalar::Time(time) => raw_text.map_or_else(|| format_time(*time), str::to_owned),
        Scalar::DateTime(datetime) => {
            raw_text.map_or_else(|| format_datetime(*datetime), str::to_owned)
        }
        Scalar::Categorical(index) => categories
            .get(*index as usize)
            .map(|value| safe_text(raw_text.unwrap_or(value)))
            .unwrap_or_default(),
        Scalar::String(value) => safe_text(raw_text.unwrap_or(value)),
    }
}

fn preserved_raw_text(value: &str, scalar: &Scalar) -> Option<String> {
    let canonical = match scalar {
        Scalar::Null => return (!value.is_empty()).then(|| value.to_owned()),
        Scalar::Boolean(value) => value.to_string(),
        Scalar::Int64(value) => value.to_string(),
        Scalar::UInt64(value) => value.to_string(),
        Scalar::Float64(value) => value.to_string(),
        Scalar::Date(date) => format!("{:04}-{:02}-{:02}", date.year, date.month, date.day),
        Scalar::Time(time) => format_time(*time),
        Scalar::DateTime(datetime) => format_datetime(*datetime),
        Scalar::Categorical(_) | Scalar::String(_) => return None,
    };
    (canonical != value).then(|| value.to_owned())
}

fn safe_text(value: &str) -> String {
    if value.trim_start().starts_with(['=', '+', '-', '@']) || value.starts_with(['\t', '\r', '\n'])
    {
        format!("'{value}")
    } else {
        value.to_owned()
    }
}

fn safe_text_len(value: &str) -> usize {
    value.len()
        + if value.trim_start().starts_with(['=', '+', '-', '@'])
            || value.starts_with(['\t', '\r', '\n'])
        {
            1
        } else {
            0
        }
}

fn arrow_column(column: &Column) -> Result<(DataType, ArrayRef, HashMap<String, String>)> {
    let mut metadata = HashMap::new();
    let (data_type, array): (DataType, ArrayRef) = match column.kind {
        ColumnType::Null => {
            metadata.insert("localwright.logical_type".into(), "null".into());
            (
                DataType::Utf8,
                Arc::new(StringArray::from(vec![None::<&str>; column.values.len()])),
            )
        }
        ColumnType::Boolean => (
            DataType::Boolean,
            Arc::new(BooleanArray::from(
                column
                    .values
                    .iter()
                    .map(|value| match value {
                        Scalar::Null => None,
                        Scalar::Boolean(value) => Some(*value),
                        _ => unreachable!("typed scalar matches its column kind"),
                    })
                    .collect::<Vec<_>>(),
            )),
        ),
        ColumnType::Int64 => (
            DataType::Int64,
            Arc::new(Int64Array::from(
                column
                    .values
                    .iter()
                    .map(|value| match value {
                        Scalar::Null => None,
                        Scalar::Int64(value) => Some(*value),
                        _ => unreachable!("typed scalar matches its column kind"),
                    })
                    .collect::<Vec<_>>(),
            )),
        ),
        ColumnType::UInt64 => (
            DataType::UInt64,
            Arc::new(UInt64Array::from(
                column
                    .values
                    .iter()
                    .map(|value| match value {
                        Scalar::Null => None,
                        Scalar::UInt64(value) => Some(*value),
                        _ => unreachable!("typed scalar matches its column kind"),
                    })
                    .collect::<Vec<_>>(),
            )),
        ),
        ColumnType::Float64 => (
            DataType::Float64,
            Arc::new(Float64Array::from(
                column
                    .values
                    .iter()
                    .map(|value| match value {
                        Scalar::Null => None,
                        Scalar::Float64(value) => Some(*value),
                        _ => unreachable!("typed scalar matches its column kind"),
                    })
                    .collect::<Vec<_>>(),
            )),
        ),
        ColumnType::Date => (
            DataType::Date32,
            Arc::new(Date32Array::from(
                column
                    .values
                    .iter()
                    .map(|value| match value {
                        Scalar::Null => None,
                        Scalar::Date(date) => Some(date.days_since_epoch()),
                        _ => unreachable!("typed scalar matches its column kind"),
                    })
                    .collect::<Vec<_>>(),
            )),
        ),
        ColumnType::Time => (
            DataType::Time64(TimeUnit::Nanosecond),
            Arc::new(Time64NanosecondArray::from(
                column
                    .values
                    .iter()
                    .map(|value| match value {
                        Scalar::Null => None,
                        Scalar::Time(time) => Some(time.nanoseconds_since_midnight()),
                        _ => unreachable!("typed scalar matches its column kind"),
                    })
                    .collect::<Vec<_>>(),
            )),
        ),
        ColumnType::DateTime => {
            let offsets = column
                .values
                .iter()
                .filter_map(|value| match value {
                    Scalar::DateTime(value) => Some(value.offset_minutes.is_some()),
                    _ => None,
                })
                .collect::<std::collections::HashSet<_>>();
            if offsets.len() > 1 {
                return Err(Error::input(format!(
                    "Datetime column {:?} mixes timezone-aware and timezone-naive values",
                    column.name
                )));
            }
            let aware = offsets.contains(&true);
            let values = column
                .values
                .iter()
                .map(|value| match value {
                    Scalar::Null => Ok(None),
                    Scalar::DateTime(value) => value.nanoseconds_since_epoch().map(Some),
                    _ => unreachable!("typed scalar matches its column kind"),
                })
                .collect::<Result<Vec<_>>>()?;
            metadata.insert(
                "localwright.datetime_semantics".into(),
                if aware {
                    "offset-aware values normalized to UTC"
                } else {
                    "timezone-naive wall-clock values"
                }
                .into(),
            );
            let array = TimestampNanosecondArray::from(values);
            if aware {
                (
                    DataType::Timestamp(TimeUnit::Nanosecond, Some(Arc::from("+00:00"))),
                    Arc::new(array.with_timezone("+00:00")),
                )
            } else {
                (
                    DataType::Timestamp(TimeUnit::Nanosecond, None),
                    Arc::new(array),
                )
            }
        }
        ColumnType::Categorical => {
            let keys = column
                .values
                .iter()
                .map(|value| match value {
                    Scalar::Null => Ok(None),
                    Scalar::Categorical(key) => i32::try_from(*key).map(Some).map_err(|_| {
                        Error::new(
                            ErrorKind::Limit,
                            "Categorical dictionary exceeds Int32 keys",
                        )
                    }),
                    _ => unreachable!("typed scalar matches its column kind"),
                })
                .collect::<Result<Vec<_>>>()?;
            let dictionary = DictionaryArray::<Int32Type>::try_new(
                Int32Array::from(keys),
                Arc::new(StringArray::from(column.categories.clone())),
            )
            .map_err(|error| Error::input(error.to_string()))?;
            (dictionary.data_type().clone(), Arc::new(dictionary))
        }
        ColumnType::String => (
            DataType::Utf8,
            Arc::new(StringArray::from(
                column
                    .values
                    .iter()
                    .map(|value| match value {
                        Scalar::Null => None,
                        Scalar::String(value) => Some(value.as_str()),
                        _ => unreachable!("typed scalar matches its column kind"),
                    })
                    .collect::<Vec<_>>(),
            )),
        ),
    };
    Ok((data_type, array, metadata))
}

fn infer_type(cells: &[&str]) -> ColumnType {
    let mut inference = TypeInference::default();
    for value in cells {
        inference.observe(value);
    }
    inference.finish()
}

fn is_boolean_word(value: &str) -> bool {
    matches!(
        value.trim().to_ascii_lowercase().as_str(),
        "true" | "false" | "yes" | "no"
    )
}

fn is_integer_token(value: &str) -> bool {
    let bytes = value.trim().as_bytes();
    let digits = if bytes
        .first()
        .is_some_and(|byte| matches!(*byte, b'+' | b'-'))
    {
        &bytes[1..]
    } else {
        bytes
    };
    !digits.is_empty() && digits.iter().all(u8::is_ascii_digit)
}

fn is_missing(value: &str) -> bool {
    value.trim().is_empty()
}

fn parse_boolean(value: &str) -> Option<bool> {
    match value.trim().to_ascii_lowercase().as_str() {
        "true" | "yes" | "1" => Some(true),
        "false" | "no" | "0" => Some(false),
        _ => None,
    }
}

fn parse_date(value: &str) -> Option<Date> {
    let bytes = value.as_bytes();
    if bytes.len() != 10
        || bytes[4] != b'-'
        || bytes[7] != b'-'
        || !bytes[0..4].iter().all(u8::is_ascii_digit)
        || !bytes[5..7].iter().all(u8::is_ascii_digit)
        || !bytes[8..10].iter().all(u8::is_ascii_digit)
    {
        return None;
    }
    let number = |digits: &[u8]| {
        digits
            .iter()
            .fold(0u32, |value, digit| value * 10 + u32::from(digit - b'0'))
    };
    let year = i32::try_from(number(&bytes[0..4])).ok()?;
    let month = u8::try_from(number(&bytes[5..7])).ok()?;
    let day = u8::try_from(number(&bytes[8..10])).ok()?;
    if !(1..=12).contains(&month) {
        return None;
    }
    let leap = year % 4 == 0 && (year % 100 != 0 || year % 400 == 0);
    let days = match month {
        2 if leap => 29,
        2 => 28,
        4 | 6 | 9 | 11 => 30,
        _ => 31,
    };
    (1..=days)
        .contains(&day)
        .then_some(Date { year, month, day })
}

fn parse_time(value: &str) -> Option<Time> {
    let mut parts = value.split(':');
    let hour = parts.next()?.parse::<u32>().ok()?;
    let minute = parts.next()?.parse::<u32>().ok()?;
    let second_part = parts.next()?;
    if parts.next().is_some() || hour > 23 || minute > 59 {
        return None;
    }
    let (whole_second, fraction) = second_part
        .split_once('.')
        .map_or((second_part, None), |(whole, fraction)| {
            (whole, Some(fraction))
        });
    let second = whole_second.parse::<u32>().ok()?;
    if second > 59 {
        return None;
    }
    let nanoseconds = match fraction {
        None => 0,
        Some(fraction)
            if (1..=9).contains(&fraction.len())
                && fraction.bytes().all(|b| b.is_ascii_digit()) =>
        {
            fraction.parse::<u32>().ok()? * 10u32.pow((9 - fraction.len()) as u32)
        }
        _ => return None,
    };
    Some(Time {
        seconds: hour * 3_600 + minute * 60 + second,
        nanoseconds,
    })
}

fn parse_datetime(value: &str) -> Option<DateTime> {
    let separator = value.as_bytes().get(10).copied()?;
    if separator != b'T' && separator != b' ' {
        return None;
    }
    let date = parse_date(value.get(..10)?)?;
    let tail = value.get(11..)?;
    let (clock, offset_minutes) = if let Some(clock) = tail.strip_suffix('Z') {
        (clock, Some(0))
    } else if let Some(sign_index) = tail
        .char_indices()
        .filter(|(index, character)| *index > 0 && matches!(*character, '+' | '-'))
        .map(|(index, _)| index)
        .next_back()
    {
        let (clock, offset) = tail.split_at(sign_index);
        let sign = if offset.starts_with('-') { -1 } else { 1 };
        let mut parts = offset[1..].split(':');
        let hours = parts.next()?.parse::<i16>().ok()?;
        let minutes = parts.next()?.parse::<i16>().ok()?;
        if parts.next().is_some() || hours > 14 || minutes > 59 || (hours == 14 && minutes != 0) {
            return None;
        }
        (clock, Some(sign * (hours * 60 + minutes)))
    } else {
        (tail, None)
    };
    Some(DateTime {
        date,
        time: parse_time(clock)?,
        offset_minutes,
    })
}

fn value_json(value: &Scalar, categories: &[String]) -> Option<serde_json::Value> {
    use serde_json::json;
    Some(match value {
        Scalar::Null => return None,
        Scalar::Boolean(value) => json!(value),
        Scalar::Int64(value) => json!(value),
        Scalar::UInt64(value) => json!(value),
        Scalar::Float64(value) => json!(value),
        Scalar::Date(date) => json!(format!(
            "{:04}-{:02}-{:02}",
            date.year, date.month, date.day
        )),
        Scalar::Time(time) => json!(format_time(*time)),
        Scalar::DateTime(datetime) => json!(format_datetime(*datetime)),
        Scalar::Categorical(index) => json!(bounded_example(categories.get(*index as usize)?)),
        Scalar::String(value) => json!(bounded_example(value)),
    })
}

fn bounded_example(value: &str) -> String {
    let mut characters = value.chars();
    let sample = characters
        .by_ref()
        .take(MAX_EXAMPLE_CHARS)
        .collect::<String>();
    if characters.next().is_some() {
        format!("{sample}…")
    } else {
        sample
    }
}

fn bounded_workspace_text(value: &str) -> String {
    let mut characters = value.chars();
    let text = characters
        .by_ref()
        .take(MAX_WORKSPACE_TEXT_CHARS)
        .collect::<String>();
    if characters.next().is_some() {
        format!("{text}…")
    } else {
        text
    }
}

fn format_time(time: Time) -> String {
    let hour = time.seconds / 3_600;
    let minute = (time.seconds / 60) % 60;
    let second = time.seconds % 60;
    if time.nanoseconds == 0 {
        return format!("{hour:02}:{minute:02}:{second:02}");
    }
    let fraction = format!("{:09}", time.nanoseconds);
    format!(
        "{hour:02}:{minute:02}:{second:02}.{}",
        fraction.trim_end_matches('0')
    )
}

fn format_datetime(datetime: DateTime) -> String {
    let date = format!(
        "{:04}-{:02}-{:02}",
        datetime.date.year, datetime.date.month, datetime.date.day
    );
    let offset = match datetime.offset_minutes {
        None => String::new(),
        Some(0) => "Z".into(),
        Some(minutes) => {
            let sign = if minutes < 0 { '-' } else { '+' };
            let absolute = minutes.unsigned_abs();
            format!("{sign}{:02}:{:02}", absolute / 60, absolute % 60)
        }
    };
    format!("{date}T{}{offset}", format_time(datetime.time))
}

fn convert_column(
    name: &str,
    kind: ColumnType,
    cells: &[&str],
    job: &Job,
) -> Result<(Vec<Scalar>, Vec<String>)> {
    let mut values = Vec::with_capacity(cells.len());
    let mut categories = Vec::new();
    let mut category_ids = HashMap::new();
    for cell in cells {
        job.check()?;
        values.push(convert_cell(
            name,
            kind,
            cell,
            &mut categories,
            &mut category_ids,
        )?);
    }
    Ok((values, categories))
}

fn convert_cell(
    name: &str,
    kind: ColumnType,
    cell: &str,
    categories: &mut Vec<String>,
    category_ids: &mut HashMap<String, u32>,
) -> Result<Scalar> {
    if is_missing(cell) {
        return Ok(Scalar::Null);
    }
    let invalid = || {
        Error::input(format!(
            "Column {name:?} contains a value incompatible with {kind:?}"
        ))
    };
    Ok(match kind {
        ColumnType::Null => return Err(invalid()),
        ColumnType::Boolean => Scalar::Boolean(parse_boolean(cell).ok_or_else(invalid)?),
        ColumnType::Int64 => Scalar::Int64(cell.trim().parse().map_err(|_| invalid())?),
        ColumnType::UInt64 => Scalar::UInt64(cell.trim().parse().map_err(|_| invalid())?),
        ColumnType::Float64 => {
            let number = cell.trim().parse::<f64>().map_err(|_| invalid())?;
            if !number.is_finite() {
                return Err(invalid());
            }
            Scalar::Float64(number)
        }
        ColumnType::Date => Scalar::Date(parse_date(cell.trim()).ok_or_else(invalid)?),
        ColumnType::Time => Scalar::Time(parse_time(cell.trim()).ok_or_else(invalid)?),
        ColumnType::DateTime => Scalar::DateTime(parse_datetime(cell.trim()).ok_or_else(invalid)?),
        ColumnType::Categorical => {
            let id = if let Some(id) = category_ids.get(cell) {
                *id
            } else {
                let id = u32::try_from(categories.len())
                    .map_err(|_| Error::new(ErrorKind::Limit, "Too many categories"))?;
                categories.push(cell.to_owned());
                category_ids.insert(cell.to_owned(), id);
                id
            };
            Scalar::Categorical(id)
        }
        ColumnType::String => Scalar::String(cell.to_owned()),
    })
}

fn xlsx_scalar(
    name: &str,
    kind: ColumnType,
    cell: &calamine::Data,
    categories: &mut Vec<String>,
    category_ids: &mut HashMap<String, u32>,
) -> Result<Scalar> {
    use calamine::Data;

    if matches!(cell, Data::Empty) {
        return Ok(Scalar::Null);
    }
    if let Data::Error(error) = cell {
        return Err(Error::input(format!("Excel cell error: {error}")));
    }
    if let Data::String(value) = cell {
        if value.is_empty() && matches!(kind, ColumnType::String | ColumnType::Categorical) {
            if kind == ColumnType::String {
                return Ok(Scalar::String(String::new()));
            }
            let id = if let Some(id) = category_ids.get(value) {
                *id
            } else {
                let id = u32::try_from(categories.len())
                    .map_err(|_| Error::new(ErrorKind::Limit, "Too many categories"))?;
                categories.push(value.clone());
                category_ids.insert(value.clone(), id);
                id
            };
            return Ok(Scalar::Categorical(id));
        }
    }
    let token = match cell {
        Data::DateTime(value) if value.is_duration() => value.to_string(),
        Data::DateTime(value) => {
            let (year, month, day, hour, minute, second, millis) = value.to_ymd_hms_milli();
            format!("{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}.{millis:03}")
        }
        Data::DateTimeIso(value) | Data::DurationIso(value) | Data::String(value) => value.clone(),
        Data::Float(value) if value.fract() == 0.0 => format!("{value:.1}"),
        _ => cell.to_string(),
    };

    if let Data::Int(value) = cell {
        match kind {
            ColumnType::UInt64 if *value >= 0 => return Ok(Scalar::UInt64(*value as u64)),
            ColumnType::UInt64 => {
                return Err(Error::input(format!(
                    "Column {name:?} contains a negative value"
                )));
            }
            ColumnType::Int64 => return Ok(Scalar::Int64(*value)),
            ColumnType::Float64 if value.unsigned_abs() <= (1u64 << 53) => {
                return Ok(Scalar::Float64(*value as f64));
            }
            ColumnType::Float64 => {
                return Err(Error::input(format!(
                    "Column {name:?} integer cannot be represented exactly as float64"
                )));
            }
            _ => {}
        }
    }
    if let Data::Float(value) = cell {
        if !value.is_finite() {
            return Err(Error::input(format!("Column {name:?} is not finite")));
        }
        match kind {
            ColumnType::Float64 => return Ok(Scalar::Float64(*value)),
            ColumnType::Int64
                if value.fract() == 0.0
                    && *value >= i64::MIN as f64
                    && *value < -(i64::MIN as f64) =>
            {
                let integer = *value as i64;
                if integer as f64 == *value {
                    return Ok(Scalar::Int64(integer));
                }
            }
            ColumnType::UInt64
                if value.fract() == 0.0 && *value >= 0.0 && *value < u64::MAX as f64 =>
            {
                let integer = *value as u64;
                if integer as f64 == *value {
                    return Ok(Scalar::UInt64(integer));
                }
            }
            _ => {}
        }
    }
    convert_cell(name, kind, &token, categories, category_ids)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn table(headers: Vec<&str>, rows: Vec<Vec<&str>>) -> Table {
        crate::validate(
            headers.into_iter().map(str::to_owned).collect(),
            rows.into_iter()
                .map(|row| row.into_iter().map(str::to_owned).collect())
                .collect(),
        )
        .unwrap()
    }

    #[test]
    fn parquet_native_editor_pages_are_bounded_and_keep_stable_source_ordinals() {
        let directory = tempfile::tempdir().unwrap();
        let source = directory.path().join("source.csv");
        let parquet = directory.path().join("source.parquet");
        std::fs::write(
            &source,
            "id,amount,label\n18446744073709551615,1.25,first\n2,,beta\n3,4.5,last\n",
        )
        .unwrap();
        TypedTable::stream_import_delimited_to_parquet(
            &source,
            b',',
            &parquet,
            r#"{"overrides":{"label":"categorical"},"metadata":{"amount":{"label":"Amount","unit":"kg"}}}"#,
            &Job::new(),
        )
        .unwrap();

        let first_page =
            TypedTable::workspace_parquet_page_report(&parquet, 0, 1, &Job::new()).unwrap();
        assert_eq!(first_page["rows"][0][0].as_u64(), Some(u64::MAX));
        let page = TypedTable::workspace_parquet_page_report(&parquet, 1, 1, &Job::new()).unwrap();
        assert_eq!(page["row_offset"], 1);
        assert_eq!(page["total_rows"], 3);
        assert_eq!(page["rows"][0][0].as_u64(), Some(2));
        assert!(page["rows"][0][1].is_null());
        assert_eq!(page["rows"][0][2], "beta");
        assert_eq!(page["schema"][1]["label"], "Amount");
        assert_eq!(page["schema"][1]["unit"], "kg");
        assert_eq!(page["schema"][1]["missing_scope"], "current_page");
    }

    #[test]
    fn editor_query_filters_and_sorts_pending_edits_inserts_and_added_columns() {
        let directory = tempfile::tempdir().unwrap();
        let source = directory.path().join("source.csv");
        let parquet = directory.path().join("source.parquet");
        std::fs::write(
            &source,
            "id,score,label\n18446744073709551615,10,alpha\n2,20,beta\n3,30,gamma\n",
        )
        .unwrap();
        TypedTable::stream_import_delimited_to_parquet(
            &source,
            b',',
            &parquet,
            r#"{"overrides":{"id":"uint64","score":"int64","label":"categorical"}}"#,
            &Job::new(),
        )
        .unwrap();
        let source_bytes = std::fs::read(&parquet).unwrap();
        let mut table =
            TypedTable::from_path(&parquet, None, SchemaRequest::default(), &Job::new()).unwrap();
        let inserted = INSERTED_EDITOR_ROW_ID + 1;
        let nested = INSERTED_EDITOR_ROW_ID + 2;
        let added_key = "\u{001f}localwright-added-column:7";
        let request: WorkspaceEditorQueryRequest = serde_json::from_value(json!({
            "query": {
                "offset": 0,
                "limit": 100,
                "filters": [{"column":"tag","comparison":"eq","value":"yes"}],
                "sort": {"column":"score","descending":true}
            },
            "overlay": {
                "edits": [
                    {"source_row":0,"column":"score","value":{"type":"int64","value":40}},
                    {"source_row":0,"column":added_key,"value":{"type":"text","value":"yes"}},
                    {"source_row":inserted,"column":added_key,"value":{"type":"text","value":"yes"}},
                    {"source_row":nested,"column":added_key,"value":{"type":"text","value":"yes"}}
                ],
                "inserted_rows": [
                    {"id":inserted,"after_row":1,"values":[
                        {"type":"u_int64","value":4},
                        {"type":"int64","value":35},
                        {"type":"text","value":"delta"}
                    ]},
                    {"id":nested,"after_row":inserted,"values":[
                        {"type":"u_int64","value":5},
                        {"type":"int64","value":37},
                        {"type":"text","value":"nested"}
                    ]}
                ],
                "removed_rows": [1],
                "added_columns": [{
                    "id":7,"name":"tag","kind":"string","nullable":false,
                    "default_value":{"type":"text","value":"no"}
                }]
            }
        }))
        .unwrap();
        let report = table
            .workspace_editor_query_report(request, &Job::new())
            .unwrap();
        assert_eq!(report["headers"], json!(["id", "score", "label"]));
        assert_eq!(report["source_rows"], 3);
        assert_eq!(report["total_rows"], 3);
        assert_eq!(report["source_row_indices"], json!([0, nested, inserted]));
        assert_eq!(report["rows"][0][0], json!(u64::MAX));
        assert_eq!(report["rows"][0][1], json!(40));
        assert_eq!(report["rows"][1][1], json!(37));
        assert_eq!(report["rows"][2][1], json!(35));
        assert_eq!(report["editor_overlay_applied"], true);
        assert_eq!(std::fs::read(&parquet).unwrap(), source_bytes);
    }

    #[test]
    fn editor_query_rejects_duplicate_identities_and_insertion_cycles() {
        let directory = tempfile::tempdir().unwrap();
        let source = directory.path().join("source.csv");
        let parquet = directory.path().join("source.parquet");
        std::fs::write(&source, "id\n1\n").unwrap();
        TypedTable::stream_import_delimited_to_parquet(&source, b',', &parquet, "", &Job::new())
            .unwrap();
        let request: WorkspaceEditorQueryRequest = serde_json::from_value(json!({
            "query": {},
            "overlay": {
                "inserted_rows": [
                    {"id":INSERTED_EDITOR_ROW_ID + 1,"after_row":INSERTED_EDITOR_ROW_ID + 2,"values":[{"type":"int64","value":2}]},
                    {"id":INSERTED_EDITOR_ROW_ID + 2,"after_row":INSERTED_EDITOR_ROW_ID + 1,"values":[{"type":"int64","value":3}]}
                ]
            }
        }))
        .unwrap();
        let mut table =
            TypedTable::from_path(&parquet, None, SchemaRequest::default(), &Job::new()).unwrap();
        assert!(table
            .workspace_editor_query_report(request, &Job::new())
            .is_err());

        let duplicate_id = INSERTED_EDITOR_ROW_ID + 9;
        let duplicate: WorkspaceEditorQueryRequest = serde_json::from_value(json!({
            "query": {},
            "overlay": {
                "inserted_rows": [
                    {"id":duplicate_id,"after_row":null,"values":[{"type":"int64","value":2}]},
                    {"id":duplicate_id,"after_row":null,"values":[{"type":"int64","value":3}]}
                ]
            }
        }))
        .unwrap();
        let mut table =
            TypedTable::from_path(&parquet, None, SchemaRequest::default(), &Job::new()).unwrap();
        assert!(table
            .workspace_editor_query_report(duplicate, &Job::new())
            .is_err());
    }

    #[test]
    fn disk_typed_join_supports_all_kinds_multi_keys_nulls_and_exact_uint64() {
        use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

        let directory = tempfile::tempdir().unwrap();
        let left = directory.path().join("left.csv");
        let right = directory.path().join("right.csv");
        std::fs::write(
            &left,
            "left_key,period,amount,enabled\nK,2024-01-01,18446744073709551614,true\nK,2024-01-01,2,true\nB,2024-01-02,3,false\n,2024-01-02,4,false\n",
        )
        .unwrap();
        std::fs::write(
            &right,
            "right_key,period,label\nK,2024-01-01,one\nK,2024-01-01,two\nC,2024-01-03,three\n,2024-01-02,blank-key\n",
        )
        .unwrap();
        let left_before = std::fs::read(&left).unwrap();
        let right_before = std::fs::read(&right).unwrap();

        for (kind, expected_rows) in [("inner", 4), ("left", 6), ("right", 6), ("full", 8)] {
            let output = directory.path().join(format!("{kind}.parquet"));
            let parameter = serde_json::to_string(&json!({
                "right_path": right,
                "left_keys": ["left_key", "period"],
                "right_keys": ["right_key", "period"],
                "kind": kind,
                "right_schema": {"overrides":{"label":"categorical"}},
                "memory_budget_bytes": 8 * 1024 * 1024,
                "temporary_storage_budget_bytes": 64 * 1024 * 1024,
                "output_row_limit": 100
            }))
            .unwrap();
            let report =
                TypedTable::stream_typed_join_to_output(&left, &output, &parameter, &Job::new())
                    .unwrap();
            assert_eq!(report["output_rows"], expected_rows);
            assert!(report["combined_temporary_peak_bytes"].as_u64().unwrap() <= 64 * 1024 * 1024);

            let reader = ParquetRecordBatchReaderBuilder::try_new(File::open(&output).unwrap())
                .unwrap()
                .with_batch_size(16)
                .build()
                .unwrap();
            let mut rows = Vec::new();
            for batch in reader {
                let batch = batch.unwrap();
                for row in 0..batch.num_rows() {
                    rows.push(
                        batch
                            .columns()
                            .iter()
                            .map(|column| parquet_scalar_at(column, row).unwrap())
                            .collect::<Vec<_>>(),
                    );
                }
            }
            assert_eq!(rows.len(), expected_rows as usize);
            assert_eq!(
                rows[0][2],
                Scalar::UInt64(u64::MAX - 1),
                "the complete UInt64 range must remain exact"
            );
            assert_eq!(rows[0][4], Scalar::String("one".into()));
            if kind == "full" {
                let unmatched_right = rows
                    .iter()
                    .find(|row| row[0] == Scalar::String("C".into()))
                    .unwrap();
                assert_eq!(
                    unmatched_right[1],
                    Scalar::Date(parse_date("2024-01-03").unwrap())
                );
                assert_eq!(unmatched_right[4], Scalar::String("three".into()));
                assert!(rows.iter().any(|row| row[0] == Scalar::Null));
                assert!(rows.iter().any(|row| row[4] == Scalar::Null));
            }
            let output_before = std::fs::read(&output).unwrap();
            assert!(TypedTable::stream_typed_join_to_output(
                &left,
                &output,
                &parameter,
                &Job::new(),
            )
            .is_err());
            assert_eq!(std::fs::read(&output).unwrap(), output_before);
        }
        assert_eq!(std::fs::read(&left).unwrap(), left_before);
        assert_eq!(std::fs::read(&right).unwrap(), right_before);
    }

    #[test]
    fn disk_typed_join_rejects_invalid_budgets_and_cleans_cancelled_output() {
        let directory = tempfile::tempdir().unwrap();
        let left = directory.path().join("left.csv");
        let right = directory.path().join("right.csv");
        std::fs::write(&left, "k,v\na,1\na,3\n").unwrap();
        std::fs::write(&right, "k,w\na,2\n").unwrap();
        let output = directory.path().join("cancelled.parquet");
        let parameter = serde_json::to_string(&json!({
            "right_path":"right.csv", "left_keys":["k"], "right_keys":["k"], "kind":"inner",
            "temporary_storage_budget_bytes":8 * 1024 * 1024
        }))
        .unwrap();
        let cancelled = Job::new();
        cancelled.cancel();
        let error = TypedTable::stream_typed_join_to_output(&left, &output, &parameter, &cancelled)
            .unwrap_err();
        assert_eq!(error.kind, ErrorKind::Cancelled);
        assert!(!output.exists());

        let invalid_budget = serde_json::to_string(&json!({
            "right_path":"right.csv", "left_keys":["k"], "right_keys":["k"], "kind":"inner",
            "memory_budget_bytes":1024
        }))
        .unwrap();
        assert!(TypedTable::stream_typed_join_to_output(
            &left,
            &output,
            &invalid_budget,
            &Job::new(),
        )
        .is_err());

        let row_limited = serde_json::to_string(&json!({
            "right_path":"right.csv", "left_keys":["k"], "right_keys":["k"], "kind":"inner",
            "output_row_limit":1
        }))
        .unwrap();
        let error =
            TypedTable::stream_typed_join_to_output(&left, &output, &row_limited, &Job::new())
                .unwrap_err();
        assert_eq!(error.kind, ErrorKind::Limit);
        assert!(!output.exists());
    }

    #[test]
    fn disk_typed_join_pipeline_filters_and_projects_before_streaming_export() {
        let directory = tempfile::tempdir().unwrap();
        let left = directory.path().join("left.csv");
        let right = directory.path().join("right.csv");
        let output = directory.path().join("result.csv");
        std::fs::write(&left, "k,amount\na,10\nb,20\nc,30\n").unwrap();
        std::fs::write(&right, "lookup,label\na,alpha\nb,beta\nd,delta\n").unwrap();
        let left_before = std::fs::read(&left).unwrap();
        let right_before = std::fs::read(&right).unwrap();
        let parameter = serde_json::to_string(&json!({
            "join": {
                "right_path":"right.csv",
                "left_keys":["k"],
                "right_keys":["lookup"],
                "kind":"inner",
                "memory_budget_bytes":8 * 1024 * 1024,
                "temporary_storage_budget_bytes":16 * 1024 * 1024,
                "output_row_limit":100
            },
            "query": {
                "columns":["k","amount","right.label"],
                "filters":[{"column":"amount","comparison":"gte","value":"20"}],
                "expressions":[{"name":"adjusted","op":"add","left":"amount","right":1.5}]
            }
        }))
        .unwrap();

        let report = TypedTable::stream_typed_join_pipeline_to_output(
            &left,
            &output,
            b',',
            &parameter,
            &Job::new(),
        )
        .unwrap();
        assert_eq!(report["operation"], "stream-typed-join-pipeline");
        assert_eq!(report["join"]["output_rows"], 2);
        assert_eq!(report["query"]["input_rows"], 2);
        assert_eq!(report["query"]["output_rows"], 1);
        assert!(report["intermediate_bytes"].as_u64().unwrap() > 0);
        assert_eq!(
            std::fs::read_to_string(&output).unwrap(),
            "k,amount,right.label,adjusted\nb,20,beta,21.5\n"
        );
        assert_eq!(std::fs::read(&left).unwrap(), left_before);
        assert_eq!(std::fs::read(&right).unwrap(), right_before);

        let parquet_output = directory.path().join("result.parquet");
        let parquet_report = TypedTable::stream_typed_join_pipeline_to_output(
            &left,
            &parquet_output,
            b',',
            &parameter,
            &Job::new(),
        )
        .unwrap();
        assert_eq!(parquet_report["query"]["output_rows"], 1);
        let parquet_table =
            TypedTable::from_path(&parquet_output, None, SchemaRequest::default(), &Job::new())
                .unwrap();
        assert_eq!(parquet_table.rows, 1);
        assert_eq!(
            parquet_table.columns[parquet_table.column_index("amount").unwrap()].values[0],
            Scalar::Int64(20)
        );
        assert_eq!(
            parquet_table.columns[parquet_table.column_index("adjusted").unwrap()].values[0],
            Scalar::Float64(21.5)
        );

        let grouped_output = directory.path().join("grouped.csv");
        let grouped_parameter = serde_json::to_string(&json!({
            "join": {
                "right_path":"right.csv",
                "left_keys":["k"],
                "right_keys":["lookup"],
                "kind":"inner",
                "memory_budget_bytes":8 * 1024 * 1024,
                "temporary_storage_budget_bytes":16 * 1024 * 1024,
                "output_row_limit":100
            },
            "query": {
                "columns":[],
                "group_by":["right.label"],
                "aggregations":[
                    {"name":"sum_amount","column":"amount","function":"sum"},
                    {"name":"row_count","column":"amount","function":"count"}
                ]
            }
        }))
        .unwrap();
        let grouped_report = TypedTable::stream_typed_join_pipeline_to_output(
            &left,
            &grouped_output,
            b',',
            &grouped_parameter,
            &Job::new(),
        )
        .unwrap();
        assert_eq!(grouped_report["join"]["output_rows"], 2);
        assert_eq!(grouped_report["query"]["output_rows"], 2);
        let mut grouped_rows = csv::Reader::from_path(&grouped_output)
            .unwrap()
            .records()
            .collect::<std::result::Result<Vec<_>, _>>()
            .unwrap();
        grouped_rows.sort_by(|left, right| left[0].cmp(&right[0]));
        assert_eq!(
            grouped_rows[0].iter().collect::<Vec<_>>(),
            ["alpha", "10", "1"]
        );
        assert_eq!(
            grouped_rows[1].iter().collect::<Vec<_>>(),
            ["beta", "20", "1"]
        );

        let output_before = std::fs::read(&output).unwrap();
        assert!(TypedTable::stream_typed_join_pipeline_to_output(
            &left,
            &output,
            b',',
            &parameter,
            &Job::new()
        )
        .is_err());
        assert_eq!(std::fs::read(&output).unwrap(), output_before);

        let failed_output = directory.path().join("failed.csv");
        let invalid_parameter = serde_json::to_string(&json!({
            "join": {
                "right_path":"right.csv",
                "left_keys":["k"],
                "right_keys":["lookup"],
                "kind":"inner"
            },
            "query": {
                "columns":["k"],
                "filter":{"column":"unknown","comparison":"eq","value":"x"}
            }
        }))
        .unwrap();
        assert!(TypedTable::stream_typed_join_pipeline_to_output(
            &left,
            &failed_output,
            b',',
            &invalid_parameter,
            &Job::new(),
        )
        .is_err());
        assert!(
            !failed_output.exists(),
            "a failed post-join query must not publish output"
        );
        assert_eq!(std::fs::read(&left).unwrap(), left_before);
        assert_eq!(std::fs::read(&right).unwrap(), right_before);
    }

    #[test]
    fn streaming_output_writer_enforces_exact_byte_limit() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("bounded-output.csv");
        let mut file = File::create(&path).unwrap();
        {
            let mut writer = OutputLimitWriter {
                file: &mut file,
                bytes_written: 0,
                max_bytes: 3,
                exceeded: false,
            };
            writer.write_all(b"abc").unwrap();
            assert!(writer.write_all(b"d").is_err());
            assert!(writer.exceeded);
            assert_eq!(writer.bytes_written, 3);
        }
        drop(file);
        assert_eq!(std::fs::read(path).unwrap(), b"abc");
    }

    #[test]
    fn streaming_source_reader_accepts_exact_limit_and_rejects_extra_bytes() {
        let mut exact = BoundedReader::new(Cursor::new(b"abc"), 3);
        let mut output = Vec::new();
        exact.read_to_end(&mut output).unwrap();
        assert_eq!(output, b"abc");

        let mut oversized = BoundedReader::new(Cursor::new(b"abcd"), 3);
        let mut output = Vec::new();
        let error = oversized.read_to_end(&mut output).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidData);
        assert_eq!(output, b"abc");
    }

    #[test]
    fn string_expressions_compose_and_bound_expansion() {
        let source = table(
            vec!["name", "site", "count"],
            vec![vec!["  Ada  ", " lab ", "1"], vec!["Grace", "", "2"]],
        );
        let mut typed = TypedTable::infer(&source, SchemaRequest::default(), &Job::new()).unwrap();
        let expression: StringExpr = serde_json::from_value(json!({
            "op": "concat",
            "values": [
                {"op": "trim", "value": {"op": "column", "name": "name"}},
                {"op": "literal", "value": " / "},
                {"op": "coalesce", "values": [
                    {"op": "upper", "value": {"op": "trim", "value": {"op": "column", "name": "site"}}},
                    {"op": "literal", "value": "Unknown"}
                ]}
            ]
        }))
        .unwrap();
        typed
            .derive_string_column(
                "display".into(),
                &expression,
                ColumnMetadata::default(),
                &Job::new(),
            )
            .unwrap();
        assert_eq!(
            typed.columns[3].values[0],
            Scalar::String("Ada / LAB".into())
        );
        assert_eq!(
            typed.columns[3].values[1],
            Scalar::String("Grace / Unknown".into())
        );
        let mut nodes = 0;
        assert!(validate_string_expression(
            &StringExpr::Column {
                name: "count".into()
            },
            &typed,
            1,
            &mut nodes
        )
        .is_err());
        let null_concat: StringExpr = serde_json::from_value(json!({
            "op": "concat",
            "values": [
                {"op": "column", "name": "site"},
                {"op": "literal", "value": "suffix"}
            ]
        }))
        .unwrap();
        typed
            .derive_string_column(
                "with_suffix".into(),
                &null_concat,
                ColumnMetadata::default(),
                &Job::new(),
            )
            .unwrap();
        assert_eq!(
            typed.columns[4].values[0],
            Scalar::String(" lab suffix".into())
        );
        assert_eq!(typed.columns[4].values[1], Scalar::Null);

        let large = table(vec!["text"], vec![vec![&"a".repeat(100_000)]]);
        let mut large = TypedTable::infer(&large, SchemaRequest::default(), &Job::new()).unwrap();
        let expansion = StringExpr::ReplaceLiteral {
            value: Box::new(StringExpr::Column {
                name: "text".into(),
            }),
            find: "a".into(),
            replace: "x".repeat(20),
        };
        let error = large
            .derive_string_column(
                "expanded".into(),
                &expansion,
                ColumnMetadata::default(),
                &Job::new(),
            )
            .unwrap_err();
        assert_eq!(error.kind, ErrorKind::Limit);
        assert_eq!(large.columns.len(), 1);
    }

    #[test]
    fn infers_column_types_and_uses_blank_only_null_semantics() {
        let source = table(
            vec![
                "bool", "signed", "unsigned", "real", "date", "time", "when", "text", "empty",
            ],
            vec![
                vec![
                    "yes",
                    "-2",
                    "18446744073709551615",
                    "1.25",
                    "2024-02-29",
                    "12:30:01.25",
                    "2024-02-29T12:30:01Z",
                    "  A ",
                    " ",
                ],
                vec![
                    "no",
                    "4",
                    "8",
                    "2.5",
                    "2025-01-01",
                    "00:00:00",
                    "2025-01-01 00:00:00+02:30",
                    "B",
                    "\t",
                ],
            ],
        );
        let typed = TypedTable::infer(&source, SchemaRequest::default(), &Job::new()).unwrap();
        let report = typed.schema_report();
        let kinds = report["columns"]
            .as_array()
            .unwrap()
            .iter()
            .map(|column| column["type"].as_str().unwrap())
            .collect::<Vec<_>>();
        assert_eq!(
            kinds,
            [
                "boolean", "int64", "uint64", "float64", "date", "time", "datetime", "string",
                "null"
            ]
        );
        assert_eq!(report["columns"][8]["missing"], 2);
        assert_eq!(
            report["missing_semantics"],
            "empty or whitespace-only cells are null; other text is preserved"
        );
        assert_eq!(report["columns"][6]["example"], "2024-02-29T12:30:01Z");
        let numeric_tokens = table(vec!["value"], vec![vec!["0"], vec!["1"]]);
        let numeric_schema =
            TypedTable::infer(&numeric_tokens, SchemaRequest::default(), &Job::new()).unwrap();
        assert_eq!(
            numeric_schema.schema_report()["columns"][0]["type"],
            "int64"
        );
        let overflow_integer = table(
            vec!["value"],
            vec![vec!["18446744073709551616"], vec!["2.5"]],
        );
        let overflow_schema =
            TypedTable::infer(&overflow_integer, SchemaRequest::default(), &Job::new()).unwrap();
        assert_eq!(
            overflow_schema.schema_report()["columns"][0]["type"],
            "string"
        );
        let mixed_float = table(vec!["value"], vec![vec!["1"], vec!["2.5"]]);
        let mixed_schema =
            TypedTable::infer(&mixed_float, SchemaRequest::default(), &Job::new()).unwrap();
        assert_eq!(
            mixed_schema.schema_report()["columns"][0]["type"],
            "float64"
        );
        let inexact_mixed = table(vec!["value"], vec![vec!["9007199254740993"], vec!["2.5"]]);
        let inexact_schema =
            TypedTable::infer(&inexact_mixed, SchemaRequest::default(), &Job::new()).unwrap();
        assert_eq!(
            inexact_schema.schema_report()["columns"][0]["type"],
            "string"
        );
    }

    #[test]
    fn direct_delimited_loader_matches_legacy_typed_inference() {
        let directory = tempfile::tempdir().unwrap();
        let input = directory.path().join("typed.tsv");
        std::fs::write(
            &input,
            "id\twhen\tgroup\tnote\n2\t2024-02-29T12:30:00Z\ta\t\"quoted\ttext\"\n1\t\tb\t \n\t2024-03-01T00:00:00Z\ta\tlast\n",
        )
        .unwrap();
        let request = SchemaRequest::from_json(
            r#"{"overrides":{"group":"categorical"},"metadata":{"group":{"label":"Study group","unit":null}}}"#,
        )
        .unwrap();
        let job = Job::new();
        let legacy = crate::load(&input, None, &job).unwrap();
        let inferred = TypedTable::infer(&legacy, request.clone(), &job).unwrap();
        let direct = TypedTable::from_path(&input, None, request, &job).unwrap();
        assert_eq!(direct.schema_report(), inferred.schema_report());
        assert_eq!(direct.preview_report(), inferred.preview_report());
    }

    #[test]
    fn direct_xlsx_loader_preserves_native_numeric_types_and_sheet_selection() {
        let input = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/two-sheets.xlsx");
        let job = Job::new();
        let first = TypedTable::from_path(&input, None, SchemaRequest::default(), &job).unwrap();
        assert_eq!(first.schema_report()["columns"][0]["type"], "string");
        assert_eq!(first.schema_report()["columns"][1]["type"], "float64");
        assert_eq!(first.schema_report()["columns"][2]["type"], "float64");
        assert_eq!(first.preview_report()["preview"][0][1], "1");
        assert_eq!(first.preview_report()["preview"][1][2], "4");

        let selected =
            TypedTable::from_path(&input, Some("Second sheet"), SchemaRequest::default(), &job)
                .unwrap();
        assert_eq!(selected.schema_report()["columns"][1]["type"], "float64");
        assert_eq!(selected.preview_report()["preview"][0][1], "42");
    }

    #[test]
    fn direct_xlsx_loader_applies_typed_overrides() {
        let input = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/table.xlsx");
        let request =
            SchemaRequest::from_json(r#"{"overrides":{"x":"float64","group":"categorical"}}"#)
                .unwrap();
        let typed = TypedTable::from_path(&input, None, request, &Job::new()).unwrap();
        assert_eq!(typed.schema_report()["columns"][0]["type"], "categorical");
        assert_eq!(typed.schema_report()["columns"][1]["type"], "float64");
        assert_eq!(typed.preview_report()["preview"][0][1], "1");
    }

    #[test]
    fn workspace_page_report_bounds_rows_and_text_and_observes_cancellation() {
        let long_text = "x".repeat(1_024);
        let source = crate::validate(
            vec!["note".into()],
            (0..MAX_WORKSPACE_PAGE_ROWS + 1)
                .map(|_| vec![long_text.clone()])
                .collect(),
        )
        .unwrap();
        let typed = TypedTable::infer(&source, SchemaRequest::default(), &Job::new()).unwrap();
        let report = typed
            .workspace_page_report(0, MAX_WORKSPACE_PAGE_ROWS, &Job::new())
            .unwrap();
        assert_eq!(report["total_rows"], MAX_WORKSPACE_PAGE_ROWS + 1);
        assert_eq!(report["displayed_rows"], MAX_WORKSPACE_PAGE_ROWS);
        assert_eq!(report["truncated"], true);
        assert_eq!(
            report["rows"][0][0].as_str().unwrap().chars().count(),
            MAX_WORKSPACE_TEXT_CHARS + 1
        );

        let cancelled = Job::new();
        cancelled.cancel();
        assert!(typed
            .workspace_page_report(0, MAX_WORKSPACE_PAGE_ROWS, &cancelled)
            .is_err());
    }

    #[test]
    fn workspace_query_filters_and_sorts_entire_typed_dataset_before_paging() {
        let source = table(
            vec!["id", "score"],
            vec![
                vec!["1", "1"],
                vec!["2", "5"],
                vec!["3", "3"],
                vec!["4", " "],
                vec!["5", "4"],
                vec!["6", "2"],
            ],
        );
        let mut typed = TypedTable::infer(&source, SchemaRequest::default(), &Job::new()).unwrap();
        let query = WorkspaceQuery::from_json(
            r#"{"filters":[{"column":"score","comparison":"gte","value":"2"}],"sort":{"column":"score","descending":true},"offset":1,"limit":2}"#,
        )
        .unwrap();
        let report = typed.workspace_query_report(query, &Job::new()).unwrap();
        assert_eq!(report["source_rows"], 6);
        assert_eq!(report["total_rows"], 4);
        assert_eq!(report["row_offset"], 1);
        assert_eq!(report["displayed_rows"], 2);
        assert_eq!(report["dataset_filtered"], true);
        assert_eq!(report["dataset_sort_column"], "score");
        assert_eq!(report["rows"][0][0], 5);
        assert_eq!(report["rows"][1][0], 3);
    }

    #[test]
    fn filtered_sorted_workspace_query_keeps_original_source_row_identities() {
        let source = table(
            vec!["id", "score"],
            vec![
                vec!["1", "1"],
                vec!["2", "5"],
                vec!["3", "3"],
                vec!["4", " "],
                vec!["5", "4"],
                vec!["6", "2"],
            ],
        );
        let mut typed = TypedTable::infer(&source, SchemaRequest::default(), &Job::new()).unwrap();
        let query = WorkspaceQuery::from_json(
            r#"{"filters":[{"column":"score","comparison":"gte","value":"2"}],"sort":{"column":"score","descending":true},"offset":1,"limit":2}"#,
        )
        .unwrap();
        let report = typed
            .workspace_query_report_with_source_rows(query, &Job::new())
            .unwrap();
        assert_eq!(report["rows"][0][0], 5);
        assert_eq!(report["rows"][1][0], 3);
        assert_eq!(report["source_row_indices"], serde_json::json!([4, 2]));
        assert_eq!(report["headers"], serde_json::json!(["id", "score"]));
        assert_eq!(report["schema"].as_array().unwrap().len(), 2);
        assert_eq!(report["rows"][0].as_array().unwrap().len(), 2);
    }

    #[test]
    fn bounded_delimited_query_matches_materialized_typed_results_and_keeps_one_page() {
        let without_sort_diagnostics = |mut report: serde_json::Value| {
            if let Some(report) = report.as_object_mut() {
                report.remove("external_sort_run_count");
                report.remove("external_sort_spool_bytes");
            }
            report
        };
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("typed-stream.csv");
        std::fs::write(
            &path,
            "id,active,when,group,note\n1,true,2024-01-01,A,first\n2,false,2024-01-02,B,second\n3,true,2024-01-03,A,\n4,true,2024-01-04,B,fourth\n5,true,2024-01-05,A,last\n",
        )
        .unwrap();
        let request = SchemaRequest {
            overrides: [("group".into(), ColumnType::Categorical)]
                .into_iter()
                .collect(),
            ..SchemaRequest::default()
        };
        let make_query = || WorkspaceQuery {
            offset: 1,
            limit: Some(1),
            filters: vec![
                WorkspaceFilter {
                    column: "active".into(),
                    comparison: TypedComparison::Eq,
                    value: "yes".into(),
                },
                WorkspaceFilter {
                    column: "id".into(),
                    comparison: TypedComparison::Gte,
                    value: "3".into(),
                },
            ],
            ..WorkspaceQuery::default()
        };
        let streamed = TypedTable::workspace_delimited_query_report(
            &path,
            b',',
            request.clone(),
            make_query(),
            &Job::new(),
        )
        .unwrap();
        let mut materialized = TypedTable::from_path(&path, None, request, &Job::new()).unwrap();
        let reference = materialized
            .workspace_query_report(make_query(), &Job::new())
            .unwrap();
        assert_eq!(without_sort_diagnostics(streamed.clone()), reference);
        assert_eq!(streamed["source_rows"], 5);
        assert_eq!(streamed["total_rows"], 3);
        assert_eq!(streamed["rows"].as_array().unwrap().len(), 1);
        assert_eq!(streamed["rows"][0][0], 4);
        assert_eq!(streamed["rows"][0][4], "fourth");
        assert_eq!(streamed["schema"][4]["missing"], 1);

        let sorted_query = WorkspaceQuery {
            sort: Some(WorkspaceSort {
                column: "id".into(),
                descending: true,
            }),
            ..make_query()
        };
        let sorted_streamed = TypedTable::workspace_delimited_query_report(
            &path,
            b',',
            SchemaRequest::default(),
            sorted_query,
            &Job::new(),
        )
        .unwrap();
        let sorted_reference =
            TypedTable::from_path(&path, None, SchemaRequest::default(), &Job::new())
                .unwrap()
                .workspace_query_report(
                    WorkspaceQuery {
                        sort: Some(WorkspaceSort {
                            column: "id".into(),
                            descending: true,
                        }),
                        ..make_query()
                    },
                    &Job::new(),
                )
                .unwrap();
        assert_eq!(
            without_sort_diagnostics(sorted_streamed.clone()),
            sorted_reference
        );
        assert_eq!(sorted_streamed["dataset_sort_column"], "id");

        let categorical_query = WorkspaceQuery {
            filters: vec![WorkspaceFilter {
                column: "group".into(),
                comparison: TypedComparison::Eq,
                value: "A".into(),
            }],
            sort: Some(WorkspaceSort {
                column: "group".into(),
                descending: true,
            }),
            ..WorkspaceQuery::default()
        };
        let categorical_streamed = TypedTable::workspace_delimited_query_report(
            &path,
            b',',
            SchemaRequest {
                overrides: [("group".into(), ColumnType::Categorical)]
                    .into_iter()
                    .collect(),
                ..SchemaRequest::default()
            },
            categorical_query,
            &Job::new(),
        )
        .unwrap();
        assert_eq!(categorical_streamed["total_rows"], 3);
        assert_eq!(categorical_streamed["rows"][0][3], "A");

        let empty = TypedTable::workspace_delimited_query_report(
            &path,
            b',',
            SchemaRequest::default(),
            WorkspaceQuery {
                filters: vec![WorkspaceFilter {
                    column: "id".into(),
                    comparison: TypedComparison::Gt,
                    value: "99".into(),
                }],
                ..WorkspaceQuery::default()
            },
            &Job::new(),
        )
        .unwrap();
        assert_eq!(empty["total_rows"], 0);
        assert_eq!(empty["rows"].as_array().unwrap().len(), 0);

        let cancelled = Job::new();
        cancelled.cancel();
        assert!(TypedTable::workspace_delimited_query_report(
            &path,
            b',',
            SchemaRequest::default(),
            WorkspaceQuery::default(),
            &cancelled,
        )
        .is_err());
    }

    #[test]
    fn workspace_query_external_merge_sorts_a_file_larger_than_the_materialized_limit() {
        use std::io::Write as _;

        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("large-stream.csv");
        let mut file = File::create(&path).unwrap();
        let payload = "x".repeat(1_024);
        writeln!(file, "bucket,id,payload").unwrap();
        for row in 0..20_000 {
            writeln!(file, "{},{},{payload}", row / 100, row).unwrap();
        }
        file.flush().unwrap();
        drop(file);
        assert!(std::fs::metadata(&path).unwrap().len() > MAX_BYTES);

        let query = WorkspaceQuery {
            offset: 2,
            limit: Some(2),
            filters: vec![WorkspaceFilter {
                column: "id".into(),
                comparison: TypedComparison::Gte,
                value: "0".into(),
            }],
            sort_keys: vec![
                WorkspaceSort {
                    column: "bucket".into(),
                    descending: false,
                },
                WorkspaceSort {
                    column: "id".into(),
                    descending: true,
                },
            ],
            ..WorkspaceQuery::default()
        };
        let report = TypedTable::workspace_delimited_query_report(
            &path,
            b',',
            SchemaRequest::default(),
            query,
            &Job::new(),
        )
        .unwrap();
        assert_eq!(report["source_rows"], 20_000);
        assert_eq!(report["total_rows"], 20_000);
        assert_eq!(report["row_offset"], 2);
        assert_eq!(report["displayed_rows"], 2);
        assert_eq!(report["rows"][0][0], 0);
        assert_eq!(report["rows"][0][1], 97);
        assert_eq!(report["rows"][1][0], 0);
        assert_eq!(report["rows"][1][1], 96);
        assert_eq!(report["dataset_sort_column"], "bucket");
        assert_eq!(report["dataset_sort_keys"].as_array().unwrap().len(), 2);
        assert!(report["external_sort_run_count"].as_u64().unwrap() > 1);
        assert!(report["external_sort_spool_bytes"].as_u64().unwrap() > 0);
        assert_eq!(
            report["rows"][0][2].as_str().unwrap().chars().count(),
            MAX_WORKSPACE_TEXT_CHARS + 1
        );
    }

    #[test]
    fn external_workspace_sort_preserves_uint64_order_stability_and_nulls_last() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("uint64-sort.csv");
        std::fs::write(
            &path,
            "key,label\n18446744073709551615,first\n18446744073709551615,second\n1,small\n,missing\n",
        )
        .unwrap();
        let report = TypedTable::workspace_delimited_query_report(
            &path,
            b',',
            SchemaRequest {
                overrides: [("key".into(), ColumnType::UInt64)].into_iter().collect(),
                ..SchemaRequest::default()
            },
            WorkspaceQuery {
                sort: Some(WorkspaceSort {
                    column: "key".into(),
                    descending: true,
                }),
                limit: Some(4),
                ..WorkspaceQuery::default()
            },
            &Job::new(),
        )
        .unwrap();
        assert_eq!(report["rows"][0][0], 18_446_744_073_709_551_615u64);
        assert_eq!(report["rows"][0][1], "first");
        assert_eq!(report["rows"][1][1], "second");
        assert_eq!(report["rows"][2][0], 1);
        assert_eq!(report["rows"][3][0], serde_json::Value::Null);
        assert_eq!(report["rows"][3][1], "missing");
    }

    #[test]
    fn descending_workspace_sort_keeps_nulls_after_values_and_offsets_clamp() {
        let source = table(
            vec!["id", "score"],
            vec![vec!["1", "1"], vec!["2", " "], vec!["3", "2"]],
        );
        let mut typed = TypedTable::infer(&source, SchemaRequest::default(), &Job::new()).unwrap();
        let query = WorkspaceQuery::from_json(
            r#"{"sort":{"column":"score","descending":true},"offset":1,"limit":2}"#,
        )
        .unwrap();
        let report = typed.workspace_query_report(query, &Job::new()).unwrap();
        assert_eq!(report["rows"][0][0], 1);
        assert_eq!(report["rows"][1][0], 2);

        let empty = WorkspaceQuery::from_json(r#"{"offset":99}"#).unwrap();
        let report = typed.workspace_query_report(empty, &Job::new()).unwrap();
        assert_eq!(report["row_offset"], 3);
        assert_eq!(report["displayed_rows"], 0);
        assert_eq!(report["truncated"], false);
    }

    #[test]
    fn workspace_query_rejects_unbounded_or_ambiguous_pages() {
        assert!(WorkspaceQuery::from_json(r#"{"limit":0}"#).is_err());
        assert!(WorkspaceQuery::from_json(r#"{"limit":101}"#).is_err());
        assert!(WorkspaceQuery::from_json(r#"{"unknown":1}"#).is_err());
        let too_many_filters = serde_json::json!({
            "filters": (0..9)
                .map(|_| serde_json::json!({
                    "column": "id",
                    "comparison": "eq",
                    "value": "1"
                }))
                .collect::<Vec<_>>()
        });
        assert!(WorkspaceQuery::from_json(&too_many_filters.to_string()).is_err());
        assert!(WorkspaceQuery::from_json(
            r#"{"sort_keys":[{"column":"x"},{"column":"x","descending":true}]}"#
        )
        .is_err());
        assert!(WorkspaceQuery::from_json(
            r#"{"sort":{"column":"x"},"sort_keys":[{"column":"y"}]}"#
        )
        .is_err());
        let too_many_sorts = serde_json::json!({
            "sort_keys": (0..9)
                .map(|index| serde_json::json!({"column": format!("c{index}")}))
                .collect::<Vec<_>>()
        });
        assert!(WorkspaceQuery::from_json(&too_many_sorts.to_string()).is_err());
    }

    #[test]
    fn typed_workspace_query_sorts_multiple_keys_and_keeps_nulls_last() {
        let source = table(
            vec!["group", "value", "id"],
            vec![
                vec!["b", "2", "0"],
                vec!["a", "2", "1"],
                vec!["a", "1", "2"],
                vec!["a", "", "3"],
                vec!["b", "1", "4"],
            ],
        );
        let mut typed = TypedTable::infer(&source, SchemaRequest::default(), &Job::new()).unwrap();
        let report = typed
            .workspace_query_report(
                WorkspaceQuery {
                    sort_keys: vec![
                        WorkspaceSort {
                            column: "group".into(),
                            descending: false,
                        },
                        WorkspaceSort {
                            column: "value".into(),
                            descending: true,
                        },
                    ],
                    ..WorkspaceQuery::default()
                },
                &Job::new(),
            )
            .unwrap();
        let ids = report["rows"]
            .as_array()
            .unwrap()
            .iter()
            .map(|row| row[2].as_i64().unwrap())
            .collect::<Vec<_>>();
        assert_eq!(ids, [1, 2, 3, 0, 4]);
        assert_eq!(report["dataset_sort_column"], "group");
        assert_eq!(report["dataset_sort_keys"].as_array().unwrap().len(), 2);
    }

    #[test]
    fn explicit_categorical_override_builds_dictionary_and_metadata() {
        let source = table(
            vec!["site"],
            vec![vec!["north"], vec!["south"], vec!["north"]],
        );
        let request = SchemaRequest::from_json(
            r#"{"overrides":{"site":"categorical"},"metadata":{"site":{"label":"Study site","unit":null}}}"#,
        )
        .unwrap();
        let typed = TypedTable::infer(&source, request, &Job::new()).unwrap();
        assert_eq!(typed.columns[0].categories, ["north", "south"]);
        assert_eq!(typed.columns[0].values[0], Scalar::Categorical(0));
        assert_eq!(typed.columns[0].values[1], Scalar::Categorical(1));
        assert_eq!(
            typed.columns[0].metadata.label.as_deref(),
            Some("Study site")
        );
        assert_eq!(typed.schema_report()["columns"][0]["categories"], 2);
    }

    #[test]
    fn typed_inner_join_matches_categories_by_label_and_never_matches_nulls() {
        let left_source = table(vec!["key"], vec![vec!["a"], vec!["b"], vec![""]]);
        let right_source = table(
            vec!["lookup", "value"],
            vec![vec!["b", "B"], vec!["a", "A"], vec!["", "missing"]],
        );
        let categorical = |name: &str| SchemaRequest {
            overrides: BTreeMap::from([(name.to_owned(), ColumnType::Categorical)]),
            metadata: BTreeMap::new(),
        };
        let left = TypedTable::infer(&left_source, categorical("key"), &Job::new()).unwrap();
        let right = TypedTable::infer(&right_source, categorical("lookup"), &Job::new()).unwrap();
        let joined = left
            .inner_join(right, "key", "lookup", &Job::new())
            .unwrap();
        assert_eq!(joined.rows, 2);
        assert_eq!(joined.columns[0].categories, ["a", "b"]);
        assert_eq!(
            joined.columns[0].values,
            [Scalar::Categorical(0), Scalar::Categorical(1)]
        );
        assert_eq!(
            joined.columns[1].values,
            [Scalar::String("A".into()), Scalar::String("B".into())]
        );
    }

    #[test]
    fn type_overrides_fail_atomically_on_invalid_or_unknown_data() {
        let source = table(vec!["score"], vec![vec!["1.5"], vec!["bad"]]);
        let request = SchemaRequest::from_json(r#"{"overrides":{"score":"float64"}}"#).unwrap();
        assert!(TypedTable::infer(&source, request, &Job::new()).is_err());
        assert!(SchemaRequest::from_json(&" ".repeat(MAX_SCHEMA_PARAMETER_BYTES + 1)).is_err());
        let unknown = SchemaRequest::from_json(r#"{"overrides":{"other":"int64"}}"#).unwrap();
        assert!(TypedTable::infer(&source, unknown, &Job::new()).is_err());
        let no_nulls = SchemaRequest::from_json(r#"{"overrides":{"score":"null"}}"#).unwrap();
        assert!(TypedTable::infer(&source, no_nulls, &Job::new()).is_err());
    }

    #[test]
    fn dates_reject_invalid_calendar_values_and_category_override_preserves_exact_text() {
        assert!(parse_date("2023-02-29").is_none());
        assert!(parse_time("24:00:00").is_none());
        assert!(parse_datetime("2025-01-01T12:00:00+99:00").is_none());
        assert_eq!(parse_date("2000-02-29").unwrap().day, 29);
        assert!(parse_datetime("éééé-01-01T12:00:00").is_none());

        let source = table(vec!["tag"], vec![vec![" a "], vec!["a"]]);
        let request = SchemaRequest {
            overrides: BTreeMap::from([("tag".into(), ColumnType::Categorical)]),
            metadata: BTreeMap::new(),
        };
        let typed = TypedTable::infer(&source, request, &Job::new()).unwrap();
        assert_eq!(typed.columns[0].categories, [" a ", "a"]);
        assert_eq!(
            typed.schema_report()["columns"][0]["type"],
            json!("categorical")
        );
    }

    #[test]
    fn parquet_export_rejects_mixed_datetime_semantics_and_out_of_range_values() {
        let directory = tempfile::tempdir().unwrap();
        let output = directory.path().join("invalid.parquet");
        let mixed = table(
            vec!["when"],
            vec![vec!["2025-01-01T12:00:00Z"], vec!["2025-01-01T12:00:00"]],
        );
        let typed = TypedTable::infer(&mixed, SchemaRequest::default(), &Job::new()).unwrap();
        assert!(typed.write_parquet(&output, &Job::new()).is_err());
        assert!(!output.exists());

        let old = table(vec!["when"], vec![vec!["0001-01-01T00:00:00Z"]]);
        let typed = TypedTable::infer(&old, SchemaRequest::default(), &Job::new()).unwrap();
        assert!(typed.write_parquet(&output, &Job::new()).is_err());
        assert!(!output.exists());
    }

    #[test]
    fn typed_sort_is_numeric_stable_and_places_nulls_last() {
        let source = table(
            vec!["value", "label"],
            vec![
                vec!["10", "first"],
                vec!["2", "two"],
                vec!["", "missing"],
                vec!["2", "second"],
            ],
        );
        let mut typed = TypedTable::infer(&source, SchemaRequest::default(), &Job::new()).unwrap();
        typed.sort_by("value", &Job::new()).unwrap();
        assert_eq!(
            typed.columns[0].values,
            vec![
                Scalar::Int64(2),
                Scalar::Int64(2),
                Scalar::Int64(10),
                Scalar::Null
            ]
        );
        assert_eq!(
            typed.columns[1]
                .values
                .iter()
                .map(|value| match value {
                    Scalar::String(value) => value.as_str(),
                    _ => panic!("expected string cell"),
                })
                .collect::<Vec<_>>(),
            vec!["two", "second", "first", "missing"]
        );
    }

    #[test]
    fn typed_text_filters_preserve_schema_values_and_null_semantics() {
        let source = table(
            vec!["group", "score"],
            vec![vec!["North", "1"], vec!["south", "2"], vec!["", "3"]],
        );
        let request = SchemaRequest {
            overrides: BTreeMap::from([("group".into(), ColumnType::Categorical)]),
            metadata: BTreeMap::new(),
        };
        let mut typed = TypedTable::infer(&source, request, &Job::new()).unwrap();
        typed
            .filter_text(
                "group",
                "NORTH",
                TextMatch::ContainsInsensitive,
                &Job::new(),
            )
            .unwrap();
        assert_eq!(typed.rows, 1);
        assert_eq!(typed.columns[0].kind, ColumnType::Categorical);
        assert_eq!(typed.columns[0].categories[0], "North");
        assert_eq!(typed.columns[0].values, [Scalar::Categorical(0)]);
        assert_eq!(typed.columns[1].values, [Scalar::Int64(1)]);
    }

    #[test]
    fn typed_text_transforms_preserve_categories_nulls_metadata_and_other_types() {
        let source = table(
            vec!["group", "note", "count"],
            vec![
                vec![" alpha ", "  Ada  ", "1"],
                vec!["alpha", "ada", "2"],
                vec!["beta", "Straße", "3"],
                vec!["", "  ", "4"],
            ],
        );
        let request = SchemaRequest {
            overrides: BTreeMap::from([
                ("group".into(), ColumnType::Categorical),
                ("note".into(), ColumnType::String),
            ]),
            metadata: BTreeMap::from([(
                "note".into(),
                ColumnMetadata {
                    label: Some("Notes".into()),
                    unit: None,
                },
            )]),
        };
        let mut typed = TypedTable::infer(&source, request, &Job::new()).unwrap();
        typed
            .normalize_text_column("group", "upper", &Job::new())
            .unwrap();
        typed
            .normalize_text_column("group", "trim", &Job::new())
            .unwrap();
        typed
            .normalize_text_column("note", "upper", &Job::new())
            .unwrap();
        typed
            .replace_literal_text("note", "A", "x", &Job::new())
            .unwrap();

        let group = &typed.columns[0];
        assert_eq!(group.kind, ColumnType::Categorical);
        assert_eq!(group.categories, ["ALPHA", "BETA"]);
        assert_eq!(
            group.values,
            [
                Scalar::Categorical(0),
                Scalar::Categorical(0),
                Scalar::Categorical(1),
                Scalar::Null
            ]
        );
        let note = &typed.columns[1];
        assert_eq!(note.kind, ColumnType::String);
        assert_eq!(note.metadata.label.as_deref(), Some("Notes"));
        assert_eq!(
            note.values,
            [
                Scalar::String("  xDx  ".into()),
                Scalar::String("xDx".into()),
                Scalar::String("STRxSSE".into()),
                Scalar::Null
            ]
        );
        assert_eq!(typed.columns[2].kind, ColumnType::Int64);
        assert_eq!(
            typed.columns[2].values,
            [
                Scalar::Int64(1),
                Scalar::Int64(2),
                Scalar::Int64(3),
                Scalar::Int64(4)
            ]
        );
        assert!(!typed.supports_text_transform("count").unwrap());
        assert!(typed
            .normalize_text_column("count", "upper", &Job::new())
            .is_err());
        assert!(typed
            .replace_literal_text("note", "", "x", &Job::new())
            .is_err());
    }

    #[test]
    fn typed_missing_fills_keep_scalar_types_and_distinct_null_semantics() {
        let source = table(
            vec!["score"],
            vec![vec!["01"], vec![""], vec!["3"], vec![" "], vec!["5"]],
        );
        let mut typed = TypedTable::infer(&source, SchemaRequest::default(), &Job::new()).unwrap();
        typed.fill_missing("score", "02", &Job::new()).unwrap();
        assert_eq!(typed.columns[0].kind, ColumnType::Int64);
        assert_eq!(
            typed.columns[0].values,
            [
                Scalar::Int64(1),
                Scalar::Int64(2),
                Scalar::Int64(3),
                Scalar::Int64(2),
                Scalar::Int64(5),
            ]
        );
        assert!(typed
            .fill_missing("score", "not a number", &Job::new())
            .is_err());
        assert!(typed.fill_missing("score", "  ", &Job::new()).is_err());
        assert_eq!(typed.columns[0].values[1], Scalar::Int64(2));

        let mut forward = TypedTable::infer(
            &table(
                vec!["score"],
                vec![vec![""], vec!["2"], vec![""], vec!["4"], vec![""]],
            ),
            SchemaRequest::default(),
            &Job::new(),
        )
        .unwrap();
        forward.fill_direction("score", true, &Job::new()).unwrap();
        assert_eq!(
            forward.columns[0].values,
            [
                Scalar::Null,
                Scalar::Int64(2),
                Scalar::Int64(2),
                Scalar::Int64(4),
                Scalar::Int64(4),
            ]
        );
        forward.fill_direction("score", false, &Job::new()).unwrap();
        assert_eq!(
            forward.columns[0].values,
            [
                Scalar::Int64(2),
                Scalar::Int64(2),
                Scalar::Int64(2),
                Scalar::Int64(4),
                Scalar::Int64(4),
            ]
        );
    }

    #[test]
    fn typed_deduplication_uses_types_nulls_and_first_row_order() {
        let source = table(
            vec!["key", "label"],
            vec![
                vec!["010", "first"],
                vec!["10", "second"],
                vec!["", "missing"],
                vec![" ", "another missing"],
            ],
        );
        let mut typed = TypedTable::infer(&source, SchemaRequest::default(), &Job::new()).unwrap();
        typed
            .deduplicate_rows(Some(&["key".into()]), &Job::new())
            .unwrap();
        assert_eq!(typed.rows, 2);
        assert_eq!(typed.columns[0].values, [Scalar::Int64(10), Scalar::Null]);
        assert_eq!(typed.columns[1].values[0], Scalar::String("first".into()));
        assert_eq!(typed.columns[1].values[1], Scalar::String("missing".into()));
    }

    #[test]
    fn typed_numeric_expression_propagates_nulls_and_comparison_uses_numeric_order() {
        let source = table(
            vec!["base", "delta"],
            vec![vec!["2", "1"], vec!["", "3"], vec!["10", "2"]],
        );
        let mut typed = TypedTable::infer(&source, SchemaRequest::default(), &Job::new()).unwrap();
        let expression: NumericExpr = serde_json::from_str(
            r#"{"op":"add","left":{"op":"column","name":"base"},"right":{"op":"column","name":"delta"}}"#,
        )
        .unwrap();
        typed
            .derive_numeric_column(
                "total".into(),
                &expression,
                ColumnMetadata::default(),
                &Job::new(),
            )
            .unwrap();
        assert_eq!(
            typed.columns[2].values,
            vec![Scalar::Float64(3.0), Scalar::Null, Scalar::Float64(12.0)]
        );
        typed
            .filter_compare("total", TypedComparison::Gte, "10", &Job::new())
            .unwrap();
        assert_eq!(typed.rows, 1);
        assert_eq!(typed.columns[2].values, vec![Scalar::Float64(12.0)]);
    }

    #[test]
    fn typed_delimited_export_preserves_lexemes_and_safes_text_cells() {
        let directory = tempfile::tempdir().unwrap();
        let input = directory.path().join("source.csv");
        let output = directory.path().join("result.csv");
        std::fs::write(
            &input,
            "value,count,note\n-2.5,002,\"=SUM(1,2)\"\n, ,plain\n ,003,space-only\n",
        )
        .unwrap();
        let typed =
            TypedTable::from_path(&input, None, SchemaRequest::default(), &Job::new()).unwrap();
        typed.write_delimited(&output, b',', &Job::new()).unwrap();
        let output = std::fs::read_to_string(&output).unwrap();
        assert!(output.contains("-2.5,002,\"'=SUM(1,2)\""));
        assert!(output.contains("\n, ,plain\n"));
        assert!(output.contains("\n ,003,space-only\n"));
    }

    #[test]
    fn numeric_expressions_reject_inexact_integer_conversion() {
        let source = table(vec!["large"], vec![vec!["9007199254740993"]]);
        let mut typed = TypedTable::infer(&source, SchemaRequest::default(), &Job::new()).unwrap();
        let expression: NumericExpr =
            serde_json::from_str(r#"{"op":"column","name":"large"}"#).unwrap();
        let error = typed
            .derive_numeric_column(
                "converted".into(),
                &expression,
                ColumnMetadata::default(),
                &Job::new(),
            )
            .unwrap_err();
        assert!(error.message.contains("exact float64 expression range"));
        assert_eq!(typed.columns.len(), 1);
    }
    #[test]
    fn streaming_typed_import_handles_large_delimited_source_and_parquet_roundtrip() {
        use arrow_array::RecordBatchReader;

        let directory = tempfile::tempdir().unwrap();
        let input = directory.path().join("large.csv");
        let output = directory.path().join("typed.parquet");
        {
            let mut source = File::create(&input).unwrap();
            writeln!(source, "id,active,group,day,payload").unwrap();
            let payload = "x".repeat(700);
            for row in 0..30_000u64 {
                let group = if row % 37 == 0 {
                    ""
                } else if row % 2 == 0 {
                    "alpha"
                } else {
                    "beta"
                };
                writeln!(
                    source,
                    "{row},{},{group},2026-01-02,{payload}",
                    row % 2 == 0
                )
                .unwrap();
            }
            source.sync_all().unwrap();
        }
        assert!(std::fs::metadata(&input).unwrap().len() > MAX_BYTES);
        let source_before = std::fs::read(&input).unwrap();
        let report = TypedTable::stream_import_delimited_to_parquet(
            &input,
            b',',
            &output,
            r#"{"overrides":{"group":"categorical"},"metadata":{"id":{"label":"Record ID","unit":"count"}}}"#,
            &Job::new(),
        )
        .unwrap();
        assert_eq!(report["rows"], 30_000);
        assert_eq!(report["columns"], 5);
        assert_eq!(std::fs::read(&input).unwrap(), source_before);

        let file = File::open(&output).unwrap();
        let mut reader =
            parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(file)
                .unwrap()
                .with_batch_size(2_000)
                .build()
                .unwrap();
        let schema = reader.schema();
        assert_eq!(schema.field(0).data_type(), &DataType::Int64);
        assert_eq!(schema.field(1).data_type(), &DataType::Boolean);
        assert!(matches!(
            schema.field(2).data_type(),
            DataType::Dictionary(_, _)
        ));
        assert_eq!(schema.field(3).data_type(), &DataType::Date32);
        assert_eq!(
            schema.field(0).metadata().get("localwright.label").unwrap(),
            "Record ID"
        );
        assert_eq!(
            schema.field(0).metadata().get("localwright.unit").unwrap(),
            "count"
        );
        let mut row_count = 0usize;
        let mut null_category_count = 0usize;
        let mut first_category = None;
        for batch in reader.by_ref() {
            let batch = batch.unwrap();
            row_count += batch.num_rows();
            let dictionary = batch
                .column(2)
                .as_any()
                .downcast_ref::<DictionaryArray<Int32Type>>()
                .unwrap();
            null_category_count += dictionary.null_count();
            if first_category.is_none() {
                let values = dictionary
                    .values()
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap();
                first_category = Some(values.value(0).to_owned());
            }
        }
        assert_eq!(row_count, 30_000);
        assert!(null_category_count > 0);
        assert_eq!(first_category.as_deref(), Some("beta"));

        let output_before = std::fs::read(&output).unwrap();
        assert!(TypedTable::stream_import_delimited_to_parquet(
            &input,
            b',',
            &output,
            "",
            &Job::new(),
        )
        .is_err());
        assert_eq!(std::fs::read(&output).unwrap(), output_before);
    }

    #[test]
    fn streaming_typed_import_rejects_mixed_datetime_semantics_and_cancels() {
        let directory = tempfile::tempdir().unwrap();
        let input = directory.path().join("mixed-time.csv");
        std::fs::write(&input, "time\n2026-01-02T03:04:05Z\n2026-01-02T03:04:05\n").unwrap();
        let output = directory.path().join("mixed.parquet");
        let error =
            TypedTable::stream_import_delimited_to_parquet(&input, b',', &output, "", &Job::new())
                .unwrap_err();
        assert!(error.message.contains("mixes timezone-aware"));
        assert!(!output.exists());

        let cancelled = Job::new();
        cancelled.cancel();
        let error =
            TypedTable::stream_import_delimited_to_parquet(&input, b',', &output, "", &cancelled)
                .unwrap_err();
        assert_eq!(error.kind, ErrorKind::Cancelled);
        assert!(!output.exists());
    }

    #[test]
    fn streaming_parquet_query_projects_filters_and_preserves_typed_output() {
        use arrow_array::RecordBatchReader;
        let directory = tempfile::tempdir().unwrap();
        let source_csv = directory.path().join("source.csv");
        let source_parquet = directory.path().join("source.parquet");
        let output = directory.path().join("query.parquet");
        std::fs::write(
            &source_csv,
            "id,label,score\n1,a,1.5\n2,b,2.5\n3,c,3.5\n4,d,4.5\n,,\n",
        )
        .unwrap();
        TypedTable::stream_import_delimited_to_parquet(
            &source_csv,
            b',',
            &source_parquet,
            r#"{"overrides":{"id":"int64","score":"float64"}}"#,
            &Job::new(),
        )
        .unwrap();
        let source_before = std::fs::read(&source_parquet).unwrap();
        let report = TypedTable::stream_typed_query_to_output(
            &source_parquet, &output, b',',
            r#"{"columns":["label","score"],"filter":{"column":"id","comparison":"gte","value":"3"}}"#,
            &Job::new(),
        ).unwrap();
        assert_eq!(report["input_rows"], 5);
        assert_eq!(report["output_rows"], 2);
        assert_eq!(std::fs::read(&source_parquet).unwrap(), source_before);
        let mut reader = ParquetRecordBatchReaderBuilder::try_new(File::open(&output).unwrap())
            .unwrap()
            .with_batch_size(2)
            .build()
            .unwrap();
        let schema = reader.schema();
        assert_eq!(schema.fields().len(), 2);
        assert_eq!(schema.field(1).data_type(), &DataType::Float64);
        let batch = reader.next().unwrap().unwrap();
        assert_eq!(batch.num_rows(), 2);
        let scores = batch
            .column(1)
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();
        assert_eq!(scores.value(0), 3.5);
        assert_eq!(scores.value(1), 4.5);
        assert!(reader.next().is_none());

        let and_output = directory.path().join("and-query.parquet");
        let and_report = TypedTable::stream_typed_query_to_output(
            &source_parquet,
            &and_output,
            b',',
            r#"{"columns":["id","score"],"filters":[{"column":"id","comparison":"ne","value":"3"},{"column":"score","comparison":"gte","value":"1.5"}]}"#,
            &Job::new(),
        )
        .unwrap();
        assert_eq!(and_report["output_rows"], 3);

        let null_output = directory.path().join("null-query.parquet");
        let null_report = TypedTable::stream_typed_query_to_output(
            &source_parquet,
            &null_output,
            b',',
            r#"{"columns":["id"],"filter":{"column":"id","comparison":"is_null"}}"#,
            &Job::new(),
        )
        .unwrap();
        assert_eq!(null_report["output_rows"], 1);
        let mut null_reader =
            ParquetRecordBatchReaderBuilder::try_new(File::open(&null_output).unwrap())
                .unwrap()
                .build()
                .unwrap();
        let null_batch = null_reader.next().unwrap().unwrap();
        assert_eq!(null_batch.column(0).null_count(), 1);

        let non_null_output = directory.path().join("non-null-query.parquet");
        let non_null_report = TypedTable::stream_typed_query_to_output(
            &source_parquet,
            &non_null_output,
            b',',
            r#"{"columns":["id"],"filter":{"column":"id","comparison":"is_not_null"}}"#,
            &Job::new(),
        )
        .unwrap();
        assert_eq!(non_null_report["output_rows"], 4);

        let any_output = directory.path().join("or-query.parquet");
        let any_report = TypedTable::stream_typed_query_to_output(
            &source_parquet,
            &any_output,
            b',',
            r#"{"columns":["id"],"filter_logic":"any","filters":[{"column":"id","comparison":"eq","value":"1"},{"column":"id","comparison":"eq","value":"4"}]}"#,
            &Job::new(),
        )
        .unwrap();
        assert_eq!(any_report["filter_logic"], "any");
        assert_eq!(any_report["output_rows"], 2);
        let mut any_reader =
            ParquetRecordBatchReaderBuilder::try_new(File::open(&any_output).unwrap())
                .unwrap()
                .with_batch_size(8)
                .build()
                .unwrap();
        let any_batch = any_reader.next().unwrap().unwrap();
        let any_ids = any_batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(any_ids.values(), &[1, 4]);
        assert!(any_reader.next().is_none());

        let invalid_logic_output = directory.path().join("invalid-logic.parquet");
        assert!(TypedTable::stream_typed_query_to_output(
            &source_parquet,
            &invalid_logic_output,
            b',',
            r#"{"columns":["id"],"filter_logic":"xor","filters":[{"column":"id","comparison":"eq","value":"1"}]}"#,
            &Job::new(),
        )
        .is_err());
        assert!(!invalid_logic_output.exists());

        let before = std::fs::read(&output).unwrap();
        assert!(TypedTable::stream_typed_query_to_output(
            &source_parquet,
            &output,
            b',',
            r#"{"columns":["score"],"filter":{"column":"id","comparison":"gt","value":"0"}}"#,
            &Job::new(),
        )
        .is_err());
        assert_eq!(std::fs::read(&output).unwrap(), before);
    }

    #[test]
    fn streaming_parquet_query_filters_typed_temporal_columns() {
        use arrow_array::RecordBatchReader;

        for (days, expected) in [
            (
                0,
                Date {
                    year: 1970,
                    month: 1,
                    day: 1,
                },
            ),
            (
                -1,
                Date {
                    year: 1969,
                    month: 12,
                    day: 31,
                },
            ),
            (
                19_782,
                Date {
                    year: 2024,
                    month: 2,
                    day: 29,
                },
            ),
        ] {
            let date = date_from_days_since_epoch(days).unwrap();
            assert_eq!(date, expected);
            assert_eq!(i64::from(date.days_since_epoch()), days);
        }

        let directory = tempfile::tempdir().unwrap();
        let source_csv = directory.path().join("temporal.csv");
        let source_parquet = directory.path().join("temporal.parquet");
        std::fs::write(
            &source_csv,
            "day,clock,stamp,label\n2024-02-28,23:59:59.999999999,2024-03-01T00:00:00Z,a\n2024-02-29,00:00:00,2024-03-01T00:00:00+02:00,b\n2024-03-01,12:30:00,2024-03-01T00:00:00Z,c\n",
        )
        .unwrap();
        TypedTable::stream_import_delimited_to_parquet(
            &source_csv,
            b',',
            &source_parquet,
            r#"{"overrides":{"day":"date","clock":"time","stamp":"datetime","label":"categorical"}}"#,
            &Job::new(),
        )
        .unwrap();

        let date_output = directory.path().join("date.parquet");
        let date_report = TypedTable::stream_typed_query_to_output(
            &source_parquet,
            &date_output,
            b',',
            r#"{"columns":["day"],"filter":{"column":"day","comparison":"gte","value":"2024-02-29"}}"#,
            &Job::new(),
        )
        .unwrap();
        assert_eq!(date_report["output_rows"], 2);
        let date_reader =
            ParquetRecordBatchReaderBuilder::try_new(File::open(&date_output).unwrap())
                .unwrap()
                .with_batch_size(8)
                .build()
                .unwrap();
        assert_eq!(date_reader.schema().field(0).data_type(), &DataType::Date32);

        let time_output = directory.path().join("time.parquet");
        let time_report = TypedTable::stream_typed_query_to_output(
            &source_parquet,
            &time_output,
            b',',
            r#"{"columns":["clock"],"filter":{"column":"clock","comparison":"lte","value":"00:00:00"}}"#,
            &Job::new(),
        )
        .unwrap();
        assert_eq!(time_report["output_rows"], 1);

        let datetime_output = directory.path().join("datetime.parquet");
        let datetime_report = TypedTable::stream_typed_query_to_output(
            &source_parquet,
            &datetime_output,
            b',',
            r#"{"columns":["stamp"],"filter":{"column":"stamp","comparison":"lt","value":"2024-02-29T23:00:00Z"}}"#,
            &Job::new(),
        )
        .unwrap();
        assert_eq!(datetime_report["output_rows"], 1);
        let mut datetime_reader =
            ParquetRecordBatchReaderBuilder::try_new(File::open(&datetime_output).unwrap())
                .unwrap()
                .with_batch_size(8)
                .build()
                .unwrap();
        let datetime_batch = datetime_reader.next().unwrap().unwrap();
        let timestamps = datetime_batch
            .column(0)
            .as_any()
            .downcast_ref::<TimestampNanosecondArray>()
            .unwrap();
        assert_eq!(timestamps.value(0), 1_709_244_000_000_000_000);
        assert!(datetime_reader.next().is_none());

        let category_output = directory.path().join("category.parquet");
        let category_report = TypedTable::stream_typed_query_to_output(
            &source_parquet,
            &category_output,
            b',',
            r#"{"columns":["label"],"filter":{"column":"label","comparison":"eq","value":"b"}}"#,
            &Job::new(),
        )
        .unwrap();
        assert_eq!(category_report["output_rows"], 1);

        let invalid_timezone = directory.path().join("invalid-timezone.parquet");
        assert!(TypedTable::stream_typed_query_to_output(
            &source_parquet,
            &invalid_timezone,
            b',',
            r#"{"columns":["stamp"],"filter":{"column":"stamp","comparison":"eq","value":"2024-03-01T00:00:00"}}"#,
            &Job::new(),
        )
        .is_err());
        assert!(!invalid_timezone.exists());
    }

    #[test]
    fn streaming_grouped_query_aggregates_incrementally_with_typed_nulls() {
        use arrow_array::RecordBatchReader;

        let directory = tempfile::tempdir().unwrap();
        let source_csv = directory.path().join("groups.csv");
        let source_parquet = directory.path().join("groups.parquet");
        let output = directory.path().join("groups-result.parquet");
        std::fs::write(&source_csv, "group,score\nA,1\nA,3\nB,\nB,5\n,7\nC,\n").unwrap();
        TypedTable::stream_import_delimited_to_parquet(
            &source_csv,
            b',',
            &source_parquet,
            r#"{"overrides":{"group":"categorical","score":"float64"}}"#,
            &Job::new(),
        )
        .unwrap();
        let source_before = std::fs::read(&source_parquet).unwrap();
        let report = TypedTable::stream_typed_query_to_output(
            &source_parquet,
            &output,
            b',',
            r#"{"columns":[],"group_by":["group"],"aggregations":[{"name":"observed","column":"score","function":"count"},{"name":"total","column":"score","function":"sum"},{"name":"average","column":"score","function":"mean"},{"name":"sample_variance","column":"score","function":"variance"},{"name":"sample_sd","column":"score","function":"stddev"},{"name":"minimum","column":"score","function":"min"},{"name":"maximum","column":"score","function":"max"}]}"#,
            &Job::new(),
        )
        .unwrap();
        assert_eq!(report["input_rows"], 6);
        assert_eq!(report["output_rows"], 4);
        assert_eq!(report["aggregations"], 7);
        assert_eq!(std::fs::read(&source_parquet).unwrap(), source_before);

        let mut reader = ParquetRecordBatchReaderBuilder::try_new(File::open(&output).unwrap())
            .unwrap()
            .with_batch_size(8)
            .build()
            .unwrap();
        let schema = reader.schema();
        assert_eq!(schema.field(0).data_type(), &DataType::Utf8);
        assert_eq!(
            schema
                .field(0)
                .metadata()
                .get("localwright.logical_type")
                .map(String::as_str),
            Some("categorical")
        );
        assert_eq!(schema.field(1).data_type(), &DataType::Int64);
        assert_eq!(schema.field(2).data_type(), &DataType::Float64);
        assert_eq!(schema.field(3).data_type(), &DataType::Float64);
        assert_eq!(schema.field(4).data_type(), &DataType::Float64);
        assert!(schema.field(4).is_nullable());
        assert_eq!(schema.field(5).data_type(), &DataType::Float64);
        assert!(schema.field(5).is_nullable());
        assert_eq!(schema.field(6).data_type(), &DataType::Float64);
        assert_eq!(schema.field(7).data_type(), &DataType::Float64);
        assert!(schema.field(6).is_nullable());
        assert!(schema.field(7).is_nullable());
        assert_eq!(
            schema
                .field(2)
                .metadata()
                .get("localwright.aggregation")
                .map(String::as_str),
            Some("sum")
        );
        let batch = reader.next().unwrap().unwrap();
        let groups = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let counts = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let sums = batch
            .column(2)
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();
        let means = batch
            .column(3)
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();
        let variances = batch
            .column(4)
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();
        let standard_deviations = batch
            .column(5)
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();
        let minima = batch
            .column(6)
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();
        let maxima = batch
            .column(7)
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();
        let mut actual = std::collections::HashMap::new();
        for row in 0..batch.num_rows() {
            let key = if groups.is_null(row) {
                None
            } else {
                Some(groups.value(row).to_string())
            };
            actual.insert(
                key,
                (
                    counts.value(row),
                    (!sums.is_null(row)).then(|| sums.value(row)),
                    (!means.is_null(row)).then(|| means.value(row)),
                    (!variances.is_null(row)).then(|| variances.value(row)),
                    (!standard_deviations.is_null(row)).then(|| standard_deviations.value(row)),
                    (!minima.is_null(row)).then(|| minima.value(row)),
                    (!maxima.is_null(row)).then(|| maxima.value(row)),
                ),
            );
        }
        assert_eq!(
            actual.get(&Some("A".into())),
            Some(&(
                2,
                Some(4.0),
                Some(2.0),
                Some(2.0),
                Some(2.0_f64.sqrt()),
                Some(1.0),
                Some(3.0)
            ))
        );
        assert_eq!(
            actual.get(&Some("B".into())),
            Some(&(1, Some(5.0), Some(5.0), None, None, Some(5.0), Some(5.0)))
        );
        assert_eq!(
            actual.get(&None),
            Some(&(1, Some(7.0), Some(7.0), None, None, Some(7.0), Some(7.0)))
        );
        assert_eq!(
            actual.get(&Some("C".into())),
            Some(&(0, None, None, None, None, None, None))
        );
        assert!(reader.next().is_none());

        let global = directory.path().join("global.csv");
        let global_report = TypedTable::stream_typed_query_to_output(
            &source_parquet,
            &global,
            b',',
            r#"{"columns":[],"aggregations":[{"name":"mean_score","column":"score","function":"mean"}]}"#,
            &Job::new(),
        )
        .unwrap();
        assert_eq!(global_report["output_rows"], 1);
        let mut global_reader = csv::Reader::from_path(global).unwrap();
        let global_row = global_reader.records().next().unwrap().unwrap();
        assert!((global_row[0].parse::<f64>().unwrap() - 4.0).abs() < 1e-12);
        assert!(global_reader.records().next().is_none());
    }

    #[test]
    fn streaming_grouped_min_max_preserve_boolean_and_string_types() {
        use arrow_array::RecordBatchReader;

        let directory = tempfile::tempdir().unwrap();
        let source_csv = directory.path().join("ordered-groups.csv");
        let source_parquet = directory.path().join("ordered-groups.parquet");
        let output = directory.path().join("ordered-groups-result.parquet");
        std::fs::write(
            &source_csv,
            concat!(
                "group,word,enabled,category\n",
                "A,pear,true,zeta\n",
                "A,apple,false,alpha\n",
                "A,mango,true,beta\n",
                "B,z,true,omega\n",
                "B,a,false,delta\n",
                "C,,,\n",
            ),
        )
        .unwrap();
        let schema = json!({
            "overrides": {
                "group": "string",
                "word": "string",
                "enabled": "boolean",
                "category": "categorical",
            }
        })
        .to_string();
        TypedTable::stream_import_delimited_to_parquet(
            &source_csv,
            b',',
            &source_parquet,
            &schema,
            &Job::new(),
        )
        .unwrap();

        let query = json!({
            "columns": [],
            "group_by": ["group"],
            "aggregations": [
                {"name": "first_word", "column": "word", "function": "min"},
                {"name": "last_word", "column": "word", "function": "max"},
                {"name": "least_enabled", "column": "enabled", "function": "min"},
                {"name": "most_enabled", "column": "enabled", "function": "max"},
                {"name": "first_category", "column": "category", "function": "min"},
                {"name": "last_category", "column": "category", "function": "max"},
            ]
        })
        .to_string();
        let report = TypedTable::stream_typed_query_to_output(
            &source_parquet,
            &output,
            b',',
            &query,
            &Job::new(),
        )
        .unwrap();
        assert_eq!(report["input_rows"], 6);
        assert_eq!(report["output_rows"], 3);

        let mut reader = ParquetRecordBatchReaderBuilder::try_new(File::open(output).unwrap())
            .unwrap()
            .with_batch_size(8)
            .build()
            .unwrap();
        let schema = reader.schema();
        assert_eq!(schema.field(1).data_type(), &DataType::Utf8);
        assert_eq!(schema.field(2).data_type(), &DataType::Utf8);
        assert_eq!(schema.field(3).data_type(), &DataType::Boolean);
        assert_eq!(schema.field(4).data_type(), &DataType::Boolean);
        assert_eq!(schema.field(5).data_type(), &DataType::Utf8);
        assert_eq!(schema.field(6).data_type(), &DataType::Utf8);
        assert_eq!(
            schema
                .field(5)
                .metadata()
                .get("localwright.logical_type")
                .map(String::as_str),
            Some("categorical")
        );
        assert_eq!(
            schema
                .field(6)
                .metadata()
                .get("localwright.logical_type")
                .map(String::as_str),
            Some("categorical")
        );

        let batch = reader.next().unwrap().unwrap();
        let groups = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let first_words = batch
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let last_words = batch
            .column(2)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let least_enabled = batch
            .column(3)
            .as_any()
            .downcast_ref::<BooleanArray>()
            .unwrap();
        let most_enabled = batch
            .column(4)
            .as_any()
            .downcast_ref::<BooleanArray>()
            .unwrap();
        let first_categories = batch
            .column(5)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let last_categories = batch
            .column(6)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let mut actual = std::collections::HashMap::new();
        for row in 0..batch.num_rows() {
            actual.insert(
                groups.value(row).to_owned(),
                (
                    (!first_words.is_null(row)).then(|| first_words.value(row).to_owned()),
                    (!last_words.is_null(row)).then(|| last_words.value(row).to_owned()),
                    (!least_enabled.is_null(row)).then(|| least_enabled.value(row)),
                    (!most_enabled.is_null(row)).then(|| most_enabled.value(row)),
                    (!first_categories.is_null(row))
                        .then(|| first_categories.value(row).to_owned()),
                    (!last_categories.is_null(row)).then(|| last_categories.value(row).to_owned()),
                ),
            );
        }
        assert_eq!(
            actual.get("A"),
            Some(&(
                Some("apple".into()),
                Some("pear".into()),
                Some(false),
                Some(true),
                Some("alpha".into()),
                Some("zeta".into()),
            ))
        );
        assert_eq!(
            actual.get("B"),
            Some(&(
                Some("a".into()),
                Some("z".into()),
                Some(false),
                Some(true),
                Some("delta".into()),
                Some("omega".into()),
            ))
        );
        assert_eq!(actual.get("C"), Some(&(None, None, None, None, None, None)));
        assert!(reader.next().is_none());
    }

    #[test]
    fn streaming_grouped_sum_preserves_small_cancellation_residual() {
        let directory = tempfile::tempdir().unwrap();
        let source_csv = directory.path().join("cancellation.csv");
        let source_parquet = directory.path().join("cancellation.parquet");
        let output = directory.path().join("cancellation-result.csv");
        std::fs::write(
            &source_csv,
            "group,score\nk,10000000000000000\nk,1\nk,-10000000000000000\n",
        )
        .unwrap();
        TypedTable::stream_import_delimited_to_parquet(
            &source_csv,
            b',',
            &source_parquet,
            r#"{"overrides":{"group":"string","score":"float64"}}"#,
            &Job::new(),
        )
        .unwrap();
        TypedTable::stream_typed_query_to_output(
            &source_parquet,
            &output,
            b',',
            r#"{"columns":[],"group_by":["group"],"aggregations":[{"name":"sum","column":"score","function":"sum"}]}"#,
            &Job::new(),
        )
        .unwrap();
        let mut reader = csv::Reader::from_path(output).unwrap();
        let row = reader.records().next().unwrap().unwrap();
        // Independent reference for 1e16 + 1 - 1e16 in IEEE-754 arithmetic.
        assert_eq!(row.get(0), Some("k"));
        assert_eq!(row[1].parse::<f64>().unwrap(), 1.0);
    }

    #[test]
    fn grouped_sample_variance_uses_stable_welford_state_and_nulls_singletons() {
        let mut variance = StreamAggregateAccumulator::new(StreamAggregateFunction::Variance);
        let mut standard_deviation =
            StreamAggregateAccumulator::new(StreamAggregateFunction::StdDev);
        for offset in [-2.0, -1.0, 0.0, 1.0, 2.0] {
            let value = Scalar::Float64(1_000_000_000_000.0 + offset);
            variance.update(value.clone()).unwrap();
            standard_deviation.update(value).unwrap();
        }
        assert_eq!(variance.finish().unwrap(), Scalar::Float64(2.5));
        assert_eq!(
            standard_deviation.finish().unwrap(),
            Scalar::Float64(2.5_f64.sqrt())
        );
        let mut minimum = StreamAggregateAccumulator::new(StreamAggregateFunction::Min);
        let mut maximum = StreamAggregateAccumulator::new(StreamAggregateFunction::Max);
        for value in [Scalar::Float64(3.0), Scalar::Null, Scalar::Float64(-4.0)] {
            minimum.update(value.clone()).unwrap();
            maximum.update(value).unwrap();
        }
        assert_eq!(minimum.finish().unwrap(), Scalar::Float64(-4.0));
        assert_eq!(maximum.finish().unwrap(), Scalar::Float64(3.0));
        let mut exact_minimum = StreamAggregateAccumulator::new(StreamAggregateFunction::Min);
        exact_minimum
            .update(Scalar::UInt64(9_007_199_254_740_993))
            .unwrap();
        assert_eq!(
            exact_minimum.finish().unwrap(),
            Scalar::UInt64(9_007_199_254_740_993)
        );

        let mut singleton = StreamAggregateAccumulator::new(StreamAggregateFunction::Variance);
        singleton.update(Scalar::Null).unwrap();
        singleton.update(Scalar::Float64(9.0)).unwrap();
        assert!(matches!(singleton.finish().unwrap(), Scalar::Null));

        let empty = StreamAggregateAccumulator::new(StreamAggregateFunction::StdDev);
        assert!(matches!(empty.finish().unwrap(), Scalar::Null));

        let values = [
            1_000_000_000_000.0,
            1_000_000_000_001.0,
            1_000_000_000_002.0,
            1_000_000_000_003.0,
            1_000_000_000_004.0,
        ];
        let mut left = StreamAggregateAccumulator::new(StreamAggregateFunction::Variance);
        let mut right = StreamAggregateAccumulator::new(StreamAggregateFunction::Variance);
        let mut direct = StreamAggregateAccumulator::new(StreamAggregateFunction::Variance);
        for value in &values[..2] {
            left.update(Scalar::Float64(*value)).unwrap();
        }
        for value in &values[2..] {
            right.update(Scalar::Float64(*value)).unwrap();
        }
        for value in values {
            direct.update(Scalar::Float64(value)).unwrap();
        }
        let serialized = serde_json::to_string(&left).unwrap();
        let mut restored: StreamAggregateAccumulator = serde_json::from_str(&serialized).unwrap();
        restored.merge(right).unwrap();
        let merged = restored.finish().unwrap();
        let reference = direct.finish().unwrap();
        let (Scalar::Float64(merged), Scalar::Float64(reference)) = (merged, reference) else {
            panic!("variance result should be Float64")
        };
        assert!((merged - reference).abs() <= 1e-12);
    }

    #[test]
    fn spilled_wide_integer_sum_round_trips_and_allows_intermediate_cancellation() {
        let mut first = StreamAggregateAccumulator::new(StreamAggregateFunction::Sum);
        first.update(Scalar::Int64(i64::MAX)).unwrap();
        let encoded = serde_json::to_string(&first).unwrap();
        assert!(encoded.contains("9223372036854775807"));
        let mut restored: StreamAggregateAccumulator = serde_json::from_str(&encoded).unwrap();
        let mut later = StreamAggregateAccumulator::new(StreamAggregateFunction::Sum);
        later.update(Scalar::Int64(1)).unwrap();
        later.update(Scalar::Int64(-1)).unwrap();
        restored.merge(later).unwrap();
        assert_eq!(restored.finish().unwrap(), Scalar::Int64(i64::MAX));
    }

    #[test]
    fn disk_aggregate_spill_cleans_up_and_rejects_malformed_state() {
        let directory_path;
        {
            let spill = DiskAggregateSpill::new(1024 * 1024).unwrap();
            directory_path = spill._directory.path().to_owned();
            spill
                .database
                .execute(
                    "INSERT INTO partial_states(group_key, run_id, state_json) VALUES ('x', 0, 'not-json')",
                    [],
                )
                .unwrap();
            assert!(spill
                .for_each_merged_group(&Job::new(), 0, |_, _| Ok(()), || Ok(()))
                .is_err());
            assert!(directory_path.exists());
        }
        assert!(!directory_path.exists());
    }

    #[test]
    fn streaming_grouped_query_cancels_without_publishing_output() {
        let directory = tempfile::tempdir().unwrap();
        let source_csv = directory.path().join("groups.csv");
        let source_parquet = directory.path().join("groups.parquet");
        let output = directory.path().join("cancelled.parquet");
        std::fs::write(&source_csv, "group,score\nA,1\n").unwrap();
        TypedTable::stream_import_delimited_to_parquet(
            &source_csv,
            b',',
            &source_parquet,
            r#"{"overrides":{"group":"string","score":"float64"}}"#,
            &Job::new(),
        )
        .unwrap();
        let cancelled = Job::new();
        cancelled.cancel();
        let result = TypedTable::stream_typed_query_to_output(
            &source_parquet,
            &output,
            b',',
            r#"{"columns":[],"group_by":["group"],"aggregations":[{"name":"total","column":"score","function":"sum"}]}"#,
            &cancelled,
        );
        assert_eq!(result.unwrap_err().kind, ErrorKind::Cancelled);
        assert!(!output.exists());
    }

    #[test]
    fn streaming_grouped_extrema_preserve_large_unsigned_integers() {
        let directory = tempfile::tempdir().unwrap();
        let source_csv = directory.path().join("uint-values.csv");
        let source_parquet = directory.path().join("uint-values.parquet");
        let output = directory.path().join("uint-extrema.parquet");
        std::fs::write(
            &source_csv,
            "group,value\nA,9007199254740993\nA,18446744073709551614\n",
        )
        .unwrap();
        TypedTable::stream_import_delimited_to_parquet(
            &source_csv,
            b',',
            &source_parquet,
            r#"{"overrides":{"group":"string","value":"uint64"}}"#,
            &Job::new(),
        )
        .unwrap();
        TypedTable::stream_typed_query_to_output(
            &source_parquet,
            &output,
            b',',
            r#"{"columns":[],"group_by":["group"],"aggregations":[{"name":"minimum","column":"value","function":"min"},{"name":"maximum","column":"value","function":"max"}]}"#,
            &Job::new(),
        )
        .unwrap();
        let reader = ParquetRecordBatchReaderBuilder::try_new(File::open(output).unwrap()).unwrap();
        assert_eq!(reader.schema().field(1).data_type(), &DataType::UInt64);
        assert_eq!(reader.schema().field(2).data_type(), &DataType::UInt64);
        let batch = reader.build().unwrap().next().unwrap().unwrap();
        let minimum = batch
            .column(1)
            .as_any()
            .downcast_ref::<UInt64Array>()
            .unwrap();
        let maximum = batch
            .column(2)
            .as_any()
            .downcast_ref::<UInt64Array>()
            .unwrap();
        assert_eq!(minimum.value(0), 9_007_199_254_740_993);
        assert_eq!(maximum.value(0), 18_446_744_073_709_551_614);
    }

    #[test]
    fn streaming_grouped_sum_preserves_full_range_integer_values() {
        let directory = tempfile::tempdir().unwrap();
        let source_csv = directory.path().join("uint-sums.csv");
        let source_parquet = directory.path().join("uint-sums.parquet");
        let output = directory.path().join("uint-sums-result.parquet");
        std::fs::write(
            &source_csv,
            "group,value\nA,9007199254740993\nA,100\nB,18446744073709551614\n",
        )
        .unwrap();
        TypedTable::stream_import_delimited_to_parquet(
            &source_csv,
            b',',
            &source_parquet,
            r#"{"overrides":{"group":"string","value":"uint64"}}"#,
            &Job::new(),
        )
        .unwrap();
        TypedTable::stream_typed_query_to_output(
            &source_parquet,
            &output,
            b',',
            r#"{"columns":[],"group_by":["group"],"aggregations":[{"name":"total","column":"value","function":"sum"}]}"#,
            &Job::new(),
        )
        .unwrap();

        let reader =
            ParquetRecordBatchReaderBuilder::try_new(File::open(&output).unwrap()).unwrap();
        assert_eq!(reader.schema().field(1).data_type(), &DataType::UInt64);
        let batch = reader.build().unwrap().next().unwrap().unwrap();
        let groups = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let totals = batch
            .column(1)
            .as_any()
            .downcast_ref::<UInt64Array>()
            .unwrap();
        let actual = (0..batch.num_rows())
            .map(|row| (groups.value(row), totals.value(row)))
            .collect::<std::collections::HashMap<_, _>>();
        assert_eq!(actual["A"], 9_007_199_254_741_093);
        assert_eq!(actual["B"], 18_446_744_073_709_551_614);

        let signed_csv = directory.path().join("int-sums.csv");
        let signed_parquet = directory.path().join("int-sums.parquet");
        let signed_output = directory.path().join("int-sums-result.parquet");
        std::fs::write(
            &signed_csv,
            "group,value\nA,9007199254740993\nA,2\nB,9223372036854775807\n",
        )
        .unwrap();
        TypedTable::stream_import_delimited_to_parquet(
            &signed_csv,
            b',',
            &signed_parquet,
            r#"{"overrides":{"group":"string","value":"int64"}}"#,
            &Job::new(),
        )
        .unwrap();
        TypedTable::stream_typed_query_to_output(
            &signed_parquet,
            &signed_output,
            b',',
            r#"{"columns":[],"group_by":["group"],"aggregations":[{"name":"total","column":"value","function":"sum"}]}"#,
            &Job::new(),
        )
        .unwrap();
        let reader =
            ParquetRecordBatchReaderBuilder::try_new(File::open(&signed_output).unwrap()).unwrap();
        assert_eq!(reader.schema().field(1).data_type(), &DataType::Int64);
        let batch = reader.build().unwrap().next().unwrap().unwrap();
        let groups = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let totals = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let actual = (0..batch.num_rows())
            .map(|row| (groups.value(row), totals.value(row)))
            .collect::<std::collections::HashMap<_, _>>();
        assert_eq!(actual["A"], 9_007_199_254_740_995);
        assert_eq!(actual["B"], i64::MAX);
    }

    #[test]
    fn streaming_grouped_integer_sum_checks_final_range_after_wide_accumulation() {
        let directory = tempfile::tempdir().unwrap();
        for (name, kind, first, second) in [
            ("unsigned", "uint64", "18446744073709551615", "1"),
            ("signed", "int64", "9223372036854775807", "1"),
        ] {
            let source_csv = directory.path().join(format!("{name}.csv"));
            let source_parquet = directory.path().join(format!("{name}.parquet"));
            let output = directory.path().join(format!("{name}-overflow.parquet"));
            std::fs::write(&source_csv, format!("group,value\nA,{first}\nA,{second}\n")).unwrap();
            TypedTable::stream_import_delimited_to_parquet(
                &source_csv,
                b',',
                &source_parquet,
                &format!(r#"{{"overrides":{{"group":"string","value":"{kind}"}}}}"#),
                &Job::new(),
            )
            .unwrap();
            let error = TypedTable::stream_typed_query_to_output(
                &source_parquet,
                &output,
                b',',
                r#"{"columns":[],"group_by":["group"],"aggregations":[{"name":"total","column":"value","function":"sum"}]}"#,
                &Job::new(),
            )
            .unwrap_err();
            assert_eq!(error.kind, ErrorKind::Limit);
            assert!(!output.exists());
        }

        let cancellation_csv = directory.path().join("signed-cancellation.csv");
        let cancellation_parquet = directory.path().join("signed-cancellation.parquet");
        let cancellation_output = directory.path().join("signed-cancellation-result.parquet");
        std::fs::write(
            &cancellation_csv,
            "group,value\nA,9223372036854775807\nA,1\nA,-1\n",
        )
        .unwrap();
        TypedTable::stream_import_delimited_to_parquet(
            &cancellation_csv,
            b',',
            &cancellation_parquet,
            r#"{"overrides":{"group":"string","value":"int64"}}"#,
            &Job::new(),
        )
        .unwrap();
        TypedTable::stream_typed_query_to_output(
            &cancellation_parquet,
            &cancellation_output,
            b',',
            r#"{"columns":[],"group_by":["group"],"aggregations":[{"name":"total","column":"value","function":"sum"}]}"#,
            &Job::new(),
        )
        .unwrap();
        let batch =
            ParquetRecordBatchReaderBuilder::try_new(File::open(cancellation_output).unwrap())
                .unwrap()
                .build()
                .unwrap()
                .next()
                .unwrap()
                .unwrap();
        let total = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(total.value(0), i64::MAX);
    }

    #[test]
    fn streaming_grouped_query_spills_high_cardinality_and_merges_partial_states() {
        let directory = tempfile::tempdir().unwrap();
        let source_csv = directory.path().join("many-groups.csv");
        let source_parquet = directory.path().join("many-groups.parquet");
        let output = directory.path().join("many-groups-result.parquet");
        {
            let mut writer = csv::Writer::from_path(&source_csv).unwrap();
            writer.write_record(["group", "segment", "value"]).unwrap();
            for value in 0..=MAX_STREAM_GROUPS {
                let segment = if value < 1_000 {
                    format!("long-{}", "k".repeat(2_048))
                } else if value % 2 == 0 {
                    String::new()
                } else {
                    "x".to_owned()
                };
                writer
                    .write_record([value.to_string(), segment, "1".to_owned()])
                    .unwrap();
            }
            // These keys have states in the first spill run and later runs.
            let long_segment = format!("long-{}", "k".repeat(2_048));
            writer
                .write_record(["0", long_segment.as_str(), "3"])
                .unwrap();
            writer.write_record(["1", "x", "2"]).unwrap();
            writer
                .write_record(["0", long_segment.as_str(), ""])
                .unwrap();
            writer.flush().unwrap();
        }
        TypedTable::stream_import_delimited_to_parquet(
            &source_csv,
            b',',
            &source_parquet,
            r#"{"overrides":{"group":"int64","segment":"categorical","value":"int64"}}"#,
            &Job::new(),
        )
        .unwrap();
        let report = TypedTable::stream_typed_query_to_output(
            &source_parquet,
            &output,
            b',',
            r#"{"columns":[],"group_by":["group","segment"],"aggregations":[{"name":"n","column":"value","function":"count"},{"name":"total","column":"value","function":"sum"},{"name":"mean","column":"value","function":"mean"},{"name":"variance","column":"value","function":"variance"},{"name":"minimum","column":"value","function":"min"},{"name":"maximum","column":"value","function":"max"}]}"#,
            &Job::new(),
        )
        .unwrap();
        // Group 1 deliberately has two segment values (the generated long key
        // and the later "x" row), so the result contains two rows for that id.
        assert_eq!(report["output_rows"], MAX_STREAM_GROUPS as u64 + 2);
        assert!(report["group_spill_runs"].as_u64().unwrap() > 0);
        let reader = ParquetRecordBatchReaderBuilder::try_new(File::open(&output).unwrap())
            .unwrap()
            .with_batch_size(8_192)
            .build()
            .unwrap();
        let mut seen = std::collections::HashSet::new();
        let mut observed = HashMap::new();
        let long_key = format!("long-{}", "k".repeat(2_048));
        let mut rows = 0usize;
        for batch in reader {
            let batch = batch.unwrap();
            let groups = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            let segments = batch
                .column(1)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            let counts = batch
                .column(2)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            let totals = batch
                .column(3)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            for row in 0..batch.num_rows() {
                let segment_key = if segments.is_null(row) {
                    None
                } else {
                    Some(segments.value(row).to_owned())
                };
                assert!(seen.insert((groups.value(row), segment_key.clone())));
                if groups.value(row) == 0 {
                    assert!(segments.is_valid(row));
                    assert!(segments.value(row).starts_with("long-"));
                }
                if groups.value(row) == 1_000 {
                    assert!(segments.is_null(row));
                }
                if groups.value(row) <= 1 {
                    observed.insert(
                        (groups.value(row), segment_key),
                        (counts.value(row), totals.value(row)),
                    );
                }
            }
            rows += batch.num_rows();
        }
        assert_eq!(rows, MAX_STREAM_GROUPS + 2);
        assert_eq!(seen.len(), MAX_STREAM_GROUPS + 2);
        assert_eq!(observed[&(0, Some(long_key.clone()))], (2, 4));
        assert_eq!(observed[&(1, Some(long_key))], (1, 1));
        assert_eq!(observed[&(1, Some("x".to_owned()))], (1, 2));

        let cancelled_output = directory.path().join("many-groups-cancelled.parquet");
        let cancel_job = Job::new();
        let cancel_during_merge = cancel_job.clone();
        let mut cancel_after_merge_emit = || {
            cancel_during_merge.cancel();
            cancel_job.check()
        };
        let cancelled_result = TypedTable::stream_typed_query_to_output_with_merge_hook(
            &source_parquet,
            &cancelled_output,
            b',',
            r#"{"columns":[],"group_by":["group"],"aggregations":[{"name":"n","column":"value","function":"count"}]}"#,
            &cancel_job,
            Some(&mut cancel_after_merge_emit),
        );
        assert_eq!(cancelled_result.unwrap_err().kind, ErrorKind::Cancelled);
        assert!(!cancelled_output.exists());

        let limited_output = directory.path().join("many-groups-limited.parquet");
        let limited_query = r#"{"columns":[],"group_by":["group"],"aggregations":[{"name":"n","column":"value","function":"count"}],"memory_budget_bytes":1048576,"temporary_storage_budget_bytes":65536}"#;
        let error = TypedTable::stream_typed_query_to_output(
            &source_parquet,
            &limited_output,
            b',',
            limited_query,
            &Job::new(),
        )
        .unwrap_err();
        assert_eq!(error.kind, ErrorKind::Limit);
        assert!(!limited_output.exists());
    }

    #[test]
    fn streaming_typed_query_evaluates_nullable_arithmetic_expressions() {
        use arrow_array::RecordBatchReader;
        let directory = tempfile::tempdir().unwrap();
        let csv_path = directory.path().join("expression-source.csv");
        let parquet_path = directory.path().join("expression-source.parquet");
        std::fs::write(&csv_path, "id,score\n1,2.5\n2,4.0\n,\n").unwrap();
        TypedTable::stream_import_delimited_to_parquet(
            &csv_path,
            b',',
            &parquet_path,
            r#"{"overrides":{"id":"int64","score":"float64"}}"#,
            &Job::new(),
        )
        .unwrap();

        let arithmetic_output = directory.path().join("arithmetic.parquet");
        let arithmetic_report = TypedTable::stream_typed_query_to_output(
            &parquet_path,
            &arithmetic_output,
            b',',
            r#"{"columns":["id"],"expressions":[{"name":"adjusted","op":"add","left":"score","right":1.25}],"filter":{"column":"id","comparison":"gt","value":"0"}}"#,
            &Job::new(),
        )
        .unwrap();
        assert_eq!(arithmetic_report["output_rows"], 2);
        let mut reader =
            ParquetRecordBatchReaderBuilder::try_new(File::open(&arithmetic_output).unwrap())
                .unwrap()
                .with_batch_size(8)
                .build()
                .unwrap();
        let schema = reader.schema();
        assert_eq!(schema.field(1).data_type(), &DataType::Float64);
        assert_eq!(
            schema
                .field(1)
                .metadata()
                .get("localwright.logical_type")
                .unwrap(),
            "float64"
        );
        assert!(schema
            .field(1)
            .metadata()
            .contains_key("localwright.expression"));
        let batch = reader.next().unwrap().unwrap();
        let adjusted = batch
            .column(1)
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();
        assert_eq!(adjusted.value(0), 3.75);
        assert_eq!(adjusted.value(1), 5.25);

        let null_output = directory.path().join("null-expression.parquet");
        let null_report = TypedTable::stream_typed_query_to_output(
            &parquet_path,
            &null_output,
            b',',
            r#"{"columns":[],"expressions":[{"name":"null_plus","op":"add","left":"score","right":1.0}],"filter":{"column":"id","comparison":"eq","value":""}}"#,
            &Job::new(),
        )
        .unwrap();
        assert_eq!(null_report["output_rows"], 1);
        let mut reader =
            ParquetRecordBatchReaderBuilder::try_new(File::open(&null_output).unwrap())
                .unwrap()
                .build()
                .unwrap();
        let batch = reader.next().unwrap().unwrap();
        let values = batch
            .column(0)
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();
        assert!(values.is_null(0));

        let division_output = directory.path().join("division-by-zero.parquet");
        assert!(TypedTable::stream_typed_query_to_output(
            &parquet_path,
            &division_output,
            b',',
            r#"{"columns":["id"],"expressions":[{"name":"invalid","op":"div","left":"score","right":0.0}],"filter":{"column":"id","comparison":"gt","value":"0"}}"#,
            &Job::new(),
        )
        .is_err());
        assert!(!division_output.exists());

        let overflow_output = directory.path().join("non-finite-expression.parquet");
        assert!(TypedTable::stream_typed_query_to_output(
            &parquet_path,
            &overflow_output,
            b',',
            r#"{"columns":["id"],"expressions":[{"name":"overflow","op":"mul","left":1.7976931348623157e308,"right":2.0}],"filter":{"column":"id","comparison":"gt","value":"0"}}"#,
            &Job::new(),
        )
        .is_err());
        assert!(!overflow_output.exists());
    }

    #[test]
    fn streaming_parquet_query_handles_source_larger_than_materialization_limit() {
        let directory = tempfile::tempdir().unwrap();
        let csv = directory.path().join("wide.csv");
        let input = directory.path().join("wide.parquet");
        let output = directory.path().join("few.parquet");
        let mut source = File::create(&csv).unwrap();
        writeln!(source, "id,score,payload").unwrap();
        for row in 0..28_000u64 {
            let mut seed = row.wrapping_add(0x9e37_79b9);
            let payload = (0..800)
                .map(|_| {
                    seed = seed.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
                    char::from(b'a' + ((seed >> 32) % 26) as u8)
                })
                .collect::<String>();
            writeln!(source, "{row},{},{payload}", row as f64 / 10.0).unwrap();
        }
        source.sync_all().unwrap();
        assert!(std::fs::metadata(&csv).unwrap().len() > MAX_BYTES);
        TypedTable::stream_import_delimited_to_parquet(&csv, b',', &input, "", &Job::new())
            .unwrap();
        assert!(std::fs::metadata(&input).unwrap().len() > MAX_BYTES);
        let report = TypedTable::stream_typed_query_to_output(
            &input,
            &output,
            b',',
            r#"{"columns":["id","score"],"filter":{"column":"id","comparison":"gte","value":"27998"}}"#,
            &Job::new(),
        )
        .unwrap();
        assert_eq!(report["input_rows"], 28_000);
        assert_eq!(report["output_rows"], 2);
        let mut reader = ParquetRecordBatchReaderBuilder::try_new(File::open(&output).unwrap())
            .unwrap()
            .with_batch_size(8)
            .build()
            .unwrap();
        let mut ids = Vec::new();
        for batch in reader.by_ref() {
            let batch = batch.unwrap();
            let array = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            ids.extend((0..array.len()).map(|row| array.value(row)));
        }
        assert_eq!(ids, [27_998, 27_999]);
    }

    #[test]
    fn streaming_delimited_query_stages_typed_batches_and_writes_csv() {
        let directory = tempfile::tempdir().unwrap();
        let input = directory.path().join("wide.tsv");
        let output = directory.path().join("result.csv");
        let mut source = File::create(&input).unwrap();
        writeln!(source, "id\tscore\tnote\tpayload").unwrap();
        for row in 0..24_000u64 {
            let mut seed = row.wrapping_add(0x517c_c1b7);
            let payload = (0..800)
                .map(|_| {
                    seed = seed.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
                    char::from(b'a' + ((seed >> 32) % 26) as u8)
                })
                .collect::<String>();
            let note = if row >= 23_998 {
                "=SUM(A1:A2)"
            } else {
                "ordinary text"
            };
            writeln!(source, "{row}\t{}\t{note}\t{payload}", row as f64 / 4.0).unwrap();
        }
        source.sync_all().unwrap();
        assert!(std::fs::metadata(&input).unwrap().len() > MAX_BYTES);
        let source_before = std::fs::metadata(&input).unwrap();
        let source_before_modified = source_before.modified().unwrap();
        let report = TypedTable::stream_delimited_query_to_output(
            &input,
            b'\t',
            &output,
            b',',
            r#"{"columns":["id","score","note"],"filters":[{"column":"id","comparison":"gte","value":"23998"},{"column":"score","comparison":"gte","value":"5999.5"}],"schema":{"overrides":{"id":"int64","score":"float64","note":"string"}}}"#,
            &Job::new(),
        )
        .unwrap();
        assert_eq!(report["typed_stage_rows"], 24_000);
        assert_eq!(report["output_rows"], 2);
        let source_after = std::fs::metadata(&input).unwrap();
        assert_eq!(source_after.len(), source_before.len());
        assert_eq!(source_after.modified().unwrap(), source_before_modified);
        let mut csv_reader = csv::Reader::from_path(&output).unwrap();
        assert_eq!(
            csv_reader.headers().unwrap().iter().collect::<Vec<_>>(),
            ["id", "score", "note"]
        );
        let rows = csv_reader
            .records()
            .collect::<std::result::Result<Vec<_>, _>>()
            .unwrap();
        assert_eq!(rows.len(), 2);
        assert_eq!(&rows[0][0], "23998");
        assert_eq!(&rows[1][0], "23999");
        assert_eq!(&rows[0][2], "'=SUM(A1:A2)");
    }

    #[test]
    fn streaming_string_expressions_preserve_nulls_categories_and_csv_reference_values() {
        use arrow_array::RecordBatchReader;

        let directory = tempfile::tempdir().unwrap();
        let input = directory.path().join("strings.tsv");
        let output = directory.path().join("strings.csv");
        std::fs::write(&input, "note\tid\tcategory\n  Hello   WORLD  \t1\talpha\nStraße\t2\tbeta\n\t3\talpha\n  Ada Lovelace  \t4\tbeta\n").unwrap();
        let request = r#"{
          "columns":["category"],
          "string_expressions":[
            {"name":"category_upper","expression":{"op":"upper","value":{"op":"column","name":"category"}}},
            {"name":"normalized","expression":{"op":"lower","value":{"op":"trim","value":{"op":"column","name":"note"}}}},
            {"name":"wrapped","expression":{"op":"concat","values":[{"op":"literal","value":"["},{"op":"column","name":"note"},{"op":"literal","value":"]"}]}},
            {"name":"fallback","expression":{"op":"coalesce","values":[{"op":"column","name":"note"},{"op":"literal","value":"(missing)"}]}}
          ],
          "schema":{"overrides":{"category":"categorical","note":"string"}}
        }"#;
        let report = TypedTable::stream_delimited_query_to_output(
            &input,
            b'\t',
            &output,
            b',',
            request,
            &Job::new(),
        )
        .unwrap();
        assert_eq!(report["output_rows"], 4);
        assert_eq!(report["string_expressions"].as_array().unwrap().len(), 4);
        let mut csv_reader = csv::Reader::from_path(&output).unwrap();
        assert_eq!(
            csv_reader.headers().unwrap().iter().collect::<Vec<_>>(),
            [
                "category",
                "category_upper",
                "normalized",
                "wrapped",
                "fallback"
            ]
        );
        let rows = csv_reader
            .records()
            .collect::<std::result::Result<Vec<_>, _>>()
            .unwrap();
        // Independent hand-authored reference values also exercise Unicode case mapping.
        assert_eq!(&rows[0][1], "ALPHA");
        assert_eq!(&rows[0][2], "hello   world");
        assert_eq!(&rows[0][3], "[  Hello   WORLD  ]");
        assert_eq!(&rows[1][1], "BETA");
        assert_eq!(&rows[1][2], "straße");
        assert_eq!(&rows[1][3], "[Straße]");
        assert_eq!(&rows[2][2], "");
        assert_eq!(&rows[2][3], ""); // concat propagates null instead of turning it into empty text
        assert_eq!(&rows[2][4], "(missing)");
        assert_eq!(&rows[3][2], "ada lovelace");

        let parquet = directory.path().join("strings.parquet");
        TypedTable::stream_delimited_query_to_output(
            &input,
            b'\t',
            &parquet,
            b',',
            request,
            &Job::new(),
        )
        .unwrap();
        let mut reader = ParquetRecordBatchReaderBuilder::try_new(File::open(parquet).unwrap())
            .unwrap()
            .build()
            .unwrap();
        let schema = reader.schema();
        assert_eq!(
            schema
                .field(0)
                .metadata()
                .get("localwright.logical_type")
                .map(String::as_str),
            Some("categorical")
        );
        assert_eq!(schema.field(1).data_type(), &DataType::Utf8);
        let batch = reader.next().unwrap().unwrap();
        assert_eq!(batch.column(2).null_count(), 1);
    }

    #[test]
    fn streaming_string_expression_limits_validation_and_no_overwrite_are_enforced() {
        let directory = tempfile::tempdir().unwrap();
        let input = directory.path().join("oversized.csv");
        let parquet = directory.path().join("oversized.parquet");
        let mut file = File::create(&input).unwrap();
        writeln!(file, "text").unwrap();
        file.write_all(vec![b'x'; MAX_STRING_EXPRESSION_CELL_BYTES + 1].as_slice())
            .unwrap();
        file.write_all(b"\n").unwrap();
        drop(file);
        let query = r#"{"columns":[],"string_expressions":[{"name":"copy","expression":{"op":"column","name":"text"}}],"schema":{"overrides":{"text":"string"}}}"#;
        let error = TypedTable::stream_delimited_query_to_output(
            &input,
            b',',
            &parquet,
            b',',
            query,
            &Job::new(),
        )
        .unwrap_err();
        assert_eq!(error.kind, ErrorKind::Limit);
        assert!(!parquet.exists());

        // A batch-wide cap prevents many individually valid 1 MiB cells from
        // expanding one projected 8,192-row batch without bound.
        let batch_input = directory.path().join("batch-budget.parquet");
        let batch_schema = Arc::new(Schema::new(vec![Field::new("text", DataType::Utf8, false)]));
        let batch_values = (0..33)
            .map(|_| Some("y".repeat(MAX_STRING_EXPRESSION_CELL_BYTES)))
            .collect::<Vec<_>>();
        let batch = arrow_array::RecordBatch::try_new(
            batch_schema.clone(),
            vec![Arc::new(StringArray::from(batch_values)) as ArrayRef],
        )
        .unwrap();
        let mut batch_writer =
            ArrowWriter::try_new(File::create(&batch_input).unwrap(), batch_schema, None).unwrap();
        batch_writer.write(&batch).unwrap();
        batch_writer.close().unwrap();
        let batch_error = TypedTable::stream_typed_query_to_output(
            &batch_input,
            &parquet,
            b',',
            r#"{"columns":[],"string_expressions":[{"name":"copy","expression":{"op":"column","name":"text"}}]}"#,
            &Job::new(),
        )
        .unwrap_err();
        assert_eq!(batch_error.kind, ErrorKind::Limit);
        assert!(batch_error.message.contains("32 MiB generated-text budget"));
        assert!(!parquet.exists());

        let malformed = r#"{"columns":[],"string_expressions":[{"name":"bad","expression":{"op":"column","name":"absent"}}],"schema":{"overrides":{"text":"string"}}}"#;
        let error = TypedTable::stream_delimited_query_to_output(
            &input,
            b',',
            &parquet,
            b',',
            malformed,
            &Job::new(),
        )
        .unwrap_err();
        assert!(error.message.contains("Unknown string expression column"));
        assert!(!parquet.exists());

        let small = directory.path().join("small.csv");
        std::fs::write(&small, "text\nhello\n").unwrap();
        std::fs::write(&parquet, b"existing user data").unwrap();
        let existing = std::fs::read(&parquet).unwrap();
        let error = TypedTable::stream_delimited_query_to_output(
            &small,
            b',',
            &parquet,
            b',',
            query,
            &Job::new(),
        )
        .unwrap_err();
        assert_eq!(error.kind, ErrorKind::Collision);
        assert_eq!(std::fs::read(&parquet).unwrap(), existing);
    }
}
