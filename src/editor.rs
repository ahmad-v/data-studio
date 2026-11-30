//! Bounded, source-preserving native editor for typed Parquet tables.
//!
//! Cell changes live in a versioned sidecar project keyed by source row ordinal
//! and column name. This lets the editor work on one 100-row page at a time
//! without loading the source dataset just to change a cell.

use arrow_array::{
    types::Int32Type, Array, ArrayRef, BooleanArray, Date32Array, DictionaryArray, Float64Array,
    Int32Array, Int64Array, StringArray, Time64NanosecondArray, TimestampNanosecondArray,
    UInt32Array, UInt64Array,
};
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use iced::{
    widget::{button, checkbox, column, container, row, scrollable, text, text_input},
    Alignment, Element, Length, Task,
};
use parquet::arrow::{arrow_reader::ParquetRecordBatchReaderBuilder, ArrowWriter};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    path::{Path, PathBuf},
    sync::Arc,
    time::UNIX_EPOCH,
};

const PAGE_ROWS: usize = 30;
const MAX_UNDO: usize = 100;
const MAX_PROJECT_BYTES: u64 = 16 * 1024 * 1024;
const MAX_EDIT_CELLS: usize = 50_000;
const MAX_EDIT_OVERLAY_BYTES: usize = 8 * 1024 * 1024;
const MAX_CELL_BYTES: usize = 64 * 1024;
const MAX_INSERTED_ROW_CELLS: usize = 50_000;
const MAX_INSERTED_ROW_BYTES: usize = 8 * 1024 * 1024;
/// Row history stores fixed-size identity/removal deltas, never row payloads.
const MAX_ROW_HISTORY: usize = 10_000;
/// Also cap the serialized undo+redo metadata, independent of inserted values.
const MAX_ROW_HISTORY_BYTES: usize = 512 * 1024;
const MAX_ADDED_COLUMNS: usize = 128;
const MAX_COLUMN_HISTORY: usize = 100;
const INSERTED_ROW_ID: u64 = 1 << 63;
const ADDED_COLUMN_PREFIX: &str = "\u{001f}localwright-added-column:";

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
struct CellAddress {
    source_row: u64,
    column: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", content = "value", rename_all = "snake_case")]
enum EditedValue {
    Null,
    Boolean(bool),
    Int64(i64),
    UInt64(u64),
    Float64(String),
    Text(String),
    Temporal(String),
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
struct EditEntry {
    address: CellAddress,
    value: EditedValue,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
struct EditDelta {
    address: CellAddress,
    before: Option<EditedValue>,
    after: Option<EditedValue>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct SchemaDelta {
    source_column: String,
    before: Option<String>,
    after: Option<String>,
    #[serde(default)]
    before_removed: bool,
    #[serde(default)]
    after_removed: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct TypeDelta {
    source_column: String,
    before: Option<String>,
    after: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
struct RowDelta {
    id: u64,
    before_removed: bool,
    after_removed: bool,
}

fn row_delta_history_bytes(delta: &RowDelta) -> usize {
    serde_json::to_vec(delta).map_or(std::mem::size_of::<RowDelta>(), |bytes| bytes.len())
}

fn row_history_usage(undo: &[RowDelta], redo: &[RowDelta]) -> (usize, usize) {
    let entries = undo.len().saturating_add(redo.len());
    let bytes = undo.iter().chain(redo).map(row_delta_history_bytes).sum();
    (entries, bytes)
}

fn push_bounded_row_history(
    undo: &mut Vec<RowDelta>,
    redo: &mut Vec<RowDelta>,
    retained_bytes: usize,
    delta: RowDelta,
) -> Result<usize, String> {
    let delta_bytes = row_delta_history_bytes(&delta);
    if delta_bytes > MAX_ROW_HISTORY_BYTES {
        return Err("row history entry exceeds the 512 KiB aggregate history budget".into());
    }
    let mut bytes =
        retained_bytes.saturating_sub(redo.iter().map(row_delta_history_bytes).sum::<usize>());
    redo.clear();

    let target_entries = MAX_ROW_HISTORY * 9 / 10;
    let target_bytes = MAX_ROW_HISTORY_BYTES * 9 / 10;
    if undo.len().saturating_add(1) > MAX_ROW_HISTORY
        || bytes.saturating_add(delta_bytes) > MAX_ROW_HISTORY_BYTES
    {
        let mut drop_count = 0usize;
        let mut dropped_bytes = 0usize;
        while undo.len().saturating_sub(drop_count).saturating_add(1) > target_entries
            || bytes
                .saturating_sub(dropped_bytes)
                .saturating_add(delta_bytes)
                > target_bytes
        {
            let Some(oldest) = undo.get(drop_count) else {
                break;
            };
            dropped_bytes = dropped_bytes.saturating_add(row_delta_history_bytes(oldest));
            drop_count += 1;
        }
        if drop_count > 0 {
            undo.drain(..drop_count);
            bytes = bytes.saturating_sub(dropped_bytes);
        }
    }
    if undo.len().saturating_add(1) > MAX_ROW_HISTORY
        || bytes.saturating_add(delta_bytes) > MAX_ROW_HISTORY_BYTES
    {
        return Err(
            "row history exceeds its bounded entry or 512 KiB aggregate byte budget".into(),
        );
    }
    undo.push(delta);
    Ok(bytes.saturating_add(delta_bytes))
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
struct InsertedRow {
    id: u64,
    values: Vec<EditedValue>,
    /// Stable logical position. Missing on older sidecars, whose rows were
    /// appended after the source dataset.
    #[serde(default)]
    after_row: Option<u64>,
}

fn default_added_column_nullability() -> bool {
    true
}

fn null_edit_value() -> EditedValue {
    EditedValue::Null
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
struct AddedColumn {
    id: u64,
    name: String,
    kind: String,
    #[serde(default = "default_added_column_nullability")]
    nullable: bool,
    #[serde(default = "null_edit_value")]
    default_value: EditedValue,
}

impl AddedColumn {
    fn key(&self) -> String {
        format!("{ADDED_COLUMN_PREFIX}{}", self.id)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct AddedColumnDelta {
    id: u64,
    before_active: bool,
    after_active: bool,
}

#[derive(Clone, Debug, Default)]
struct EditOverlay {
    values: BTreeMap<CellAddress, EditedValue>,
    undo: Vec<EditDelta>,
    redo: Vec<EditDelta>,
    estimated_bytes: usize,
}

impl EditOverlay {
    fn get(&self, address: &CellAddress) -> Option<&EditedValue> {
        self.values.get(address)
    }

    fn set(&mut self, address: CellAddress, value: EditedValue) -> Result<(), String> {
        let before = self.values.get(&address).cloned();
        if before.as_ref() == Some(&value) {
            return Ok(());
        }
        let prior_bytes = before
            .as_ref()
            .map_or(0, |value| estimate_entry(&address, value));
        let new_bytes = estimate_entry(&address, &value);
        if new_bytes
            > MAX_CELL_BYTES
                .saturating_add(address.column.len())
                .saturating_add(32)
        {
            return Err("edited cell exceeds the 64 KiB limit".into());
        }
        let projected = self
            .estimated_bytes
            .saturating_sub(prior_bytes)
            .saturating_add(new_bytes);
        if projected > MAX_EDIT_OVERLAY_BYTES
            || (before.is_none() && self.values.len() >= MAX_EDIT_CELLS)
        {
            return Err("edit overlay is limited to 50,000 cells and 8 MiB".into());
        }
        self.values.insert(address.clone(), value.clone());
        self.estimated_bytes = projected;
        self.undo.push(EditDelta {
            address,
            before,
            after: Some(value),
        });
        if self.undo.len() > MAX_UNDO {
            self.undo.remove(0);
        }
        self.redo.clear();
        Ok(())
    }

    fn undo(&mut self) -> bool {
        let Some(delta) = self.undo.pop() else {
            return false;
        };
        self.put(delta.address.clone(), delta.before.clone());
        self.redo.push(delta);
        true
    }

    fn redo(&mut self) -> bool {
        let Some(delta) = self.redo.pop() else {
            return false;
        };
        self.put(delta.address.clone(), delta.after.clone());
        self.undo.push(delta);
        true
    }

    fn entries(&self) -> Vec<EditEntry> {
        self.values
            .iter()
            .map(|(address, value)| EditEntry {
                address: address.clone(),
                value: value.clone(),
            })
            .collect()
    }

    fn put(&mut self, address: CellAddress, value: Option<EditedValue>) {
        if let Some(old) = self.values.remove(&address) {
            self.estimated_bytes = self
                .estimated_bytes
                .saturating_sub(estimate_entry(&address, &old));
        }
        if let Some(value) = value {
            self.estimated_bytes = self
                .estimated_bytes
                .saturating_add(estimate_entry(&address, &value));
            self.values.insert(address, value);
        }
    }

    fn restore(
        entries: Vec<EditEntry>,
        undo: Vec<EditDelta>,
        redo: Vec<EditDelta>,
    ) -> Result<Self, String> {
        if entries.len() > MAX_EDIT_CELLS || undo.len() > MAX_UNDO || redo.len() > MAX_UNDO {
            return Err("saved edit project exceeds bounded cell or history limits".into());
        }
        let mut overlay = Self::default();
        for entry in entries {
            if overlay.values.contains_key(&entry.address) {
                return Err("saved edit project contains duplicate cell identities".into());
            }
            overlay.set(entry.address, entry.value)?;
        }
        overlay.undo = undo;
        overlay.redo = redo;
        let history_bytes = overlay
            .undo
            .iter()
            .chain(&overlay.redo)
            .map(estimate_delta)
            .sum::<usize>();
        if history_bytes > MAX_EDIT_OVERLAY_BYTES {
            return Err("saved undo history exceeds the 8 MiB limit".into());
        }
        Ok(overlay)
    }
}

fn estimate_entry(address: &CellAddress, value: &EditedValue) -> usize {
    address
        .column
        .len()
        .saturating_add(32)
        .saturating_add(serde_json::to_vec(value).map_or(MAX_CELL_BYTES, |bytes| bytes.len()))
}

fn estimate_delta(delta: &EditDelta) -> usize {
    estimate_entry(
        &delta.address,
        &delta.before.clone().unwrap_or(EditedValue::Null),
    )
    .saturating_add(estimate_entry(
        &delta.address,
        &delta.after.clone().unwrap_or(EditedValue::Null),
    ))
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct EditorProject {
    version: u8,
    source_path: String,
    source_size: u64,
    source_modified_nanos: Option<u128>,
    headers: Vec<String>,
    types: Vec<String>,
    edits: Vec<EditEntry>,
    undo: Vec<EditDelta>,
    redo: Vec<EditDelta>,
    #[serde(default)]
    view_query: Option<ViewQuery>,
    /// Output names keyed by their immutable source column names.
    /// Missing in v1 sidecars written before schema renaming was supported.
    #[serde(default)]
    column_renames: BTreeMap<String, String>,
    #[serde(default)]
    column_rename_undo: Vec<SchemaDelta>,
    #[serde(default)]
    column_rename_redo: Vec<SchemaDelta>,
    #[serde(default)]
    removed_columns: BTreeSet<String>,
    #[serde(default)]
    column_type_overrides: BTreeMap<String, String>,
    #[serde(default)]
    type_undo: Vec<TypeDelta>,
    #[serde(default)]
    type_redo: Vec<TypeDelta>,
    #[serde(default)]
    inserted_rows: Vec<InsertedRow>,
    #[serde(default)]
    removed_rows: BTreeSet<u64>,
    #[serde(default)]
    row_undo: Vec<RowDelta>,
    #[serde(default)]
    row_redo: Vec<RowDelta>,
    #[serde(default)]
    next_insert_id: u64,
    /// Typed values used only for future inserted rows. Keyed by immutable
    /// source field identity; absent entries remain null for nullable fields.
    #[serde(default)]
    row_defaults: BTreeMap<String, EditedValue>,
    #[serde(default)]
    added_columns: Vec<AddedColumn>,
    #[serde(default)]
    active_added_columns: BTreeSet<u64>,
    #[serde(default)]
    added_column_undo: Vec<AddedColumnDelta>,
    #[serde(default)]
    added_column_redo: Vec<AddedColumnDelta>,
    #[serde(default)]
    next_added_column_id: u64,
}

fn validate_row_project(
    project: &EditorProject,
    source_total: usize,
    nullable: &[bool],
    types: &[String],
) -> Result<(), String> {
    let (row_history_entries, row_history_bytes) =
        row_history_usage(&project.row_undo, &project.row_redo);
    if source_total as u64 >= INSERTED_ROW_ID
        || row_history_entries > MAX_ROW_HISTORY
        || row_history_bytes > MAX_ROW_HISTORY_BYTES
        || project.next_insert_id >= INSERTED_ROW_ID
    {
        return Err("saved row edits exceed the editor's bounded limits".into());
    }
    let mut inserted = BTreeSet::new();
    for row in &project.inserted_rows {
        if row.id & INSERTED_ROW_ID == 0
            || row.values.len() != project.headers.len()
            || !inserted.insert(row.id)
            || row.values.iter().enumerate().any(|(index, value)| {
                types.get(index).is_none_or(|kind| {
                    !saved_edit_matches_type(
                        value,
                        kind,
                        nullable.get(index).copied().unwrap_or(false),
                    )
                })
            })
        {
            return Err("saved inserted-row data is invalid".into());
        }
    }
    validate_inserted_row_budget(
        project
            .inserted_rows
            .iter()
            .map(|row| row.values.as_slice()),
    )?;
    let inserted_after = project
        .inserted_rows
        .iter()
        .map(|row| (row.id, row.after_row))
        .collect::<BTreeMap<_, _>>();
    validate_inserted_positions(&inserted, &inserted_after, source_total as u64)?;
    if project.removed_rows.iter().any(|id| {
        (*id & INSERTED_ROW_ID == 0 && *id >= source_total as u64)
            || (*id & INSERTED_ROW_ID != 0 && !inserted.contains(id))
    }) || project
        .row_undo
        .iter()
        .chain(&project.row_redo)
        .any(|delta| {
            delta.id & INSERTED_ROW_ID == 0 && delta.id >= source_total as u64
                || delta.id & INSERTED_ROW_ID != 0 && !inserted.contains(&delta.id)
        })
    {
        return Err(
            "saved row history refers to a row outside the source or inserted-row overlay".into(),
        );
    }
    let max_counter = inserted
        .iter()
        .map(|id| id & !INSERTED_ROW_ID)
        .max()
        .unwrap_or(0);
    if !inserted.is_empty() && project.next_insert_id <= max_counter {
        return Err("saved inserted-row identity counter is invalid".into());
    }
    if !inserted.is_empty()
        && project
            .view_query
            .as_ref()
            .is_some_and(|query| !query.is_empty())
    {
        return Err("saved projects with inserted rows must use source-order view".into());
    }
    let mut added_keys = BTreeMap::new();
    for column in &project.added_columns {
        if column.id >= project.next_added_column_id
            || added_keys.insert(column.key(), column).is_some()
            || added_column_arrow_type(&column.kind).is_err()
            || !saved_edit_matches_type(&column.default_value, &column.kind, column.nullable)
            || column.name.trim().is_empty()
            || column.name.len() > 256
            || column.name.chars().any(char::is_control)
        {
            return Err("saved added-column schema is invalid".into());
        }
    }
    if project.added_columns.len() > MAX_ADDED_COLUMNS
        || project.added_column_undo.len() > MAX_COLUMN_HISTORY
        || project.added_column_redo.len() > MAX_COLUMN_HISTORY
        || project
            .active_added_columns
            .iter()
            .any(|id| !project.added_columns.iter().any(|column| column.id == *id))
        || project
            .added_column_undo
            .iter()
            .chain(&project.added_column_redo)
            .any(|delta| {
                delta.before_active == delta.after_active
                    || !project
                        .added_columns
                        .iter()
                        .any(|column| column.id == delta.id)
            })
        || !validate_added_column_history(
            &project.added_columns,
            &project.active_added_columns,
            &project.added_column_undo,
            &project.added_column_redo,
        )
        || project
            .added_columns
            .iter()
            .any(|column| project.headers.contains(&column.key()))
    {
        return Err(
            "saved added-column history exceeds limits or refers to unknown columns".into(),
        );
    }
    let mut output_names = validate_column_renames(&project.headers, &project.column_renames)?
        .into_iter()
        .collect::<BTreeSet<_>>();
    for column in &project.added_columns {
        if !output_names.insert(column.name.clone()) {
            return Err("saved added-column names must be unique in the output schema".into());
        }
    }
    if project.edits.iter().any(|entry| {
        (entry.address.source_row >= source_total as u64
            && !inserted.contains(&entry.address.source_row))
            || (!project.headers.contains(&entry.address.column)
                && !added_keys.contains_key(&entry.address.column))
    }) {
        return Err("saved cell edit refers to a row or column outside the project schema".into());
    }
    if project.row_defaults.iter().any(|(column, value)| {
        let Some(index) = project.headers.iter().position(|header| header == column) else {
            return true;
        };
        types.get(index).is_none_or(|kind| {
            !saved_edit_matches_type(value, kind, nullable.get(index).copied().unwrap_or(false))
        })
    }) {
        return Err("saved inserted-row defaults do not match the source schema".into());
    }
    if project
        .inserted_rows
        .iter()
        .any(|row| !project.removed_rows.contains(&row.id))
        && project.inserted_rows.iter().any(|row| {
            row.values.iter().enumerate().any(|(index, value)| {
                !nullable.get(index).copied().unwrap_or(false) && matches!(value, EditedValue::Null)
            })
        })
    {
        return Err("saved inserted rows leave a required source field empty".into());
    }
    if project.edits.iter().any(|entry| {
        if let Some(column) = project
            .headers
            .iter()
            .position(|header| header == &entry.address.column)
        {
            !saved_edit_matches_type(&entry.value, &project.types[column], nullable[column])
        } else {
            added_keys.get(&entry.address.column).is_none_or(|column| {
                !saved_edit_matches_type(&entry.value, &column.kind, column.nullable)
            })
        }
    }) {
        return Err("saved cell edit does not match its declared type or nullability".into());
    }
    Ok(())
}

fn validate_inserted_row_budget<'a>(
    rows: impl IntoIterator<Item = &'a [EditedValue]>,
) -> Result<(), String> {
    let mut count = 0usize;
    let mut bytes = 0usize;
    for row in rows {
        count = count.saturating_add(row.len());
        for value in row {
            bytes =
                bytes.saturating_add(serde_json::to_vec(value).map_or(MAX_CELL_BYTES, |v| v.len()));
        }
    }
    if count > MAX_INSERTED_ROW_CELLS || bytes > MAX_INSERTED_ROW_BYTES {
        return Err(format!(
            "inserted rows exceed the bounded overlay budget ({} cells or {} MiB)",
            MAX_INSERTED_ROW_CELLS,
            MAX_INSERTED_ROW_BYTES / (1024 * 1024)
        ));
    }
    Ok(())
}

fn validate_inserted_positions(
    inserted: &BTreeSet<u64>,
    positions: &BTreeMap<u64, Option<u64>>,
    source_total: u64,
) -> Result<(), String> {
    if inserted.len() != positions.len()
        || positions.iter().any(|(id, after)| {
            !inserted.contains(id)
                || after.is_some_and(|anchor| {
                    anchor == *id
                        || (anchor & INSERTED_ROW_ID == 0 && anchor >= source_total)
                        || (anchor & INSERTED_ROW_ID != 0 && !inserted.contains(&anchor))
                })
        })
    {
        return Err("saved inserted-row position refers to an unknown row".into());
    }
    let mut children = BTreeMap::<u64, Vec<u64>>::new();
    for (id, anchor) in positions {
        if let Some(anchor) = anchor {
            if anchor & INSERTED_ROW_ID != 0 {
                children.entry(*anchor).or_default().push(*id);
            }
        }
    }
    let mut visited = BTreeSet::new();
    let mut stack = positions
        .iter()
        .filter_map(|(id, anchor)| anchor.is_none().then_some(*id))
        .collect::<Vec<_>>();
    stack.extend(positions.iter().filter_map(|(id, anchor)| {
        anchor
            .is_some_and(|parent| parent & INSERTED_ROW_ID == 0)
            .then_some(*id)
    }));
    while let Some(id) = stack.pop() {
        if !visited.insert(id) {
            return Err("saved inserted-row positions contain a cycle".into());
        }
        if let Some(descendants) = children.get(&id) {
            stack.extend(descendants.iter().copied());
        }
    }
    if visited.len() != inserted.len() {
        return Err("saved inserted-row positions contain a cycle".into());
    }
    Ok(())
}

fn inserted_children_by_parent(
    positions: &BTreeMap<u64, Option<u64>>,
) -> BTreeMap<Option<u64>, Vec<u64>> {
    let mut children = BTreeMap::<Option<u64>, Vec<u64>>::new();
    for (id, anchor) in positions {
        children.entry(*anchor).or_default().push(*id);
    }
    for ids in children.values_mut() {
        ids.sort_unstable();
    }
    children
}

fn ordered_insertions(anchor: Option<u64>, children: &BTreeMap<Option<u64>, Vec<u64>>) -> Vec<u64> {
    let mut ordered = Vec::new();
    let mut stack = children
        .get(&anchor)
        .into_iter()
        .flatten()
        .rev()
        .copied()
        .collect::<Vec<_>>();
    while let Some(id) = stack.pop() {
        ordered.push(id);
        stack.extend(children.get(&Some(id)).into_iter().flatten().rev().copied());
    }
    ordered
}

fn validate_added_column_history(
    columns: &[AddedColumn],
    active: &BTreeSet<u64>,
    undo: &[AddedColumnDelta],
    redo: &[AddedColumnDelta],
) -> bool {
    let known = columns
        .iter()
        .map(|column| column.id)
        .collect::<BTreeSet<_>>();
    let mut state = active.clone();
    for delta in undo.iter().rev() {
        if !known.contains(&delta.id) || state.contains(&delta.id) != delta.after_active {
            return false;
        }
        if delta.before_active {
            state.insert(delta.id);
        } else {
            state.remove(&delta.id);
        }
    }
    for delta in redo.iter().rev() {
        if !known.contains(&delta.id) || state.contains(&delta.id) != delta.before_active {
            return false;
        }
        if delta.after_active {
            state.insert(delta.id);
        } else {
            state.remove(&delta.id);
        }
    }
    true
}

fn saved_edit_matches_type(value: &EditedValue, kind: &str, nullable: bool) -> bool {
    match value {
        EditedValue::Null => nullable || kind == "null",
        EditedValue::Boolean(_) => kind == "boolean",
        EditedValue::Int64(_) => kind == "int64",
        EditedValue::UInt64(_) => kind == "uint64",
        EditedValue::Float64(value) => {
            kind == "float64" && value.parse::<f64>().is_ok_and(f64::is_finite)
        }
        EditedValue::Text(_) => matches!(kind, "string" | "categorical"),
        EditedValue::Temporal(value) => match kind {
            "date" => valid_date(value),
            "time" => valid_time(value),
            "datetime" => datetime_nanos(value, true).is_ok(),
            _ => false,
        },
    }
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct ViewQuery {
    filter_column: String,
    filter_comparison: String,
    filter_value: String,
    sort_column: String,
    sort_descending: bool,
    /// Ephemeral per-request overlay. It is deliberately excluded from the
    /// saved view query; the sidecar remains the source of persisted edits.
    #[serde(skip)]
    editor_overlay: Option<Value>,
}

impl ViewQuery {
    fn is_empty(&self) -> bool {
        self.filter_column.trim().is_empty() && self.sort_column.trim().is_empty()
    }

    fn parameter(&self, offset: usize) -> Result<String, String> {
        let filter_column = self.filter_column.trim();
        let filter_comparison = self.filter_comparison.trim().to_ascii_lowercase();
        let has_filter = !filter_column.is_empty() || !filter_comparison.is_empty();
        let filters = if has_filter {
            if filter_column.is_empty() {
                return Err("Enter a filter column name.".into());
            }
            if !matches!(
                filter_comparison.as_str(),
                "eq" | "ne" | "lt" | "lte" | "gt" | "gte"
            ) {
                return Err("Comparison must be eq, ne, lt, lte, gt, or gte.".into());
            }
            vec![serde_json::json!({
                "column": filter_column,
                "comparison": filter_comparison,
                "value": &self.filter_value,
            })]
        } else {
            Vec::new()
        };
        let sort_column = self.sort_column.trim();
        let sort = (!sort_column.is_empty()).then(|| {
            serde_json::json!({
                "column": sort_column,
                "descending": self.sort_descending,
            })
        });
        let query = serde_json::json!({
            "offset": offset,
            "limit": PAGE_ROWS,
            "filters": filters,
            "sort": sort,
        });
        let parameter = self
            .editor_overlay
            .as_ref()
            .map_or(query.clone(), |overlay| {
                serde_json::json!({
                    "editor_query": {
                        "query": query,
                        "overlay": overlay,
                    }
                })
            });
        serde_json::to_string(&parameter).map_err(|error| error.to_string())
    }
}

#[derive(Clone, Debug)]
struct Page {
    offset: usize,
    total: usize,
    query_total: usize,
    source_total: usize,
    source_row_indices: Vec<u64>,
    editor_overlay_applied: bool,
    headers: Vec<String>,
    column_keys: Vec<String>,
    types: Vec<String>,
    nullable: Vec<bool>,
    rows: Vec<Vec<Value>>,
}

impl Page {
    fn from_report(payload: &str) -> Result<Self, String> {
        if payload.len() > 4 * 1024 * 1024 {
            return Err("page response exceeds 4 MiB".into());
        }
        let report: Value = serde_json::from_str(payload).map_err(|error| error.to_string())?;
        if report["workspace_version"].as_u64() != Some(1) {
            return Err("unsupported typed table page version".into());
        }
        let headers = report["headers"]
            .as_array()
            .ok_or("page has no column headers")?
            .iter()
            .map(|value| {
                value
                    .as_str()
                    .map(str::to_owned)
                    .ok_or("invalid column header")
            })
            .collect::<Result<Vec<_>, _>>()?;
        let schema = report["schema"].as_array().ok_or("page has no schema")?;
        if headers.is_empty() || headers.len() != schema.len() {
            return Err("page schema does not match its headers".into());
        }
        let mut types = Vec::with_capacity(schema.len());
        let mut nullable = Vec::with_capacity(schema.len());
        for (index, field) in schema.iter().enumerate() {
            if field["name"].as_str() != Some(headers[index].as_str()) {
                return Err("schema column order does not match headers".into());
            }
            types.push(
                field["type"]
                    .as_str()
                    .ok_or("schema type is missing")?
                    .to_owned(),
            );
            nullable.push(
                field["nullable"]
                    .as_bool()
                    .ok_or("schema nullability is missing")?,
            );
        }
        let rows = report["rows"]
            .as_array()
            .ok_or("page has no rows")?
            .iter()
            .map(|row| {
                let values = row.as_array().ok_or("invalid table row")?;
                if values.len() != headers.len() {
                    return Err("table row width does not match schema".into());
                }
                Ok(values.clone())
            })
            .collect::<Result<Vec<_>, String>>()?;
        let offset = usize::try_from(
            report["row_offset"]
                .as_u64()
                .ok_or("page offset is missing")?,
        )
        .map_err(|_| "page offset exceeds platform limits")?;
        let total = usize::try_from(
            report["total_rows"]
                .as_u64()
                .ok_or("row count is missing")?,
        )
        .map_err(|_| "row count exceeds platform limits")?;
        let source_total = usize::try_from(report["source_rows"].as_u64().unwrap_or(total as u64))
            .map_err(|_| "source row count exceeds platform limits")?;
        let editor_overlay_applied = report["editor_overlay_applied"] == Value::Bool(true);
        if offset.saturating_add(rows.len()) > total
            || (!editor_overlay_applied && source_total < total)
        {
            return Err("page rows exceed the dataset bounds".into());
        }
        let source_row_indices = match report.get("source_row_indices") {
            Some(indices) => indices
                .as_array()
                .ok_or("source row identities are invalid")?
                .iter()
                .map(|value| value.as_u64().ok_or("source row identity is invalid"))
                .collect::<Result<Vec<_>, _>>()?,
            None => (offset..offset.saturating_add(rows.len()))
                .map(|row| u64::try_from(row).map_err(|_| "source row identity exceeds limits"))
                .collect::<Result<Vec<_>, _>>()?,
        };
        if source_row_indices.len() != rows.len() {
            return Err("source row identities do not match the page rows".into());
        }
        let column_keys = headers.clone();
        Ok(Self {
            offset,
            total,
            query_total: total,
            source_total,
            source_row_indices,
            editor_overlay_applied,
            headers,
            column_keys,
            types,
            nullable,
            rows,
        })
    }
}

#[derive(Debug, Clone)]
enum Message {
    Select(usize, usize),
    ToggleRangeSelection,
    CopySelection,
    PasteSelection,
    ClipboardRead(Option<String>),
    ClipboardWritten,
    Draft(String),
    Destination(String),
    RenameDraft(String),
    RenameColumn,
    ToggleColumnRemoved,
    TypeDraft(String),
    ConvertColumn,
    UndoRename,
    RedoRename,
    UndoType,
    RedoType,
    InsertRow,
    RemoveRow,
    UndoRow,
    RedoRow,
    RowDefaultDraft(String),
    SetRowDefault,
    ClearRowDefault,
    AddColumn,
    UndoAddedColumn,
    RedoAddedColumn,
    AddedColumnName(String),
    AddedColumnType(String),
    AddedColumnDefault(String),
    AddedColumnNullable(bool),
    FilterColumn(String),
    FilterComparison(String),
    FilterValue(String),
    SortColumn(String),
    ToggleSortDirection,
    ApplyView,
    ClearView,
    Apply,
    SetNull,
    Undo,
    Redo,
    Previous,
    Next,
    Save,
    Export,
    CancelExport,
    ExportProgress(u64, u64),
    Exported(Result<PathBuf, String>),
    PageLoaded(Result<(Box<Page>, ViewQuery), String>),
}

struct Editor {
    source: PathBuf,
    page: Page,
    source_headers: Vec<String>,
    source_types: Vec<String>,
    source_nullable: Vec<bool>,
    base_rows: Vec<Vec<Value>>,
    base_source_row_indices: Vec<u64>,
    overlay: EditOverlay,
    pending_project: Option<EditorProject>,
    active_query: ViewQuery,
    draft_query: ViewQuery,
    selected: Option<(usize, usize)>,
    selection_anchor: Option<(usize, usize)>,
    extend_selection: bool,
    draft: String,
    status: String,
    project_path: PathBuf,
    destination: String,
    rename_draft: String,
    column_renames: BTreeMap<String, String>,
    column_rename_undo: Vec<SchemaDelta>,
    column_rename_redo: Vec<SchemaDelta>,
    removed_columns: BTreeSet<String>,
    column_type_overrides: BTreeMap<String, String>,
    type_undo: Vec<TypeDelta>,
    type_redo: Vec<TypeDelta>,
    inserted_rows: BTreeMap<u64, Vec<EditedValue>>,
    inserted_after: BTreeMap<u64, Option<u64>>,
    removed_rows: BTreeSet<u64>,
    row_undo: Vec<RowDelta>,
    row_redo: Vec<RowDelta>,
    row_history_bytes: usize,
    next_insert_id: u64,
    row_defaults: BTreeMap<String, EditedValue>,
    row_default_draft: String,
    added_columns: Vec<AddedColumn>,
    active_added_columns: BTreeSet<u64>,
    added_column_undo: Vec<AddedColumnDelta>,
    added_column_redo: Vec<AddedColumnDelta>,
    next_added_column_id: u64,
    added_column_name: String,
    added_column_type: String,
    added_column_default: String,
    added_column_nullable: bool,
    type_draft: String,
    saved_source_size: u64,
    saved_source_modified_nanos: Option<u128>,
    export_job: Option<localwright_core::Job>,
    export_progress: Option<(u64, u64)>,
}

fn modified_nanos(path: &Path) -> Result<Option<u128>, String> {
    let metadata = fs::metadata(path).map_err(|error| error.to_string())?;
    Ok(metadata
        .modified()
        .ok()
        .and_then(|time| time.duration_since(UNIX_EPOCH).ok())
        .map(|duration| duration.as_nanos()))
}

#[derive(Clone, Copy, Debug)]
struct SourceFingerprint {
    size: u64,
    modified_at_nanos: Option<u128>,
}

struct EditedExport<'a> {
    source: &'a Path,
    output: &'a Path,
    fingerprint: SourceFingerprint,
    overlay: &'a EditOverlay,
    column_renames: &'a BTreeMap<String, String>,
    removed_columns: &'a BTreeSet<String>,
    column_type_overrides: &'a BTreeMap<String, String>,
    inserted_rows: &'a BTreeMap<u64, Vec<EditedValue>>,
    inserted_after: &'a BTreeMap<u64, Option<u64>>,
    removed_rows: &'a BTreeSet<u64>,
    added_columns: &'a [AddedColumn],
    active_added_columns: &'a BTreeSet<u64>,
    job: &'a localwright_core::Job,
}

fn project_path(source: &Path) -> PathBuf {
    let mut name = source.as_os_str().to_os_string();
    name.push(".dse.json");
    PathBuf::from(name)
}

fn typed_value_from_input(input: &str, kind: &str, nullable: bool) -> Result<EditedValue, String> {
    if input.len() > MAX_CELL_BYTES {
        return Err("cell input is limited to 64 KiB".into());
    }
    if input.chars().any(char::is_control) && !input.contains('\n') && !input.contains('\t') {
        return Err("cell contains unsupported control characters".into());
    }
    match kind {
        "boolean" => match input.trim().to_ascii_lowercase().as_str() {
            "true" => Ok(EditedValue::Boolean(true)),
            "false" => Ok(EditedValue::Boolean(false)),
            _ => Err("Boolean cells accept only true or false".into()),
        },
        "int64" => input
            .trim()
            .parse::<i64>()
            .map(EditedValue::Int64)
            .map_err(|_| "value is outside the signed 64-bit integer range".into()),
        "uint64" => input
            .trim()
            .parse::<u64>()
            .map(EditedValue::UInt64)
            .map_err(|_| "value is outside the unsigned 64-bit integer range".into()),
        "float64" => {
            let value = input
                .trim()
                .parse::<f64>()
                .map_err(|_| "enter a valid number")?;
            if !value.is_finite() {
                return Err("NaN and infinity are not accepted".into());
            }
            Ok(EditedValue::Float64(value.to_string()))
        }
        "date" if valid_date(input) => Ok(EditedValue::Temporal(input.into())),
        "time" if valid_time(input) => Ok(EditedValue::Temporal(input.into())),
        "datetime" if valid_datetime(input) => Ok(EditedValue::Temporal(input.into())),
        "date" | "time" | "datetime" => Err("enter a valid ISO date or time value".into()),
        "categorical" | "string" => Ok(EditedValue::Text(input.into())),
        "null" => Err("null-only columns must be converted before editing".into()),
        _ => Err(format!("editing is not supported for type {kind:?}")),
    }
    .and_then(|value| {
        if matches!(value, EditedValue::Null) && !nullable {
            Err("this column does not allow null values".into())
        } else {
            Ok(value)
        }
    })
}

fn valid_date(value: &str) -> bool {
    let bytes = value.as_bytes();
    if bytes.len() != 10
        || bytes[4] != b'-'
        || bytes[7] != b'-'
        || !bytes[..4].iter().all(u8::is_ascii_digit)
        || !bytes[5..7].iter().all(u8::is_ascii_digit)
        || !bytes[8..].iter().all(u8::is_ascii_digit)
    {
        return false;
    }
    let Ok(year) = value[0..4].parse::<u32>() else {
        return false;
    };
    let Ok(month) = value[5..7].parse::<u32>() else {
        return false;
    };
    let Ok(day) = value[8..10].parse::<u32>() else {
        return false;
    };
    let leap = year.is_multiple_of(4) && (!year.is_multiple_of(100) || year.is_multiple_of(400));
    let days = match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 if leap => 29,
        2 => 28,
        _ => return false,
    };
    (1..=days).contains(&day)
}

fn valid_time(value: &str) -> bool {
    let (clock, fraction) = value.split_once('.').unwrap_or((value, ""));
    if !fraction.is_empty()
        && (fraction.len() > 9 || !fraction.bytes().all(|byte| byte.is_ascii_digit()))
    {
        return false;
    }
    let mut parts = clock.split(':');
    let (Some(hour), Some(minute), Some(second), None) =
        (parts.next(), parts.next(), parts.next(), parts.next())
    else {
        return false;
    };
    let parse = |part: &str| part.parse::<u32>().ok();
    matches!((parse(hour), parse(minute), parse(second)), (Some(h), Some(m), Some(s)) if h < 24 && m < 60 && s < 60)
}

fn valid_datetime(value: &str) -> bool {
    let Some(separator) = value.find(['T', ' ']) else {
        return false;
    };
    let date = &value[..separator];
    let mut time = &value[separator + 1..];
    if let Some(clock) = time.strip_suffix('Z') {
        time = clock;
    } else if let Some(sign_index) = time
        .char_indices()
        .filter(|(index, character)| *index > 0 && matches!(*character, '+' | '-'))
        .map(|(index, _)| index)
        .next_back()
    {
        let clock = &time[..sign_index];
        let zone = &time[sign_index + 1..];
        // Offset separators occur after the time's first character.
        if clock.len() >= 8
            && zone.len() == 5
            && zone.as_bytes()[2] == b':'
            && zone.as_bytes()[..2].iter().all(u8::is_ascii_digit)
            && zone.as_bytes()[3..].iter().all(u8::is_ascii_digit)
            && zone[..2].parse::<u8>().is_ok_and(|hour| hour <= 14)
            && zone[3..].parse::<u8>().is_ok_and(|minute| minute < 60)
            && !(zone[..2].parse::<u8>().ok() == Some(14)
                && zone[3..].parse::<u8>().ok() != Some(0))
        {
            time = clock;
        } else {
            return false;
        }
    }
    valid_date(date) && valid_time(time)
}

fn date_days(value: &str) -> Result<i32, String> {
    if !valid_date(value) {
        return Err("invalid ISO date".into());
    }
    let year = value[0..4].parse::<i32>().map_err(|_| "invalid ISO date")?;
    let month = value[5..7].parse::<i32>().map_err(|_| "invalid ISO date")?;
    let day = value[8..10]
        .parse::<i32>()
        .map_err(|_| "invalid ISO date")?;
    let year = year - i32::from(month <= 2);
    let era = year.div_euclid(400);
    let year_of_era = year - era * 400;
    let day_of_year = (153 * (month + if month > 2 { -3 } else { 9 }) + 2) / 5 + day - 1;
    let day_of_era = year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + day_of_year;
    let days = era * 146_097 + day_of_era - 719_468;
    Ok(days)
}

fn time_nanos(value: &str) -> Result<i64, String> {
    if !valid_time(value) {
        return Err("invalid ISO time".into());
    }
    let (clock, fraction) = value.split_once('.').unwrap_or((value, ""));
    let mut parts = clock.split(':');
    let hour = parts
        .next()
        .ok_or("invalid time")?
        .parse::<i64>()
        .map_err(|_| "invalid time")?;
    let minute = parts
        .next()
        .ok_or("invalid time")?
        .parse::<i64>()
        .map_err(|_| "invalid time")?;
    let second = parts
        .next()
        .ok_or("invalid time")?
        .parse::<i64>()
        .map_err(|_| "invalid time")?;
    let fraction = if fraction.is_empty() {
        0
    } else {
        fraction
            .parse::<i64>()
            .map_err(|_| "invalid time fraction")?
            * 10_i64.pow((9 - fraction.len()) as u32)
    };
    Ok(((hour * 60 + minute) * 60 + second) * 1_000_000_000 + fraction)
}

fn datetime_nanos(value: &str, timezone_aware: bool) -> Result<i64, String> {
    if !valid_datetime(value) {
        return Err("invalid ISO datetime".into());
    }
    let separator = value.find(['T', ' ']).ok_or("invalid datetime")?;
    let date = date_days(&value[..separator])?;
    let mut clock = &value[separator + 1..];
    let mut offset = 0i64;
    let mut has_timezone = false;
    if let Some(stripped) = clock.strip_suffix('Z') {
        has_timezone = true;
        clock = stripped;
    } else if let Some(sign_index) = clock
        .char_indices()
        .filter(|(index, character)| *index > 0 && matches!(*character, '+' | '-'))
        .map(|(index, _)| index)
        .next_back()
    {
        has_timezone = true;
        let sign = if clock.as_bytes()[sign_index] == b'-' {
            -1i64
        } else {
            1
        };
        let zone = &clock[sign_index + 1..];
        let hours = zone[..2]
            .parse::<i64>()
            .map_err(|_| "invalid datetime offset")?;
        let minutes = zone[3..]
            .parse::<i64>()
            .map_err(|_| "invalid datetime offset")?;
        offset = sign * (hours * 60 + minutes) * 60 * 1_000_000_000;
        clock = &clock[..sign_index];
    }
    if timezone_aware != has_timezone {
        return Err(if timezone_aware {
            "timezone-aware columns require Z or an explicit UTC offset".into()
        } else {
            "timezone-naive columns do not accept a timezone offset".into()
        });
    }
    let nanos_of_day = time_nanos(clock)?;
    let seconds = i64::from(date) * 86_400 + nanos_of_day / 1_000_000_000;
    seconds
        .checked_mul(1_000_000_000)
        .and_then(|value| value.checked_add(nanos_of_day % 1_000_000_000))
        .and_then(|value| value.checked_sub(offset))
        .ok_or_else(|| "datetime is out of range".into())
}

fn arrow_editor_type(kind: &str, source: &DataType) -> Result<DataType, String> {
    Ok(match kind {
        "null" | "string" => DataType::Utf8,
        "categorical" => match source {
            DataType::Dictionary(key, value)
                if key.as_ref() == &DataType::Int32 && value.as_ref() == &DataType::Utf8 =>
            {
                source.clone()
            }
            _ => return Err("categorical columns require an Int32-to-UTF8 dictionary".into()),
        },
        "boolean" => DataType::Boolean,
        "int64" => DataType::Int64,
        "uint64" => DataType::UInt64,
        "float64" => DataType::Float64,
        "date" if source == &DataType::Date32 => DataType::Date32,
        "time" if source == &DataType::Time64(TimeUnit::Nanosecond) => {
            DataType::Time64(TimeUnit::Nanosecond)
        }
        "datetime" => DataType::Timestamp(
            TimeUnit::Nanosecond,
            match source {
                DataType::Timestamp(TimeUnit::Nanosecond, timezone) => timezone.clone(),
                _ => return Err("datetime editing requires nanosecond Timestamp values".into()),
            },
        ),
        _ => return Err(format!("unsupported editor type {kind:?}")),
    })
}

fn replacement<'a>(
    overlay: &'a EditOverlay,
    source_row: u64,
    column: &str,
) -> Option<&'a EditedValue> {
    overlay.get(&CellAddress {
        source_row,
        column: column.to_owned(),
    })
}

fn write_edited_column(
    source: &ArrayRef,
    kind: &str,
    name: &str,
    source_offset: u64,
    overlay: &EditOverlay,
    nullable: bool,
) -> Result<ArrayRef, String> {
    let target = arrow_editor_type(kind, source.data_type())?;
    let read_type = if kind == "categorical" {
        DataType::Utf8
    } else {
        target.clone()
    };
    let values =
        arrow_cast::cast(source.as_ref(), &read_type).map_err(|error| error.to_string())?;
    let rows = values.len();
    let null_allowed = nullable || kind == "null";
    macro_rules! get_value {
        ($row:expr, $original:expr, $variant:ident, $convert:expr) => {{
            match replacement(overlay, source_offset.saturating_add($row as u64), name) {
                Some(EditedValue::Null) if null_allowed => Ok(None),
                Some(EditedValue::$variant(value)) => ($convert)(value).map(Some),
                Some(_) => return Err(format!("edit overlay does not match column type {kind:?}")),
                None if values.is_null($row) => Ok(None),
                None => Ok(Some($original)),
            }
        }};
    }
    let output: ArrayRef = match kind {
        "null" => {
            for row in 0..rows {
                if !values.is_null(row)
                    || replacement(overlay, source_offset + row as u64, name)
                        .is_some_and(|value| !matches!(value, EditedValue::Null))
                {
                    return Err("null-only column contains a non-null value".into());
                }
            }
            Arc::new(StringArray::from(vec![None::<String>; rows]))
        }
        "boolean" => {
            let array = values
                .as_any()
                .downcast_ref::<BooleanArray>()
                .ok_or("invalid Boolean values")?;
            let data = (0..rows)
                .map(|row| get_value!(row, array.value(row), Boolean, |value: &bool| Ok(*value)))
                .collect::<Result<Vec<_>, String>>()?;
            Arc::new(BooleanArray::from(data))
        }
        "int64" => {
            let array = values
                .as_any()
                .downcast_ref::<Int64Array>()
                .ok_or("invalid Int64 values")?;
            let data = (0..rows)
                .map(|row| get_value!(row, array.value(row), Int64, |value: &i64| Ok(*value)))
                .collect::<Result<Vec<_>, String>>()?;
            Arc::new(Int64Array::from(data))
        }
        "uint64" => {
            let array = values
                .as_any()
                .downcast_ref::<UInt64Array>()
                .ok_or("invalid UInt64 values")?;
            let data = (0..rows)
                .map(|row| get_value!(row, array.value(row), UInt64, |value: &u64| Ok(*value)))
                .collect::<Result<Vec<_>, String>>()?;
            Arc::new(UInt64Array::from(data))
        }
        "float64" => {
            let array = values
                .as_any()
                .downcast_ref::<Float64Array>()
                .ok_or("invalid Float64 values")?;
            let data = (0..rows)
                .map(|row| {
                    get_value!(row, array.value(row), Float64, |value: &String| {
                        let parsed = value.parse::<f64>().map_err(|_| "invalid Float64 edit")?;
                        if !parsed.is_finite() {
                            return Err("non-finite Float64 edit".into());
                        }
                        Ok(parsed)
                    })
                })
                .collect::<Result<Vec<_>, String>>()?;
            Arc::new(Float64Array::from(data))
        }
        "date" => {
            let array = values
                .as_any()
                .downcast_ref::<Date32Array>()
                .ok_or("invalid Date32 values")?;
            let data = (0..rows)
                .map(|row| {
                    get_value!(row, array.value(row), Temporal, |value: &String| date_days(
                        value
                    ))
                })
                .collect::<Result<Vec<_>, String>>()?;
            Arc::new(Date32Array::from(data))
        }
        "time" => {
            let array = values
                .as_any()
                .downcast_ref::<Time64NanosecondArray>()
                .ok_or("invalid Time64 values")?;
            let data = (0..rows)
                .map(|row| {
                    get_value!(
                        row,
                        array.value(row),
                        Temporal,
                        |value: &String| time_nanos(value)
                    )
                })
                .collect::<Result<Vec<_>, String>>()?;
            Arc::new(Time64NanosecondArray::from(data))
        }
        "datetime" => {
            let array = values
                .as_any()
                .downcast_ref::<TimestampNanosecondArray>()
                .ok_or("invalid Timestamp values")?;
            let aware = matches!(source.data_type(), DataType::Timestamp(_, Some(_)));
            let data = (0..rows)
                .map(|row| {
                    get_value!(row, array.value(row), Temporal, |value: &String| {
                        datetime_nanos(value, aware)
                    })
                })
                .collect::<Result<Vec<_>, String>>()?;
            let array = TimestampNanosecondArray::from(data);
            let array = match source.data_type() {
                DataType::Timestamp(_, Some(timezone)) => array.with_timezone(timezone.as_ref()),
                _ => array,
            };
            Arc::new(array)
        }
        "string" | "categorical" => {
            let array = values
                .as_any()
                .downcast_ref::<StringArray>()
                .ok_or("invalid UTF-8 values")?;
            let data = (0..rows)
                .map(|row| {
                    Ok(
                        match replacement(overlay, source_offset.saturating_add(row as u64), name) {
                            Some(EditedValue::Null) if null_allowed => None,
                            Some(EditedValue::Text(value)) => Some(value.clone()),
                            Some(_) => {
                                return Err(format!(
                                    "edit overlay does not match column type {kind:?}"
                                ))
                            }
                            None if array.is_null(row) => None,
                            None => Some(array.value(row).to_owned()),
                        },
                    )
                })
                .collect::<Result<Vec<_>, String>>()?;
            if kind == "categorical" {
                let mut ids = std::collections::HashMap::<String, i32>::new();
                let mut categories = Vec::<String>::new();
                let keys = data
                    .into_iter()
                    .map(|value| {
                        value.map(|value| {
                            if let Some(key) = ids.get(&value) {
                                *key
                            } else {
                                let key = i32::try_from(categories.len())
                                    .expect("one record batch cannot exceed Int32 categories");
                                categories.push(value.clone());
                                ids.insert(value, key);
                                key
                            }
                        })
                    })
                    .collect::<Vec<_>>();
                let dictionary = DictionaryArray::<Int32Type>::try_new(
                    Int32Array::from(keys),
                    Arc::new(StringArray::from(categories)),
                )
                .map_err(|error| error.to_string())?;
                Arc::new(dictionary)
            } else {
                Arc::new(StringArray::from(data))
            }
        }
        _ => return Err(format!("unsupported editor type {kind:?}")),
    };
    Ok(output)
}

#[cfg(test)]
fn export_edited_copy(
    source: &Path,
    output: &Path,
    fingerprint: SourceFingerprint,
    overlay: &EditOverlay,
    job: &localwright_core::Job,
    progress: impl FnMut(u64, u64),
) -> Result<PathBuf, String> {
    export_edited_copy_with_names(
        source,
        output,
        fingerprint,
        overlay,
        &BTreeMap::new(),
        job,
        progress,
    )
}

fn validate_column_renames(
    headers: &[String],
    renames: &BTreeMap<String, String>,
) -> Result<Vec<String>, String> {
    if renames.keys().any(|source| !headers.contains(source)) {
        return Err("schema edit refers to a column that is not in the source".into());
    }
    let mut seen = std::collections::BTreeSet::new();
    let mut output = Vec::with_capacity(headers.len());
    for source in headers {
        let name = renames.get(source).map_or(source.as_str(), String::as_str);
        if name.trim().is_empty()
            || name.len() > 256
            || name.chars().any(char::is_control)
            || !seen.insert(name.to_owned())
        {
            return Err(
                "output column names must be nonempty, at most 256 bytes, control-free, and unique"
                    .into(),
            );
        }
        output.push(name.to_owned());
    }
    Ok(output)
}

fn validate_column_schema(
    headers: &[String],
    renames: &BTreeMap<String, String>,
    removed: &BTreeSet<String>,
) -> Result<Vec<String>, String> {
    let names = validate_column_renames(headers, renames)?;
    if removed.iter().any(|name| !headers.contains(name))
        || headers
            .iter()
            .filter(|name| !removed.contains(*name))
            .count()
            == 0
    {
        return Err("schema must retain at least one source column".into());
    }
    Ok(names)
}

fn validate_column_rename_history(
    headers: &[String],
    current: &BTreeMap<String, String>,
    current_removed: &BTreeSet<String>,
    undo: &[SchemaDelta],
    redo: &[SchemaDelta],
) -> Result<(), String> {
    if undo.len() > MAX_UNDO || redo.len() > MAX_UNDO {
        return Err("saved schema history exceeds the 100-operation limit".into());
    }
    for delta in undo.iter().chain(redo) {
        if !headers.contains(&delta.source_column)
            || (delta.before == delta.after && delta.before_removed == delta.after_removed)
            || [&delta.before, &delta.after]
                .into_iter()
                .flatten()
                .any(|name| {
                    name.trim().is_empty() || name.len() > 256 || name.chars().any(char::is_control)
                })
        {
            return Err("saved schema history contains an invalid column rename".into());
        }
    }
    let mut undo_state = current.clone();
    let mut undo_removed = current_removed.clone();
    for delta in undo.iter().rev() {
        apply_schema_delta(
            &mut undo_state,
            &mut undo_removed,
            delta,
            delta.after.as_deref(),
            delta.before.as_deref(),
            delta.after_removed,
            delta.before_removed,
        )?;
        validate_column_schema(headers, &undo_state, &undo_removed)?;
    }
    let mut redo_state = current.clone();
    let mut redo_removed = current_removed.clone();
    for delta in redo.iter().rev() {
        apply_schema_delta(
            &mut redo_state,
            &mut redo_removed,
            delta,
            delta.before.as_deref(),
            delta.after.as_deref(),
            delta.before_removed,
            delta.after_removed,
        )?;
        validate_column_schema(headers, &redo_state, &redo_removed)?;
    }
    Ok(())
}

fn apply_schema_delta(
    renames: &mut BTreeMap<String, String>,
    removed: &mut BTreeSet<String>,
    delta: &SchemaDelta,
    expected_name: Option<&str>,
    name: Option<&str>,
    expected_removed: bool,
    is_removed: bool,
) -> Result<(), String> {
    if removed.contains(&delta.source_column) != expected_removed {
        return Err("schema history does not match the current project".into());
    }
    apply_column_rename(renames, delta, expected_name, name)?;
    if is_removed {
        removed.insert(delta.source_column.clone());
    } else {
        removed.remove(&delta.source_column);
    }
    Ok(())
}

fn apply_column_rename(
    renames: &mut BTreeMap<String, String>,
    delta: &SchemaDelta,
    expected_current: Option<&str>,
    name: Option<&str>,
) -> Result<(), String> {
    if renames.get(&delta.source_column).map(String::as_str) != expected_current {
        return Err("schema history does not match the current project".into());
    }
    match name {
        Some(name) => {
            renames.insert(delta.source_column.clone(), name.to_owned());
        }
        None => {
            renames.remove(&delta.source_column);
        }
    }
    Ok(())
}

const EDITOR_CONVERSION_TYPES: &[&str] = &[
    "boolean",
    "int64",
    "uint64",
    "float64",
    "string",
    "categorical",
    "date",
    "time",
    "datetime",
];

fn validate_type_overrides(
    headers: &[String],
    source_types: &[String],
    overrides: &BTreeMap<String, String>,
) -> Result<(), String> {
    if headers.len() != source_types.len() {
        return Err("saved column type conversions do not match the source schema".into());
    }
    for (column, kind) in overrides {
        let Some(index) = headers.iter().position(|name| name == column) else {
            return Err("saved column type conversions do not match the source schema".into());
        };
        if !EDITOR_CONVERSION_TYPES.contains(&kind.as_str()) || source_types[index] == *kind {
            return Err("saved column type conversions do not match the source schema".into());
        }
    }
    Ok(())
}

fn apply_type_delta(
    overrides: &mut BTreeMap<String, String>,
    delta: &TypeDelta,
    expected: Option<&str>,
    value: Option<&str>,
) -> Result<(), String> {
    if overrides.get(&delta.source_column).map(String::as_str) != expected {
        return Err("column type history does not match the current project".into());
    }
    match value {
        Some(value) => {
            overrides.insert(delta.source_column.clone(), value.to_owned());
        }
        None => {
            overrides.remove(&delta.source_column);
        }
    }
    Ok(())
}

fn validate_type_history(
    headers: &[String],
    source_types: &[String],
    current: &BTreeMap<String, String>,
    undo: &[TypeDelta],
    redo: &[TypeDelta],
) -> Result<(), String> {
    if undo.len() > MAX_UNDO || redo.len() > MAX_UNDO {
        return Err("saved type history exceeds the 100-operation limit".into());
    }
    for delta in undo.iter().chain(redo) {
        if !headers.contains(&delta.source_column)
            || delta.before == delta.after
            || [&delta.before, &delta.after]
                .into_iter()
                .flatten()
                .any(|kind| !EDITOR_CONVERSION_TYPES.contains(&kind.as_str()))
        {
            return Err("saved type history contains an invalid conversion".into());
        }
    }
    let mut undo_state = current.clone();
    for delta in undo.iter().rev() {
        apply_type_delta(
            &mut undo_state,
            delta,
            delta.after.as_deref(),
            delta.before.as_deref(),
        )?;
        validate_type_overrides(headers, source_types, &undo_state)?;
    }
    let mut redo_state = current.clone();
    for delta in redo.iter().rev() {
        apply_type_delta(
            &mut redo_state,
            delta,
            delta.before.as_deref(),
            delta.after.as_deref(),
        )?;
        validate_type_overrides(headers, source_types, &redo_state)?;
    }
    Ok(())
}

fn conversion_arrow_type(kind: &str, source: &DataType) -> Result<DataType, String> {
    Ok(match kind {
        "boolean" => DataType::Boolean,
        "int64" => DataType::Int64,
        "uint64" => DataType::UInt64,
        "float64" => DataType::Float64,
        "string" => DataType::Utf8,
        "categorical" => DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
        "date" => DataType::Date32,
        "time" => DataType::Time64(TimeUnit::Nanosecond),
        "datetime" => DataType::Timestamp(
            TimeUnit::Nanosecond,
            match source {
                DataType::Timestamp(_, timezone) => timezone.clone(),
                _ => None,
            },
        ),
        _ => return Err(format!("unsupported output type {kind:?}")),
    })
}

fn added_column_arrow_type(kind: &str) -> Result<DataType, String> {
    conversion_arrow_type(kind, &DataType::Null)
}

fn validate_added_column_name(name: &str, existing: &[String]) -> Result<(), String> {
    if name.trim().is_empty()
        || name.len() > 256
        || name.chars().any(char::is_control)
        || existing.iter().any(|existing| existing == name)
    {
        return Err(
            "added column names must be nonempty, at most 256 bytes, control-free, and unique"
                .into(),
        );
    }
    Ok(())
}

fn write_added_column(
    rows: usize,
    source_offset: u64,
    column: &AddedColumn,
    overlay: &EditOverlay,
) -> Result<ArrayRef, String> {
    let values = (0..rows)
        .map(|row| {
            overlay
                .get(&CellAddress {
                    source_row: source_offset.saturating_add(row as u64),
                    column: column.key(),
                })
                .or(Some(&column.default_value))
        })
        .collect::<Vec<_>>();
    write_added_values(&column.kind, column.nullable, &values)
}

fn write_added_values(
    kind: &str,
    nullable: bool,
    values: &[Option<&EditedValue>],
) -> Result<ArrayRef, String> {
    if !nullable
        && values
            .iter()
            .any(|value| value.is_none_or(|value| matches!(value, EditedValue::Null)))
    {
        return Err("non-nullable added column contains a null value".into());
    }
    macro_rules! typed {
        ($variant:ident, $array:ty, $convert:expr) => {{
            let data = values
                .iter()
                .map(|value| match value {
                    None | Some(EditedValue::Null) => Ok(None),
                    Some(EditedValue::$variant(value)) => ($convert)(value).map(Some),
                    Some(_) => Err("added-column edit does not match its declared type".to_owned()),
                })
                .collect::<Result<Vec<_>, String>>()?;
            Arc::new(<$array>::from(data)) as ArrayRef
        }};
    }
    Ok(match kind {
        "boolean" => typed!(Boolean, BooleanArray, |value: &bool| Ok(*value)),
        "int64" => typed!(Int64, Int64Array, |value: &i64| Ok(*value)),
        "uint64" => typed!(UInt64, UInt64Array, |value: &u64| Ok(*value)),
        "float64" => typed!(Float64, Float64Array, |value: &String| {
            let parsed = value.parse::<f64>().map_err(|_| "invalid Float64 edit")?;
            if !parsed.is_finite() {
                return Err("non-finite Float64 edit".into());
            }
            Ok(parsed)
        }),
        "string" => {
            let data = values
                .iter()
                .map(|value| match value {
                    None | Some(EditedValue::Null) => Ok(None),
                    Some(EditedValue::Text(value)) => Ok(Some(value.clone())),
                    Some(_) => Err("added-column edit does not match its declared type".to_owned()),
                })
                .collect::<Result<Vec<_>, String>>()?;
            Arc::new(StringArray::from(data)) as ArrayRef
        }
        "categorical" => {
            let data = values
                .iter()
                .map(|value| match value {
                    None | Some(EditedValue::Null) => Ok(None),
                    Some(EditedValue::Text(value)) => Ok(Some(value.clone())),
                    Some(_) => Err("added-column edit does not match its declared type".to_owned()),
                })
                .collect::<Result<Vec<_>, String>>()?;
            let mut ids = std::collections::HashMap::<String, i32>::new();
            let mut categories = Vec::<String>::new();
            let keys = data
                .iter()
                .map(|value| {
                    if let Some(label) = value {
                        let id = if let Some(id) = ids.get(label) {
                            *id
                        } else {
                            let id = i32::try_from(categories.len())
                                .map_err(|_| "categorical values exceed Int32 keys")?;
                            categories.push(label.clone());
                            ids.insert(label.clone(), id);
                            id
                        };
                        Ok(Some(id))
                    } else {
                        Ok(None)
                    }
                })
                .collect::<Result<Vec<_>, String>>()?;
            Arc::new(
                DictionaryArray::<Int32Type>::try_new(
                    Int32Array::from(keys),
                    Arc::new(StringArray::from(categories)),
                )
                .map_err(|error| error.to_string())?,
            ) as ArrayRef
        }
        "date" => typed!(Temporal, Date32Array, |value: &String| date_days(value)),
        "time" => typed!(
            Temporal,
            Time64NanosecondArray,
            |value: &String| time_nanos(value)
        ),
        "datetime" => typed!(Temporal, TimestampNanosecondArray, |value: &String| {
            datetime_nanos(value, false)
        }),
        _ => return Err(format!("unsupported added column type {kind:?}")),
    })
}

struct InsertedRowExportContext<'a> {
    schema: &'a Arc<Schema>,
    headers: &'a [String],
    output_indices: &'a [usize],
    inserted_rows: &'a BTreeMap<u64, Vec<EditedValue>>,
    overlay: &'a EditOverlay,
    added_columns: &'a [&'a AddedColumn],
}

fn inserted_record_batch(
    ids: &[u64],
    context: &InsertedRowExportContext<'_>,
) -> Result<arrow_array::RecordBatch, String> {
    let mut arrays = Vec::with_capacity(context.schema.fields().len());
    for (output_index, source_index) in context.output_indices.iter().enumerate() {
        let name = &context.headers[*source_index];
        let values = ids
            .iter()
            .map(|id| {
                let base = context
                    .inserted_rows
                    .get(id)
                    .and_then(|row| row.get(*source_index))
                    .ok_or("inserted row is missing a source value")?;
                let value = context
                    .overlay
                    .get(&CellAddress {
                        source_row: *id,
                        column: name.clone(),
                    })
                    .unwrap_or(base);
                match value {
                    EditedValue::Null => Ok(None),
                    EditedValue::Boolean(value) => Ok(Some(value.to_string())),
                    EditedValue::Int64(value) => Ok(Some(value.to_string())),
                    EditedValue::UInt64(value) => Ok(Some(value.to_string())),
                    EditedValue::Float64(value)
                    | EditedValue::Text(value)
                    | EditedValue::Temporal(value) => Ok(Some(value.clone())),
                }
            })
            .collect::<Result<Vec<_>, String>>()?;
        let text = StringArray::from(values);
        let null_count = text.null_count();
        let target = context.schema.field(output_index).data_type();
        let converted = if let DataType::Dictionary(key, value) = target {
            if key.as_ref() != &DataType::Int32 || value.as_ref() != &DataType::Utf8 {
                return Err(format!("unsupported inserted dictionary type for {name:?}"));
            }
            let mut ids_by_label = std::collections::HashMap::<String, i32>::new();
            let mut categories = Vec::<String>::new();
            let keys = (0..text.len())
                .map(|row| {
                    if text.is_null(row) {
                        Ok(None)
                    } else {
                        let label = text.value(row).to_owned();
                        let id = if let Some(id) = ids_by_label.get(&label) {
                            *id
                        } else {
                            let id = i32::try_from(categories.len())
                                .map_err(|_| "inserted categorical values exceed Int32 keys")?;
                            categories.push(label.clone());
                            ids_by_label.insert(label, id);
                            id
                        };
                        Ok(Some(id))
                    }
                })
                .collect::<Result<Vec<_>, String>>()?;
            Arc::new(
                DictionaryArray::<Int32Type>::try_new(
                    Int32Array::from(keys),
                    Arc::new(StringArray::from(categories)),
                )
                .map_err(|error| error.to_string())?,
            ) as ArrayRef
        } else if target == &DataType::Utf8 {
            Arc::new(text) as ArrayRef
        } else {
            arrow_cast::cast(&text, target).map_err(|error| {
                format!("could not encode inserted row for column {name:?}: {error}")
            })?
        };
        if converted.null_count() > null_count {
            return Err(format!(
                "conversion for inserted values in {name:?} would turn invalid values into nulls"
            ));
        }
        arrays.push(converted);
    }
    for column in context.added_columns {
        let values = ids
            .iter()
            .map(|id| {
                context
                    .overlay
                    .get(&CellAddress {
                        source_row: *id,
                        column: column.key(),
                    })
                    .or(Some(&column.default_value))
            })
            .collect::<Vec<_>>();
        arrays.push(write_added_values(&column.kind, column.nullable, &values)?);
    }
    arrow_array::RecordBatch::try_new(context.schema.clone(), arrays)
        .map_err(|error| error.to_string())
}

fn flush_selected_source_rows(
    writer: &mut ArrowWriter<fs::File>,
    transformed: &arrow_array::RecordBatch,
    indices: &mut Vec<u32>,
) -> Result<(), String> {
    if !indices.is_empty() {
        let selected = arrow_select::take::take_record_batch(
            transformed,
            &UInt32Array::from(std::mem::take(indices)),
        )
        .map_err(|error| error.to_string())?;
        writer.write(&selected).map_err(|error| error.to_string())?;
    }
    Ok(())
}

#[cfg(test)]
fn export_edited_copy_with_names(
    source: &Path,
    output: &Path,
    fingerprint: SourceFingerprint,
    overlay: &EditOverlay,
    column_renames: &BTreeMap<String, String>,
    job: &localwright_core::Job,
    progress: impl FnMut(u64, u64),
) -> Result<PathBuf, String> {
    let inserted_rows = BTreeMap::new();
    let inserted_after = BTreeMap::new();
    export_edited_copy_with_schema(
        EditedExport {
            source,
            output,
            fingerprint,
            overlay,
            column_renames,
            removed_columns: &BTreeSet::new(),
            column_type_overrides: &BTreeMap::new(),
            inserted_rows: &inserted_rows,
            inserted_after: &inserted_after,
            removed_rows: &BTreeSet::new(),
            added_columns: &[],
            active_added_columns: &BTreeSet::new(),
            job,
        },
        progress,
    )
}

fn export_edited_copy_with_schema(
    export: EditedExport<'_>,
    mut progress: impl FnMut(u64, u64),
) -> Result<PathBuf, String> {
    let EditedExport {
        source,
        output,
        fingerprint,
        overlay,
        column_renames,
        removed_columns,
        column_type_overrides,
        inserted_rows,
        inserted_after,
        removed_rows,
        added_columns,
        active_added_columns,
        job,
    } = export;
    if output.as_os_str().is_empty() || output.exists() {
        return Err("choose a new output path that does not already exist".into());
    }
    job.check().map_err(|error| error.to_string())?;
    let source_meta = fs::symlink_metadata(source).map_err(|error| error.to_string())?;
    if !source_meta.is_file()
        || source_meta.file_type().is_symlink()
        || source_meta.len() != fingerprint.size
        || modified_nanos(source)? != fingerprint.modified_at_nanos
    {
        return Err("source changed or is not a regular file; reload before exporting".into());
    }
    let input = fs::File::open(source).map_err(|error| error.to_string())?;
    let builder =
        ParquetRecordBatchReaderBuilder::try_new(input).map_err(|error| error.to_string())?;
    if builder.metadata().num_row_groups() > 8_192 {
        return Err("source exceeds the native editor's 8,192 row-group limit".into());
    }
    let input_schema = builder.schema().clone();
    let total_rows = usize::try_from(builder.metadata().file_metadata().num_rows())
        .map_err(|_| "row count exceeds platform limits")?;
    let types = input_schema
        .fields()
        .iter()
        .map(|field| data_studio::native_editor_parquet_type(field.as_ref()))
        .collect::<Result<Vec<_>, _>>()
        .map_err(|error| error.to_string())?;
    let headers = input_schema
        .fields()
        .iter()
        .map(|field| field.name().clone())
        .collect::<Vec<_>>();
    let source_types = types
        .iter()
        .map(|kind| (*kind).to_owned())
        .collect::<Vec<_>>();
    validate_type_overrides(&headers, &source_types, column_type_overrides)?;
    let output_names = validate_column_schema(&headers, column_renames, removed_columns)?;
    let output_indices = (0..headers.len())
        .filter(|index| !removed_columns.contains(&headers[*index]))
        .collect::<Vec<_>>();
    if total_rows as u64 >= INSERTED_ROW_ID
        || inserted_rows
            .iter()
            .any(|(id, values)| *id & INSERTED_ROW_ID == 0 || values.len() != headers.len())
        || removed_rows.iter().any(|row| {
            (*row & INSERTED_ROW_ID == 0 && *row >= total_rows as u64)
                || (*row & INSERTED_ROW_ID != 0 && !inserted_rows.contains_key(row))
        })
        || overlay.values.keys().any(|address| {
            (address.source_row >= total_rows as u64
                && !inserted_rows.contains_key(&address.source_row))
                || (!headers.contains(&address.column)
                    && !added_columns
                        .iter()
                        .any(|column| column.key() == address.column))
        })
    {
        return Err("edit overlay contains a row or column outside this source".into());
    }
    validate_inserted_row_budget(inserted_rows.values().map(Vec::as_slice))?;
    validate_inserted_positions(
        &inserted_rows.keys().copied().collect(),
        inserted_after,
        total_rows as u64,
    )?;
    let output_fields = output_indices
        .iter()
        .map(|index| {
            let field = input_schema.field(*index);
            let kind = column_type_overrides
                .get(&headers[*index])
                .map_or(types[*index], String::as_str);
            let target = conversion_arrow_type(kind, field.data_type())?;
            Ok::<Field, String>(
                Field::new(&output_names[*index], target, field.is_nullable())
                    .with_metadata(field.metadata().clone()),
            )
        })
        .collect::<Result<Vec<_>, _>>()?;
    let mut output_fields = output_fields;
    let active_added = added_columns
        .iter()
        .filter(|column| active_added_columns.contains(&column.id))
        .collect::<Vec<_>>();
    let mut output_names_seen = output_fields
        .iter()
        .map(|field| field.name().clone())
        .collect::<BTreeSet<_>>();
    for column in &active_added {
        if !output_names_seen.insert(column.name.clone()) {
            return Err("added column names must be unique in the exported schema".into());
        }
        output_fields.push(Field::new(
            &column.name,
            added_column_arrow_type(&column.kind)?,
            column.nullable,
        ));
    }
    let output_schema = Arc::new(Schema::new_with_metadata(
        output_fields,
        input_schema.metadata().clone(),
    ));
    let inserted_export = InsertedRowExportContext {
        schema: &output_schema,
        headers: &headers,
        output_indices: &output_indices,
        inserted_rows,
        overlay,
        added_columns: &active_added,
    };
    let parent = output
        .parent()
        .ok_or("output path must include a parent directory")?;
    if !parent.is_dir() {
        return Err("output directory does not exist".into());
    }
    let temporary = tempfile::NamedTempFile::new_in(parent).map_err(|error| error.to_string())?;
    let writer_file = temporary.reopen().map_err(|error| error.to_string())?;
    let mut writer = ArrowWriter::try_new(writer_file, output_schema.clone(), None)
        .map_err(|error| error.to_string())?;
    let reader = builder
        .with_batch_size(256)
        .build()
        .map_err(|error| error.to_string())?;
    let insertion_children = inserted_children_by_parent(inserted_after);
    let mut insertions_by_source = BTreeMap::<u64, Vec<u64>>::new();
    for anchor in insertion_children
        .keys()
        .flatten()
        .copied()
        .filter(|anchor| anchor & INSERTED_ROW_ID == 0)
    {
        insertions_by_source.insert(
            anchor,
            ordered_insertions(Some(anchor), &insertion_children),
        );
    }
    let trailing_insertions = ordered_insertions(None, &insertion_children);
    let mut source_offset = 0usize;
    for batch in reader {
        job.check().map_err(|error| error.to_string())?;
        let batch = batch.map_err(|error| error.to_string())?;
        let mut arrays = Vec::with_capacity(output_indices.len());
        for index in &output_indices {
            let edited = write_edited_column(
                &batch.column(*index).clone(),
                types[*index],
                &headers[*index],
                source_offset as u64,
                overlay,
                input_schema.field(*index).is_nullable(),
            )?;
            let target = output_schema.field(arrays.len()).data_type();
            // Dictionary keys are category indices, so decode labels before
            // conversion to a non-categorical type.
            let semantic_values = if matches!(edited.data_type(), DataType::Dictionary(_, _))
                && !matches!(target, DataType::Dictionary(_, _))
            {
                arrow_cast::cast(edited.as_ref(), &DataType::Utf8).map_err(|error| {
                    format!(
                        "could not decode categorical column {:?}: {error}",
                        headers[*index]
                    )
                })?
            } else {
                edited
            };
            let source_null_count = semantic_values.null_count();
            let converted = if semantic_values.data_type() == target {
                semantic_values
            } else {
                arrow_cast::cast(semantic_values.as_ref(), target).map_err(|error| {
                    format!(
                        "could not safely convert column {:?}: {error}",
                        headers[*index]
                    )
                })?
            };
            if converted.null_count() > source_null_count {
                return Err(format!(
                    "type conversion for column {:?} would turn invalid values into nulls",
                    headers[*index]
                ));
            }
            arrays.push(converted);
        }
        for column in &active_added {
            arrays.push(write_added_column(
                batch.num_rows(),
                source_offset as u64,
                column,
                overlay,
            )?);
        }
        let transformed = arrow_array::RecordBatch::try_new(output_schema.clone(), arrays)
            .map_err(|error| error.to_string())?;
        let batch_start = source_offset;
        let batch_end = batch_start.saturating_add(batch.num_rows());
        let has_insertions_in_batch = insertions_by_source
            .range(batch_start as u64..batch_end as u64)
            .next()
            .is_some();
        if !has_insertions_in_batch {
            let keep = (0..batch.num_rows())
                .map(|row| !removed_rows.contains(&((batch_start + row) as u64)))
                .collect::<Vec<_>>();
            if keep.iter().any(|keep| !*keep) {
                let filtered = arrow_select::filter::filter_record_batch(
                    &transformed,
                    &BooleanArray::from(keep),
                )
                .map_err(|error| error.to_string())?;
                if filtered.num_rows() > 0 {
                    writer.write(&filtered).map_err(|error| error.to_string())?;
                }
            } else {
                writer
                    .write(&transformed)
                    .map_err(|error| error.to_string())?;
            }
        } else {
            let mut pending_source_rows = Vec::<u32>::new();
            for row in 0..batch.num_rows() {
                let source_id = (batch_start + row) as u64;
                if !removed_rows.contains(&source_id) {
                    pending_source_rows.push(
                        u32::try_from(row)
                            .map_err(|_| "record batch exceeds UInt32 row indices")?,
                    );
                }
                if let Some(insertions) = insertions_by_source.get(&source_id) {
                    flush_selected_source_rows(
                        &mut writer,
                        &transformed,
                        &mut pending_source_rows,
                    )?;
                    let active = insertions
                        .iter()
                        .filter(|id| !removed_rows.contains(id))
                        .copied()
                        .collect::<Vec<_>>();
                    if !active.is_empty() {
                        job.check().map_err(|error| error.to_string())?;
                        let inserted = inserted_record_batch(&active, &inserted_export)?;
                        writer.write(&inserted).map_err(|error| error.to_string())?;
                    }
                }
            }
            flush_selected_source_rows(&mut writer, &transformed, &mut pending_source_rows)?;
        }
        source_offset = source_offset.saturating_add(batch.num_rows());
        job.progress(source_offset as u64, total_rows as u64);
        progress(source_offset as u64, total_rows as u64);
        if temporary
            .as_file()
            .metadata()
            .map_err(|error| error.to_string())?
            .len()
            > 2 * 1024 * 1024 * 1024
        {
            return Err("edited Parquet output exceeds the 2 GiB native editor limit".into());
        }
    }
    if source_offset != total_rows {
        return Err("source row count changed during export".into());
    }
    let active_trailing = trailing_insertions
        .iter()
        .filter(|id| !removed_rows.contains(id))
        .copied()
        .collect::<Vec<_>>();
    if !active_trailing.is_empty() {
        job.check().map_err(|error| error.to_string())?;
        let batch = inserted_record_batch(&active_trailing, &inserted_export)?;
        writer.write(&batch).map_err(|error| error.to_string())?;
        progress(total_rows as u64, total_rows as u64);
    }
    writer.close().map_err(|error| error.to_string())?;
    job.check().map_err(|error| error.to_string())?;
    if fs::metadata(source)
        .map_err(|error| error.to_string())?
        .len()
        != fingerprint.size
        || modified_nanos(source)? != fingerprint.modified_at_nanos
    {
        return Err("source changed while exporting; output was not published".into());
    }
    temporary
        .persist_noclobber(output)
        .map_err(|error| error.error.to_string())?;
    Ok(output.to_path_buf())
}

fn json_from_edit(value: &EditedValue) -> Value {
    match value {
        EditedValue::Null => Value::Null,
        EditedValue::Boolean(value) => Value::Bool(*value),
        EditedValue::Int64(value) => serde_json::json!(value),
        EditedValue::UInt64(value) => serde_json::json!(value),
        EditedValue::Float64(value) => Value::String(value.clone()),
        EditedValue::Text(value) | EditedValue::Temporal(value) => Value::String(value.clone()),
    }
}

fn display_row_identity(id: u64) -> String {
    if id & INSERTED_ROW_ID != 0 {
        format!("new row {}", (id & !INSERTED_ROW_ID).saturating_add(1))
    } else {
        format!("source row {}", id.saturating_add(1))
    }
}

fn display(value: &Value, kind: &str) -> String {
    if value.is_null() {
        return "(null)".into();
    }
    if kind == "float64" && value.is_string() {
        return value.as_str().unwrap_or_default().into();
    }
    value
        .as_str()
        .map(str::to_owned)
        .unwrap_or_else(|| value.to_string())
}

fn selection_bounds(
    anchor: (usize, usize),
    endpoint: (usize, usize),
) -> ((usize, usize), (usize, usize)) {
    (
        (anchor.0.min(endpoint.0), anchor.1.min(endpoint.1)),
        (anchor.0.max(endpoint.0), anchor.1.max(endpoint.1)),
    )
}

fn clipboard_cell(value: &Value, kind: &str) -> String {
    if value.is_null() {
        return "\\N".into();
    }
    let text = display(value, kind);
    if matches!(kind, "string" | "categorical") && text.starts_with('\\') {
        format!("\\{text}")
    } else {
        text
    }
}

fn encode_selection(
    page: &Page,
    anchor: (usize, usize),
    endpoint: (usize, usize),
) -> Result<String, String> {
    let (start, end) = selection_bounds(anchor, endpoint);
    if end.0 >= page.rows.len() || end.1 >= page.headers.len() {
        return Err("selection is outside the loaded page".into());
    }
    let mut writer = csv::WriterBuilder::new()
        .delimiter(b'\t')
        .has_headers(false)
        .from_writer(Vec::new());
    for row in start.0..=end.0 {
        let cells = (start.1..=end.1)
            .map(|column| clipboard_cell(&page.rows[row][column], &page.types[column]))
            .collect::<Vec<_>>();
        writer
            .write_record(cells)
            .map_err(|error| error.to_string())?;
    }
    let bytes = writer.into_inner().map_err(|error| error.to_string())?;
    String::from_utf8(bytes).map_err(|error| error.to_string())
}

fn decode_clipboard_cell(value: &str, kind: &str, nullable: bool) -> Result<EditedValue, String> {
    if value == "\\N" {
        return if nullable {
            Ok(EditedValue::Null)
        } else {
            Err("clipboard contains null for a non-nullable column".into())
        };
    }
    let value = if matches!(kind, "string" | "categorical") && value.starts_with("\\\\") {
        &value[1..]
    } else {
        value
    };
    typed_value_from_input(value, kind, nullable)
}

fn parse_clipboard_table(value: &str) -> Result<Vec<Vec<String>>, String> {
    const MAX_CLIPBOARD_BYTES: usize = 1024 * 1024;
    const MAX_CLIPBOARD_CELLS: usize = 10_000;
    if value.len() > MAX_CLIPBOARD_BYTES {
        return Err("clipboard input is limited to 1 MiB".into());
    }
    let mut reader = csv::ReaderBuilder::new()
        .delimiter(b'\t')
        .has_headers(false)
        .flexible(false)
        .from_reader(value.as_bytes());
    let mut table = Vec::new();
    let mut width = None;
    let mut cells = 0usize;
    for record in reader.records() {
        let record = record.map_err(|error| format!("invalid tabular clipboard data: {error}"))?;
        if record.is_empty() {
            continue;
        }
        if width.is_some_and(|width| width != record.len()) {
            return Err("clipboard rows must have the same number of columns".into());
        }
        width = Some(record.len());
        cells = cells.saturating_add(record.len());
        if cells > MAX_CLIPBOARD_CELLS {
            return Err("clipboard input is limited to 10,000 cells".into());
        }
        table.push(record.iter().map(str::to_owned).collect());
    }
    if table.is_empty() {
        return Err("clipboard does not contain a table".into());
    }
    Ok(table)
}

fn apply_clipboard_table(
    page: &mut Page,
    overlay: &mut EditOverlay,
    start: (usize, usize),
    table: &[Vec<String>],
) -> Result<usize, String> {
    if table.is_empty() || table.iter().any(Vec::is_empty) {
        return Err("clipboard does not contain a rectangular table".into());
    }
    let width = table[0].len();
    if table.iter().any(|row| row.len() != width)
        || start.0.saturating_add(table.len()) > page.rows.len()
        || start.1.saturating_add(width) > page.headers.len()
    {
        return Err("clipboard table does not fit within the loaded page".into());
    }

    // Validate every value and build a candidate overlay first. Invalid cells or
    // resource-limit failures leave both the visible page and project unchanged.
    let mut changes = Vec::new();
    for (row_offset, cells) in table.iter().enumerate() {
        for (column_offset, value) in cells.iter().enumerate() {
            let row = start.0 + row_offset;
            let column = start.1 + column_offset;
            let parsed = decode_clipboard_cell(value, &page.types[column], page.nullable[column])?;
            changes.push((
                row,
                column,
                CellAddress {
                    source_row: page.source_row_indices[row],
                    column: page.column_keys[column].clone(),
                },
                parsed,
            ));
        }
    }
    let mut candidate = overlay.clone();
    for (_, _, address, value) in &changes {
        candidate.set(address.clone(), value.clone())?;
    }
    for (row, column, _, value) in &changes {
        page.rows[*row][*column] = json_from_edit(value);
    }
    *overlay = candidate;
    Ok(changes.len())
}

fn load_report(source: PathBuf, offset: usize, query: &ViewQuery) -> Result<Page, String> {
    let outcome = data_studio::handle(
        localwright_core::Request {
            operation: "inspect-table".into(),
            input: source,
            parameter: query.parameter(offset)?,
            ..localwright_core::Request::default()
        },
        localwright_core::Job::new(),
    )
    .map_err(|error| error.to_string())?;
    Page::from_report(&outcome.preview)
}

fn page_load_task(source: PathBuf, offset: usize, query: ViewQuery) -> Task<Message> {
    let (sender, receiver) = futures::channel::mpsc::unbounded();
    let error_sender = sender.clone();
    let spawn = std::thread::Builder::new()
        .name("data-studio-editor-page".into())
        .spawn(move || {
            let page = load_report(source, offset, &query).map(|page| (Box::new(page), query));
            let _ = sender.unbounded_send(Message::PageLoaded(page));
        });
    if let Err(error) = spawn {
        let _ = error_sender.unbounded_send(Message::PageLoaded(Err(format!(
            "could not start page reader: {error}"
        ))));
    }
    Task::run(receiver, std::convert::identity)
}

impl Editor {
    fn query_with_editor_overlay(&self, mut query: ViewQuery) -> ViewQuery {
        if query.is_empty() {
            query.editor_overlay = None;
            return query;
        }
        let edits = self
            .overlay
            .entries()
            .into_iter()
            .filter_map(|entry| {
                if entry.address.column.starts_with(ADDED_COLUMN_PREFIX)
                    && !self.added_columns.iter().any(|column| {
                        self.active_added_columns.contains(&column.id)
                            && column.key() == entry.address.column
                    })
                {
                    return None;
                }
                Some(serde_json::json!({
                    "source_row": entry.address.source_row,
                    "column": entry.address.column,
                    "value": entry.value,
                }))
            })
            .collect::<Vec<_>>();
        let inserted_rows = self
            .inserted_rows
            .iter()
            .map(|(id, values)| {
                serde_json::json!({
                    "id": id,
                    "values": values,
                    "after_row": self.inserted_after.get(id).copied().flatten(),
                })
            })
            .collect::<Vec<_>>();
        let added_columns = self
            .added_columns
            .iter()
            .filter(|column| self.active_added_columns.contains(&column.id))
            .collect::<Vec<_>>();
        query.editor_overlay = Some(serde_json::json!({
            "edits": edits,
            "inserted_rows": inserted_rows,
            "removed_rows": self.removed_rows,
            "added_columns": added_columns,
        }));
        query
    }

    fn new(source: PathBuf) -> Result<Self, String> {
        if source.to_str().is_none() {
            return Err("native editor sidecar projects require a UTF-8 source path".into());
        }
        if !source.is_file()
            || !source
                .extension()
                .is_some_and(|extension| extension.eq_ignore_ascii_case("parquet"))
        {
            return Err("the native typed editor currently opens a Parquet source file".into());
        }
        let metadata = fs::symlink_metadata(&source).map_err(|error| error.to_string())?;
        if !metadata.is_file() || metadata.file_type().is_symlink() {
            return Err("source must be a regular, non-symlink Parquet file".into());
        }
        let modified = modified_nanos(&source)?;
        let page = Page {
            offset: 0,
            total: 0,
            query_total: 0,
            source_total: 0,
            source_row_indices: Vec::new(),
            editor_overlay_applied: false,
            headers: Vec::new(),
            column_keys: Vec::new(),
            types: Vec::new(),
            nullable: Vec::new(),
            rows: Vec::new(),
        };
        let sidecar = project_path(&source);
        let destination = source
            .file_stem()
            .map(|stem| stem.to_string_lossy().into_owned())
            .unwrap_or_else(|| "dataset".into());
        let destination = source.with_file_name(format!("{destination}-edited.parquet"));
        let pending_project = if sidecar.exists() {
            let metadata = fs::metadata(&sidecar).map_err(|error| error.to_string())?;
            if metadata.len() > MAX_PROJECT_BYTES {
                return Err("edit project exceeds 16 MiB".into());
            }
            let bytes = fs::read(&sidecar).map_err(|error| error.to_string())?;
            let project: EditorProject = serde_json::from_slice(&bytes)
                .map_err(|error| format!("edit project is invalid: {error}"))?;
            if project.version != 1
                || Some(project.source_path.as_str()) != source.to_str()
                || project.source_size != metadata_source_size(&source)?
                || project.source_modified_nanos != modified
            {
                return Err("saved edits do not match this source file".into());
            }
            Some(project)
        } else {
            None
        };
        let active_query = pending_project
            .as_ref()
            .and_then(|project| project.view_query.clone())
            .unwrap_or_default();
        let column_renames = pending_project
            .as_ref()
            .map(|project| project.column_renames.clone())
            .unwrap_or_default();
        let column_rename_undo = pending_project
            .as_ref()
            .map(|project| project.column_rename_undo.clone())
            .unwrap_or_default();
        let column_rename_redo = pending_project
            .as_ref()
            .map(|project| project.column_rename_redo.clone())
            .unwrap_or_default();
        let removed_columns = pending_project
            .as_ref()
            .map(|project| project.removed_columns.clone())
            .unwrap_or_default();
        let column_type_overrides = pending_project
            .as_ref()
            .map(|project| project.column_type_overrides.clone())
            .unwrap_or_default();
        let added_columns = pending_project
            .as_ref()
            .map(|project| project.added_columns.clone())
            .unwrap_or_default();
        let active_added_columns = pending_project
            .as_ref()
            .map(|project| project.active_added_columns.clone())
            .unwrap_or_default();
        let added_column_undo = pending_project
            .as_ref()
            .map(|project| project.added_column_undo.clone())
            .unwrap_or_default();
        let added_column_redo = pending_project
            .as_ref()
            .map(|project| project.added_column_redo.clone())
            .unwrap_or_default();
        let next_added_column_id = pending_project
            .as_ref()
            .map(|project| project.next_added_column_id)
            .unwrap_or(0);
        let type_undo = pending_project
            .as_ref()
            .map(|project| project.type_undo.clone())
            .unwrap_or_default();
        let type_redo = pending_project
            .as_ref()
            .map(|project| project.type_redo.clone())
            .unwrap_or_default();
        Ok(Self {
            source,
            page,
            source_headers: Vec::new(),
            source_types: Vec::new(),
            source_nullable: Vec::new(),
            base_rows: Vec::new(),
            base_source_row_indices: Vec::new(),
            overlay: EditOverlay::default(),
            pending_project,
            active_query: active_query.clone(),
            draft_query: active_query,
            selected: None,
            selection_anchor: None,
            extend_selection: false,
            draft: String::new(),
            status: "Source is read-only; edits are stored in a versioned sidecar project.".into(),
            project_path: sidecar,
            destination: destination.to_string_lossy().into_owned(),
            rename_draft: String::new(),
            column_renames,
            column_rename_undo,
            column_rename_redo,
            removed_columns,
            column_type_overrides,
            type_undo,
            type_redo,
            inserted_rows: BTreeMap::new(),
            inserted_after: BTreeMap::new(),
            removed_rows: BTreeSet::new(),
            row_undo: Vec::new(),
            row_redo: Vec::new(),
            row_history_bytes: 0,
            next_insert_id: 0,
            row_defaults: BTreeMap::new(),
            row_default_draft: String::new(),
            added_columns,
            active_added_columns,
            added_column_undo,
            added_column_redo,
            next_added_column_id,
            added_column_name: String::new(),
            added_column_type: "string".into(),
            added_column_default: String::new(),
            added_column_nullable: true,
            type_draft: "string".into(),
            saved_source_size: metadata.len(),
            saved_source_modified_nanos: modified,
            export_job: None,
            export_progress: None,
        })
    }

    fn apply_overlay_to_page(&mut self) {
        self.page.headers.clone_from(&self.source_headers);
        self.page.column_keys.clone_from(&self.source_headers);
        self.page.types.clone_from(&self.source_types);
        self.page.nullable.clone_from(&self.source_nullable);
        self.page.rows.clone_from(&self.base_rows);
        self.page
            .source_row_indices
            .clone_from(&self.base_source_row_indices);
        for added in self
            .added_columns
            .iter()
            .filter(|column| self.active_added_columns.contains(&column.id))
        {
            self.page.headers.push(added.name.clone());
            self.page.column_keys.push(added.key());
            self.page.types.push(added.kind.clone());
            self.page.nullable.push(added.nullable);
            for row in &mut self.page.rows {
                row.push(json_from_edit(&added.default_value));
            }
        }
        for (row_index, row) in self.page.rows.iter_mut().enumerate() {
            let Some(source_row) = self.page.source_row_indices.get(row_index).copied() else {
                continue;
            };
            for (column_index, column) in self.page.column_keys.iter().enumerate() {
                let address = CellAddress {
                    source_row,
                    column: column.clone(),
                };
                if let Some(value) = self.overlay.get(&address) {
                    if let Some(cell) = row.get_mut(column_index) {
                        *cell = json_from_edit(value);
                    }
                }
            }
        }
        let positions = self.inserted_after.clone();
        let children = inserted_children_by_parent(&positions);
        let source_rows = std::mem::take(&mut self.page.rows);
        let source_ids = std::mem::take(&mut self.page.source_row_indices);
        let is_final_page =
            self.page.offset.saturating_add(self.base_rows.len()) == self.page.query_total;
        let mut rows =
            Vec::with_capacity(source_rows.len().saturating_add(self.inserted_rows.len()));
        let mut ids = Vec::with_capacity(rows.capacity());
        for (row, source_id) in source_rows.into_iter().zip(source_ids) {
            rows.push(row);
            ids.push(source_id);
            if self.active_query.is_empty() && !self.page.editor_overlay_applied {
                for inserted_id in ordered_insertions(Some(source_id), &children) {
                    if let Some(inserted) = self.inserted_rows.get(&inserted_id) {
                        rows.push(self.inserted_view_values(inserted_id, inserted));
                        ids.push(inserted_id);
                    }
                }
            }
        }
        if self.active_query.is_empty() && is_final_page && !self.page.editor_overlay_applied {
            for inserted_id in ordered_insertions(None, &children) {
                if let Some(inserted) = self.inserted_rows.get(&inserted_id) {
                    rows.push(self.inserted_view_values(inserted_id, inserted));
                    ids.push(inserted_id);
                }
            }
        }
        self.page.rows = rows;
        self.page.source_row_indices = ids;
        let active_inserted = self
            .inserted_rows
            .keys()
            .filter(|id| !self.removed_rows.contains(*id))
            .count();
        self.page.total = if self.page.editor_overlay_applied {
            self.page.query_total
        } else {
            self.page.query_total.saturating_add(active_inserted)
        };
    }

    fn inserted_view_values(&self, id: u64, values: &[EditedValue]) -> Vec<Value> {
        let mut row = values.iter().map(json_from_edit).collect::<Vec<_>>();
        for added in self
            .added_columns
            .iter()
            .filter(|column| self.active_added_columns.contains(&column.id))
        {
            row.push(json_from_edit(&added.default_value));
        }
        for (column_index, column) in self.page.column_keys.iter().enumerate() {
            if let Some(value) = self.overlay.get(&CellAddress {
                source_row: id,
                column: column.clone(),
            }) {
                if let Some(cell) = row.get_mut(column_index) {
                    *cell = json_from_edit(value);
                }
            }
        }
        row
    }

    fn commit_row_state(&mut self, delta: RowDelta, undo: bool) {
        let removed = if undo {
            delta.before_removed
        } else {
            delta.after_removed
        };
        if removed {
            self.removed_rows.insert(delta.id);
        } else {
            self.removed_rows.remove(&delta.id);
        }
        self.apply_overlay_to_page();
    }

    fn apply_row_change(&mut self, delta: RowDelta) -> Result<(), String> {
        let exists = if delta.id & INSERTED_ROW_ID != 0 {
            self.inserted_rows.contains_key(&delta.id)
        } else {
            delta.id < self.page.source_total as u64
        };
        if !exists {
            return Err("row change refers to an unknown stable row identity".into());
        }
        self.row_history_bytes = push_bounded_row_history(
            &mut self.row_undo,
            &mut self.row_redo,
            self.row_history_bytes,
            delta.clone(),
        )?;
        self.commit_row_state(delta.clone(), false);
        Ok(())
    }

    fn apply_added_column_state(&mut self, delta: &AddedColumnDelta, undo: bool) {
        let active = if undo {
            delta.before_active
        } else {
            delta.after_active
        };
        if active {
            self.active_added_columns.insert(delta.id);
        } else {
            self.active_added_columns.remove(&delta.id);
            let key = self
                .added_columns
                .iter()
                .find(|column| column.id == delta.id)
                .map(AddedColumn::key);
            if self.selected.is_some_and(|(_, column)| {
                key.as_deref() == self.page.column_keys.get(column).map(String::as_str)
            }) {
                self.selected = None;
                self.selection_anchor = None;
                self.draft.clear();
            }
        }
        self.apply_overlay_to_page();
    }

    fn validate_source_schema(
        &self,
        renames: &BTreeMap<String, String>,
        removed: &BTreeSet<String>,
    ) -> Result<Vec<String>, String> {
        let names = validate_column_schema(&self.source_headers, renames, removed)?;
        let active_names = self
            .added_columns
            .iter()
            .map(|column| column.name.as_str())
            .collect::<BTreeSet<_>>();
        if names
            .iter()
            .any(|name| active_names.contains(name.as_str()))
        {
            return Err("source and added output column names must be unique".into());
        }
        Ok(names)
    }

    fn update(&mut self, message: Message) -> Task<Message> {
        match message {
            Message::Select(row, column) => {
                if let Some(value) = self
                    .page
                    .rows
                    .get(row)
                    .and_then(|values| values.get(column))
                {
                    self.selected = Some((row, column));
                    if !self.extend_selection || self.selection_anchor.is_none() {
                        self.selection_anchor = Some((row, column));
                    }
                    self.draft = display(value, &self.page.types[column]);
                    let source_name = &self.page.column_keys[column];
                    self.rename_draft = self
                        .column_renames
                        .get(source_name)
                        .cloned()
                        .unwrap_or_else(|| self.page.headers[column].clone());
                    self.type_draft = self
                        .column_type_overrides
                        .get(source_name)
                        .cloned()
                        .unwrap_or_else(|| self.page.types[column].clone());
                    self.row_default_draft = self
                        .row_defaults
                        .get(source_name)
                        .map(|value| match value {
                            EditedValue::Null => String::new(),
                            _ => display(&json_from_edit(value), &self.source_types[column]),
                        })
                        .unwrap_or_default();
                }
            }
            Message::ToggleRangeSelection => {
                self.extend_selection = !self.extend_selection;
                if let Some(selected) = self.selected {
                    self.selection_anchor = Some(selected);
                }
                self.status = if self.extend_selection {
                    "Range selection enabled: click another cell to extend the rectangle.".into()
                } else {
                    "Range selection disabled.".into()
                };
            }
            Message::CopySelection => {
                if let (Some(anchor), Some(endpoint)) = (self.selection_anchor, self.selected) {
                    match encode_selection(&self.page, anchor, endpoint) {
                        Ok(contents) => {
                            return iced::clipboard::write(contents)
                                .map(|_: ()| Message::ClipboardWritten);
                        }
                        Err(error) => self.status = format!("Could not copy selection: {error}"),
                    }
                } else {
                    self.status = "Select one cell or a range before copying.".into();
                }
            }
            Message::PasteSelection => return iced::clipboard::read().map(Message::ClipboardRead),
            Message::ClipboardRead(contents) => {
                match contents
                    .ok_or_else(|| "clipboard does not contain text".to_owned())
                    .and_then(|contents| parse_clipboard_table(&contents))
                    .and_then(|table| {
                        let start = self
                            .selection_anchor
                            .zip(self.selected)
                            .map(|(anchor, endpoint)| selection_bounds(anchor, endpoint).0)
                            .ok_or_else(|| "select a destination cell before pasting".to_owned())?;
                        apply_clipboard_table(&mut self.page, &mut self.overlay, start, &table)
                    }) {
                    Ok(count) => {
                        self.status = format!(
                            "Pasted {count} typed cells atomically. Undo reverses cell edits individually."
                        );
                    }
                    Err(error) => self.status = format!("Clipboard paste was rejected: {error}"),
                }
            }
            Message::ClipboardWritten => {
                self.status = "Selection copied as typed tab-separated text.".into()
            }
            Message::Draft(value) => self.draft = value,
            Message::Destination(value) => self.destination = value,
            Message::RenameDraft(value) => self.rename_draft = value,
            Message::TypeDraft(value) => self.type_draft = value,
            Message::RowDefaultDraft(value) => self.row_default_draft = value,
            Message::SetRowDefault => {
                if let Some((_, column)) = self.selected {
                    let Some(source_name) = self.page.column_keys.get(column).cloned() else {
                        self.status = "Select a source column first.".into();
                        return Task::none();
                    };
                    if source_name.starts_with(ADDED_COLUMN_PREFIX) {
                        self.status =
                            "Added-column defaults are configured when the column is created."
                                .into();
                        return Task::none();
                    }
                    match typed_value_from_input(
                        &self.row_default_draft,
                        &self.source_types[column],
                        self.source_nullable[column],
                    ) {
                        Ok(EditedValue::Null) => {
                            self.row_defaults.remove(&source_name);
                            self.status = format!(
                                "Inserted rows will use null for nullable column {source_name:?}."
                            );
                        }
                        Ok(value) => {
                            self.row_defaults.insert(source_name.clone(), value);
                            self.status = format!("Validated default saved for future inserted rows in {source_name:?}.");
                        }
                        Err(error) => self.status = error,
                    }
                } else {
                    self.status =
                        "Select a source column before setting its inserted-row default.".into();
                }
            }
            Message::ClearRowDefault => {
                if let Some((_, column)) = self.selected {
                    if let Some(source_name) = self.page.column_keys.get(column).cloned() {
                        if self.row_defaults.remove(&source_name).is_some() {
                            self.status =
                                format!("Inserted-row default cleared for {source_name:?}.");
                        } else {
                            self.status =
                                "No explicit inserted-row default was set for this column.".into();
                        }
                        self.row_default_draft.clear();
                    }
                }
            }
            Message::AddedColumnName(value) => self.added_column_name = value,
            Message::AddedColumnType(value) => self.added_column_type = value,
            Message::AddedColumnDefault(value) => self.added_column_default = value,
            Message::AddedColumnNullable(value) => self.added_column_nullable = value,
            Message::AddColumn => {
                if self.source_headers.is_empty() {
                    self.status =
                        "Wait for the source schema to load before adding a column.".into();
                    return Task::none();
                }
                let name = self.added_column_name.trim().to_owned();
                let kind = self.added_column_type.trim().to_ascii_lowercase();
                let nullable = self.added_column_nullable;
                let default_value = if nullable && self.added_column_default.is_empty() {
                    Ok(EditedValue::Null)
                } else {
                    typed_value_from_input(&self.added_column_default, &kind, nullable)
                };
                let mut existing = match self
                    .validate_source_schema(&self.column_renames, &self.removed_columns)
                {
                    Ok(names) => names,
                    Err(error) => {
                        self.status = error;
                        return Task::none();
                    }
                };
                existing.extend(self.added_columns.iter().map(|column| column.name.clone()));
                let validation = validate_added_column_name(&name, &existing)
                    .and_then(|()| added_column_arrow_type(&kind).map(|_| ()))
                    .and_then(|()| default_value.clone().map(|_| ()))
                    .and_then(|()| {
                        if self.added_columns.len() >= MAX_ADDED_COLUMNS {
                            Err(format!("Added columns are limited to {MAX_ADDED_COLUMNS} per project."))
                        } else if self.added_column_undo.len() >= MAX_COLUMN_HISTORY {
                            Err("Added-column history is limited to 100 changes; save and start a new editing session.".into())
                        } else if self.added_columns.iter().any(|column| {
                            self.active_added_columns.contains(&column.id) && column.name == name
                        }) {
                            Err("added column names must be unique".into())
                        } else {
                            Ok(())
                        }
                    });
                match validation {
                    Err(error) => self.status = error,
                    Ok(()) => {
                        let id = self.next_added_column_id;
                        if id >= INSERTED_ROW_ID {
                            self.status = "Added-column identity space is exhausted.".into();
                            return Task::none();
                        }
                        let column = AddedColumn {
                            id,
                            name: name.clone(),
                            kind,
                            nullable,
                            default_value: default_value.expect("validated default value"),
                        };
                        if self.source_headers.contains(&column.key()) {
                            self.status =
                                "Could not allocate a stable added-column identity.".into();
                            return Task::none();
                        }
                        self.next_added_column_id += 1;
                        self.added_columns.push(column);
                        let delta = AddedColumnDelta {
                            id,
                            before_active: false,
                            after_active: true,
                        };
                        self.apply_added_column_state(&delta, false);
                        self.added_column_undo.push(delta);
                        self.added_column_redo.clear();
                        self.added_column_name.clear();
                        self.added_column_default.clear();
                        self.status = format!(
                            "Added {} {:?} column {:?}; the validated default is applied to existing and inserted rows. Added columns are available in filtering and sorting after refreshing the view.",
                            if nullable { "nullable" } else { "required" },
                            self.added_columns.last().map_or("string", |column| column.kind.as_str()),
                            name
                        );
                    }
                }
            }
            Message::UndoAddedColumn => {
                if let Some(delta) = self.added_column_undo.pop() {
                    self.apply_added_column_state(&delta, true);
                    self.added_column_redo.push(delta);
                    self.status = "Last added-column change undone.".into();
                }
            }
            Message::RedoAddedColumn => {
                if let Some(delta) = self.added_column_redo.pop() {
                    self.apply_added_column_state(&delta, false);
                    self.added_column_undo.push(delta);
                    self.status = "Added-column change restored.".into();
                }
            }
            Message::ConvertColumn => {
                if let Some((_, column)) = self.selected {
                    if self.page.column_keys[column].starts_with(ADDED_COLUMN_PREFIX) {
                        self.status =
                            "Added-column types are fixed when the nullable column is created."
                                .into();
                        return Task::none();
                    }
                    let source_name = self.page.column_keys[column].clone();
                    let requested = self.type_draft.trim().to_ascii_lowercase();
                    if !EDITOR_CONVERSION_TYPES.contains(&requested.as_str()) {
                        self.status = format!(
                            "Output type must be one of: {}.",
                            EDITOR_CONVERSION_TYPES.join(", ")
                        );
                    } else {
                        let source_type = &self.page.types[column];
                        let before = self.column_type_overrides.get(&source_name).cloned();
                        let after = (requested != *source_type).then(|| requested.clone());
                        if before != after {
                            let delta = TypeDelta {
                                source_column: source_name.clone(),
                                before,
                                after: after.clone(),
                            };
                            let mut candidate = self.column_type_overrides.clone();
                            let result = apply_type_delta(
                                &mut candidate,
                                &delta,
                                delta.before.as_deref(),
                                delta.after.as_deref(),
                            )
                            .and_then(|()| {
                                validate_type_overrides(
                                    &self.page.headers,
                                    &self.page.types,
                                    &candidate,
                                )
                            });
                            match result {
                                Ok(()) => {
                                    self.column_type_overrides = candidate;
                                    self.type_undo.push(delta);
                                    if self.type_undo.len() > MAX_UNDO {
                                        self.type_undo.remove(0);
                                    }
                                    self.type_redo.clear();
                                    self.status = format!(
                                        "Output conversion for {source_name:?} is set to {requested}; every batch will be safely validated during export."
                                    );
                                }
                                Err(error) => self.status = error,
                            }
                        }
                    }
                }
            }
            Message::UndoType => {
                if let Some(delta) = self.type_undo.pop() {
                    let mut candidate = self.column_type_overrides.clone();
                    let result = apply_type_delta(
                        &mut candidate,
                        &delta,
                        delta.after.as_deref(),
                        delta.before.as_deref(),
                    )
                    .and_then(|()| {
                        validate_type_overrides(&self.page.headers, &self.page.types, &candidate)
                    });
                    match result {
                        Ok(()) => {
                            self.column_type_overrides = candidate;
                            self.type_redo.push(delta);
                            self.status = "Last column type conversion undone.".into();
                        }
                        Err(error) => {
                            self.type_undo.push(delta);
                            self.status = format!("Could not undo type conversion: {error}");
                        }
                    }
                }
            }
            Message::RedoType => {
                if let Some(delta) = self.type_redo.pop() {
                    let mut candidate = self.column_type_overrides.clone();
                    let result = apply_type_delta(
                        &mut candidate,
                        &delta,
                        delta.before.as_deref(),
                        delta.after.as_deref(),
                    )
                    .and_then(|()| {
                        validate_type_overrides(&self.page.headers, &self.page.types, &candidate)
                    });
                    match result {
                        Ok(()) => {
                            self.column_type_overrides = candidate;
                            self.type_undo.push(delta);
                            self.status = "Column type conversion restored.".into();
                        }
                        Err(error) => {
                            self.type_redo.push(delta);
                            self.status = format!("Could not redo type conversion: {error}");
                        }
                    }
                }
            }
            Message::InsertRow => {
                if self.page.headers.is_empty() {
                    self.status =
                        "Wait for the source schema to load before inserting a row.".into();
                } else if !self.active_query.is_empty() {
                    self.status = "Clear filtering and sorting before inserting a row.".into();
                } else if self.page.source_total as u64 >= INSERTED_ROW_ID {
                    self.status =
                        "Source row identity space is exhausted; insertion is unavailable.".into();
                } else if self.source_headers.iter().enumerate().any(|(index, name)| {
                    !self.source_nullable.get(index).copied().unwrap_or(false)
                        && !self.row_defaults.contains_key(name)
                }) {
                    let required = self
                        .source_headers
                        .iter()
                        .enumerate()
                        .filter(|(index, name)| {
                            !self.source_nullable.get(*index).copied().unwrap_or(false)
                                && !self.row_defaults.contains_key(*name)
                        })
                        .map(|(_, name)| name.as_str())
                        .collect::<Vec<_>>()
                        .join(", ");
                    self.status = format!("Set a validated inserted-row default for required source columns first: {required}.");
                } else if self.next_insert_id >= INSERTED_ROW_ID {
                    self.status = "Inserted-row identity space is exhausted.".into();
                } else {
                    let id = INSERTED_ROW_ID | self.next_insert_id;
                    self.next_insert_id += 1;
                    let values = self
                        .source_headers
                        .iter()
                        .map(|name| {
                            self.row_defaults
                                .get(name)
                                .cloned()
                                .unwrap_or(EditedValue::Null)
                        })
                        .collect::<Vec<_>>();
                    let usage = validate_inserted_row_budget(
                        self.inserted_rows
                            .values()
                            .map(Vec::as_slice)
                            .chain(std::iter::once(values.as_slice())),
                    );
                    if let Err(error) = usage {
                        self.status = error;
                        return Task::none();
                    }
                    let anchor = self
                        .selected
                        .and_then(|(row, _)| self.page.source_row_indices.get(row).copied())
                        .or_else(|| self.page.source_row_indices.last().copied());
                    self.inserted_rows.insert(id, values);
                    self.inserted_after.insert(id, anchor);
                    let delta = RowDelta {
                        id,
                        before_removed: true,
                        after_removed: false,
                    };
                    match self.apply_row_change(delta) {
                        Ok(()) => {
                            self.selected = self
                                .page
                                .source_row_indices
                                .iter()
                                .position(|row| *row == id)
                                .map(|row| (row, 0));
                            self.status = format!("Inserted a typed row after {}; row order and undo/redo persist. The overlay is bounded to {MAX_INSERTED_ROW_CELLS} cells / {} MiB.", anchor.map(display_row_identity).unwrap_or_else(|| "the empty source".into()), MAX_INSERTED_ROW_BYTES / (1024 * 1024));
                        }
                        Err(error) => {
                            self.inserted_rows.remove(&id);
                            self.inserted_after.remove(&id);
                            self.status = error;
                        }
                    }
                }
            }
            Message::RemoveRow => {
                if let Some((row, _)) = self.selected {
                    if let Some(id) = self.page.source_row_indices.get(row).copied() {
                        let was_removed = self.removed_rows.contains(&id);
                        let delta = RowDelta {
                            id,
                            before_removed: was_removed,
                            after_removed: !was_removed,
                        };
                        match self.apply_row_change(delta) {
                            Ok(()) => {
                                self.status = if was_removed {
                                    format!(
                                        "{} restored for the exported copy.",
                                        display_row_identity(id)
                                    )
                                } else {
                                    format!("{} is marked for removal from new exports; source remains unchanged.", display_row_identity(id))
                                };
                            }
                            Err(error) => self.status = error,
                        }
                    }
                }
            }
            Message::UndoRow => {
                if let Some(delta) = self.row_undo.pop() {
                    self.commit_row_state(delta.clone(), true);
                    self.row_redo.push(delta);
                    self.status =
                        "Last row insertion/removal undone; stable row identities are retained."
                            .into();
                }
            }
            Message::RedoRow => {
                if let Some(delta) = self.row_redo.pop() {
                    self.commit_row_state(delta.clone(), false);
                    self.row_undo.push(delta);
                    self.status = "Row insertion/removal restored.".into();
                }
            }
            Message::RenameColumn => {
                if let Some((_, column)) = self.selected {
                    if self.page.column_keys[column].starts_with(ADDED_COLUMN_PREFIX) {
                        self.status = "Added-column renaming is not yet supported.".into();
                        return Task::none();
                    }
                    let source_name = self.page.column_keys[column].clone();
                    let requested = self.rename_draft.trim();
                    let invalid = requested.is_empty()
                        || requested.len() > 256
                        || requested.chars().any(char::is_control)
                        || self.page.headers.iter().enumerate().any(|(index, name)| {
                            index != column
                                && self
                                    .column_renames
                                    .get(name)
                                    .map_or(name.as_str(), String::as_str)
                                    .eq(requested)
                        })
                        || self.added_columns.iter().any(|added| {
                            self.active_added_columns.contains(&added.id) && added.name == requested
                        });
                    if invalid {
                        self.status = "Column names must be nonempty, at most 256 bytes, free of control characters, and unique.".into();
                    } else {
                        let before = self.column_renames.get(&source_name).cloned();
                        let after = (requested != source_name).then(|| requested.to_owned());
                        if before != after {
                            let delta = SchemaDelta {
                                source_column: source_name.clone(),
                                before,
                                after: after.clone(),
                                before_removed: self.removed_columns.contains(&source_name),
                                after_removed: self.removed_columns.contains(&source_name),
                            };
                            let mut candidate = self.column_renames.clone();
                            let mut candidate_removed = self.removed_columns.clone();
                            let result = apply_schema_delta(
                                &mut candidate,
                                &mut candidate_removed,
                                &delta,
                                delta.before.as_deref(),
                                delta.after.as_deref(),
                                delta.before_removed,
                                delta.after_removed,
                            )
                            .and_then(|()| {
                                self.validate_source_schema(&candidate, &candidate_removed)
                                    .map(|_| ())
                            });
                            match result {
                                Ok(()) => {
                                    self.column_renames = candidate;
                                    self.removed_columns = candidate_removed;
                                    self.column_rename_undo.push(delta);
                                    if self.column_rename_undo.len() > MAX_UNDO {
                                        self.column_rename_undo.remove(0);
                                    }
                                    self.column_rename_redo.clear();
                                    self.status = after.map_or_else(
                                        || "Column name restored to its source name.".into(),
                                        |name| {
                                            format!("Column will be exported as {name:?}; the source remains unchanged.")
                                        },
                                    );
                                }
                                Err(error) => self.status = error,
                            }
                        }
                    }
                }
            }
            Message::ToggleColumnRemoved => {
                if let Some((_, column)) = self.selected {
                    if self.page.column_keys[column].starts_with(ADDED_COLUMN_PREFIX) {
                        self.status = "Remove an added column with Undo column; source columns can be excluded separately.".into();
                        return Task::none();
                    }
                    let source_name = self.page.column_keys[column].clone();
                    let before_removed = self.removed_columns.contains(&source_name);
                    let delta = SchemaDelta {
                        source_column: source_name.clone(),
                        before: self.column_renames.get(&source_name).cloned(),
                        after: self.column_renames.get(&source_name).cloned(),
                        before_removed,
                        after_removed: !before_removed,
                    };
                    let mut candidate = self.column_renames.clone();
                    let mut candidate_removed = self.removed_columns.clone();
                    let result = apply_schema_delta(
                        &mut candidate,
                        &mut candidate_removed,
                        &delta,
                        delta.before.as_deref(),
                        delta.after.as_deref(),
                        delta.before_removed,
                        delta.after_removed,
                    )
                    .and_then(|()| {
                        self.validate_source_schema(&candidate, &candidate_removed)
                            .map(|_| ())
                    });
                    match result {
                        Ok(()) => {
                            self.column_renames = candidate;
                            self.removed_columns = candidate_removed;
                            self.column_rename_undo.push(delta);
                            if self.column_rename_undo.len() > MAX_UNDO {
                                self.column_rename_undo.remove(0);
                            }
                            self.column_rename_redo.clear();
                            self.status = if self.removed_columns.contains(&source_name) {
                                format!("Column {source_name:?} is excluded from new exports; the source is unchanged.")
                            } else {
                                format!("Column {source_name:?} is included in new exports again.")
                            };
                        }
                        Err(error) => self.status = error,
                    }
                }
            }
            Message::UndoRename => {
                if let Some(delta) = self.column_rename_undo.pop() {
                    let mut candidate = self.column_renames.clone();
                    let mut candidate_removed = self.removed_columns.clone();
                    let result = apply_schema_delta(
                        &mut candidate,
                        &mut candidate_removed,
                        &delta,
                        delta.after.as_deref(),
                        delta.before.as_deref(),
                        delta.after_removed,
                        delta.before_removed,
                    )
                    .and_then(|()| {
                        self.validate_source_schema(&candidate, &candidate_removed)
                            .map(|_| ())
                    });
                    match result {
                        Ok(()) => {
                            self.column_renames = candidate;
                            self.removed_columns = candidate_removed;
                            self.column_rename_redo.push(delta);
                            self.status = "Last schema change undone.".into();
                        }
                        Err(error) => {
                            self.column_rename_undo.push(delta);
                            self.status = format!("Could not undo schema rename: {error}");
                        }
                    }
                }
            }
            Message::RedoRename => {
                if let Some(delta) = self.column_rename_redo.pop() {
                    let mut candidate = self.column_renames.clone();
                    let mut candidate_removed = self.removed_columns.clone();
                    let result = apply_schema_delta(
                        &mut candidate,
                        &mut candidate_removed,
                        &delta,
                        delta.before.as_deref(),
                        delta.after.as_deref(),
                        delta.before_removed,
                        delta.after_removed,
                    )
                    .and_then(|()| {
                        self.validate_source_schema(&candidate, &candidate_removed)
                            .map(|_| ())
                    });
                    match result {
                        Ok(()) => {
                            self.column_renames = candidate;
                            self.removed_columns = candidate_removed;
                            self.column_rename_undo.push(delta);
                            self.status = "Schema rename restored.".into();
                        }
                        Err(error) => {
                            self.column_rename_redo.push(delta);
                            self.status = format!("Could not redo schema rename: {error}");
                        }
                    }
                }
            }
            Message::FilterColumn(value) => self.draft_query.filter_column = value,
            Message::FilterComparison(value) => self.draft_query.filter_comparison = value,
            Message::FilterValue(value) => self.draft_query.filter_value = value,
            Message::SortColumn(value) => self.draft_query.sort_column = value,
            Message::ToggleSortDirection => {
                self.draft_query.sort_descending = !self.draft_query.sort_descending;
            }
            Message::ApplyView => {
                if let Err(error) = self.draft_query.parameter(0) {
                    self.status = error;
                    return Task::none();
                }
                let query = self.query_with_editor_overlay(self.draft_query.clone());
                return page_load_task(self.source.clone(), 0, query);
            }
            Message::ClearView => {
                self.draft_query = ViewQuery::default();
                return page_load_task(self.source.clone(), 0, self.draft_query.clone());
            }
            Message::Apply => {
                if let Some((row, column)) = self.selected {
                    let kind = self.page.types[column].as_str();
                    match typed_value_from_input(&self.draft, kind, self.page.nullable[column]) {
                        Ok(value) => {
                            let address = CellAddress {
                                source_row: self.page.source_row_indices[row],
                                column: self.page.column_keys[column].clone(),
                            };
                            match self.overlay.set(address, value.clone()) {
                                Ok(()) => {
                                    self.page.rows[row][column] = json_from_edit(&value);
                                    self.status =
                                        "Validated edit applied to the sidecar overlay.".into();
                                }
                                Err(error) => self.status = error,
                            }
                        }
                        Err(error) => self.status = error,
                    }
                }
            }
            Message::SetNull => {
                if let Some((row, column)) = self.selected {
                    if !self.page.nullable[column] {
                        self.status = "This column is not nullable.".into();
                    } else {
                        let address = CellAddress {
                            source_row: self.page.source_row_indices[row],
                            column: self.page.column_keys[column].clone(),
                        };
                        match self.overlay.set(address, EditedValue::Null) {
                            Ok(()) => {
                                self.page.rows[row][column] = Value::Null;
                                self.draft = "(null)".into();
                                self.status = "Null edit applied to the sidecar overlay.".into();
                            }
                            Err(error) => self.status = error,
                        }
                    }
                }
            }
            Message::Undo => {
                if self.overlay.undo() {
                    self.refresh_current_page_overlay();
                    self.status = "Last edit undone.".into();
                }
            }
            Message::Redo => {
                if self.overlay.redo() {
                    self.refresh_current_page_overlay();
                    self.status = "Edit restored.".into();
                }
            }
            Message::Previous => {
                let offset = self.page.offset.saturating_sub(PAGE_ROWS);
                let source = self.source.clone();
                let query = self.query_with_editor_overlay(self.active_query.clone());
                return page_load_task(source, offset, query);
            }
            Message::Next => {
                if self.page.offset.saturating_add(self.base_rows.len()) < self.page.query_total {
                    let offset = self.page.offset.saturating_add(PAGE_ROWS);
                    let source = self.source.clone();
                    let query = self.query_with_editor_overlay(self.active_query.clone());
                    return page_load_task(source, offset, query);
                }
            }
            Message::Save => match self.save_project() {
                Ok(()) => {
                    self.status = format!(
                        "Saved {} typed edits to {}",
                        self.overlay.values.len(),
                        self.project_path.display()
                    )
                }
                Err(error) => self.status = format!("Could not save edit project: {error}"),
            },
            Message::Export => {
                if self.overlay.values.is_empty()
                    && self.column_renames.is_empty()
                    && self.removed_columns.is_empty()
                    && self.column_type_overrides.is_empty()
                    && self.inserted_rows.is_empty()
                    && self.removed_rows.is_empty()
                    && self.active_added_columns.is_empty()
                {
                    self.status = "Apply an edit or schema change before exporting.".into();
                    return Task::none();
                }
                if self.export_job.is_some() {
                    return Task::none();
                }
                let output = PathBuf::from(self.destination.trim());
                let source = self.source.clone();
                let fingerprint = SourceFingerprint {
                    size: self.saved_source_size,
                    modified_at_nanos: self.saved_source_modified_nanos,
                };
                let overlay = self.overlay.clone();
                let column_renames = self.column_renames.clone();
                let removed_columns = self.removed_columns.clone();
                let column_type_overrides = self.column_type_overrides.clone();
                let inserted_rows = self.inserted_rows.clone();
                let inserted_after = self.inserted_after.clone();
                let removed_rows = self.removed_rows.clone();
                let added_columns = self.added_columns.clone();
                let active_added_columns = self.active_added_columns.clone();
                let job = localwright_core::Job::new();
                self.export_job = Some(job.clone());
                let worker_job = job.clone();
                let (sender, receiver) = futures::channel::mpsc::unbounded();
                let spawned = std::thread::Builder::new()
                    .name("data-studio-edit-export".into())
                    .spawn(move || {
                        let result = export_edited_copy_with_schema(
                            EditedExport {
                                source: &source,
                                output: &output,
                                fingerprint,
                                overlay: &overlay,
                                column_renames: &column_renames,
                                removed_columns: &removed_columns,
                                column_type_overrides: &column_type_overrides,
                                inserted_rows: &inserted_rows,
                                inserted_after: &inserted_after,
                                removed_rows: &removed_rows,
                                added_columns: &added_columns,
                                active_added_columns: &active_added_columns,
                                job: &worker_job,
                            },
                            |done, total| {
                                let _ = sender.unbounded_send(Message::ExportProgress(done, total));
                            },
                        );
                        let _ = sender.unbounded_send(Message::Exported(result));
                    });
                if let Err(error) = spawned {
                    self.export_job = None;
                    self.status = format!("Could not start export: {error}");
                    return Task::none();
                }
                self.status = "Exporting edited copy; original remains untouched.".into();
                self.export_progress = Some((0, self.page.total as u64));
                return Task::run(receiver, std::convert::identity);
            }
            Message::CancelExport => {
                if let Some(job) = &self.export_job {
                    job.cancel();
                    self.status =
                        "Cancellation requested; current bounded batch will finish first.".into();
                }
            }
            Message::ExportProgress(done, total) => {
                self.export_progress = Some((done, total));
                self.status = if total == 0 {
                    "Writing edited Parquet output…".into()
                } else {
                    format!("Exported {done} of {total} source rows…")
                };
            }
            Message::Exported(result) => {
                self.export_job = None;
                self.export_progress = None;
                self.status = match result {
                    Ok(path) => format!("Exported edited Parquet copy to {}", path.display()),
                    Err(error) => format!("Export did not publish an output: {error}"),
                };
            }
            Message::PageLoaded(Ok((page, query))) => {
                let restoring_project = self.pending_project.is_some();
                let mut project_status = None;
                if let Some(project) = self.pending_project.take() {
                    if project.headers != page.headers || project.types != page.types {
                        project_status =
                            Some("Saved edit project schema does not match the source.".into());
                        self.added_columns.clear();
                        self.active_added_columns.clear();
                        self.added_column_undo.clear();
                        self.added_column_redo.clear();
                        self.next_added_column_id = 0;
                        self.row_defaults.clear();
                    } else {
                        // Validate the complete persisted row overlay before moving any
                        // of the other project fields into editor state.
                        let row_validation = validate_row_project(
                            &project,
                            page.source_total,
                            &page.nullable,
                            &page.types,
                        );
                        match validate_column_schema(
                            &page.headers,
                            &project.column_renames,
                            &project.removed_columns,
                        ) {
                            Ok(_) => {
                                match validate_column_rename_history(
                                    &page.headers,
                                    &project.column_renames,
                                    &project.removed_columns,
                                    &project.column_rename_undo,
                                    &project.column_rename_redo,
                                ) {
                                    Ok(()) => {
                                        self.column_renames = project.column_renames;
                                        self.removed_columns = project.removed_columns;
                                        self.column_rename_undo = project.column_rename_undo;
                                        self.column_rename_redo = project.column_rename_redo;
                                    }
                                    Err(error) => {
                                        project_status = Some(error);
                                        self.column_rename_undo.clear();
                                        self.column_rename_redo.clear();
                                    }
                                }
                            }
                            Err(error) => {
                                self.column_renames.clear();
                                self.removed_columns.clear();
                                self.column_rename_undo.clear();
                                self.column_rename_redo.clear();
                                project_status = Some(error);
                            }
                        }
                        match (
                            row_validation.as_ref(),
                            EditOverlay::restore(project.edits, project.undo, project.redo),
                        ) {
                            (Ok(()), Ok(overlay)) => self.overlay = overlay,
                            (Err(error), _) => {
                                self.overlay = EditOverlay::default();
                                project_status =
                                    Some(format!("Saved edit project is invalid: {error}"));
                            }
                            (_, Err(error)) => {
                                project_status =
                                    Some(format!("Saved edit project is invalid: {error}"));
                            }
                        }
                        match validate_type_overrides(
                            &project.headers,
                            &project.types,
                            &project.column_type_overrides,
                        )
                        .and_then(|()| {
                            validate_type_history(
                                &project.headers,
                                &project.types,
                                &project.column_type_overrides,
                                &project.type_undo,
                                &project.type_redo,
                            )
                        }) {
                            Ok(()) => {
                                self.column_type_overrides = project.column_type_overrides;
                                self.type_undo = project.type_undo;
                                self.type_redo = project.type_redo;
                            }
                            Err(error) => {
                                self.column_type_overrides.clear();
                                self.type_undo.clear();
                                self.type_redo.clear();
                                project_status = Some(error);
                            }
                        }
                        match row_validation {
                            Ok(()) => {
                                self.added_columns = project.added_columns.clone();
                                self.active_added_columns = project.active_added_columns.clone();
                                self.added_column_undo = project.added_column_undo.clone();
                                self.added_column_redo = project.added_column_redo.clone();
                                self.next_added_column_id = project.next_added_column_id;
                                self.inserted_rows = project
                                    .inserted_rows
                                    .iter()
                                    .map(|row| (row.id, row.values.clone()))
                                    .collect();
                                self.inserted_after = project
                                    .inserted_rows
                                    .iter()
                                    .map(|row| (row.id, row.after_row))
                                    .collect();
                                self.removed_rows = project.removed_rows.clone();
                                self.row_undo = project.row_undo.clone();
                                self.row_redo = project.row_redo.clone();
                                self.row_history_bytes =
                                    row_history_usage(&self.row_undo, &self.row_redo).1;
                                self.next_insert_id = project.next_insert_id;
                                self.row_defaults = project.row_defaults.clone();
                            }
                            Err(error) => {
                                self.added_columns.clear();
                                self.active_added_columns.clear();
                                self.added_column_undo.clear();
                                self.added_column_redo.clear();
                                self.next_added_column_id = 0;
                                self.inserted_rows.clear();
                                self.inserted_after.clear();
                                self.removed_rows.clear();
                                self.row_undo.clear();
                                self.row_redo.clear();
                                self.row_history_bytes = 0;
                                self.row_defaults.clear();
                                project_status = Some(error);
                            }
                        }
                    }
                }
                self.page = *page;
                self.source_headers = self.page.headers.clone();
                self.source_types = self.page.types.clone();
                self.source_nullable = self.page.nullable.clone();
                self.active_query = query.clone();
                self.draft_query = query;
                self.base_rows = self.page.rows.clone();
                self.base_source_row_indices = self.page.source_row_indices.clone();
                self.selected = None;
                self.selection_anchor = None;
                self.extend_selection = false;
                self.draft.clear();
                self.apply_overlay_to_page();
                if restoring_project && project_status.is_none() && !self.active_query.is_empty() {
                    let query = self.query_with_editor_overlay(self.active_query.clone());
                    return page_load_task(self.source.clone(), 0, query);
                }
                self.status = project_status.unwrap_or_else(|| {
                    "Loaded bounded query page; edits retain original source-row identities.".into()
                });
            }
            Message::PageLoaded(Err(error)) => self.status = format!("Page load failed: {error}"),
        }
        Task::none()
    }

    fn refresh_current_page_overlay(&mut self) {
        self.apply_overlay_to_page();
        if let Some((row, column)) = self.selected {
            if let Some(value) = self.page.rows.get(row).and_then(|cells| cells.get(column)) {
                self.draft = display(value, &self.page.types[column]);
            }
        }
    }

    fn save_project(&self) -> Result<(), String> {
        if self.source_headers.is_empty() {
            return Err("wait for the source schema to load before saving edits".into());
        }
        let source_path = self
            .source
            .to_str()
            .ok_or("native editor sidecar projects require a UTF-8 source path")?;
        if metadata_source_size(&self.source)? != self.saved_source_size
            || modified_nanos(&self.source)? != self.saved_source_modified_nanos
        {
            return Err("source changed while editing; reload before saving".into());
        }
        let project = EditorProject {
            version: 1,
            source_path: source_path.to_owned(),
            source_size: self.saved_source_size,
            source_modified_nanos: self.saved_source_modified_nanos,
            headers: self.source_headers.clone(),
            types: self.source_types.clone(),
            edits: self.overlay.entries(),
            undo: self.overlay.undo.clone(),
            redo: self.overlay.redo.clone(),
            view_query: Some(self.active_query.clone()),
            column_renames: self.column_renames.clone(),
            column_rename_undo: self.column_rename_undo.clone(),
            column_rename_redo: self.column_rename_redo.clone(),
            removed_columns: self.removed_columns.clone(),
            column_type_overrides: self.column_type_overrides.clone(),
            type_undo: self.type_undo.clone(),
            type_redo: self.type_redo.clone(),
            inserted_rows: self
                .inserted_rows
                .iter()
                .map(|(id, values)| InsertedRow {
                    id: *id,
                    values: values.clone(),
                    after_row: self.inserted_after.get(id).copied().flatten(),
                })
                .collect(),
            removed_rows: self.removed_rows.clone(),
            row_undo: self.row_undo.clone(),
            row_redo: self.row_redo.clone(),
            next_insert_id: self.next_insert_id,
            row_defaults: self.row_defaults.clone(),
            added_columns: self.added_columns.clone(),
            active_added_columns: self.active_added_columns.clone(),
            added_column_undo: self.added_column_undo.clone(),
            added_column_redo: self.added_column_redo.clone(),
            next_added_column_id: self.next_added_column_id,
        };
        let bytes = serde_json::to_vec_pretty(&project).map_err(|error| error.to_string())?;
        if bytes.len() as u64 > MAX_PROJECT_BYTES {
            return Err("edit project exceeds 16 MiB".into());
        }
        let parent = self
            .project_path
            .parent()
            .ok_or("edit project has no parent directory")?;
        let file_name = self
            .project_path
            .file_name()
            .ok_or("edit project has no filename")?
            .to_string_lossy();
        let _ = file_name;
        use std::io::Write as _;
        let mut temporary =
            tempfile::NamedTempFile::new_in(parent).map_err(|error| error.to_string())?;
        temporary
            .write_all(&bytes)
            .map_err(|error| error.to_string())?;
        temporary
            .persist(&self.project_path)
            .map(|_| ())
            .map_err(|error| error.error.to_string())
    }

    fn view(&self) -> Element<'_, Message> {
        let mut controls = row![
            button("Undo").on_press(Message::Undo),
            button("Redo").on_press(Message::Redo),
            button("Undo schema").on_press(Message::UndoRename),
            button("Redo schema").on_press(Message::RedoRename),
            button("Undo type").on_press(Message::UndoType),
            button("Redo type").on_press(Message::RedoType),
            button("Undo row").on_press(Message::UndoRow),
            button("Redo row").on_press(Message::RedoRow),
            button("Insert blank row").on_press(Message::InsertRow),
            button("Undo column").on_press(Message::UndoAddedColumn),
            button("Redo column").on_press(Message::RedoAddedColumn),
            button(if self.extend_selection {
                "Range selection: on"
            } else {
                "Range selection"
            })
            .on_press(Message::ToggleRangeSelection),
            button("Copy cells").on_press(Message::CopySelection),
            button("Paste cells").on_press(Message::PasteSelection),
            button("Save edit project").on_press(Message::Save),
            button("Previous page").on_press(Message::Previous),
            button("Next page").on_press(Message::Next),
        ]
        .spacing(8);
        if self.page.offset == 0 {
            controls = controls.push(text("First page"));
        }
        let query_controls = column![
            row![
                text_input("Filter column", &self.draft_query.filter_column)
                    .on_input(Message::FilterColumn)
                    .width(Length::Fixed(150.0)),
                text_input("eq / ne / lt / lte / gt / gte", &self.draft_query.filter_comparison)
                    .on_input(Message::FilterComparison)
                    .width(Length::Fixed(190.0)),
                text_input("Typed filter value (blank = null)", &self.draft_query.filter_value)
                    .on_input(Message::FilterValue)
                    .width(Length::Fixed(210.0)),
            ]
            .spacing(6),
            row![
                text_input("Sort column", &self.draft_query.sort_column)
                    .on_input(Message::SortColumn)
                    .width(Length::Fixed(180.0)),
                button(if self.draft_query.sort_descending {
                    "Descending"
                } else {
                    "Ascending"
                })
                .on_press(Message::ToggleSortDirection),
                button("Apply dataset view").on_press(Message::ApplyView),
                button("Clear filter and sort").on_press(Message::ClearView),
            ]
            .spacing(6),
            text("Filtered or sorted views run through bounded typed materialization over source and pending edits; source-order pages read Parquet batches. Edits retain source-row identity. Added columns participate after the view is refreshed.")
                .size(12),
        ]
        .spacing(4);
        let range = if self.page.rows.is_empty() {
            "no rows".into()
        } else {
            format!(
                "rows {}–{} of {}",
                self.page.offset + 1,
                self.page.offset + self.page.rows.len(),
                self.page.total
            )
        };
        let mut header = row![text("Row").width(Length::Fixed(90.0))].spacing(4);
        for (name, kind) in self.page.headers.iter().zip(&self.page.types) {
            let display_name = self
                .column_renames
                .get(name)
                .map_or(name.as_str(), String::as_str);
            let display_name = if self.removed_columns.contains(name) {
                format!("{display_name} (excluded)")
            } else {
                display_name.to_owned()
            };
            let output_type = self
                .column_type_overrides
                .get(name)
                .map_or(kind.as_str(), String::as_str);
            header = header.push(
                container(column![
                    text(display_name).size(14),
                    text(if output_type == kind {
                        kind.clone()
                    } else {
                        format!("{kind} → {output_type}")
                    })
                    .size(11)
                ])
                .width(Length::Fixed(180.0)),
            );
        }
        let mut table = column![header].spacing(3);
        for (row_index, cells) in self.page.rows.iter().enumerate() {
            let id = self.page.source_row_indices[row_index];
            let label = display_row_identity(id);
            let label = if self.removed_rows.contains(&id) {
                format!("{label} (pending removal)")
            } else {
                label
            };
            let mut line = row![text(label).width(Length::Fixed(90.0))].spacing(4);
            for (column, value) in cells.iter().enumerate() {
                let label = display(value, &self.page.types[column]);
                let selected =
                    self.selection_anchor
                        .zip(self.selected)
                        .is_some_and(|(anchor, endpoint)| {
                            let (start, end) = selection_bounds(anchor, endpoint);
                            (start.0..=end.0).contains(&row_index)
                                && (start.1..=end.1).contains(&column)
                        });
                let label = if selected {
                    format!("› {label}")
                } else {
                    label
                };
                line = line.push(
                    button(text(label).size(13))
                        .width(Length::Fixed(180.0))
                        .on_press(Message::Select(row_index, column)),
                );
            }
            table = table.push(line);
        }
        let editor = if let Some((row, column)) = self.selected {
            let type_label = &self.page.types[column];
            let nullable = self.page.nullable[column];
            let row_id = self.page.source_row_indices[row];
            let row_caption = format!("Edit {}", display_row_identity(row_id));
            row![
                text(format!(
                    "{row_caption}, {} ({type_label})",
                    self.page.headers[column]
                )),
                text_input("Typed value", &self.draft)
                    .on_input(Message::Draft)
                    .on_submit(Message::Apply)
                    .width(Length::Fixed(260.0)),
                button("Apply").on_press(Message::Apply),
                button("Set null")
                    .on_press(Message::SetNull)
                    .width(Length::Shrink),
                button(if self.removed_rows.contains(&row_id) {
                    "Restore row"
                } else {
                    "Remove row"
                })
                .on_press(Message::RemoveRow),
                text(if nullable { "nullable" } else { "required" }),
            ]
            .spacing(8)
            .align_y(Alignment::Center)
        } else {
            row![text("Select a cell to edit. Empty text remains distinct from null; use Set null for a nullable cell.")]
        };
        let schema_editor = if let Some((_, column)) = self.selected {
            row![
                text(format!("Source column: {}", self.page.headers[column])),
                text_input("Output column name", &self.rename_draft)
                    .on_input(Message::RenameDraft)
                    .on_submit(Message::RenameColumn)
                    .width(Length::Fixed(260.0)),
                button("Rename column").on_press(Message::RenameColumn),
                button(if self.removed_columns.contains(&self.page.headers[column]) {
                    "Restore column"
                } else {
                    "Exclude column"
                })
                .on_press(Message::ToggleColumnRemoved),
                text_input("Output type", &self.type_draft)
                    .on_input(Message::TypeDraft)
                    .on_submit(Message::ConvertColumn)
                    .width(Length::Fixed(130.0)),
                button("Set output type").on_press(Message::ConvertColumn),
                text(
                    "Rename/type changes affect the exported copy. Conversion is checked across all rows during streamed export."
                )
                .size(12),
            ]
                .spacing(8)
                .align_y(Alignment::Center)
        } else {
            row![text(
                "Select a cell to rename or convert its column in the exported copy."
            )]
        };
        let row_default_controls = if let Some((_, column)) = self.selected {
            let source_column = self.page.column_keys.get(column);
            let is_added = source_column.is_some_and(|name| name.starts_with(ADDED_COLUMN_PREFIX));
            row![
                text("Default for future inserted rows"),
                text_input(
                    "Typed default (blank = null if nullable)",
                    &self.row_default_draft
                )
                .on_input(Message::RowDefaultDraft)
                .on_submit(Message::SetRowDefault)
                .width(Length::Fixed(280.0)),
                button("Set row default")
                    .on_press_maybe((!is_added).then_some(Message::SetRowDefault)),
                button("Clear row default")
                    .on_press_maybe((!is_added).then_some(Message::ClearRowDefault)),
                text(
                    source_column
                        .and_then(|name| self.row_defaults.get(name))
                        .map(|value| format!(
                            "Saved: {}",
                            display(&json_from_edit(value), &self.page.types[column])
                        ))
                        .unwrap_or_else(|| "No explicit default".into())
                )
                .size(12),
            ]
            .spacing(8)
            .align_y(Alignment::Center)
        } else {
            row![text(
                "Select a source column to configure the typed default for future inserted rows."
            )]
        };
        let added_column_controls =
            row![
            text_input("New column name", &self.added_column_name)
                .on_input(Message::AddedColumnName)
                .width(Length::Fixed(220.0)),
            text_input(
                "Type: string, int64, uint64, float64, boolean, date, time, datetime, categorical",
                &self.added_column_type
            )
            .on_input(Message::AddedColumnType)
            .width(Length::Fixed(420.0)),
            checkbox("Allow nulls", self.added_column_nullable)
                .on_toggle(Message::AddedColumnNullable),
            text_input("Default (blank = null when nullable)", &self.added_column_default)
                .on_input(Message::AddedColumnDefault)
                .width(Length::Fixed(240.0)),
            button("Add typed column").on_press(Message::AddColumn),
            text("Defaults are type-checked, saved in the sidecar, and streamed to export.")
                .size(12),
        ]
            .spacing(8)
            .align_y(Alignment::Center);
        let export = row![
            text_input("New Parquet output path", &self.destination)
                .on_input(Message::Destination)
                .width(Length::Fill),
            button("Export edited copy")
                .on_press_maybe(self.export_job.is_none().then_some(Message::Export)),
            button("Cancel export")
                .on_press_maybe(self.export_job.as_ref().map(|_| Message::CancelExport)),
            text(
                self.export_job
                    .as_ref()
                    .and(self.export_progress)
                    .map_or_else(
                        || "".into(),
                        |(done, total)| {
                            if total == 0 {
                                "writing…".into()
                            } else {
                                format!(
                                    "{}%",
                                    done.saturating_mul(100).checked_div(total).unwrap_or(0)
                                )
                            }
                        }
                    )
            ),
        ]
        .spacing(8)
        .align_y(Alignment::Center);
        container(
            column![
                text("Data Studio — typed Parquet edit workspace").size(24),
                text(format!(
                    "{} · {} · edits are a bounded sidecar overlay; original file is read-only",
                    self.source.display(),
                    range
                )),
                controls,
                query_controls,
                scrollable(table).height(Length::Fill),
                editor,
                schema_editor,
                row_default_controls,
                added_column_controls,
                export,
                text(&self.status).wrapping(text::Wrapping::WordOrGlyph),
            ]
            .spacing(10)
            .padding(12),
        )
        .width(Length::Fill)
        .height(Length::Fill)
        .into()
    }
}

fn metadata_source_size(path: &Path) -> Result<u64, String> {
    fs::metadata(path)
        .map(|metadata| metadata.len())
        .map_err(|error| error.to_string())
}

pub fn run(source: PathBuf, destination: Option<PathBuf>) -> Result<(), String> {
    let mut editor = Editor::new(source)?;
    if let Some(destination) = destination {
        editor.destination = destination.to_string_lossy().into_owned();
    }
    let page_task = page_load_task(editor.source.clone(), 0, editor.active_query.clone());
    iced::application("Data Studio — Typed Editor", Editor::update, Editor::view)
        .run_with(move || (editor, page_task))
        .map_err(|error| error.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn overlay_validates_exact_integer_ranges_nulls_and_temporal_values() {
        assert_eq!(
            typed_value_from_input("18446744073709551615", "uint64", false),
            Ok(EditedValue::UInt64(u64::MAX))
        );
        assert!(typed_value_from_input("18446744073709551616", "uint64", false).is_err());
        assert!(typed_value_from_input("9223372036854775808", "int64", false).is_err());
        assert!(typed_value_from_input("NaN", "float64", true).is_err());
        assert!(typed_value_from_input("true ", "boolean", false).is_ok());
        assert!(typed_value_from_input("29", "date", false).is_err());
        assert!(typed_value_from_input("2024-02-29", "date", false).is_ok());
        assert!(typed_value_from_input("2023-02-29", "date", false).is_err());
        assert!(typed_value_from_input("23:59:59.123456789", "time", false).is_ok());
        assert!(typed_value_from_input("24:00:00", "time", false).is_err());
        assert!(typed_value_from_input("2024-02-29T12:00:00+14:00", "datetime", false).is_ok());
        assert!(typed_value_from_input("2024-02-29T12:00:00+14:01", "datetime", false).is_err());
        assert!(typed_value_from_input("2024-02-29T12:00:00-14:00", "datetime", false).is_ok());
        assert!(typed_value_from_input("2024-02-29T12:00:00-14:01", "datetime", false).is_err());
        assert!(typed_value_from_input("2024-02-29T12:00:00+15:00", "datetime", false).is_err());
        assert!(datetime_nanos("2024-02-29T12:00:00Z", true).is_ok());
        assert!(datetime_nanos("2024-02-29T12:00:00Z", false).is_err());
        assert!(typed_value_from_input("", "string", false).is_ok());
    }

    #[test]
    fn schema_rename_validation_preserves_source_names_and_rejects_collisions() {
        let headers = vec!["sample_id".to_owned(), "measure".to_owned()];
        let mut renames = BTreeMap::new();
        renames.insert("measure".into(), "response".into());
        assert_eq!(
            validate_column_renames(&headers, &renames).unwrap(),
            vec!["sample_id", "response"]
        );
        renames.insert("sample_id".into(), "response".into());
        assert!(validate_column_renames(&headers, &renames).is_err());
        renames.clear();
        renames.insert("missing".into(), "response".into());
        assert!(validate_column_renames(&headers, &renames).is_err());
        renames.clear();
        renames.insert("measure".into(), "  ".into());
        assert!(validate_column_renames(&headers, &renames).is_err());
    }

    #[test]
    fn schema_rename_history_round_trips_undo_redo_and_rejects_inconsistent_state() {
        let headers = vec!["measure".to_owned(), "label".to_owned()];
        let first = SchemaDelta {
            source_column: "measure".into(),
            before: None,
            after: Some("response".into()),
            before_removed: false,
            after_removed: false,
        };
        let second = SchemaDelta {
            source_column: "measure".into(),
            before: Some("response".into()),
            after: Some("outcome".into()),
            before_removed: false,
            after_removed: false,
        };
        let current = BTreeMap::from([("measure".into(), "outcome".into())]);
        assert!(validate_column_rename_history(
            &headers,
            &current,
            &BTreeSet::new(),
            &[first.clone(), second.clone()],
            &[]
        )
        .is_ok());
        let undone = BTreeMap::from([("measure".into(), "response".into())]);
        assert!(validate_column_rename_history(
            &headers,
            &undone,
            &BTreeSet::new(),
            std::slice::from_ref(&first),
            std::slice::from_ref(&second)
        )
        .is_ok());
        assert!(validate_column_rename_history(
            &headers,
            &BTreeMap::new(),
            &BTreeSet::new(),
            &[second],
            &[]
        )
        .is_err());
    }

    #[test]
    fn schema_column_exclusion_must_leave_one_column_and_reject_unknown_names() {
        let headers = vec!["left".to_owned(), "right".to_owned()];
        let all_removed = headers.iter().cloned().collect::<BTreeSet<_>>();
        assert!(validate_column_schema(&headers, &BTreeMap::new(), &all_removed).is_err());
        let one_removed = BTreeSet::from(["left".to_owned()]);
        assert_eq!(
            validate_column_schema(&headers, &BTreeMap::new(), &one_removed).unwrap(),
            headers
        );
        let unknown = BTreeSet::from(["missing".to_owned()]);
        assert!(validate_column_schema(&headers, &BTreeMap::new(), &unknown).is_err());
    }

    #[test]
    fn edit_overlay_uses_stable_row_and_column_identity_with_undo_redo() {
        let mut overlay = EditOverlay::default();
        let address = CellAddress {
            source_row: 42,
            column: "measure".into(),
        };
        overlay.set(address.clone(), EditedValue::Int64(7)).unwrap();
        overlay.set(address.clone(), EditedValue::Int64(8)).unwrap();
        assert_eq!(overlay.get(&address), Some(&EditedValue::Int64(8)));
        assert!(overlay.undo());
        assert_eq!(overlay.get(&address), Some(&EditedValue::Int64(7)));
        assert!(overlay.redo());
        assert_eq!(overlay.get(&address), Some(&EditedValue::Int64(8)));
        let restored = EditOverlay::restore(
            overlay.entries(),
            overlay.undo.clone(),
            overlay.redo.clone(),
        );
        assert_eq!(
            restored.unwrap().get(&address),
            Some(&EditedValue::Int64(8))
        );
    }

    #[test]
    fn native_page_parser_keeps_u64_exact_and_uses_source_ordinal() {
        let report = serde_json::json!({
            "workspace_version": 1, "total_rows": 1000, "row_offset": 300,
            "headers": ["id", "label"],
            "schema": [
                {"name":"id", "type":"uint64", "nullable":false},
                {"name":"label", "type":"string", "nullable":true}
            ],
            "rows": [[18446744073709551615u64, ""]]
        })
        .to_string();
        let page = Page::from_report(&report).unwrap();
        assert_eq!(page.offset, 300);
        assert_eq!(page.rows[0][0].as_u64(), Some(u64::MAX));
        assert_eq!(page.rows[0][1].as_str(), Some(""));
        let address = CellAddress {
            source_row: page.source_row_indices[0],
            column: "id".into(),
        };
        assert_eq!(address.source_row, 300);
    }

    #[test]
    fn filtered_sorted_view_maps_edits_to_original_source_rows() {
        let directory = tempfile::tempdir().unwrap();
        let csv = directory.path().join("source.csv");
        let source = directory.path().join("source.parquet");
        fs::write(&csv, "id,score\n10,1\n20,5\n30,3\n").unwrap();
        data_studio::handle(
            localwright_core::Request {
                operation: "stream-import-parquet".into(),
                input: csv,
                output: source.clone(),
                ..localwright_core::Request::default()
            },
            localwright_core::Job::new(),
        )
        .unwrap();
        let original = fs::read(&source).unwrap();
        let query = ViewQuery {
            filter_column: "score".into(),
            filter_comparison: "gte".into(),
            filter_value: "3".into(),
            sort_column: "score".into(),
            sort_descending: true,
            editor_overlay: None,
        };
        let mut editor = Editor::new(source.clone()).unwrap();
        let page = load_report(source.clone(), 0, &query).unwrap();
        assert_eq!(page.source_row_indices, vec![1, 2]);
        let _ = editor.update(Message::PageLoaded(Ok((Box::new(page), query.clone()))));
        let _ = editor.update(Message::Select(0, 0));
        let _ = editor.update(Message::Draft("21".into()));
        let _ = editor.update(Message::Apply);
        assert_eq!(
            editor.overlay.get(&CellAddress {
                source_row: 1,
                column: "id".into(),
            }),
            Some(&EditedValue::Int64(21))
        );
        assert_eq!(editor.page.rows[0][0].as_i64(), Some(21));
        let _ = editor.update(Message::Select(0, 0));
        let _ = editor.update(Message::RemoveRow);
        assert!(editor.removed_rows.contains(&1));
        assert!(!editor.removed_rows.contains(&0));
        let _ = editor.update(Message::UndoRow);
        assert!(!editor.removed_rows.contains(&1));

        editor.save_project().unwrap();
        let mut restored = Editor::new(source.clone()).unwrap();
        assert_eq!(restored.active_query.filter_column, "score");
        assert_eq!(restored.active_query.sort_column, "score");
        let restored_query = restored.active_query.clone();
        let restored_page = load_report(source.clone(), 0, &restored_query).unwrap();
        let _ = restored.update(Message::PageLoaded(Ok((
            Box::new(restored_page),
            restored_query,
        ))));
        assert_eq!(restored.page.source_row_indices, vec![1, 2]);
        assert_eq!(restored.page.rows[0][0].as_i64(), Some(21));

        let output = directory.path().join("edited.parquet");
        export_edited_copy(
            &source,
            &output,
            SourceFingerprint {
                size: editor.saved_source_size,
                modified_at_nanos: editor.saved_source_modified_nanos,
            },
            &editor.overlay,
            &localwright_core::Job::new(),
            |_, _| {},
        )
        .unwrap();
        assert_eq!(fs::read(&source).unwrap(), original);
        let export_query = ViewQuery::default();
        let exported = load_report(output, 0, &export_query).unwrap();
        assert_eq!(exported.rows[1][0].as_i64(), Some(21));
    }

    #[test]
    fn native_structural_rows_keep_identity_through_undo_save_and_export() {
        let directory = tempfile::tempdir().unwrap();
        let csv = directory.path().join("source.csv");
        let source = directory.path().join("source.parquet");
        fs::write(&csv, "id,label\n-1,alpha\n2,beta\n").unwrap();
        data_studio::handle(
            localwright_core::Request {
                operation: "stream-import-parquet".into(),
                input: csv,
                output: source.clone(),
                ..localwright_core::Request::default()
            },
            localwright_core::Job::new(),
        )
        .unwrap();
        let original = fs::read(&source).unwrap();
        let mut editor = Editor::new(source.clone()).unwrap();
        let page = load_report(source.clone(), 0, &ViewQuery::default()).unwrap();
        assert!(page.nullable.iter().all(|nullable| *nullable));
        let _ = editor.update(Message::PageLoaded(Ok((
            Box::new(page),
            ViewQuery::default(),
        ))));

        editor.source_nullable[0] = false;
        editor.source_nullable[1] = false;
        let _ = editor.update(Message::InsertRow);
        assert!(editor.inserted_rows.is_empty());
        assert!(editor
            .status
            .contains("Set a validated inserted-row default"));

        let _ = editor.update(Message::Select(0, 0));
        let _ = editor.update(Message::RowDefaultDraft("not-an-integer".into()));
        let _ = editor.update(Message::SetRowDefault);
        assert!(editor.status.contains("signed 64-bit integer range"));
        assert!(!editor.row_defaults.contains_key("id"));
        let _ = editor.update(Message::RowDefaultDraft("7".into()));
        let _ = editor.update(Message::SetRowDefault);
        assert_eq!(editor.row_defaults.get("id"), Some(&EditedValue::Int64(7)));
        let _ = editor.update(Message::Select(0, 1));
        let _ = editor.update(Message::RowDefaultDraft("inserted".into()));
        let _ = editor.update(Message::SetRowDefault);
        assert_eq!(
            editor.row_defaults.get("label"),
            Some(&EditedValue::Text("inserted".into()))
        );

        let _ = editor.update(Message::InsertRow);
        let inserted_id = *editor.inserted_rows.keys().next().unwrap();
        assert_ne!(inserted_id & INSERTED_ROW_ID, 0);
        assert_eq!(editor.page.source_row_indices.get(1), Some(&inserted_id));
        assert_eq!(editor.page.rows[1][0].as_i64(), Some(7));
        assert_eq!(editor.page.rows[1][1].as_str(), Some("inserted"));
        let _ = editor.update(Message::UndoRow);
        assert!(editor.removed_rows.contains(&inserted_id));
        let _ = editor.update(Message::RedoRow);
        assert!(!editor.removed_rows.contains(&inserted_id));
        let inserted_view_row = editor
            .page
            .source_row_indices
            .iter()
            .position(|row| *row == inserted_id)
            .unwrap();
        let _ = editor.update(Message::Select(inserted_view_row, 0));
        let _ = editor.update(Message::Draft("3".into()));
        let _ = editor.update(Message::Apply);
        assert_eq!(
            editor.overlay.get(&CellAddress {
                source_row: inserted_id,
                column: "id".into(),
            }),
            Some(&EditedValue::Int64(3))
        );

        let _ = editor.update(Message::Select(0, 0));
        let source_identity = editor.page.source_row_indices[0];
        let _ = editor.update(Message::RemoveRow);
        assert!(editor.removed_rows.contains(&source_identity));
        let _ = editor.update(Message::UndoRow);
        assert!(!editor.removed_rows.contains(&source_identity));
        let _ = editor.update(Message::RedoRow);
        assert!(editor.removed_rows.contains(&source_identity));
        let _ = editor.update(Message::UndoRow);

        editor.save_project().unwrap();
        let saved: Value =
            serde_json::from_slice(&fs::read(&editor.project_path).unwrap()).unwrap();
        assert_eq!(
            serde_json::from_value::<EditedValue>(saved["row_defaults"]["id"].clone()).unwrap(),
            EditedValue::Int64(7)
        );
        let mut legacy: Value = saved;
        legacy.as_object_mut().unwrap().remove("row_defaults");
        if let Some(rows) = legacy
            .get_mut("inserted_rows")
            .and_then(Value::as_array_mut)
        {
            for row in rows {
                row.as_object_mut().unwrap().remove("after_row");
            }
        }
        let legacy: EditorProject = serde_json::from_value(legacy).unwrap();
        assert!(legacy.row_defaults.is_empty());
        assert!(legacy
            .inserted_rows
            .iter()
            .all(|row| row.after_row.is_none()));
        let mut restored = Editor::new(source.clone()).unwrap();
        let restored_page = load_report(source.clone(), 0, &restored.active_query).unwrap();
        let _ = restored.update(Message::PageLoaded(Ok((
            Box::new(restored_page),
            restored.active_query.clone(),
        ))));
        assert_eq!(restored.page.source_row_indices.get(1), Some(&inserted_id));
        assert_eq!(restored.row_undo.len(), 1);
        assert_eq!(restored.row_redo.len(), 1);
        assert_eq!(restored.row_defaults, editor.row_defaults);
        assert_eq!(
            restored.overlay.get(&CellAddress {
                source_row: inserted_id,
                column: "id".into(),
            }),
            Some(&EditedValue::Int64(3))
        );
        let _ = restored.update(Message::RedoRow);
        assert!(restored.removed_rows.contains(&source_identity));

        let output = directory.path().join("edited.parquet");
        export_edited_copy_with_schema(
            EditedExport {
                source: &source,
                output: &output,
                fingerprint: SourceFingerprint {
                    size: restored.saved_source_size,
                    modified_at_nanos: restored.saved_source_modified_nanos,
                },
                overlay: &restored.overlay,
                column_renames: &restored.column_renames,
                removed_columns: &restored.removed_columns,
                column_type_overrides: &restored.column_type_overrides,
                inserted_rows: &restored.inserted_rows,
                inserted_after: &restored.inserted_after,
                removed_rows: &restored.removed_rows,
                added_columns: &restored.added_columns,
                active_added_columns: &restored.active_added_columns,
                job: &localwright_core::Job::new(),
            },
            |_, _| {},
        )
        .unwrap();
        assert_eq!(fs::read(&source).unwrap(), original);
        let exported = load_report(output, 0, &ViewQuery::default()).unwrap();
        assert_eq!(exported.total, 2);
        assert_eq!(exported.rows[0][0].as_i64(), Some(3));
        assert_eq!(exported.rows[0][1].as_str(), Some("inserted"));
        assert_eq!(exported.rows[1][0].as_i64(), Some(2));
        assert_eq!(exported.rows[1][1].as_str(), Some("beta"));
    }

    #[test]
    fn native_row_insertion_uses_selected_position_and_bounded_extended_capacity() {
        let directory = tempfile::tempdir().unwrap();
        let csv = directory.path().join("position-source.csv");
        let source = directory.path().join("position-source.parquet");
        let output = directory.path().join("position-output.parquet");
        fs::write(&csv, "id\n1\n2\n3\n").unwrap();
        data_studio::handle(
            localwright_core::Request {
                operation: "stream-import-parquet".into(),
                input: csv,
                output: source.clone(),
                ..localwright_core::Request::default()
            },
            localwright_core::Job::new(),
        )
        .unwrap();
        let original = fs::read(&source).unwrap();
        let mut editor = Editor::new(source.clone()).unwrap();
        let page = load_report(source.clone(), 0, &ViewQuery::default()).unwrap();
        let _ = editor.update(Message::PageLoaded(Ok((
            Box::new(page),
            ViewQuery::default(),
        ))));
        let _ = editor.update(Message::Select(0, 0));
        let _ = editor.update(Message::RowDefaultDraft("9".into()));
        let _ = editor.update(Message::SetRowDefault);

        // The old implementation stopped at 30 rows. The new row overlay is
        // bounded by total cells/serialized bytes instead, while preserving
        // every inserted row's logical location and stable identity.
        for _ in 0..31 {
            let _ = editor.update(Message::InsertRow);
            assert!(editor.status.starts_with("Inserted a typed row"));
        }
        assert_eq!(editor.inserted_rows.len(), 31);
        assert_eq!(editor.page.rows.len(), 34);
        assert_eq!(editor.page.rows[0][0].as_i64(), Some(1));
        assert_eq!(editor.page.rows[1][0].as_i64(), Some(9));
        assert_eq!(editor.page.rows[32][0].as_i64(), Some(2));
        assert_eq!(editor.page.rows[33][0].as_i64(), Some(3));
        let first_insert = *editor.inserted_rows.keys().next().unwrap();
        let second_insert = *editor.inserted_rows.keys().nth(1).unwrap();
        assert_eq!(editor.inserted_after.get(&first_insert), Some(&Some(0)));
        assert_eq!(
            editor.inserted_after.get(&second_insert),
            Some(&Some(first_insert))
        );

        let _ = editor.update(Message::UndoRow);
        assert!(editor
            .removed_rows
            .contains(editor.inserted_rows.keys().next_back().unwrap()));
        let _ = editor.update(Message::RedoRow);
        assert!(!editor
            .removed_rows
            .contains(editor.inserted_rows.keys().next_back().unwrap()));
        editor.save_project().unwrap();

        let mut restored = Editor::new(source.clone()).unwrap();
        let restored_page = load_report(source.clone(), 0, &ViewQuery::default()).unwrap();
        let _ = restored.update(Message::PageLoaded(Ok((
            Box::new(restored_page),
            ViewQuery::default(),
        ))));
        assert_eq!(restored.inserted_after, editor.inserted_after);
        assert_eq!(
            restored.page.source_row_indices,
            editor.page.source_row_indices
        );

        export_edited_copy_with_schema(
            EditedExport {
                source: &source,
                output: &output,
                fingerprint: SourceFingerprint {
                    size: restored.saved_source_size,
                    modified_at_nanos: restored.saved_source_modified_nanos,
                },
                overlay: &restored.overlay,
                column_renames: &restored.column_renames,
                removed_columns: &restored.removed_columns,
                column_type_overrides: &restored.column_type_overrides,
                inserted_rows: &restored.inserted_rows,
                inserted_after: &restored.inserted_after,
                removed_rows: &restored.removed_rows,
                added_columns: &restored.added_columns,
                active_added_columns: &restored.active_added_columns,
                job: &localwright_core::Job::new(),
            },
            |_, _| {},
        )
        .unwrap();
        assert_eq!(fs::read(&source).unwrap(), original);
        let first_export_page = load_report(output.clone(), 0, &ViewQuery::default()).unwrap();
        let second_export_page = load_report(output, PAGE_ROWS, &ViewQuery::default()).unwrap();
        assert_eq!(first_export_page.total, 34);
        assert_eq!(first_export_page.rows[0][0].as_i64(), Some(1));
        assert_eq!(first_export_page.rows[1][0].as_i64(), Some(9));
        assert_eq!(first_export_page.rows[29][0].as_i64(), Some(9));
        assert_eq!(second_export_page.rows[0][0].as_i64(), Some(9));
        assert_eq!(second_export_page.rows[1][0].as_i64(), Some(9));
        assert_eq!(second_export_page.rows[2][0].as_i64(), Some(2));
        assert_eq!(second_export_page.rows[3][0].as_i64(), Some(3));
        assert!(validate_inserted_row_budget(std::iter::once(
            vec![EditedValue::Null; MAX_INSERTED_ROW_CELLS + 1].as_slice()
        ))
        .is_err());
    }

    #[test]
    fn row_undo_redo_metadata_stays_within_aggregate_memory_bounds() {
        let mut undo = Vec::new();
        let mut redo = Vec::new();
        let mut retained_bytes = 0usize;
        for index in 0..MAX_ROW_HISTORY {
            let delta = RowDelta {
                id: INSERTED_ROW_ID | index as u64,
                before_removed: index % 2 == 0,
                after_removed: index % 2 != 0,
            };
            retained_bytes =
                push_bounded_row_history(&mut undo, &mut redo, retained_bytes, delta).unwrap();
        }
        let (entries, measured_bytes) = row_history_usage(&undo, &redo);
        assert_eq!(measured_bytes, retained_bytes);
        assert!(entries <= MAX_ROW_HISTORY);
        assert!(measured_bytes <= MAX_ROW_HISTORY_BYTES);
        // The byte cap is intentionally stricter than the entry cap for this
        // serialized history shape, demonstrating a real aggregate limit.
        assert!(entries < MAX_ROW_HISTORY);

        let redo_entry = undo.pop().unwrap();
        redo.push(redo_entry);
        let (entries_after_undo, bytes_after_undo) = row_history_usage(&undo, &redo);
        assert_eq!(entries_after_undo, entries);
        assert_eq!(bytes_after_undo, retained_bytes);
        retained_bytes = push_bounded_row_history(
            &mut undo,
            &mut redo,
            retained_bytes,
            RowDelta {
                id: INSERTED_ROW_ID | (MAX_ROW_HISTORY as u64 + 1),
                before_removed: false,
                after_removed: true,
            },
        )
        .unwrap();
        let (entries_after_new_action, bytes_after_new_action) = row_history_usage(&undo, &redo);
        assert_eq!(entries_after_new_action, undo.len());
        assert_eq!(bytes_after_new_action, retained_bytes);
        assert!(bytes_after_new_action <= MAX_ROW_HISTORY_BYTES);
        assert!(entries_after_new_action <= MAX_ROW_HISTORY);
    }

    #[test]
    fn native_added_typed_columns_persist_edit_undo_and_stream_to_parquet() {
        let directory = tempfile::tempdir().unwrap();
        let csv = directory.path().join("added-source.csv");
        let source = directory.path().join("added-source.parquet");
        let output = directory.path().join("added-output.parquet");
        fs::write(&csv, "id,label\n1,alpha\n2,beta\n").unwrap();
        data_studio::handle(
            localwright_core::Request {
                operation: "stream-import-parquet".into(),
                input: csv,
                output: source.clone(),
                ..localwright_core::Request::default()
            },
            localwright_core::Job::new(),
        )
        .unwrap();
        let original = fs::read(&source).unwrap();
        let mut editor = Editor::new(source.clone()).unwrap();
        let page = load_report(source.clone(), 0, &ViewQuery::default()).unwrap();
        let _ = editor.update(Message::PageLoaded(Ok((
            Box::new(page),
            ViewQuery::default(),
        ))));

        let _ = editor.update(Message::AddedColumnName("score".into()));
        let _ = editor.update(Message::AddedColumnType("unsupported".into()));
        let _ = editor.update(Message::AddColumn);
        assert!(editor.added_columns.is_empty());
        let _ = editor.update(Message::AddedColumnType("float64".into()));
        let _ = editor.update(Message::AddColumn);
        assert_eq!(
            editor.page.headers.last().map(String::as_str),
            Some("score")
        );
        assert!(editor.page.nullable.last().copied().unwrap());
        assert!(editor.page.rows.iter().all(|row| row[2].is_null()));
        let score = editor.added_columns.last().unwrap().clone();
        let _ = editor.update(Message::Select(0, 2));
        let _ = editor.update(Message::Draft("NaN".into()));
        let _ = editor.update(Message::Apply);
        assert!(editor.status.contains("NaN and infinity"));
        assert!(editor.overlay.values.is_empty());
        let _ = editor.update(Message::Draft("1.25".into()));
        let _ = editor.update(Message::Apply);
        assert_eq!(
            editor.overlay.get(&CellAddress {
                source_row: 0,
                column: score.key(),
            }),
            Some(&EditedValue::Float64("1.25".into()))
        );

        let _ = editor.update(Message::AddedColumnName("count_exact".into()));
        let _ = editor.update(Message::AddedColumnType("uint64".into()));
        let _ = editor.update(Message::AddColumn);
        let count = editor.added_columns.last().unwrap().clone();
        let _ = editor.update(Message::Select(1, 3));
        let _ = editor.update(Message::Draft(u64::MAX.to_string()));
        let _ = editor.update(Message::Apply);
        assert_eq!(editor.page.rows[1][3].as_u64(), Some(u64::MAX));

        let _ = editor.update(Message::UndoAddedColumn);
        assert!(!editor.active_added_columns.contains(&count.id));
        let _ = editor.update(Message::RedoAddedColumn);
        assert!(editor.active_added_columns.contains(&count.id));
        editor.draft_query.sort_column = "id".into();
        editor.draft_query.sort_descending = true;
        let _ = editor.update(Message::ApplyView);
        let sorted_query = editor.draft_query.clone();
        let sorted_page = load_report(source.clone(), 0, &sorted_query).unwrap();
        let _ = editor.update(Message::PageLoaded(Ok((
            Box::new(sorted_page),
            sorted_query,
        ))));
        assert_eq!(editor.page.rows[0][0].as_i64(), Some(2));
        assert_eq!(editor.page.source_row_indices[0], 1);
        assert_eq!(editor.page.rows[0][3].as_u64(), Some(u64::MAX));

        let _ = editor.update(Message::ClearView);
        let page = load_report(source.clone(), 0, &ViewQuery::default()).unwrap();
        let _ = editor.update(Message::PageLoaded(Ok((
            Box::new(page),
            ViewQuery::default(),
        ))));
        let _ = editor.update(Message::InsertRow);
        assert!(editor.page.rows[2][2].is_null());
        let _ = editor.update(Message::Select(2, 2));
        let _ = editor.update(Message::Draft("9.5".into()));
        let _ = editor.update(Message::Apply);
        editor.save_project().unwrap();

        let mut restored = Editor::new(source.clone()).unwrap();
        let query = restored.active_query.clone();
        let page = load_report(source.clone(), 0, &query).unwrap();
        let _ = restored.update(Message::PageLoaded(Ok((Box::new(page), query))));
        assert_eq!(
            restored.page.headers,
            vec!["id", "label", "score", "count_exact"]
                .into_iter()
                .map(str::to_owned)
                .collect::<Vec<_>>()
        );
        assert_eq!(restored.page.rows[0][0].as_i64(), Some(1));
        assert_eq!(restored.page.rows[0][2].as_str(), Some("1.25"));
        assert!(restored.page.rows[0][3].is_null());
        assert_eq!(restored.page.rows[1][0].as_i64(), Some(2));
        assert!(restored.page.rows[1][2].is_null());
        assert_eq!(restored.page.rows[1][3].as_u64(), Some(u64::MAX));
        assert_eq!(restored.page.rows[2][2].as_str(), Some("9.5"));
        assert!(validate_added_column_history(
            &restored.added_columns,
            &restored.active_added_columns,
            &restored.added_column_undo,
            &restored.added_column_redo,
        ));

        export_edited_copy_with_schema(
            EditedExport {
                source: &source,
                output: &output,
                fingerprint: SourceFingerprint {
                    size: restored.saved_source_size,
                    modified_at_nanos: restored.saved_source_modified_nanos,
                },
                overlay: &restored.overlay,
                column_renames: &restored.column_renames,
                removed_columns: &restored.removed_columns,
                column_type_overrides: &restored.column_type_overrides,
                inserted_rows: &restored.inserted_rows,
                inserted_after: &restored.inserted_after,
                removed_rows: &restored.removed_rows,
                added_columns: &restored.added_columns,
                active_added_columns: &restored.active_added_columns,
                job: &localwright_core::Job::new(),
            },
            |_, _| {},
        )
        .unwrap();
        assert_eq!(fs::read(&source).unwrap(), original);
        let exported = load_report(output.clone(), 0, &ViewQuery::default()).unwrap();
        assert_eq!(exported.total, 3);
        assert_eq!(exported.headers, ["id", "label", "score", "count_exact"]);
        assert_eq!(exported.types[2], "float64");
        assert_eq!(exported.types[3], "uint64");
        assert_eq!(exported.rows[0][2].as_f64(), Some(1.25));
        assert!(exported.rows[1][2].is_null());
        assert_eq!(exported.rows[1][3].as_u64(), Some(u64::MAX));
        assert_eq!(exported.rows[2][2].as_f64(), Some(9.5));
        assert!(export_edited_copy_with_schema(
            EditedExport {
                source: &source,
                output: &output,
                fingerprint: SourceFingerprint {
                    size: restored.saved_source_size,
                    modified_at_nanos: restored.saved_source_modified_nanos,
                },
                overlay: &restored.overlay,
                column_renames: &restored.column_renames,
                removed_columns: &restored.removed_columns,
                column_type_overrides: &restored.column_type_overrides,
                inserted_rows: &restored.inserted_rows,
                inserted_after: &restored.inserted_after,
                removed_rows: &restored.removed_rows,
                added_columns: &restored.added_columns,
                active_added_columns: &restored.active_added_columns,
                job: &localwright_core::Job::new(),
            },
            |_, _| {},
        )
        .is_err());
    }

    #[test]
    fn native_added_columns_validate_nullability_defaults_and_stream_them() {
        let directory = tempfile::tempdir().unwrap();
        let csv = directory.path().join("required-default-source.csv");
        let source = directory.path().join("required-default-source.parquet");
        let output = directory.path().join("required-default-output.parquet");
        fs::write(&csv, "id,label\n1,alpha\n2,beta\n").unwrap();
        data_studio::handle(
            localwright_core::Request {
                operation: "stream-import-parquet".into(),
                input: csv,
                output: source.clone(),
                ..localwright_core::Request::default()
            },
            localwright_core::Job::new(),
        )
        .unwrap();
        let original = fs::read(&source).unwrap();
        let mut editor = Editor::new(source.clone()).unwrap();
        let page = load_report(source.clone(), 0, &ViewQuery::default()).unwrap();
        let _ = editor.update(Message::PageLoaded(Ok((
            Box::new(page),
            ViewQuery::default(),
        ))));

        let _ = editor.update(Message::AddedColumnName("missing_default".into()));
        let _ = editor.update(Message::AddedColumnType("uint64".into()));
        let _ = editor.update(Message::AddedColumnNullable(false));
        let _ = editor.update(Message::AddColumn);
        assert!(editor.status.contains("unsigned"));
        assert!(editor.added_columns.is_empty());

        let _ = editor.update(Message::AddedColumnName("exact_count".into()));
        let _ = editor.update(Message::AddedColumnDefault(u64::MAX.to_string()));
        let _ = editor.update(Message::AddColumn);
        assert!(editor.status.contains("required"), "{}", editor.status);
        assert!(!editor.page.nullable[2]);
        assert_eq!(editor.page.rows[0][2].as_u64(), Some(u64::MAX));
        assert_eq!(editor.page.rows[1][2].as_u64(), Some(u64::MAX));

        let required = editor.added_columns.last().unwrap().clone();
        let _ = editor.update(Message::Select(0, 2));
        let _ = editor.update(Message::SetNull);
        assert!(editor.status.contains("not nullable"));
        assert!(editor.overlay.values.is_empty());
        let _ = editor.update(Message::Draft("-1".into()));
        let _ = editor.update(Message::Apply);
        assert!(editor.status.contains("unsigned"));
        assert!(editor.overlay.values.is_empty());

        let _ = editor.update(Message::AddedColumnName("tag".into()));
        let _ = editor.update(Message::AddedColumnType("string".into()));
        let _ = editor.update(Message::AddedColumnNullable(true));
        let _ = editor.update(Message::AddedColumnDefault("baseline".into()));
        let _ = editor.update(Message::AddColumn);
        let tag = editor.added_columns.last().unwrap().clone();
        assert!(editor.page.nullable[3]);
        assert_eq!(editor.page.rows[0][3].as_str(), Some("baseline"));
        assert_eq!(editor.page.rows[1][3].as_str(), Some("baseline"));

        let _ = editor.update(Message::Select(1, 3));
        let _ = editor.update(Message::Draft(String::new()));
        let _ = editor.update(Message::Apply);
        assert_eq!(editor.page.rows[1][3], Value::String(String::new()));
        assert_eq!(
            editor.overlay.get(&CellAddress {
                source_row: 1,
                column: tag.key(),
            }),
            Some(&EditedValue::Text(String::new()))
        );

        let _ = editor.update(Message::InsertRow);
        assert_eq!(editor.page.rows.len(), 3);
        assert_eq!(editor.page.rows[2][2].as_u64(), Some(u64::MAX));
        assert_eq!(editor.page.rows[2][3].as_str(), Some("baseline"));

        editor.save_project().unwrap();
        let mut restored = Editor::new(source.clone()).unwrap();
        let query = restored.active_query.clone();
        let page = load_report(source.clone(), 0, &query).unwrap();
        let _ = restored.update(Message::PageLoaded(Ok((Box::new(page), query))));
        assert!(!restored.added_columns[0].nullable);
        assert_eq!(
            restored.added_columns[0].default_value,
            EditedValue::UInt64(u64::MAX)
        );
        assert_eq!(
            restored.added_columns[1].default_value,
            EditedValue::Text("baseline".into())
        );
        assert_eq!(restored.page.rows[0][2].as_u64(), Some(u64::MAX));
        assert_eq!(restored.page.rows[0][3].as_str(), Some("baseline"));
        assert_eq!(restored.page.rows[1][3].as_str(), Some(""));
        assert_eq!(restored.page.rows[2][2].as_u64(), Some(u64::MAX));
        assert_eq!(restored.page.rows[2][3].as_str(), Some("baseline"));

        // Older v1 sidecars had only nullable, null-default added columns.
        let mut legacy_project: Value =
            serde_json::from_slice(&fs::read(&restored.project_path).unwrap()).unwrap();
        for column in legacy_project["added_columns"].as_array_mut().unwrap() {
            column.as_object_mut().unwrap().remove("nullable");
            column.as_object_mut().unwrap().remove("default_value");
        }
        let legacy: EditorProject = serde_json::from_value(legacy_project).unwrap();
        assert!(legacy.added_columns.iter().all(|column| column.nullable));
        assert!(legacy
            .added_columns
            .iter()
            .all(|column| column.default_value == EditedValue::Null));

        let batch = ParquetRecordBatchReaderBuilder::try_new(fs::File::open(&source).unwrap())
            .unwrap()
            .with_batch_size(32)
            .build()
            .unwrap()
            .next()
            .unwrap()
            .unwrap();
        assert_eq!(fs::read(&source).unwrap(), original);
        export_edited_copy_with_schema(
            EditedExport {
                source: &source,
                output: &output,
                fingerprint: SourceFingerprint {
                    size: restored.saved_source_size,
                    modified_at_nanos: restored.saved_source_modified_nanos,
                },
                overlay: &restored.overlay,
                column_renames: &restored.column_renames,
                removed_columns: &restored.removed_columns,
                column_type_overrides: &restored.column_type_overrides,
                inserted_rows: &restored.inserted_rows,
                inserted_after: &restored.inserted_after,
                removed_rows: &restored.removed_rows,
                added_columns: &restored.added_columns,
                active_added_columns: &restored.active_added_columns,
                job: &localwright_core::Job::new(),
            },
            |_, _| {},
        )
        .unwrap();
        let exported = ParquetRecordBatchReaderBuilder::try_new(fs::File::open(&output).unwrap())
            .unwrap()
            .with_batch_size(32)
            .build()
            .unwrap()
            .next()
            .unwrap()
            .unwrap();
        assert!(!exported.schema().field(2).is_nullable());
        assert_eq!(
            exported
                .column(2)
                .as_any()
                .downcast_ref::<UInt64Array>()
                .unwrap()
                .value(0),
            u64::MAX
        );
        assert_eq!(
            exported
                .column(2)
                .as_any()
                .downcast_ref::<UInt64Array>()
                .unwrap()
                .value(1),
            u64::MAX
        );
        let tags = exported
            .column(3)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(tags.value(0), "baseline");
        assert_eq!(tags.value(1), "");
        assert!(exported.schema().field(3).is_nullable());
        assert_eq!(exported.num_rows(), 3);
        assert_eq!(
            exported
                .column(2)
                .as_any()
                .downcast_ref::<UInt64Array>()
                .unwrap()
                .value(2),
            u64::MAX
        );
        assert_eq!(fs::read(&source).unwrap(), original);
        assert_eq!(batch.num_rows(), 2);
        let before_no_overwrite = fs::read(&output).unwrap();
        assert!(export_edited_copy_with_schema(
            EditedExport {
                source: &source,
                output: &output,
                fingerprint: SourceFingerprint {
                    size: restored.saved_source_size,
                    modified_at_nanos: restored.saved_source_modified_nanos,
                },
                overlay: &restored.overlay,
                column_renames: &restored.column_renames,
                removed_columns: &restored.removed_columns,
                column_type_overrides: &restored.column_type_overrides,
                inserted_rows: &restored.inserted_rows,
                inserted_after: &restored.inserted_after,
                removed_rows: &restored.removed_rows,
                added_columns: &restored.added_columns,
                active_added_columns: &restored.active_added_columns,
                job: &localwright_core::Job::new(),
            },
            |_, _| {},
        )
        .is_err());
        assert_eq!(fs::read(&output).unwrap(), before_no_overwrite);
        assert!(matches!(required.default_value, EditedValue::UInt64(value) if value == u64::MAX));
    }

    #[test]
    fn native_filtered_view_includes_pending_insertions_and_added_column_edits() {
        let directory = tempfile::tempdir().unwrap();
        let csv = directory.path().join("query-overlay-source.csv");
        let source = directory.path().join("query-overlay-source.parquet");
        fs::write(&csv, "id,score\n1,10\n2,20\n").unwrap();
        data_studio::handle(
            localwright_core::Request {
                operation: "stream-import-parquet".into(),
                input: csv,
                output: source.clone(),
                ..localwright_core::Request::default()
            },
            localwright_core::Job::new(),
        )
        .unwrap();

        let mut editor = Editor::new(source.clone()).unwrap();
        let page = load_report(source.clone(), 0, &ViewQuery::default()).unwrap();
        let _ = editor.update(Message::PageLoaded(Ok((
            Box::new(page),
            ViewQuery::default(),
        ))));
        let _ = editor.update(Message::AddedColumnName("tag".into()));
        let _ = editor.update(Message::AddedColumnType("string".into()));
        let _ = editor.update(Message::AddedColumnDefault("no".into()));
        let _ = editor.update(Message::AddColumn);

        let _ = editor.update(Message::Select(0, 1));
        let _ = editor.update(Message::Draft("40".into()));
        let _ = editor.update(Message::Apply);
        let _ = editor.update(Message::Select(0, 0));
        let _ = editor.update(Message::InsertRow);
        let inserted_id = *editor.inserted_rows.keys().next().unwrap();
        let inserted_page_row = editor
            .page
            .source_row_indices
            .iter()
            .position(|identity| *identity == inserted_id)
            .unwrap();
        let _ = editor.update(Message::Select(inserted_page_row, 2));
        let _ = editor.update(Message::Draft("yes".into()));
        let _ = editor.update(Message::Apply);
        let _ = editor.update(Message::Select(0, 2));
        let _ = editor.update(Message::Draft("yes".into()));
        let _ = editor.update(Message::Apply);

        let _ = editor.update(Message::FilterColumn("tag".into()));
        let _ = editor.update(Message::FilterComparison("eq".into()));
        let _ = editor.update(Message::FilterValue("yes".into()));
        let _ = editor.update(Message::SortColumn("score".into()));
        let _ = editor.update(Message::ToggleSortDirection);
        let query = editor.query_with_editor_overlay(editor.draft_query.clone());
        let filtered = load_report(source, 0, &query).unwrap();
        assert!(filtered.editor_overlay_applied);
        assert_eq!(filtered.headers, vec!["id", "score"]);
        assert_eq!(filtered.source_row_indices.len(), 2);
        assert!(filtered.source_row_indices.contains(&0));
        assert!(filtered.source_row_indices.contains(&inserted_id));
        assert_eq!(filtered.rows[0][1].as_i64(), Some(40));

        let _ = editor.update(Message::PageLoaded(Ok((Box::new(filtered), query))));
        assert_eq!(editor.page.headers, vec!["id", "score", "tag"]);
        assert_eq!(editor.page.total, 2);
        assert!(editor.page.rows.iter().all(|row| row[2] == "yes"));
        assert_eq!(editor.page.source_row_indices.len(), 2);
        assert!(editor.page.source_row_indices.contains(&inserted_id));
    }

    #[test]
    fn native_edit_apply_undo_redo_persist_and_export_preserve_source() {
        let directory = tempfile::tempdir().unwrap();
        let csv = directory.path().join("input.csv");
        let source = directory.path().join("input.parquet");
        let output = directory.path().join("edited.parquet");
        fs::write(
            &csv,
            "id,rate,label,void,date,time,stamp\n18446744073709551615,1.25,alpha,,2024-02-29,12:34:56.123456789,2024-02-29T12:34:56.123456789\n2,2.5,beta,,2024-03-01,00:00:00,2024-03-01T00:00:00\n3,3.75,gamma,,2024-03-02,23:59:59.999999999,2024-03-02T23:59:59.999999999\n",
        )
        .unwrap();
        data_studio::handle(
            localwright_core::Request {
                operation: "stream-import-parquet".into(),
                input: csv,
                output: source.clone(),
                parameter: r#"{"overrides":{"id":"uint64","rate":"float64","label":"categorical","void":"null","date":"date","time":"time","stamp":"datetime"}}"#.into(),
                ..localwright_core::Request::default()
            },
            localwright_core::Job::new(),
        ).unwrap();
        let original = fs::read(&source).unwrap();
        let mut editor = Editor::new(source.clone()).unwrap();
        let initial_query = ViewQuery::default();
        let initial_page = load_report(source.clone(), 0, &initial_query).unwrap();
        let _ = editor.update(Message::PageLoaded(Ok((
            Box::new(initial_page),
            initial_query,
        ))));

        // Exercise the same selection messages emitted by the native cell
        // buttons, including a multi-row/multi-column selection rectangle.
        let _ = editor.update(Message::Select(0, 0));
        let _ = editor.update(Message::ToggleRangeSelection);
        let _ = editor.update(Message::Select(1, 2));
        assert_eq!(editor.selection_anchor, Some((0, 0)));
        assert_eq!(editor.selected, Some((1, 2)));
        assert_eq!(
            encode_selection(
                &editor.page,
                editor.selection_anchor.unwrap(),
                editor.selected.unwrap()
            )
            .unwrap()
            .lines()
            .count(),
            2
        );
        let _ = editor.update(Message::ToggleRangeSelection);
        assert!(!editor.extend_selection);

        // Use the same messages as the native widgets: select, edit, validate, apply.
        let _ = editor.update(Message::Select(0, 0));
        let _ = editor.update(Message::Draft("1".into()));
        let _ = editor.update(Message::Apply);
        assert_eq!(editor.page.rows[0][0].as_u64(), Some(1));
        assert_eq!(
            editor.overlay.get(&CellAddress {
                source_row: 0,
                column: "id".into()
            }),
            Some(&EditedValue::UInt64(1))
        );

        let _ = editor.update(Message::Select(0, 1));
        let _ = editor.update(Message::Draft("NaN".into()));
        let _ = editor.update(Message::Apply);
        assert!(editor.status.contains("NaN and infinity"));
        assert_eq!(editor.page.rows[0][1].as_f64(), Some(1.25));

        let _ = editor.update(Message::Undo);
        assert_eq!(editor.page.rows[0][0].as_u64(), Some(u64::MAX));
        let _ = editor.update(Message::Redo);
        assert_eq!(editor.page.rows[0][0].as_u64(), Some(1));

        let _ = editor.update(Message::Select(0, 2));
        let _ = editor.update(Message::Draft(String::new()));
        let _ = editor.update(Message::Apply);
        assert_eq!(editor.page.rows[0][2].as_str(), Some(""));

        let _ = editor.update(Message::Select(1, 2));
        let _ = editor.update(Message::SetNull);
        assert!(editor.page.rows[1][2].is_null());
        let _ = editor.update(Message::Select(0, 2));
        let _ = editor.update(Message::RenameDraft("category_label".into()));
        let _ = editor.update(Message::RenameColumn);
        assert_eq!(
            editor.column_renames.get("label").map(String::as_str),
            Some("category_label")
        );
        assert_eq!(editor.column_rename_undo.len(), 1);
        let _ = editor.update(Message::UndoRename);
        assert!(!editor.column_renames.contains_key("label"));
        let _ = editor.update(Message::RedoRename);
        assert_eq!(
            editor.column_renames.get("label").map(String::as_str),
            Some("category_label")
        );
        let _ = editor.update(Message::Select(0, 3));
        let _ = editor.update(Message::ToggleColumnRemoved);
        assert!(editor.removed_columns.contains("void"));
        let _ = editor.update(Message::UndoRename);
        assert!(!editor.removed_columns.contains("void"));
        let _ = editor.update(Message::RedoRename);
        assert!(editor.removed_columns.contains("void"));
        let _ = editor.update(Message::Select(0, 2));
        let _ = editor.update(Message::TypeDraft("string".into()));
        let _ = editor.update(Message::ConvertColumn);
        assert_eq!(
            editor
                .column_type_overrides
                .get("label")
                .map(String::as_str),
            Some("string")
        );
        assert!(editor.status.contains("safely validated during export"));
        let _ = editor.update(Message::UndoType);
        assert!(!editor.column_type_overrides.contains_key("label"));
        let _ = editor.update(Message::RedoType);
        assert_eq!(editor.type_undo.len(), 1);
        editor.save_project().unwrap();
        let mut restored = Editor::new(source.clone()).unwrap();
        let restored_query = restored.active_query.clone();
        let restored_page = load_report(source.clone(), 0, &restored_query).unwrap();
        let _ = restored.update(Message::PageLoaded(Ok((
            Box::new(restored_page),
            restored_query,
        ))));
        assert_eq!(restored.page.rows[0][0].as_u64(), Some(1));
        assert_eq!(restored.page.rows[0][2].as_str(), Some(""));
        assert_eq!(
            restored.column_renames.get("label").map(String::as_str),
            Some("category_label")
        );
        assert!(restored.removed_columns.contains("void"));
        assert_eq!(
            restored
                .column_type_overrides
                .get("label")
                .map(String::as_str),
            Some("string")
        );
        assert_eq!(restored.type_undo.len(), 1);
        let _ = restored.update(Message::UndoType);
        assert!(!restored.column_type_overrides.contains_key("label"));
        let _ = restored.update(Message::RedoType);
        assert_eq!(
            restored
                .column_type_overrides
                .get("label")
                .map(String::as_str),
            Some("string")
        );
        assert_eq!(restored.column_rename_undo.len(), 2);
        let _ = restored.update(Message::UndoRename);
        assert!(!restored.removed_columns.contains("void"));
        assert!(restored.column_renames.contains_key("label"));
        let _ = restored.update(Message::UndoRename);
        assert!(!restored.column_renames.contains_key("label"));
        let _ = restored.update(Message::RedoRename);
        assert_eq!(
            restored.column_renames.get("label").map(String::as_str),
            Some("category_label")
        );
        let _ = restored.update(Message::RedoRename);
        assert!(restored.removed_columns.contains("void"));
        assert!(restored.page.rows[1][2].is_null());

        export_edited_copy_with_schema(
            EditedExport {
                source: &source,
                output: &output,
                fingerprint: SourceFingerprint {
                    size: editor.saved_source_size,
                    modified_at_nanos: editor.saved_source_modified_nanos,
                },
                overlay: &editor.overlay,
                column_renames: &editor.column_renames,
                removed_columns: &editor.removed_columns,
                column_type_overrides: &editor.column_type_overrides,
                inserted_rows: &editor.inserted_rows,
                inserted_after: &editor.inserted_after,
                removed_rows: &editor.removed_rows,
                added_columns: &editor.added_columns,
                active_added_columns: &editor.active_added_columns,
                job: &localwright_core::Job::new(),
            },
            |_, _| {},
        )
        .unwrap();
        assert_eq!(fs::read(&source).unwrap(), original);
        let export_query = ViewQuery::default();
        let exported = load_report(output.clone(), 0, &export_query).unwrap();
        assert_eq!(exported.rows[0][0].as_u64(), Some(1));
        assert_eq!(exported.rows[0][2].as_str(), Some(""));
        assert_eq!(exported.rows[1][2], Value::Null);
        assert!(!exported.headers.contains(&"void".to_owned()));
        assert_eq!(exported.types[2], "categorical");
        assert_eq!(exported.rows[0][3].as_str(), Some("2024-02-29"));
        assert_eq!(exported.rows[0][4].as_str(), Some("12:34:56.123456789"));
        assert_eq!(
            exported.rows[0][5].as_str(),
            Some("2024-02-29T12:34:56.123456789")
        );
        let source_schema =
            ParquetRecordBatchReaderBuilder::try_new(fs::File::open(&source).unwrap())
                .unwrap()
                .schema()
                .clone();
        let output_schema =
            ParquetRecordBatchReaderBuilder::try_new(fs::File::open(&output).unwrap())
                .unwrap()
                .schema()
                .clone();
        assert_eq!(output_schema.field(0), source_schema.field(0));
        assert_eq!(output_schema.field(1), source_schema.field(1));
        assert_eq!(output_schema.field(2).name(), "category_label");
        assert_eq!(output_schema.field(2).data_type(), &DataType::Utf8);
        assert_eq!(
            output_schema.field(2).metadata(),
            source_schema.field(2).metadata()
        );
        assert_eq!(output_schema.field(3), source_schema.field(4));
        assert_eq!(output_schema.field(4), source_schema.field(5));
        assert_eq!(output_schema.field(5), source_schema.field(6));
        assert_eq!(output_schema.metadata(), source_schema.metadata());
        assert_eq!(output_schema.field(3).data_type(), &DataType::Date32);
        assert_eq!(
            output_schema.field(4).data_type(),
            &DataType::Time64(TimeUnit::Nanosecond)
        );
        assert_eq!(
            output_schema.field(5).data_type(),
            &DataType::Timestamp(TimeUnit::Nanosecond, None)
        );
        let invalid_conversion_output = directory.path().join("invalid-conversion.parquet");
        let mut invalid_conversion = BTreeMap::new();
        invalid_conversion.insert("label".into(), "int64".into());
        assert!(export_edited_copy_with_schema(
            EditedExport {
                source: &source,
                output: &invalid_conversion_output,
                fingerprint: SourceFingerprint {
                    size: editor.saved_source_size,
                    modified_at_nanos: editor.saved_source_modified_nanos,
                },
                overlay: &editor.overlay,
                column_renames: &editor.column_renames,
                removed_columns: &editor.removed_columns,
                column_type_overrides: &invalid_conversion,
                inserted_rows: &BTreeMap::new(),
                inserted_after: &BTreeMap::new(),
                removed_rows: &BTreeSet::new(),
                added_columns: &[],
                active_added_columns: &BTreeSet::new(),
                job: &localwright_core::Job::new(),
            },
            |_, _| {},
        )
        .is_err());
        assert!(!invalid_conversion_output.exists());
        let mut invalid_null_overlay = EditOverlay::default();
        invalid_null_overlay
            .set(
                CellAddress {
                    source_row: 0,
                    column: "void".into(),
                },
                EditedValue::Text("not null".into()),
            )
            .unwrap();
        let invalid_null_output = directory.path().join("invalid-null.parquet");
        assert!(export_edited_copy(
            &source,
            &invalid_null_output,
            SourceFingerprint {
                size: editor.saved_source_size,
                modified_at_nanos: editor.saved_source_modified_nanos,
            },
            &invalid_null_overlay,
            &localwright_core::Job::new(),
            |_, _| {},
        )
        .is_err());
        assert!(!invalid_null_output.exists());
        assert!(export_edited_copy(
            &source,
            &output,
            SourceFingerprint {
                size: editor.saved_source_size,
                modified_at_nanos: editor.saved_source_modified_nanos,
            },
            &editor.overlay,
            &localwright_core::Job::new(),
            |_, _| {},
        )
        .is_err());

        let cancelled_output = directory.path().join("cancelled.parquet");
        let cancelled = localwright_core::Job::new();
        cancelled.cancel();
        assert!(export_edited_copy(
            &source,
            &cancelled_output,
            SourceFingerprint {
                size: editor.saved_source_size,
                modified_at_nanos: editor.saved_source_modified_nanos,
            },
            &editor.overlay,
            &cancelled,
            |_, _| {},
        )
        .is_err());
        assert!(!cancelled_output.exists());

        use std::io::Write as _;
        fs::OpenOptions::new()
            .append(true)
            .open(&source)
            .unwrap()
            .write_all(b"changed")
            .unwrap();
        let changed_output = directory.path().join("changed.parquet");
        assert!(export_edited_copy(
            &source,
            &changed_output,
            SourceFingerprint {
                size: editor.saved_source_size,
                modified_at_nanos: editor.saved_source_modified_nanos,
            },
            &editor.overlay,
            &localwright_core::Job::new(),
            |_, _| {},
        )
        .is_err());
        assert!(!changed_output.exists());
    }

    #[test]
    fn typed_clipboard_round_trips_nulls_full_range_integers_and_escaped_text() {
        let page = Page {
            offset: 0,
            total: 2,
            query_total: 2,
            source_total: 2,
            source_row_indices: vec![4, 9],
            editor_overlay_applied: false,
            headers: vec!["wide".into(), "signed".into(), "label".into()],
            column_keys: vec!["wide".into(), "signed".into(), "label".into()],
            types: vec!["uint64".into(), "int64".into(), "string".into()],
            nullable: vec![false, true, true],
            rows: vec![
                vec![
                    serde_json::json!(u64::MAX),
                    serde_json::json!(i64::MIN),
                    Value::String("\\N".into()),
                ],
                vec![
                    serde_json::json!(0),
                    Value::Null,
                    Value::String(String::new()),
                ],
            ],
        };
        let clipboard = encode_selection(&page, (0, 0), (1, 2)).unwrap();
        let parsed = parse_clipboard_table(&clipboard).unwrap();
        let mut target = page.clone();
        target.rows = vec![
            vec![Value::Null, Value::Null, Value::Null],
            vec![Value::Null, Value::Null, Value::Null],
        ];
        let mut overlay = EditOverlay::default();
        assert_eq!(
            apply_clipboard_table(&mut target, &mut overlay, (0, 0), &parsed).unwrap(),
            6
        );
        assert_eq!(target.rows, page.rows);
        assert_eq!(target.source_row_indices, page.source_row_indices);
        assert_eq!(overlay.values.len(), 6);
        assert!(clipboard.contains("\\\\N"));
        assert!(clipboard.contains("\\N"));
    }

    #[test]
    fn typed_clipboard_paste_rejects_invalid_rectangle_atomically() {
        let mut page = Page {
            offset: 0,
            total: 1,
            query_total: 1,
            source_total: 1,
            source_row_indices: vec![11],
            editor_overlay_applied: false,
            headers: vec!["count".into(), "id".into()],
            column_keys: vec!["count".into(), "id".into()],
            types: vec!["int64".into(), "uint64".into()],
            nullable: vec![false, false],
            rows: vec![vec![serde_json::json!(3), serde_json::json!(4)]],
        };
        let original_rows = page.rows.clone();
        let mut overlay = EditOverlay::default();
        let input = vec![vec!["5".into(), "18446744073709551616".into()]];
        assert!(apply_clipboard_table(&mut page, &mut overlay, (0, 0), &input).is_err());
        assert!(overlay.values.is_empty());
        assert_eq!(page.rows, original_rows);
        assert!(parse_clipboard_table("a\tb\n1\n").is_err());
    }
}
