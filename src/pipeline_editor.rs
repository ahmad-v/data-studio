//! Native editor for the bounded, disk-backed typed query pipeline.
//!
//! The project records an ordered list of user stages. Execution compiles those
//! stages to Data Studio's existing streaming query contract (projection,
//! filtering, then expressions); it never materializes the complete table in
//! the editor process.

use futures::channel::oneshot;
use iced::{
    widget::{button, column, container, row, scrollable, text, text_input},
    Alignment, Element, Length, Subscription, Task,
};
use localwright_core::{read_bounded, Job, Request};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::path::{Path, PathBuf};

const PROJECT_VERSION: u32 = 1;
const MAX_PROJECT_BYTES: usize = 1024 * 1024;
const MAX_STAGES: usize = 128;
const MAX_QUERY_PARAMETER_BYTES: usize = 16 * 1024;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct PipelineProject {
    schema_version: u32,
    input: String,
    output: String,
    stages: Vec<PipelineStage>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct PipelineStage {
    kind: StageKind,
    /// A single-line JSON object is used so the project remains inspectable and
    /// can preserve the complete streaming API parameter vocabulary.
    parameters: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum StageKind {
    Join,
    Select,
    Filter,
    Arithmetic,
    StringExpression,
    GroupAggregate,
}

impl StageKind {
    fn label(self) -> &'static str {
        match self {
            Self::Join => "Disk-backed join",
            Self::Select => "Select columns",
            Self::Filter => "Filter rows",
            Self::Arithmetic => "Derive numeric column",
            Self::StringExpression => "Derive text column",
            Self::GroupAggregate => "Group and aggregate",
        }
    }

    fn default_parameters(self) -> &'static str {
        match self {
            Self::Join => {
                r#"{"right_path":"lookup.parquet","left_keys":["id"],"right_keys":["id"],"kind":"inner","memory_budget_bytes":67108864,"temporary_storage_budget_bytes":1073741824,"output_row_limit":1000000}"#
            }
            Self::Select => r#"{"columns":["value"]}"#,
            Self::Filter => r#"{"column":"value","comparison":"gte","value":"0"}"#,
            Self::Arithmetic => r#"{"name":"adjusted","op":"add","left":"value","right":1}"#,
            Self::StringExpression => {
                r#"{"name":"clean","expression":{"op":"trim","value":{"op":"column","name":"label"}}}"#
            }
            Self::GroupAggregate => {
                r#"{"group_by":["category"],"aggregations":[{"name":"row_count","column":"category","function":"count"}]}"#
            }
        }
    }
}

impl PipelineProject {
    fn add_stage(&mut self, kind: StageKind) -> Result<(), String> {
        if self.stages.len() >= MAX_STAGES {
            return Err(format!("pipeline is limited to {MAX_STAGES} stages"));
        }
        self.stages.push(PipelineStage {
            kind,
            parameters: kind.default_parameters().into(),
        });
        Ok(())
    }

    fn remove_stage(&mut self, index: usize) -> Result<(), String> {
        if index >= self.stages.len() {
            return Err("stage index is outside the pipeline".into());
        }
        self.stages.remove(index);
        Ok(())
    }

    fn move_stage(&mut self, index: usize, delta: isize) -> Result<(), String> {
        let target = index
            .checked_add_signed(delta)
            .ok_or("stage cannot move farther")?;
        if index >= self.stages.len() || target >= self.stages.len() {
            return Err("stage cannot move farther".into());
        }
        self.stages.swap(index, target);
        Ok(())
    }

    fn compile(&self) -> Result<CompiledQuery, String> {
        if self.schema_version != PROJECT_VERSION {
            return Err(format!(
                "unsupported streaming project version {}",
                self.schema_version
            ));
        }
        if self.stages.is_empty() || self.stages.len() > MAX_STAGES {
            return Err(format!("a pipeline must contain 1–{MAX_STAGES} stages"));
        }
        if self.input.trim().is_empty() || self.output.trim().is_empty() {
            return Err("input and output paths are required".into());
        }
        let mut compiled = CompiledQuery::default();
        for (index, stage) in self.stages.iter().enumerate() {
            compiled.add(stage, index)?;
        }
        if compiled.select_stages > 1 {
            return Err("a pipeline currently accepts one Select columns stage".into());
        }
        if compiled.expressions.len() + compiled.string_expressions.len() > 32 {
            return Err("streaming queries support at most 32 total derived columns".into());
        }
        if compiled.columns.is_empty() && compiled.group_by.is_empty() {
            return Err("add a Select columns stage with at least one output column".into());
        }
        let parameter = query_json(&compiled)?;
        if parameter.len() > MAX_QUERY_PARAMETER_BYTES {
            return Err(format!(
                "compiled query parameters exceed the {} KiB streaming limit",
                MAX_QUERY_PARAMETER_BYTES / 1024
            ));
        }
        Ok(compiled)
    }

    fn validate(&self) -> Result<(), String> {
        self.compile().map(|_| ())
    }

    fn operation_parameter(&self, project_path: &str) -> Result<(String, String), String> {
        let compiled = self.compile()?;
        let query = serde_json::from_str::<Value>(&query_json(&compiled)?)
            .map_err(|error| error.to_string())?;
        if let Some(join) = compiled.join {
            let mut join = join;
            let right_path = join
                .get("right_path")
                .and_then(Value::as_str)
                .ok_or("join right_path must be text")?
                .to_owned();
            join["right_path"] = Value::String(
                resolve_path(project_path, &right_path)
                    .to_string_lossy()
                    .into_owned(),
            );
            let parameter = serde_json::to_string(&json!({"join":join,"query":query}))
                .map_err(|error| error.to_string())?;
            if parameter.len() > MAX_QUERY_PARAMETER_BYTES * 2 {
                return Err("compiled join pipeline parameters exceed 32 KiB".into());
            }
            Ok(("stream-typed-join-pipeline".into(), parameter))
        } else {
            let parameter = serde_json::to_string(&query).map_err(|error| error.to_string())?;
            Ok(("stream-typed-query".into(), parameter))
        }
    }
}

fn query_json(compiled: &CompiledQuery) -> Result<String, String> {
    serde_json::to_string(&json!({
        "columns": &compiled.columns,
        "filters": &compiled.filters,
        "filter_logic": "all",
        "expressions": &compiled.expressions,
        "string_expressions": &compiled.string_expressions,
        "group_by": &compiled.group_by,
        "aggregations": &compiled.aggregations,
    }))
    .map_err(|error| error.to_string())
}

#[derive(Default)]
struct CompiledQuery {
    select_stages: usize,
    columns: Vec<String>,
    filters: Vec<Value>,
    expressions: Vec<Value>,
    string_expressions: Vec<Value>,
    group_by: Vec<String>,
    aggregations: Vec<Value>,
    join: Option<Value>,
}

impl CompiledQuery {
    fn add(&mut self, stage: &PipelineStage, index: usize) -> Result<(), String> {
        if !self.group_by.is_empty() {
            return Err(
                "grouped aggregation is terminal; move or remove it before adding another stage"
                    .into(),
            );
        }
        let value: Value = serde_json::from_str(&stage.parameters).map_err(|error| {
            format!(
                "{} parameters are invalid JSON: {error}",
                stage.kind.label()
            )
        })?;
        let object = value
            .as_object()
            .ok_or_else(|| format!("{} parameters must be a JSON object", stage.kind.label()))?;
        match stage.kind {
            StageKind::Join => {
                if index != 0 || self.join.is_some() {
                    return Err(
                        "a pipeline supports one disk-backed join, and it must be the first stage"
                            .into(),
                    );
                }
                ensure_keys(
                    object,
                    &[
                        "right_path",
                        "left_keys",
                        "right_keys",
                        "kind",
                        "memory_budget_bytes",
                        "temporary_storage_budget_bytes",
                        "output_row_limit",
                    ],
                    stage.kind,
                )?;
                let right_path = required_text(&value, "right_path")?;
                if right_path.len() > 4096 {
                    return Err("join right_path exceeds 4096 bytes".into());
                }
                let left_keys = validate_join_keys(&value["left_keys"], "left_keys")?;
                let right_keys = validate_join_keys(&value["right_keys"], "right_keys")?;
                if left_keys.is_empty()
                    || left_keys.len() > 8
                    || left_keys.len() != right_keys.len()
                {
                    return Err(
                        "join requires one to eight matching left_keys and right_keys".into(),
                    );
                }
                let kind = value["kind"].as_str().ok_or("join kind must be text")?;
                if !matches!(kind, "inner" | "left" | "right" | "full") {
                    return Err("join kind must be inner, left, right, or full".into());
                }
                let memory = value["memory_budget_bytes"]
                    .as_u64()
                    .ok_or("join memory_budget_bytes must be an unsigned integer")?;
                if !(8 * 1024 * 1024..=256 * 1024 * 1024).contains(&memory) {
                    return Err("join memory budget must be from 8 MiB to 256 MiB".into());
                }
                let temporary = value["temporary_storage_budget_bytes"]
                    .as_u64()
                    .ok_or("join temporary_storage_budget_bytes must be an unsigned integer")?;
                if !(8 * 1024 * 1024..=4 * 1024 * 1024 * 1024).contains(&temporary) {
                    return Err("join temporary-storage budget must be from 8 MiB to 4 GiB".into());
                }
                let row_limit = value["output_row_limit"]
                    .as_u64()
                    .ok_or("join output_row_limit must be an unsigned integer")?;
                if !(1..=10_000_000).contains(&row_limit) {
                    return Err("join output row limit must be from 1 to 10 million".into());
                }
                self.join = Some(value);
            }
            StageKind::Select => {
                self.select_stages += 1;
                ensure_keys(object, &["columns"], stage.kind)?;
                let columns = value["columns"]
                    .as_array()
                    .ok_or("columns must be an array")?;
                if columns.is_empty() || columns.len() > 256 {
                    return Err("Select columns requires 1–256 columns".into());
                }
                let mut names = Vec::with_capacity(columns.len());
                for name in columns {
                    let name = name.as_str().ok_or("column names must be text")?.trim();
                    if name.is_empty() || name.len() > 256 {
                        return Err("column names must contain 1–256 bytes".into());
                    }
                    names.push(name.to_owned());
                }
                self.columns = names;
            }
            StageKind::Filter => {
                ensure_keys(object, &["column", "comparison", "value"], stage.kind)?;
                let column = required_text(&value, "column")?;
                let comparison = required_text(&value, "comparison")?;
                if !matches!(
                    comparison.as_str(),
                    "eq" | "ne" | "lt" | "lte" | "gt" | "gte"
                ) {
                    return Err("comparison must be eq, ne, lt, lte, gt, or gte".into());
                }
                let filter_value = value["value"].as_str().ok_or("filter value must be text")?;
                if column.len() > 256 || filter_value.len() > 4096 {
                    return Err("filter column or value exceeds its size limit".into());
                }
                self.filters
                    .push(json!({"column":column,"comparison":comparison,"value":filter_value}));
                if self.filters.len() > 8 {
                    return Err("streaming queries support at most eight filter stages".into());
                }
            }
            StageKind::Arithmetic => {
                ensure_keys(object, &["name", "op", "left", "right"], stage.kind)?;
                let name = required_text(&value, "name")?;
                let op = required_text(&value, "op")?;
                if name.len() > 256 || !matches!(op.as_str(), "add" | "sub" | "mul" | "div") {
                    return Err(
                        "numeric expression needs a column name and add/sub/mul/div operation"
                            .into(),
                    );
                }
                validate_operand(&value["left"])?;
                validate_operand(&value["right"])?;
                self.expressions
                    .push(json!({"name":name,"op":op,"left":value["left"],"right":value["right"]}));
                if self.expressions.len() > 32 {
                    return Err(
                        "streaming queries support at most 32 arithmetic expressions".into(),
                    );
                }
            }
            StageKind::StringExpression => {
                ensure_keys(object, &["name", "expression"], stage.kind)?;
                let name = required_text(&value, "name")?;
                if name.len() > 256 {
                    return Err("derived column name exceeds 256 bytes".into());
                }
                validate_text_expression(&value["expression"], 0)?;
                self.string_expressions
                    .push(json!({"name":name,"expression":value["expression"]}));
                if self.string_expressions.len() > 32 {
                    return Err("streaming queries support at most 32 text expressions".into());
                }
            }
            StageKind::GroupAggregate => {
                ensure_keys(object, &["group_by", "aggregations"], stage.kind)?;
                if !self.expressions.is_empty()
                    || !self.string_expressions.is_empty()
                    || !self.columns.is_empty()
                {
                    return Err("grouped aggregation is a terminal pipeline stage; place row derivation before it and do not combine it with Select columns".into());
                }
                let keys = value["group_by"]
                    .as_array()
                    .ok_or("group_by must be an array")?;
                if keys.is_empty() || keys.len() > 8 {
                    return Err("Group and aggregate requires one to eight group columns".into());
                }
                for key in keys {
                    let key = key
                        .as_str()
                        .ok_or("group column names must be text")?
                        .trim();
                    if key.is_empty() || key.len() > 256 {
                        return Err("group column names must contain 1–256 bytes".into());
                    }
                    if self.group_by.iter().any(|seen| seen == key) {
                        return Err("group columns may not be repeated".into());
                    }
                    self.group_by.push(key.to_owned());
                }
                let aggregations = value["aggregations"]
                    .as_array()
                    .ok_or("aggregations must be an array")?;
                if aggregations.is_empty() || aggregations.len() > 32 {
                    return Err("Group and aggregate requires one to 32 aggregations".into());
                }
                for aggregation in aggregations {
                    let aggregation_object = aggregation
                        .as_object()
                        .ok_or("each aggregation must be an object")?;
                    ensure_aggregation_keys(aggregation_object)?;
                    let name = aggregation
                        .get("name")
                        .and_then(Value::as_str)
                        .map(str::trim)
                        .filter(|name| !name.is_empty() && name.len() <= 256)
                        .ok_or("aggregation name must contain 1–256 bytes")?;
                    let column = aggregation
                        .get("column")
                        .and_then(Value::as_str)
                        .map(str::trim)
                        .filter(|column| !column.is_empty() && column.len() <= 256)
                        .ok_or("aggregation column must contain 1–256 bytes")?;
                    let function = aggregation
                        .get("function")
                        .and_then(Value::as_str)
                        .ok_or("aggregation function must be text")?;
                    if !matches!(
                        function,
                        "count" | "sum" | "mean" | "variance" | "stddev" | "min" | "max"
                    ) {
                        return Err("aggregation function must be count, sum, mean, variance, stddev, min, or max".into());
                    }
                    self.aggregations
                        .push(json!({"name":name,"column":column,"function":function}));
                }
            }
        }
        Ok(())
    }
}

fn ensure_aggregation_keys(object: &serde_json::Map<String, Value>) -> Result<(), String> {
    let allowed = ["name", "column", "function"];
    if let Some(key) = object.keys().find(|key| !allowed.contains(&key.as_str())) {
        return Err(format!("unknown aggregation parameter {key:?}"));
    }
    if let Some(key) = allowed.iter().find(|key| !object.contains_key(**key)) {
        return Err(format!("aggregation requires parameter {key:?}"));
    }
    Ok(())
}

fn ensure_keys(
    object: &serde_json::Map<String, Value>,
    allowed: &[&str],
    kind: StageKind,
) -> Result<(), String> {
    if let Some(key) = object.keys().find(|key| !allowed.contains(&key.as_str())) {
        return Err(format!("unknown {} parameter {key:?}", kind.label()));
    }
    if let Some(key) = allowed.iter().find(|key| !object.contains_key(**key)) {
        return Err(format!("{} requires parameter {key:?}", kind.label()));
    }
    Ok(())
}

fn required_text(value: &Value, key: &str) -> Result<String, String> {
    value[key]
        .as_str()
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_owned)
        .ok_or_else(|| format!("{key} must be nonempty text"))
}

fn validate_join_keys(value: &Value, parameter: &str) -> Result<Vec<String>, String> {
    let keys = value
        .as_array()
        .ok_or_else(|| format!("{parameter} must be an array"))?;
    let mut validated = Vec::<String>::with_capacity(keys.len());
    for key in keys {
        let key = key
            .as_str()
            .map(str::trim)
            .filter(|key| !key.is_empty() && key.len() <= 256)
            .ok_or_else(|| format!("{parameter} entries must contain 1–256 bytes"))?;
        if validated.iter().any(|seen| seen.as_str() == key) {
            return Err(format!("{parameter} may not contain repeated columns"));
        }
        validated.push(key.to_owned());
    }
    Ok(validated)
}

fn validate_operand(value: &Value) -> Result<(), String> {
    match value {
        Value::String(column) if !column.trim().is_empty() && column.len() <= 256 => Ok(()),
        Value::Number(number) if number.as_f64().is_some_and(f64::is_finite) => Ok(()),
        _ => Err("expression operands must be a column name or finite number".into()),
    }
}

fn validate_text_expression(value: &Value, depth: usize) -> Result<(), String> {
    if depth > 16 {
        return Err("text expression exceeds the 16-level nesting limit".into());
    }
    let object = value
        .as_object()
        .ok_or("text expression nodes must be objects")?;
    let op = object
        .get("op")
        .and_then(Value::as_str)
        .ok_or("text expression requires op")?;
    match op {
        "literal" => {
            ensure_expr_keys(object, &["op", "value"])?;
            let text = object["value"]
                .as_str()
                .ok_or("literal value must be text")?;
            if text.len() > 64 * 1024 {
                return Err("text literal exceeds 64 KiB".into());
            }
        }
        "column" => {
            ensure_expr_keys(object, &["op", "name"])?;
            if object["name"].as_str().is_none_or(str::is_empty) {
                return Err("column name must be nonempty text".into());
            }
        }
        "trim" | "lower" | "upper" | "collapse_whitespace" => {
            ensure_expr_keys(object, &["op", "value"])?;
            validate_text_expression(&object["value"], depth + 1)?;
        }
        "concat" | "coalesce" => {
            ensure_expr_keys(object, &["op", "values"])?;
            let values = object["values"]
                .as_array()
                .ok_or("values must be an array")?;
            if values.is_empty() || values.len() > 32 {
                return Err("text expression values must contain 1–32 items".into());
            }
            for value in values {
                validate_text_expression(value, depth + 1)?;
            }
        }
        "replace_literal" => {
            ensure_expr_keys(object, &["op", "value", "find", "replace"])?;
            validate_text_expression(&object["value"], depth + 1)?;
            for key in ["find", "replace"] {
                if object[key].as_str().is_none() {
                    return Err(format!("{key} must be text"));
                }
            }
        }
        _ => return Err(format!("unsupported text expression operation {op:?}")),
    }
    Ok(())
}

fn ensure_expr_keys(object: &serde_json::Map<String, Value>, keys: &[&str]) -> Result<(), String> {
    if let Some(key) = object.keys().find(|key| !keys.contains(&key.as_str())) {
        return Err(format!("unknown text expression parameter {key:?}"));
    }
    if let Some(key) = keys.iter().find(|key| !object.contains_key(**key)) {
        return Err(format!("text expression requires {key:?}"));
    }
    Ok(())
}

fn load_project(path: &str) -> Result<PipelineProject, String> {
    let bytes = read_bounded(Path::new(path), MAX_PROJECT_BYTES as u64)
        .map_err(|error| error.to_string())?;
    let project: PipelineProject =
        serde_json::from_slice(&bytes).map_err(|error| error.to_string())?;
    project.validate()?;
    Ok(project)
}

fn save_project(path: &str, project: &PipelineProject) -> Result<(), String> {
    project.validate()?;
    let path = PathBuf::from(path);
    let input = resolve_path(&path.to_string_lossy(), &project.input);
    let output = resolve_path(&path.to_string_lossy(), &project.output);
    let additional_inputs = project
        .stages
        .iter()
        .filter(|stage| stage.kind == StageKind::Join)
        .filter_map(|stage| serde_json::from_str::<Value>(&stage.parameters).ok())
        .filter_map(|parameters| {
            parameters
                .get("right_path")
                .and_then(Value::as_str)
                .map(str::to_owned)
        })
        .map(|right_path| resolve_path(&path.to_string_lossy(), &right_path))
        .collect::<Vec<_>>();
    if same_location(&path, &input)
        || same_location(&path, &output)
        || additional_inputs
            .iter()
            .any(|source| same_location(&path, source))
    {
        return Err(
            "pipeline project path must be different from its input, join sources, and output paths".into(),
        );
    }
    let parent = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or(std::path::Path::new("."));
    let bytes = serde_json::to_vec_pretty(project).map_err(|error| error.to_string())?;
    if bytes.len() > MAX_PROJECT_BYTES {
        return Err("pipeline project exceeds 1 MiB".into());
    }
    let mut temporary =
        tempfile::NamedTempFile::new_in(parent).map_err(|error| error.to_string())?;
    use std::io::Write as _;
    temporary
        .write_all(&bytes)
        .map_err(|error| error.to_string())?;
    temporary
        .persist(&path)
        .map(|_| ())
        .map_err(|error| error.error.to_string())
}

fn same_location(left: &std::path::Path, right: &std::path::Path) -> bool {
    match (std::fs::canonicalize(left), std::fs::canonicalize(right)) {
        (Ok(left), Ok(right)) => left == right,
        _ => left == right,
    }
}

fn build_request(project: &PipelineProject, project_path: &str) -> Result<Request, String> {
    let (operation, parameter) = project.operation_parameter(project_path)?;
    Ok(Request {
        operation,
        input: resolve_path(project_path, &project.input),
        output: resolve_path(project_path, &project.output),
        parameter,
        ..Request::default()
    })
}

#[derive(Clone, Debug)]
enum Message {
    Input(String),
    Output(String),
    ProjectPath(String),
    Parameters(usize, String),
    Add(StageKind),
    Remove(usize),
    MoveUp(usize),
    MoveDown(usize),
    Save,
    Open,
    Run,
    Cancel,
    Tick,
    Finished(String),
}

struct Editor {
    project: PipelineProject,
    project_path: String,
    status: String,
    job: Option<Job>,
    busy: bool,
}

impl Editor {
    fn new(path: Option<PathBuf>) -> Self {
        let (project, project_path, status) = if let Some(path) = path {
            match load_project(&path.to_string_lossy()) {
                Ok(project) => (
                    project,
                    path.to_string_lossy().into_owned(),
                    "Pipeline restored.".into(),
                ),
                Err(error) => (
                    blank_project(),
                    path.to_string_lossy().into_owned(),
                    format!("Could not restore project: {error}"),
                ),
            }
        } else {
            (
                blank_project(),
                String::new(),
                "Add a Select columns stage, then configure and save the pipeline.".into(),
            )
        };
        Self {
            project,
            project_path,
            status,
            job: None,
            busy: false,
        }
    }

    fn from_workbench_paths(input: PathBuf, output: PathBuf) -> Result<Self, String> {
        let input = input
            .to_str()
            .ok_or_else(|| "Pipeline workbench input path must be UTF-8".to_owned())?
            .to_owned();
        let output = output
            .to_str()
            .ok_or_else(|| "Pipeline workbench output path must be UTF-8".to_owned())?
            .to_owned();
        let mut project = blank_project();
        project.input = input;
        project.output = output;
        Ok(Self {
            project,
            project_path: String::new(),
            status: "Input and new output were selected in the Data Studio workbench. Add a Select columns stage and set a pipeline JSON path before saving or running.".into(),
            job: None,
            busy: false,
        })
    }

    fn update(&mut self, message: Message) -> Task<Message> {
        match message {
            Message::Input(value) => self.project.input = value,
            Message::Output(value) => self.project.output = value,
            Message::ProjectPath(value) => self.project_path = value,
            Message::Parameters(index, value) => {
                if let Some(stage) = self.project.stages.get_mut(index) {
                    stage.parameters = value;
                }
            }
            Message::Add(kind) => match self.project.add_stage(kind) {
                Ok(()) => self.status = format!("Added {} stage.", kind.label()),
                Err(error) => self.status = error,
            },
            Message::Remove(index) => match self.project.remove_stage(index) {
                Ok(()) => self.status = "Stage removed.".into(),
                Err(error) => self.status = error,
            },
            Message::MoveUp(index) => match self.project.move_stage(index, -1) {
                Ok(()) => self.status = "Stage moved earlier.".into(),
                Err(error) => self.status = error,
            },
            Message::MoveDown(index) => match self.project.move_stage(index, 1) {
                Ok(()) => self.status = "Stage moved later.".into(),
                Err(error) => self.status = error,
            },
            Message::Save => match self.current_project() {
                Ok(project) if !self.project_path.trim().is_empty() => {
                    match save_project(&self.project_path, &project) {
                        Ok(()) => self.status = "Pipeline saved.".into(),
                        Err(error) => self.status = error,
                    }
                }
                Ok(_) => self.status = "Choose a pipeline project path before saving.".into(),
                Err(error) => self.status = error,
            },
            Message::Open => match load_project(&self.project_path) {
                Ok(project) => {
                    self.project = project;
                    self.status = "Pipeline restored.".into();
                }
                Err(error) => self.status = error,
            },
            Message::Run => match self.current_project() {
                Ok(project) => {
                    if self.project_path.trim().is_empty() {
                        self.status = "Set a pipeline project path; it also anchors relative input and output paths.".into();
                    } else {
                        match build_request(&project, &self.project_path) {
                            Ok(request) => {
                                let job = Job::new();
                                self.job = Some(job.clone());
                                self.busy = true;
                                self.status = "Running bounded disk-backed typed pipeline…".into();
                                let (sender, receiver) = oneshot::channel();
                                std::thread::spawn(move || {
                                    let result = data_studio::handle(request, job)
                                        .map(|outcome| {
                                            let written = outcome
                                                .written
                                                .map(|path| path.display().to_string())
                                                .unwrap_or_else(|| {
                                                    "no output path reported".into()
                                                });
                                            format!(
                                                "Streaming pipeline completed: {written}\n{}",
                                                outcome.preview
                                            )
                                        })
                                        .unwrap_or_else(|error| error.to_string());
                                    let _ = sender.send(result);
                                });
                                return Task::perform(receiver, |result| {
                                    Message::Finished(result.unwrap_or_else(|_| {
                                        "Query worker ended without a result.".into()
                                    }))
                                });
                            }
                            Err(error) => self.status = error,
                        }
                    }
                }
                Err(error) => self.status = error,
            },
            Message::Cancel => {
                if let Some(job) = &self.job {
                    job.cancel();
                    self.status =
                        "Cancellation requested; the streaming engine will stop at its next check."
                            .into();
                }
            }
            Message::Tick => {
                if let Some(job) = &self.job {
                    self.status = job.fraction().map_or_else(
                        || "Streaming query is running; progress is indeterminate.".into(),
                        |fraction| format!("Streaming query progress: {:.0}%", fraction * 100.0),
                    );
                }
            }
            Message::Finished(result) => {
                self.busy = false;
                self.job = None;
                self.status = result;
            }
        }
        Task::none()
    }

    fn current_project(&self) -> Result<PipelineProject, String> {
        let project = self.project.clone();
        project.validate()?;
        Ok(project)
    }

    fn view(&self) -> Element<'_, Message> {
        let controls = row![
            button("Add join").on_press(Message::Add(StageKind::Join)),
            button("Add select").on_press(Message::Add(StageKind::Select)),
            button("Add filter").on_press(Message::Add(StageKind::Filter)),
            button("Add numeric").on_press(Message::Add(StageKind::Arithmetic)),
            button("Add text").on_press(Message::Add(StageKind::StringExpression)),
            button("Add group").on_press(Message::Add(StageKind::GroupAggregate)),
        ]
        .spacing(6);
        let mut stages = column![controls].spacing(10);
        for (index, stage) in self.project.stages.iter().enumerate() {
            let line = row![
                text(format!("{}. {}", index + 1, stage.kind.label())).width(Length::Fixed(190.0)),
                text_input("JSON parameters", &stage.parameters)
                    .on_input(move |value| Message::Parameters(index, value))
                    .width(Length::Fill),
                button("↑").on_press(Message::MoveUp(index)),
                button("↓").on_press(Message::MoveDown(index)),
                button("Remove").on_press(Message::Remove(index)),
            ]
            .spacing(6)
            .align_y(Alignment::Center);
            stages = stages.push(line);
        }
        let buttons = if self.busy {
            row![
                button("Cancel query").on_press(Message::Cancel),
                text("Working…")
            ]
            .spacing(8)
        } else {
            row![
                button("Save").on_press(Message::Save),
                button("Restore").on_press(Message::Open),
                button("Run query").on_press(Message::Run)
            ]
            .spacing(8)
        };
        let content = column![
            text("Data Studio · Streaming pipeline workspace").size(24),
            text("Stages are saved in order and execute through the existing typed streaming engine. An optional disk-backed join must be first; it writes a private typed Parquet intermediate before bounded query processing, so scratch budgets are additive. Projection, filtering, and expressions use bounded batches; grouped aggregation uses disk-backed spill and is terminal. Group keys are limited to eight and aggregation functions to count, sum, mean, sample variance, standard deviation, minimum, and maximum. CSV, TSV, and Parquet inputs are supported. Relative source and output paths are resolved from the project file."),
            text_input("CSV, TSV, or Parquet input", &self.project.input).on_input(Message::Input),
            text_input("New output file", &self.project.output).on_input(Message::Output),
            text_input("Pipeline project JSON path", &self.project_path).on_input(Message::ProjectPath),
            stages,
            buttons,
            text(self.status.as_str()),
        ].spacing(12).padding(16);
        container(scrollable(content))
            .width(Length::Fill)
            .height(Length::Fill)
            .into()
    }

    fn subscription(&self) -> Subscription<Message> {
        if self.busy {
            Subscription::run(|| {
                let (sender, receiver) = futures::channel::mpsc::unbounded();
                std::thread::spawn(move || loop {
                    if sender.unbounded_send(Message::Tick).is_err() {
                        break;
                    }
                    std::thread::sleep(std::time::Duration::from_millis(500));
                });
                receiver
            })
        } else {
            Subscription::none()
        }
    }
}

fn blank_project() -> PipelineProject {
    PipelineProject {
        schema_version: PROJECT_VERSION,
        input: String::new(),
        output: String::new(),
        stages: Vec::new(),
    }
}

fn resolve_path(project_path: &str, value: &str) -> PathBuf {
    let path = PathBuf::from(value);
    if path.is_absolute() {
        return path;
    }
    PathBuf::from(project_path)
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or(std::path::Path::new("."))
        .join(path)
}

pub fn run(path: Option<PathBuf>) -> Result<(), String> {
    run_editor(Editor::new(path))
}

pub fn run_from_workbench(input: PathBuf, output: PathBuf) -> Result<(), String> {
    run_editor(Editor::from_workbench_paths(input, output)?)
}

fn run_editor(editor: Editor) -> Result<(), String> {
    iced::application(
        "Data Studio — Streaming Pipeline",
        Editor::update,
        Editor::view,
    )
    .subscription(Editor::subscription)
    .run_with(move || (editor, Task::none()))
    .map_err(|error| error.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    fn project() -> PipelineProject {
        PipelineProject {
            schema_version: 1,
            input: "source.csv".into(),
            output: "result.parquet".into(),
            stages: vec![
                PipelineStage {
                    kind: StageKind::Select,
                    parameters: r#"{"columns":["score","label"]}"#.into(),
                },
                PipelineStage {
                    kind: StageKind::Filter,
                    parameters: r#"{"column":"score","comparison":"gte","value":"2"}"#.into(),
                },
                PipelineStage {
                    kind: StageKind::Arithmetic,
                    parameters: r#"{"name":"adjusted","op":"mul","left":"score","right":1.5}"#
                        .into(),
                },
            ],
        }
    }

    #[test]
    fn project_roundtrip_preserves_order_and_parameters() {
        let source = project();
        let encoded = serde_json::to_vec(&source).unwrap();
        let decoded: PipelineProject = serde_json::from_slice(&encoded).unwrap();
        assert_eq!(decoded, source);
        decoded.validate().unwrap();
    }

    #[test]
    fn compiled_query_maps_ordered_stages_to_stream_api_contract() {
        let query: Value =
            serde_json::from_str(&query_json(&project().compile().unwrap()).unwrap()).unwrap();
        assert_eq!(query["columns"], json!(["score", "label"]));
        assert_eq!(query["filters"][0]["comparison"], "gte");
        assert_eq!(query["expressions"][0]["op"], "mul");
    }

    #[test]
    fn grouped_stage_compiles_with_preaggregation_filters_and_stays_terminal() {
        let mut project = PipelineProject {
            schema_version: PROJECT_VERSION,
            input: "source.csv".into(),
            output: "result.csv".into(),
            stages: vec![PipelineStage {
                kind: StageKind::Filter,
                parameters: r#"{"column":"score","comparison":"gte","value":"2"}"#.into(),
            }],
        };
        project.add_stage(StageKind::GroupAggregate).unwrap();
        project.stages[1].parameters = r#"{"group_by":["team"],"aggregations":[{"name":"total","column":"score","function":"sum"}]}"#.into();
        let query: Value =
            serde_json::from_str(&query_json(&project.compile().unwrap()).unwrap()).unwrap();
        assert_eq!(query["filters"][0]["comparison"], "gte");
        assert_eq!(query["group_by"], json!(["team"]));
        assert_eq!(query["aggregations"][0]["function"], "sum");
        project.add_stage(StageKind::Filter).unwrap();
        assert!(project.validate().unwrap_err().contains("terminal"));
    }

    #[test]
    fn grouped_pipeline_executes_existing_disk_backed_streaming_engine() {
        let directory = tempfile::tempdir().unwrap();
        let source = directory.path().join("source.csv");
        let project_path = directory.path().join("pipeline.json");
        let output = directory.path().join("result.csv");
        let source_bytes = b"team,score\nA,1\nA,2\nB,3\n";
        fs::write(&source, source_bytes).unwrap();
        let project = PipelineProject {
            schema_version: PROJECT_VERSION,
            input: "source.csv".into(),
            output: "result.csv".into(),
            stages: vec![
                PipelineStage {
                    kind: StageKind::Filter,
                    parameters: r#"{"column":"score","comparison":"gte","value":"2"}"#.into(),
                },
                PipelineStage {
                    kind: StageKind::GroupAggregate,
                    parameters: r#"{"group_by":["team"],"aggregations":[{"name":"total","column":"score","function":"sum"},{"name":"rows","column":"score","function":"count"}]}"#.into(),
                },
            ],
        };
        save_project(project_path.to_str().unwrap(), &project).unwrap();
        let request = build_request(&project, project_path.to_str().unwrap()).unwrap();
        let outcome = data_studio::handle(request, Job::new()).unwrap();
        assert_eq!(outcome.written.as_deref(), Some(output.as_path()));
        assert_eq!(fs::read(source).unwrap(), source_bytes);
        let mut reader = csv::Reader::from_path(output).unwrap();
        assert_eq!(
            reader.headers().unwrap().iter().collect::<Vec<_>>(),
            ["team", "total", "rows"]
        );
        let records = reader.records().collect::<Result<Vec<_>, _>>().unwrap();
        let values = records
            .iter()
            .map(|record| {
                (
                    record[0].to_owned(),
                    (record[1].to_owned(), record[2].to_owned()),
                )
            })
            .collect::<std::collections::BTreeMap<_, _>>();
        assert_eq!(values.get("A"), Some(&("2".to_owned(), "1".to_owned())));
        assert_eq!(values.get("B"), Some(&("3".to_owned(), "1".to_owned())));
    }

    #[test]
    fn join_stage_compiles_to_existing_disk_backed_join_pipeline() {
        let directory = tempfile::tempdir().unwrap();
        let left = directory.path().join("left.csv");
        let right = directory.path().join("right.csv");
        let output = directory.path().join("joined.csv");
        let project_path = directory.path().join("pipeline.json");
        let left_bytes = b"id,amount\na,10\nb,20\n";
        let right_bytes = b"key,label\na,alpha\nb,beta\n";
        fs::write(&left, left_bytes).unwrap();
        fs::write(&right, right_bytes).unwrap();
        let mut project = blank_project();
        project.input = "left.csv".into();
        project.output = "joined.csv".into();
        project.stages = vec![
            PipelineStage {
                kind: StageKind::Join,
                parameters: r#"{"right_path":"right.csv","left_keys":["id"],"right_keys":["key"],"kind":"inner","memory_budget_bytes":8388608,"temporary_storage_budget_bytes":16777216,"output_row_limit":100}"#.into(),
            },
            PipelineStage {
                kind: StageKind::Select,
                parameters: r#"{"columns":["id","amount","right.label"]}"#.into(),
            },
        ];
        save_project(project_path.to_str().unwrap(), &project).unwrap();
        let request = build_request(&project, project_path.to_str().unwrap()).unwrap();
        assert_eq!(request.operation, "stream-typed-join-pipeline");
        let parameters: Value = serde_json::from_str(&request.parameter).unwrap();
        assert_eq!(
            parameters["join"]["right_path"],
            json!(right.to_string_lossy())
        );
        assert_eq!(
            parameters["query"]["columns"],
            json!(["id", "amount", "right.label"])
        );
        let outcome = data_studio::handle(request, Job::new()).unwrap();
        assert_eq!(outcome.written.as_deref(), Some(output.as_path()));
        assert_eq!(fs::read(left).unwrap(), left_bytes);
        assert_eq!(fs::read(right).unwrap(), right_bytes);
        assert_eq!(
            fs::read_to_string(&output).unwrap(),
            "id,amount,right.label\na,10,alpha\nb,20,beta\n"
        );
    }

    #[test]
    fn validation_rejects_unknown_fields_and_invalid_comparisons() {
        let mut project = project();
        project.stages[1].parameters =
            r#"{"column":"score","comparison":"contains","value":"x"}"#.into();
        assert!(project
            .validate()
            .unwrap_err()
            .contains("comparison must be"));
        project.stages[1].parameters =
            r#"{"column":"score","comparison":"eq","value":"x","overwrite":true}"#.into();
        assert!(project
            .validate()
            .unwrap_err()
            .contains("unknown Filter rows parameter"));
    }

    #[test]
    fn reorder_changes_project_stage_order_and_save_restores_it() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("pipeline.json");
        let mut source = project();
        source.move_stage(0, 1).unwrap();
        assert_eq!(source.stages[0].kind, StageKind::Filter);
        source.remove_stage(0).unwrap();
        assert_eq!(source.stages.len(), 2);
        assert_eq!(source.stages[0].kind, StageKind::Select);
        source.add_stage(StageKind::Filter).unwrap();
        assert_eq!(source.stages.len(), 3);
        assert_eq!(source.stages[2].kind, StageKind::Filter);
        save_project(path.to_str().unwrap(), &source).unwrap();
        assert_eq!(load_project(path.to_str().unwrap()).unwrap(), source);
    }

    #[test]
    fn relative_paths_resolve_from_project_location() {
        assert_eq!(
            resolve_path("/work/jobs/pipeline.json", "input/source.csv"),
            PathBuf::from("/work/jobs/input/source.csv")
        );
        assert_eq!(
            resolve_path("/work/jobs/pipeline.json", "/data/source.csv"),
            PathBuf::from("/data/source.csv")
        );
    }

    #[test]
    fn compiled_pipeline_executes_streaming_query_and_preserves_source_and_project() {
        let directory = tempfile::tempdir().unwrap();
        let source_path = directory.path().join("source.csv");
        let project_path = directory.path().join("pipeline.json");
        let output_path = directory.path().join("result.csv");
        let source_bytes = b"value,label\n1,Ada \n2, BOB \n3, Cal \n";
        fs::write(&source_path, source_bytes).unwrap();
        let project = PipelineProject {
            schema_version: PROJECT_VERSION,
            input: "source.csv".into(),
            output: "result.csv".into(),
            stages: vec![
                PipelineStage { kind: StageKind::Select, parameters: r#"{"columns":["value","label"]}"#.into() },
                PipelineStage { kind: StageKind::Filter, parameters: r#"{"column":"value","comparison":"gte","value":"2"}"#.into() },
                PipelineStage { kind: StageKind::Arithmetic, parameters: r#"{"name":"doubled","op":"mul","left":"value","right":2}"#.into() },
                PipelineStage { kind: StageKind::StringExpression, parameters: r#"{"name":"clean_label","expression":{"op":"upper","value":{"op":"trim","value":{"op":"column","name":"label"}}}}"#.into() },
            ],
        };
        save_project(project_path.to_str().unwrap(), &project).unwrap();
        let saved_project = fs::read(&project_path).unwrap();
        let request = build_request(&project, project_path.to_str().unwrap()).unwrap();
        let outcome = data_studio::handle(request, Job::new()).unwrap();
        assert_eq!(outcome.written.as_deref(), Some(output_path.as_path()));
        assert_eq!(fs::read(&source_path).unwrap(), source_bytes);
        assert_eq!(fs::read(&project_path).unwrap(), saved_project);
        let mut reader = csv::Reader::from_path(output_path).unwrap();
        assert_eq!(
            reader.headers().unwrap().iter().collect::<Vec<_>>(),
            ["value", "label", "doubled", "clean_label"]
        );
        let records = reader.records().collect::<Result<Vec<_>, _>>().unwrap();
        assert_eq!(records.len(), 2);
        assert_eq!(
            records[0].iter().collect::<Vec<_>>(),
            ["2", " BOB ", "4.0", "BOB"]
        );
        assert_eq!(
            records[1].iter().collect::<Vec<_>>(),
            ["3", " Cal ", "6.0", "CAL"]
        );
    }

    #[test]
    fn save_refuses_to_replace_input_source() {
        let directory = tempfile::tempdir().unwrap();
        let input = directory.path().join("input.json");
        fs::write(&input, b"keep me").unwrap();
        let mut project = project();
        project.input = "input.json".into();
        assert!(save_project(input.to_str().unwrap(), &project)
            .unwrap_err()
            .contains("must be different"));
        assert_eq!(fs::read(input).unwrap(), b"keep me");
    }

    #[test]
    fn save_refuses_to_replace_join_source() {
        let directory = tempfile::tempdir().unwrap();
        let left = directory.path().join("left.csv");
        let right = directory.path().join("right.csv");
        fs::write(&left, b"id\na\n").unwrap();
        let right_bytes = b"key\na\n";
        fs::write(&right, right_bytes).unwrap();
        let project = PipelineProject {
            schema_version: PROJECT_VERSION,
            input: "left.csv".into(),
            output: "out.csv".into(),
            stages: vec![
                PipelineStage {
                    kind: StageKind::Join,
                    parameters: r#"{"right_path":"right.csv","left_keys":["id"],"right_keys":["key"],"kind":"inner","memory_budget_bytes":8388608,"temporary_storage_budget_bytes":16777216,"output_row_limit":100}"#.into(),
                },
                PipelineStage {
                    kind: StageKind::Select,
                    parameters: r#"{"columns":["id"]}"#.into(),
                },
            ],
        };
        assert!(save_project(right.to_str().unwrap(), &project)
            .unwrap_err()
            .contains("join sources"));
        assert_eq!(fs::read(right).unwrap(), right_bytes);
    }
}
