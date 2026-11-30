//! Native configuration window for Data Studio's existing scalar-colour figure operation.

use futures::channel::mpsc;
use iced::{
    widget::{
        button, column, container, pick_list, progress_bar, row, scrollable, text, text_input,
    },
    Alignment, Element, Length, Task,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{path::PathBuf, process::Command, sync::mpsc as std_mpsc, time::Duration};

const PALETTES: &[&str] = &[
    "viridis", "cividis", "plasma", "inferno", "magma", "batlow", "vik",
];
const AXIS_SCALES: &[&str] = &["linear", "log10"];
const OUTPUTS: &[&str] = &["svg", "pdf"];
const MAX_CONFIG_BYTES: u64 = 16 * 1024;

pub(crate) fn launch_command(executable: PathBuf) -> Command {
    let mut command = Command::new(executable);
    command.arg("--configure-figure");
    command
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct FigureConfig {
    schema_version: u32,
    x: String,
    y: String,
    value: String,
    palette: String,
    title: String,
    x_axis: String,
    y_axis: String,
    colorbar_label: String,
    minimum: String,
    maximum: String,
    center: String,
    x_scale: String,
    y_scale: String,
    width_mm: String,
    height_mm: String,
    output_format: String,
}

impl Default for FigureConfig {
    fn default() -> Self {
        Self {
            schema_version: 1,
            x: String::new(),
            y: String::new(),
            value: String::new(),
            palette: "viridis".into(),
            title: "Scalar-colored scatter plot".into(),
            x_axis: String::new(),
            y_axis: String::new(),
            colorbar_label: String::new(),
            minimum: String::new(),
            maximum: String::new(),
            center: String::new(),
            x_scale: "linear".into(),
            y_scale: "linear".into(),
            width_mm: "210".into(),
            height_mm: "148".into(),
            output_format: "svg".into(),
        }
    }
}

impl FigureConfig {
    fn validate(&self) -> Result<(), String> {
        if self.schema_version != 1 {
            return Err("Unsupported figure configuration version".into());
        }
        for (name, value, limit) in [
            ("x column", &self.x, 256),
            ("y column", &self.y, 256),
            ("value column", &self.value, 256),
            ("title", &self.title, 4096),
            ("x axis label", &self.x_axis, 4096),
            ("y axis label", &self.y_axis, 4096),
            ("colorbar label", &self.colorbar_label, 4096),
        ] {
            if value.len() > limit {
                return Err(format!("{name} exceeds the {limit}-byte limit"));
            }
        }
        for (name, value) in [("x", &self.x), ("y", &self.y), ("value", &self.value)] {
            if value.trim().is_empty() {
                return Err(format!("Choose a {name} column"));
            }
        }
        if !PALETTES.contains(&self.palette.as_str()) {
            return Err("Choose a supported scientific palette".into());
        }
        if !AXIS_SCALES.contains(&self.x_scale.as_str())
            || !AXIS_SCALES.contains(&self.y_scale.as_str())
        {
            return Err("Axis scales must be linear or log10".into());
        }
        if !OUTPUTS.contains(&self.output_format.as_str()) {
            return Err("Output format must be SVG or PDF".into());
        }
        let minimum = parse_optional(&self.minimum, "minimum")?;
        let maximum = parse_optional(&self.maximum, "maximum")?;
        let center = parse_optional(&self.center, "center")?;
        if minimum.is_some() != maximum.is_some() {
            return Err("Set both fixed color limits, or leave both automatic".into());
        }
        if minimum.zip(maximum).is_some_and(|(min, max)| min >= max) {
            return Err("Fixed minimum must be less than fixed maximum".into());
        }
        if self.palette == "vik" && center.is_none() {
            return Err("The diverging vik palette requires a meaningful center".into());
        }
        for (name, value) in [("width", &self.width_mm), ("height", &self.height_mm)] {
            let mm = value
                .parse::<f64>()
                .map_err(|_| format!("Figure {name} must be a number in millimeters"))?;
            if !mm.is_finite() || !(52.92..=1058.33).contains(&mm) {
                return Err(format!(
                    "Figure {name} must map to 200..=4000 pixels at 96 DPI"
                ));
            }
        }
        Ok(())
    }

    fn parameters(&self) -> Result<String, String> {
        self.validate()?;
        let mut value = serde_json::json!({
            "x": self.x,
            "y": self.y,
            "value": self.value,
            "palette": self.palette,
            "title": self.title,
            "x_axis": self.x_axis,
            "y_axis": self.y_axis,
            "colorbar_label": self.colorbar_label,
            "x_scale": self.x_scale,
            "y_scale": self.y_scale,
            "width_mm": self.width_mm.parse::<f64>().map_err(|e| e.to_string())?,
            "height_mm": self.height_mm.parse::<f64>().map_err(|e| e.to_string())?,
        });
        for (key, raw) in [
            ("minimum", &self.minimum),
            ("maximum", &self.maximum),
            ("center", &self.center),
        ] {
            if let Some(number) = parse_optional(raw, key)? {
                value[key] = serde_json::json!(number);
            }
        }
        serde_json::to_string(&value).map_err(|error| error.to_string())
    }
}

fn parse_optional(value: &str, name: &str) -> Result<Option<f64>, String> {
    if value.trim().is_empty() {
        return Ok(None);
    }
    let number = value
        .trim()
        .parse::<f64>()
        .map_err(|_| format!("{name} must be a finite number"))?;
    if !number.is_finite() {
        return Err(format!("{name} must be a finite number"));
    }
    Ok(Some(number))
}

#[derive(Debug, Clone, Copy)]
enum TextField {
    X,
    Y,
    Value,
    Title,
    XAxis,
    YAxis,
    Colorbar,
    Minimum,
    Maximum,
    Center,
    Width,
    Height,
}

#[derive(Debug, Clone)]
enum Message {
    ChooseSource,
    ChooseOutput,
    SourcePicked(Option<PathBuf>),
    OutputPicked(Option<PathBuf>),
    SchemaLoaded(Result<Vec<String>, String>),
    FieldChanged(TextField, String),
    PaletteChanged(String),
    XScaleChanged(String),
    YScaleChanged(String),
    FormatChanged(String),
    ChooseConfig,
    SaveConfig,
    ConfigLoaded(Option<PathBuf>),
    ConfigSaved(Option<PathBuf>),
    LoadedConfig(Box<Result<FigureConfig, String>>),
    SavedConfig(Result<(), String>),
    Run,
    Cancel,
    Progress(f32),
    Finished(Result<String, String>),
}

struct App {
    source: Option<PathBuf>,
    output: Option<PathBuf>,
    numeric_columns: Vec<String>,
    config: FigureConfig,
    status: String,
    progress: Option<f32>,
    current_job: Option<localwright_core::Job>,
}

impl App {
    fn new() -> Self {
        Self {
            source: None,
            output: None,
            numeric_columns: Vec::new(),
            config: FigureConfig::default(),
            status: "Choose a delimited, XLSX or Parquet dataset.".into(),
            progress: None,
            current_job: None,
        }
    }

    fn update(&mut self, message: Message) -> Task<Message> {
        match message {
            Message::ChooseSource => Task::perform(
                async {
                    rfd::AsyncFileDialog::new()
                        .set_title("Choose figure data")
                        .add_filter("Tabular data", &["csv", "tsv", "xlsx", "parquet"])
                        .pick_file()
                        .await
                        .map(|file| file.path().to_path_buf())
                },
                Message::SourcePicked,
            ),
            Message::ChooseOutput => Task::perform(
                async {
                    rfd::AsyncFileDialog::new()
                        .set_title("Save scientific figure")
                        .set_file_name("figure.svg")
                        .add_filter("SVG figure", &["svg"])
                        .add_filter("PDF figure", &["pdf"])
                        .save_file()
                        .await
                        .map(|file| file.path().to_path_buf())
                },
                Message::OutputPicked,
            ),
            Message::SourcePicked(Some(path)) => {
                self.source = Some(path.clone());
                self.numeric_columns.clear();
                self.config.x.clear();
                self.config.y.clear();
                self.config.value.clear();
                self.status = "Reading typed schema…".into();
                self.schema_task(path)
            }
            Message::SourcePicked(None) | Message::OutputPicked(None) => Task::none(),
            Message::OutputPicked(Some(path)) => {
                let mut path = path;
                if path.extension().is_none() {
                    path.set_extension(&self.config.output_format);
                }
                let output_format = path
                    .extension()
                    .and_then(|extension| extension.to_str())
                    .unwrap_or("svg")
                    .to_ascii_lowercase();
                path.set_extension(&output_format);
                self.config.output_format = output_format;
                self.output = Some(path);
                Task::none()
            }
            Message::SchemaLoaded(Ok(columns)) => {
                self.numeric_columns = columns;
                if let Some(first) = self.numeric_columns.first() {
                    self.config.x.clone_from(first);
                    self.config.y.clone_from(first);
                    self.config.value.clone_from(first);
                }
                self.status = if self.numeric_columns.is_empty() {
                    "No numeric columns were found; choose a dataset with numeric x, y and color columns.".into()
                } else {
                    format!("{} numeric columns available.", self.numeric_columns.len())
                };
                Task::none()
            }
            Message::SchemaLoaded(Err(error)) => {
                self.status = format!("Schema error: {error}");
                Task::none()
            }
            Message::FieldChanged(field, value) => {
                match field {
                    TextField::X => self.config.x = value,
                    TextField::Y => self.config.y = value,
                    TextField::Value => self.config.value = value,
                    TextField::Title => self.config.title = value,
                    TextField::XAxis => self.config.x_axis = value,
                    TextField::YAxis => self.config.y_axis = value,
                    TextField::Colorbar => self.config.colorbar_label = value,
                    TextField::Minimum => self.config.minimum = value,
                    TextField::Maximum => self.config.maximum = value,
                    TextField::Center => self.config.center = value,
                    TextField::Width => self.config.width_mm = value,
                    TextField::Height => self.config.height_mm = value,
                }
                Task::none()
            }
            Message::PaletteChanged(value) => {
                self.config.palette = value;
                Task::none()
            }
            Message::XScaleChanged(value) => {
                self.config.x_scale = value;
                Task::none()
            }
            Message::YScaleChanged(value) => {
                self.config.y_scale = value;
                Task::none()
            }
            Message::FormatChanged(value) => {
                self.config.output_format = value;
                self.set_output_extension();
                Task::none()
            }
            Message::ChooseConfig => Task::perform(
                async {
                    rfd::AsyncFileDialog::new()
                        .set_title("Open figure configuration")
                        .add_filter("Data Studio figure configuration", &["json"])
                        .pick_file()
                        .await
                        .map(|file| file.path().to_path_buf())
                },
                Message::ConfigLoaded,
            ),
            Message::SaveConfig => Task::perform(
                async {
                    rfd::AsyncFileDialog::new()
                        .set_title("Save figure configuration")
                        .set_file_name("figure-config.json")
                        .add_filter("Data Studio figure configuration", &["json"])
                        .save_file()
                        .await
                        .map(|file| file.path().to_path_buf())
                },
                Message::ConfigSaved,
            ),
            Message::ConfigLoaded(Some(path)) => Task::perform(
                async move {
                    std::thread::spawn(move || read_config(&path))
                        .join()
                        .unwrap_or_else(|_| Err("configuration reader panicked".into()))
                },
                |result| Message::LoadedConfig(Box::new(result)),
            ),
            Message::ConfigLoaded(None) | Message::ConfigSaved(None) => Task::none(),
            Message::LoadedConfig(result) => match *result {
                Ok(config) => {
                    self.config = config;
                    self.set_output_extension();
                    self.status = "Figure configuration loaded.".into();
                    Task::none()
                }
                Err(error) => {
                    self.status = error;
                    Task::none()
                }
            },
            Message::SavedConfig(Err(error)) => {
                self.status = error;
                Task::none()
            }
            Message::ConfigSaved(Some(path)) => {
                let config = self.config.clone();
                Task::perform(
                    async move {
                        std::thread::spawn(move || write_config(&path, &config))
                            .join()
                            .unwrap_or_else(|_| Err("configuration writer panicked".into()))
                    },
                    Message::SavedConfig,
                )
            }
            Message::SavedConfig(Ok(())) => {
                self.status = "Configuration saved without overwriting an existing file.".into();
                Task::none()
            }
            Message::Run => self.run_figure(),
            Message::Cancel => {
                if let Some(job) = &self.current_job {
                    job.cancel();
                    self.status = "Cancellation requested…".into();
                }
                Task::none()
            }
            Message::Progress(value) => {
                self.progress = Some(value);
                Task::none()
            }
            Message::Finished(result) => {
                self.current_job = None;
                self.progress = None;
                self.status = match result {
                    Ok(summary) => format!("Finished: {summary}"),
                    Err(error) => format!("Figure export failed: {error}"),
                };
                Task::none()
            }
        }
    }

    fn schema_task(&mut self, path: PathBuf) -> Task<Message> {
        let (sender, receiver) = mpsc::unbounded();
        let spawn = std::thread::Builder::new()
            .name("data-studio-figure-schema".into())
            .spawn(move || {
                let result = data_studio::handle(
                    localwright_core::Request {
                        operation: "inspect-schema".into(),
                        input: path,
                        ..localwright_core::Request::default()
                    },
                    localwright_core::Job::new(),
                )
                .map_err(|error| error.to_string())
                .and_then(|outcome| numeric_columns(&outcome.preview));
                let _ = sender.unbounded_send(Message::SchemaLoaded(result));
            });
        if let Err(error) = spawn {
            self.status = format!("Could not start schema reader: {error}");
            return Task::none();
        }
        Task::run(receiver, std::convert::identity)
    }

    fn run_figure(&mut self) -> Task<Message> {
        let Some(source) = self.source.clone() else {
            self.status = "Choose an input dataset first.".into();
            return Task::none();
        };
        let Some(output) = self.output.clone() else {
            self.status = "Choose a new SVG or PDF output path first.".into();
            return Task::none();
        };
        let parameters = match self.config.parameters() {
            Ok(parameters) => parameters,
            Err(error) => {
                self.status = error;
                return Task::none();
            }
        };
        for (name, column) in [
            ("x", &self.config.x),
            ("y", &self.config.y),
            ("color", &self.config.value),
        ] {
            if !self.numeric_columns.contains(column) {
                self.status = format!("The selected {name} column is not numeric in this input.");
                return Task::none();
            }
        }
        if output.exists() {
            self.status = "Output already exists; choose a new destination.".into();
            return Task::none();
        }
        if output.extension().and_then(|ext| ext.to_str())
            != Some(self.config.output_format.as_str())
        {
            self.status = "Output extension must match the selected format.".into();
            return Task::none();
        }
        let job = localwright_core::Job::new();
        let progress_job = job.clone();
        self.current_job = Some(job.clone());
        self.progress = Some(0.0);
        self.status = "Rendering figure…".into();
        let (thread_sender, receiver) = mpsc::unbounded();
        let spawn = std::thread::Builder::new()
            .name("data-studio-colored-scatter".into())
            .spawn(move || {
                let (result_tx, result_rx) = std_mpsc::channel();
                let operation_job = job.clone();
                let operation = std::thread::Builder::new()
                    .name("data-studio-colored-scatter-worker".into())
                    .spawn(move || {
                        let result = data_studio::handle(
                            localwright_core::Request {
                                operation: "colored-scatter".into(),
                                input: source,
                                output,
                                parameter: parameters,
                                ..localwright_core::Request::default()
                            },
                            operation_job,
                        )
                        .map(|outcome| outcome.preview)
                        .map_err(|error| error.to_string());
                        let _ = result_tx.send(result);
                    });
                if let Err(error) = operation {
                    let _ = thread_sender.unbounded_send(Message::Finished(Err(error.to_string())));
                    return;
                }
                loop {
                    match result_rx.recv_timeout(Duration::from_millis(120)) {
                        Ok(result) => {
                            let _ = thread_sender.unbounded_send(Message::Finished(result));
                            break;
                        }
                        Err(std_mpsc::RecvTimeoutError::Disconnected) => {
                            let _ = thread_sender.unbounded_send(Message::Finished(Err(
                                "figure worker stopped without a result".into(),
                            )));
                            break;
                        }
                        Err(std_mpsc::RecvTimeoutError::Timeout) => {
                            let _ = thread_sender.unbounded_send(Message::Progress(
                                progress_job.fraction().unwrap_or(0.0),
                            ));
                        }
                    }
                }
            });
        if let Err(error) = spawn {
            self.current_job = None;
            self.status = format!("Could not start renderer: {error}");
            return Task::none();
        }
        Task::run(receiver, std::convert::identity)
    }

    fn set_output_extension(&mut self) {
        if let Some(path) = self.output.take() {
            let mut path = path;
            path.set_extension(&self.config.output_format);
            self.output = Some(path);
        }
    }

    fn view(&self) -> Element<'_, Message> {
        let numeric = self.numeric_columns.clone();
        let source_label = self
            .source
            .as_ref()
            .map_or("No input selected".into(), |p| p.display().to_string());
        let output_label = self
            .output
            .as_ref()
            .map_or("No output selected".into(), |p| p.display().to_string());
        let column_picker = |label: &'static str, selected: &str, field: TextField| {
            row![
                text(label).width(Length::Fixed(112.0)),
                pick_list(
                    numeric.clone(),
                    (!selected.is_empty()).then(|| selected.to_owned()),
                    move |value| Message::FieldChanged(field, value)
                )
            ]
            .spacing(10)
            .align_y(Alignment::Center)
        };
        let text_field = |label: &'static str, value: &str, field: TextField| {
            row![
                text(label).width(Length::Fixed(112.0)),
                text_input(label, value).on_input(move |value| Message::FieldChanged(field, value))
            ]
            .spacing(10)
            .align_y(Alignment::Center)
        };
        let mut content = column![
            text("Scientific colored scatter").size(26),
            text("Uses Data Studio's existing typed schema inspection and Localwright vector renderer."),
            row![button("Choose input…").on_press(Message::ChooseSource), text(source_label)].spacing(10),
            column_picker("X column", &self.config.x, TextField::X),
            column_picker("Y column", &self.config.y, TextField::Y),
            column_picker("Color value", &self.config.value, TextField::Value),
            text_field("Title", &self.config.title, TextField::Title),
            text_field("X axis label", &self.config.x_axis, TextField::XAxis),
            text_field("Y axis label", &self.config.y_axis, TextField::YAxis),
            text_field("Colorbar label", &self.config.colorbar_label, TextField::Colorbar),
            row![
                text("Palette").width(Length::Fixed(112.0)),
                pick_list(PALETTES.iter().map(|value| (*value).to_owned()).collect::<Vec<_>>(), Some(self.config.palette.clone()), Message::PaletteChanged),
                text("Output").width(Length::Fixed(70.0)),
                pick_list(OUTPUTS.iter().map(|value| (*value).to_owned()).collect::<Vec<_>>(), Some(self.config.output_format.clone()), Message::FormatChanged)
            ].spacing(10).align_y(Alignment::Center),
            row![
                text("X scale").width(Length::Fixed(112.0)),
                pick_list(AXIS_SCALES.iter().map(|value| (*value).to_owned()).collect::<Vec<_>>(), Some(self.config.x_scale.clone()), Message::XScaleChanged),
                text("Y scale"),
                pick_list(AXIS_SCALES.iter().map(|value| (*value).to_owned()).collect::<Vec<_>>(), Some(self.config.y_scale.clone()), Message::YScaleChanged)
            ].spacing(10).align_y(Alignment::Center),
            row![
                text_field("Color minimum", &self.config.minimum, TextField::Minimum),
                text_field("Color maximum", &self.config.maximum, TextField::Maximum)
            ].spacing(10),
            text_field("Diverging center", &self.config.center, TextField::Center),
            row![
                text_field("Width (mm)", &self.config.width_mm, TextField::Width),
                text_field("Height (mm)", &self.config.height_mm, TextField::Height)
            ].spacing(10),
            row![button("Choose output…").on_press(Message::ChooseOutput), text(output_label)].spacing(10),
            row![
                button("Load config…").on_press(Message::ChooseConfig),
                button("Save config…").on_press(Message::SaveConfig),
                button("Export figure").on_press(Message::Run),
                button("Cancel").on_press_maybe(self.current_job.as_ref().map(|_| Message::Cancel))
            ].spacing(10),
            text(&self.status)
        ].spacing(9).padding(16);
        if let Some(progress) = self.progress {
            content = content.push(progress_bar(0.0..=1.0, progress));
        }
        container(scrollable(content).height(Length::Fill))
            .width(Length::Fill)
            .height(Length::Fill)
            .into()
    }
}

fn numeric_columns(preview: &str) -> Result<Vec<String>, String> {
    let report: Value = serde_json::from_str(preview).map_err(|error| error.to_string())?;
    report["columns"]
        .as_array()
        .ok_or_else(|| "schema report does not contain a columns array".to_owned())?
        .iter()
        .filter(|column| {
            matches!(
                column["type"].as_str(),
                Some("int64" | "uint64" | "float64")
            )
        })
        .map(|column| {
            column["name"]
                .as_str()
                .map(str::to_owned)
                .ok_or_else(|| "schema column has no name".to_owned())
        })
        .collect()
}

fn read_config(path: &std::path::Path) -> Result<FigureConfig, String> {
    if path.extension().and_then(|extension| extension.to_str()) != Some("json") {
        return Err("Figure configuration files must use the .json extension".into());
    }
    let bytes =
        localwright_core::read_bounded(path, MAX_CONFIG_BYTES).map_err(|e| e.to_string())?;
    let config: FigureConfig = serde_json::from_slice(&bytes).map_err(|e| e.to_string())?;
    config.validate()?;
    Ok(config)
}

fn write_config(path: &std::path::Path, config: &FigureConfig) -> Result<(), String> {
    config.validate()?;
    if path.extension().and_then(|extension| extension.to_str()) != Some("json") {
        return Err("Figure configuration files must use the .json extension".into());
    }
    let bytes = serde_json::to_vec_pretty(config).map_err(|e| e.to_string())?;
    if bytes.len() > MAX_CONFIG_BYTES as usize {
        return Err("figure configuration exceeds 16 KiB".into());
    }
    localwright_core::write_bytes(path, &bytes).map_err(|e| e.to_string())
}

pub fn run() -> Result<(), String> {
    iced::application("Data Studio — Scientific Figure", App::update, App::view)
        .window_size(iced::Size::new(900.0, 900.0))
        .run_with(|| (App::new(), Task::none()))
        .map_err(|error| error.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use localwright_core::{Job, Request};

    #[test]
    fn figure_config_validates_and_round_trips() {
        let mut config = FigureConfig {
            x: "time".into(),
            y: "response".into(),
            value: "temperature".into(),
            colorbar_label: "Temperature (°C)".into(),
            minimum: "0".into(),
            maximum: "50".into(),
            ..FigureConfig::default()
        };
        config.validate().unwrap();
        let serialized = serde_json::to_vec(&config).unwrap();
        let restored: FigureConfig = serde_json::from_slice(&serialized).unwrap();
        assert_eq!(restored, config);
        assert!(restored.parameters().unwrap().contains("Temperature (°C)"));
        config.palette = "vik".into();
        config.center.clear();
        assert!(config.validate().unwrap_err().contains("center"));
    }

    #[test]
    fn figure_config_rejects_invalid_limits_and_unknown_fields() {
        let mut config = FigureConfig {
            x: "x".into(),
            y: "y".into(),
            value: "v".into(),
            ..FigureConfig::default()
        };
        config.minimum = "2".into();
        config.maximum = "1".into();
        assert!(config.validate().unwrap_err().contains("less than"));
        let json = br#"{"schema_version":1,"x":"x","y":"y","value":"v","palette":"viridis","title":"","x_axis":"","y_axis":"","colorbar_label":"","minimum":"","maximum":"","center":"","x_scale":"linear","y_scale":"linear","width_mm":"210","height_mm":"148","output_format":"svg","unexpected":true}"#;
        assert!(serde_json::from_slice::<FigureConfig>(json).is_err());
    }

    #[test]
    fn figure_config_file_round_trip_is_bounded_and_no_clobber() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("figure.json");
        let config = FigureConfig {
            x: "x".into(),
            y: "y".into(),
            value: "signal".into(),
            ..FigureConfig::default()
        };
        write_config(&path, &config).unwrap();
        assert_eq!(read_config(&path).unwrap(), config);
        assert!(write_config(&path, &FigureConfig::default()).is_err());
    }

    #[test]
    fn schema_picker_exposes_only_numeric_columns() {
        let schema = r#"{"columns":[{"name":"site","type":"categorical"},{"name":"count","type":"int64"},{"name":"reading","type":"float64"},{"name":"active","type":"boolean"},{"name":"id","type":"uint64"}]}"#;
        assert_eq!(
            numeric_columns(schema).unwrap(),
            vec!["count".to_owned(), "reading".to_owned(), "id".to_owned()]
        );
    }

    #[test]
    fn workbench_figure_action_launches_current_executable_with_fixed_argument() {
        let executable = std::env::current_exe().unwrap();
        let command = launch_command(executable.clone());
        assert_eq!(command.get_program(), executable.as_os_str());
        assert_eq!(
            command
                .get_args()
                .map(|argument| argument.to_string_lossy().into_owned())
                .collect::<Vec<_>>(),
            ["--configure-figure"]
        );
    }

    #[test]
    fn configured_window_parameters_execute_existing_svg_and_pdf_renderer() {
        let directory = tempfile::tempdir().unwrap();
        let input = directory.path().join("measurements.csv");
        std::fs::write(
            &input,
            "time,response,temperature\n1,5,10\n2,10,20\n3,8,30\n",
        )
        .unwrap();
        let mut config = FigureConfig {
            x: "time".into(),
            y: "response".into(),
            value: "temperature".into(),
            title: "Response by temperature".into(),
            x_axis: "Time (s)".into(),
            y_axis: "Response".into(),
            colorbar_label: "Temperature (C)".into(),
            minimum: "0".into(),
            maximum: "50".into(),
            ..FigureConfig::default()
        };
        for format in ["svg", "pdf"] {
            config.output_format = format.into();
            let output = directory.path().join(format!("figure.{format}"));
            let result = data_studio::handle(
                Request {
                    operation: "colored-scatter".into(),
                    input: input.clone(),
                    output: output.clone(),
                    parameter: config.parameters().unwrap(),
                    ..Request::default()
                },
                Job::new(),
            )
            .unwrap();
            assert!(result.preview.contains("3 complete cases"));
            let bytes = std::fs::read(&output).unwrap();
            if format == "svg" {
                let svg = String::from_utf8(bytes).unwrap();
                assert!(svg.contains("Temperature (C)"));
                assert_eq!(svg.matches("<circle").count(), 3);
            } else {
                assert!(bytes.starts_with(b"%PDF-"));
            }
            assert!(data_studio::handle(
                Request {
                    operation: "colored-scatter".into(),
                    input: input.clone(),
                    output,
                    parameter: config.parameters().unwrap(),
                    ..Request::default()
                },
                Job::new()
            )
            .is_err());
        }
        assert_eq!(std::fs::read_to_string(input).unwrap().lines().count(), 4);
    }
}
