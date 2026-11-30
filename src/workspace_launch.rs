//! Safe launch helpers for native workspaces opened from the Data Studio workbench.

use std::{
    fs,
    path::{Path, PathBuf},
    process::{Child, Command},
};

pub(crate) fn typed_editor_command(executable: PathBuf, input: &Path) -> Result<Command, String> {
    validate_regular_input(input, &["parquet"], true)?;
    let mut command = Command::new(executable);
    command.arg("--edit-typed").arg(input);
    Ok(command)
}

pub(crate) fn pipeline_editor_command(
    executable: PathBuf,
    input: &Path,
    output: &Path,
) -> Result<Command, String> {
    validate_regular_input(input, &["csv", "tsv", "parquet"], true)?;
    validate_new_output(input, output, &["csv", "tsv", "parquet"])?;
    let mut command = Command::new(executable);
    command
        .arg("--edit-stream-pipeline-from-workbench")
        .arg(input)
        .arg(output);
    Ok(command)
}

pub(crate) fn spawn_command(mut command: Command, label: &str) -> Result<Child, String> {
    command
        .spawn()
        .map_err(|error| format!("Could not launch {label}: {error}"))
}

fn validate_regular_input(
    path: &Path,
    extensions: &[&str],
    require_utf8: bool,
) -> Result<(), String> {
    if path.as_os_str().is_empty() {
        return Err("Choose an input file in the workbench first".into());
    }
    if require_utf8 && path.to_str().is_none() {
        return Err("The typed editor requires a UTF-8 source path".into());
    }
    let extension = path
        .extension()
        .and_then(|extension| extension.to_str())
        .map(str::to_ascii_lowercase);
    if !extension
        .as_deref()
        .is_some_and(|extension| extensions.contains(&extension))
    {
        return Err(format!("Choose a {} input file", extensions.join(", ")));
    }
    let metadata = fs::symlink_metadata(path)
        .map_err(|error| format!("Could not inspect input file {}: {error}", path.display()))?;
    if !metadata.is_file() || metadata.file_type().is_symlink() {
        return Err("Input must be a regular, non-symlink file".into());
    }
    if require_utf8
        && fs::canonicalize(path)
            .ok()
            .and_then(|path| path.into_os_string().into_string().ok())
            .is_none()
    {
        return Err("The canonical typed-editor source path must be UTF-8".into());
    }
    Ok(())
}

fn validate_new_output(input: &Path, output: &Path, extensions: &[&str]) -> Result<(), String> {
    if output.as_os_str().is_empty() {
        return Err("Choose a new output path in the workbench first".into());
    }
    if output.to_str().is_none() {
        return Err("The pipeline editor requires a UTF-8 output path".into());
    }
    let extension = output
        .extension()
        .and_then(|extension| extension.to_str())
        .map(str::to_ascii_lowercase);
    if !extension
        .as_deref()
        .is_some_and(|extension| extensions.contains(&extension))
    {
        return Err(format!(
            "Choose a new {} output path",
            extensions.join(", ")
        ));
    }
    match fs::symlink_metadata(output) {
        Ok(metadata) => {
            let kind = if metadata.file_type().is_symlink() {
                "an existing symlink"
            } else {
                "an existing file"
            };
            return Err(format!(
                "Refusing to overwrite {kind}: {}",
                output.display()
            ));
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => {
            return Err(format!(
                "Could not inspect output destination {}: {error}",
                output.display()
            ));
        }
    }
    let file_name = output
        .file_name()
        .ok_or_else(|| "Output path must include a filename".to_owned())?;
    let parent = output
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    let canonical_parent = fs::canonicalize(parent).map_err(|error| {
        format!(
            "Could not inspect output directory {}: {error}",
            parent.display()
        )
    })?;
    if !canonical_parent.is_dir() {
        return Err("Output parent must be an existing directory".into());
    }
    let intended_output = canonical_parent.join(file_name);
    let canonical_input = fs::canonicalize(input).map_err(|error| error.to_string())?;
    if canonical_input == intended_output {
        return Err("Output must not be the selected source file".into());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::ffi::OsStr;

    fn write_file(path: &Path) {
        fs::write(path, b"fixture").unwrap();
    }

    #[test]
    fn typed_editor_encodes_metacharacters_as_one_path_argument() {
        let directory = tempfile::tempdir().unwrap();
        let input = directory
            .path()
            .join("source with spaces & $(literal).parquet");
        write_file(&input);
        let command = typed_editor_command(PathBuf::from("data-studio"), &input).unwrap();
        assert_eq!(command.get_program(), OsStr::new("data-studio"));
        let arguments = command
            .get_args()
            .map(|argument| argument.to_string_lossy().into_owned())
            .collect::<Vec<_>>();
        assert_eq!(arguments, vec!["--edit-typed", input.to_str().unwrap()]);
    }

    #[test]
    fn pipeline_editor_keeps_selected_paths_as_distinct_arguments() {
        let directory = tempfile::tempdir().unwrap();
        let input = directory.path().join("source spaces $(no-shell).csv");
        let output = directory.path().join("result & new; file.parquet");
        write_file(&input);
        let command =
            pipeline_editor_command(PathBuf::from("data-studio"), &input, &output).unwrap();
        let arguments = command
            .get_args()
            .map(|argument| argument.to_string_lossy().into_owned())
            .collect::<Vec<_>>();
        assert_eq!(
            arguments,
            vec![
                "--edit-stream-pipeline-from-workbench",
                input.to_str().unwrap(),
                output.to_str().unwrap()
            ]
        );
    }

    #[test]
    fn launcher_validation_rejects_missing_wrong_type_and_existing_outputs() {
        let directory = tempfile::tempdir().unwrap();
        let input = directory.path().join("source.csv");
        write_file(&input);
        assert!(typed_editor_command(PathBuf::from("app"), &input)
            .unwrap_err()
            .contains("parquet"));
        assert!(
            pipeline_editor_command(PathBuf::from("app"), &input, Path::new(""))
                .unwrap_err()
                .contains("new output")
        );
        let existing = directory.path().join("existing.csv");
        write_file(&existing);
        assert!(
            pipeline_editor_command(PathBuf::from("app"), &input, &existing)
                .unwrap_err()
                .contains("Refusing to overwrite")
        );
        assert!(
            pipeline_editor_command(PathBuf::from("app"), &input, &input)
                .unwrap_err()
                .contains("Refusing to overwrite")
        );
    }

    #[test]
    fn launcher_failure_is_reported_as_visible_error() {
        let directory = tempfile::tempdir().unwrap();
        let command = Command::new(directory.path().join("missing executable"));
        let error = spawn_command(command, "typed editor").unwrap_err();
        assert!(error.starts_with("Could not launch typed editor:"));
    }
}
