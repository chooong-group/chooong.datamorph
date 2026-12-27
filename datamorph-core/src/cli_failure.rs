use std::{io, path::PathBuf, process::ExitCode};

use crate::{
    config_file::ConfigFileError,
    csv::CsvError,
    csv_output::CsvWriteError,
    execution::{ConfigLocation, ExecutionError},
    json_record::JsonErrorKind,
    native_plugins::NativePluginError,
    ndjson::{NdjsonError, NdjsonWriteError},
    parquet::CheckpointReadError,
    run_budget::{Interruption, RunBudgetError},
    text::source::{SourceIssue, TextSourceError},
};
use serde::Serialize;

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Exit {
    Failed = 1,
    Configuration = 2,
    Rejected = 3,
    Publication = 4,
    Interrupted = 130,
    Terminated = 143,
}

impl From<Exit> for ExitCode {
    fn from(value: Exit) -> Self {
        Self::from(value as u8)
    }
}

#[derive(Clone, Copy, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Operation {
    Configure,
    Compile,
    ReadSource,
    Run,
    WriteOutput,
    Publish,
    Recover,
}

#[derive(Serialize)]
pub struct Failure {
    #[serde(skip)]
    pub exit: Exit,
    code: std::borrow::Cow<'static, str>,
    message: &'static str,
    operation: Option<Operation>,
    record_index: Option<u64>,
    field: Option<String>,
    step_id: Option<String>,
    plugin_id: Option<String>,
    path: Option<PathBuf>,
    published_output: Option<PathBuf>,
    config_path: Option<Vec<ConfigLocation>>,
}

pub type CliResult<T> = Result<T, Box<Failure>>;

impl Failure {
    pub fn new(exit: Exit, code: &'static str, operation: Option<Operation>) -> Box<Self> {
        Box::new(Self {
            exit,
            code: code.into(),
            message: match (exit, code) {
                (_, "USAGE_ERROR") => "invalid arguments; use --help for the command syntax",
                (_, "CLI_OUTPUT_ERROR") => "could not write the CLI response",
                (_, "PYTHON_RUNTIME_UNAVAILABLE") => {
                    "set DATAMORPH_PYTHON to the absolute path of a Python interpreter with DataMorph installed"
                }
                (_, "EDI_DIRECTORY_INVALID" | "EDI_DIRECTORY_VERSION_UNSUPPORTED") => {
                    "the EDIFACT directory could not be loaded"
                }
                (Exit::Configuration, _) => "the configuration or command could not be used",
                (Exit::Rejected, _) => "a pipeline rule rejected the run",
                (Exit::Publication, _) => "publication or recovery failed",
                (Exit::Failed, _) => "a DataMorph operation failed",
                (Exit::Interrupted, _) => "received keyboard interrupt",
                (Exit::Terminated, _) => "received SIGTERM",
            },
            operation,
            record_index: None,
            field: None,
            step_id: None,
            plugin_id: None,
            path: None,
            published_output: None,
            config_path: None,
        })
    }

    pub fn interrupted(reason: Interruption) -> Box<Self> {
        let exit = match reason {
            Interruption::Keyboard => Exit::Interrupted,
            Interruption::Terminate => Exit::Terminated,
        };
        Self::new(exit, "INTERRUPTED", None)
    }

    pub fn usage() -> Box<Self> {
        Self::new(Exit::Configuration, "USAGE_ERROR", None)
    }

    #[cfg(unix)]
    pub fn cleanup_io() -> Box<Self> {
        let mut failure = Self::new(Exit::Failed, "IO_ERROR", None);
        failure.message = "local file operation failed";
        failure
    }

    pub fn configuration() -> Box<Self> {
        Self::new(
            Exit::Configuration,
            "CONFIGURATION_ERROR",
            Some(Operation::Configure),
        )
    }

    pub fn io(
        error: &io::Error,
        exit: Exit,
        operation: Option<Operation>,
        path: Option<PathBuf>,
    ) -> Box<Self> {
        let code = match error.kind() {
            io::ErrorKind::NotFound => "FILE_NOT_FOUND",
            io::ErrorKind::PermissionDenied => "FILE_ACCESS_DENIED",
            _ => "IO_ERROR",
        };
        let mut failure = Self::new(exit, code, operation);
        failure.path = path;
        failure
    }

    pub fn config_file(error: &ConfigFileError, path: PathBuf, limit_exit: Exit) -> Box<Self> {
        match error {
            ConfigFileError::Open(error) | ConfigFileError::Read(error) => Self::io(
                error,
                Exit::Configuration,
                Some(Operation::Configure),
                Some(path),
            ),
            ConfigFileError::Limit => Self::new(limit_exit, "RESOURCE_LIMIT", None),
            ConfigFileError::NotRegular | ConfigFileError::ShortKey => Self::configuration(),
        }
    }

    pub fn execution(error: ExecutionError, phase: Operation, exit: Exit) -> Box<Self> {
        match error {
            ExecutionError::Configuration(_) => Self::configuration(),
            ExecutionError::InvalidConfig(context) | ExecutionError::DuplicateStep(context) => {
                let mut failure = Self::configuration();
                failure.config_path = Some(context.path);
                failure.step_id = context.step;
                failure.plugin_id = context.plugin;
                failure
            }
            #[cfg(unix)]
            ExecutionError::InvalidPathRoots(_) => Self::new(
                Exit::Configuration,
                "PATH_POLICY_ERROR",
                Some(Operation::Configure),
            ),
            ExecutionError::Resource(_) | ExecutionError::SourceMaxRows { .. } => {
                Self::new(exit, "RESOURCE_LIMIT", Some(phase))
            }
            ExecutionError::Schema(_) => Self::new(exit, "SCHEMA_ERROR", None),
            ExecutionError::CsvNullCollision { field, .. } => {
                let mut failure = Self::new(exit, "SCHEMA_ERROR", Some(Operation::WriteOutput));
                failure.field = Some(field);
                failure
            }
            ExecutionError::Source(_) | ExecutionError::SourceMinRows { .. } => {
                Self::new(exit, "SOURCE_ERROR", Some(Operation::ReadSource))
            }
            ExecutionError::SourceIo { path, error } => {
                Self::io(&error, exit, Some(Operation::ReadSource), Some(path))
            }
            ExecutionError::SourceChanged(_) => Self::new(exit, "SOURCE_CHANGED", Some(phase)),
            ExecutionError::InvalidSourceValue {
                record_index,
                field,
                ..
            } => {
                let mut failure =
                    Self::new(Exit::Failed, SourceIssue::CODE, Some(Operation::ReadSource));
                failure.record_index = Some(record_index);
                failure.field = Some(field);
                failure
            }
            ExecutionError::Aborted(event) => {
                let mut failure =
                    Self::new(Exit::Rejected, SourceIssue::CODE, Some(Operation::Run));
                failure.code = event.code.into();
                failure.record_index = Some(event.record_index);
                failure.field = event.field;
                failure.step_id = Some(event.step_id);
                failure.plugin_id = Some(event.plugin);
                failure
            }
            ExecutionError::Plugin {
                step,
                plugin,
                index,
                cause,
            } => {
                let validating = matches!(phase, Operation::Compile);
                let mut failure = Self::new(
                    exit,
                    if validating {
                        "STEP_VALIDATION_ERROR"
                    } else {
                        "PLUGIN_EXECUTION_ERROR"
                    },
                    Some(phase),
                );
                failure.step_id = Some(step);
                failure.plugin_id = Some(plugin);
                if validating {
                    let mut path = vec![
                        ConfigLocation::Key("steps".to_owned()),
                        ConfigLocation::Index(index),
                    ];
                    match cause {
                        NativePluginError::UnknownPlugin => {
                            path.push(ConfigLocation::Key("plugin".to_owned()))
                        }
                        NativePluginError::InvalidOutput => {
                            path.push(ConfigLocation::Key("output".to_owned()))
                        }
                        NativePluginError::Roles { .. } => {
                            path.push(ConfigLocation::Key("inputs".to_owned()))
                        }
                        NativePluginError::InvalidParameters => {
                            path.push(ConfigLocation::Key("params".to_owned()))
                        }
                        NativePluginError::ParametersNotEmpty(name) => {
                            path.push(ConfigLocation::Key("params".to_owned()));
                            path.push(ConfigLocation::Key(name));
                        }
                        NativePluginError::InvalidParameterPath(locations)
                        | NativePluginError::MissingParameter(locations) => {
                            path.push(ConfigLocation::Key("params".to_owned()));
                            path.extend(locations);
                        }
                        NativePluginError::InvalidParameter { name, .. } => {
                            path.push(ConfigLocation::Key("params".to_owned()));
                            if let Some(name) = name {
                                path.push(ConfigLocation::Key(name.to_owned()));
                            }
                        }
                        _ => {}
                    }
                    failure.config_path = Some(path);
                }
                failure
            }
            ExecutionError::NullIssue { step, plugin, .. } => {
                let mut failure = Self::new(exit, "PLUGIN_EXECUTION_ERROR", Some(phase));
                failure.step_id = Some(step);
                failure.plugin_id = Some(plugin);
                failure
            }
            ExecutionError::Io(error) => Self::io(&error, exit, Some(phase), None),
            ExecutionError::Publication { path, cause } => {
                let code = if publication_conflict(&cause) {
                    "PUBLICATION_CONFLICT"
                } else {
                    "PUBLICATION_IO_ERROR"
                };
                let mut failure = Self::new(Exit::Publication, code, Some(Operation::Publish));
                failure.path = Some(path);
                failure
            }
            ExecutionError::PartialPublication { path, output, .. } => {
                let mut failure = Self::new(
                    Exit::Publication,
                    "PARTIAL_PUBLICATION",
                    Some(Operation::Publish),
                );
                failure.path = Some(path);
                failure.published_output = Some(output);
                failure
            }
            ExecutionError::PublicationDurability(_) => Self::new(
                Exit::Publication,
                "PUBLICATION_DURABILITY_ERROR",
                Some(Operation::Publish),
            ),
            ExecutionError::Component(error) => component(error.as_ref(), phase, exit),
        }
    }

    #[cfg(unix)]
    pub fn recover(error: ExecutionError, path: PathBuf) -> Box<Self> {
        use crate::publication::PublicationReadError;
        if let ExecutionError::Component(component) = &error
            && let Some(PublicationReadError::Open { error, .. } | PublicationReadError::Io(error)) =
                component.downcast_ref()
            && matches!(
                error.kind(),
                io::ErrorKind::NotFound | io::ErrorKind::PermissionDenied
            )
        {
            return Self::io(error, Exit::Failed, Some(Operation::Recover), Some(path));
        }
        Self::new(
            Exit::Publication,
            "PUBLICATION_INTEGRITY_ERROR",
            Some(Operation::Recover),
        )
    }
}

fn publication_conflict(error: &ExecutionError) -> bool {
    if let ExecutionError::Io(error) = error {
        return error.kind() == io::ErrorKind::AlreadyExists;
    }
    #[cfg(unix)]
    if let ExecutionError::Component(error) = error
        && let Some(
            crate::publication::PublicationReadError::Open { error, .. }
            | crate::publication::PublicationReadError::Io(error),
        ) = error.downcast_ref()
    {
        return error.kind() == io::ErrorKind::AlreadyExists;
    }
    false
}

fn component(
    error: &(dyn std::error::Error + 'static),
    phase: Operation,
    exit: Exit,
) -> Box<Failure> {
    if let Some(error) = error.downcast_ref::<TextSourceError>() {
        return source(error, exit);
    }
    if let Some(error) = error.downcast_ref::<RunBudgetError>() {
        if let RunBudgetError::Interrupted(reason) = error {
            return Failure::interrupted(*reason);
        }
        if let RunBudgetError::Stat { path, error } = error {
            return Failure::io(error, exit, Some(phase), Some(path.clone()));
        }
        return Failure::new(exit, "RESOURCE_LIMIT", Some(phase));
    }
    if let Some(error) = error.downcast_ref::<CheckpointReadError>() {
        return match error {
            CheckpointReadError::Io(error) => Failure::io(error, exit, Some(phase), None),
            CheckpointReadError::Limit => Failure::new(exit, "RESOURCE_LIMIT", Some(phase)),
            _ => Failure::new(exit, "SCHEMA_ERROR", Some(phase)),
        };
    }
    if let Some(error) = error.downcast_ref::<CsvWriteError>() {
        return match error {
            CsvWriteError::Io(error) => {
                Failure::io(error, exit, Some(Operation::WriteOutput), None)
            }
            CsvWriteError::RecordLimit { record_index, .. } => {
                let mut failure =
                    Failure::new(exit, "RESOURCE_LIMIT", Some(Operation::WriteOutput));
                failure.record_index = *record_index;
                failure
            }
            CsvWriteError::InvalidBom | CsvWriteError::UnsafeNullMarker => Failure::configuration(),
            _ => Failure::new(exit, "SCHEMA_ERROR", Some(phase)),
        };
    }
    if let Some(error) = error.downcast_ref::<NdjsonWriteError>() {
        return match error {
            NdjsonWriteError::Io(error) => {
                Failure::io(error, exit, Some(Operation::WriteOutput), None)
            }
            NdjsonWriteError::Limit(limit) => {
                let mut failure =
                    Failure::new(exit, "RESOURCE_LIMIT", Some(Operation::WriteOutput));
                failure.record_index = Some(limit.record_index);
                failure
            }
            NdjsonWriteError::InvalidBatch => Failure::new(exit, "SCHEMA_ERROR", Some(phase)),
        };
    }
    if let Some(error) = error.downcast_ref::<io::Error>() {
        return Failure::io(error, exit, Some(phase), None);
    }
    if matches!(phase, Operation::Configure) {
        return Failure::configuration();
    }
    Failure::new(exit, "EXECUTION_ERROR", Some(phase))
}

fn source(error: &TextSourceError, exit: Exit) -> Box<Failure> {
    let (index, code) = match error {
        TextSourceError::Csv {
            cause: CsvError::Io(error),
            ..
        }
        | TextSourceError::Ndjson {
            cause: NdjsonError::Io(error),
            ..
        } => {
            return Failure::io(error, exit, Some(Operation::ReadSource), None);
        }
        TextSourceError::Csv {
            index,
            cause: CsvError::RecordLimit(_),
            ..
        } => (*index, "SOURCE_RESOURCE_LIMIT"),
        TextSourceError::Ndjson {
            index,
            cause: NdjsonError::RecordLimit(_),
        }
        | TextSourceError::ExpandedRecord(index) => (Some(*index), "SOURCE_RESOURCE_LIMIT"),
        TextSourceError::Json { index, cause, .. }
            if matches!(
                cause.kind,
                JsonErrorKind::StructureLimit | JsonErrorKind::NativeDepth
            ) =>
        {
            (Some(*index), "SOURCE_RESOURCE_LIMIT")
        }
        TextSourceError::Csv { index, .. } => (*index, "SOURCE_STRUCTURE_INVALID"),
        TextSourceError::Ndjson { index, .. }
        | TextSourceError::Json { index, .. }
        | TextSourceError::ExpectedObject(index)
        | TextSourceError::UnknownKey(index)
        | TextSourceError::Compatibility(index) => (Some(*index), "SOURCE_STRUCTURE_INVALID"),
        TextSourceError::Value(issue) => (Some(issue.record_index), SourceIssue::CODE),
        _ => (None, "SOURCE_ERROR"),
    };
    let mut failure = Failure::new(exit, code, Some(Operation::ReadSource));
    failure.record_index = index;
    failure
}
