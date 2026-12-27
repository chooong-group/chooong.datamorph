//! Version 1 JSON adapter for a native file run.

use std::{
    path::{Path, PathBuf},
    str::FromStr,
};

use serde::{Deserialize, Deserializer};

use super::{
    ConfigFailure, ConfigLocation, Diagnostics, ExecutionError, FilePipeline, FileSource,
    FileTarget, OutputFormat, SourceChecks, Step, component,
};
use crate::{
    config::{CsvDialect, PIPELINE_SCHEMA_VERSION, TextSchema, config_path, validate_local_path},
    config_file::MAX_CONFIG_BYTES,
    csv::CsvEncoding,
    csv_output::CsvOutputFormat,
    diagnostics::{DiagnosticAction, DiagnosticValue, ErrorAction},
    json_structure::{MAX_JSON_DEPTH, MAX_JSON_NODES},
    parquet::{ParquetSourceLimits, ROW_GROUP_ROWS},
    run_budget::RunLimits,
    text::{
        ColumnType, JsonCellOptions, MAX_TEXT_BATCH_BYTES, NdjsonOptions, source::CsvSourceOptions,
    },
};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    schema_version: u32,
    source: Source,
    steps: Vec<Step>,
    sink: Sink,
    #[serde(default)]
    error_handling: Errors,
    #[serde(default)]
    execution: Execution,
    publication: Option<Publication>,
}

#[derive(Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
enum Format {
    Csv,
    Ndjson,
    Parquet,
}

#[derive(Deserialize)]
#[serde(rename_all = "lowercase")]
enum Nested {
    Reject,
    Json,
}

#[derive(Deserialize)]
#[serde(rename_all = "lowercase")]
enum Unknown {
    Error,
    Ignore,
}

#[derive(Deserialize)]
#[serde(rename_all = "lowercase")]
enum Missing {
    Null,
    Error,
}

#[derive(Deserialize)]
#[serde(rename_all = "lowercase")]
enum Wide {
    Reject,
    String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct TextColumn {
    name: String,
    dtype: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Source {
    format: Format,
    path: String,
    #[serde(default)]
    min_rows: u64,
    max_rows: Option<u64>,
    sha256: Option<String>,
    #[serde(default, deserialize_with = "present")]
    schema: Option<Vec<TextColumn>>,
    #[serde(default, deserialize_with = "present")]
    delimiter: Option<char>,
    #[serde(default, deserialize_with = "present")]
    null_marker: Option<String>,
    #[serde(default, deserialize_with = "present")]
    encoding: Option<String>,
    #[serde(default, deserialize_with = "present")]
    nested: Option<Nested>,
    #[serde(default, deserialize_with = "present")]
    unknown_fields: Option<Unknown>,
    #[serde(default, deserialize_with = "present")]
    missing_fields: Option<Missing>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Sink {
    format: Format,
    path: String,
    #[serde(default)]
    overwrite: bool,
    #[serde(default, deserialize_with = "present")]
    delimiter: Option<char>,
    #[serde(default, deserialize_with = "present")]
    null_marker: Option<String>,
    #[serde(default, deserialize_with = "present")]
    encoding: Option<String>,
    #[serde(default, deserialize_with = "present")]
    nested: Option<Nested>,
    #[serde(default, deserialize_with = "present")]
    bom: Option<bool>,
    #[serde(default, deserialize_with = "present")]
    spreadsheet_safe: Option<bool>,
    #[serde(default, deserialize_with = "present")]
    wide_integers: Option<Wide>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ErrorSink {
    format: Format,
    path: String,
    #[serde(default)]
    overwrite: bool,
}

#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct Errors {
    #[serde(default, deserialize_with = "parse_option_value")]
    action: ErrorAction,
    #[serde(default)]
    include_raw_value: bool,
    sink: Option<ErrorSink>,
    #[serde(default)]
    raw_value_rules: Vec<Rule>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Rule {
    field: String,
    #[serde(deserialize_with = "parse_option_value")]
    action: DiagnosticAction,
    domain: Option<String>,
}

#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct Execution {
    #[serde(default)]
    #[serde(rename = "allow_python_batch")]
    _allow_python_batch: bool,
    #[serde(default, deserialize_with = "present")]
    python_batch_size: Option<usize>,
    #[serde(default)]
    budgets: Budgets,
    scratch_directory: Option<String>,
}

#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct Budgets {
    memory_bytes: Option<u64>,
    cpu_millicores: Option<u64>,
    max_tasks: Option<u64>,
    wall_seconds: Option<u128>,
    max_steps: Option<usize>,
    max_config_bytes: Option<usize>,
    max_parameter_items: Option<usize>,
    max_batch_rows: Option<usize>,
    max_batch_bytes: Option<usize>,
    max_record_bytes: Option<usize>,
    #[serde(default, deserialize_with = "addressable_limit")]
    max_json_depth: Option<usize>,
    max_json_nodes: Option<usize>,
    max_scratch_bytes: Option<u128>,
    max_output_bytes: Option<u128>,
    max_errors: Option<u128>,
}

fn addressable_limit<'de, D: Deserializer<'de>>(value: D) -> Result<Option<usize>, D::Error> {
    Option::<serde_json::Number>::deserialize(value)?
        .map(|number| {
            let digits = number.as_str();
            if !digits.bytes().all(|byte| byte.is_ascii_digit()) {
                return Err(serde::de::Error::custom("expected a nonnegative integer"));
            }
            // A depth beyond the address space cannot constrain an in-memory JSON value.
            Ok(digits.parse().unwrap_or(usize::MAX))
        })
        .transpose()
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Publication {
    manifest: String,
    #[serde(default)]
    overwrite: bool,
}

// These options may be omitted, but an explicitly supplied value must have its declared type.
fn present<'de, D: Deserializer<'de>, T: Deserialize<'de>>(
    value: D,
) -> Result<Option<T>, D::Error> {
    T::deserialize(value).map(Some)
}

fn parse_option_value<'de, D, T>(value: D) -> Result<T, D::Error>
where
    D: Deserializer<'de>,
    T: FromStr,
    T::Err: std::fmt::Display,
{
    String::deserialize(value)?
        .parse()
        .map_err(serde::de::Error::custom)
}

impl FilePipeline {
    /// Load a version 1 pipeline without the Python runtime.
    pub fn from_json(
        data: &[u8],
        base: &Path,
        diagnostic_key: Option<&[u8]>,
    ) -> Result<Self, ExecutionError> {
        if data.len() > MAX_CONFIG_BYTES {
            return Err(ExecutionError::Resource(
                "configuration bytes exceed the limit",
            ));
        }
        let mut decoder = serde_json::Deserializer::from_slice(data);
        let config: Config = serde_path_to_error::deserialize(&mut decoder).map_err(|error| {
            let path = config_path(&error);
            let mut failure = ConfigFailure {
                path,
                step: None,
                plugin: None,
            };
            if let [ConfigLocation::Key(key), ConfigLocation::Index(index), ..] =
                failure.path.as_slice()
                && key == "steps"
                && let Ok(json) = serde_json::from_slice::<serde_json::Value>(data)
                && let Some(step) = json.get("steps").and_then(|steps| steps.get(index))
            {
                let info = |name| {
                    step.get(name)
                        .and_then(serde_json::Value::as_str)
                        .filter(|value| {
                            !value
                                .trim_matches(crate::config::is_config_whitespace)
                                .is_empty()
                        })
                        .map(str::to_owned)
                };
                failure.step = info("id");
                failure.plugin = info("plugin");
            }
            ExecutionError::InvalidConfig(Box::new(failure))
        })?;
        decoder
            .end()
            .map_err(|_| ExecutionError::Configuration("invalid pipeline configuration"))?;
        if config.schema_version != PIPELINE_SCHEMA_VERSION {
            return Err(ExecutionError::Configuration(
                "unsupported pipeline schema version",
            ));
        }
        super::check_step_ids(&config.steps)?;
        let runtime = config.execution;
        if runtime
            .python_batch_size
            .is_some_and(|size| !(1..=65_536).contains(&size))
        {
            return Err(ExecutionError::Configuration(
                "python_batch_size must be between 1 and 65536",
            ));
        }
        let limits = runtime.budgets;
        if [
            limits.max_steps,
            limits.max_config_bytes,
            limits.max_parameter_items,
            limits.max_batch_rows,
            limits.max_batch_bytes,
            limits.max_record_bytes,
            limits.max_json_depth,
            limits.max_json_nodes,
        ]
        .contains(&Some(0))
            || [limits.memory_bytes, limits.cpu_millicores, limits.max_tasks].contains(&Some(0))
            || [
                limits.wall_seconds,
                limits.max_scratch_bytes,
                limits.max_output_bytes,
            ]
            .contains(&Some(0))
        {
            return Err(ExecutionError::Configuration(
                "resource limits must be positive",
            ));
        }
        if limits.max_config_bytes.is_some_and(|max| data.len() > max)
            || limits.max_steps.is_some_and(|max| config.steps.len() > max)
        {
            return Err(ExecutionError::Resource(
                "configuration or step count exceeds the configured limit",
            ));
        }
        let json = JsonCellOptions {
            max_depth: limits.max_json_depth.unwrap_or(MAX_JSON_DEPTH),
            max_nodes: limits.max_json_nodes.unwrap_or(MAX_JSON_NODES),
        };
        if let Some(nodes) = limits.max_parameter_items {
            let parameters = config
                .steps
                .iter()
                .map(|step| &step.params)
                .collect::<Vec<_>>();
            let parameters = serde_json::to_string(&parameters).map_err(component)?;
            crate::json_record::decode(&parameters, json.max_depth, nodes).map_err(|_| {
                ExecutionError::Resource("plugin parameters exceed the configured structure budget")
            })?;
        }
        let action = config.error_handling.action;
        action
            .validate_diagnostics(
                config.error_handling.include_raw_value,
                config.error_handling.sink.is_some(),
                config
                    .error_handling
                    .raw_value_rules
                    .iter()
                    .map(|rule| rule.field.as_str()),
            )
            .map_err(component)?;
        let mut diagnostics = Diagnostics {
            include_raw_value: config.error_handling.include_raw_value,
            ..Diagnostics::default()
        };
        for rule in config.error_handling.raw_value_rules {
            if rule.field.is_empty() || rule.field.contains('\0') {
                return Err(ExecutionError::Configuration(
                    "invalid diagnostic field name",
                ));
            }
            let action = rule.action;
            action
                .validate_domain(rule.domain.as_deref())
                .map_err(component)?;
            let policy = match (action, rule.domain) {
                (DiagnosticAction::Exclude, _) => None,
                (DiagnosticAction::Mask, _) => Some(DiagnosticValue::Mask),
                (DiagnosticAction::Pseudonymize, Some(domain)) => {
                    let prefix = format!(
                        "chooong.datamorph/diagnostics/v1\0{domain}\0{}\0",
                        rule.field
                    )
                    .into_bytes();
                    Some(
                        DiagnosticValue::pseudonymize(prefix, diagnostic_key.unwrap_or_default())
                            .map_err(component)?,
                    )
                }
                (DiagnosticAction::Pseudonymize, None) => unreachable!("validated domain"),
            };
            diagnostics.fields.insert(rule.field, policy);
        }
        let errors = config
            .error_handling
            .sink
            .map(|sink| {
                let format = match sink.format {
                    Format::Parquet => OutputFormat::Parquet,
                    Format::Ndjson => OutputFormat::Ndjson,
                    Format::Csv => {
                        return Err(ExecutionError::Configuration(
                            "diagnostics require Parquet or NDJSON",
                        ));
                    }
                };
                Ok(FileTarget {
                    path: local(base, &sink.path)?,
                    format,
                    overwrite: sink.overwrite,
                })
            })
            .transpose()?;
        let source = local(base, &config.source.path)?;
        let checks = SourceChecks {
            min_rows: config.source.min_rows,
            max_rows: config.source.max_rows,
            sha256: config.source.sha256.clone(),
        };
        if checks.max_rows.is_some_and(|max| max < checks.min_rows)
            || checks.sha256.as_ref().is_some_and(|digest| {
                digest.len() != 64
                    || !digest
                        .bytes()
                        .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
            })
        {
            return Err(ExecutionError::Configuration("invalid source checks"));
        }
        let parquet_limits = ParquetSourceLimits::default();
        let format = config.source.bind(json, parquet_limits)?;
        let sink = config.sink.bind(base)?;
        let support = super::files::HostLimits {
            memory_bytes: limits.memory_bytes,
            cpu_millicores: limits.cpu_millicores,
            max_tasks: limits.max_tasks,
        };
        let scratch_directory = runtime
            .scratch_directory
            .as_deref()
            .map(|path| local(base, path))
            .transpose()?;
        let publication = config
            .publication
            .map(|publication| {
                Ok::<_, ExecutionError>(super::files::GenerationTarget {
                    manifest: local(base, &publication.manifest)?,
                    overwrite: publication.overwrite,
                })
            })
            .transpose()?;
        let max_complete_table_bytes = limits
            .memory_bytes
            .and_then(|limit| usize::try_from(limit).ok())
            .or_else(|| checks.max_rows.map(|_| parquet_limits.max_group_bytes));
        Ok(Self {
            source,
            format,
            checks,
            steps: config.steps,
            sink,
            errors,
            action,
            diagnostics,
            limits: RunLimits {
                wall_seconds: limits.wall_seconds,
                scratch_bytes: limits.max_scratch_bytes,
                output_bytes: limits.max_output_bytes,
                errors: limits.max_errors,
            },
            record_bytes: limits.max_record_bytes,
            batch_rows: limits
                .max_batch_rows
                .unwrap_or(ROW_GROUP_ROWS)
                .min(ROW_GROUP_ROWS),
            batch_bytes: limits
                .max_batch_bytes
                .unwrap_or(MAX_TEXT_BATCH_BYTES)
                .min(MAX_TEXT_BATCH_BYTES),
            max_complete_table_bytes,
            host_limits: support,
            scratch_directory,
            publication,
        })
    }
}

fn local(base: &Path, value: &str) -> Result<PathBuf, ExecutionError> {
    validate_local_path(value).map_err(component)?;
    Ok(base.join(value))
}

fn csv_dialect(
    delimiter: Option<char>,
    null_marker: Option<String>,
) -> Result<CsvDialect, ExecutionError> {
    CsvDialect::new(
        delimiter.unwrap_or(','),
        null_marker.unwrap_or_else(|| "\\N".to_owned()),
    )
    .map_err(component)
}

impl Source {
    fn bind(
        self,
        json: JsonCellOptions,
        parquet: ParquetSourceLimits,
    ) -> Result<FileSource, ExecutionError> {
        let csv_options = self.delimiter.is_some()
            || self.null_marker.is_some()
            || self.encoding.is_some()
            || self.nested.is_some();
        let ndjson_options = self.unknown_fields.is_some() || self.missing_fields.is_some();
        if self.format != Format::Csv && csv_options
            || self.format != Format::Ndjson && ndjson_options
        {
            return Err(ExecutionError::Configuration(
                "source format options do not match the selected format",
            ));
        }
        if self.format == Format::Parquet {
            if self.schema.is_some() {
                return Err(ExecutionError::Configuration(
                    "Parquet source schema comes from the file",
                ));
            }
            return Ok(FileSource::Parquet(parquet));
        }
        let schema = self
            .schema
            .ok_or(ExecutionError::Configuration(
                "text source requires a schema",
            ))?
            .into_iter()
            .map(|column| {
                if column.name.contains('\0') {
                    return Err(ExecutionError::Configuration("invalid text column name"));
                }
                let dtype = ColumnType::from_name(&column.dtype).ok_or_else(|| {
                    ExecutionError::Schema(format!(
                        "column '{}': unsupported text type",
                        column.name
                    ))
                })?;
                Ok((column.name, dtype))
            })
            .collect::<Result<Vec<_>, _>>()?;
        let schema = TextSchema::new(schema).map_err(component)?;
        if self.format == Format::Csv {
            let options = CsvSourceOptions {
                dialect: csv_dialect(self.delimiter, self.null_marker)?,
                encoding: self
                    .encoding
                    .as_deref()
                    .map(CsvEncoding::from_str)
                    .transpose()
                    .map_err(component)?
                    .unwrap_or(CsvEncoding::Utf8),
                json: matches!(self.nested, Some(Nested::Json)).then_some(json),
            };
            return Ok(FileSource::Csv { schema, options });
        }
        Ok(FileSource::Ndjson {
            schema,
            options: NdjsonOptions {
                limits: json,
                missing_fields_error: matches!(self.missing_fields, Some(Missing::Error)),
                ignore_unknown_fields: matches!(self.unknown_fields, Some(Unknown::Ignore)),
            },
        })
    }
}

impl Sink {
    fn bind(self, base: &Path) -> Result<FileTarget, ExecutionError> {
        let csv_options = self.delimiter.is_some()
            || self.null_marker.is_some()
            || self.encoding.is_some()
            || self.nested.is_some()
            || self.bom.is_some()
            || self.spreadsheet_safe.is_some();
        if self.format != Format::Csv && csv_options
            || self.format != Format::Parquet && self.wide_integers.is_some()
        {
            return Err(ExecutionError::Configuration(
                "sink format options do not match the selected format",
            ));
        }
        let format = match self.format {
            Format::Csv => OutputFormat::Csv(
                CsvOutputFormat {
                    dialect: csv_dialect(self.delimiter, self.null_marker)?,
                    encoding: self
                        .encoding
                        .as_deref()
                        .map(CsvEncoding::from_str)
                        .transpose()
                        .map_err(component)?
                        .unwrap_or(CsvEncoding::Utf8),
                    bom: self.bom.unwrap_or(false),
                    spreadsheet_safe: self.spreadsheet_safe.unwrap_or(false),
                },
                matches!(self.nested, Some(Nested::Json)),
            ),
            Format::Ndjson => OutputFormat::Ndjson,
            Format::Parquet if matches!(self.wide_integers, Some(Wide::String)) => {
                OutputFormat::ParquetWideStrings
            }
            Format::Parquet => OutputFormat::Parquet,
        };
        Ok(FileTarget {
            path: local(base, &self.path)?,
            format,
            overwrite: self.overwrite,
        })
    }
}
