//! Native execution of compiled steps with ordered diagnostics and bounded checkpoints.

use std::{
    collections::BTreeMap,
    fmt,
    fs::{self, File},
    io,
    path::Path,
};

use polars_arrow::{
    array::{Array, PrimitiveArray, StructArray},
    bitmap::{Bitmap, BitmapBuilder},
    compute::{aggregate::estimated_bytes_size, concatenate::concatenate},
    datatypes::{ArrowDataType, Field},
};
use serde::Deserialize;

use crate::{
    config::{first_duplicate, is_config_whitespace},
    diagnostics::{DiagnosticValue, ErrorAction},
    native_plugins::{BoundPlugin, NativeIssue, NativePluginError, NativePlugins},
    parquet::{CheckpointReader, ParquetBatchWriter, ROW_GROUP_ROWS},
    run_budget::RunBudget,
    text::source::{SourceBatch, SourceIssue},
};

pub use crate::config::ConfigLocation;

mod config;
mod files;

#[cfg(unix)]
pub use files::{PublicationArtifact, PublicationManifest};

pub use files::{
    FilePipeline, FilePlan, FileReport, FileSource, FileTarget, GenerationTarget, HostLimits,
    OutputFormat, SourceChecks,
};

#[derive(Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct Step {
    pub id: String,
    pub plugin: String,
    #[serde(default)]
    pub inputs: BTreeMap<String, String>,
    #[serde(default)]
    pub params: serde_json::Map<String, serde_json::Value>,
    pub output: Option<String>,
}

#[derive(Default)]
pub struct Diagnostics {
    pub include_raw_value: bool,
    pub fields: BTreeMap<String, Option<DiagnosticValue>>,
}

impl Diagnostics {
    fn render(&self, field: &str, value: &str) -> Option<String> {
        match self.fields.get(field) {
            Some(policy) => policy.as_ref().map(|policy| policy.render(value)),
            None if self.include_raw_value => Some(DiagnosticValue::Include.render(value)),
            None => None,
        }
    }
}

#[derive(Debug, serde::Serialize)]
pub struct DiagnosticEvent {
    pub record_index: u64,
    pub step_id: String,
    pub plugin: String,
    pub code: String,
    pub message: String,
    pub field: Option<String>,
    pub raw_value: Option<String>,
}

#[derive(Default, Clone, Debug, serde::Deserialize, serde::Serialize)]
pub struct Report {
    pub input_rows: u64,
    pub output_rows: u64,
    pub rejected_rows: u64,
    pub duplicate_rows_removed: u64,
    pub error_count: u64,
    pub error_counts_by_code: BTreeMap<String, u64>,
}

#[derive(Debug)]
pub struct ConfigFailure {
    pub path: Vec<ConfigLocation>,
    pub step: Option<String>,
    pub plugin: Option<String>,
}

fn check_step_ids(steps: &[Step]) -> Result<(), ExecutionError> {
    if let Some(index) = first_duplicate(steps.iter().map(|step| step.id.as_str())) {
        let step = &steps[index];
        return Err(ExecutionError::DuplicateStep(Box::new(ConfigFailure {
            path: vec![
                ConfigLocation::Key("steps".into()),
                ConfigLocation::Index(index),
                ConfigLocation::Key("id".into()),
            ],
            step: Some(step.id.clone()),
            plugin: Some(step.plugin.clone()),
        })));
    }
    Ok(())
}

#[derive(Debug)]
pub enum ExecutionError {
    Configuration(&'static str),
    InvalidConfig(Box<ConfigFailure>),
    DuplicateStep(Box<ConfigFailure>),
    #[cfg(unix)]
    InvalidPathRoots(crate::path_policy::PathPolicyError),
    SourceChanged(&'static str),
    Source(&'static str),
    SourceMinRows {
        actual: u64,
        minimum: u64,
    },
    SourceMaxRows {
        maximum: u64,
    },
    InvalidSourceValue {
        record_index: u64,
        field: String,
        dtype: ArrowDataType,
    },
    CsvNullCollision {
        field: String,
        dtype: ArrowDataType,
    },
    Aborted(Box<DiagnosticEvent>),
    NullIssue {
        step: String,
        plugin: String,
        code: String,
    },
    Plugin {
        step: String,
        plugin: String,
        index: usize,
        cause: NativePluginError,
    },
    Resource(&'static str),
    Schema(String),
    Io(io::Error),
    SourceIo {
        path: std::path::PathBuf,
        error: io::Error,
    },
    Publication {
        path: std::path::PathBuf,
        cause: Box<ExecutionError>,
    },
    PartialPublication {
        output: std::path::PathBuf,
        path: std::path::PathBuf,
        cause: Box<ExecutionError>,
    },
    PublicationDurability(Box<ExecutionError>),
    Component(Box<dyn std::error::Error + Send + Sync>),
}

impl fmt::Display for ExecutionError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Configuration(message)
            | Self::Resource(message)
            | Self::Source(message)
            | Self::SourceChanged(message) => formatter.write_str(message),
            Self::SourceMinRows { actual, minimum } => {
                write!(
                    formatter,
                    "source has {actual} rows, below min_rows={minimum}"
                )
            }
            Self::SourceMaxRows { maximum } => {
                write!(formatter, "source rows exceeds the budget of {maximum}")
            }
            Self::Schema(message) => formatter.write_str(message),
            Self::InvalidConfig(_) => formatter.write_str("invalid pipeline configuration"),
            Self::DuplicateStep(_) => formatter.write_str("duplicate pipeline step ID"),
            #[cfg(unix)]
            Self::InvalidPathRoots(error) => error.fmt(formatter),
            Self::InvalidSourceValue {
                record_index,
                field,
                dtype,
            } => write!(
                formatter,
                "record {}, column '{}' ({}): {}",
                u128::from(*record_index) + 1,
                field,
                crate::dtypes::dtype_name(dtype),
                match dtype {
                    ArrowDataType::Utf8 | ArrowDataType::LargeUtf8 | ArrowDataType::Utf8View =>
                        "expected a string",
                    _ => "value does not match the declared type",
                }
            ),
            Self::CsvNullCollision { field, dtype } => write!(
                formatter,
                "CSV output column '{}' ({}): value collides with the null marker",
                field,
                crate::dtypes::dtype_name(dtype)
            ),
            Self::Aborted(event) => write!(formatter, "{}: {}", event.code, event.message),
            Self::NullIssue { step, plugin, code } => write!(
                formatter,
                "step '{step}', plugin '{plugin}': issue '{code}' produced a null mask value"
            ),
            Self::Plugin { step, cause, .. } => write!(formatter, "step {step:?}: {cause}"),
            Self::Publication { cause, .. } => fmt::Display::fmt(cause, formatter),
            Self::PartialPublication { cause, .. } => write!(
                formatter,
                "result published; diagnostics publication failed: {cause}"
            ),
            Self::PublicationDurability(error) => write!(
                formatter,
                "manifest is visible; directory sync failed: {error}"
            ),
            Self::Io(error) | Self::SourceIo { error, .. } => fmt::Display::fmt(error, formatter),
            Self::Component(error) => fmt::Display::fmt(error, formatter),
        }
    }
}

impl std::error::Error for ExecutionError {}

impl From<io::Error> for ExecutionError {
    fn from(error: io::Error) -> Self {
        Self::Io(error)
    }
}

pub(crate) fn component(error: impl std::error::Error + Send + Sync + 'static) -> ExecutionError {
    ExecutionError::Component(Box::new(error))
}

struct CompiledStep {
    id: String,
    plugin_id: String,
    output: Option<String>,
    index: usize,
    plugin: PlanPlugin,
    identity: Option<String>,
    output_schema: StructArray,
}

pub(crate) enum PlanPlugin {
    Native(BoundPlugin),
    #[cfg(feature = "ai-gate")]
    Ai(Box<crate::ai_gate::AiColumnStep>),
    #[cfg(feature = "python")]
    Host {
        kernel: Box<HostKernel>,
        batch_independent: bool,
    },
}

#[cfg(feature = "python")]
type HostKernel = dyn Fn(&StructArray) -> Result<crate::native_plugins::NativeResult, NativePluginError>
    + Send
    + Sync;

impl PlanPlugin {
    fn is_native_streaming(&self) -> bool {
        matches!(self, Self::Native(plugin) if !plugin.requires_complete_table() && !plugin.removes_rows())
    }

    fn requires_complete_table(&self) -> bool {
        match self {
            Self::Native(plugin) => plugin.requires_complete_table(),
            #[cfg(feature = "ai-gate")]
            Self::Ai(_) => false,
            #[cfg(feature = "python")]
            Self::Host {
                batch_independent, ..
            } => !batch_independent,
        }
    }

    fn complete_table_limit(&self, configured: Option<usize>) -> Option<usize> {
        match self {
            Self::Native(_) => configured,
            #[cfg(feature = "ai-gate")]
            Self::Ai(_) => None,
            #[cfg(feature = "python")]
            Self::Host { .. } => {
                Some(configured.unwrap_or_else(|| {
                    crate::parquet::ParquetSourceLimits::default().max_group_bytes
                }))
            }
        }
    }

    fn removes_rows(&self) -> bool {
        matches!(self, Self::Native(plugin) if plugin.removes_rows())
    }

    fn apply_step(
        &self,
        batch: &StructArray,
        output: Option<&str>,
    ) -> Result<(StructArray, Vec<NativeIssue>), NativePluginError> {
        match self {
            Self::Native(plugin) => plugin.apply_step(batch, output),
            #[cfg(feature = "ai-gate")]
            Self::Ai(step) if batch.is_empty() => crate::native_plugins::expression_output(
                batch,
                &step.settings.output_column,
                crate::native_plugins::NativeResult {
                    value: polars_arrow::array::new_empty_array(step.output_dtype()),
                    issues: Vec::new(),
                },
            ),
            #[cfg(feature = "ai-gate")]
            Self::Ai(_) => Err(NativePluginError::InvalidOutput),
            #[cfg(feature = "python")]
            Self::Host { kernel, .. } => {
                let name = output
                    .filter(|name| !name.trim().is_empty())
                    .ok_or(NativePluginError::InvalidOutput)?;
                crate::native_plugins::expression_output(batch, name, kernel(batch)?)
            }
        }
    }
}

/// An ordered, bound step with its configured output, if it produces one column.
pub struct PlannedStep<'a> {
    pub id: &'a str,
    pub plugin: &'a str,
    pub output: Option<&'a str>,
}

pub struct ExecutionPlan {
    steps: Vec<CompiledStep>,
    input_schema: StructArray,
    output_schema: StructArray,
}

fn empty(schema: Vec<Field>) -> StructArray {
    let columns = schema
        .iter()
        .map(|field| polars_arrow::array::new_empty_array(field.dtype().clone()))
        .collect();
    StructArray::new(ArrowDataType::Struct(schema), 0, columns, None)
}

fn plugin_error(
    step: &str,
    plugin: &str,
    index: usize,
    cause: NativePluginError,
) -> ExecutionError {
    ExecutionError::Plugin {
        step: step.to_owned(),
        plugin: plugin.to_owned(),
        index,
        cause,
    }
}

impl ExecutionPlan {
    pub(crate) fn streams_abort(&self, action: ErrorAction, limits_scratch: bool) -> bool {
        action == ErrorAction::Abort
            && !limits_scratch
            && self
                .steps
                .iter()
                .all(|step| step.plugin.is_native_streaming())
    }

    fn stages(&self, merge_reject: bool) -> impl Iterator<Item = (usize, &[CompiledStep])> {
        let mut start = 0;
        self.steps
            .iter()
            .enumerate()
            .filter_map(move |(position, step)| {
                if merge_reject
                    && let Some(next) = self.steps.get(position + 1)
                    && let PlanPlugin::Native(plugin) = &step.plugin
                    && !plugin.manifest().emits_issues()
                    && step.plugin.is_native_streaming()
                    && next.plugin.is_native_streaming()
                {
                    return None;
                }
                let steps = &self.steps[start..=position];
                start = position + 1;
                Some((position, steps))
            })
    }

    pub(crate) fn checkpoint_steps(
        &self,
        merge_reject: bool,
    ) -> impl Iterator<Item = (usize, &str)> {
        self.stages(merge_reject)
            .filter(|(position, _)| *position + 1 < self.steps.len())
            .map(|(position, _)| (position, self.steps[position].id.as_str()))
    }

    pub fn compile(
        plugins: &NativePlugins,
        source: &[Field],
        steps: &[Step],
    ) -> Result<Self, ExecutionError> {
        Self::compile_with(plugins, source, steps, |_, _, _| Ok(None))
    }

    pub(crate) fn compile_with(
        plugins: &NativePlugins,
        source: &[Field],
        steps: &[Step],
        mut bind_host: impl FnMut(
            usize,
            &Step,
            &StructArray,
        ) -> Result<Option<PlanPlugin>, NativePluginError>,
    ) -> Result<Self, ExecutionError> {
        let blank = |name: &str| name.trim_matches(is_config_whitespace).is_empty();
        if source.is_empty()
            || first_duplicate(source.iter().map(|field| field.name.as_str())).is_some()
        {
            return Err(ExecutionError::Configuration(
                "source columns must be nonempty and distinct",
            ));
        }
        if steps
            .iter()
            .any(|step| blank(&step.id) || blank(&step.plugin))
        {
            return Err(ExecutionError::Configuration(
                "pipeline steps require distinct, nonempty IDs and a plugin",
            ));
        }
        check_step_ids(steps)?;
        let input_schema = empty(source.to_vec());
        let mut schema = input_schema.clone();
        let mut compiled = Vec::with_capacity(steps.len());
        for (index, step) in steps.iter().enumerate() {
            let step_error = |error| plugin_error(&step.id, &step.plugin, index, error);
            let bind = |fields: &[Field]| {
                plugins
                    .bind(&step.plugin, &step.inputs, &step.params, fields)
                    .map(PlanPlugin::Native)
                    .map_err(step_error)
            };
            let mut plugin = match bind_host(index, step, &schema).map_err(step_error)? {
                Some(plugin) => plugin,
                None => bind(schema.fields())?,
            };
            let (mut output, _) = plugin
                .apply_step(&schema, step.output.as_deref())
                .map_err(|error| plugin_error(&step.id, &step.plugin, index, error))?;
            if output.fields().is_empty() {
                return Err(ExecutionError::Configuration(
                    "a native step must retain at least one column",
                ));
            }
            let identity = if plugin.removes_rows() {
                let name = next_index(schema.fields());
                let (indexed, _) = attach_index(&schema, PrimitiveArray::from_vec(vec![]), &name)?;
                plugin = bind(indexed.fields())?;
                let (indexed_output, _) = plugin
                    .apply_step(&indexed, None)
                    .map_err(|error| plugin_error(&step.id, &step.plugin, index, error))?;
                output = detach_index(indexed_output)?.0;
                Some(name)
            } else {
                None
            };
            schema = empty(output.fields().to_vec());
            compiled.push(CompiledStep {
                id: step.id.clone(),
                plugin_id: step.plugin.clone(),
                output: step.output.clone(),
                index,
                plugin,
                identity,
                output_schema: schema.clone(),
            });
        }
        Ok(Self {
            steps: compiled,
            input_schema,
            output_schema: schema,
        })
    }

    pub fn output_schema(&self) -> &[Field] {
        self.output_schema.fields()
    }

    pub fn steps(&self) -> impl ExactSizeIterator<Item = PlannedStep<'_>> {
        self.steps.iter().map(|step| PlannedStep {
            id: &step.id,
            plugin: &step.plugin_id,
            output: step.output.as_deref(),
        })
    }

    pub fn requires_complete_table(&self) -> bool {
        self.steps
            .iter()
            .any(|step| step.plugin.requires_complete_table())
    }

    pub(crate) fn requires_complete_table_budget(&self) -> bool {
        self.steps.iter().any(|step| {
            step.plugin.requires_complete_table()
                && step.plugin.complete_table_limit(None).is_none()
        })
    }

    /// Drive source, result and diagnostic ports in source order within each step.
    pub fn execute(
        &self,
        ports: &mut impl ExecutionPorts,
        options: ExecuteOptions<'_>,
    ) -> Result<Report, ExecutionError> {
        self.execute_file(ports, options, false)
    }

    pub(crate) fn execute_file(
        &self,
        ports: &mut impl ExecutionPorts,
        options: ExecuteOptions<'_>,
        merge_reject: bool,
    ) -> Result<Report, ExecutionError> {
        let ExecuteOptions {
            scratch,
            budget,
            max_complete_table_bytes,
            ..
        } = options;
        let mut report = Report::default();
        if self.steps.is_empty() || self.streams_abort(options.action, budget.limits_scratch()) {
            while let Some((mut batch, index)) = self.read_source(ports, &options, &mut report)? {
                let mut first_issue = None;
                for step in &self.steps {
                    budget.deadline().map_err(component)?;
                    let (output, issues) = step.evaluate(&batch, &index, budget)?;
                    step.first_abort(&batch, &index, &options, &issues, &mut first_issue)?;
                    batch = output;
                }
                if let Some(issue) = first_issue {
                    return Err(issue.error);
                }
                ports.result(&batch)?;
            }
        } else {
            let mut previous: Option<std::path::PathBuf> = None;
            for (position, steps) in self.stages(merge_reject) {
                let last = &self.steps[position];
                let mut checkpoint = if position + 1 < self.steps.len() {
                    Some(StageCheckpoint::create(
                        scratch,
                        position,
                        last.output_schema.fields(),
                    )?)
                } else {
                    None
                };
                let mut reader = previous
                    .as_deref()
                    .map(CheckpointReader::open)
                    .transpose()
                    .map_err(component)?;
                if last.plugin.requires_complete_table() {
                    let maximum = last
                        .plugin
                        .complete_table_limit(max_complete_table_bytes)
                        .ok_or(ExecutionError::Configuration(
                            "stateful duplicate processing requires a complete-table byte budget",
                        ))?;
                    let mut data = Vec::new();
                    let mut indices = Vec::new();
                    let mut size = 0_usize;
                    while let Some((batch, index)) =
                        self.step_input(reader.as_mut(), ports, &options, &mut report)?
                    {
                        size = size
                            .saturating_add(estimated_bytes_size(&batch))
                            .saturating_add(index.len().saturating_mul(size_of::<u64>()));
                        if size > maximum {
                            return Err(ExecutionError::Resource(
                                "complete-table byte budget exceeded",
                            ));
                        }
                        data.push(batch);
                        indices.extend_from_slice(index.values().as_slice());
                    }
                    let (batch, index) = if data.is_empty() {
                        let schema = if position == 0 {
                            &self.input_schema
                        } else {
                            &self.steps[position - 1].output_schema
                        };
                        (schema.clone(), PrimitiveArray::from_vec(vec![]))
                    } else {
                        let arrays = data
                            .iter()
                            .map(|item| item as &dyn Array)
                            .collect::<Vec<_>>();
                        let table = concatenate(&arrays).map_err(component)?;
                        let table = table.as_any().downcast_ref::<StructArray>().ok_or(
                            ExecutionError::Configuration("expected a complete Arrow table"),
                        )?;
                        (table.clone(), PrimitiveArray::from_vec(indices))
                    };
                    let (batch, index) =
                        last.execute(batch, index, ports, &options, &mut report)?;
                    if estimated_bytes_size(&batch) > maximum {
                        return Err(ExecutionError::Resource(
                            "complete-table output exceeds the byte budget",
                        ));
                    }
                    write_step(ports, checkpoint.as_mut(), batch, index)?;
                    account_scratch(budget, previous.as_ref(), checkpoint.as_ref())?;
                } else {
                    while let Some((mut batch, mut index)) =
                        self.step_input(reader.as_mut(), ports, &options, &mut report)?
                    {
                        for step in steps {
                            options.budget.deadline().map_err(component)?;
                            (batch, index) =
                                step.execute(batch, index, ports, &options, &mut report)?;
                        }
                        write_step(ports, checkpoint.as_mut(), batch, index)?;
                        account_scratch(budget, previous.as_ref(), checkpoint.as_ref())?;
                    }
                }
                drop(reader);
                let current = checkpoint.map(StageCheckpoint::finish).transpose()?;
                let paths = previous
                    .iter()
                    .cloned()
                    .chain(current.iter().cloned())
                    .collect::<Vec<_>>();
                budget.scratch(&paths).map_err(component)?;
                if let Some(path) = previous.take() {
                    fs::remove_file(path)?;
                }
                previous = current;
            }
        }
        report.output_rows =
            report.input_rows - report.rejected_rows - report.duplicate_rows_removed;
        Ok(report)
    }

    fn step_input(
        &self,
        reader: Option<&mut CheckpointReader>,
        ports: &mut impl ExecutionPorts,
        options: &ExecuteOptions<'_>,
        report: &mut Report,
    ) -> Result<Option<Indexed>, ExecutionError> {
        if let Some(reader) = reader {
            options.budget.deadline().map_err(component)?;
            reader
                .read_group(None)
                .map_err(component)?
                .map(detach_index)
                .transpose()
        } else {
            self.read_source(ports, options, report)
        }
    }

    fn read_source(
        &self,
        ports: &mut impl ExecutionPorts,
        options: &ExecuteOptions<'_>,
        report: &mut Report,
    ) -> Result<Option<Indexed>, ExecutionError> {
        options.budget.deadline().map_err(component)?;
        let Some(SourceBatch {
            rows,
            issues,
            raw_values,
        }) = ports.source()?
        else {
            return Ok(None);
        };
        if rows.fields() != self.input_schema.fields()
            || rows.null_count() != 0
            || raw_values.len() != issues.len()
        {
            return Err(ExecutionError::Configuration(
                "source batch differs from the native execution schema",
            ));
        }
        let end = report
            .input_rows
            .checked_add(rows.len() as u64)
            .ok_or(ExecutionError::Resource("source row count exceeds UInt64"))?;
        let index = PrimitiveArray::from_vec((report.input_rows..end).collect());
        if issues.is_empty() {
            report.input_rows = end;
            return Ok(Some((rows, index)));
        }
        let mut valid = vec![true; rows.len()];
        for (issue, raw_value) in issues.into_iter().zip(raw_values) {
            let row = issue
                .record_index
                .checked_sub(report.input_rows)
                .and_then(|row| usize::try_from(row).ok())
                .filter(|&row| row < rows.len())
                .ok_or(ExecutionError::Configuration(
                    "source issue index is outside the current batch",
                ))?;
            let field = rows
                .fields()
                .get(issue.column)
                .ok_or(ExecutionError::Configuration(
                    "source issue field is outside the schema",
                ))?;
            if options.action == ErrorAction::Abort {
                return Err(ExecutionError::InvalidSourceValue {
                    record_index: issue.record_index,
                    field: field.name.to_string(),
                    dtype: field.dtype().clone(),
                });
            }
            valid[row] = false;
            let source_id = ports.source_id();
            emit(
                ports,
                options,
                report,
                DiagnosticEvent {
                    record_index: issue.record_index,
                    step_id: "source".to_owned(),
                    plugin: source_id.to_owned(),
                    code: SourceIssue::CODE.to_owned(),
                    message: format!("value does not match the declared {:?} type", field.dtype()),
                    field: Some(field.name.to_string()),
                    raw_value,
                },
            )?;
        }
        report.input_rows = end;
        let valid: Bitmap = valid.into_iter().collect();
        report.rejected_rows += valid.unset_bits() as u64;
        filter(rows, &index, &valid).map(Some)
    }
}

pub struct ExecuteOptions<'a> {
    pub scratch: &'a Path,
    pub budget: &'a RunBudget,
    pub action: ErrorAction,
    pub diagnostics: &'a Diagnostics,
    pub max_complete_table_bytes: Option<usize>,
}

/// Source, final result and diagnostic delivery are application boundaries.
pub trait ExecutionPorts {
    fn source(&mut self) -> Result<Option<SourceBatch>, ExecutionError>;
    fn source_id(&self) -> &'static str;
    fn result(&mut self, batch: &StructArray) -> Result<(), ExecutionError>;
    fn diagnostic(&mut self, event: DiagnosticEvent) -> Result<(), ExecutionError>;
}

type Indexed = (StructArray, PrimitiveArray<u64>);

struct AbortIssue {
    // On the same row, a null mask takes priority over a matched rule.
    order: (usize, bool),
    error: ExecutionError,
}

impl CompiledStep {
    fn evaluate(
        &self,
        batch: &StructArray,
        _index: &PrimitiveArray<u64>,
        _budget: &RunBudget,
    ) -> Result<(StructArray, Vec<NativeIssue>), ExecutionError> {
        let step_error = |error| plugin_error(&self.id, &self.plugin_id, self.index, error);
        let execute = || {
            self.plugin
                .apply_step(batch, self.output.as_deref())
                .map_err(step_error)
        };
        #[cfg(feature = "ai-gate")]
        let execute = || match &self.plugin {
            PlanPlugin::Ai(step) => crate::native_plugins::expression_output(
                batch,
                &step.settings.output_column,
                step.apply(batch, _index, _budget)?,
            )
            .map_err(step_error),
            _ => execute(),
        };
        let (output, issues) = execute()?;
        if batch.len() != output.len() || output.fields() != self.output_schema.fields() {
            return Err(ExecutionError::Configuration(
                "native step changed its declared shape",
            ));
        }
        Ok((output, issues))
    }

    fn first_abort(
        &self,
        batch: &StructArray,
        index: &PrimitiveArray<u64>,
        options: &ExecuteOptions<'_>,
        issues: &[NativeIssue],
        first: &mut Option<AbortIssue>,
    ) -> Result<(), ExecutionError> {
        for issue in issues {
            let mask = &issue.mask;
            if mask.len() != batch.len() {
                return Err(ExecutionError::Configuration(
                    "native step returned an issue mask with an invalid length",
                ));
            }
            if mask.null_count() == 0 && mask.values().set_bits() == 0 {
                continue;
            }
            let Some((row, matched)) = mask
                .iter()
                .enumerate()
                .find(|(_, value)| *value != Some(false))
            else {
                continue;
            };
            let order = (row, matched.is_some());
            if first
                .as_ref()
                .is_none_or(|candidate| order < candidate.order)
            {
                let error = if matched.is_some() {
                    ExecutionError::Aborted(Box::new(self.event(
                        batch,
                        issue,
                        row,
                        index.value(row),
                        options,
                    )?))
                } else {
                    self.null_issue(issue)
                };
                *first = Some(AbortIssue { order, error });
            }
        }
        Ok(())
    }

    fn null_issue(&self, issue: &NativeIssue) -> ExecutionError {
        ExecutionError::NullIssue {
            step: self.id.clone(),
            plugin: self.plugin_id.clone(),
            code: issue.code.to_string(),
        }
    }

    fn execute(
        &self,
        batch: StructArray,
        index: PrimitiveArray<u64>,
        ports: &mut impl ExecutionPorts,
        options: &ExecuteOptions<'_>,
        report: &mut Report,
    ) -> Result<Indexed, ExecutionError> {
        if let Some(name) = &self.identity {
            let (indexed, _) = attach_index(&batch, index, name)?;
            let (output, _) = self
                .plugin
                .apply_step(&indexed, None)
                .map_err(|error| plugin_error(&self.id, &self.plugin_id, self.index, error))?;
            let count = indexed.len() - output.len();
            report.duplicate_rows_removed += count as u64;
            return detach_index(output);
        }
        let (output, issues) = self.evaluate(&batch, &index, options.budget)?;
        if issues.is_empty() {
            return Ok((output, index));
        }
        for issue in &issues {
            if issue.mask.len() != batch.len() || issue.mask.null_count() != 0 {
                return Err(self.null_issue(issue));
            }
        }
        let mut valid = BitmapBuilder::new();
        for row in 0..batch.len() {
            let mut rejected = false;
            for issue in &issues {
                if issue.mask.value(row) {
                    rejected = true;
                    emit(
                        ports,
                        options,
                        report,
                        self.event(&batch, issue, row, index.value(row), options)?,
                    )?;
                }
            }
            valid.push(!rejected);
        }
        let valid = valid.freeze();
        report.rejected_rows += valid.unset_bits() as u64;
        filter(output, &index, &valid)
    }

    fn event(
        &self,
        batch: &StructArray,
        issue: &NativeIssue,
        row: usize,
        record_index: u64,
        options: &ExecuteOptions<'_>,
    ) -> Result<DiagnosticEvent, ExecutionError> {
        let field = issue.raw_value_field.as_deref();
        let raw_requested = match field.and_then(|field| options.diagnostics.fields.get(field)) {
            Some(rule) => rule.is_some(),
            None => options.diagnostics.include_raw_value,
        };
        let raw_value = if (field.is_some() || issue.raw_values.is_some())
            && options.action == ErrorAction::RejectRow
            && raw_requested
        {
            let source = match &issue.raw_values {
                Some(values) => values,
                None => {
                    let index = batch
                        .fields()
                        .iter()
                        .position(|f| Some(f.name.as_str()) == field)
                        .ok_or(ExecutionError::Configuration(
                            "diagnostic input field is absent",
                        ))?;
                    &batch.values()[index]
                }
            };
            if source.is_valid(row) {
                let value = crate::text::output::diagnostic_scalar(source.as_ref(), row)
                    .map_err(component)?;
                value.and_then(|value| match field {
                    Some(field) => options.diagnostics.render(field, &value),
                    None => Some(DiagnosticValue::Include.render(&value)),
                })
            } else {
                None
            }
        } else {
            None
        };
        Ok(DiagnosticEvent {
            record_index,
            step_id: self.id.clone(),
            plugin: self.plugin_id.clone(),
            code: issue.code.to_string(),
            message: issue.message.to_string(),
            field: issue.field.clone(),
            raw_value,
        })
    }
}

fn emit(
    ports: &mut impl ExecutionPorts,
    options: &ExecuteOptions<'_>,
    report: &mut Report,
    event: DiagnosticEvent,
) -> Result<(), ExecutionError> {
    if options.action == ErrorAction::Abort {
        return Err(ExecutionError::Aborted(Box::new(DiagnosticEvent {
            raw_value: None,
            ..event
        })));
    }
    report.error_count = report
        .error_count
        .checked_add(1)
        .ok_or(ExecutionError::Resource(
            "diagnostic event count exceeds UInt64",
        ))?;
    options
        .budget
        .errors(report.error_count.into())
        .map_err(component)?;
    *report
        .error_counts_by_code
        .entry(event.code.clone())
        .or_default() += 1;
    ports.diagnostic(event)
}

fn filter(
    batch: StructArray,
    index: &PrimitiveArray<u64>,
    valid: &Bitmap,
) -> Result<Indexed, ExecutionError> {
    if valid.unset_bits() == 0 {
        return Ok((batch, index.clone()));
    }
    let table = polars_compute::filter::filter_with_bitmap(&batch, valid);
    let Some(table) = table.as_any().downcast_ref::<StructArray>() else {
        return Err(ExecutionError::Configuration(
            "could not filter the result table",
        ));
    };
    let stripped = index
        .values()
        .as_slice()
        .iter()
        .copied()
        .zip(valid.iter())
        .filter_map(|(index, valid)| valid.then_some(index))
        .collect();
    Ok((table.clone(), PrimitiveArray::from_vec(stripped)))
}

fn next_index(fields: &[Field]) -> String {
    crate::planning::InternalNames::new(fields.iter().map(|field| field.name.to_string()).collect())
        .next()
        .expect("an internal identity name is available")
}

fn attach_index(
    batch: &StructArray,
    index: PrimitiveArray<u64>,
    name: &str,
) -> Result<Indexed, ExecutionError> {
    let mut fields = batch.fields().to_vec();
    let mut arrays = batch.values().to_vec();
    fields.push(Field::new(name.into(), ArrowDataType::UInt64, true));
    arrays.push(index.clone().boxed());
    let table = StructArray::try_new(ArrowDataType::Struct(fields), batch.len(), arrays, None)
        .map_err(component)?;
    Ok((table, index))
}

fn detach_index(batch: StructArray) -> Result<Indexed, ExecutionError> {
    let mut fields = batch.fields().to_vec();
    let mut columns = batch.values().to_vec();
    let _ = fields.pop();
    let index = columns
        .pop()
        .and_then(|array| {
            array
                .as_any()
                .downcast_ref::<PrimitiveArray<u64>>()
                .cloned()
        })
        .ok_or(ExecutionError::Configuration(
            "checkpoint identity column is absent",
        ))?;
    let table = StructArray::try_new(ArrowDataType::Struct(fields), batch.len(), columns, None)
        .map_err(component)?;
    Ok((table, index))
}

struct StageCheckpoint {
    path: std::path::PathBuf,
    index_name: String,
    writer: ParquetBatchWriter<io::BufWriter<File>>,
}

fn stage_checkpoint_name(position: usize) -> String {
    format!("native-step-{position}.parquet")
}

impl StageCheckpoint {
    fn create(parent: &Path, position: usize, fields: &[Field]) -> Result<Self, ExecutionError> {
        let path = parent.join(stage_checkpoint_name(position));
        let index_name = next_index(fields);
        let mut indexed = fields.to_vec();
        indexed.push(Field::new(
            index_name.as_str().into(),
            ArrowDataType::UInt64,
            true,
        ));
        let file = File::options().create_new(true).write(true).open(&path)?;
        let writer =
            ParquetBatchWriter::new(io::BufWriter::new(file), &indexed).map_err(component)?;
        Ok(Self {
            path,
            index_name,
            writer,
        })
    }

    fn finish(self) -> Result<std::path::PathBuf, ExecutionError> {
        self.writer.finish().map_err(component)?;
        Ok(self.path)
    }
}

fn account_scratch(
    budget: &RunBudget,
    previous: Option<&std::path::PathBuf>,
    current: Option<&StageCheckpoint>,
) -> Result<(), ExecutionError> {
    let paths = previous
        .into_iter()
        .chain(current.map(|step| &step.path))
        .cloned()
        .collect::<Vec<_>>();
    budget.scratch(&paths).map_err(component)
}

fn write_step(
    ports: &mut impl ExecutionPorts,
    checkpoint: Option<&mut StageCheckpoint>,
    batch: StructArray,
    index: PrimitiveArray<u64>,
) -> Result<(), ExecutionError> {
    if let Some(checkpoint) = checkpoint {
        let (table, _) = attach_index(&batch, index, &checkpoint.index_name)?;
        for start in (0..table.len()).step_by(ROW_GROUP_ROWS) {
            let mut group = table.clone();
            group.slice(start, ROW_GROUP_ROWS.min(table.len() - start));
            checkpoint.writer.write_group(&group).map_err(component)?;
        }
        Ok(())
    } else {
        ports.result(&batch)
    }
}
