//! Local file ports for the native executor.

use std::{
    fs::{self, File},
    io::{self, BufReader, BufWriter, Seek, SeekFrom},
    path::{Path, PathBuf},
    sync::Mutex,
};

use polars_arrow::{
    array::{MutableBinaryViewArray, PrimitiveArray, StructArray, Utf8ViewArray},
    compute::aggregate::estimated_bytes_size,
    datatypes::{ArrowDataType, Field},
};

use super::{
    DiagnosticEvent, Diagnostics, ExecuteOptions, ExecutionError, ExecutionPlan, ExecutionPorts,
    PlanPlugin, Report, Step, component,
};
use crate::{
    config::TextSchema,
    csv_output::{CsvOutputColumn, CsvOutputFormat, CsvWriteError, CsvWriter},
    diagnostics::{DiagnosticValue, ErrorAction},
    filesystem::{CommitMode, commit_file},
    native_plugins::{NativePluginError, NativePlugins},
    ndjson::NdjsonWriter,
    parquet::{CheckpointReader, ParquetBatchWriter, ParquetSourceLimits, ROW_GROUP_ROWS},
    run_budget::{RunBudget, RunBudgetError, RunCancellation, RunLimits},
    text::{
        ColumnType, FlatTextReader, Format as FlatTextFormat, MAX_TEXT_BATCH_BYTES,
        MAX_TEXT_RECORD_BYTES, NdjsonOptions, TEXT_BUFFER_BYTES,
        output::{TextEncodingError, encode_batch},
        source::{CsvSourceOptions, SourceBatch, SourcePosition, TextSource, ValueErrors},
    },
};

#[cfg(feature = "ai-gate")]
use crate::ai_gate::{AiColumnStep, AiTextStep, is_ai_file_step};
#[cfg(all(unix, feature = "ai-gate"))]
use crate::ai_gate::{AiIssueSinks, IssueDestination};

#[derive(Clone)]
pub enum FileSource {
    Parquet(ParquetSourceLimits),
    Csv {
        schema: TextSchema<ColumnType>,
        options: CsvSourceOptions,
    },
    Ndjson {
        schema: TextSchema<ColumnType>,
        options: NdjsonOptions,
    },
}

#[derive(Clone)]
pub enum OutputFormat {
    Csv(CsvOutputFormat, bool),
    Ndjson,
    Parquet,
    ParquetWideStrings,
}

#[derive(Clone)]
pub struct FileTarget {
    pub path: PathBuf,
    pub format: OutputFormat,
    pub overwrite: bool,
}

#[derive(Default)]
pub struct SourceChecks {
    pub min_rows: u64,
    pub max_rows: Option<u64>,
    pub sha256: Option<String>,
}

impl SourceChecks {
    fn check_min_rows(&self, actual: u64) -> Result<(), ExecutionError> {
        if actual < self.min_rows {
            return Err(ExecutionError::SourceMinRows {
                actual,
                minimum: self.min_rows,
            });
        }
        Ok(())
    }

    fn check_max_rows(&self, actual: u64) -> Result<(), ExecutionError> {
        if let Some(maximum) = self.max_rows
            && actual > maximum
        {
            return Err(ExecutionError::SourceMaxRows { maximum });
        }
        Ok(())
    }
}

#[derive(Default)]
pub struct HostLimits {
    pub memory_bytes: Option<u64>,
    pub cpu_millicores: Option<u64>,
    pub max_tasks: Option<u64>,
}

#[derive(Clone)]
pub struct GenerationTarget {
    pub manifest: PathBuf,
    pub overwrite: bool,
}

pub struct FilePipeline {
    pub source: PathBuf,
    pub format: FileSource,
    pub checks: SourceChecks,
    pub steps: Vec<Step>,
    pub sink: FileTarget,
    pub errors: Option<FileTarget>,
    pub action: ErrorAction,
    pub diagnostics: Diagnostics,
    pub limits: RunLimits,
    pub record_bytes: Option<usize>,
    pub batch_rows: usize,
    pub batch_bytes: usize,
    pub host_limits: HostLimits,
    pub scratch_directory: Option<PathBuf>,
    pub publication: Option<GenerationTarget>,
    pub max_complete_table_bytes: Option<usize>,
}

/// Counts and the actual paths made visible by a file run.
#[derive(Debug, serde::Serialize)]
pub struct FileReport {
    #[serde(flatten)]
    pub report: Report,
    pub output_file: PathBuf,
    pub error_file: Option<PathBuf>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub review_file: Option<PathBuf>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub quarantine_file: Option<PathBuf>,
    pub manifest_file: Option<PathBuf>,
}

/// A bound file pipeline. Compiling opens the source for reading and creates no staging files.
pub struct FilePlan {
    source: PathBuf,
    source_metadata: fs::Metadata,
    source_identity: Option<FileIdentity>,
    format: FileSource,
    initial_reader: Mutex<Option<Reader>>,
    execution: ExecutionPlan,
    sink: FileTarget,
    errors: Option<FileTarget>,
    publication: Option<GenerationTarget>,
    #[cfg(all(unix, feature = "ai-gate"))]
    ai_issues: Option<AiIssueSinks>,
    scratch_directory: Option<PathBuf>,
    diagnostics: Diagnostics,
    action: ErrorAction,
    limits: RunLimits,
    checks: SourceChecks,
    batch_rows: usize,
    batch_bytes: usize,
    record_bytes: Option<usize>,
    max_complete_table_bytes: Option<usize>,
    maximum: usize,
}

enum Reader {
    Parquet(CheckpointReader, Option<StructArray>),
    Text(
        TextSource<BufReader<File>>,
        TextFormat,
        Option<Box<FlatSource>>,
    ),
}

struct FlatSource {
    reader: FlatTextReader,
    rows: u64,
}

#[derive(Clone, Copy)]
enum TextFormat {
    Csv,
    Ndjson,
}

impl TextFormat {
    fn label(self) -> &'static str {
        match self {
            Self::Csv => "CSV",
            Self::Ndjson => "NDJSON",
        }
    }

    fn source_id(self) -> &'static str {
        match self {
            Self::Csv => "source.csv",
            Self::Ndjson => "source.ndjson",
        }
    }
}

impl Reader {
    fn open(
        path: &Path,
        format: FileSource,
        diagnostics: &Diagnostics,
        limit: usize,
        action: ErrorAction,
    ) -> Result<Self, ExecutionError> {
        let open = || regular_file(path).map_err(|error| source_io(path, error));
        let (mut text, id, fast_input) = match format {
            FileSource::Parquet(limits) => {
                return Ok(Self::Parquet(
                    CheckpointReader::open_source(path, limits).map_err(component)?,
                    None,
                ));
            }
            FileSource::Csv { schema, options } => {
                let file = open()?;
                let fast = if action == ErrorAction::Abort
                    && options.encoding == crate::csv::CsvEncoding::Utf8
                    && options.json.is_none()
                {
                    Some((
                        file.try_clone()?,
                        schema.clone(),
                        FlatTextFormat::Csv(options.dialect.clone()),
                    ))
                } else {
                    None
                };
                let text = TextSource::csv(
                    BufReader::new(file),
                    schema,
                    options,
                    limit,
                    ValueErrors::RejectRow,
                    SourcePosition::default(),
                )
                .map_err(component)?;
                (text, TextFormat::Csv, fast)
            }
            FileSource::Ndjson { schema, options } => {
                let file = open()?;
                let fast = if action == ErrorAction::Abort {
                    Some((
                        file.try_clone()?,
                        schema.clone(),
                        FlatTextFormat::NdjsonRecords(options),
                    ))
                } else {
                    None
                };
                let text = TextSource::ndjson(
                    BufReader::new(file),
                    schema,
                    options,
                    limit,
                    ValueErrors::RejectRow,
                    SourcePosition::default(),
                )
                .map_err(component)?;
                (text, TextFormat::Ndjson, fast)
            }
        };
        let fields = text.empty_batch();
        let policy = fields
            .fields()
            .iter()
            .map(|field| match diagnostics.fields.get(field.name.as_str()) {
                Some(value) => value.clone(),
                None if diagnostics.include_raw_value => Some(DiagnosticValue::Include),
                None => None,
            })
            .collect();
        text.set_raw_policy(policy).map_err(component)?;
        let flat = fast_input
            .map(|(mut file, schema, format)| {
                // Both readers use the same open file identity. The cursor is
                // shared, so reset it after the general reader checks the header.
                file.seek(SeekFrom::Start(0))?;
                Ok::<_, ExecutionError>(Box::new(FlatSource {
                    reader: FlatTextReader::from_file(file, schema, limit, format)
                        .map_err(component)?,
                    rows: 0,
                }))
            })
            .transpose()?;
        Ok(Self::Text(text, id, flat))
    }

    fn schema(&self) -> StructArray {
        match self {
            Self::Parquet(reader, _) => reader.empty_batch(),
            Self::Text(reader, ..) => reader.empty_batch(),
        }
    }

    fn read(
        &mut self,
        max_rows: usize,
        max_bytes: usize,
        record_limit: Option<usize>,
    ) -> Result<Option<SourceBatch>, ExecutionError> {
        match self {
            Self::Parquet(reader, pending) => {
                let Some(rows) = pending
                    .take()
                    .map(Ok)
                    .or_else(|| reader.read_group(None).transpose())
                    .transpose()
                    .map_err(component)?
                else {
                    return Ok(None);
                };
                let mut len = rows.len().min(max_rows);
                let mut batch = rows.clone();
                batch.slice(0, len);
                while len > 1 && estimated_bytes_size(&batch) > max_bytes {
                    len = len.div_ceil(2);
                    batch.slice(0, len);
                }
                if estimated_bytes_size(&batch) > max_bytes {
                    return Err(ExecutionError::Resource(
                        "Parquet row exceeds the batch byte limit",
                    ));
                }
                if let Some(limit) = record_limit
                    && estimated_bytes_size(&batch) > limit
                    && (0..len).any(|index| {
                        let mut row = batch.clone();
                        row.slice(index, 1);
                        estimated_bytes_size(&row) > limit
                    })
                {
                    return Err(ExecutionError::Resource(
                        "Parquet row exceeds the record byte limit",
                    ));
                }
                if len < rows.len() {
                    let mut rest = rows;
                    rest.slice(len, rest.len() - len);
                    *pending = Some(rest);
                }
                Ok(Some(SourceBatch {
                    rows: batch,
                    issues: Vec::new(),
                    raw_values: Vec::new(),
                }))
            }
            Self::Text(reader, _, fast) => {
                if let Some(flat) = fast {
                    if let Some(rows) = flat
                        .reader
                        .read_batch(max_rows, max_bytes)
                        .map_err(component)?
                    {
                        flat.rows += rows.len() as u64;
                        return Ok(Some(SourceBatch {
                            rows,
                            issues: Vec::new(),
                            raw_values: Vec::new(),
                        }));
                    }
                    let Some(offset) = flat.reader.resume_offset() else {
                        return Ok(None);
                    };
                    reader.resume_after_flat_batch(SourcePosition {
                        offset: if offset == 0 {
                            reader.position().offset
                        } else {
                            offset
                        },
                        index: flat.rows,
                    })?;
                    *fast = None;
                }
                reader.read_batch(max_rows, max_bytes).map_err(component)
            }
        }
    }
}

fn source_io(path: &Path, error: io::Error) -> ExecutionError {
    ExecutionError::SourceIo {
        path: path.to_owned(),
        error,
    }
}

impl OutputFormat {
    fn csv_columns(fields: &[Field], nested: bool) -> Result<Vec<CsvOutputColumn>, ExecutionError> {
        if !nested && let Some(field) = fields.iter().find(|field| is_nested(field.dtype())) {
            return Err(ExecutionError::Schema(format!(
                "CSV output column '{}': unsupported type {} without nested='json'",
                field.name,
                crate::dtypes::dtype_name(field.dtype())
            )));
        }
        Ok(fields
            .iter()
            .map(|field| CsvOutputColumn {
                name: field.name.to_string(),
                is_string: matches!(
                    field.dtype(),
                    ArrowDataType::Utf8 | ArrowDataType::LargeUtf8 | ArrowDataType::Utf8View
                ),
            })
            .collect())
    }

    fn parquet_projection(&self, fields: &[Field]) -> Result<Vec<Field>, ExecutionError> {
        let projected = fields.iter().map(parquet_field).collect::<Vec<_>>();
        if fields != projected && matches!(self, Self::Parquet) {
            return Err(ExecutionError::Schema(
                "Parquet output contains a 128-bit integer; narrow it with core.cast or set sink.wide_integers to string".into(),
            ));
        }
        Ok(projected)
    }

    fn validate(&self, fields: &[Field], limit: usize) -> Result<(), ExecutionError> {
        match self {
            Self::Csv(options, nested) => {
                let columns = Self::csv_columns(fields, *nested)?;
                match CsvWriter::new(io::sink(), &columns, options.clone(), limit) {
                    // Report encoding errors when staging the output, where the header is written.
                    Ok(_) | Err(CsvWriteError::Unencodable { .. }) => {}
                    Err(error) => return Err(component(error)),
                }
            }
            Self::Parquet | Self::ParquetWideStrings => {
                let fields = self.parquet_projection(fields)?;
                ParquetBatchWriter::new(io::sink(), &fields).map_err(component)?;
            }
            Self::Ndjson => {}
        }
        Ok(())
    }
}

type WriteFile = BufWriter<File>;

enum Sink {
    Csv(CsvWriter<WriteFile>),
    Ndjson(NdjsonWriter<WriteFile>),
    Parquet(Box<ParquetBatchWriter<WriteFile>>, Option<Vec<Field>>),
}

impl Sink {
    fn open(
        path: &Path,
        fields: &[Field],
        format: OutputFormat,
        limit: usize,
    ) -> Result<Self, ExecutionError> {
        let file = BufWriter::with_capacity(
            TEXT_BUFFER_BYTES,
            File::options().create_new(true).write(true).open(path)?,
        );
        match format {
            OutputFormat::Csv(options, nested) => {
                let columns = OutputFormat::csv_columns(fields, nested)?;
                Ok(Self::Csv(
                    CsvWriter::new(file, &columns, options, limit).map_err(component)?,
                ))
            }
            OutputFormat::Ndjson => Ok(Self::Ndjson(NdjsonWriter::new(file, Some(limit)))),
            OutputFormat::Parquet | OutputFormat::ParquetWideStrings => {
                let projected = format.parquet_projection(fields)?;
                let differs = fields != projected;
                Ok(Self::Parquet(
                    Box::new(ParquetBatchWriter::new(file, &projected).map_err(component)?),
                    differs.then_some(projected),
                ))
            }
        }
    }

    fn write(&mut self, batch: &StructArray) -> Result<(), ExecutionError> {
        match self {
            Self::Csv(writer) => writer
                .write_batch(&encode_text_output(batch, true)?)
                .map_err(|error| {
                    if let CsvWriteError::NullCollision(index) = error
                        && let Some(field) = batch.fields().get(index)
                    {
                        return ExecutionError::CsvNullCollision {
                            field: field.name.to_string(),
                            dtype: field.dtype().clone(),
                        };
                    }
                    component(error)
                }),
            Self::Ndjson(writer) => writer
                .write_batch(&encode_text_output(batch, false)?)
                .map_err(component),
            Self::Parquet(writer, projection) => {
                let projected;
                let batch = if let Some(fields) = projection {
                    let arrays = batch
                        .values()
                        .iter()
                        .zip(fields.iter())
                        .map(|(array, field)| {
                            if array.dtype() == field.dtype() {
                                Ok(array.clone())
                            } else {
                                polars_compute::cast::cast_default(array.as_ref(), field.dtype())
                                    .map_err(component)
                            }
                        })
                        .collect::<Result<Vec<_>, _>>()?;
                    projected = StructArray::new(
                        ArrowDataType::Struct(fields.clone()),
                        batch.len(),
                        arrays,
                        None,
                    );
                    &projected
                } else {
                    batch
                };
                for start in (0..batch.len()).step_by(ROW_GROUP_ROWS) {
                    let mut group = batch.clone();
                    group.slice(start, ROW_GROUP_ROWS.min(batch.len() - start));
                    writer.write_group(&group).map_err(component)?;
                }
                Ok(())
            }
        }
    }

    fn finish(self) -> Result<(), ExecutionError> {
        match self {
            Self::Csv(writer) => writer.finish().map(drop).map_err(Into::into),
            Self::Ndjson(writer) => writer.finish().map(drop).map_err(Into::into),
            Self::Parquet(writer, _) => writer.finish_interoperable().map(drop).map_err(component),
        }
    }
}

fn encode_text_output(batch: &StructArray, csv: bool) -> Result<StructArray, ExecutionError> {
    encode_batch(batch, csv).map_err(|error| {
        if let TextEncodingError::TimestampRange(index) = error
            && let Some(field) = batch.fields().get(index)
        {
            return ExecutionError::Schema(format!(
                "column '{}': timestamp is outside UTC years 0001–9999",
                field.name
            ));
        }
        component(error)
    })
}

fn parquet_field(field: &Field) -> Field {
    let mut field = field.clone();
    field.dtype = match field.dtype {
        ArrowDataType::Int128 | ArrowDataType::UInt128 => ArrowDataType::Utf8View,
        ArrowDataType::List(inner) => ArrowDataType::List(Box::new(parquet_field(&inner))),
        ArrowDataType::LargeList(inner) => {
            ArrowDataType::LargeList(Box::new(parquet_field(&inner)))
        }
        ArrowDataType::FixedSizeList(inner, size) => {
            ArrowDataType::FixedSizeList(Box::new(parquet_field(&inner)), size)
        }
        ArrowDataType::Struct(fields) => {
            ArrowDataType::Struct(fields.iter().map(parquet_field).collect())
        }
        dtype => dtype,
    };
    field
}

fn is_nested(dtype: &ArrowDataType) -> bool {
    matches!(
        dtype,
        ArrowDataType::List(_)
            | ArrowDataType::LargeList(_)
            | ArrowDataType::FixedSizeList(..)
            | ArrowDataType::Struct(_)
            | ArrowDataType::Map(..)
    )
}

fn regular_file(path: &Path) -> io::Result<File> {
    let mut options = File::options();
    options.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(libc::O_NONBLOCK);
    }
    let file = options.open(path)?;
    if !file.metadata()?.is_file() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "expected a regular file",
        ));
    }
    Ok(file)
}

struct Ports<'a> {
    reader: Reader,
    result: Sink,
    errors: Option<Sink>,
    pending: Vec<DiagnosticEvent>,
    #[cfg(all(unix, feature = "ai-gate"))]
    ai_issues: Option<AiIssueWriters<'a>>,
    source_checks: &'a SourceChecks,
    batch_rows: usize,
    batch_bytes: usize,
    record_limit: Option<usize>,
    input_rows: u64,
}

#[cfg(all(unix, feature = "ai-gate"))]
struct AiIssueWriters<'a> {
    policy: &'a AiIssueSinks,
    review: BufWriter<File>,
    quarantine: BufWriter<File>,
}

#[cfg(all(unix, feature = "ai-gate"))]
impl AiIssueWriters<'_> {
    fn write(&mut self, event: DiagnosticEvent) -> Result<Option<DiagnosticEvent>, ExecutionError> {
        let output = match (self.policy.select)(&event) {
            IssueDestination::Error => return Ok(Some(event)),
            IssueDestination::Review => &mut self.review,
            IssueDestination::Quarantine => &mut self.quarantine,
        };
        serde_json::to_writer(&mut *output, &event).map_err(component)?;
        std::io::Write::write_all(output, b"\n")?;
        Ok(None)
    }

    fn finish(mut self) -> io::Result<()> {
        use std::io::Write;
        self.review.flush()?;
        self.quarantine.flush()
    }
}

impl Ports<'_> {
    fn drain_events(&mut self) -> Result<(), ExecutionError> {
        let Some(writer) = &mut self.errors else {
            return Ok(());
        };
        if self.pending.is_empty() {
            return Ok(());
        }
        let batch = diagnostic_batch(&self.pending);
        self.pending.clear();
        // Diagnostic columns are already normalized and their raw values redacted.
        match writer {
            Sink::Ndjson(writer) => writer.write_batch(&batch).map_err(component),
            Sink::Parquet(writer, _) => writer.write_group(&batch).map_err(component),
            Sink::Csv(_) => Err(ExecutionError::Configuration(
                "diagnostics require Parquet or NDJSON",
            )),
        }
    }
}

impl ExecutionPorts for Ports<'_> {
    fn source(&mut self) -> Result<Option<SourceBatch>, ExecutionError> {
        let next = self
            .reader
            .read(self.batch_rows, self.batch_bytes, self.record_limit)?;
        if let Some(batch) = &next {
            self.input_rows = self
                .input_rows
                .checked_add(batch.rows.len() as u64)
                .ok_or(ExecutionError::Resource("source row count exceeds UInt64"))?;
            self.source_checks.check_max_rows(self.input_rows)?;
        }
        Ok(next)
    }

    fn source_id(&self) -> &'static str {
        match self.reader {
            Reader::Parquet(..) => "source.parquet",
            Reader::Text(_, format, _) => format.source_id(),
        }
    }

    fn result(&mut self, batch: &StructArray) -> Result<(), ExecutionError> {
        self.result.write(batch)
    }

    fn diagnostic(&mut self, event: DiagnosticEvent) -> Result<(), ExecutionError> {
        #[cfg(all(unix, feature = "ai-gate"))]
        let event = if let Some(issues) = &mut self.ai_issues
            && is_ai_file_step(&event.plugin)
        {
            let Some(event) = issues.write(event)? else {
                return Ok(());
            };
            event
        } else {
            event
        };
        if self.errors.is_some() {
            self.pending.push(event);
            if self.pending.len() >= ROW_GROUP_ROWS {
                self.drain_events()?;
            }
        }
        Ok(())
    }
}

fn diagnostic_fields() -> Vec<Field> {
    crate::diagnostics::events::diagnostic_fields()
}

fn diagnostic_batch(events: &[DiagnosticEvent]) -> StructArray {
    let mut ids = Vec::with_capacity(events.len());
    let mut strings: [_; 6] = std::array::from_fn(|_| MutableBinaryViewArray::<str>::new());
    for event in events {
        ids.push(event.record_index);
        let values = [
            Some(event.step_id.as_str()),
            Some(event.plugin.as_str()),
            Some(event.code.as_str()),
            Some(event.message.as_str()),
            event.field.as_deref(),
            event.raw_value.as_deref(),
        ];
        for (builder, value) in strings.iter_mut().zip(values) {
            if let Some(value) = value {
                builder.push_value(value);
            } else {
                builder.push_null();
            }
        }
    }
    let mut arrays = vec![PrimitiveArray::from_vec(ids).boxed()];
    arrays.extend(
        strings
            .into_iter()
            .map(|array| Utf8ViewArray::from(array).boxed()),
    );
    StructArray::new(
        ArrowDataType::Struct(diagnostic_fields()),
        events.len(),
        arrays,
        None,
    )
}

fn parent(path: &Path) -> &Path {
    path.parent()
        .filter(|path| !path.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."))
}

fn target_path(path: &Path, require_parent: bool) -> Result<PathBuf, ExecutionError> {
    let name = path.file_name().ok_or(ExecutionError::Configuration(
        "a target requires a filename",
    ))?;
    let directory = parent(path);
    let directory = match directory.canonicalize() {
        Err(error) if !require_parent && error.kind() == io::ErrorKind::NotFound => {
            std::path::absolute(directory)?
        }
        other => other?,
    };
    Ok(directory.join(name))
}

struct StagedTarget {
    destination: PathBuf,
    before: Option<fs::Metadata>,
    #[cfg(windows)]
    identity: Option<crate::windows_acl::Identity>,
    temporary: Workspace,
}

impl StagedTarget {
    fn prepare(
        path: PathBuf,
        overwrite: bool,
        generation_artifact: bool,
    ) -> Result<Self, ExecutionError> {
        let before = match if generation_artifact {
            Err(io::ErrorKind::NotFound.into())
        } else {
            path.symlink_metadata()
        } {
            Ok(info) if overwrite && info.is_file() => Some(info),
            Ok(_) => {
                return Err(io::Error::new(
                    io::ErrorKind::AlreadyExists,
                    "output path already exists",
                )
                .into());
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => None,
            Err(error) => return Err(error.into()),
        };
        let temporary = private_dir(parent(&path))?;
        #[cfg(windows)]
        let identity = before
            .as_ref()
            .map(|_| crate::windows_acl::identity(&path))
            .transpose()?;
        Ok(Self {
            destination: path,
            before,
            #[cfg(windows)]
            identity,
            temporary,
        })
    }

    fn staged(&self) -> PathBuf {
        self.temporary.path().join("result")
    }

    fn publish(&self, budget: Option<&RunBudget>) -> Result<(), ExecutionError> {
        #[cfg(unix)]
        let lock = crate::publication::PublicationLock::acquire(parent(&self.destination))
            .map_err(component);
        #[cfg(windows)]
        let lock = crate::windows_acl::PublicationLock::acquire(parent(&self.destination))
            .map_err(ExecutionError::from);
        #[cfg(any(unix, windows))]
        let _lock = lock.or_else(|error| {
            if let Some(budget) = budget {
                budget.deadline().map_err(component)?;
            }
            Err(error)
        })?;
        let mode = self.prepare_commit(false)?;
        if let Some(budget) = budget {
            budget.deadline().map_err(component)?;
        }
        commit_file(&self.staged(), &self.destination, mode)?;
        Ok(())
    }

    fn prepare_commit(&self, durable: bool) -> Result<CommitMode, ExecutionError> {
        let staged = self.staged();
        let mode = if let Some(before) = &self.before {
            let current = self.destination.symlink_metadata().map_err(|error| {
                if error.kind() == io::ErrorKind::NotFound {
                    io::Error::new(
                        io::ErrorKind::AlreadyExists,
                        "output changed during execution",
                    )
                } else {
                    error
                }
            })?;
            #[cfg(windows)]
            if self.identity != Some(crate::windows_acl::identity(&self.destination)?) {
                return Err(io::Error::new(
                    io::ErrorKind::AlreadyExists,
                    "output changed during execution",
                )
                .into());
            }
            if !current.is_file() || !same_version(before, &current) {
                return Err(io::Error::new(
                    io::ErrorKind::AlreadyExists,
                    "output changed during execution",
                )
                .into());
            }
            #[cfg(windows)]
            crate::windows_acl::copy(&staged, &self.destination)?;
            CommitMode::Replace
        } else {
            CommitMode::NoClobber
        };
        #[cfg(unix)]
        crate::publication::prepare_permissions(
            &File::open(&staged)?,
            &staged,
            self.before.as_ref().map(|_| self.destination.as_path()),
            durable,
        )?;
        #[cfg(not(unix))]
        let _ = durable;
        Ok(mode)
    }
}

fn same_version(old: &fs::Metadata, new: &fs::Metadata) -> bool {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        if (old.dev(), old.ino(), old.ctime(), old.ctime_nsec())
            != (new.dev(), new.ino(), new.ctime(), new.ctime_nsec())
        {
            return false;
        }
    }
    old.len() == new.len()
        && old
            .modified()
            .ok()
            .zip(new.modified().ok())
            .is_some_and(|(old, new)| old == new)
}

impl FilePipeline {
    #[cfg(feature = "ai-gate")]
    pub(crate) fn read_mapping_schema(&self) -> Result<Vec<Field>, ExecutionError> {
        let maximum = self
            .record_bytes
            .unwrap_or(MAX_TEXT_RECORD_BYTES)
            .min(MAX_TEXT_RECORD_BYTES)
            .min(self.batch_bytes);
        let reader = Reader::open(
            &self.source,
            self.format.clone(),
            &self.diagnostics,
            maximum,
            self.action,
        )?;
        Ok(reader.schema().fields().to_vec())
    }

    #[cfg(unix)]
    pub fn check_paths(
        &self,
        sources: &[PathBuf],
        outputs: &[PathBuf],
        scratch: &[PathBuf],
    ) -> Result<(), ExecutionError> {
        use crate::path_policy::{check_file, check_scratch, validate_roots};
        validate_roots([sources, outputs, scratch]).map_err(ExecutionError::InvalidPathRoots)?;
        check_file(&self.source, sources, false).map_err(component)?;
        check_file(&self.sink.path, outputs, true).map_err(component)?;
        if let Some(target) = &self.errors {
            check_file(&target.path, outputs, true).map_err(component)?;
        }
        if let Some(generation) = &self.publication {
            check_file(&generation.manifest, outputs, true).map_err(component)?;
        }
        if let Some(directory) = &self.scratch_directory {
            check_scratch(directory, scratch).map_err(component)?;
        }
        Ok(())
    }

    /// Run from local files through native plugins to staged file sinks.
    pub fn run(self, plugins: &NativePlugins) -> Result<Report, ExecutionError> {
        self.compile(plugins)?.run()
    }

    /// Bind plugins and validate the logical file plan without staging any output.
    pub fn compile(self, plugins: &NativePlugins) -> Result<FilePlan, ExecutionError> {
        self.compile_with(plugins, |_, _, _| Ok(None))
    }

    /// Bind AI text steps by their configured step ID using trusted host settings.
    #[cfg(feature = "ai-gate")]
    pub fn compile_with_ai(
        self,
        plugins: &NativePlugins,
        bindings: std::collections::BTreeMap<String, AiTextStep>,
    ) -> Result<FilePlan, ExecutionError> {
        self.compile_with_ai_columns(
            plugins,
            bindings
                .into_iter()
                .map(|(id, binding)| (id, binding.into()))
                .collect(),
        )
    }

    /// Bind host-approved AI text and typed column steps by their configured step ID.
    #[cfg(feature = "ai-gate")]
    pub fn compile_with_ai_columns(
        self,
        plugins: &NativePlugins,
        mut bindings: std::collections::BTreeMap<String, AiColumnStep>,
    ) -> Result<FilePlan, ExecutionError> {
        let ai_steps = self
            .steps
            .iter()
            .filter(|step| is_ai_file_step(&step.plugin));
        if ai_steps
            .clone()
            .any(|step| !bindings.contains_key(&step.id))
        {
            return Err(ExecutionError::Configuration(
                "AI file step requires an explicit host binding",
            ));
        }
        if ai_steps.count() != bindings.len() {
            return Err(ExecutionError::Configuration("unused AI file step binding"));
        }
        self.compile_with(plugins, |_, step, schema| {
            let Some(binding) = bindings.remove(&step.id) else {
                return Ok(None);
            };
            binding.validate(step, schema)?;
            Ok(Some(PlanPlugin::Ai(Box::new(binding))))
        })
    }

    pub(crate) fn compile_with(
        mut self,
        plugins: &NativePlugins,
        bind_host: impl FnMut(
            usize,
            &Step,
            &StructArray,
        ) -> Result<Option<PlanPlugin>, NativePluginError>,
    ) -> Result<FilePlan, ExecutionError> {
        self.host_limits.verify()?;
        if self.batch_rows == 0
            || self.batch_rows > ROW_GROUP_ROWS
            || self.batch_bytes == 0
            || self.batch_bytes > MAX_TEXT_BATCH_BYTES
        {
            return Err(ExecutionError::Configuration("invalid batch limits"));
        }
        self.action
            .validate_diagnostics(
                self.diagnostics.include_raw_value,
                self.errors.is_some(),
                self.diagnostics.fields.keys().map(String::as_str),
            )
            .map_err(component)?;
        let info = self
            .source
            .metadata()
            .map_err(|error| source_io(&self.source, error))?;
        if !info.is_file() {
            return Err(ExecutionError::Configuration(
                "a source must be a regular file",
            ));
        }
        let source_key = self
            .source
            .canonicalize()
            .map_err(|error| source_io(&self.source, error))?;
        let result_key = target_path(&self.sink.path, false)?;
        let error_key = self
            .errors
            .as_ref()
            .map(|target| target_path(&target.path, false))
            .transpose()?;
        let source_identity = file_identity(&source_key)?;
        validate_destinations(
            &source_key,
            source_identity,
            &result_key,
            error_key.as_deref(),
        )?;
        self.source = source_key.clone();
        self.sink.path = result_key.clone();
        if let Some(target) = self.errors.as_mut() {
            target.path = error_key.clone().expect("resolved diagnostics path");
        }
        if self
            .errors
            .as_ref()
            .is_some_and(|target| matches!(target.format, OutputFormat::Csv(..)))
        {
            return Err(ExecutionError::Configuration(
                "diagnostics require Parquet or NDJSON",
            ));
        }
        let maximum = self
            .record_bytes
            .unwrap_or(MAX_TEXT_RECORD_BYTES)
            .min(MAX_TEXT_RECORD_BYTES)
            .min(self.batch_bytes);
        let reader = Reader::open(
            &self.source,
            self.format.clone(),
            &self.diagnostics,
            maximum,
            self.action,
        )?;
        let scratch_directory = self
            .scratch_directory
            .as_deref()
            .map(|directory| {
                let directory = directory.canonicalize()?;
                if !directory.metadata()?.is_dir() {
                    return Err(ExecutionError::Configuration(
                        "scratch_directory must be a directory",
                    ));
                }
                Ok(directory)
            })
            .transpose()?;
        let execution =
            ExecutionPlan::compile_with(plugins, reader.schema().fields(), &self.steps, bind_host)?;
        if execution.requires_complete_table_budget() {
            if self.max_complete_table_bytes.is_none() {
                return Err(ExecutionError::Configuration(
                    "stateful duplicate processing requires a complete-table byte budget",
                ));
            }
            if let Reader::Parquet(source, _) = &reader {
                self.checks.check_max_rows(source.num_rows() as u64)?;
            }
        }
        self.sink
            .format
            .validate(execution.output_schema(), maximum)?;
        let publication = self
            .publication
            .take()
            .map(|mut generation| {
                generation.manifest = Generation::validate(
                    &generation.manifest,
                    std::iter::once(result_key.as_path()).chain(error_key.as_deref()),
                    &source_key,
                )?;
                Ok::<_, ExecutionError>(generation)
            })
            .transpose()?;
        let plan = FilePlan {
            source: self.source,
            source_metadata: info,
            source_identity,
            format: self.format,
            initial_reader: Mutex::new(Some(reader)),
            execution,
            sink: self.sink,
            errors: self.errors,
            publication,
            #[cfg(all(unix, feature = "ai-gate"))]
            ai_issues: None,
            scratch_directory,
            diagnostics: self.diagnostics,
            action: self.action,
            limits: self.limits,
            checks: self.checks,
            batch_rows: self.batch_rows,
            batch_bytes: self.batch_bytes,
            record_bytes: self.record_bytes,
            max_complete_table_bytes: self.max_complete_table_bytes,
            maximum,
        };
        plan.check_source_version()?;
        Ok(plan)
    }
}

impl FilePlan {
    /// Route AI diagnostics to the existing error sink or one of two generation artifacts.
    #[cfg(all(unix, feature = "ai-gate"))]
    pub fn with_ai_issue_sinks(mut self, sinks: AiIssueSinks) -> Result<Self, ExecutionError> {
        let (Some(publication), Some(errors)) = (&self.publication, &self.errors) else {
            return Err(ExecutionError::Configuration(
                "AI issue sinks require generation publication and an error sink",
            ));
        };
        if self.action != ErrorAction::RejectRow
            || !self
                .execution
                .steps()
                .any(|step| is_ai_file_step(step.plugin))
        {
            return Err(ExecutionError::Configuration(
                "AI issue sinks require an AI step and row rejection",
            ));
        }
        let extra = ai_issue_paths(publication, &sinks)?;
        Generation::validate(
            &publication.manifest,
            [&self.sink.path, &errors.path, &extra[0], &extra[1]].map(PathBuf::as_path),
            &self.source,
        )?;
        self.ai_issues = Some(sinks);
        Ok(self)
    }

    fn merges_reject_steps(&self) -> bool {
        // Parquet sources do not emit source diagnostics. Steps that can emit
        // diagnostics still end a stage so output stays ordered by step.
        self.action == ErrorAction::RejectRow
            && matches!(self.format, FileSource::Parquet(_))
            && self.limits.scratch_bytes.is_none()
    }

    #[cfg(feature = "ai-gate")]
    pub(crate) fn mapping_input_schema(&self) -> &[Field] {
        self.execution.input_schema.fields()
    }

    pub fn output_schema(&self) -> &[Field] {
        self.execution.output_schema()
    }

    /// Describe the bound file plan without executing a sink or exposing plugin parameters.
    pub fn explain(&self) -> String {
        let source_format = match self.format {
            FileSource::Parquet(_) => "Parquet",
            FileSource::Csv { .. } => TextFormat::Csv.label(),
            FileSource::Ndjson { .. } => TextFormat::Ndjson.label(),
        };
        let mut lines = vec![
            format!("{source_format} scan: {}", self.source.display()),
            "Steps:".to_owned(),
        ];
        let steps = self.execution.steps();
        if steps.len() == 0 {
            lines.push("  (none)".to_owned());
        }
        lines.extend(steps.map(|step| {
            let base = format!("  {}: {}", step.id, step.plugin);
            match step.output {
                Some(output) => format!("{base} -> {output}"),
                None => base,
            }
        }));
        if let Some(target) = &self.publication {
            lines.push(format!(
                "Generation manifest: {}",
                target.manifest.display()
            ));
        }
        let mode = if self.execution.requires_complete_table_budget() {
            "global duplicate processing"
        } else if self.execution.requires_complete_table() {
            "complete-table processing"
        } else {
            "streaming bounded batches"
        };
        let action = match self.action {
            ErrorAction::Abort => "abort on issue",
            ErrorAction::RejectRow => "reject rows",
        };
        lines.push(format!("Mode: native Rust, {mode}, {action}"));
        let sink_label = |target: &FileTarget| match target.format {
            OutputFormat::Parquet | OutputFormat::ParquetWideStrings => "Parquet",
            OutputFormat::Csv(..) => "CSV",
            OutputFormat::Ndjson => "NDJSON",
        };
        lines.push("Planned logical I/O:".to_owned());
        if !self
            .execution
            .streams_abort(self.action, self.limits.scratch_bytes.is_some())
        {
            for (position, step) in self.execution.checkpoint_steps(self.merges_reject_steps()) {
                let checkpoint = super::stage_checkpoint_name(position);
                lines.push(format!(
                    "  After step '{step}', write Parquet checkpoint {checkpoint}"
                ));
                lines.push(format!("  Read {checkpoint} for the next step"));
            }
        }
        lines.push(format!(
            "{} sink: {} (overwrite={})",
            sink_label(&self.sink),
            self.sink.path.display(),
            self.sink.overwrite,
        ));
        if let Some(errors) = &self.errors {
            lines.push(format!(
                "{} diagnostics: {}",
                sink_label(errors),
                errors.path.display()
            ));
        }
        #[cfg(all(unix, feature = "ai-gate"))]
        if let Some(sinks) = &self.ai_issues {
            lines.push(format!("NDJSON AI review: {}", sinks.review));
            lines.push(format!("NDJSON AI quarantine: {}", sinks.quarantine));
        }
        lines.join("\n")
    }

    fn check_source_version(&self) -> Result<(), ExecutionError> {
        if !same_version(&self.source_metadata, &self.source.metadata()?)
            || self.source_identity != file_identity(&self.source)?
        {
            return Err(ExecutionError::SourceChanged(
                "source changed after compile; recompile",
            ));
        }
        Ok(())
    }

    pub fn run(&self) -> Result<Report, ExecutionError> {
        self.run_published().map(|report| report.report)
    }

    pub fn run_published(&self) -> Result<FileReport, ExecutionError> {
        self.run_with_cancellation(None)
    }

    pub fn run_with_cancellation(
        &self,
        cancellation: Option<&'static RunCancellation>,
    ) -> Result<FileReport, ExecutionError> {
        let mut budget = RunBudget::start(self.limits);
        if let Some(flag) = cancellation {
            budget = budget.with_cancellation(flag);
        }
        self.run_with_budget(budget)
    }

    #[cfg(feature = "python")]
    pub(crate) fn run_with_host_check(
        &self,
        check: fn() -> Result<(), RunBudgetError>,
    ) -> Result<FileReport, ExecutionError> {
        self.run_with_budget(RunBudget::start(self.limits).with_host_check(check))
    }

    fn run_with_budget(&self, budget: RunBudget) -> Result<FileReport, ExecutionError> {
        self.check_source_version()?;
        if let Some(expected) = &self.checks.sha256 {
            let source = &self.source;
            let digest = regular_file(source)
                .and_then(crate::file_digest::sha256_hex)
                .map_err(|error| source_io(source, error))?;
            self.check_source_version()?;
            if digest != *expected {
                return Err(ExecutionError::Source(
                    "source sha256 does not match the configured digest",
                ));
            }
        }
        let mut sink = self.sink.clone();
        let mut errors = self.errors.clone();
        // Resolve the actual parents before checking aliases or staging files.
        sink.path = target_path(&sink.path, true)?;
        if let Some(errors) = errors.as_mut() {
            errors.path = target_path(&errors.path, true)?;
        }
        let results = &sink.path;
        let error_path = errors.as_ref().map(|target| target.path.as_path());
        #[cfg(all(unix, feature = "ai-gate"))]
        let extra_paths = self
            .publication
            .as_ref()
            .zip(self.ai_issues.as_ref())
            .map(|(publication, sinks)| ai_issue_paths(publication, sinks))
            .transpose()?;
        #[cfg(not(all(unix, feature = "ai-gate")))]
        let extra_paths: Option<[PathBuf; 2]> = None;
        validate_destinations(&self.source, self.source_identity, results, error_path)?;
        if let Some(target) = &self.publication {
            Generation::validate(
                &target.manifest,
                std::iter::once(results.as_path())
                    .chain(error_path)
                    .chain(extra_paths.iter().flatten().map(PathBuf::as_path)),
                &self.source,
            )?;
        } else if let Some(errors) = error_path
            && results
                .symlink_metadata()
                .is_err_and(|e| e.kind() == io::ErrorKind::NotFound)
            && errors
                .symlink_metadata()
                .is_err_and(|e| e.kind() == io::ErrorKind::NotFound)
            && parent(results) == parent(errors)
            && names_alias(results, errors)?
        {
            return Err(ExecutionError::Configuration(
                "source, result and error sink must designate different files",
            ));
        }
        budget.deadline().map_err(component)?;
        let maximum = self.maximum;
        // Consume the already-open compile-time reader once. Further runs open independent readers.
        let initial_reader = self
            .initial_reader
            .lock()
            .map_err(|_| ExecutionError::Configuration("could not acquire the source reader"))?
            .take();
        let reader = match initial_reader {
            Some(reader) => reader,
            None => {
                let reader = Reader::open(
                    &self.source,
                    self.format.clone(),
                    &self.diagnostics,
                    maximum,
                    self.action,
                )?;
                self.check_source_version()?;
                reader
            }
        };
        if let Reader::Parquet(source, _) = &reader {
            let rows = source.num_rows() as u64;
            self.checks.check_min_rows(rows)?;
            self.checks.check_max_rows(rows)?;
        }
        let scratch = self
            .scratch_directory
            .as_ref()
            .map(|directory| private_dir(directory))
            .transpose()?;
        let generation = self
            .publication
            .clone()
            .map(Generation::prepare)
            .transpose()?;
        let generation_mode = generation.is_some();
        let target = prepare_target(sink.path, sink.overwrite, generation_mode)?;
        let error_files = errors
            .map(|target| {
                let staged = prepare_target(target.path, target.overwrite, generation_mode)?;
                let sink = if matches!(target.format, OutputFormat::Ndjson) {
                    let file = BufWriter::new(
                        File::options()
                            .create_new(true)
                            .write(true)
                            .open(staged.staged())?,
                    );
                    Sink::Ndjson(NdjsonWriter::new(file, None))
                } else {
                    Sink::open(
                        &staged.staged(),
                        &diagnostic_fields(),
                        target.format,
                        maximum,
                    )?
                };
                Ok::<_, ExecutionError>((staged, sink))
            })
            .transpose()?;
        let (errors, error_sink) =
            error_files.map_or((None, None), |(path, sink)| (Some(path), Some(sink)));
        let extra_targets = extra_paths
            .map(|[review, quarantine]| {
                Ok::<_, ExecutionError>([
                    prepare_target(review, false, true)?,
                    prepare_target(quarantine, false, true)?,
                ])
            })
            .transpose()?;
        #[cfg(all(unix, feature = "ai-gate"))]
        let ai_issues = self
            .ai_issues
            .as_ref()
            .zip(extra_targets.as_ref())
            .map(|(policy, [review, quarantine])| {
                let open = |target: &StagedTarget| {
                    File::options()
                        .write(true)
                        .create_new(true)
                        .open(target.staged())
                        .map(BufWriter::new)
                };
                Ok::<_, io::Error>(AiIssueWriters {
                    policy,
                    review: open(review)?,
                    quarantine: open(quarantine)?,
                })
            })
            .transpose()?;
        let mut ports = Ports {
            reader,
            result: Sink::open(
                &target.staged(),
                self.execution.output_schema(),
                sink.format,
                maximum,
            )?,
            errors: error_sink,
            pending: Vec::new(),
            #[cfg(all(unix, feature = "ai-gate"))]
            ai_issues,
            source_checks: &self.checks,
            batch_rows: self.batch_rows,
            batch_bytes: self.batch_bytes,
            record_limit: self.record_bytes,
            input_rows: 0,
        };
        let report = self.execution.execute_file(
            &mut ports,
            ExecuteOptions {
                scratch: scratch.as_ref().unwrap_or(&target.temporary).path(),
                budget: &budget,
                action: self.action,
                diagnostics: &self.diagnostics,
                max_complete_table_bytes: self.max_complete_table_bytes,
            },
            self.merges_reject_steps(),
        )?;
        self.checks.check_min_rows(report.input_rows)?;
        ports.drain_events()?;
        ports.result.finish()?;
        if let Some(sink) = ports.errors {
            sink.finish()?;
        }
        #[cfg(all(unix, feature = "ai-gate"))]
        if let Some(sinks) = ports.ai_issues {
            sinks.finish()?;
        }
        let paths = std::iter::once(target.staged())
            .chain(errors.iter().map(StagedTarget::staged))
            .chain(extra_targets.iter().flatten().map(StagedTarget::staged))
            .collect::<Vec<_>>();
        budget.outputs(&paths).map_err(component)?;
        if !same_version(&self.source_metadata, &self.source.metadata()?)
            || self.source_identity != file_identity(&self.source)?
        {
            return Err(ExecutionError::SourceChanged(
                "source changed during execution",
            ));
        }
        if let Some(generation) = generation {
            let path = generation.path().to_owned();
            return generation
                .publish(
                    &target,
                    errors.as_ref(),
                    extra_targets.as_ref(),
                    report,
                    &budget,
                )
                .map_err(|error| publish_error(&path, error));
        }
        target
            .publish(Some(&budget))
            .map_err(|error| publish_error(&target.destination, error))?;
        if let Some(errors) = &errors {
            // Once the result is visible, finish its companion publication as well.
            errors
                .publish(None)
                .map_err(|cause| ExecutionError::PartialPublication {
                    output: target.destination.clone(),
                    path: errors.destination.clone(),
                    cause: Box::new(cause),
                })?;
        }
        Ok(FileReport {
            report,
            output_file: target.destination,
            error_file: errors.map(|target| target.destination),
            review_file: None,
            quarantine_file: None,
            manifest_file: None,
        })
    }
}

#[cfg(all(unix, feature = "ai-gate"))]
fn ai_issue_paths(
    publication: &GenerationTarget,
    sinks: &AiIssueSinks,
) -> Result<[PathBuf; 2], ExecutionError> {
    for name in [&sinks.review, &sinks.quarantine] {
        crate::config_file::validate_artifact_name(name).map_err(component)?;
    }
    let folder = parent(&publication.manifest);
    Ok([folder.join(&sinks.review), folder.join(&sinks.quarantine)])
}

fn publish_error(path: &Path, cause: ExecutionError) -> ExecutionError {
    if matches!(cause, ExecutionError::PublicationDurability(_))
        || matches!(&cause, ExecutionError::Component(error) if error.is::<RunBudgetError>())
    {
        return cause;
    }
    ExecutionError::Publication {
        path: path.to_owned(),
        cause: Box::new(cause),
    }
}

fn prepare_target(
    path: PathBuf,
    overwrite: bool,
    generation: bool,
) -> Result<StagedTarget, ExecutionError> {
    StagedTarget::prepare(path.clone(), overwrite, generation)
        .map_err(|cause| publish_error(&path, cause))
}

struct Workspace {
    directory: tempfile::TempDir,
    #[cfg(unix)]
    _lease: crate::publication::PublicationLock,
}

impl Workspace {
    fn path(&self) -> &Path {
        self.directory.path()
    }
}

fn names_alias(first: &Path, second: &Path) -> Result<bool, ExecutionError> {
    let directory = private_dir(parent(first))?;
    let probe = directory.path().join("probe");
    fs::create_dir(&probe)?;
    let first = first.file_name().expect("resolved output name");
    let second = second.file_name().expect("resolved diagnostics name");
    File::options()
        .write(true)
        .create_new(true)
        .open(probe.join(first))?;
    match probe.join(second).symlink_metadata() {
        Ok(_) => Ok(true),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error.into()),
    }
}

fn private_dir(parent: &Path) -> Result<Workspace, ExecutionError> {
    let directory = tempfile::Builder::new()
        .prefix(".datamorph-run-")
        .rand_bytes(8)
        .tempdir_in(parent)?;
    #[cfg(unix)]
    let lease = {
        crate::publication::secure_staging_directory(directory.path())?;
        let lease = crate::publication::PublicationLock::acquire(directory.path())?;
        crate::workspace::mark_workspace(directory.path())?;
        lease
    };
    #[cfg(windows)]
    crate::windows_acl::private_directory(directory.path())?;
    Ok(Workspace {
        directory,
        #[cfg(unix)]
        _lease: lease,
    })
}

#[cfg(unix)]
type FileIdentity = (u64, u64);
#[cfg(windows)]
type FileIdentity = crate::windows_acl::Identity;
#[cfg(not(any(unix, windows)))]
type FileIdentity = ();

fn file_identity(path: &Path) -> io::Result<Option<FileIdentity>> {
    let metadata = match path.metadata() {
        Ok(info) => info,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error),
    };
    if !metadata.is_file() {
        return Ok(None);
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        Ok(Some((metadata.dev(), metadata.ino())))
    }
    #[cfg(windows)]
    {
        crate::windows_acl::identity(path).map(Some)
    }
    #[cfg(not(any(unix, windows)))]
    Ok(None)
}

fn validate_destinations(
    source: &Path,
    source_id: Option<FileIdentity>,
    result: &Path,
    errors: Option<&Path>,
) -> Result<(), ExecutionError> {
    let result_id = file_identity(result)?;
    let error_id = errors.map(file_identity).transpose()?.flatten();
    if source == result || source_id.is_some_and(|id| Some(id) == result_id) {
        return Err(ExecutionError::Configuration(
            "source and sink must designate different files",
        ));
    }
    if errors.is_some_and(|path| path == source || path == result)
        || source_id.is_some_and(|id| Some(id) == error_id)
        || result_id.is_some_and(|id| Some(id) == error_id)
    {
        return Err(ExecutionError::Configuration(
            "source, result and error sink must designate different files",
        ));
    }
    Ok(())
}

impl HostLimits {
    fn verify(&self) -> Result<(), ExecutionError> {
        use crate::cgroup::{CgroupV2, Controller};
        let configured = [
            (
                self.memory_bytes,
                Controller::Memory,
                "hard memory budget is not enforced by cgroup",
            ),
            (
                self.cpu_millicores,
                Controller::Cpu,
                "hard CPU budget is not enforced by cgroup",
            ),
            (
                self.max_tasks,
                Controller::Tasks,
                "hard task budget is not enforced by cgroup",
            ),
        ];
        if configured.iter().all(|(limit, _, _)| limit.is_none()) {
            return Ok(());
        }
        let group = CgroupV2::current().map_err(component)?;
        for (limit, controller, message) in configured {
            if let Some(limit) = limit
                && group
                    .effective_limit(controller)
                    .map_err(component)?
                    .is_none_or(|effective| effective > u128::from(limit))
            {
                return Err(ExecutionError::Resource(message));
            }
        }
        Ok(())
    }
}

#[cfg(unix)]
impl From<crate::publication::PublicationReadError> for ExecutionError {
    fn from(error: crate::publication::PublicationReadError) -> Self {
        component(error)
    }
}

struct Generation {
    #[cfg(unix)]
    manifest: StagedTarget,
}

impl Generation {
    #[cfg(unix)]
    fn path(&self) -> &Path {
        &self.manifest.destination
    }

    #[cfg(not(unix))]
    fn path(&self) -> &Path {
        Path::new("")
    }

    #[cfg(unix)]
    fn validate<'a>(
        path: &Path,
        artifacts: impl IntoIterator<Item = &'a Path>,
        source: &Path,
    ) -> Result<PathBuf, ExecutionError> {
        let folder = parent(path).canonicalize()?;
        let name = artifact_name(path)?;
        let manifest = folder.join(name);
        let manifest_identity = file_identity(&manifest)?;
        let source_identity = file_identity(source)?;
        if manifest == source || manifest_identity.is_some() && manifest_identity == source_identity
        {
            return Err(ExecutionError::Configuration(
                "source and publication manifest must differ",
            ));
        }
        let mut names = std::collections::BTreeSet::from([name.to_lowercase()]);
        for path in artifacts {
            let identity = file_identity(path)?;
            if parent(path) != folder
                || !names.insert(artifact_name(path)?.to_lowercase())
                || manifest_identity.is_some() && identity == manifest_identity
                || path == source
                || source_identity.is_some() && identity == source_identity
            {
                return Err(ExecutionError::Configuration(
                    "publication requires distinct paths in a shared output directory",
                ));
            }
        }
        Ok(manifest)
    }

    #[cfg(not(unix))]
    fn validate<'a>(
        _: &Path,
        _: impl IntoIterator<Item = &'a Path>,
        _: &Path,
    ) -> Result<PathBuf, ExecutionError> {
        Err(ExecutionError::Configuration(
            "generation publication requires POSIX file descriptors",
        ))
    }

    #[cfg(unix)]
    fn prepare(config: GenerationTarget) -> Result<Self, ExecutionError> {
        Ok(Self {
            manifest: prepare_target(config.manifest, config.overwrite, false)?,
        })
    }

    #[cfg(not(unix))]
    fn prepare(_: GenerationTarget) -> Result<Self, ExecutionError> {
        Err(ExecutionError::Configuration(
            "generation publication requires POSIX file descriptors",
        ))
    }

    #[cfg(unix)]
    fn publish(
        self,
        target: &StagedTarget,
        errors: Option<&StagedTarget>,
        ai_issues: Option<&[StagedTarget; 2]>,
        report: Report,
        budget: &RunBudget,
    ) -> Result<FileReport, ExecutionError> {
        use crate::{
            file_digest::hex_digest,
            publication::{StagedGeneration, stage_artifact, sync_directory, write_manifest},
        };
        use ring::rand::{SecureRandom, SystemRandom};

        let mut bytes = [0; 16];
        SystemRandom::new()
            .fill(&mut bytes)
            .map_err(|_| ExecutionError::Resource("could not generate publication ID"))?;
        bytes[6] = (bytes[6] & 15) | 64;
        bytes[8] = (bytes[8] & 63) | 128;
        let id = hex_digest(&bytes);
        let folder = parent(&self.manifest.destination);
        let artifacts = self.manifest.temporary.path().join("artifacts");
        fs::create_dir(&artifacts)?;
        let stage = |target: &StagedTarget| -> Result<PublicationArtifact, ExecutionError> {
            let name = artifact_name(&target.destination)?;
            let fingerprint = stage_artifact(&target.staged(), &artifacts, name)?;
            Ok(PublicationArtifact {
                name: name.to_owned(),
                size: fingerprint.size,
                sha256: fingerprint.sha256,
            })
        };
        let output = stage(target)?;
        let errors = errors.map(&stage).transpose()?;
        let (review, quarantine) = if let Some([review, quarantine]) = ai_issues {
            (Some(stage(review)?), Some(stage(quarantine)?))
        } else {
            (None, None)
        };
        sync_directory(&artifacts)?;
        let run_id = format!(
            "{}-{}-{}-{}-{}",
            &id[..8],
            &id[8..12],
            &id[12..16],
            &id[16..20],
            &id[20..]
        );
        let manifest = PublicationManifest {
            schema_version: if review.is_some() { 2 } else { 1 },
            run_id,
            output,
            errors,
            review,
            quarantine,
            report,
        };
        let pending_manifest = self.manifest.staged();
        write_manifest(
            &pending_manifest,
            &serde_json::to_vec(&manifest).map_err(component)?,
        )?;
        let generation = folder.join(manifest.generation()?);
        let staged = StagedGeneration {
            artifacts: &artifacts,
            generation: &generation,
            pending_manifest: &pending_manifest,
            manifest: &self.manifest.destination,
        };
        staged
            .publish(
                || budget.deadline().map_err(component),
                || {
                    let mode = self.manifest.prepare_commit(true)?;
                    budget.deadline().map_err(component)?;
                    Ok(mode)
                },
                |folder| sync_directory(folder).map_err(Into::into),
            )
            .or_else(|error| {
                budget.deadline().map_err(component)?;
                Err(error)
            })?
            .map_err(|error| ExecutionError::PublicationDurability(Box::new(error)))?;
        Ok(FileReport {
            report: manifest.report,
            output_file: generation.join(manifest.output.name),
            error_file: manifest.errors.map(|error| generation.join(error.name)),
            review_file: manifest.review.map(|review| generation.join(review.name)),
            quarantine_file: manifest
                .quarantine
                .map(|quarantine| generation.join(quarantine.name)),
            manifest_file: Some(self.manifest.destination),
        })
    }

    #[cfg(not(unix))]
    fn publish(
        self,
        _: &StagedTarget,
        _: Option<&StagedTarget>,
        _: Option<&[StagedTarget; 2]>,
        _: Report,
        _: &RunBudget,
    ) -> Result<FileReport, ExecutionError> {
        Err(ExecutionError::Configuration(
            "generation publication requires POSIX file descriptors",
        ))
    }
}

#[cfg(unix)]
fn artifact_name(path: &Path) -> Result<&str, ExecutionError> {
    let name =
        path.file_name()
            .and_then(|name| name.to_str())
            .ok_or(ExecutionError::Configuration(
                "publication requires a UTF-8 artifact name",
            ))?;
    crate::config_file::validate_artifact_name(name).map_err(component)?;
    Ok(name)
}

#[cfg(unix)]
#[derive(Debug, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct PublicationArtifact {
    pub name: String,
    pub size: u64,
    pub sha256: String,
}

#[cfg(unix)]
#[derive(Debug, serde::Deserialize, serde::Serialize)]
pub struct PublicationManifest {
    pub schema_version: u32,
    pub run_id: String,
    pub output: PublicationArtifact,
    pub errors: Option<PublicationArtifact>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub review: Option<PublicationArtifact>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub quarantine: Option<PublicationArtifact>,
    #[serde(flatten)]
    pub report: Report,
}

#[cfg(unix)]
impl PublicationManifest {
    fn artifacts(&self) -> impl Iterator<Item = &PublicationArtifact> {
        std::iter::once(&self.output)
            .chain(self.errors.as_ref())
            .chain(self.review.as_ref())
            .chain(self.quarantine.as_ref())
    }

    fn generation(&self) -> Result<String, ExecutionError> {
        let invalid = || ExecutionError::Configuration("invalid publication manifest");
        let mut names = std::collections::BTreeSet::new();
        let version_matches = match self.schema_version {
            1 => self.review.is_none() && self.quarantine.is_none(),
            2 => self.errors.is_some() && self.review.is_some() && self.quarantine.is_some(),
            _ => false,
        };
        if !version_matches
            || self.run_id.len() != 36
            || !self.run_id.bytes().enumerate().all(|(index, ch)| {
                if matches!(index, 8 | 13 | 18 | 23) {
                    ch == b'-'
                } else {
                    ch.is_ascii_hexdigit()
                }
            })
            || self
                .report
                .output_rows
                .checked_add(self.report.rejected_rows)
                .and_then(|total| total.checked_add(self.report.duplicate_rows_removed))
                != Some(self.report.input_rows)
            || self
                .report
                .error_counts_by_code
                .values()
                .try_fold(0_u64, |sum, &count| sum.checked_add(count))
                != Some(self.report.error_count)
            || self
                .artifacts()
                .any(|artifact| !names.insert(artifact.name.to_lowercase()))
        {
            return Err(invalid());
        }
        Ok(format!(
            "datamorph-generation-{}",
            self.run_id.replace('-', "").to_ascii_lowercase()
        ))
    }

    /// Verify the committed artifacts against the visible manifest.
    pub fn recover(path: &Path) -> Result<Self, ExecutionError> {
        use crate::publication::{RecoveryArtifact, RecoveryDirectory};
        let folder = RecoveryDirectory::open(parent(path))?;
        let name = artifact_name(path)?;
        let data = folder.read_manifest(name.as_ref())?;
        let manifest: Self = serde_json::from_slice(&data)
            .map_err(|_| ExecutionError::Configuration("invalid publication manifest"))?;
        let artifacts = manifest.artifacts().map(|item| RecoveryArtifact {
            name: &item.name,
            size: Some(item.size),
            sha256: &item.sha256,
        });
        folder
            .verify_generation(manifest.generation()?.as_ref(), artifacts)
            .map_err(component)?;
        Ok(manifest)
    }
}
