use std::{
    collections::BTreeMap,
    io,
    path::{Path, PathBuf},
};

use polars_arrow::{
    array::{Array, BooleanArray, StructArray},
    datatypes::ArrowDataType,
};
use pyo3::{
    create_exception,
    exceptions::{PyFileExistsError, PyRuntimeError},
    prelude::*,
    types::{PyCapsule, PyModule},
};

use super::{TextBatch, arrow_reader, arrow_struct, csv_encoding_error, source_io_error};
use crate::{
    cli_failure::{Exit, Failure, Operation},
    csv::CsvError,
    csv_output::CsvWriteError,
    execution::{ExecutionError, FilePipeline, FilePlan, PlanPlugin},
    native_plugins::{NativeIssue, NativePluginError, NativePlugins, NativeResult},
    ndjson::{NdjsonError, NdjsonWriteError},
    parquet::CheckpointReadError,
    run_budget::RunBudgetError,
    text::source::TextSourceError,
};

create_exception!(rust, _NativePlanError, PyRuntimeError);

fn plan_error(py: Python<'_>, error: ExecutionError, phase: Operation, exit: Exit) -> PyErr {
    if let ExecutionError::Component(component) = &error
        && let Some(CsvWriteError::Unencodable { encoding, value }) = component.downcast_ref()
    {
        return csv_encoding_error(py, *encoding, value);
    }
    if let ExecutionError::Plugin {
        cause: NativePluginError::Host(cause),
        ..
    } = &error
        && let Some(error) = cause.downcast_ref::<PyErr>()
    {
        return error.clone_ref(py);
    }
    if let ExecutionError::Component(component) = &error
        && let Some(RunBudgetError::Host(cause)) = component.downcast_ref()
        && let Some(error) = cause.downcast_ref::<PyErr>()
    {
        return error.clone_ref(py);
    }
    let rule_message = match &error {
        ExecutionError::Aborted(event) => Some(event.message.clone()),
        _ => None,
    };
    let detail_message = match &error {
        ExecutionError::Plugin {
            step,
            plugin,
            cause:
                cause @ (NativePluginError::InvalidParameter { .. }
                | NativePluginError::InvalidParameters
                | NativePluginError::InvalidParameterPath(_)
                | NativePluginError::MissingParameter(_)
                | NativePluginError::ParametersNotEmpty(_)
                | NativePluginError::MissingDuplicateKey
                | NativePluginError::MissingColumn(_)
                | NativePluginError::InputDtype(_)
                | NativePluginError::UnexpectedDtype(_)
                | NativePluginError::Roles { .. }),
            ..
        } => Some(format!("step '{step}', plugin '{plugin}': {cause}")),
        ExecutionError::NullIssue { .. }
        | ExecutionError::InvalidSourceValue { .. }
        | ExecutionError::SourceMinRows { .. }
        | ExecutionError::SourceMaxRows { .. }
        | ExecutionError::CsvNullCollision { .. } => Some(error.to_string()),
        ExecutionError::Resource(message)
        | ExecutionError::SourceChanged(message)
        | ExecutionError::Source(message)
        | ExecutionError::Configuration(message) => Some((*message).to_owned()),
        ExecutionError::Schema(message) => Some(message.clone()),
        ExecutionError::Component(component) => component_detail(component.as_ref(), phase),
        _ => None,
    };
    let cause = match &error {
        ExecutionError::PartialPublication { cause, path, .. } => {
            publication_cause(py, cause, Some(path))
        }
        ExecutionError::PublicationDurability(cause) => publication_cause(py, cause, None),
        _ => None,
    };
    let failure = Failure::execution(error, phase, exit);
    match serde_json::to_string(&failure) {
        Ok(detail) => {
            let detail_message = if failure.exit == Exit::Rejected {
                rule_message
            } else {
                detail_message
            };
            let error =
                _NativePlanError::new_err((detail, detail_message, failure.exit == Exit::Rejected));
            if cause.is_some() {
                error.set_cause(py, cause);
            }
            error
        }
        Err(_) => PyRuntimeError::new_err("could not encode the native pipeline error"),
    }
}

fn publication_cause(py: Python<'_>, cause: &ExecutionError, path: Option<&Path>) -> Option<PyErr> {
    let io_error = match cause {
        ExecutionError::Io(error) => error,
        ExecutionError::Component(error) => {
            if let Some(io_error) = error.downcast_ref::<io::Error>() {
                io_error
            } else {
                error.source()?.downcast_ref::<io::Error>()?
            }
        }
        _ => return None,
    };
    if let Some(code) = io_error.raw_os_error() {
        return Some(source_io_error(io::Error::from_raw_os_error(code), path));
    }
    if io_error.kind() == io::ErrorKind::AlreadyExists {
        let errno = PyModule::import(py, "errno").and_then(|module| module.getattr("EEXIST"));
        if let Ok(errno) = errno {
            return Some(PyFileExistsError::new_err((
                errno.unbind(),
                "publication destination changed",
                path.map(Path::to_owned),
            )));
        }
    }
    Some(io::Error::from(io_error.kind()).into())
}

fn component_detail(error: &(dyn std::error::Error + 'static), phase: Operation) -> Option<String> {
    if let Some(error) = error.downcast_ref::<TextSourceError>() {
        return match error {
            TextSourceError::Csv {
                cause: CsvError::Io(_),
                ..
            }
            | TextSourceError::Ndjson {
                cause: NdjsonError::Io(_),
                ..
            } => None,
            TextSourceError::Csv {
                index,
                cause,
                encoding,
            } => {
                let position = index.map_or_else(
                    || "header".to_owned(),
                    |index| format!("record {}", u128::from(index) + 1),
                );
                if matches!(cause, CsvError::InvalidEncoding) {
                    Some(format!(
                        "CSV source {position}: invalid {}",
                        encoding.as_str().to_ascii_uppercase()
                    ))
                } else {
                    Some(format!("CSV {position}: {cause}"))
                }
            }
            TextSourceError::Json {
                index,
                column: Some(_),
                ..
            } => Some(format!("CSV record {}: {error}", u128::from(*index) + 1)),
            TextSourceError::Ndjson { index, .. }
            | TextSourceError::Json { index, .. }
            | TextSourceError::ExpectedObject(index)
            | TextSourceError::UnknownKey(index) => {
                Some(format!("NDJSON record {}: {error}", u128::from(*index) + 1))
            }
            _ => None,
        };
    }
    if let Some(error) = error.downcast_ref::<CsvWriteError>() {
        return match error {
            CsvWriteError::Io(_) => None,
            _ => Some(error.to_string()),
        };
    }
    if let Some(NdjsonWriteError::Limit(error)) = error.downcast_ref::<NdjsonWriteError>() {
        return Some(error.to_string());
    }
    if let Some(error) = error.downcast_ref::<CheckpointReadError>() {
        return match error {
            CheckpointReadError::UnsupportedType(..) => Some(error.to_string()),
            CheckpointReadError::Decode(_) | CheckpointReadError::Invalid
                if matches!(phase, Operation::Compile) =>
            {
                Some("could not read the source schema".to_owned())
            }
            _ => None,
        };
    }
    match error.downcast_ref::<RunBudgetError>() {
        Some(error @ (RunBudgetError::Deadline(_) | RunBudgetError::Limit { .. })) => {
            Some(error.to_string())
        }
        _ => None,
    }
}

#[derive(FromPyObject)]
struct HostIssue {
    code: String,
    message: String,
    field: Option<String>,
    raw: bool,
    raw_from_field: bool,
}

fn host_error(error: PyErr) -> NativePluginError {
    NativePluginError::Host(Box::new(error))
}

fn bind_host(
    py: Python<'_>,
    binder: &Py<PyAny>,
    schema: &StructArray,
) -> Result<PlanPlugin, NativePluginError> {
    let adapter = binder
        .call1(py, (TextBatch(schema.clone()),))
        .map_err(host_error)?;
    let issues: Vec<HostIssue> = adapter
        .bind(py)
        .getattr("issues")
        .and_then(|items| items.extract())
        .map_err(host_error)?;
    let batch_independent = adapter
        .bind(py)
        .getattr("batch_independent")
        .and_then(|value| value.extract())
        .map_err(host_error)?;
    let kernel = Box::new(move |batch: &StructArray| {
        Python::attach(|py| {
            let capsule = adapter
                .call1(py, (TextBatch(batch.clone()),))
                .map_err(host_error)?;
            let capsule = capsule
                .cast_bound::<PyCapsule>(py)
                .map_err(|_| NativePluginError::ChangedSchema)?;
            let mut reader = arrow_reader(capsule).map_err(host_error)?;
            let dtype = reader.field().dtype().clone();
            if !matches!(dtype, ArrowDataType::Struct(_)) {
                return Err(NativePluginError::ChangedSchema);
            }
            // SAFETY: the installed Polars runtime exported a rechunked DataFrame.
            let packed = match unsafe { reader.next() } {
                Some(Ok(array)) => arrow_struct(array.as_ref()).map_err(host_error)?.clone(),
                None if batch.is_empty() => StructArray::new_empty(dtype),
                _ => return Err(NativePluginError::ChangedSchema),
            };
            // SAFETY: any remaining chunk belongs to the same validated Polars stream.
            if unsafe { reader.next() }.is_some() || packed.null_count() != 0 {
                return Err(NativePluginError::ChangedSchema);
            }
            let (value, masks) = packed
                .values()
                .split_first()
                .ok_or(NativePluginError::ChangedSchema)?;
            if masks.len() != issues.len() + issues.iter().filter(|issue| issue.raw).count() {
                return Err(NativePluginError::UnexpectedIssues);
            }
            let (masks, raw) = masks.split_at(issues.len());
            let mut raw = raw.iter();
            let issues = issues
                .iter()
                .zip(masks)
                .map(|(issue, mask)| {
                    let mask = mask
                        .as_any()
                        .downcast_ref::<BooleanArray>()
                        .ok_or(NativePluginError::ChangedSchema)?;
                    Ok(NativeIssue {
                        mask: mask.clone(),
                        code: issue.code.clone().into(),
                        message: issue.message.clone().into(),
                        field: issue.field.clone(),
                        raw_value_field: if issue.raw || issue.raw_from_field {
                            issue.field.clone()
                        } else {
                            None
                        },
                        raw_values: if issue.raw { raw.next().cloned() } else { None },
                    })
                })
                .collect::<Result<_, _>>()?;
            Ok(NativeResult {
                value: value.clone(),
                issues,
            })
        })
    });
    Ok(PlanPlugin::Host {
        kernel,
        batch_independent,
    })
}

fn check_signals() -> Result<(), RunBudgetError> {
    Python::attach(|py| py.check_signals()).map_err(|error| RunBudgetError::Host(Box::new(error)))
}

#[pyfunction]
fn _native_ubl_available(py: Python<'_>) -> bool {
    py.detach(|| crate::ubl::Library::load().is_ok())
}

#[pyclass(module = "chooong.datamorph.rust", frozen, name = "_NativeFilePlan")]
struct PyNativeFilePlan(FilePlan);

#[pymethods]
impl PyNativeFilePlan {
    #[new]
    #[pyo3(signature = (config, base, diagnostic_key, host_steps))]
    fn new(
        py: Python<'_>,
        config: &[u8],
        base: PathBuf,
        diagnostic_key: Option<&[u8]>,
        host_steps: BTreeMap<usize, Py<PyAny>>,
    ) -> PyResult<Self> {
        let pipeline = FilePipeline::from_json(config, &base, diagnostic_key)
            .map_err(|error| plan_error(py, error, Operation::Configure, Exit::Configuration))?;
        let plan = py
            .detach(|| {
                let plugins = NativePlugins::default();
                pipeline.compile_with(&plugins, |index, _, schema| {
                    host_steps
                        .get(&index)
                        .map(|binder| Python::attach(|py| bind_host(py, binder, schema)))
                        .transpose()
                })
            })
            .map_err(|error| plan_error(py, error, Operation::Compile, Exit::Configuration))?;
        Ok(Self(plan))
    }

    fn explain(&self) -> String {
        self.0.explain()
    }

    fn output_schema(&self) -> TextBatch {
        TextBatch(StructArray::new_empty(ArrowDataType::Struct(
            self.0.output_schema().to_vec(),
        )))
    }

    fn run<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let result = py
            .detach(|| self.0.run_with_host_check(check_signals))
            .map_err(|error| plan_error(py, error, Operation::Run, Exit::Failed))?;
        let report = result.report;
        let counts = py
            .import("types")?
            .getattr("MappingProxyType")?
            .call1((report.error_counts_by_code,))?;
        py.import("chooong.datamorph.pipeline")?
            .getattr("ExecutionReport")?
            .call1((
                report.input_rows,
                report.output_rows,
                report.rejected_rows,
                report.error_count,
                counts,
                result.output_file,
                result.error_file,
                report.duplicate_rows_removed,
                result.manifest_file,
            ))
    }
}

pub(super) fn register(module: &Bound<'_, PyModule>) -> PyResult<()> {
    module.add_function(wrap_pyfunction!(_native_ubl_available, module)?)?;
    module.add(
        "_NativePlanError",
        module.py().get_type::<_NativePlanError>(),
    )?;
    module.add_class::<PyNativeFilePlan>()
}
