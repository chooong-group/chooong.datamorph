use std::path::PathBuf;

use polars_arrow::{array::StructArray, datatypes::ArrowDataType};
use pyo3::{create_exception, exceptions::PyRuntimeError, prelude::*};

use super::TextBatch;
use crate::{
    cli_failure::{Exit, Failure, Operation},
    execution::{ExecutionError, FilePipeline, FilePlan},
    native_plugins::NativePlugins,
    run_budget::RunBudgetError,
};

create_exception!(rust, _NativePlanError, PyRuntimeError);

fn plan_error(py: Python<'_>, error: ExecutionError, phase: Operation, exit: Exit) -> PyErr {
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
    let failure = Failure::execution(error, phase, exit);
    match serde_json::to_string(&failure) {
        Ok(detail) => {
            let rule_message = rule_message.filter(|_| failure.exit == Exit::Rejected);
            _NativePlanError::new_err((detail, rule_message))
        }
        Err(_) => PyRuntimeError::new_err("could not encode the native pipeline error"),
    }
}

fn check_signals() -> Result<(), RunBudgetError> {
    Python::attach(|py| py.check_signals()).map_err(|error| RunBudgetError::Host(Box::new(error)))
}

#[pyclass(module = "chooong.datamorph.rust", frozen, name = "_NativeFilePlan")]
struct PyNativeFilePlan(FilePlan);

#[pymethods]
impl PyNativeFilePlan {
    #[new]
    #[pyo3(signature = (config, base, diagnostic_key))]
    fn new(
        py: Python<'_>,
        config: &[u8],
        base: PathBuf,
        diagnostic_key: Option<&[u8]>,
    ) -> PyResult<Self> {
        let pipeline = FilePipeline::from_json(config, &base, diagnostic_key)
            .map_err(|error| plan_error(py, error, Operation::Configure, Exit::Configuration))?;
        let plan = py
            .detach(|| pipeline.compile(&NativePlugins::default()))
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
    module.add(
        "_NativePlanError",
        module.py().get_type::<_NativePlanError>(),
    )?;
    module.add_class::<PyNativeFilePlan>()
}
