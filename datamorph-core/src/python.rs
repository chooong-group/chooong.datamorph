//! CPython bindings for the native DataMorph components.

use std::collections::HashSet;
use std::fs::File;
use std::io::{self, BufReader, BufWriter, Seek, SeekFrom};
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};

use polars_arrow::array::{Array, StructArray};
use polars_arrow::datatypes::{ArrowDataType, Field};
use polars_arrow::ffi::{ArrowArrayStream, ArrowArrayStreamReader, export_iterator};
use pyo3::PyTraverseError;
use pyo3::create_exception;
use pyo3::exceptions::{PyNotImplementedError, PyOSError, PyRuntimeError, PyValueError};
use pyo3::gc::PyVisit;
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyCapsule, PyDict, PyInt, PyIterator, PyList, PyString};

use crate::calendar::{self, PersianYearError};
use crate::cgroup::{self, CgroupError, Controller};
use crate::column_concat::{self, ConcatColumns, ConcatError};
use crate::column_split;
use crate::config::{
    self, CsvDialect, CsvDialectError, PIPELINE_SCHEMA_VERSION, TextSchema, TextSchemaError,
};
use crate::config_file::{self, ConfigFileError, ConfigurationFile, MAX_CONFIG_BYTES};
use crate::csv::{CsvEncoding, CsvError, CsvReader};
use crate::csv_output::{self, CsvOutputColumn, CsvOutputFormat, CsvWriteError, CsvWriter};
use crate::diagnostics::events;
use crate::diagnostics::{DiagnosticAction, DiagnosticConfigError, ErrorAction};
use crate::dtypes::{Dtype, MAX_DECIMAL_PRECISION, Scalar, TimeUnit};
use crate::file_digest::sha256_hex;
use crate::filesystem::{self, CommitMode};
use crate::issue_masks::MaskCounts;
use crate::json_record::{self, JsonValue};
use crate::json_structure::{JsonStructureBudget, MAX_JSON_DEPTH, MAX_JSON_NODES};
use crate::mapping;
use crate::ndjson::{NdjsonError, NdjsonLines, NdjsonWriteError, NdjsonWriter};
use crate::nulls;
use crate::numeric_text::{
    FixedPoint, IntegerBounds, IntegerValue, InvalidFixedPoint, InvalidInteger,
};
use crate::parquet::{self, ParquetPartError, ROW_GROUP_BYTES, ROW_GROUP_ROWS};
#[cfg(unix)]
use crate::path_policy::{self, PathPolicyError};
use crate::planning::{
    self, CheckpointLayout, InvalidValidationKey, ValidationIssue, ValidationKeys,
};
use crate::plugin_contract::{self, InputRoleError, PLUGIN_API_VERSION, PluginKind};
use crate::projection::{self, Projection, ProjectionError, StructField};
#[cfg(unix)]
use crate::publication::{self, PublicationReadError};
use crate::reference;
use crate::registry::{self, EntryPointRejection, PinError};
use crate::run_budget::{RunBudget, RunBudgetError, RunLimits};
use crate::scalar_text::{self, InvalidScalarText};
use crate::temporal::{self, OffsetPolicy, TemporalError};
use crate::text::{
    self, ColumnType, FlatTextError, Format, MAX_TEXT_BATCH_BYTES, MAX_TEXT_RECORD_BYTES,
    TEXT_BUFFER_BYTES,
};
use crate::text_transform::{
    INVALID_REGEX_MESSAGE, NORMALIZE_ID, REGEX_MISMATCH, REGEX_MISMATCH_MESSAGE, REPLACE_ID,
    TextTransform, VALIDATE_REGEX_ID,
};
#[cfg(unix)]
use crate::workspace;
use crate::{
    comparison, conditional, currency, date_arithmetic, exchange, math, minor_units, money,
    numeric_range, regional_decimal,
};

#[pyfunction]
fn bind_currency_aliases(
    aliases: Vec<(String, String)>,
) -> PyResult<std::collections::BTreeMap<String, String>> {
    currency::bind_normalized_aliases(aliases)
        .map_err(|error| pyo3::exceptions::PyValueError::new_err(error.to_string()))
}

#[pyfunction]
fn persian_year_starts(first_year: u16, last_year: u16) -> PyResult<Vec<i32>> {
    calendar::persian_year_starts(first_year, last_year).map_err(|error| match error {
        PersianYearError::InvalidRange => PyValueError::new_err(error.to_string()),
        _ => PyRuntimeError::new_err(error.to_string()),
    })
}

#[pyfunction]
fn _iso3166_table() -> &'static str {
    crate::country::ISO3166_TSV
}

#[pyfunction]
fn _ubl_schema_archive(py: Python<'_>) -> Bound<'_, PyBytes> {
    PyBytes::new(py, crate::ubl::ARCHIVE)
}

impl From<CsvDialectError> for PyErr {
    fn from(error: CsvDialectError) -> Self {
        PyValueError::new_err(error.to_string())
    }
}

#[pyfunction]
fn validate_csv_dialect(delimiter: char, null_marker: &str) -> PyResult<()> {
    CsvDialect::validate(delimiter, null_marker).map_err(Into::into)
}

#[pyfunction]
fn needs_spreadsheet_escape(value: &str) -> bool {
    csv_output::needs_spreadsheet_escape(value)
}

impl From<TextSchemaError> for PyErr {
    fn from(error: TextSchemaError) -> Self {
        PyValueError::new_err(error.to_string())
    }
}

#[pyfunction]
fn validate_text_columns(names: Vec<String>) -> PyResult<()> {
    config::validate_text_columns(names.iter().map(String::as_str)).map_err(Into::into)
}

fn json_children<'py>(value: &Bound<'py, PyAny>) -> PyResult<Option<Bound<'py, PyIterator>>> {
    let py = value.py();
    if value.is_instance(&py.get_type::<PyDict>())? {
        return value
            .call_method0(pyo3::intern!(py, "values"))?
            .try_iter()
            .map(Some);
    }
    if value.is_instance(&py.get_type::<PyList>())? {
        return value.try_iter().map(Some);
    }
    Ok(None)
}

#[pyfunction]
fn json_structure_fits(
    value: &Bound<'_, PyAny>,
    max_depth: usize,
    max_nodes: usize,
) -> PyResult<bool> {
    let mut budget = JsonStructureBudget::new(max_depth, max_nodes);
    if !budget.visit(0) {
        return Ok(false);
    }
    let mut stack: Vec<_> = json_children(value)?.into_iter().collect();
    while let Some(children) = stack.last_mut() {
        let Some(child) = children.next() else {
            stack.pop();
            continue;
        };
        let child = child?;
        if !budget.visit(stack.len()) {
            return Ok(false);
        }
        if let Some(children) = json_children(&child)? {
            stack.push(children);
        }
    }
    Ok(true)
}

#[pyfunction]
fn try_decode_json_record<'py>(
    py: Python<'py>,
    data: &str,
    max_depth: usize,
    max_nodes: usize,
    decimal: &Bound<'py, PyAny>,
) -> PyResult<Option<Bound<'py, PyAny>>> {
    // Keep the Python decoder's error precedence, wording and lone-surrogate
    // behavior on records the native decoder cannot represent or admit.
    let Ok(value) = json_record::decode(data, max_depth, max_nodes) else {
        return Ok(None);
    };
    json_to_python(py, value, decimal).map(Some)
}

fn json_to_python<'py>(
    py: Python<'py>,
    value: JsonValue<'_>,
    decimal: &Bound<'py, PyAny>,
) -> PyResult<Bound<'py, PyAny>> {
    match value {
        JsonValue::Null => Ok(py.None().into_bound(py)),
        JsonValue::Boolean(value) => Ok(value.into_pyobject(py)?.to_owned().into_any()),
        JsonValue::String(value) => Ok(PyString::new(py, &value).into_any()),
        JsonValue::InvalidUnicode => Err(PyValueError::new_err("invalid Unicode in JSON record")),
        JsonValue::Number(number) if number.integer => {
            if let Ok(value) = number.text.parse::<i64>() {
                return Ok(value.into_pyobject(py)?.into_any());
            }
            py.get_type::<PyInt>().call1((number.text,))
        }
        JsonValue::Number(number) => decimal.call1((number.text,)),
        JsonValue::Array(items) => {
            let values = PyList::empty(py);
            for item in items {
                values.append(json_to_python(py, item, decimal)?)?;
            }
            Ok(values.into_any())
        }
        JsonValue::Object(members) => {
            let values = PyDict::new(py);
            for (key, item) in members {
                values.set_item(key.as_ref(), json_to_python(py, item, decimal)?)?;
            }
            Ok(values.into_any())
        }
    }
}

#[pyfunction]
fn validate_local_path(value: &Bound<'_, PyString>) -> PyResult<()> {
    let path = value.to_string_lossy();
    config::validate_local_path(&path).map_err(|error| PyValueError::new_err(error.to_string()))
}

#[pyfunction]
fn validate_artifact_name(value: &Bound<'_, PyString>) -> PyResult<()> {
    let name = value.to_string_lossy();
    config_file::validate_artifact_name(&name)
        .map_err(|error| PyValueError::new_err(error.to_string()))
}

#[pyfunction]
fn first_duplicate_step_id(ids: Vec<Vec<u8>>) -> Option<usize> {
    config::first_duplicate(ids.iter())
}

impl From<InputRoleError> for PyErr {
    fn from(error: InputRoleError) -> Self {
        PyValueError::new_err(error.to_string())
    }
}

#[pyfunction]
fn validate_plugin_roles(roles: Vec<Vec<u8>>, pipeline: bool) -> PyResult<()> {
    let kind = if pipeline {
        PluginKind::Pipeline
    } else {
        PluginKind::Expression
    };
    plugin_contract::validate_manifest_roles(kind, &roles).map_err(Into::into)
}

#[pyfunction]
fn validate_expression_roles(
    py: Python<'_>,
    expected: Vec<Vec<u8>>,
    supplied: Vec<Vec<u8>>,
) -> PyResult<()> {
    if let Err(mismatch) = plugin_contract::check_expression_roles(&expected, &supplied) {
        let repr = |roles: Vec<&Vec<u8>>| {
            let values = PyList::empty(py);
            for name in roles {
                values.append(
                    PyBytes::new(py, name).call_method1("decode", ("utf-8", "surrogatepass"))?,
                )?;
            }
            values.repr()
        };
        let missing = repr(mismatch.missing)?;
        let extra = repr(mismatch.extra)?;
        return Err(PyValueError::new_err(format!(
            "inputs: missing roles {}; extra roles {}",
            missing.to_str()?,
            extra.to_str()?,
        )));
    }
    Ok(())
}

fn projection_error(py: Python<'_>, error: ProjectionError) -> PyResult<PyErr> {
    let (message, names) = match error {
        ProjectionError::MissingColumns(names) => ("missing column(s)", names),
        ProjectionError::UntouchedCollisions(names) => {
            ("rename targets collide with untouched columns", names)
        }
        error => return Ok(PyValueError::new_err(error.to_string())),
    };
    let quoted = PyList::new(py, names)?.repr()?;
    Ok(PyValueError::new_err(format!(
        "{message} {}",
        quoted.to_str()?
    )))
}

#[pyfunction]
fn bind_column_select(
    py: Python<'_>,
    schema: Vec<String>,
    names: Vec<String>,
) -> PyResult<Vec<(String, String)>> {
    let fields = schema.iter().map(String::as_str).collect::<Vec<_>>();
    match Projection::select(&fields, &names) {
        Ok(projection) => Ok(projection.into_columns().collect()),
        Err(error) => Err(projection_error(py, error)?),
    }
}

#[pyfunction]
fn bind_column_rename(
    py: Python<'_>,
    schema: Vec<String>,
    mapping: Vec<(String, String)>,
) -> PyResult<Vec<(String, String)>> {
    let fields = schema.iter().map(String::as_str).collect::<Vec<_>>();
    match Projection::rename(&fields, &mapping) {
        Ok(projection) => Ok(projection.into_columns().collect()),
        Err(error) => Err(projection_error(py, error)?),
    }
}

#[pyfunction]
fn bind_struct_field(fields: Vec<String>, name: String) -> Option<usize> {
    StructField::bind(fields.iter().map(String::as_str), name).map(|field| field.index())
}

#[pyfunction]
fn validate_split_fields(fields: Vec<String>) -> PyResult<()> {
    column_split::validate_split_fields(&fields)
        .map_err(|error| PyValueError::new_err(error.to_string()))
}

#[pyfunction]
fn validate_concat_columns(
    py: Python<'_>,
    schema: Vec<(String, Option<String>)>,
    columns: Vec<String>,
) -> PyResult<()> {
    let fields = schema
        .iter()
        .map(|(name, dtype)| (name.as_str(), dtype.is_none()));
    match ConcatColumns::bind(fields, columns) {
        Ok(_) => Ok(()),
        Err(ConcatError::MissingColumn(name)) => {
            let quoted = PyString::new(py, &name).repr()?;
            Err(PyValueError::new_err(format!(
                "params.columns: missing input column {}",
                quoted.to_str()?,
            )))
        }
        Err(ConcatError::InvalidType(name)) => {
            let dtype = schema
                .iter()
                .find_map(|(column, dtype)| (column == &name).then_some(dtype.as_deref()).flatten())
                .expect("invalid type belongs to a schema field");
            let quoted = PyString::new(py, &name).repr()?;
            Err(PyValueError::new_err(format!(
                "input column {} requires String, got {dtype}",
                quoted.to_str()?,
            )))
        }
        Err(error) => Err(PyValueError::new_err(error.to_string())),
    }
}

#[pyclass(module = "chooong.datamorph.rust", name = "InternalNames")]
struct PyInternalNames(planning::InternalNames);

#[pymethods]
impl PyInternalNames {
    #[new]
    fn new(reserved: HashSet<String>) -> Self {
        Self(planning::InternalNames::new(reserved))
    }

    fn __iter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    fn __next__(&mut self) -> Option<String> {
        self.0.next()
    }
}

impl From<InvalidValidationKey> for PyErr {
    fn from(error: InvalidValidationKey) -> Self {
        PyRuntimeError::new_err(error.to_string())
    }
}

#[pyfunction]
fn validation_keys(issues: usize) -> PyResult<Vec<(u64, u64)>> {
    Ok(ValidationKeys::new(issues)?.codes().collect())
}

#[pyfunction]
fn decode_validation_key(key: u64, issues: usize) -> PyResult<Option<(usize, bool)>> {
    Ok(ValidationKeys::new(issues)?
        .decode(key)?
        .map(|issue| match issue {
            ValidationIssue::Rejected(index) => (index, false),
            ValidationIssue::InvalidMask(index) => (index, true),
        }))
}

#[pyclass(module = "chooong.datamorph.rust", name = "CheckpointStage", frozen)]
struct PyCheckpointStage {
    #[pyo3(get)]
    checkpoint: String,
    #[pyo3(get)]
    fragment: String,
    #[pyo3(get)]
    direct_result: bool,
}

#[pyfunction]
fn plan_checkpoints(
    issues: Vec<bool>,
    diagnostics_enabled: bool,
    stream_last: bool,
) -> (&'static str, Vec<Option<PyCheckpointStage>>) {
    let plan = CheckpointLayout::plan(&issues, diagnostics_enabled, stream_last);
    let stages = plan
        .stages
        .into_iter()
        .map(|stage| {
            stage.map(|stage| PyCheckpointStage {
                checkpoint: stage.checkpoint,
                fragment: stage.fragment,
                direct_result: stage.direct_result,
            })
        })
        .collect();
    (plan.diagnostics.as_str(), stages)
}

impl From<DiagnosticConfigError> for PyErr {
    fn from(error: DiagnosticConfigError) -> Self {
        PyValueError::new_err(error.to_string())
    }
}

#[pyfunction]
#[pyo3(signature = (action, domain))]
fn validate_diagnostic_domain(action: &str, domain: Option<&str>) -> PyResult<()> {
    action
        .parse::<DiagnosticAction>()?
        .validate_domain(domain)
        .map_err(Into::into)
}

#[pyfunction]
fn validate_error_handling(
    action: &str,
    include_raw_value: bool,
    has_sink: bool,
    fields: Vec<String>,
) -> PyResult<()> {
    action
        .parse::<ErrorAction>()?
        .validate_diagnostics(
            include_raw_value,
            has_sink,
            fields.iter().map(String::as_str),
        )
        .map_err(Into::into)
}

#[pyfunction]
fn parse_polars_dtype<'py>(py: Python<'py>, name: &str) -> PyResult<Bound<'py, PyAny>> {
    let dtype = name
        .parse::<Dtype>()
        .map_err(|error| PyValueError::new_err(error.to_string()))?;
    polars_dtype(&py.import("polars")?, dtype)
}

impl From<InvalidInteger> for PyErr {
    fn from(error: InvalidInteger) -> Self {
        PyValueError::new_err(error.to_string())
    }
}

#[pyfunction]
fn integer_bounds(name: &str) -> PyResult<(i128, u128)> {
    let bounds = Scalar::parse(name)
        .and_then(IntegerBounds::from_scalar)
        .ok_or(InvalidInteger)?;
    Ok((bounds.minimum, bounds.maximum))
}

#[pyfunction]
fn parse_csv_integer<'py>(
    py: Python<'py>,
    value: &Bound<'_, PyString>,
    minimum: i128,
    maximum: u128,
) -> PyResult<Bound<'py, PyInt>> {
    let value = value.to_str().map_err(|_| InvalidInteger)?;
    match (IntegerBounds { minimum, maximum }).parse_csv(value)? {
        IntegerValue::Negative(value) => value.into_pyobject(py).map_err(Into::into),
        IntegerValue::Nonnegative(value) => value.into_pyobject(py).map_err(Into::into),
    }
}

impl From<InvalidFixedPoint> for PyErr {
    fn from(error: InvalidFixedPoint) -> Self {
        PyValueError::new_err(error.to_string())
    }
}

#[pyfunction]
fn normalize_fixed_point(
    value: &Bound<'_, PyString>,
    precision: usize,
    scale: usize,
    trim_trailing_zeros: bool,
) -> PyResult<String> {
    let value = value.to_str().map_err(|_| InvalidFixedPoint)?;
    Ok(FixedPoint::parse(value, precision, scale, trim_trailing_zeros)?.to_string())
}

impl From<TemporalError> for PyErr {
    fn from(error: TemporalError) -> Self {
        PyValueError::new_err(error.to_string())
    }
}

#[pyfunction]
fn parse_time_ticks(value: &Bound<'_, PyString>) -> PyResult<i64> {
    let value = value.to_str().map_err(|_| TemporalError::InvalidTime)?;
    temporal::parse_time(value).map_err(Into::into)
}

#[pyfunction]
fn parse_date_components(value: &Bound<'_, PyString>) -> PyResult<(i32, u8, u8)> {
    let text = value.to_str().map_err(|_| TemporalError::InvalidDate)?;
    let date = temporal::date_components(text)?;
    Ok((date.year, date.month, date.day))
}

impl From<InvalidScalarText> for PyErr {
    fn from(error: InvalidScalarText) -> Self {
        PyValueError::new_err(error.to_string())
    }
}

#[pyfunction]
fn parse_csv_boolean(value: &Bound<'_, PyString>) -> PyResult<bool> {
    let text = value.to_str().map_err(|_| InvalidScalarText::Boolean)?;
    scalar_text::parse_boolean(text).map_err(Into::into)
}

#[pyfunction]
fn parse_base64<'py>(value: &Bound<'py, PyString>) -> PyResult<Bound<'py, PyBytes>> {
    let text = value.to_str().map_err(|_| InvalidScalarText::Binary)?;
    let bytes = scalar_text::decode_binary(text)?;
    Ok(PyBytes::new(value.py(), &bytes))
}

#[pyfunction]
fn parse_timestamp_ticks(
    value: &Bound<'_, PyString>,
    unit: &str,
    has_timezone: bool,
) -> PyResult<i64> {
    let value = value
        .to_str()
        .map_err(|_| TemporalError::InvalidTimestamp)?;
    let unit = unit
        .parse::<TimeUnit>()
        .map_err(|_| TemporalError::InvalidTimestamp)?;
    let policy = if has_timezone {
        OffsetPolicy::Required
    } else {
        OffsetPolicy::Forbidden
    };
    temporal::parse_timestamp(value, unit, policy).map_err(Into::into)
}

fn polars_dtype<'py>(polars: &Bound<'py, PyModule>, dtype: Dtype) -> PyResult<Bound<'py, PyAny>> {
    match dtype {
        Dtype::Scalar(scalar) => polars.getattr(scalar.as_str())?.call0(),
        Dtype::Decimal { precision, scale } => polars.getattr("Decimal")?.call1((precision, scale)),
        Dtype::Datetime { unit, zone } => polars.getattr("Datetime")?.call1((unit.as_str(), zone)),
        Dtype::Duration(unit) => polars.getattr("Duration")?.call1((unit.as_str(),)),
        Dtype::List(inner) => polars
            .getattr("List")?
            .call1((polars_dtype(polars, *inner)?,)),
        Dtype::Array { inner, width } => polars
            .getattr("Array")?
            .call1((polars_dtype(polars, *inner)?, width.get())),
        Dtype::Struct(fields) => {
            let field_class = polars.getattr("Field")?;
            let arguments = PyList::empty(polars.py());
            for field in fields {
                arguments
                    .append(field_class.call1((field.name, polars_dtype(polars, field.dtype)?))?)?;
            }
            polars.getattr("Struct")?.call1((arguments,))
        }
    }
}

#[pyclass(module = "chooong.datamorph.rust")]
struct EntryPointAdmission(registry::EntryPointAdmission);

impl From<PinError> for PyErr {
    fn from(error: PinError) -> Self {
        PyValueError::new_err(error.to_string())
    }
}

#[pyfunction]
fn parse_distribution_pins<'py>(
    py: Python<'py>,
    specifications: Vec<Vec<u8>>,
) -> PyResult<Vec<(Bound<'py, PyBytes>, Bound<'py, PyBytes>)>> {
    Ok(registry::parse_distribution_pins(&specifications)?
        .into_iter()
        .map(|pin| (PyBytes::new(py, pin.name), PyBytes::new(py, pin.version)))
        .collect())
}

#[pyclass(module = "chooong.datamorph.rust")]
struct PluginCatalog {
    registry: registry::PluginRegistry<Vec<u8>, Py<PyAny>>,
    sealed: bool,
}

#[pymethods]
impl PluginCatalog {
    #[new]
    fn new() -> Self {
        Self {
            registry: registry::PluginRegistry::default(),
            sealed: false,
        }
    }

    fn register(&mut self, id: Vec<u8>, plugin: Py<PyAny>) -> PyResult<bool> {
        if self.sealed {
            return Err(PyRuntimeError::new_err("plugin registry is sealed"));
        }
        Ok(self.registry.register(id, plugin))
    }

    fn ids(&self, py: Python<'_>) -> Vec<Py<PyBytes>> {
        self.registry
            .ids()
            .map(|id| PyBytes::new(py, id).unbind())
            .collect()
    }

    fn get(&self, py: Python<'_>, id: &[u8]) -> Option<Py<PyAny>> {
        self.registry.get(id).map(|plugin| plugin.clone_ref(py))
    }

    fn seal(&mut self, py: Python<'_>) -> Vec<(Py<PyBytes>, Py<PyAny>)> {
        self.sealed = true;
        self.registry
            .entries()
            .map(|(id, plugin)| (PyBytes::new(py, id).unbind(), plugin.clone_ref(py)))
            .collect()
    }

    fn __traverse__(&self, visit: PyVisit<'_>) -> Result<(), PyTraverseError> {
        for (_, plugin) in self.registry.entries() {
            visit.call(plugin)?;
        }
        Ok(())
    }

    fn __clear__(&mut self) {
        self.registry = registry::PluginRegistry::default();
        self.sealed = true;
    }
}

#[pymethods]
impl EntryPointAdmission {
    #[new]
    fn new(
        occupied: HashSet<String>,
        pins: Vec<(String, Option<String>)>,
        allowed: HashSet<String>,
    ) -> PyResult<Self> {
        Ok(Self(registry::EntryPointAdmission::new(
            occupied, pins, allowed,
        )?))
    }

    fn trusted_name(&self, name: &Bound<'_, PyString>) -> PyResult<Option<String>> {
        let name = name
            .to_str()
            .map_err(|_| PinError::InvalidDistributionName)?;
        self.0.trusted_name(name).map_err(Into::into)
    }

    #[pyo3(signature = (id, normalized_name, version))]
    fn approve(
        &mut self,
        id: &Bound<'_, PyString>,
        normalized_name: &Bound<'_, PyString>,
        version: Option<&str>,
    ) -> PyResult<String> {
        match self
            .0
            .approve(id.to_str()?, normalized_name.to_str()?, version)
        {
            Ok(version) => Ok(version.to_owned()),
            Err(EntryPointRejection::UnapprovedId) => Err(PyValueError::new_err(format!(
                "plugin {}: entry point ID is not approved",
                id.repr()?.to_str()?,
            ))),
            Err(EntryPointRejection::UnapprovedVersion) => Err(PyValueError::new_err(format!(
                "plugin {}: installed version of {} is not approved",
                id.repr()?.to_str()?,
                normalized_name.repr()?.to_str()?,
            ))),
            Err(EntryPointRejection::DuplicateId) => Err(PyValueError::new_err(format!(
                "plugin {}: duplicate registered ID",
                id.repr()?.to_str()?,
            ))),
        }
    }
}

#[pyclass(module = "chooong.datamorph.rust")]
struct ParquetParts(parquet::ParquetParts<BufWriter<File>>);

#[pyclass(module = "chooong.datamorph.rust", name = "ParquetRowGroupBudget")]
struct PyParquetRowGroupBudget(parquet::RowGroupBudget);

#[pymethods]
impl PyParquetRowGroupBudget {
    #[new]
    fn new(rows: NonZeroUsize, bytes: NonZeroUsize) -> Self {
        Self(parquet::RowGroupBudget::new(rows, bytes))
    }

    fn push(&mut self, rows: NonZeroUsize, bytes: usize) -> (bool, bool) {
        let decision = self.0.push(rows, bytes);
        (decision.before, decision.after)
    }
}

impl From<ParquetPartError> for PyErr {
    fn from(error: ParquetPartError) -> Self {
        match error {
            ParquetPartError::Io(error) => error.into(),
            ParquetPartError::InvalidFragment(_) => PyValueError::new_err(error.to_string()),
        }
    }
}

#[pymethods]
impl ParquetParts {
    #[new]
    fn new(path: PathBuf) -> PyResult<Self> {
        Ok(Self(parquet::ParquetParts::new(BufWriter::new(
            File::create(path)?,
        ))?))
    }

    fn append(&mut self, fragment: &[u8]) -> PyResult<()> {
        self.0.append(fragment).map_err(Into::into)
    }

    fn finish(&mut self) -> PyResult<i64> {
        self.0.finish().map_err(Into::into)
    }

    fn close(&mut self) {
        self.0.close();
    }
}

#[pyclass(module = "chooong.datamorph.rust", frozen, from_py_object)]
#[derive(Clone)]
struct TextBatch(StructArray);

#[pymethods]
impl TextBatch {
    #[pyo3(signature = (_requested_schema=None))]
    fn __arrow_c_stream__<'py>(
        &self,
        py: Python<'py>,
        _requested_schema: Option<&Bound<'py, PyAny>>,
    ) -> PyResult<Bound<'py, PyCapsule>> {
        let field = Field::new("".into(), self.0.dtype().clone(), false);
        let array: Box<dyn Array> = Box::new(self.0.clone());
        let stream = export_iterator(Box::new(std::iter::once(Ok(array))), field);
        PyCapsule::new_with_value(py, stream, c"arrow_array_stream")
    }
}

#[pyclass(module = "chooong.datamorph.rust")]
struct FlatTextReader(NativeTextReader);

enum NativeTextReader {
    Lines(text::FlatTextReader),
    CsvRecords(text::CsvBatchReader),
}

create_exception!(rust, TextInvalidEncoding, PyValueError);
create_exception!(rust, TextRecordLimit, PyValueError);

fn source_io_error(error: io::Error, path: Option<&Path>) -> PyErr {
    let Some(code) = error.raw_os_error() else {
        return error.into();
    };
    let message = error.to_string();
    let filename = path.map(|path| path.as_os_str().to_os_string());
    #[cfg(windows)]
    return PyOSError::new_err((0, message, filename, code));
    #[cfg(not(windows))]
    PyOSError::new_err((code, message, filename))
}

#[cfg(windows)]
#[pyfunction]
fn private_windows_directory(py: Python<'_>, path: PathBuf) -> PyResult<()> {
    py.detach(|| crate::windows_acl::private_directory(&path))
        .map_err(|error| source_io_error(error, Some(&path)))
}

#[cfg(windows)]
#[pyfunction]
fn copy_windows_acl(py: Python<'_>, staged: PathBuf, destination: PathBuf) -> PyResult<()> {
    py.detach(|| crate::windows_acl::copy(&staged, &destination))
        .map_err(|error| source_io_error(error, Some(&destination)))
}

#[cfg(windows)]
#[pyfunction]
fn windows_publication_identity(py: Python<'_>, path: PathBuf) -> PyResult<(u64, u128)> {
    py.detach(|| crate::windows_acl::identity(&path))
        .map(|identity| (identity.volume, identity.file))
        .map_err(|error| source_io_error(error, Some(&path)))
}

#[pyfunction]
fn file_sha256(py: Python<'_>, path: PathBuf) -> PyResult<String> {
    py.detach(|| {
        let file = File::open(&path).map_err(|error| source_io_error(error, Some(&path)))?;
        sha256_hex(file).map_err(|error| source_io_error(error, None))
    })
}

#[pyfunction]
fn commit_staged_file(
    py: Python<'_>,
    staged: PathBuf,
    destination: PathBuf,
    replace: bool,
) -> PyResult<()> {
    let mode = if replace {
        CommitMode::Replace
    } else {
        CommitMode::NoClobber
    };
    match py.detach(|| filesystem::commit_file(&staged, &destination, mode)) {
        Ok(()) => Ok(()),
        Err(error) => {
            let Some(number) = error.raw_os_error() else {
                return Err(error.into());
            };
            let staged = staged.into_os_string();
            let destination = destination.into_os_string();
            let description = error.to_string();
            #[cfg(windows)]
            return Err(PyOSError::new_err((
                0,
                description,
                staged,
                number,
                destination,
            )));
            #[cfg(not(windows))]
            Err(PyOSError::new_err((
                number,
                description,
                staged,
                None::<i32>,
                destination,
            )))
        }
    }
}

#[cfg(unix)]
create_exception!(rust, InvalidPublicationFile, PyValueError);

#[cfg(unix)]
impl From<PublicationReadError> for PyErr {
    fn from(error: PublicationReadError) -> Self {
        match error {
            PublicationReadError::Open { path, error } => source_io_error(error, Some(&path)),
            PublicationReadError::Io(error) => source_io_error(error, None),
            _ => InvalidPublicationFile::new_err(error.to_string()),
        }
    }
}

#[cfg(unix)]
#[pyclass(module = "chooong.datamorph.rust", name = "RecoveryDirectory")]
struct PyRecoveryDirectory(Option<publication::RecoveryDirectory>);

#[cfg(unix)]
#[pymethods]
impl PyRecoveryDirectory {
    #[new]
    fn new(py: Python<'_>, path: PathBuf) -> PyResult<Self> {
        Ok(Self(Some(
            py.detach(|| publication::RecoveryDirectory::open(&path))?,
        )))
    }

    fn read_manifest<'py>(&self, py: Python<'py>, name: PathBuf) -> PyResult<Bound<'py, PyBytes>> {
        let directory = self.directory()?;
        let data = py.detach(|| directory.read_manifest(name.as_os_str()))?;
        Ok(PyBytes::new(py, &data))
    }

    fn verify_generation(
        &self,
        py: Python<'_>,
        generation: PathBuf,
        artifacts: Vec<(String, Option<u64>, String)>,
    ) -> PyResult<()> {
        let directory = self.directory()?;
        let results = py.detach(|| {
            directory.verify_generation(
                generation.as_os_str(),
                artifacts
                    .iter()
                    .map(|(name, size, sha256)| publication::RecoveryArtifact {
                        name,
                        size: *size,
                        sha256,
                    }),
            )
        });
        match results {
            Ok(()) => Ok(()),
            Err(publication::RecoveryError::Read(error)) => Err(error.into()),
            Err(publication::RecoveryError::Integrity(name)) => {
                let name = PyString::new(py, &name).repr()?;
                Err(InvalidPublicationFile::new_err(format!(
                    "committed artifact {} failed integrity verification",
                    name.to_str()?
                )))
            }
        }
    }

    fn close(&mut self) {
        self.0 = None;
    }
}

#[cfg(unix)]
impl PyRecoveryDirectory {
    fn directory(&self) -> PyResult<&publication::RecoveryDirectory> {
        self.0
            .as_ref()
            .ok_or_else(|| PyValueError::new_err("recovery directory is closed"))
    }
}

#[cfg(unix)]
#[pyfunction]
fn prepare_publication_permissions(
    py: Python<'_>,
    staged: PathBuf,
    destination: Option<PathBuf>,
    durable: bool,
) -> PyResult<()> {
    py.detach(|| {
        use std::os::unix::fs::OpenOptionsExt;
        let file = std::fs::OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
            .open(&staged)
            .map_err(|error| source_io_error(error, Some(&staged)))?;
        if !file.metadata()?.is_file() {
            return Err(source_io_error(
                io::Error::from_raw_os_error(libc::EINVAL),
                Some(&staged),
            ));
        }
        publication::prepare_permissions(&file, &staged, destination.as_deref(), durable)
            .map_err(|error| source_io_error(error, destination.as_deref().or(Some(&staged))))
    })
}

#[cfg(unix)]
#[pyfunction]
fn stage_generation_artifact(
    py: Python<'_>,
    staged: PathBuf,
    folder: PathBuf,
    name: String,
) -> PyResult<(u64, String)> {
    let id = py.detach(|| publication::stage_artifact(&staged, &folder, &name))?;
    Ok((id.size, id.sha256))
}

#[cfg(unix)]
#[pyclass(module = "chooong.datamorph.rust", name = "PublicationLock")]
struct PyPublicationLock(Option<publication::PublicationLock>);

#[cfg(unix)]
#[pymethods]
impl PyPublicationLock {
    #[new]
    fn new(py: Python<'_>, path: PathBuf) -> PyResult<Self> {
        loop {
            match py.detach(|| publication::PublicationLock::acquire(&path)) {
                Ok(lock) => return Ok(Self(Some(lock))),
                Err(PublicationReadError::Io(error))
                    if error.kind() == io::ErrorKind::Interrupted =>
                {
                    py.check_signals()?;
                }
                Err(error) => return Err(error.into()),
            }
        }
    }

    fn close(&mut self) {
        self.0 = None;
    }
}

#[cfg(unix)]
#[pyfunction]
fn commit_publication_generation(
    py: Python<'_>,
    paths: (PathBuf, PathBuf, PathBuf, PathBuf),
    before_publish: Py<PyAny>,
    prepare_manifest: Py<PyAny>,
    sync: Py<PyAny>,
) -> PyResult<Option<Py<pyo3::exceptions::PyBaseException>>> {
    let (artifacts, generation, pending_manifest, manifest) = paths;
    let staged = publication::StagedGeneration {
        artifacts: &artifacts,
        generation: &generation,
        pending_manifest: &pending_manifest,
        manifest: &manifest,
    };
    let outcome = py.detach(|| {
        staged.publish(
            || Python::attach(|py| before_publish.call0(py).map(drop)),
            || {
                Python::attach(|py| {
                    let replace = prepare_manifest.call0(py)?.extract::<bool>(py)?;
                    Ok(if replace {
                        crate::filesystem::CommitMode::Replace
                    } else {
                        crate::filesystem::CommitMode::NoClobber
                    })
                })
            },
            |path| Python::attach(|py| sync.call1(py, (path,)).map(drop)),
        )
    })?;
    Ok(outcome.err().map(|error: PyErr| error.into_value(py)))
}

#[cfg(unix)]
#[pyfunction]
fn sync_publication_directory(py: Python<'_>, path: PathBuf) -> PyResult<()> {
    py.detach(|| publication::sync_directory(&path))
        .map_err(Into::into)
}

#[cfg(unix)]
#[pyfunction]
fn write_publication_manifest(py: Python<'_>, path: PathBuf, json: &[u8]) -> PyResult<()> {
    py.detach(|| publication::write_manifest(&path, json))
        .map_err(Into::into)
}

#[cfg(unix)]
#[pyfunction]
fn mark_workspace(py: Python<'_>, path: PathBuf) -> PyResult<()> {
    py.detach(|| workspace::mark_workspace(&path))
        .map_err(Into::into)
}

#[cfg(unix)]
#[pyclass(module = "chooong.datamorph.rust", name = "WorkspaceCleanupLease")]
struct PyWorkspaceCleanupLease(Option<File>);

#[cfg(unix)]
#[pymethods]
impl PyWorkspaceCleanupLease {
    fn close(&mut self) {
        self.0 = None;
    }
}

#[cfg(unix)]
#[pyfunction]
fn lease_workspace_for_cleanup(
    py: Python<'_>,
    path: PathBuf,
    cutoff_ns: i128,
) -> PyResult<Option<PyWorkspaceCleanupLease>> {
    Ok(py
        .detach(|| workspace::lease_for_cleanup(&path, cutoff_ns))?
        .map(|file| PyWorkspaceCleanupLease(Some(file))))
}

#[cfg(unix)]
create_exception!(rust, RestrictedPathViolation, PyValueError);

#[cfg(unix)]
impl From<PathPolicyError> for PyErr {
    fn from(error: PathPolicyError) -> Self {
        match error {
            PathPolicyError::Io { path, error } => source_io_error(error, Some(&path)),
            _ => RestrictedPathViolation::new_err(error.to_string()),
        }
    }
}

#[cfg(unix)]
#[pyfunction]
fn check_directory_chain(py: Python<'_>, path: PathBuf) -> PyResult<()> {
    py.detach(|| path_policy::directory_chain(&path))
        .map_err(Into::into)
}

#[cfg(unix)]
#[pyfunction]
fn check_filesystem_roots(
    py: Python<'_>,
    sources: Vec<PathBuf>,
    outputs: Vec<PathBuf>,
    scratch: Vec<PathBuf>,
) -> PyResult<()> {
    py.detach(|| path_policy::validate_roots([&sources, &outputs, &scratch]))
        .map_err(Into::into)
}

#[cfg(unix)]
#[pyfunction]
fn check_restricted_file(
    py: Python<'_>,
    path: PathBuf,
    roots: Vec<PathBuf>,
    output: bool,
) -> PyResult<()> {
    py.detach(|| path_policy::check_file(&path, &roots, output))
        .map_err(Into::into)
}

#[cfg(unix)]
#[pyfunction]
fn check_restricted_scratch(py: Python<'_>, path: PathBuf, roots: Vec<PathBuf>) -> PyResult<()> {
    py.detach(|| path_policy::check_scratch(&path, &roots))
        .map_err(Into::into)
}

create_exception!(rust, InvalidConfigurationFile, PyValueError);
create_exception!(rust, ConfigurationFileLimit, PyValueError);

#[pyfunction]
fn read_configuration_file<'py>(
    py: Python<'py>,
    path: PathBuf,
    key: bool,
) -> PyResult<Bound<'py, PyBytes>> {
    let input = if key {
        ConfigurationFile::Key
    } else {
        ConfigurationFile::Pipeline
    };
    match py.detach(|| input.load(&path)) {
        Ok(data) => Ok(PyBytes::new(py, &data)),
        Err(error) => Err(match error {
            ConfigFileError::Open(error) => source_io_error(error, Some(&path)),
            ConfigFileError::Read(error) => source_io_error(error, None),
            ConfigFileError::Limit => ConfigurationFileLimit::new_err(error.to_string()),
            _ => InvalidConfigurationFile::new_err(error.to_string()),
        }),
    }
}

impl From<CgroupError> for PyErr {
    fn from(error: CgroupError) -> Self {
        match error {
            CgroupError::Unsupported => PyNotImplementedError::new_err(error.to_string()),
            CgroupError::Io(error) => source_io_error(error, None),
            _ => PyValueError::new_err(error.to_string()),
        }
    }
}

#[pyclass(module = "chooong.datamorph.rust", name = "CgroupV2")]
struct PyCgroupV2(cgroup::CgroupV2);

#[pymethods]
impl PyCgroupV2 {
    #[new]
    fn new() -> PyResult<Self> {
        Ok(Self(cgroup::CgroupV2::current()?))
    }

    fn memory_bytes(&self) -> PyResult<(&'static str, Option<u128>)> {
        self.limit(Controller::Memory)
    }

    fn cpu_millicores(&self) -> PyResult<(&'static str, Option<u128>)> {
        self.limit(Controller::Cpu)
    }

    fn max_tasks(&self) -> PyResult<(&'static str, Option<u128>)> {
        self.limit(Controller::Tasks)
    }
}

fn run_budget_error(py: Python<'_>, error: RunBudgetError) -> PyErr {
    match error {
        RunBudgetError::Stat { path, error } => source_io_error(error, Some(&path)),
        _ => {
            let failure = PyModule::import(py, "chooong.datamorph.core.errors")
                .and_then(|module| module.getattr("ResourceLimitError"))
                .and_then(|class| class.call1((error.to_string(),)));
            match failure {
                Ok(value) => PyErr::from_value(value),
                Err(error) => error,
            }
        }
    }
}

#[pyclass(module = "chooong.datamorph.rust", name = "RunBudget", frozen)]
struct PyRunBudget(RunBudget);

#[pymethods]
impl PyRunBudget {
    #[new]
    #[pyo3(signature = (wall_seconds, scratch_bytes, output_bytes, errors))]
    fn new(
        wall_seconds: Option<u128>,
        scratch_bytes: Option<u128>,
        output_bytes: Option<u128>,
        errors: Option<u128>,
    ) -> Self {
        Self(RunBudget::start(RunLimits {
            wall_seconds,
            scratch_bytes,
            output_bytes,
            errors,
        }))
    }

    fn deadline(&self, py: Python<'_>) -> PyResult<()> {
        self.0
            .deadline()
            .map_err(|error| run_budget_error(py, error))
    }

    fn scratch(&self, py: Python<'_>, files: Vec<PathBuf>) -> PyResult<()> {
        py.detach(|| self.0.scratch(&files))
            .map_err(|error| run_budget_error(py, error))
    }

    fn errors(&self, py: Python<'_>, count: u128) -> PyResult<()> {
        self.0
            .errors(count)
            .map_err(|error| run_budget_error(py, error))
    }

    #[pyo3(signature = (*files))]
    fn outputs(&self, py: Python<'_>, files: Vec<PathBuf>) -> PyResult<()> {
        py.detach(|| self.0.outputs(&files))
            .map_err(|error| run_budget_error(py, error))
    }
}

impl PyCgroupV2 {
    fn limit(&self, controller: Controller) -> PyResult<(&'static str, Option<u128>)> {
        Ok((controller.file(), self.0.effective_limit(controller)?))
    }
}

fn open_source(path: &Path, offset: u64) -> PyResult<BufReader<File>> {
    let mut file = File::open(path).map_err(|error| source_io_error(error, Some(path)))?;
    file.seek(SeekFrom::Start(offset))
        .map_err(|error| source_io_error(error, None))?;
    Ok(BufReader::with_capacity(TEXT_BUFFER_BYTES, file))
}

impl From<CsvError> for PyErr {
    fn from(error: CsvError) -> Self {
        match error {
            CsvError::Io(error) => source_io_error(error, None),
            CsvError::InvalidEncoding => TextInvalidEncoding::new_err(error.to_string()),
            CsvError::RecordLimit(_) => TextRecordLimit::new_err(error.to_string()),
            _ => PyValueError::new_err(error.to_string()),
        }
    }
}

fn csv_write_error(py: Python<'_>, error: CsvWriteError) -> PyErr {
    match error {
        CsvWriteError::Io(error) => source_io_error(error, None),
        CsvWriteError::RecordLimit { record_index, .. } => {
            output_limit_error(py, error.to_string(), record_index)
        }
        CsvWriteError::Unencodable { encoding, value } => csv_encoding_error(py, encoding, &value),
        CsvWriteError::DuplicateLabels => {
            let failure = PyModule::import(py, "chooong.datamorph.core.errors")
                .and_then(|module| module.getattr("SchemaError"))
                .and_then(|class| class.call1((error.to_string(),)));
            match failure {
                Ok(value) => PyErr::from_value(value),
                Err(error) => error,
            }
        }
        _ => PyValueError::new_err(error.to_string()),
    }
}

fn csv_encoding_error(py: Python<'_>, encoding: CsvEncoding, value: &str) -> PyErr {
    use pyo3::exceptions::PyUnicodeEncodeError;

    match PyString::new(py, value).call_method1("encode", (encoding.as_str(),)) {
        Err(error) if error.is_instance_of::<PyUnicodeEncodeError>(py) => {
            // Python determines the character span. Keep the input out of the public exception.
            let detail = || -> PyResult<PyErr> {
                let error = error.value(py);
                let start = error.getattr("start")?.extract::<usize>()?;
                let end = error.getattr("end")?.extract::<usize>()?;
                Ok(PyUnicodeEncodeError::new_err((
                    error.getattr("encoding")?.extract::<String>()?,
                    "?".repeat(end),
                    start,
                    end,
                    error.getattr("reason")?.extract::<String>()?,
                )))
            };
            detail().unwrap_or_else(|error| error)
        }
        Err(error) => error,
        Ok(_) => PyRuntimeError::new_err("native CSV encoding disagrees with the Python codec"),
    }
}

fn output_limit_error(py: Python<'_>, message: String, record_index: Option<u64>) -> PyErr {
    let failure = PyModule::import(py, "chooong.datamorph.core.errors")
        .and_then(|module| module.getattr("OutputLimitError"))
        .and_then(|class| class.call1((message, record_index)));
    match failure {
        Ok(value) => PyErr::from_value(value),
        Err(error) => error,
    }
}

type DiagnosticRuleInput = (
    String,
    String,
    String,
    String,
    String,
    Option<String>,
    Option<String>,
);

#[pyclass(module = "chooong.datamorph.rust", name = "CheckpointEvents")]
struct PyCheckpointEvents(events::DiagnosticEvents);

#[pymethods]
impl PyCheckpointEvents {
    #[new]
    fn new(
        py: Python<'_>,
        path: PathBuf,
        index: String,
        rules: Vec<DiagnosticRuleInput>,
    ) -> PyResult<Self> {
        let rules = rules
            .into_iter()
            .map(|(flag, step_id, plugin, code, message, field, raw_value)| {
                events::DiagnosticRule {
                    flag,
                    step_id,
                    plugin,
                    code,
                    message,
                    field,
                    raw_value,
                }
            })
            .collect();
        let events = py
            .detach(|| events::DiagnosticEvents::open(&path, index, rules))
            .map_err(checkpoint_event_error)?;
        Ok(Self(events))
    }

    fn read(&mut self, py: Python<'_>, maximum: usize) -> PyResult<Option<TextBatch>> {
        py.detach(|| self.0.read_batch(maximum))
            .map(|batch| batch.map(TextBatch))
            .map_err(checkpoint_event_error)
    }
}

fn checkpoint_event_error(error: events::EventReadError) -> PyErr {
    match error {
        events::EventReadError::Checkpoint(error) => error.into(),
        error => PyValueError::new_err(error.to_string()),
    }
}

impl From<parquet::CheckpointReadError> for PyErr {
    fn from(error: parquet::CheckpointReadError) -> Self {
        match error {
            parquet::CheckpointReadError::Io(error) => source_io_error(error, None),
            error => PyValueError::new_err(error.to_string()),
        }
    }
}

#[pyclass(module = "chooong.datamorph.rust", name = "CheckpointReader")]
struct PyCheckpointReader(parquet::CheckpointReader);

#[pymethods]
impl PyCheckpointReader {
    #[new]
    fn new(py: Python<'_>, path: PathBuf) -> PyResult<Self> {
        Ok(Self(py.detach(|| parquet::CheckpointReader::open(&path))?))
    }

    fn empty_batch(&self) -> TextBatch {
        TextBatch(self.0.empty_batch())
    }

    #[pyo3(signature = (columns=None))]
    fn read(
        &mut self,
        py: Python<'_>,
        columns: Option<Vec<String>>,
    ) -> PyResult<Option<TextBatch>> {
        Ok(py
            .detach(|| self.0.read_group(columns.as_deref()))?
            .map(TextBatch))
    }
}

impl From<parquet::ParquetWriteError> for PyErr {
    fn from(error: parquet::ParquetWriteError) -> Self {
        match error {
            parquet::ParquetWriteError::Io(error) => source_io_error(error, None),
            error => PyValueError::new_err(error.to_string()),
        }
    }
}

#[pyclass(module = "chooong.datamorph.rust", name = "ParquetBatchWriter")]
struct PyParquetBatchWriter(Option<parquet::ParquetBatchWriter<BufWriter<File>>>);

#[pymethods]
impl PyParquetBatchWriter {
    #[new]
    fn new(path: PathBuf, schema: &Bound<'_, PyCapsule>) -> PyResult<Self> {
        let stream = arrow_reader(schema)?;
        let ArrowDataType::Struct(fields) = stream.field().dtype() else {
            return Err(PyValueError::new_err("expected a Parquet struct schema"));
        };
        let file = File::create(&path).map_err(|error| source_io_error(error, Some(&path)))?;
        let writer = schema
            .py()
            .detach(|| parquet::ParquetBatchWriter::new(BufWriter::new(file), fields))?;
        Ok(Self(Some(writer)))
    }

    fn write(&mut self, capsule: &Bound<'_, PyCapsule>) -> PyResult<()> {
        let writer = self
            .0
            .as_mut()
            .ok_or_else(|| PyValueError::new_err("Parquet writer is closed"))?;
        for array in arrow_batches(capsule)? {
            let array = array?;
            let batch = arrow_struct(array.as_ref())?;
            capsule.py().detach(|| writer.write_group(batch))?;
        }
        Ok(())
    }

    fn finish(&mut self, py: Python<'_>) -> PyResult<u64> {
        let writer = self
            .0
            .take()
            .ok_or_else(|| PyValueError::new_err("Parquet writer is closed"))?;
        Ok(py.detach(|| writer.finish())?)
    }

    fn close(&mut self) {
        self.0 = None;
    }
}

fn arrow_reader(
    capsule: &Bound<'_, PyCapsule>,
) -> PyResult<ArrowArrayStreamReader<Box<ArrowArrayStream>>> {
    let pointer = capsule
        .pointer_checked(Some(c"arrow_array_stream"))?
        .cast::<ArrowArrayStream>();
    // SAFETY: Polars provides an owned Arrow stream. Moving it leaves an empty
    // stream for the capsule destructor and the reader releases the original.
    let stream = unsafe { pointer.as_ptr().replace(ArrowArrayStream::empty()) };
    // SAFETY: the source is the Arrow stream exported by the Polars DataFrame.
    unsafe { ArrowArrayStreamReader::try_new(Box::new(stream)) }
        .map_err(|error| PyValueError::new_err(error.to_string()))
}

fn arrow_batches(
    capsule: &Bound<'_, PyCapsule>,
) -> PyResult<impl Iterator<Item = PyResult<Box<dyn Array>>>> {
    let mut reader = arrow_reader(capsule)?;
    Ok(std::iter::from_fn(move || {
        // SAFETY: Polars yields Arrow arrays that match the stream's schema.
        unsafe { reader.next() }
            .map(|array| array.map_err(|error| PyValueError::new_err(error.to_string())))
    }))
}

#[pyfunction]
fn encode_text_batch(
    capsule: &Bound<'_, PyCapsule>,
    csv: bool,
) -> PyResult<(Option<TextBatch>, Option<usize>)> {
    let py = capsule.py();
    let mut arrays = arrow_batches(capsule)?;
    let Some(array) = arrays.next() else {
        return Ok((None, None));
    };
    let array = array?;
    let batch = arrow_struct(array.as_ref())?;
    if arrays.next().is_some() {
        return Ok((None, None));
    }
    use text::output::TextEncodingError;
    match py.detach(|| text::output::encode_batch(batch, csv)) {
        Ok(encoded) => Ok((Some(TextBatch(encoded)), None)),
        Err(TextEncodingError::Value(column) | TextEncodingError::TimestampRange(column)) => {
            Ok((None, Some(column)))
        }
        Err(TextEncodingError::Unsupported) => Ok((None, None)),
    }
}

fn arrow_struct(array: &dyn Array) -> PyResult<&StructArray> {
    array
        .as_any()
        .downcast_ref::<StructArray>()
        .ok_or_else(|| PyValueError::new_err("expected an Arrow struct batch"))
}

#[pyfunction]
fn partition_checkpoint_batch(
    capsule: &Bound<'_, PyCapsule>,
    flags: Vec<String>,
    columns: Vec<String>,
    index: String,
) -> PyResult<Option<(TextBatch, Option<TextBatch>)>> {
    let py = capsule.py();
    let mut stream = arrow_batches(capsule)?;
    let Some(array) = stream.next() else {
        return Ok(None);
    };
    let array = array?;
    let batch = arrow_struct(array.as_ref())?;
    if stream.next().is_some() {
        return Ok(None);
    }
    let (valid, rejected) = py
        .detach(|| crate::issue_masks::partition_checkpoint(batch, &flags, &columns, &index))
        .map_err(|error| PyRuntimeError::new_err(error.to_string()))?;
    Ok(Some((TextBatch(valid), rejected.map(TextBatch))))
}

#[pyclass(module = "chooong.datamorph.rust", name = "IssueMaskCounts")]
struct PyIssueMaskCounts(MaskCounts);

#[pymethods]
impl PyIssueMaskCounts {
    #[new]
    fn new(rules: usize) -> Self {
        Self(MaskCounts::new(rules))
    }

    fn append(&mut self, capsule: &Bound<'_, PyCapsule>) -> PyResult<()> {
        let py = capsule.py();
        for array in arrow_batches(capsule)? {
            let array = array?;
            let batch = arrow_struct(array.as_ref())?;
            py.detach(|| self.0.append(batch))
                .map_err(|error| PyRuntimeError::new_err(error.to_string()))?;
        }
        Ok(())
    }

    #[getter]
    fn rejected(&self) -> u64 {
        self.0.rejected()
    }

    #[getter]
    fn hits(&self) -> Vec<u64> {
        self.0.hits().collect()
    }

    #[getter]
    fn first_hit(&self) -> Option<usize> {
        self.0.first_hit()
    }

    #[getter]
    fn first_null_mask(&self) -> Option<usize> {
        self.0.first_null_mask()
    }
}

#[pyclass(module = "chooong.datamorph.rust", name = "CsvOutputWriter")]
struct PyCsvOutputWriter(Option<CsvWriter<BufWriter<File>>>);

#[pymethods]
impl PyCsvOutputWriter {
    #[new]
    fn new(
        py: Python<'_>,
        path: PathBuf,
        columns: Vec<(String, bool)>,
        dialect: (char, String),
        encoding: &str,
        spreadsheet_options: (bool, bool),
        limit: usize,
    ) -> PyResult<Self> {
        let dialect = CsvDialect::new(dialect.0, dialect.1)?;
        let encoding = encoding.parse().map_err(PyErr::from)?;
        let (bom, spreadsheet_safe) = spreadsheet_options;
        let format = CsvOutputFormat {
            dialect,
            encoding,
            bom,
            spreadsheet_safe,
        };
        let columns: Vec<_> = columns
            .into_iter()
            .map(|(name, is_string)| CsvOutputColumn { name, is_string })
            .collect();
        let file = File::create(&path).map_err(|error| source_io_error(error, Some(&path)))?;
        let output = BufWriter::with_capacity(TEXT_BUFFER_BYTES, file);
        Ok(Self(Some(
            py.detach(|| CsvWriter::new(output, &columns, format, limit))
                .map_err(|error| csv_write_error(py, error))?,
        )))
    }

    fn write(&mut self, capsule: &Bound<'_, PyCapsule>) -> PyResult<Option<usize>> {
        let py = capsule.py();
        let writer = self
            .0
            .as_mut()
            .ok_or_else(|| PyValueError::new_err("CSV output writer is closed"))?;
        for array in arrow_batches(capsule)? {
            let array = array?;
            let batch = arrow_struct(array.as_ref())?;
            match py.detach(|| writer.write_batch(batch)) {
                Ok(()) => (),
                Err(CsvWriteError::NullCollision(column)) => return Ok(Some(column)),
                Err(error) => return Err(csv_write_error(py, error)),
            }
        }
        Ok(None)
    }

    fn finish(&mut self, py: Python<'_>) -> PyResult<()> {
        let writer = self
            .0
            .take()
            .ok_or_else(|| PyValueError::new_err("CSV output writer is closed"))?;
        py.detach(|| writer.finish())
            .map_err(|error| source_io_error(error, None))?;
        Ok(())
    }

    fn close(&mut self) {
        self.0 = None;
    }
}

#[pyclass(module = "chooong.datamorph.rust")]
struct CsvRecordReader(Option<CsvReader<BufReader<File>>>);

#[pymethods]
impl CsvRecordReader {
    #[new]
    fn new(
        path: PathBuf,
        names: Vec<String>,
        dialect: (char, String),
        encoding: &str,
        limit: usize,
        offset: u64,
    ) -> PyResult<Self> {
        let dialect = CsvDialect::new(dialect.0, dialect.1)?;
        Ok(Self(Some(CsvReader::new(
            open_source(&path, offset)?,
            dialect,
            encoding.parse().map_err(PyErr::from)?,
            names,
            limit,
        ))))
    }

    fn read_header(&mut self, py: Python<'_>) -> PyResult<bool> {
        let reader = self.reader()?;
        py.detach(|| reader.read_header()).map_err(Into::into)
    }

    fn read(&mut self, py: Python<'_>) -> PyResult<Option<(Vec<Option<String>>, usize)>> {
        let reader = self.reader()?;
        Ok(py
            .detach(|| reader.read_record())?
            .map(|record| (record.values, record.bytes)))
    }

    fn close(&mut self) {
        self.0 = None;
    }
}

impl CsvRecordReader {
    fn reader(&mut self) -> PyResult<&mut CsvReader<BufReader<File>>> {
        self.0
            .as_mut()
            .ok_or_else(|| PyValueError::new_err("CSV reader is closed"))
    }
}

impl From<NdjsonError> for PyErr {
    fn from(error: NdjsonError) -> Self {
        match error {
            NdjsonError::Io(error) => source_io_error(error, None),
            NdjsonError::InvalidUtf8 => TextInvalidEncoding::new_err(error.to_string()),
            NdjsonError::RecordLimit(_) => TextRecordLimit::new_err(error.to_string()),
        }
    }
}

#[pyclass(module = "chooong.datamorph.rust")]
struct NdjsonRecordReader(Option<NdjsonLines<BufReader<File>>>);

#[pymethods]
impl NdjsonRecordReader {
    #[new]
    fn new(path: PathBuf, first: bool, limit: usize, offset: u64) -> PyResult<Self> {
        Ok(Self(Some(NdjsonLines::new(
            open_source(&path, offset)?,
            first,
            limit,
        ))))
    }

    fn read<'py>(&mut self, py: Python<'py>) -> PyResult<Option<(Bound<'py, PyString>, usize)>> {
        let reader = self
            .0
            .as_mut()
            .ok_or_else(|| PyValueError::new_err("NDJSON reader is closed"))?;
        Ok(py
            .detach(move || reader.read())?
            .map(|line| (PyString::new(py, line.data), line.bytes)))
    }

    fn close(&mut self) {
        self.0 = None;
    }
}

#[pyclass(module = "chooong.datamorph.rust", name = "NdjsonOutputWriter")]
struct PyNdjsonOutputWriter(Option<NdjsonWriter<BufWriter<File>>>);

#[pymethods]
impl PyNdjsonOutputWriter {
    #[new]
    #[pyo3(signature = (path, limit))]
    fn new(path: PathBuf, limit: Option<usize>) -> PyResult<Self> {
        let file = File::create(&path).map_err(|error| source_io_error(error, Some(&path)))?;
        Ok(Self(Some(NdjsonWriter::new(
            BufWriter::with_capacity(TEXT_BUFFER_BYTES, file),
            limit,
        ))))
    }

    fn write(&mut self, capsule: &Bound<'_, PyCapsule>) -> PyResult<()> {
        let py = capsule.py();
        let writer = self
            .0
            .as_mut()
            .ok_or_else(|| PyValueError::new_err("NDJSON output writer is closed"))?;
        for array in arrow_batches(capsule)? {
            let array = array?;
            let batch = arrow_struct(array.as_ref())?;
            py.detach(|| writer.write_batch(batch))
                .map_err(|error| match error {
                    NdjsonWriteError::Io(error) => source_io_error(error, None),
                    NdjsonWriteError::Limit(error) => {
                        output_limit_error(py, error.to_string(), Some(error.record_index))
                    }
                    NdjsonWriteError::InvalidBatch => PyValueError::new_err(error.to_string()),
                })?;
        }
        Ok(())
    }

    fn finish(&mut self, py: Python<'_>) -> PyResult<()> {
        let writer = self
            .0
            .take()
            .ok_or_else(|| PyValueError::new_err("NDJSON output writer is closed"))?;
        py.detach(|| writer.finish())
            .map_err(|error| source_io_error(error, None))?;
        Ok(())
    }

    fn close(&mut self) {
        self.0 = None;
    }
}

type RawDiagnosticInput = (String, bool, Vec<u8>, Option<Vec<u8>>);

#[pyclass(module = "chooong.datamorph.rust", name = "RejectingTextReader")]
struct PyRejectingTextReader {
    source: text::source::TextSource<BufReader<File>>,
    flags: Vec<String>,
    raw_columns: Vec<Option<String>>,
    resume: Option<(u64, u64)>,
}

impl PyRejectingTextReader {
    fn open(path: &Path, offset: u64) -> PyResult<BufReader<File>> {
        let mut file = File::open(path).map_err(|error| source_io_error(error, Some(path)))?;
        file.seek(SeekFrom::Start(offset))
            .map_err(|error| source_io_error(error, Some(path)))?;
        Ok(BufReader::with_capacity(TEXT_BUFFER_BYTES, file))
    }
}

#[pymethods]
impl PyRejectingTextReader {
    #[staticmethod]
    fn csv(
        path: PathBuf,
        columns: Vec<(String, String, String)>,
        limit: usize,
        position: (u64, u64),
        dialect: (char, String),
        encoding: &str,
        json: Option<(usize, usize)>,
    ) -> PyResult<Option<Self>> {
        use text::source::{TextSource, TextSourceError, ValueErrors};
        let (schema, flags) = rejecting_text_schema(columns, json.is_some())?;
        let Some(schema) = schema else {
            return Ok(None);
        };
        let input = Self::open(&path, position.0)?;
        let dialect = CsvDialect::new(dialect.0, dialect.1)?;
        let json = json.map(|(max_depth, max_nodes)| text::JsonCellOptions {
            max_depth,
            max_nodes,
        });
        let result = TextSource::csv(
            input,
            schema,
            text::source::CsvSourceOptions {
                dialect,
                encoding: encoding.parse()?,
                json,
            },
            limit,
            ValueErrors::RejectRow,
            text::source::SourcePosition {
                offset: position.0,
                index: position.1,
            },
        );
        match result {
            Ok(source) => Ok(Some(Self {
                source,
                flags,
                raw_columns: Vec::new(),
                resume: None,
            })),
            Err(TextSourceError::Csv {
                cause: CsvError::Io(error),
                ..
            }) => Err(source_io_error(error, Some(&path))),
            Err(_) => Ok(None),
        }
    }

    #[staticmethod]
    fn ndjson(
        path: PathBuf,
        columns: Vec<(String, String, String)>,
        limit: usize,
        position: (u64, u64),
        limits: (usize, usize),
        field_policy: (bool, bool),
    ) -> PyResult<Option<Self>> {
        use text::source::{TextSource, ValueErrors};
        let (schema, flags) = rejecting_text_schema(columns, true)?;
        let Some(schema) = schema else {
            return Ok(None);
        };
        let input = Self::open(&path, position.0)?;
        let options = text::NdjsonOptions {
            limits: text::JsonCellOptions {
                max_depth: limits.0,
                max_nodes: limits.1,
            },
            missing_fields_error: field_policy.0,
            ignore_unknown_fields: field_policy.1,
        };
        let source = TextSource::ndjson(
            input,
            schema,
            options,
            limit,
            ValueErrors::RejectRow,
            text::source::SourcePosition {
                offset: position.0,
                index: position.1,
            },
        )
        .map_err(|error| PyValueError::new_err(error.to_string()))?;
        Ok(Some(Self {
            source,
            flags,
            raw_columns: Vec::new(),
            resume: None,
        }))
    }

    fn bind_raw(&mut self, columns: Vec<Option<RawDiagnosticInput>>) -> PyResult<()> {
        use crate::diagnostics::DiagnosticValue;
        let mut aliases = Vec::with_capacity(columns.len());
        let mut policies = Vec::with_capacity(columns.len());
        for column in columns {
            if let Some((alias, mask, prefix, key)) = column {
                aliases.push(Some(alias));
                let policy = if mask {
                    DiagnosticValue::Mask
                } else if let Some(key) = key {
                    DiagnosticValue::pseudonymize(prefix, &key)
                        .map_err(|error| PyValueError::new_err(error.to_string()))?
                } else {
                    DiagnosticValue::Include
                };
                policies.push(Some(policy));
            } else {
                aliases.push(None);
                policies.push(None);
            }
        }
        self.source
            .set_raw_policy(policies)
            .map_err(|error| PyValueError::new_err(error.to_string()))?;
        self.raw_columns = aliases;
        Ok(())
    }

    #[getter]
    fn resume_position(&self) -> Option<(u64, u64)> {
        self.resume
    }

    fn read(&mut self, py: Python<'_>, rows: usize, bytes: usize) -> PyResult<Option<TextBatch>> {
        use polars_arrow::array::{BooleanArray, MutableBinaryViewArray, Utf8ViewArray};
        use text::source::{SourceBatch, TextSourceError};
        let position = self.source.position();
        let SourceBatch {
            rows: batch,
            issues,
            raw_values,
        } = match py.detach(|| self.source.read_batch(rows, bytes)) {
            Ok(Some(batch)) => batch,
            Ok(None) => return Ok(None),
            Err(TextSourceError::Csv {
                cause: CsvError::Io(error),
                ..
            })
            | Err(TextSourceError::Ndjson {
                cause: NdjsonError::Io(error),
                ..
            }) => {
                return Err(source_io_error(error, None));
            }
            Err(_) => {
                self.resume = Some((position.offset, position.index));
                return Ok(None);
            }
        };
        py.detach(|| {
            let count = batch.len();
            let mut fields = batch.fields().to_vec();
            let mut columns = batch.values().to_vec();
            let mut masks = vec![vec![false; count]; self.flags.len()];
            let mut raw = self
                .raw_columns
                .iter()
                .map(|name| name.as_ref().map(|_| vec![None; count]))
                .collect::<Vec<_>>();
            for (issue, value) in issues.into_iter().zip(raw_values) {
                let row = (issue.record_index - position.index) as usize;
                masks[issue.column][row] = true;
                if let Some(Some(column)) = raw.get_mut(issue.column) {
                    column[row] = value;
                }
            }
            for (name, mask) in self.flags.iter().zip(masks) {
                fields.push(Field::new(
                    name.as_str().into(),
                    ArrowDataType::Boolean,
                    true,
                ));
                columns.push(BooleanArray::from_slice(mask).boxed());
            }
            for (name, values) in self.raw_columns.iter().zip(raw) {
                if let (Some(name), Some(values)) = (name, values) {
                    let mut array = MutableBinaryViewArray::<str>::new();
                    for value in values {
                        if let Some(text) = value {
                            array.push_value(text);
                        } else {
                            array.push_null();
                        }
                    }
                    fields.push(Field::new(
                        name.as_str().into(),
                        ArrowDataType::Utf8View,
                        true,
                    ));
                    columns.push(Utf8ViewArray::from(array).boxed());
                }
            }
            StructArray::try_new(ArrowDataType::Struct(fields), count, columns, None)
                .map(TextBatch)
                .map(Some)
                .map_err(|error| PyRuntimeError::new_err(error.to_string()))
        })
    }
}

fn rejecting_text_schema(
    columns: Vec<(String, String, String)>,
    allow_nested: bool,
) -> PyResult<(Option<TextSchema<ColumnType>>, Vec<String>)> {
    let (schema, flags) = columns
        .into_iter()
        .map(|(name, dtype, flag)| ((name, dtype), flag))
        .unzip();
    Ok((native_text_schema(schema, allow_nested)?, flags))
}

impl From<FlatTextError> for PyErr {
    fn from(error: FlatTextError) -> Self {
        match error {
            FlatTextError::Io(error) => error.into(),
            FlatTextError::InvalidArrowBatch(message) => PyRuntimeError::new_err(message),
            _ => PyValueError::new_err(error.to_string()),
        }
    }
}

#[pymethods]
impl FlatTextReader {
    #[staticmethod]
    fn for_schema(
        path: PathBuf,
        schema: Vec<(String, String)>,
        limit: usize,
        csv: Option<(char, String)>,
    ) -> PyResult<Option<Self>> {
        let Some(schema) = native_text_schema(schema, false)? else {
            return Ok(None);
        };
        let format = match csv {
            Some((delimiter, null_marker)) => Format::Csv(CsvDialect::new(delimiter, null_marker)?),
            None => Format::Ndjson,
        };
        Ok(Some(Self(NativeTextReader::Lines(
            text::FlatTextReader::open(&path, schema, limit, format)?,
        ))))
    }

    #[staticmethod]
    fn for_ndjson_records(
        path: PathBuf,
        schema: Vec<(String, String)>,
        limit: usize,
        max_depth: usize,
        max_nodes: usize,
        missing_fields_error: bool,
        ignore_unknown_fields: bool,
    ) -> PyResult<Option<Self>> {
        let Some(schema) = native_text_schema(schema, true)? else {
            return Ok(None);
        };
        let format = Format::NdjsonRecords(text::NdjsonOptions {
            limits: text::JsonCellOptions {
                max_depth,
                max_nodes,
            },
            missing_fields_error,
            ignore_unknown_fields,
        });
        Ok(Some(Self(NativeTextReader::Lines(
            text::FlatTextReader::open(&path, schema, limit, format)?,
        ))))
    }

    #[staticmethod]
    #[pyo3(signature = (path, schema, limit, csv, encoding, offset, json=None))]
    fn for_csv_records(
        path: PathBuf,
        schema: Vec<(String, String)>,
        limit: usize,
        csv: (char, String),
        encoding: &str,
        offset: u64,
        json: Option<(usize, usize)>,
    ) -> PyResult<Option<Self>> {
        let Some(schema) = native_text_schema(schema, json.is_some())? else {
            return Ok(None);
        };
        let dialect = CsvDialect::new(csv.0, csv.1)?;
        let encoding = encoding.parse::<CsvEncoding>()?;
        Ok(Some(Self(NativeTextReader::CsvRecords(
            text::CsvBatchReader::open_with_json(
                &path,
                schema,
                dialect,
                encoding,
                limit,
                offset,
                json.map(|(max_depth, max_nodes)| text::JsonCellOptions {
                    max_depth,
                    max_nodes,
                }),
            )?,
        ))))
    }

    #[getter]
    fn resume_offset(&self) -> Option<u64> {
        match &self.0 {
            NativeTextReader::Lines(reader) => reader.resume_offset(),
            NativeTextReader::CsvRecords(reader) => reader.resume_offset(),
        }
    }

    fn read(&mut self, py: Python<'_>, rows: usize, bytes: usize) -> PyResult<Option<TextBatch>> {
        py.detach(|| match &mut self.0 {
            NativeTextReader::Lines(reader) => reader.read_batch(rows, bytes),
            NativeTextReader::CsvRecords(reader) => reader.read_batch(rows, bytes),
        })
        .map(|batch| batch.map(TextBatch))
        .map_err(Into::into)
    }
}

fn native_text_schema(
    schema: Vec<(String, String)>,
    allow_nested: bool,
) -> PyResult<Option<TextSchema<ColumnType>>> {
    schema
        .into_iter()
        .map(|(name, dtype)| {
            ColumnType::from_name(&dtype)
                .filter(|kind| allow_nested || !kind.is_nested())
                .map(|kind| (name, kind))
        })
        .collect::<Option<_>>()
        .map(TextSchema::new)
        .transpose()
        .map_err(Into::into)
}

#[pymodule]
fn rust(module: &Bound<'_, PyModule>) -> PyResult<()> {
    file_plan::register(module)?;
    module.add("MAX_DECIMAL_PRECISION", MAX_DECIMAL_PRECISION)?;
    module.add("PIPELINE_SCHEMA_VERSION", PIPELINE_SCHEMA_VERSION)?;
    module.add("MAX_CONFIG_BYTES", MAX_CONFIG_BYTES)?;
    module.add("MAX_JSON_DEPTH", MAX_JSON_DEPTH)?;
    module.add("MAX_JSON_NODES", MAX_JSON_NODES)?;
    module.add("MAX_TEXT_RECORD_BYTES", MAX_TEXT_RECORD_BYTES)?;
    module.add("MAX_TEXT_BATCH_BYTES", MAX_TEXT_BATCH_BYTES)?;
    module.add("PARQUET_ROW_GROUP_ROWS", ROW_GROUP_ROWS)?;
    module.add("PARQUET_ROW_GROUP_BYTES", ROW_GROUP_BYTES)?;
    module.add("PLUGIN_API_VERSION", PLUGIN_API_VERSION)?;
    module.add("COLUMN_SELECT_ID", projection::SELECT_ID)?;
    module.add("COLUMN_RENAME_ID", projection::RENAME_ID)?;
    module.add("TEXT_CONCAT_ID", column_concat::CONCAT_ID)?;
    module.add("TEXT_STRIP_ID", TextTransform::Strip.plugin_id())?;
    module.add("TEXT_UPPER_ID", TextTransform::Upper.plugin_id())?;
    module.add("TEXT_LOWER_ID", TextTransform::Lower.plugin_id())?;
    module.add("TEXT_NORMALIZE_ID", NORMALIZE_ID)?;
    module.add("TEXT_REPLACE_ID", REPLACE_ID)?;
    module.add("VALIDATE_REGEX_ID", VALIDATE_REGEX_ID)?;
    module.add("VALIDATE_COMPARE_ID", comparison::VALIDATE_COMPARE_ID)?;
    module.add("CONDITIONAL_WHEN_ID", conditional::CONDITIONAL_WHEN_ID)?;
    module.add(
        "CONDITIONAL_DTYPE_MISMATCH",
        conditional::CONDITIONAL_DTYPE_MISMATCH,
    )?;
    module.add("COMPARISON_FAILED", comparison::COMPARISON_FAILED)?;
    module.add(
        "COMPARISON_FAILED_MESSAGE",
        comparison::COMPARISON_FAILED_MESSAGE,
    )?;
    module.add(
        "COMPARISON_DTYPE_MISMATCH",
        comparison::COMPARISON_DTYPE_MISMATCH,
    )?;
    module.add(
        "COMPARISON_UNSUPPORTED_DTYPE",
        comparison::COMPARISON_UNSUPPORTED_DTYPE,
    )?;
    module.add("VALIDATE_RANGE_ID", numeric_range::VALIDATE_RANGE_ID)?;
    module.add("VALUE_OUT_OF_RANGE", numeric_range::VALUE_OUT_OF_RANGE)?;
    module.add(
        "VALUE_OUT_OF_RANGE_MESSAGE",
        numeric_range::VALUE_OUT_OF_RANGE_MESSAGE,
    )?;
    module.add(
        "MISSING_RANGE_BOUNDS_MESSAGE",
        numeric_range::MISSING_RANGE_BOUNDS_MESSAGE,
    )?;
    module.add(
        "REVERSED_RANGE_BOUNDS_MESSAGE",
        numeric_range::REVERSED_RANGE_BOUNDS_MESSAGE,
    )?;
    module.add("REGEX_MISMATCH", REGEX_MISMATCH)?;
    module.add("REGEX_MISMATCH_MESSAGE", REGEX_MISMATCH_MESSAGE)?;
    module.add("INVALID_REGEX_MESSAGE", INVALID_REGEX_MESSAGE)?;
    module.add("MAPPING_REPLACE_ID", mapping::MAPPING_REPLACE_ID)?;
    module.add("LOOKUP_ID", mapping::LOOKUP_ID)?;
    module.add("NULL_NORMALIZE_ID", nulls::NULL_NORMALIZE_ID)?;
    module.add("FILL_NULL_ID", nulls::FILL_NULL_ID)?;
    module.add("MATH_CALCULATE_ID", math::MATH_CALCULATE_ID)?;
    module.add("MATH_NON_FINITE_INPUT", math::MATH_NON_FINITE_INPUT)?;
    module.add("MATH_ZERO_DIVISOR", math::MATH_ZERO_DIVISOR)?;
    module.add("MATH_NON_FINITE_RESULT", math::MATH_NON_FINITE_RESULT)?;
    module.add("PARSE_DECIMAL_ID", regional_decimal::PARSE_DECIMAL_ID)?;
    module.add("MONEY_PARSE_ID", money::MONEY_PARSE_ID)?;
    module.add("MONEY_FORMAT_ID", money::MONEY_FORMAT_ID)?;
    module.add("CURRENCY_NORMALIZE_ID", currency::CURRENCY_NORMALIZE_ID)?;
    module.add("MINOR_UNITS_ID", minor_units::MINOR_UNITS_ID)?;
    module.add("CURRENCY_CONVERT_ID", exchange::CURRENCY_CONVERT_ID)?;
    module.add("DATE_ADD_ID", date_arithmetic::DATE_ADD_ID)?;
    module.add("DATE_DIFF_ID", date_arithmetic::DATE_DIFF_ID)?;
    module.add("DATE_EXTRACT_ID", date_arithmetic::DATE_EXTRACT_ID)?;
    module.add("DATE_PARSE_ID", crate::date_text::DATE_PARSE_ID)?;
    module.add("DATE_FORMAT_ID", crate::date_text::DATE_FORMAT_ID)?;
    module.add("DATE_INVALID", crate::date_text::DATE_INVALID)?;
    module.add(
        "DATE_INVALID_MESSAGE",
        crate::date_text::DATE_INVALID_MESSAGE,
    )?;
    module.add(
        "UNSUPPORTED_DATE_DIRECTIVE",
        crate::date_text::UNSUPPORTED_DIRECTIVE,
    )?;
    module.add(
        "REQUIRED_DATE_FIELDS",
        crate::date_text::REQUIRED_DATE_FIELDS,
    )?;
    module.add("BUSINESS_DAYS_ID", crate::business_days::BUSINESS_DAYS_ID)?;
    module.add(
        "INVALID_BUSINESS_WEEKEND",
        crate::business_days::INVALID_WEEKEND,
    )?;
    module.add(
        "DUPLICATE_BUSINESS_HOLIDAYS",
        crate::business_days::DUPLICATE_HOLIDAYS,
    )?;
    module.add("FISCAL_PERIOD_ID", date_arithmetic::FISCAL_PERIOD_ID)?;
    module.add("DATE_OUT_OF_RANGE", date_arithmetic::DATE_OUT_OF_RANGE)?;
    module.add(
        "DATE_OUT_OF_RANGE_MESSAGE",
        date_arithmetic::DATE_OUT_OF_RANGE_MESSAGE,
    )?;
    module.add(
        "FISCAL_OUT_OF_RANGE_MESSAGE",
        date_arithmetic::FISCAL_OUT_OF_RANGE_MESSAGE,
    )?;
    module.add("DATE_ADD_MAX_MONTHS", date_arithmetic::DATE_ADD_MAX_MONTHS)?;
    module.add("DATE_ADD_MAX_DAYS", date_arithmetic::DATE_ADD_MAX_DAYS)?;
    module.add("FIRST_DATE_DAY", date_arithmetic::FIRST_DATE_DAY)?;
    module.add("LAST_DATE_DAY", date_arithmetic::LAST_DATE_DAY)?;
    module.add(
        "DATE_ADD_OUT_OF_RANGE_MESSAGE",
        date_arithmetic::DATE_ADD_OUT_OF_RANGE_MESSAGE,
    )?;
    module.add("EXCHANGE_UNKNOWN_SOURCE", exchange::UNKNOWN_SOURCE)?;
    module.add("EXCHANGE_UNDEFINED_SOURCE", exchange::UNDEFINED_SOURCE)?;
    module.add("EXCHANGE_RATE_MISSING", exchange::RATE_MISSING)?;
    module.add(
        "EXCHANGE_INTERMEDIATE_RANGE_ERROR",
        exchange::INTERMEDIATE_RANGE_ERROR,
    )?;
    module.add("MAX_CURRENCY_EXPONENT", minor_units::MAX_CURRENCY_EXPONENT)?;
    module.add("CURRENCY_AMOUNT_INEXACT", minor_units::INEXACT)?;
    module.add("CURRENCY_AMOUNT_OVERFLOW", minor_units::OVERFLOW)?;
    module.add("CURRENCY_UNKNOWN", currency::CURRENCY_UNKNOWN)?;
    module.add(
        "CURRENCY_UNKNOWN_MESSAGE",
        currency::CURRENCY_UNKNOWN_MESSAGE,
    )?;
    module.add_function(wrap_pyfunction!(bind_currency_aliases, module)?)?;
    module.add("MONEY_ROUND_ID", money::MONEY_ROUND_ID)?;
    module.add("MONEY_ROUND_SCALE_ERROR", money::MONEY_ROUND_SCALE_ERROR)?;
    module.add("MONEY_INVALID", money::MONEY_INVALID)?;
    module.add("MONEY_INVALID_MESSAGE", money::MONEY_INVALID_MESSAGE)?;
    module.add("NUMBER_INVALID", regional_decimal::NUMBER_INVALID)?;
    module.add(
        "NUMBER_INVALID_MESSAGE",
        regional_decimal::NUMBER_INVALID_MESSAGE,
    )?;
    module.add("SAME_DECIMAL_SEPARATORS", regional_decimal::SAME_SEPARATORS)?;
    module.add(
        "SCALE_EXCEEDS_PRECISION",
        regional_decimal::SCALE_EXCEEDS_PRECISION,
    )?;
    module.add("REQUIRED_ID", nulls::REQUIRED_ID)?;
    module.add("REQUIRED_VALUE_MISSING", nulls::REQUIRED_VALUE_MISSING)?;
    module.add(
        "REQUIRED_VALUE_MISSING_MESSAGE",
        nulls::REQUIRED_VALUE_MISSING_MESSAGE,
    )?;
    module.add("LOOKUP_KEY_UNKNOWN", mapping::LOOKUP_KEY_UNKNOWN)?;
    module.add(
        "LOOKUP_KEY_UNKNOWN_MESSAGE",
        mapping::LOOKUP_KEY_UNKNOWN_MESSAGE,
    )?;
    module.add("COLUMN_SPLIT_ID", column_split::SPLIT_ID)?;
    module.add("MIN_SPLIT_FIELDS", column_split::MIN_FIELDS)?;
    module.add("MAX_SPLIT_FIELDS", column_split::MAX_FIELDS)?;
    module.add("STRUCT_FIELD_ID", projection::STRUCT_FIELD_ID)?;
    module.add("INCREMENT_ID", reference::INCREMENT_ID)?;
    module.add("INCREMENT_VALUE_ROLE", reference::INCREMENT_VALUE_ROLE)?;
    module.add(
        "INCREMENT_OVERFLOW_CODE",
        reference::INCREMENT_OVERFLOW_CODE,
    )?;
    module.add(
        "INCREMENT_OVERFLOW_MESSAGE",
        reference::INCREMENT_OVERFLOW_MESSAGE,
    )?;
    module.add("FIRST_SECOND", temporal::FIRST_SECOND)?;
    module.add("LAST_SECOND", temporal::LAST_SECOND)?;
    module.add(
        "TIME_UNITS",
        TimeUnit::ALL.map(|unit| {
            (
                unit.as_str(),
                unit.fraction_digits(),
                unit.ticks_per_second(),
            )
        }),
    )?;
    module.add_function(wrap_pyfunction!(persian_year_starts, module)?)?;
    module.add_function(wrap_pyfunction!(_iso3166_table, module)?)?;
    module.add_function(wrap_pyfunction!(_ubl_schema_archive, module)?)?;
    module.add_function(wrap_pyfunction!(validate_csv_dialect, module)?)?;
    module.add_function(wrap_pyfunction!(needs_spreadsheet_escape, module)?)?;
    module.add_function(wrap_pyfunction!(validate_text_columns, module)?)?;
    module.add_function(wrap_pyfunction!(json_structure_fits, module)?)?;
    module.add_function(wrap_pyfunction!(try_decode_json_record, module)?)?;
    module.add_function(wrap_pyfunction!(encode_text_batch, module)?)?;
    module.add_function(wrap_pyfunction!(validate_local_path, module)?)?;
    module.add_function(wrap_pyfunction!(validate_artifact_name, module)?)?;
    module.add_function(wrap_pyfunction!(first_duplicate_step_id, module)?)?;
    module.add_function(wrap_pyfunction!(validate_plugin_roles, module)?)?;
    module.add_function(wrap_pyfunction!(validate_expression_roles, module)?)?;
    module.add_function(wrap_pyfunction!(bind_column_select, module)?)?;
    module.add_function(wrap_pyfunction!(bind_column_rename, module)?)?;
    module.add_function(wrap_pyfunction!(bind_struct_field, module)?)?;
    module.add_function(wrap_pyfunction!(validate_split_fields, module)?)?;
    module.add_function(wrap_pyfunction!(validate_concat_columns, module)?)?;
    module.add_function(wrap_pyfunction!(validation_keys, module)?)?;
    module.add_function(wrap_pyfunction!(decode_validation_key, module)?)?;
    module.add_function(wrap_pyfunction!(plan_checkpoints, module)?)?;
    module.add_function(wrap_pyfunction!(validate_diagnostic_domain, module)?)?;
    module.add_function(wrap_pyfunction!(validate_error_handling, module)?)?;
    module.add_function(wrap_pyfunction!(parse_polars_dtype, module)?)?;
    module.add_function(wrap_pyfunction!(integer_bounds, module)?)?;
    module.add_function(wrap_pyfunction!(parse_csv_integer, module)?)?;
    module.add_function(wrap_pyfunction!(normalize_fixed_point, module)?)?;
    module.add_function(wrap_pyfunction!(parse_time_ticks, module)?)?;
    module.add_function(wrap_pyfunction!(parse_date_components, module)?)?;
    module.add_function(wrap_pyfunction!(parse_csv_boolean, module)?)?;
    module.add_function(wrap_pyfunction!(parse_base64, module)?)?;
    module.add_function(wrap_pyfunction!(parse_timestamp_ticks, module)?)?;
    module.add_function(wrap_pyfunction!(read_configuration_file, module)?)?;
    #[cfg(windows)]
    {
        module.add_function(wrap_pyfunction!(private_windows_directory, module)?)?;
        module.add_function(wrap_pyfunction!(copy_windows_acl, module)?)?;
        module.add_function(wrap_pyfunction!(windows_publication_identity, module)?)?;
    }
    module.add_function(wrap_pyfunction!(file_sha256, module)?)?;
    module.add_function(wrap_pyfunction!(commit_staged_file, module)?)?;
    #[cfg(unix)]
    {
        module.add_class::<PyRecoveryDirectory>()?;
        module.add_class::<PyPublicationLock>()?;
        module.add(
            "InvalidPublicationFile",
            module.py().get_type::<InvalidPublicationFile>(),
        )?;
        module.add_function(wrap_pyfunction!(stage_generation_artifact, module)?)?;
        module.add_function(wrap_pyfunction!(prepare_publication_permissions, module)?)?;
        module.add_function(wrap_pyfunction!(sync_publication_directory, module)?)?;
        module.add_function(wrap_pyfunction!(commit_publication_generation, module)?)?;
        module.add_function(wrap_pyfunction!(write_publication_manifest, module)?)?;
        module.add_function(wrap_pyfunction!(mark_workspace, module)?)?;
        module.add_function(wrap_pyfunction!(lease_workspace_for_cleanup, module)?)?;
        module.add_class::<PyWorkspaceCleanupLease>()?;
        module.add(
            "RestrictedPathViolation",
            module.py().get_type::<RestrictedPathViolation>(),
        )?;
        module.add_function(wrap_pyfunction!(check_directory_chain, module)?)?;
        module.add_function(wrap_pyfunction!(check_filesystem_roots, module)?)?;
        module.add_function(wrap_pyfunction!(check_restricted_file, module)?)?;
        module.add_function(wrap_pyfunction!(check_restricted_scratch, module)?)?;
    }
    module.add_function(wrap_pyfunction!(parse_distribution_pins, module)?)?;
    module.add(
        "InvalidConfigurationFile",
        module.py().get_type::<InvalidConfigurationFile>(),
    )?;
    module.add(
        "ConfigurationFileLimit",
        module.py().get_type::<ConfigurationFileLimit>(),
    )?;
    module.add_class::<EntryPointAdmission>()?;
    module.add_class::<PluginCatalog>()?;
    module.add_class::<PyInternalNames>()?;
    module.add_class::<PyCheckpointStage>()?;
    module.add_class::<PyCgroupV2>()?;
    module.add_class::<PyRunBudget>()?;
    module.add_function(wrap_pyfunction!(partition_checkpoint_batch, module)?)?;
    module.add_class::<PyIssueMaskCounts>()?;
    module.add_class::<ParquetParts>()?;
    module.add_class::<PyParquetBatchWriter>()?;
    module.add_class::<PyCheckpointReader>()?;
    module.add_class::<PyCheckpointEvents>()?;
    module.add_class::<PyParquetRowGroupBudget>()?;
    module.add_class::<CsvRecordReader>()?;
    module.add_class::<PyCsvOutputWriter>()?;
    module.add_class::<NdjsonRecordReader>()?;
    module.add_class::<PyNdjsonOutputWriter>()?;
    module.add(
        "TextInvalidEncoding",
        module.py().get_type::<TextInvalidEncoding>(),
    )?;
    module.add("TextRecordLimit", module.py().get_type::<TextRecordLimit>())?;
    module.add_class::<PyRejectingTextReader>()?;
    module.add_class::<FlatTextReader>()
}
mod file_plan;
