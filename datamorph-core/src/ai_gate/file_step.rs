use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::pin::pin;
use std::sync::Arc;
use std::task::{Context, Poll, Wake, Waker};
use std::thread::{self, Thread};
use std::time::{Duration, Instant};

use polars_arrow::array::{
    Array, BooleanArray, PrimitiveArray, StaticArray, StructArray, Utf8ViewArray,
};
use polars_arrow::datatypes::ArrowDataType;
use serde::Serialize;
use serde_json::value::RawValue;

use super::contract::{ErrorCode, Limits, Operation, OutputSchema, Record, Registry};
use super::{FieldUpdates, Gate, GateOutcome};
use crate::execution::{ExecutionError, Step, component};
use crate::native_plugins::{NativeIssue, NativePluginError, NativeResult};
use crate::run_budget::RunBudget;

/// Trusted Rust host binding for one `ai.text` step in a file plan.
pub struct AiTextStep {
    pub registry: Arc<Registry>,
    pub provider_id: String,
    pub operation: Operation,
    pub schema: OutputSchema,
    pub input_column: String,
    pub output_column: String,
    pub limits: Limits,
    pub timeout: Duration,
    pub business_rules: Box<AiBusinessRules>,
}

type AiBusinessRules = dyn Fn(u32, &FieldUpdates) -> bool + Send + Sync;

impl AiTextStep {
    pub const PLUGIN_ID: &str = "ai.text";

    /// Use the same host settings for an `ai.column` step with a typed result.
    pub fn with_output_type(self, output_type: AiColumnType) -> AiColumnStep {
        AiColumnStep::new(self, OutputType::Scalar(output_type))
    }

    /// Keep a validated result as JSON text in an Arrow String column.
    pub fn with_json_output(self) -> AiColumnStep {
        AiColumnStep::new(self, OutputType::Text(TextFormat::Json))
    }

    /// Write strings and retain an explicitly returned null as a column null.
    pub fn with_nullable_text_output(self) -> AiColumnStep {
        AiColumnStep::new(self, OutputType::Text(TextFormat::Nullable))
    }
}

/// Arrow type of the single result column from an `ai.column` step.
#[derive(Clone, Copy)]
pub enum AiColumnType {
    Boolean,
    Int64,
    UInt64,
}

/// Trusted Rust host binding for an `ai.column` or `ai.text` step.
pub struct AiColumnStep {
    pub(crate) settings: AiTextStep,
    output_type: OutputType,
    require_new_output: bool,
    mask_input_pii: bool,
    telemetry: Option<Arc<super::Observability>>,
}

impl From<AiTextStep> for AiColumnStep {
    fn from(settings: AiTextStep) -> Self {
        Self::new(settings, OutputType::Text(TextFormat::Required))
    }
}

#[derive(Clone, Copy)]
enum OutputType {
    Text(TextFormat),
    Scalar(AiColumnType),
}

#[derive(Clone, Copy)]
enum TextFormat {
    Required,
    Nullable,
    Json,
}

impl AiColumnStep {
    pub const PLUGIN_ID: &str = "ai.column";

    fn new(settings: AiTextStep, output_type: OutputType) -> Self {
        Self {
            settings,
            output_type,
            require_new_output: false,
            mask_input_pii: false,
            telemetry: None,
        }
    }

    /// Reject a plan that would overwrite an existing column at this step.
    pub fn require_new_output(mut self) -> Self {
        self.require_new_output = true;
        self
    }

    /// Mask recognized PII from the explicitly approved source column before
    /// the provider registry can dispatch, cache or record the request.
    pub fn with_pii_mask(mut self) -> Self {
        self.mask_input_pii = true;
        self
    }

    pub fn with_observability(mut self, telemetry: Arc<super::Observability>) -> Self {
        self.telemetry = Some(telemetry);
        self
    }

    pub(crate) fn plugin_id(&self) -> &'static str {
        match self.output_type {
            OutputType::Text(TextFormat::Required) => AiTextStep::PLUGIN_ID,
            _ => Self::PLUGIN_ID,
        }
    }

    pub(crate) fn output_dtype(&self) -> ArrowDataType {
        match self.output_type {
            OutputType::Text(_) => ArrowDataType::Utf8View,
            OutputType::Scalar(AiColumnType::Boolean) => ArrowDataType::Boolean,
            OutputType::Scalar(AiColumnType::Int64) => ArrowDataType::Int64,
            OutputType::Scalar(AiColumnType::UInt64) => ArrowDataType::UInt64,
        }
    }

    pub(crate) fn validate(
        &self,
        step: &Step,
        schema: &StructArray,
    ) -> Result<(), NativePluginError> {
        let settings = &self.settings;
        if step.plugin != self.plugin_id()
            || step.inputs.len() != 1
            || step.inputs.get("value") != Some(&settings.input_column)
            || !step.params.is_empty()
            || step.output.as_deref() != Some(settings.output_column.as_str())
            || settings.output_column.trim().is_empty()
            || settings.timeout.is_zero()
            || Instant::now().checked_add(settings.timeout).is_none()
            || (self.require_new_output
                && schema
                    .fields()
                    .iter()
                    .any(|field| field.name.as_str() == settings.output_column))
        {
            return Err(NativePluginError::InvalidParameters);
        }
        let input = schema
            .fields()
            .iter()
            .position(|field| field.name.as_str() == settings.input_column)
            .ok_or_else(|| NativePluginError::MissingColumn(settings.input_column.clone()))?;
        if InputColumn::from_arrow(schema.values()[input].as_ref()).is_none() {
            return Err(NativePluginError::UnexpectedDtype(
                settings.input_column.clone(),
            ));
        }
        if !settings.registry.capabilities().any(|(id, capabilities)| {
            id == settings.provider_id && capabilities.operations.contains(&settings.operation)
        }) {
            return Err(NativePluginError::InvalidParameters);
        }
        Ok(())
    }

    pub(crate) fn apply(
        &self,
        batch: &StructArray,
        indices: &PrimitiveArray<u64>,
        budget: &RunBudget,
    ) -> Result<NativeResult, ExecutionError> {
        let settings = &self.settings;
        let position = batch
            .fields()
            .iter()
            .position(|f| f.name.as_str() == settings.input_column)
            .ok_or(ExecutionError::Configuration("bound AI input is absent"))?;
        let input = InputColumn::from_arrow(batch.values()[position].as_ref()).ok_or(
            ExecutionError::Configuration("unsupported bound AI input type"),
        )?;
        let write_fields = BTreeSet::from([settings.output_column.clone()]);
        let gate = Gate {
            registry: &settings.registry,
            provider_id: &settings.provider_id,
            operation: settings.operation,
            output_schema: &settings.schema,
            write_fields: &write_fields,
            limits: settings.limits,
        };
        let mut values = OutputColumn::new(self.output_type, batch.len());
        let mut errors = BTreeMap::<String, Vec<usize>>::new();
        let mut output_bytes = 0_usize;
        // ponytail: one request per source row gives stable IDs independent of batch boundaries.
        // Concurrent execution can use run_batches once the file executor itself is async.
        for row in 0..batch.len() {
            budget.deadline().map_err(component)?;
            let id = u32::try_from(indices.value(row))
                .map_err(|_| ExecutionError::Resource("AI source index exceeds UInt32"))?;
            let maximum = settings.limits.max_request_bytes.get() as usize;
            let value = input.value(row);
            let record = if matches!(&value, Some(InputValue::Text(text)) if text.len() >= maximum)
            {
                Err(ErrorCode::BudgetExceeded)
            } else {
                let value = value.map(|value| match value {
                    InputValue::Text(Cow::Borrowed(text)) if self.mask_input_pii => {
                        InputValue::Text(super::mask_pii(text))
                    }
                    value => value,
                });
                // This host-approved binding projects exactly one field, regardless of
                // the other columns present in the record or in the pipeline config.
                super::encode_bounded_json(
                    &BTreeMap::from([(settings.input_column.as_str(), value)]),
                    maximum,
                )
                .and_then(|bytes| {
                    serde_json::from_slice::<Box<RawValue>>(&bytes)
                        .map_err(|_| ErrorCode::SecurityViolation)
                })
                .map(|input| Record { id, input })
            };
            let result = match record {
                Ok(record) => {
                    let deadline = Instant::now()
                        .checked_add(settings.timeout)
                        .ok_or(ExecutionError::Configuration("invalid AI timeout"))?;
                    let result = if let Some(telemetry) = &self.telemetry {
                        wait(
                            gate.run_observed(
                                telemetry,
                                super::BatchInput {
                                    batch_id: id,
                                    records: vec![record],
                                    deadline,
                                },
                                &settings.business_rules,
                            ),
                            budget,
                        )?
                    } else {
                        wait(
                            gate.run(id, vec![record], deadline, &settings.business_rules),
                            budget,
                        )?
                    };
                    result.and_then(|result| match result.outcomes.as_slice() {
                        [GateOutcome::Accepted { updates, .. }] => updates
                            .get(&settings.output_column)
                            .ok_or(ErrorCode::InvalidOutput)
                            .and_then(|raw| values.push(raw)),
                        [GateOutcome::Rejected { error, .. }] => Err(*error),
                        _ => Err(ErrorCode::BatchMismatch),
                    })
                }
                Err(error) => Err(error),
            };
            match result {
                Ok(bytes) => {
                    output_bytes = output_bytes.saturating_add(bytes);
                    if output_bytes > crate::text::MAX_TEXT_BATCH_BYTES {
                        return Err(ExecutionError::Resource(
                            "AI output batch byte limit exceeded",
                        ));
                    }
                }
                Err(error) => {
                    errors.entry(error.to_string()).or_default().push(row);
                    values.push_null();
                }
            }
        }
        let issues = errors
            .into_iter()
            .map(|(code, rows)| {
                let mut selected = vec![false; batch.len()];
                for row in rows {
                    selected[row] = true;
                }
                NativeIssue {
                    mask: BooleanArray::from_slice(selected),
                    code: code.into(),
                    message: "AI text step failed".into(),
                    field: Some(settings.output_column.clone()),
                    raw_value_field: None,
                    raw_values: None,
                }
            })
            .collect();
        Ok(NativeResult {
            value: values.into_array(),
            issues,
        })
    }
}

pub(crate) fn is_ai_file_step(plugin: &str) -> bool {
    matches!(plugin, AiTextStep::PLUGIN_ID | AiColumnStep::PLUGIN_ID)
}

#[derive(Serialize)]
#[serde(untagged)]
enum InputValue<'a> {
    Text(Cow<'a, str>),
    Boolean(bool),
    Int64(i64),
    UInt64(u64),
}

enum InputColumn<'a> {
    Text(&'a Utf8ViewArray),
    Boolean(&'a BooleanArray),
    Int64(&'a PrimitiveArray<i64>),
    UInt64(&'a PrimitiveArray<u64>),
}

impl<'a> InputColumn<'a> {
    fn from_arrow(array: &'a dyn Array) -> Option<Self> {
        let values = array.as_any();
        match array.dtype() {
            ArrowDataType::Utf8View => values.downcast_ref().map(Self::Text),
            ArrowDataType::Boolean => values.downcast_ref().map(Self::Boolean),
            ArrowDataType::Int64 => values.downcast_ref().map(Self::Int64),
            ArrowDataType::UInt64 => values.downcast_ref().map(Self::UInt64),
            _ => None,
        }
    }

    fn value(&self, row: usize) -> Option<InputValue<'_>> {
        match self {
            Self::Text(values) => values
                .get(row)
                .map(|value| InputValue::Text(Cow::Borrowed(value))),
            Self::Boolean(values) => values.get(row).map(InputValue::Boolean),
            Self::Int64(values) => values.get(row).map(InputValue::Int64),
            Self::UInt64(values) => values.get(row).map(InputValue::UInt64),
        }
    }
}

enum OutputColumn {
    Text {
        values: Vec<Option<String>>,
        format: TextFormat,
    },
    Boolean(Vec<Option<bool>>),
    Int64(Vec<Option<i64>>),
    UInt64(Vec<Option<u64>>),
}

impl OutputColumn {
    fn new(dtype: OutputType, rows: usize) -> Self {
        match dtype {
            OutputType::Text(format) => Self::Text {
                values: Vec::with_capacity(rows),
                format,
            },
            OutputType::Scalar(AiColumnType::Boolean) => Self::Boolean(Vec::with_capacity(rows)),
            OutputType::Scalar(AiColumnType::Int64) => Self::Int64(Vec::with_capacity(rows)),
            OutputType::Scalar(AiColumnType::UInt64) => Self::UInt64(Vec::with_capacity(rows)),
        }
    }

    fn push(&mut self, raw: &RawValue) -> Result<usize, ErrorCode> {
        fn decode<T: serde::de::DeserializeOwned>(raw: &RawValue) -> Result<T, ErrorCode> {
            serde_json::from_str(raw.get()).map_err(|_| ErrorCode::InvalidOutput)
        }
        match self {
            Self::Text { values, format } => {
                let text = match format {
                    TextFormat::Required => Some(decode::<String>(raw)?),
                    TextFormat::Nullable => decode(raw)?,
                    TextFormat::Json => Some(raw.get().to_owned()),
                };
                let bytes = text.as_ref().map_or(0, String::len);
                values.push(text);
                return Ok(bytes);
            }
            Self::Boolean(values) => values.push(decode(raw)?),
            Self::Int64(values) => values.push(decode(raw)?),
            Self::UInt64(values) => values.push(decode(raw)?),
        }
        Ok(0)
    }

    fn push_null(&mut self) {
        match self {
            Self::Text { values, .. } => values.push(None),
            Self::Boolean(values) => values.push(None),
            Self::Int64(values) => values.push(None),
            Self::UInt64(values) => values.push(None),
        }
    }

    fn into_array(self) -> Box<dyn Array> {
        match self {
            Self::Text { values, .. } => Box::new(Utf8ViewArray::from_slice(values)),
            Self::Boolean(values) => Box::new(BooleanArray::from(values)),
            Self::Int64(values) => Box::new(PrimitiveArray::from(values)),
            Self::UInt64(values) => Box::new(PrimitiveArray::from(values)),
        }
    }
}

struct Notify(Thread);

impl Wake for Notify {
    fn wake(self: Arc<Self>) {
        self.0.unpark();
    }
}

pub(crate) fn wait<T>(
    future: impl Future<Output = T>,
    budget: &RunBudget,
) -> Result<T, ExecutionError> {
    let waker = Waker::from(Arc::new(Notify(thread::current())));
    let mut context = Context::from_waker(&waker);
    let mut future = pin!(future);
    loop {
        budget.deadline().map_err(component)?;
        if let Poll::Ready(value) = future.as_mut().poll(&mut context) {
            budget.deadline().map_err(component)?;
            return Ok(value);
        }
        // The synchronous file executor's cancellation flag has no async waker.
        thread::park_timeout(Duration::from_millis(20));
    }
}
