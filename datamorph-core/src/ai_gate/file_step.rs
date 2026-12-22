use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::pin::pin;
use std::sync::Arc;
use std::task::{Context, Poll, Wake, Waker};
use std::thread::{self, Thread};
use std::time::{Duration, Instant};

use polars_arrow::array::{BooleanArray, PrimitiveArray, StructArray, Utf8ViewArray};
use polars_arrow::datatypes::ArrowDataType;
use serde_json::value::to_raw_value;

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

    pub(crate) fn validate(
        &self,
        step: &Step,
        schema: &StructArray,
    ) -> Result<(), NativePluginError> {
        if step.inputs.len() != 1
            || step.inputs.get("value") != Some(&self.input_column)
            || !step.params.is_empty()
            || step.output.as_deref() != Some(self.output_column.as_str())
            || self.output_column.trim().is_empty()
            || self.timeout.is_zero()
            || Instant::now().checked_add(self.timeout).is_none()
        {
            return Err(NativePluginError::InvalidParameters);
        }
        let input = schema
            .fields()
            .iter()
            .find(|field| field.name.as_str() == self.input_column)
            .ok_or_else(|| NativePluginError::MissingColumn(self.input_column.clone()))?;
        if input.dtype() != &ArrowDataType::Utf8View {
            return Err(NativePluginError::UnexpectedDtype(
                self.input_column.clone(),
            ));
        }
        if !self.registry.capabilities().any(|(id, capabilities)| {
            id == self.provider_id && capabilities.operations.contains(&self.operation)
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
        let position = batch
            .fields()
            .iter()
            .position(|f| f.name.as_str() == self.input_column)
            .ok_or(ExecutionError::Configuration("bound AI input is absent"))?;
        let input = batch.values()[position]
            .as_any()
            .downcast_ref::<Utf8ViewArray>()
            .ok_or(ExecutionError::Configuration("bound AI input must be text"))?;
        let write_fields = BTreeSet::from([self.output_column.clone()]);
        let gate = Gate {
            registry: &self.registry,
            provider_id: &self.provider_id,
            operation: self.operation,
            output_schema: &self.schema,
            write_fields: &write_fields,
            limits: self.limits,
        };
        let mut values = Vec::with_capacity(batch.len());
        let mut errors = BTreeMap::<String, Vec<usize>>::new();
        let mut output_bytes = 0_usize;
        // ponytail: one request per source row gives stable IDs independent of batch boundaries.
        // Concurrent execution can use run_batches once the file executor itself is async.
        for (row, value) in input.iter().enumerate() {
            budget.deadline().map_err(component)?;
            let id = u32::try_from(indices.value(row))
                .map_err(|_| ExecutionError::Resource("AI source index exceeds UInt32"))?;
            let result = if value
                .is_some_and(|text| text.len() >= self.limits.max_request_bytes.get() as usize)
            {
                Err(ErrorCode::BudgetExceeded)
            } else {
                let input = to_raw_value(&BTreeMap::from([(self.input_column.as_str(), value)]))
                    .map_err(component)?;
                let deadline = Instant::now()
                    .checked_add(self.timeout)
                    .ok_or(ExecutionError::Configuration("invalid AI timeout"))?;
                let call = gate.run(
                    id,
                    vec![Record { id, input }],
                    deadline,
                    &self.business_rules,
                );
                wait(call, budget)?.and_then(|result| match result.outcomes.as_slice() {
                    [GateOutcome::Accepted { updates, .. }] => updates
                        .get(&self.output_column)
                        .ok_or(ErrorCode::InvalidOutput)
                        .and_then(|raw| {
                            serde_json::from_str::<String>(raw.get())
                                .map_err(|_| ErrorCode::InvalidOutput)
                        }),
                    [GateOutcome::Rejected { error, .. }] => Err(*error),
                    _ => Err(ErrorCode::BatchMismatch),
                })
            };
            match result {
                Ok(text) => {
                    output_bytes = output_bytes.saturating_add(text.len());
                    if output_bytes > crate::text::MAX_TEXT_BATCH_BYTES {
                        return Err(ExecutionError::Resource(
                            "AI output batch byte limit exceeded",
                        ));
                    }
                    values.push(Some(text));
                }
                Err(error) => {
                    errors.entry(error.to_string()).or_default().push(row);
                    values.push(None);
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
                    field: Some(self.output_column.clone()),
                    raw_value_field: None,
                    raw_values: None,
                }
            })
            .collect();
        Ok(NativeResult {
            value: Box::new(Utf8ViewArray::from_slice(values)),
            issues,
        })
    }
}

struct Notify(Thread);

impl Wake for Notify {
    fn wake(self: Arc<Self>) {
        self.0.unpark();
    }
}

fn wait<T>(future: impl Future<Output = T>, budget: &RunBudget) -> Result<T, ExecutionError> {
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
