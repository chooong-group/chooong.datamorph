//! Validate results from explicitly registered providers before exposing field updates.

use std::collections::{BTreeMap, BTreeSet};
use std::future::{Future, pending, poll_fn};
use std::pin::{Pin, pin};
use std::task::Poll;
use std::time::Instant;

use datamorph_ai_contract::{
    ErrorCode, Limits, Operation, Outcome, OutputSchema, ProtocolVersion, Record, Registry,
    Request, Usage,
};
use futures_timer::Delay;
use serde_json::value::RawValue;

/// Provider contract used by this runtime.
pub use datamorph_ai_contract as contract;

mod audit;
mod batches;
mod budget;
mod cache;
mod circuit_breaker;
mod deduplicate;
mod disclosure;
#[cfg(feature = "provider-http")]
pub mod http;
mod issue_output;
#[cfg(feature = "provider-http")]
pub mod native_provider;
mod observability;
#[cfg(feature = "provider-http")]
pub mod openai_compatible;
pub mod operations;
mod pii;
mod rate_limit;
mod response_reuse;
mod response_stream;
mod retry;
mod routing;
#[cfg(feature = "provider-http")]
pub mod sidecar;
pub use audit::{AuditEvent, AuditPhase, AuditedProvider};
pub use batches::{BatchCompletion, BatchInput, BatchSettings, OutputOrder};
pub use budget::{BudgetAllowance, BudgetedProvider, ProviderBudget, TokenPrices};
pub use cache::{CachePolicy, CachedProvider};
pub use circuit_breaker::{CircuitBreakerPolicy, CircuitBreakerProvider};
pub use deduplicate::DeduplicatingProvider;
pub use disclosure::FieldDisclosureProvider;
pub use issue_output::{GateIssue, IssueDestination, IssueLocation, IssueOutputs};
pub use observability::{GateEvent, Observability, ObservedProvider, Versions};
pub use pii::mask_pii;
pub use rate_limit::{RateLimitPolicy, RateLimitedProvider};
pub use response_stream::{decode_response_stream, encode_bounded_json};
pub use retry::{RetryPolicy, RetryProvider};
pub use routing::{Route, RouteCompletion, RouteOutcome, RoutingSettings, route_records};

/// A record's field updates. Raw JSON preserves exact numbers and distinguishes null and absence.
pub type FieldUpdates = BTreeMap<String, Box<RawValue>>;

pub enum GateOutcome {
    Accepted { id: u32, updates: FieldUpdates },
    Rejected { id: u32, error: ErrorCode },
}

impl GateOutcome {
    pub fn id(&self) -> u32 {
        match self {
            Self::Accepted { id, .. } | Self::Rejected { id, .. } => *id,
        }
    }
}

pub struct BatchResult {
    pub batch_id: u32,
    pub outcomes: Vec<GateOutcome>,
    pub usage: Option<Usage>,
}

/// A gate bound by the trusted host to one schema, provider, operation and write policy.
pub struct Gate<'a> {
    pub registry: &'a Registry,
    pub provider_id: &'a str,
    pub operation: Operation,
    pub output_schema: &'a OutputSchema,
    pub write_fields: &'a BTreeSet<String>,
    pub limits: Limits,
}

impl Gate<'_> {
    /// Validate one batch of host-approved inputs before the deadline.
    pub async fn run(
        &self,
        batch_id: u32,
        records: Vec<Record>,
        deadline: Instant,
        business_rules: impl Fn(u32, &FieldUpdates) -> bool + Send,
    ) -> Result<BatchResult, ErrorCode> {
        self.run_cancellable(batch_id, records, deadline, pending(), business_rules)
            .await
    }

    /// As in `run`, with a caller-provided signal whose completion cancels the batch.
    /// A timeout or cancellation drops the in-flight provider future.
    pub async fn run_cancellable(
        &self,
        batch_id: u32,
        records: Vec<Record>,
        deadline: Instant,
        cancellation: impl Future<Output = ()> + Send,
        business_rules: impl Fn(u32, &FieldUpdates) -> bool + Send,
    ) -> Result<BatchResult, ErrorCode> {
        self.run_with_order(
            BatchInput {
                batch_id,
                records,
                deadline,
            },
            OutputOrder::Completion,
            cancellation,
            business_rules,
        )
        .await
    }

    pub async fn run_observed(
        &self,
        telemetry: &Observability,
        input: BatchInput,
        business_rules: impl Fn(u32, &FieldUpdates) -> bool + Send,
    ) -> Result<BatchResult, ErrorCode> {
        self.run_measured(
            Some(telemetry),
            input,
            OutputOrder::Completion,
            business_rules,
        )
        .await
    }

    async fn run_measured(
        &self,
        telemetry: Option<&Observability>,
        input: BatchInput,
        order: OutputOrder,
        business_rules: impl Fn(u32, &FieldUpdates) -> bool + Send,
    ) -> Result<BatchResult, ErrorCode> {
        let records = input.records.len();
        let task = self.run_with_order(input, order, pending(), business_rules);
        if let Some(telemetry) = telemetry {
            let call = observability::GateCall::new(telemetry, self.operation, records);
            let result = telemetry
                .traced("datamorph.ai.gate", self.operation, task)
                .await;
            call.finish(&result);
            result
        } else {
            task.await
        }
    }

    async fn run_with_order(
        &self,
        input: BatchInput,
        order: OutputOrder,
        cancellation: impl Future<Output = ()> + Send,
        business_rules: impl Fn(u32, &FieldUpdates) -> bool + Send,
    ) -> Result<BatchResult, ErrorCode> {
        let deadline = input.deadline;
        let mut batch = pin!(self.run_batch(input, order, business_rules));
        let mut cancellation = pin!(cancellation);
        let mut timer = None;
        poll_fn(|context| {
            if cancellation.as_mut().poll(context).is_ready() {
                return Poll::Ready(Err(ErrorCode::Cancelled));
            }
            if Instant::now() >= deadline {
                return Poll::Ready(Err(ErrorCode::Timeout));
            }
            if let Poll::Ready(result) = batch.as_mut().poll(context) {
                if cancellation.as_mut().poll(context).is_ready() {
                    return Poll::Ready(Err(ErrorCode::Cancelled));
                }
                if Instant::now() >= deadline {
                    return Poll::Ready(Err(ErrorCode::Timeout));
                }
                return Poll::Ready(result);
            }

            // Providers that finish on the first poll need no timer.
            let timer = timer.get_or_insert_with(|| {
                Delay::new(deadline.saturating_duration_since(Instant::now()))
            });
            Pin::new(timer)
                .poll(context)
                .map(|()| Err(ErrorCode::Timeout))
        })
        .await
    }

    async fn run_batch(
        &self,
        input: BatchInput,
        order: OutputOrder,
        business_rules: impl Fn(u32, &FieldUpdates) -> bool + Send,
    ) -> Result<BatchResult, ErrorCode> {
        let BatchInput {
            batch_id,
            records,
            deadline,
        } = input;
        let request = Request {
            version: ProtocolVersion::V1,
            operation: self.operation,
            batch_id,
            output_schema: self.output_schema.as_raw().to_owned(),
            records,
        };
        let response = self
            .registry
            .invoke(self.provider_id, &request, self.limits, deadline)
            .await?;
        let mut outcomes = Vec::with_capacity(response.outcomes.len());
        for outcome in response.outcomes {
            if Instant::now() >= deadline {
                return Err(ErrorCode::Timeout);
            }
            outcomes.push(match outcome {
                Outcome::Success { id, output } => match self.validate(&output) {
                    Ok(updates) if business_rules(id, &updates) => {
                        GateOutcome::Accepted { id, updates }
                    }
                    Ok(_) => GateOutcome::Rejected {
                        id,
                        error: ErrorCode::BusinessRuleViolation,
                    },
                    Err(error) => GateOutcome::Rejected { id, error },
                },
                Outcome::Failure { id, error } => GateOutcome::Rejected { id, error },
            });
        }
        if order == OutputOrder::Input {
            let positions: BTreeMap<_, _> = request
                .records
                .iter()
                .enumerate()
                .map(|(index, record)| (record.id, index))
                .collect();
            outcomes.sort_unstable_by_key(|outcome| positions[&outcome.id()]);
        }
        Ok(BatchResult {
            batch_id: response.batch_id,
            outcomes,
            usage: response.usage,
        })
    }

    fn validate(&self, output: &RawValue) -> Result<FieldUpdates, ErrorCode> {
        self.output_schema
            .validate(output, self.limits.max_response_bytes)?;
        let updates: FieldUpdates =
            serde_json::from_str(output.get()).map_err(|_| ErrorCode::InvalidOutput)?;
        if updates.keys().any(|name| !self.write_fields.contains(name)) {
            return Err(ErrorCode::SecurityViolation);
        }
        Ok(updates)
    }
}
