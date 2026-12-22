//! Validate results from explicitly registered providers before exposing field updates.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Instant;

use datamorph_ai_contract::{
    ErrorCode, Limits, Operation, Outcome, OutputSchema, ProtocolVersion, Record, Registry,
    Request, Usage,
};
use serde_json::value::RawValue;

/// A record's field updates. Raw JSON preserves exact numbers and distinguishes null and absence.
pub type FieldUpdates = BTreeMap<String, Box<RawValue>>;

pub enum GateOutcome {
    Accepted { id: u32, updates: FieldUpdates },
    Rejected { id: u32, error: ErrorCode },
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
    /// Validate one batch of host-approved inputs. The host supplies a deterministic business
    /// check and remains responsible for timing out pending provider I/O and applying updates.
    pub async fn run(
        &self,
        batch_id: u32,
        records: Vec<Record>,
        deadline: Instant,
        business_rules: impl Fn(u32, &FieldUpdates) -> bool + Send,
    ) -> Result<BatchResult, ErrorCode> {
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
        if Instant::now() >= deadline {
            return Err(ErrorCode::Timeout);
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
