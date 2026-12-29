use std::time::{Instant, SystemTime, UNIX_EPOCH};

use datamorph_ai_contract::{
    Capabilities, ErrorCode, Limits, Operation, Outcome, Provider, ProviderFuture, Request,
};
use serde::Serialize;

/// Metadata suitable for an isolated, tenant-owned append-only sink.
#[derive(Clone, Copy, Serialize)]
pub struct AuditEvent {
    pub unix_seconds: u64,
    pub operation: Operation,
    pub batch_id: u32,
    pub records: usize,
    pub phase: AuditPhase,
}

#[derive(Clone, Copy, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum AuditPhase {
    Started,
    Completed { succeeded: usize, failed: usize },
    Failed { code: ErrorCode },
}

/// One registration and one audit sink per tenant. The sink owns access and retention.
/// A Started event with no terminal event represents an unknown outcome.
pub struct AuditedProvider<P, S> {
    upstream: P,
    append: S,
}

impl<P, S> AuditedProvider<P, S> {
    pub fn new(upstream: P, append: S) -> Self {
        Self { upstream, append }
    }
}

impl<P, S> Provider for AuditedProvider<P, S>
where
    P: Provider,
    S: Fn(AuditEvent) -> Result<(), ErrorCode> + Send + Sync,
{
    fn capabilities(&self) -> &Capabilities {
        self.upstream.capabilities()
    }

    fn invoke<'a>(
        &'a self,
        request: &'a Request,
        limits: Limits,
        deadline: Instant,
    ) -> ProviderFuture<'a> {
        Box::pin(async move {
            request.validate(limits)?;
            if Instant::now() >= deadline {
                return Err(ErrorCode::Timeout);
            }
            let event = |phase| {
                let unix_seconds = SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .map_err(|_| ErrorCode::ProviderUnavailable)?
                    .as_secs();
                (self.append)(AuditEvent {
                    unix_seconds,
                    operation: request.operation,
                    batch_id: request.batch_id,
                    records: request.records.len(),
                    phase,
                })
            };
            event(AuditPhase::Started).map_err(|_| ErrorCode::ProviderUnavailable)?;
            let result = if Instant::now() >= deadline {
                Err(ErrorCode::Timeout)
            } else {
                self.upstream
                    .invoke(request, limits, deadline)
                    .await
                    .and_then(|response| {
                        response.validate_for(request, limits)?;
                        Ok(response)
                    })
            };
            let phase = match &result {
                Ok(response) => {
                    let succeeded = response
                        .outcomes
                        .iter()
                        .filter(|outcome| matches!(outcome, Outcome::Success { .. }))
                        .count();
                    AuditPhase::Completed {
                        succeeded,
                        failed: response.outcomes.len() - succeeded,
                    }
                }
                Err(code) => AuditPhase::Failed { code: *code },
            };
            event(phase).map_err(|_| ErrorCode::AmbiguousResult)?;
            result
        })
    }
}
