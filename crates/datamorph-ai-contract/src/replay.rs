//! Host-owned provider recordings and checkpoints.

use std::collections::{BTreeMap, BTreeSet};
use std::io::{Read, Write};
use std::num::NonZeroU32;
use std::time::Instant;

use serde::{Deserialize, Serialize};

use crate::{Capabilities, ErrorCode, Limits, Provider, ProviderFuture, Request, Response};

#[derive(Clone, Copy, Deserialize, Serialize)]
enum RecordingVersion {
    #[serde(rename = "1")]
    V1,
}

/// One versioned provider exchange. Contents may include disclosed data.
#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct RecordedExchange {
    version: RecordingVersion,
    request: Request,
    result: Result<Response, ErrorCode>,
}

/// State returned by an atomic checkpoint claim.
pub enum CheckpointClaim {
    /// An absent entry was durably reserved by this caller.
    Fresh,
    /// A caller already reserved the batch, and its outcome is unknown.
    Pending,
    /// A prior caller durably stored a complete exchange.
    Complete(Box<RecordedExchange>),
}

/// Durable storage scoped to one tenant, stable run, gate and provider configuration.
/// Batch IDs must be unique within that scope and reproducible on restart.
pub trait CheckpointStore: Send + Sync {
    /// Atomically create a durable pending entry if absent, or return the existing state.
    /// At most one caller may observe `Fresh` for a batch, including across restarts.
    fn claim(&self, batch_id: u32) -> Result<CheckpointClaim, ErrorCode>;

    /// Atomically replace the caller's pending entry with a durable exchange.
    /// A failure must leave either the pending entry or the complete exchange readable.
    fn complete(&self, batch_id: u32, exchange: &RecordedExchange) -> Result<(), ErrorCode>;
}

/// Resume exact requests from host checkpoints and suppress dispatch for pending batches.
pub struct CheckpointProvider<P, S> {
    provider: P,
    store: S,
}

impl<P: Provider, S: CheckpointStore> CheckpointProvider<P, S> {
    pub fn new(provider: P, store: S) -> Self {
        Self { provider, store }
    }
}

impl<P: Provider, S: CheckpointStore> Provider for CheckpointProvider<P, S> {
    fn capabilities(&self) -> &Capabilities {
        self.provider.capabilities()
    }

    fn invoke<'a>(
        &'a self,
        request: &'a Request,
        limits: Limits,
        deadline: Instant,
    ) -> ProviderFuture<'a> {
        Box::pin(async move {
            let ids = request.check(limits)?;
            if Instant::now() >= deadline {
                return Err(ErrorCode::Timeout);
            }
            let claim = self.store.claim(request.batch_id)?;
            if Instant::now() >= deadline {
                return Err(ErrorCode::Timeout);
            }
            match claim {
                CheckpointClaim::Pending => Err(ErrorCode::AmbiguousResult),
                CheckpointClaim::Complete(exchange) => {
                    if request_key(request)? != request_key(&exchange.request)? {
                        return Err(ErrorCode::SecurityViolation);
                    }
                    let mut response = exchange.result.map_err(|_| ErrorCode::InvalidOutput)?;
                    response.usage = Some(crate::Usage {
                        input_tokens: 0,
                        output_tokens: 0,
                    });
                    response.check(request, &ids, limits)?;
                    Ok(response)
                }
                CheckpointClaim::Fresh => {
                    let response = self.provider.invoke(request, limits, deadline).await?;
                    if Instant::now() >= deadline {
                        return Err(ErrorCode::Timeout);
                    }
                    response.check(request, &ids, limits)?;
                    let exchange = RecordedExchange {
                        version: RecordingVersion::V1,
                        request: request.clone(),
                        result: Ok(response),
                    };
                    self.store
                        .complete(request.batch_id, &exchange)
                        .map_err(|_| ErrorCode::AmbiguousResult)?;
                    if Instant::now() >= deadline {
                        return Err(ErrorCode::Timeout);
                    }
                    exchange.result
                }
            }
        })
    }
}

impl RecordedExchange {
    /// Parse a single recording from a host-approved source under an explicit byte cap.
    pub fn from_reader(
        reader: impl Read,
        maximum_bytes: NonZeroU32,
        limits: Limits,
    ) -> Result<Self, ErrorCode> {
        let maximum = maximum_bytes.get();
        let mut bytes = Vec::new();
        reader
            .take(u64::from(maximum) + 1)
            .read_to_end(&mut bytes)
            .map_err(|_| ErrorCode::ProviderUnavailable)?;
        if bytes.len() > maximum as usize {
            return Err(ErrorCode::BudgetExceeded);
        }
        let exchange: Self =
            serde_json::from_slice(&bytes).map_err(|_| ErrorCode::InvalidOutput)?;
        let ids = exchange.request.check(limits)?;
        exchange.check_response(&ids, limits)?;
        Ok(exchange)
    }

    /// Write a complete exchange to a caller-owned sink. The caller commits the sink.
    pub fn write_to(&self, writer: impl Write, maximum_bytes: NonZeroU32) -> Result<(), ErrorCode> {
        crate::check_size(self, maximum_bytes)?;
        serde_json::to_writer(writer, self).map_err(|_| ErrorCode::ProviderUnavailable)
    }

    fn check_response(&self, ids: &BTreeSet<u32>, limits: Limits) -> Result<(), ErrorCode> {
        if let Ok(response) = &self.result {
            response.check(&self.request, ids, limits)?;
        }
        Ok(())
    }
}

/// Record calls of an explicitly registered provider using a host-owned recorder.
pub struct RecordingProvider<P, WriteExchange> {
    provider: P,
    write_exchange: WriteExchange,
}

impl<P: Provider, WriteExchange: Fn(&RecordedExchange) -> Result<(), ErrorCode>>
    RecordingProvider<P, WriteExchange>
{
    pub fn new(provider: P, write_exchange: WriteExchange) -> Self {
        Self {
            provider,
            write_exchange,
        }
    }
}

impl<P, WriteExchange> Provider for RecordingProvider<P, WriteExchange>
where
    P: Provider,
    WriteExchange: Fn(&RecordedExchange) -> Result<(), ErrorCode> + Send + Sync,
{
    fn capabilities(&self) -> &Capabilities {
        self.provider.capabilities()
    }

    fn invoke<'a>(
        &'a self,
        request: &'a Request,
        limits: Limits,
        deadline: Instant,
    ) -> ProviderFuture<'a> {
        Box::pin(async move {
            let ids = request.check(limits)?;
            if Instant::now() >= deadline {
                return Err(ErrorCode::Timeout);
            }
            let result = self.provider.invoke(request, limits, deadline).await;
            if Instant::now() >= deadline {
                return Err(ErrorCode::Timeout);
            }
            let exchange = RecordedExchange {
                version: RecordingVersion::V1,
                request: request.clone(),
                result,
            };
            exchange.check_response(&ids, limits)?;
            (self.write_exchange)(&exchange)?;
            exchange.result
        })
    }
}

/// Offline lookup against provisioned, exact requests. Missing exchanges fail closed.
pub struct ReplayProvider {
    capabilities: Capabilities,
    results: BTreeMap<Vec<u8>, Result<Response, ErrorCode>>,
}

impl ReplayProvider {
    pub fn new(
        capabilities: Capabilities,
        exchanges: impl IntoIterator<Item = RecordedExchange>,
        limits: Limits,
        maximum_bytes: NonZeroU32,
    ) -> Result<Self, ErrorCode> {
        let mut remaining = maximum_bytes.get();
        let mut results = BTreeMap::new();
        for exchange in exchanges {
            let request = &exchange.request;
            let ids = request.check(limits)?;
            exchange.check_response(&ids, limits)?;
            if request.version != capabilities.version
                || !capabilities.operations.contains(&request.operation)
                || request.records.len() > capabilities.max_records.get() as usize
            {
                return Err(ErrorCode::UnsupportedCapability);
            }
            let budget = NonZeroU32::new(remaining).ok_or(ErrorCode::BudgetExceeded)?;
            remaining -= crate::serialized_size(&exchange, budget)? as u32;
            let key = request_key(request)?;
            match results.entry(key) {
                std::collections::btree_map::Entry::Vacant(slot) => slot.insert(exchange.result),
                std::collections::btree_map::Entry::Occupied(_) => {
                    return Err(ErrorCode::SecurityViolation);
                }
            };
        }
        Ok(Self {
            capabilities,
            results,
        })
    }
}

fn request_key(request: &Request) -> Result<Vec<u8>, ErrorCode> {
    serde_json::to_vec(request).map_err(|_| ErrorCode::SecurityViolation)
}

impl Provider for ReplayProvider {
    fn capabilities(&self) -> &Capabilities {
        &self.capabilities
    }

    fn invoke<'a>(
        &'a self,
        request: &'a Request,
        limits: Limits,
        deadline: Instant,
    ) -> ProviderFuture<'a> {
        Box::pin(async move {
            let ids = request.check(limits)?;
            if Instant::now() >= deadline {
                return Err(ErrorCode::Timeout);
            }
            let key = request_key(request)?;
            let result = self
                .results
                .get(&key)
                .ok_or(ErrorCode::ProviderUnavailable)?;
            let response = result.as_ref().map_err(|error| *error)?;
            response.check(request, &ids, limits)?;
            Ok(response.clone())
        })
    }
}
