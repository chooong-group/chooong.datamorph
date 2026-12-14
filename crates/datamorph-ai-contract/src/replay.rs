//! Explicitly provisioned offline provider recordings.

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
