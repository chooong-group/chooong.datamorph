use std::future::{Future, poll_fn};
use std::num::{NonZeroU32, NonZeroUsize};
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::Poll;
use std::time::{Duration, Instant};

use datamorph_ai_contract::{ErrorCode, ProtocolVersion, Record, Request};
use futures_timer::Delay;
use futures_util::stream::{self, Stream, StreamExt};

use crate::{BatchResult, FieldUpdates, Gate, Observability};

pub struct BatchInput {
    pub batch_id: u32,
    pub records: Vec<Record>,
    pub deadline: Instant,
}

pub struct BatchCompletion {
    pub batch_id: u32,
    pub result: Result<BatchResult, ErrorCode>,
}

pub struct BatchSettings {
    pub max_records: NonZeroU32,
    pub max_wait_ms: u32,
    pub timeout_ms: NonZeroU32,
    pub max_in_flight: NonZeroUsize,
    pub order: OutputOrder,
}

struct MeasuredRecord {
    record: Record,
    bytes: usize,
    received_at: Instant,
}

impl BatchCompletion {
    fn too_large(batch_id: u32) -> Self {
        Self {
            batch_id,
            result: Err(ErrorCode::BudgetExceeded),
        }
    }
}

/// Emission order for batches and their correlated records.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum OutputOrder {
    /// Emit batches and records in the order received from the input.
    Input,
    /// Emit ready batches first and preserve the provider's order within each batch.
    Completion,
}

impl Gate<'_> {
    /// Form batches from progressively available, host-approved records.
    /// Record IDs must be unique in the stream. The first record ID names the batch.
    pub fn run_records<'a>(
        &'a self,
        records: impl Stream<Item = Record> + 'a,
        settings: BatchSettings,
        business_rules: &'a (impl Fn(u32, &FieldUpdates) -> bool + Sync),
    ) -> Result<impl Stream<Item = BatchCompletion> + 'a, ErrorCode> {
        self.prepare_records(records, settings, business_rules, None)
    }

    pub fn run_records_observed<'a>(
        &'a self,
        records: impl Stream<Item = Record> + 'a,
        settings: BatchSettings,
        business_rules: &'a (impl Fn(u32, &FieldUpdates) -> bool + Sync),
        telemetry: &'a Observability,
    ) -> Result<impl Stream<Item = BatchCompletion> + 'a, ErrorCode> {
        self.prepare_records(records, settings, business_rules, Some(telemetry))
    }

    fn prepare_records<'a>(
        &'a self,
        records: impl Stream<Item = Record> + 'a,
        settings: BatchSettings,
        business_rules: &'a (impl Fn(u32, &FieldUpdates) -> bool + Sync),
        telemetry: Option<&'a Observability>,
    ) -> Result<impl Stream<Item = BatchCompletion> + 'a, ErrorCode> {
        let (_, capabilities) = self
            .registry
            .capabilities()
            .find(|(id, _)| *id == self.provider_id)
            .ok_or(ErrorCode::ProviderUnavailable)?;
        if capabilities.version != ProtocolVersion::V1
            || !capabilities.operations.contains(&self.operation)
        {
            return Err(ErrorCode::UnsupportedCapability);
        }
        let max_records = settings
            .max_records
            .min(self.limits.max_records)
            .min(capabilities.max_records)
            .get() as usize;
        let max_wait = Duration::from_millis(u64::from(settings.max_wait_ms));
        let timeout = Duration::from_millis(u64::from(settings.timeout_ms.get()));
        let maximum = self.limits.max_request_bytes;
        let measured = records.map(move |record| {
            let received_at = Instant::now();
            match record.encoded_len(maximum) {
                Ok(bytes) => Ok(MeasuredRecord {
                    record,
                    bytes,
                    received_at,
                }),
                Err(_) => Err(BatchCompletion::too_large(record.id)),
            }
        });
        let batches = stream::unfold(
            (Box::pin(measured.fuse()), None),
            move |(mut input, mut lookahead)| async move {
                let first = match lookahead.take() {
                    Some(record) => record,
                    None => input.next().await?,
                };
                let first = match first {
                    Ok(record) => record,
                    Err(completion) => return Some((Err(completion), (input, lookahead))),
                };
                let batch_id = first.record.id;
                let envelope = Request {
                    version: ProtocolVersion::V1,
                    operation: self.operation,
                    batch_id,
                    output_schema: self.output_schema.as_raw().to_owned(),
                    records: Vec::new(),
                };
                let remaining = envelope
                    .encoded_len(maximum)
                    .ok()
                    .and_then(|bytes| (maximum.get() as usize - bytes).checked_sub(first.bytes));
                let Some(mut remaining) = remaining else {
                    return Some((
                        Err(BatchCompletion::too_large(batch_id)),
                        (input, lookahead),
                    ));
                };
                let flush_at = first.received_at + max_wait;
                let mut records = vec![first.record];
                let mut timer = None;
                while records.len() < max_records && remaining > 1 {
                    let record = poll_fn(|context| {
                        if Instant::now() >= flush_at {
                            return Poll::Ready(None);
                        }
                        if let Poll::Ready(record) = input.as_mut().poll_next(context) {
                            return Poll::Ready(record);
                        }
                        let timer = timer.get_or_insert_with(|| {
                            Delay::new(flush_at.saturating_duration_since(Instant::now()))
                        });
                        Pin::new(timer).poll(context).map(|()| None)
                    })
                    .await;
                    let Some(record) = record else { break };
                    // The encoded empty array already includes both brackets. Each extra record adds a comma.
                    match record {
                        Ok(record) if record.bytes < remaining => {
                            remaining -= record.bytes + 1;
                            records.push(record.record);
                        }
                        deferred => {
                            lookahead = Some(deferred);
                            break;
                        }
                    }
                }
                let batch = BatchInput {
                    batch_id,
                    records,
                    deadline: Instant::now() + timeout,
                };
                Some((Ok(batch), (input, lookahead)))
            },
        );
        Ok(self.run_prepared(
            batches,
            settings.max_in_flight,
            settings.order,
            business_rules,
            telemetry,
        ))
    }

    /// Run a stream of prepared batches. The limit covers pending calls and any results
    /// waiting for an earlier batch. Dropping the stream drops its active calls.
    pub fn run_batches<'a>(
        &'a self,
        batches: impl Stream<Item = BatchInput> + 'a,
        max_in_flight: NonZeroUsize,
        order: OutputOrder,
        business_rules: &'a (impl Fn(u32, &FieldUpdates) -> bool + Sync),
    ) -> impl Stream<Item = BatchCompletion> + 'a {
        self.run_prepared(batches.map(Ok), max_in_flight, order, business_rules, None)
    }

    pub fn run_batches_observed<'a>(
        &'a self,
        batches: impl Stream<Item = BatchInput> + 'a,
        max_in_flight: NonZeroUsize,
        order: OutputOrder,
        business_rules: &'a (impl Fn(u32, &FieldUpdates) -> bool + Sync),
        telemetry: &'a Observability,
    ) -> impl Stream<Item = BatchCompletion> + 'a {
        self.run_prepared(
            batches.map(Ok),
            max_in_flight,
            order,
            business_rules,
            Some(telemetry),
        )
    }

    fn run_prepared<'a>(
        &'a self,
        batches: impl Stream<Item = Result<BatchInput, BatchCompletion>> + 'a,
        max_in_flight: NonZeroUsize,
        order: OutputOrder,
        business_rules: &'a (impl Fn(u32, &FieldUpdates) -> bool + Sync),
        telemetry: Option<&'a Observability>,
    ) -> impl Stream<Item = BatchCompletion> + 'a {
        let active = telemetry.map(|_| Arc::new(AtomicUsize::new(0)));
        let calls = batches.map(move |batch| {
            let slot = telemetry.zip(active.as_ref()).map(|(telemetry, active)| {
                let active = Arc::clone(active);
                let current = active.fetch_add(1, Ordering::Relaxed) + 1;
                BufferedSlot {
                    _telemetry: telemetry.queued(current == max_in_flight.get()),
                    active,
                }
            });
            async move {
                let completion = match batch {
                    Ok(batch) => {
                        let batch_id = batch.batch_id;
                        let result = self
                            .run_measured(telemetry, batch, order, business_rules)
                            .await;
                        BatchCompletion { batch_id, result }
                    }
                    Err(completion) => {
                        if let Some(telemetry) = telemetry {
                            telemetry.observe_gate(
                                self.operation,
                                1,
                                Duration::ZERO,
                                &completion.result,
                            );
                        }
                        completion
                    }
                };
                (completion, slot)
            }
        });
        buffer_calls(calls, max_in_flight, order).map(|(completion, _slot)| completion)
    }
}

struct BufferedSlot<'a> {
    _telemetry: crate::observability::QueueSlot<'a>,
    active: Arc<AtomicUsize>,
}

impl Drop for BufferedSlot<'_> {
    fn drop(&mut self) {
        self.active.fetch_sub(1, Ordering::Relaxed);
    }
}

pub(super) fn buffer_calls<F: Future>(
    calls: impl Stream<Item = F>,
    max_in_flight: NonZeroUsize,
    order: OutputOrder,
) -> impl Stream<Item = F::Output> {
    match order {
        OutputOrder::Input => calls.buffered(max_in_flight.get()).left_stream(),
        OutputOrder::Completion => calls.buffer_unordered(max_in_flight.get()).right_stream(),
    }
}
