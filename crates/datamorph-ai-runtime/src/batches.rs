use std::future::{Future, pending, poll_fn};
use std::num::{NonZeroU32, NonZeroUsize};
use std::pin::Pin;
use std::task::Poll;
use std::time::{Duration, Instant};

use datamorph_ai_contract::{ErrorCode, ProtocolVersion, Record};
use futures_timer::Delay;
use futures_util::stream::{self, Stream, StreamExt};

use crate::{BatchResult, FieldUpdates, Gate};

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
        let batches = stream::unfold(Box::pin(records.fuse()), move |mut input| async move {
            let first = input.next().await?;
            let batch_id = first.id;
            let flush_at = Instant::now() + max_wait;
            let mut records = vec![first];
            let mut timer = None;
            while records.len() < max_records {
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
                records.push(record);
            }
            let batch = BatchInput {
                batch_id,
                records,
                deadline: Instant::now() + timeout,
            };
            Some((batch, input))
        });
        Ok(self.run_batches(
            batches,
            settings.max_in_flight,
            settings.order,
            business_rules,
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
        let calls = batches.map(move |batch| async move {
            let batch_id = batch.batch_id;
            let result = self
                .run_with_order(batch, order, pending(), business_rules)
                .await;
            BatchCompletion { batch_id, result }
        });
        match order {
            OutputOrder::Input => calls.buffered(max_in_flight.get()).left_stream(),
            OutputOrder::Completion => calls.buffer_unordered(max_in_flight.get()).right_stream(),
        }
    }
}
