use std::future::pending;
use std::num::NonZeroUsize;
use std::time::Instant;

use datamorph_ai_contract::{ErrorCode, Record};
use futures_util::stream::{Stream, StreamExt};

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

/// Emission order for batches and their correlated records.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum OutputOrder {
    /// Emit batches and records in the order received from the input.
    Input,
    /// Emit ready batches first and preserve the provider's order within each batch.
    Completion,
}

impl Gate<'_> {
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
