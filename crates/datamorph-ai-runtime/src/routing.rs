use std::num::{NonZeroU32, NonZeroUsize};
use std::time::{Duration, Instant};

use datamorph_ai_contract::{ErrorCode, Record};
use futures_util::stream::{Stream, StreamExt};

use crate::batches::buffer_calls;
use crate::{BatchResult, FieldUpdates, Gate, OutputOrder};

pub enum Route<'a> {
    Skip,
    Invoke(&'a Gate<'a>),
}

pub enum RouteOutcome {
    Skipped,
    Invoked(BatchResult),
}

pub struct RouteCompletion {
    pub record_id: u32,
    pub result: Result<RouteOutcome, ErrorCode>,
}

pub struct RoutingSettings {
    pub timeout_ms: NonZeroU32,
    pub max_in_flight: NonZeroUsize,
    pub order: OutputOrder,
}

/// Run a trusted host's routing decision once per record.
/// Record IDs must be unique within the stream.
pub fn route_records<'a>(
    records: impl Stream<Item = Record> + 'a,
    settings: RoutingSettings,
    select: &'a impl Fn(&Record) -> Result<Route<'a>, ErrorCode>,
    business_rules: &'a (impl Fn(&Gate<'a>, u32, &FieldUpdates) -> bool + Sync),
) -> impl Stream<Item = RouteCompletion> + 'a {
    let timeout = Duration::from_millis(u64::from(settings.timeout_ms.get()));
    let calls = records.map(move |record| async move {
        let record_id = record.id;
        let deadline = Instant::now() + timeout;
        let result = match select(&record) {
            Ok(Route::Skip) => Ok(RouteOutcome::Skipped),
            Ok(Route::Invoke(gate)) => gate
                .run(record_id, vec![record], deadline, |id, updates| {
                    business_rules(gate, id, updates)
                })
                .await
                .map(RouteOutcome::Invoked),
            Err(error) => Err(error),
        };
        RouteCompletion { record_id, result }
    });
    buffer_calls(calls, settings.max_in_flight, settings.order)
}
