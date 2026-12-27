use std::cell::Cell;
use std::error::Error;
use std::num::{NonZeroU32, NonZeroUsize};
use std::pin::pin;
use std::sync::Arc;
use std::time::{Duration, Instant};

use datamorph_ai_contract::{
    Capabilities, ErrorCode, Limits, Operation, Outcome, OutputSchema, ProtocolVersion, Provider,
    ProviderFuture, Record, Registry, Request, Response,
};
use datamorph_ai_runtime::{
    BatchSettings, Gate, GateOutcome, Observability, ObservedProvider, OutputOrder, Versions,
};
use futures_util::{StreamExt, stream};
use serde_json::value::RawValue;

const REJECT_EVERY: u32 = 100;

struct EchoProvider(Capabilities);

impl Provider for EchoProvider {
    fn capabilities(&self) -> &Capabilities {
        &self.0
    }

    fn invoke<'a>(
        &'a self,
        request: &'a Request,
        _limits: Limits,
        _deadline: Instant,
    ) -> ProviderFuture<'a> {
        Box::pin(async move {
            tokio::task::yield_now().await;
            // Return reversed wire order so only correlation by ID preserves the input order.
            Ok(Response {
                version: request.version,
                batch_id: request.batch_id,
                outcomes: request
                    .records
                    .iter()
                    .rev()
                    .map(|record| Outcome::Success {
                        id: record.id,
                        output: record.input.clone(),
                    })
                    .collect(),
                usage: None,
            })
        })
    }
}

fn main() -> Result<(), Box<dyn Error>> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    let [records, batch, parallelism, rate] = args.as_slice() else {
        return Err("usage: gate_load RECORDS BATCH_SIZE IN_FLIGHT ROWS_PER_SECOND_OR_0".into());
    };
    let records: NonZeroU32 = records.parse()?;
    let batch: NonZeroU32 = batch.parse()?;
    let parallelism: NonZeroUsize = parallelism.parse()?;
    let rate: u32 = rate.parse()?;
    if batch.get() > 256 || parallelism.get() > 64 {
        return Err("batch size must be at most 256 and in-flight limit at most 64".into());
    }
    tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()?
        .block_on(run(records.get(), batch, parallelism, rate))
}

async fn run(
    records: u32,
    batch: NonZeroU32,
    parallelism: NonZeroUsize,
    rate: u32,
) -> Result<(), Box<dyn Error>> {
    let operation = Operation::Extract;
    let limits = Limits {
        max_records: batch,
        max_request_bytes: NonZeroU32::new(1_048_576).unwrap(),
        max_response_bytes: NonZeroU32::new(1_048_576).unwrap(),
    };
    let schema = OutputSchema::compile(
        RawValue::from_string(
            r#"{"type":"object","properties":{"value":{"type":"number"}},"required":["value"],"additionalProperties":false}"#.into(),
        )?,
        limits.max_request_bytes,
    )?;
    let telemetry = Arc::new(Observability::new(
        Versions::new("echo-v1".into(), "fixture-v1".into(), "number-v1".into())?,
        None,
    )?);
    let provider = EchoProvider(Capabilities {
        version: ProtocolVersion::V1,
        operations: [operation].into(),
        max_records: batch,
    });
    let mut registry = Registry::default();
    let provider_id = "load-fixture";
    registry
        .register(
            provider_id.into(),
            Box::new(ObservedProvider::new(provider, Arc::clone(&telemetry))),
        )
        .map_err(|error| format!("cannot register fixture provider: {error:?}"))?;
    let gate = Gate {
        registry: &registry,
        provider_id,
        operation,
        output_schema: &schema,
        write_fields: &["value".into()].into(),
        limits,
    };
    let started = Instant::now();
    let max_input_lag = Cell::new(Duration::ZERO);
    let input = stream::iter(1..=records).then(|id| {
        let max_input_lag = &max_input_lag;
        async move {
            if rate > 0 {
                let arrival = Duration::from_nanos(u64::from(id) * 1_000_000_000 / u64::from(rate));
                let scheduled = started + arrival;
                tokio::time::sleep_until(scheduled.into()).await;
                max_input_lag.set(max_input_lag.get().max(scheduled.elapsed()));
            }
            let input = RawValue::from_string(format!(r#"{{"value":{id}.1234567890123456789}}"#))
                .expect("record ID forms a valid decimal");
            Record { id, input }
        }
    });
    let settings = BatchSettings {
        max_records: batch,
        max_wait_ms: 20,
        timeout_ms: NonZeroU32::new(10_000).unwrap(),
        max_in_flight: parallelism,
        order: OutputOrder::Input,
    };
    let mut output = pin!(gate.run_records_observed(
        input,
        settings,
        &|id, _| id % REJECT_EVERY != 0,
        &telemetry,
    )?);
    let mut seen = 0;
    let mut accepted = 0;
    let mut batches = 0;
    while let Some(completion) = output.next().await {
        let result = completion.result?;
        if result.batch_id != seen + 1 || result.outcomes.is_empty() {
            return Err(format!("invalid batch at record {}", seen + 1).into());
        }
        batches += 1;
        for outcome in result.outcomes {
            if seen == records {
                return Err("unexpected additional output".into());
            }
            seen += 1;
            let expected = format!("{seen}.1234567890123456789");
            match outcome {
                GateOutcome::Accepted { id, updates }
                    if id == seen
                        && seen % REJECT_EVERY != 0
                        && updates.len() == 1
                        && updates
                            .get("value")
                            .is_some_and(|value| value.get() == expected) =>
                {
                    accepted += 1;
                }
                GateOutcome::Rejected {
                    id,
                    error: ErrorCode::BusinessRuleViolation,
                } if id == seen && seen % REJECT_EVERY == 0 => {}
                _ => return Err(format!("unexpected result for record {seen}").into()),
            }
        }
    }
    if seen != records {
        return Err(format!("expected {records} records, received {seen}").into());
    }
    let elapsed = started.elapsed().as_secs_f64();
    println!(
        "records={seen} accepted={accepted} rejected={} batches={batches} batch_size={batch} max_in_flight={parallelism} target_rows_per_second={rate} max_input_lag_ms={:.3} seconds={elapsed:.3} rows_per_second={:.1}",
        seen - accepted,
        max_input_lag.get().as_secs_f64() * 1_000.0,
        f64::from(seen) / elapsed,
    );
    print!("{}", telemetry.prometheus()?);
    Ok(())
}
