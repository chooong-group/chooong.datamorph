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
    BatchSettings, CachePolicy, CachedProvider, Gate, GateOutcome, Observability, ObservedProvider,
    OutputOrder, RateLimitPolicy, RateLimitedProvider, RetryPolicy, RetryProvider, Route,
    RouteOutcome, RoutingSettings, Versions, route_records,
};
use futures_util::{StreamExt, stream};
use serde_json::value::RawValue;

const REJECT_EVERY: u32 = 100;
const REQUEST_QUOTA: u32 = 100;

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Scenario {
    Echo,
    Skip,
    CacheHit,
    CacheMiss,
    Outage,
    RateLimit,
    RetryStorm,
}

impl Scenario {
    fn value_id(self, id: u32, batch: NonZeroU32) -> u32 {
        if self == Self::CacheHit {
            (id - 1) % batch.get() + 1
        } else {
            id
        }
    }

    fn batch_error(self) -> Option<ErrorCode> {
        match self {
            Self::Outage => Some(ErrorCode::ProviderUnavailable),
            Self::RateLimit => Some(ErrorCode::RateLimit),
            Self::RetryStorm => Some(ErrorCode::RetryExhausted),
            _ => None,
        }
    }
}

struct EchoProvider {
    capabilities: Capabilities,
    failure: Option<ErrorCode>,
}

impl Provider for EchoProvider {
    fn capabilities(&self) -> &Capabilities {
        &self.capabilities
    }

    fn invoke<'a>(
        &'a self,
        request: &'a Request,
        _limits: Limits,
        _deadline: Instant,
    ) -> ProviderFuture<'a> {
        Box::pin(async move {
            tokio::task::yield_now().await;
            if let Some(error) = self.failure {
                return Err(error);
            }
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
    let [records, batch, parallelism, rate, scenario @ ..] = args.as_slice() else {
        return Err(
            "usage: gate_load RECORDS BATCH_SIZE IN_FLIGHT ROWS_PER_SECOND_OR_0 [SCENARIO]".into(),
        );
    };
    let scenario = match scenario {
        [] => Scenario::Echo,
        [name] => match name.as_str() {
            "echo" => Scenario::Echo,
            "skip" => Scenario::Skip,
            "cache-hit" => Scenario::CacheHit,
            "cache-miss" => Scenario::CacheMiss,
            "outage" => Scenario::Outage,
            "rate-limit" => Scenario::RateLimit,
            "retry-storm" => Scenario::RetryStorm,
            _ => return Err(format!("unknown benchmark scenario: {name}").into()),
        },
        _ => return Err("expected at most one scenario".into()),
    };
    let records: NonZeroU32 = records.parse()?;
    let batch: NonZeroU32 = batch.parse()?;
    let parallelism: NonZeroUsize = parallelism.parse()?;
    let rate: u32 = rate.parse()?;
    if batch.get() > 256 || parallelism.get() > 64 {
        return Err("batch size must be at most 256 and in-flight limit at most 64".into());
    }
    if scenario.batch_error().is_some() && batch.get() != 1 {
        return Err(
            "scenarios with batch failures need batch size 1 to account for every row".into(),
        );
    }
    if scenario == Scenario::RateLimit && rate != 0 {
        return Err("rate-limit requires an unpaced input burst".into());
    }
    if scenario == Scenario::Skip && (batch != NonZeroU32::MIN || rate != 0) {
        return Err("skip routes individual rows and requires batch size 1 and rate 0".into());
    }
    tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()?
        .block_on(run(records.get(), batch, parallelism, rate, scenario))
}

async fn benchmark_skip(records: u32, parallelism: NonZeroUsize) -> Result<(), Box<dyn Error>> {
    let started = Instant::now();
    let input = stream::iter((1..=records).map(|id| Record {
        id,
        input: fixture_input(id),
    }));
    let mut output = pin!(route_records(
        input,
        RoutingSettings {
            timeout_ms: NonZeroU32::new(10_000).unwrap(),
            max_in_flight: parallelism,
            order: OutputOrder::Input,
        },
        &|_| Ok(Route::Skip),
        &|_, _, _| true,
    ));
    for expected in 1..=records {
        let completion = output.next().await.ok_or("missing skipped row")?;
        if completion.record_id != expected || !matches!(completion.result?, RouteOutcome::Skipped)
        {
            return Err("unexpected routing result".into());
        }
    }
    if output.next().await.is_some() {
        return Err("unexpected additional routing result".into());
    }
    let elapsed = started.elapsed().as_secs_f64();
    println!(
        "records={records} skipped={records} scenario=Skip max_in_flight={parallelism} seconds={elapsed:.3} rows_per_second={:.1}",
        f64::from(records) / elapsed,
    );
    Ok(())
}

fn fixture_input(value_id: u32) -> Box<RawValue> {
    RawValue::from_string(format!(r#"{{"value":{value_id}.1234567890123456789}}"#))
        .expect("record ID forms a valid decimal")
}

async fn run(
    records: u32,
    batch: NonZeroU32,
    parallelism: NonZeroUsize,
    rate: u32,
    scenario: Scenario,
) -> Result<(), Box<dyn Error>> {
    if scenario == Scenario::Skip {
        return benchmark_skip(records, parallelism).await;
    }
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
    let provider = EchoProvider {
        capabilities: Capabilities {
            version: ProtocolVersion::V1,
            operations: [operation].into(),
            max_records: batch,
        },
        failure: match scenario {
            Scenario::Outage => Some(ErrorCode::ProviderUnavailable),
            Scenario::RetryStorm => Some(ErrorCode::RateLimit),
            _ => None,
        },
    };
    let upstream = ObservedProvider::new(provider, Arc::clone(&telemetry));
    let provider: Box<dyn Provider> = match scenario {
        Scenario::CacheHit | Scenario::CacheMiss => Box::new(
            CachedProvider::new(
                upstream,
                CachePolicy {
                    ttl_ms: NonZeroU32::new(60_000).unwrap(),
                    max_entries: NonZeroU32::new(16).unwrap(),
                    max_bytes: limits.max_response_bytes,
                },
            )
            .with_observability(Arc::clone(&telemetry)),
        ),
        Scenario::RateLimit => Box::new(RateLimitedProvider::new(
            upstream,
            RateLimitPolicy {
                max_requests: NonZeroU32::new(REQUEST_QUOTA).unwrap(),
                window_ms: NonZeroU32::new(60_000).unwrap(),
            },
        )),
        Scenario::RetryStorm => Box::new(
            RetryProvider::new(
                upstream,
                RetryPolicy {
                    max_attempts: NonZeroU32::new(3).unwrap(),
                    initial_backoff_ms: NonZeroU32::MIN,
                    max_backoff_ms: NonZeroU32::MIN,
                },
            )
            .with_observability(Arc::clone(&telemetry)),
        ),
        _ => Box::new(upstream),
    };
    let mut registry = Registry::default();
    let provider_id = "load-fixture";
    registry
        .register(provider_id.into(), provider)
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
            let value_id = scenario.value_id(id, batch);
            let input = fixture_input(value_id);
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
    let mut batch_failures = 0;
    let mut batches = 0;
    while let Some(completion) = output.next().await {
        if seen == records || completion.batch_id != seen + 1 {
            return Err(format!("invalid batch at record {}", seen + 1).into());
        }
        batches += 1;
        let result = match completion.result {
            Ok(result) if !result.outcomes.is_empty() => result,
            Ok(_) => return Err("unexpected empty batch".into()),
            Err(error) if scenario.batch_error() == Some(error) => {
                seen += 1;
                batch_failures += 1;
                continue;
            }
            Err(error) => return Err(error.into()),
        };
        for outcome in result.outcomes {
            if seen == records {
                return Err("unexpected additional output".into());
            }
            seen += 1;
            let expected = format!("{}.1234567890123456789", scenario.value_id(seen, batch));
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
    let elapsed = started.elapsed();
    let expected_failures = match scenario {
        Scenario::Outage | Scenario::RetryStorm => records,
        Scenario::RateLimit if elapsed < Duration::from_secs(60) => {
            records.saturating_sub(REQUEST_QUOTA)
        }
        Scenario::RateLimit => return Err("rate-limit burst exceeded a quota window".into()),
        _ => 0,
    };
    if batch_failures != expected_failures {
        return Err(format!(
            "expected {expected_failures} batch failures, received {batch_failures}"
        )
        .into());
    }
    let elapsed = elapsed.as_secs_f64();
    println!(
        "records={seen} accepted={accepted} rejected={} batch_failures={batch_failures} scenario={scenario:?} batches={batches} batch_size={batch} max_in_flight={parallelism} target_rows_per_second={rate} max_input_lag_ms={:.3} seconds={elapsed:.3} rows_per_second={:.1}",
        seen - accepted - batch_failures,
        max_input_lag.get().as_secs_f64() * 1_000.0,
        f64::from(seen) / elapsed,
    );
    print!("{}", telemetry.prometheus()?);
    Ok(())
}
