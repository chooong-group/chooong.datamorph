//! Payload-free telemetry for one host-approved provider binding.

use std::{
    collections::BTreeMap,
    fmt::Write,
    future::Future,
    sync::Mutex,
    time::{Duration, Instant},
};

use datamorph_ai_contract::{
    Capabilities, ErrorCode, Limits, Operation, Provider, ProviderFuture, Request, Usage,
};
use serde::Serialize;

use crate::{BatchResult, GateOutcome, TokenPrices};

const BOUNDS: [f64; 11] = [0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1., 2.5, 10., 30.];

/// Operator-assigned revisions. Keep an immutable revision for each model, prompt and schema.
#[derive(Clone, Serialize)]
pub struct Versions {
    model: String,
    prompt: String,
    schema: String,
}

impl Versions {
    pub fn new(model: String, prompt: String, schema: String) -> Result<Self, ErrorCode> {
        if [&model, &prompt, &schema].into_iter().any(|id| {
            id.is_empty()
                || id.len() > 64
                || !id
                    .bytes()
                    .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'.' | b'-' | b'_'))
        }) {
            return Err(ErrorCode::SecurityViolation);
        }
        Ok(Self {
            model,
            prompt,
            schema,
        })
    }
}

/// A terminal gate event. It can be written as a single JSON log line.
#[derive(Serialize)]
pub struct GateEvent<'a> {
    pub unix_seconds: u64,
    pub operation: Operation,
    pub versions: &'a Versions,
    pub records: usize,
    pub accepted: usize,
    pub error: Option<ErrorCode>,
    pub elapsed_ms: u128,
}

type Log = dyn Fn(&GateEvent<'_>) + Send + Sync;

/// One collector per registration. A host may expose its Prometheus snapshot
/// on an authenticated scrape endpoint or a private textfile collector.
pub struct Observability {
    versions: Versions,
    prices: Option<TokenPrices>,
    log: Option<Box<Log>>,
    state: Mutex<State>,
}

#[derive(Default)]
struct Histogram {
    buckets: [u64; BOUNDS.len() + 1],
    sum: f64,
}

impl Histogram {
    fn observe(&mut self, elapsed: Duration) {
        let seconds = elapsed.as_secs_f64();
        let bucket = BOUNDS.partition_point(|upper| *upper < seconds);
        self.buckets[bucket] = self.buckets[bucket].saturating_add(1);
        self.sum += seconds;
    }

    fn emit(&self, out: &mut String, name: &str) {
        let mut count = 0_u64;
        writeln!(out, "# TYPE {name} histogram").unwrap();
        for (index, bucket) in self.buckets.iter().enumerate() {
            count = count.saturating_add(*bucket);
            let le = BOUNDS
                .get(index)
                .map_or_else(|| "+Inf".into(), f64::to_string);
            writeln!(out, "{name}_bucket{{le=\"{le}\"}} {count}").unwrap();
        }
        writeln!(out, "{name}_count {count}\n{name}_sum {}", self.sum).unwrap();
    }
}

#[derive(Default)]
struct State {
    provider: Histogram,
    gate: Histogram,
    provider_errors: BTreeMap<String, u64>,
    gate_errors: BTreeMap<String, u64>,
    rejected: BTreeMap<String, u64>,
    accepted: u64,
    reference_correct: u64,
    reference_incorrect: u64,
    unclassified: u64,
    input_tokens: u64,
    output_tokens: u64,
    unknown_usage: u64,
    cost_pico: u128,
    cache_hit: u64,
    cache_miss: u64,
    retries: u64,
    queue_depth: u64,
    saturation: u64,
}

fn increment(value: &mut u64, count: u64) {
    *value = value.saturating_add(count);
}

impl Observability {
    pub fn new(versions: Versions, prices: Option<TokenPrices>) -> Result<Self, ErrorCode> {
        if prices.is_some_and(|price| !price.currency.iter().all(u8::is_ascii_uppercase)) {
            return Err(ErrorCode::SecurityViolation);
        }
        Ok(Self {
            versions,
            prices,
            log: None,
            state: Mutex::default(),
        })
    }

    /// The callback must be bounded and must not panic.
    pub fn with_log(mut self, log: impl Fn(&GateEvent<'_>) + Send + Sync + 'static) -> Self {
        self.log = Some(Box::new(log));
        self
    }

    fn update(&self, update: impl FnOnce(&mut State)) {
        if let Ok(mut state) = self.state.lock() {
            update(&mut state);
        }
    }

    pub(crate) fn observe_gate(
        &self,
        operation: Operation,
        records: usize,
        elapsed: Duration,
        result: &Result<BatchResult, ErrorCode>,
    ) {
        let mut accepted = 0;
        self.update(|state| {
            state.gate.observe(elapsed);
            match result {
                Ok(batch) => {
                    for outcome in &batch.outcomes {
                        match outcome {
                            GateOutcome::Accepted { .. } => accepted += 1,
                            GateOutcome::Rejected { error, .. } => {
                                increment(state.rejected.entry(error.to_string()).or_default(), 1);
                            }
                        }
                    }
                }
                Err(error) => {
                    increment(state.gate_errors.entry(error.to_string()).or_default(), 1);
                    increment(&mut state.unclassified, records as u64);
                }
            }
            increment(&mut state.accepted, accepted as u64);
        });
        if let Some(log) = &self.log
            && let Ok(timestamp) = std::time::UNIX_EPOCH.elapsed()
        {
            log(&GateEvent {
                unix_seconds: timestamp.as_secs(),
                operation,
                versions: &self.versions,
                records,
                accepted,
                error: result.as_ref().err().copied(),
                elapsed_ms: elapsed.as_millis(),
            });
        }
    }

    /// Record the host's independent verdict for one evaluated result.
    /// Call only for labeled reference cases. Unlabeled production rows don't enter this denominator.
    pub fn record_reference_verdict(&self, correct: bool) {
        self.update(|state| {
            increment(
                if correct {
                    &mut state.reference_correct
                } else {
                    &mut state.reference_incorrect
                },
                1,
            )
        });
    }

    pub(crate) fn cache_lookup(&self, hit: bool) {
        self.update(|state| {
            increment(
                if hit {
                    &mut state.cache_hit
                } else {
                    &mut state.cache_miss
                },
                1,
            )
        });
    }

    pub(crate) fn retry(&self) {
        self.update(|state| increment(&mut state.retries, 1));
    }

    pub(crate) fn queued(&self, saturated: bool) -> QueueSlot<'_> {
        self.update(|state| {
            increment(&mut state.queue_depth, 1);
            increment(&mut state.saturation, u64::from(saturated));
        });
        QueueSlot(self)
    }

    /// Render Prometheus text 0.0.4. No payloads, identifiers or version labels.
    pub fn prometheus(&self) -> Result<String, ErrorCode> {
        let state = self
            .state
            .lock()
            .map_err(|_| ErrorCode::ProviderUnavailable)?;
        let mut out = String::new();
        state
            .provider
            .emit(&mut out, "datamorph_ai_provider_duration_seconds");
        state
            .gate
            .emit(&mut out, "datamorph_ai_gate_duration_seconds");
        for (name, value) in [
            ("accepted_records", state.accepted),
            ("reference_correct", state.reference_correct),
            ("reference_incorrect", state.reference_incorrect),
            ("unclassified_records", state.unclassified),
            ("input_tokens", state.input_tokens),
            ("output_tokens", state.output_tokens),
            ("usage_unknown", state.unknown_usage),
            ("cache_hits", state.cache_hit),
            ("cache_misses", state.cache_miss),
            ("retries", state.retries),
            ("queue_saturations", state.saturation),
        ] {
            writeln!(
                out,
                "# TYPE datamorph_ai_{name}_total counter\ndatamorph_ai_{name}_total {value}"
            )
            .unwrap();
        }
        for (name, counters) in [
            ("provider_errors", &state.provider_errors),
            ("gate_errors", &state.gate_errors),
            ("rejected_records", &state.rejected),
        ] {
            writeln!(out, "# TYPE datamorph_ai_{name}_total counter").unwrap();
            for (code, count) in counters {
                writeln!(out, "datamorph_ai_{name}_total{{code=\"{code}\"}} {count}").unwrap();
            }
        }
        writeln!(
            out,
            "# TYPE datamorph_ai_queue_depth gauge\ndatamorph_ai_queue_depth {}",
            state.queue_depth
        )
        .unwrap();
        if let Some(prices) = self.prices {
            let currency = std::str::from_utf8(&prices.currency).expect("validated currency");
            writeln!(out, "# TYPE datamorph_ai_observed_cost_pico_total counter\ndatamorph_ai_observed_cost_pico_total{{currency=\"{currency}\"}} {}", state.cost_pico).unwrap();
        }
        Ok(out)
    }

    fn attempt(&self, started: Instant, usage: Option<Usage>, error: Option<ErrorCode>) {
        self.update(|state| {
            state.provider.observe(started.elapsed());
            if let Some(error) = error {
                increment(
                    state.provider_errors.entry(error.to_string()).or_default(),
                    1,
                );
            }
            if let Some(usage) = usage {
                increment(&mut state.input_tokens, u64::from(usage.input_tokens));
                increment(&mut state.output_tokens, u64::from(usage.output_tokens));
                if let Some(price) = self.prices {
                    state.cost_pico = state
                        .cost_pico
                        .saturating_add(price.charge(usage).cost_pico);
                }
            } else {
                increment(&mut state.unknown_usage, 1);
            }
        });
    }

    pub(crate) async fn traced<T>(
        &self,
        name: &'static str,
        operation: Operation,
        future: impl Future<Output = Result<T, ErrorCode>>,
    ) -> Result<T, ErrorCode> {
        #[cfg(feature = "otel")]
        {
            use opentelemetry::{
                Context, KeyValue, global,
                trace::{FutureExt, Status, TraceContextExt, Tracer},
            };
            let context = Context::current_with_span(global::tracer("datamorph.ai").start(name));
            let span = context.span();
            span.set_attribute(KeyValue::new(
                "datamorph.operation",
                serde_json::to_string(&operation)
                    .expect("operation")
                    .trim_matches('"')
                    .to_owned(),
            ));
            for (key, value) in [
                ("datamorph.model_revision", &self.versions.model),
                ("datamorph.prompt_revision", &self.versions.prompt),
                ("datamorph.schema_revision", &self.versions.schema),
            ] {
                span.set_attribute(KeyValue::new(key, value.clone()));
            }
            let result = future.with_context(context.clone()).await;
            if let Err(code) = &result {
                span.set_status(Status::error(code.to_string()));
            }
            span.end();
            result
        }
        #[cfg(not(feature = "otel"))]
        {
            let _ = (name, operation);
            future.await
        }
    }
}

pub(crate) struct GateCall<'a> {
    telemetry: &'a Observability,
    operation: Operation,
    records: usize,
    started: Instant,
    completed: bool,
}

impl<'a> GateCall<'a> {
    pub(crate) fn new(telemetry: &'a Observability, operation: Operation, records: usize) -> Self {
        Self {
            telemetry,
            operation,
            records,
            started: Instant::now(),
            completed: false,
        }
    }

    pub(crate) fn finish(mut self, result: &Result<BatchResult, ErrorCode>) {
        self.completed = true;
        self.telemetry
            .observe_gate(self.operation, self.records, self.started.elapsed(), result);
    }
}

impl Drop for GateCall<'_> {
    fn drop(&mut self) {
        if !self.completed {
            self.telemetry.observe_gate(
                self.operation,
                self.records,
                self.started.elapsed(),
                &Err(ErrorCode::Cancelled),
            );
        }
    }
}

pub(crate) struct QueueSlot<'a>(&'a Observability);

impl Drop for QueueSlot<'_> {
    fn drop(&mut self) {
        self.0.update(|state| state.queue_depth -= 1);
    }
}

struct Attempt<'a> {
    telemetry: &'a Observability,
    started: Instant,
    completed: bool,
}

impl Drop for Attempt<'_> {
    fn drop(&mut self) {
        if !self.completed {
            self.telemetry
                .attempt(self.started, None, Some(ErrorCode::Cancelled));
        }
    }
}

/// Wrap a single downstream attempt inside retry and cache wrappers.
pub struct ObservedProvider<P> {
    upstream: P,
    telemetry: std::sync::Arc<Observability>,
}

impl<P> ObservedProvider<P> {
    pub fn new(upstream: P, telemetry: std::sync::Arc<Observability>) -> Self {
        Self {
            upstream,
            telemetry,
        }
    }
}

impl<P: Provider> Provider for ObservedProvider<P> {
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
            let mut attempt = Attempt {
                telemetry: &self.telemetry,
                started: Instant::now(),
                completed: false,
            };
            let result = self
                .telemetry
                .traced("datamorph.ai.provider", request.operation, async {
                    let response = self.upstream.invoke(request, limits, deadline).await?;
                    response.validate_for(request, limits)?;
                    Ok(response)
                })
                .await;
            let usage = result.as_ref().ok().and_then(|response| response.usage);
            self.telemetry
                .attempt(attempt.started, usage, result.as_ref().err().copied());
            attempt.completed = true;
            result
        })
    }
}
