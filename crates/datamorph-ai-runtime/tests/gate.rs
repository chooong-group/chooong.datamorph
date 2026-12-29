use std::cell::{Cell, RefCell};
use std::collections::{BTreeSet, VecDeque};
use std::future::{Future, pending, poll_fn};
use std::num::{NonZeroU32, NonZeroUsize};
use std::pin::pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::task::{Context, Poll, Wake, Waker};
use std::time::{Duration, Instant};

use datamorph_ai_contract::{
    Capabilities, ErrorCode, Limits, MockProvider, Operation, Outcome, OutputSchema,
    ProtocolVersion, Provider, ProviderFuture, Record, RecordedExchange, RecordingProvider,
    Registry, ReplayProvider, Request, Usage,
};
use datamorph_ai_runtime::decode_response_stream;
use datamorph_ai_runtime::operations::OperationProfile;
use datamorph_ai_runtime::{
    BatchCompletion, BatchInput, BatchSettings, BudgetAllowance, BudgetedProvider, CachePolicy,
    CachedProvider, CircuitBreakerPolicy, CircuitBreakerProvider, DeduplicatingProvider,
    FieldDisclosureProvider, Gate, GateOutcome, IssueDestination, IssueOutputs, OutputOrder,
    ProviderBudget, RateLimitPolicy, RateLimitedProvider, RetryPolicy, RetryProvider, Route,
    RouteOutcome, RoutingSettings, TokenPrices, route_records,
};
use futures_util::stream::{self, Stream, StreamExt};
use futures_util::task::AtomicWaker;
use serde_json::value::RawValue;

const EXACT: &str = "99999999999999999999999999999.123456789";

fn raw(text: &str) -> Box<RawValue> {
    RawValue::from_string(text.to_owned()).unwrap()
}

fn limit(maximum: u32) -> NonZeroU32 {
    NonZeroU32::new(maximum).unwrap()
}

fn limits() -> Limits {
    Limits {
        max_records: limit(2),
        max_request_bytes: limit(4096),
        max_response_bytes: limit(4096),
    }
}

fn schema() -> OutputSchema {
    OutputSchema::compile(
        raw(&format!(
            r#"{{"type":"object","properties":{{"total":{{"type":"number","minimum":{EXACT}}}}},
            "required":["total"]}}"#
        )),
        limits().max_request_bytes,
    )
    .unwrap()
}

fn records() -> Vec<Record> {
    [20, 10]
        .into_iter()
        .map(|id| Record {
            id,
            input: raw("{}"),
        })
        .collect()
}

fn mock(output: &str) -> MockProvider {
    MockProvider::new(
        Capabilities {
            version: ProtocolVersion::V1,
            operations: [Operation::Extract].into(),
            max_records: limits().max_records,
        },
        raw(output),
    )
    .unwrap()
}

fn run_ready<T>(future: impl Future<Output = T>) -> T {
    let mut context = Context::from_waker(Waker::noop());
    match pin!(future).poll(&mut context) {
        Poll::Ready(value) => value,
        Poll::Pending => panic!("the offline provider should complete without waiting"),
    }
}

#[test]
fn standard_profiles_bind_approved_identifiers_and_host_rules_at_the_public_gate() {
    let limits = limits();
    let target = "decision";
    for (profile, expected_operation, payload, expected_error) in [
        (
            OperationProfile::Classify {
                labels: vec!["lighting".into()],
            },
            Operation::Classify,
            r#"{"decision":"unapproved"}"#,
            Some(ErrorCode::SchemaViolation),
        ),
        (
            OperationProfile::Map {
                source_fields: vec!["number".into()],
                target_fields: vec!["identifier".into()],
            },
            Operation::Map,
            r#"{"decision":{"identifier":"private.note"}}"#,
            Some(ErrorCode::SchemaViolation),
        ),
        (
            OperationProfile::Match {
                candidate_ids: vec!["SKU-17".into()],
            },
            Operation::Match,
            r#"{"decision":"SKU-18"}"#,
            Some(ErrorCode::SchemaViolation),
        ),
        (
            OperationProfile::Route {
                routes: vec!["review".into()],
            },
            Operation::Route,
            r#"{"decision":null}"#,
            None,
        ),
    ] {
        let compiled = profile
            .compile(target.into(), limits.max_request_bytes)
            .unwrap();
        assert!(compiled.operation() == expected_operation);
        let provider = MockProvider::new(
            Capabilities {
                version: ProtocolVersion::V1,
                operations: [expected_operation].into(),
                max_records: limits.max_records,
            },
            raw(payload),
        )
        .unwrap();
        let mut registry = Registry::default();
        registry
            .register("fixture".into(), Box::new(provider))
            .unwrap();
        let gate = compiled.gate(&registry, "fixture", limits);
        let deadline = Instant::now() + Duration::from_secs(5);
        let outcome = run_ready(gate.run(84, records(), deadline, |id, _| id != 10)).unwrap();
        assert_eq!(outcome.batch_id, 84);
        assert_eq!(outcome.usage.unwrap().input_tokens, 0);
        match (outcome.outcomes.as_slice(), expected_error) {
            (
                [
                    GateOutcome::Rejected { id: 20, error },
                    GateOutcome::Rejected {
                        id: 10,
                        error: second,
                    },
                ],
                Some(expected),
            ) => {
                assert_eq!((*error, *second), (expected, expected));
            }
            (
                [
                    GateOutcome::Accepted { id: 20, updates },
                    GateOutcome::Rejected {
                        id: 10,
                        error: ErrorCode::BusinessRuleViolation,
                    },
                ],
                None,
            ) => {
                assert_eq!(updates[target].get(), "null");
            }
            _ => panic!("unexpected standard operation outcome"),
        }
    }

    let normalize = OperationProfile::Normalize {
        rules: "Use uppercase country codes.".into(),
        output_schema: raw(r#"{"type":"object","properties":{"decision":{"type":"string"}},"required":["decision"],"additionalProperties":false}"#),
    }.compile(target.into(), limits.max_request_bytes).unwrap();
    assert!(
        normalize
            .instructions()
            .contains("Use uppercase country codes.")
    );

    let duplicate = OperationProfile::Route {
        routes: vec!["review".into(), "review".into()],
    };
    assert!(matches!(
        duplicate.compile(target.into(), limits.max_request_bytes),
        Err(ErrorCode::SchemaViolation)
    ));
    let missing_required = OperationProfile::Custom {
        instructions: "Emit a result.".into(),
        output_schema: raw(
            r#"{"type":"object","properties":{"decision":{"type":"string"}},"additionalProperties":false}"#,
        ),
    };
    assert!(matches!(
        missing_required.compile(target.into(), limits.max_request_bytes),
        Err(ErrorCode::SchemaViolation)
    ));
}

#[derive(Default)]
struct BatchCalls {
    started: Vec<u32>,
    first_released: bool,
    first_waker: Option<Waker>,
    first_dropped: bool,
}

struct ControlledProvider {
    fixture: MockProvider,
    calls: Arc<Mutex<BatchCalls>>,
}

impl Provider for ControlledProvider {
    fn capabilities(&self) -> &Capabilities {
        self.fixture.capabilities()
    }

    fn invoke<'a>(
        &'a self,
        request: &'a Request,
        limits: Limits,
        deadline: Instant,
    ) -> ProviderFuture<'a> {
        struct FirstCall<'a>(&'a Mutex<BatchCalls>);

        impl Drop for FirstCall<'_> {
            fn drop(&mut self) {
                let mut calls = self.0.lock().unwrap();
                calls.first_dropped = true;
                calls.first_waker = None;
            }
        }

        Box::pin(async move {
            self.calls.lock().unwrap().started.push(request.batch_id);
            if request.batch_id == 10 {
                let _guard = FirstCall(&self.calls);
                poll_fn(|context| {
                    let mut calls = self.calls.lock().unwrap();
                    if calls.first_released {
                        Poll::Ready(())
                    } else {
                        calls.first_waker = Some(context.waker().clone());
                        Poll::Pending
                    }
                })
                .await;
            }
            let mut response = self.fixture.invoke(request, limits, deadline).await?;
            response.outcomes.reverse();
            response.usage = Some(Usage {
                input_tokens: 3,
                output_tokens: 2,
            });
            Ok(response)
        })
    }
}

fn controlled_registry(calls: Arc<Mutex<BatchCalls>>) -> Registry {
    let provider = ControlledProvider {
        fixture: mock(&format!(r#"{{"total":{EXACT}}}"#)),
        calls,
    };
    let mut registry = Registry::default();
    registry
        .register("controlled".to_owned(), Box::new(provider))
        .unwrap();
    registry
}

fn assert_completed(completion: &BatchCompletion, order: OutputOrder) {
    if completion.batch_id == 30 {
        assert_eq!(completion.result.as_ref().err(), Some(&ErrorCode::Timeout));
        return;
    }
    let result = completion.result.as_ref().unwrap();
    assert_eq!(result.batch_id, completion.batch_id);
    let record_ids: Vec<_> = result.outcomes.iter().map(GateOutcome::id).collect();
    let expected = match order {
        OutputOrder::Input => [20, 10],
        OutputOrder::Completion => [10, 20],
    };
    assert_eq!(record_ids, expected);
    assert!(result.outcomes.iter().all(|outcome| matches!(
        outcome,
        GateOutcome::Accepted { id: 20, .. }
            | GateOutcome::Rejected {
                id: 10,
                error: ErrorCode::BusinessRuleViolation
            }
    )));
}

#[test]
fn streams_bound_batch_admission_and_emit_results_in_the_selected_order() {
    for order in [OutputOrder::Input, OutputOrder::Completion] {
        let calls = Arc::new(Mutex::new(BatchCalls::default()));
        let gate = Gate {
            registry: &controlled_registry(calls.clone()),
            provider_id: "controlled",
            operation: Operation::Extract,
            output_schema: &schema(),
            write_fields: &["total".to_owned()].into(),
            limits: limits(),
        };
        let now = Instant::now();
        let pulled = Cell::new(0);
        let input = stream::iter([10, 20, 30, 40]).map(|batch_id| {
            pulled.set(pulled.get() + 1);
            BatchInput {
                batch_id,
                records: records(),
                deadline: if batch_id == 30 {
                    now
                } else {
                    now + Duration::from_secs(5)
                },
            }
        });
        let mut output =
            pin!(
                gate.run_batches(input, NonZeroUsize::new(2).unwrap(), order, &|id, _| id
                    == 20)
            );
        let mut context = Context::from_waker(Waker::noop());
        let mut batch_ids = Vec::new();
        let first = output.as_mut().poll_next(&mut context);
        match order {
            OutputOrder::Input => {
                assert!(first.is_pending());
                assert!(output.as_mut().poll_next(&mut context).is_pending());
            }
            OutputOrder::Completion => {
                let Poll::Ready(Some(completion)) = first else {
                    panic!("the second batch must complete ahead of the blocked first batch");
                };
                assert_eq!(completion.batch_id, 20);
                assert_completed(&completion, order);
                batch_ids.push(completion.batch_id);
            }
        }
        assert_eq!(pulled.get(), 2);
        let waker = {
            let mut state = calls.lock().unwrap();
            assert_eq!(state.started, [10, 20]);
            assert!(!state.first_dropped);
            state.first_released = true;
            state.first_waker.take().unwrap()
        };
        waker.wake();
        while let Some(completion) = run_ready(output.next()) {
            assert_completed(&completion, order);
            batch_ids.push(completion.batch_id);
        }
        if order == OutputOrder::Completion {
            batch_ids.sort_unstable();
        }
        assert_eq!(batch_ids, [10, 20, 30, 40]);
        assert!(calls.lock().unwrap().first_dropped);
    }
}

#[test]
fn dropping_a_backpressured_stream_releases_its_provider_call() {
    let calls = Arc::new(Mutex::new(BatchCalls::default()));
    let gate = Gate {
        registry: &controlled_registry(calls.clone()),
        provider_id: "controlled",
        operation: Operation::Extract,
        output_schema: &schema(),
        write_fields: &["total".to_owned()].into(),
        limits: limits(),
    };
    let deadline = Instant::now() + Duration::from_secs(5);
    let input = stream::iter([10, 20]).map(|batch_id| BatchInput {
        batch_id,
        records: records(),
        deadline,
    });
    let versions = datamorph_ai_runtime::Versions::new(
        "mock-v1".into(),
        "default-v1".into(),
        "default-v1".into(),
    )
    .unwrap();
    let telemetry = datamorph_ai_runtime::Observability::new(versions, None).unwrap();
    let mut output = Box::pin(gate.run_batches_observed(
        input,
        NonZeroUsize::MIN,
        OutputOrder::Input,
        &|_, _| true,
        &telemetry,
    ));
    let mut context = Context::from_waker(Waker::noop());
    assert!(output.as_mut().poll_next(&mut context).is_pending());
    assert!(telemetry.prometheus().unwrap().contains(
        "datamorph_ai_queue_depth 1
"
    ));
    drop(output);
    let metrics = telemetry.prometheus().unwrap();
    assert!(metrics.contains(
        "datamorph_ai_queue_depth 0
"
    ));
    assert!(metrics.contains(
        "datamorph_ai_gate_errors_total{code=\"AI_CANCELLED\"} 1
"
    ));
    let state = calls.lock().unwrap();
    assert_eq!(state.started, [10]);
    assert!(state.first_dropped);
}

#[derive(Default)]
struct Shutdown {
    stopped: Cell<bool>,
    waiter: RefCell<Option<Waker>>,
}

impl Shutdown {
    fn signal(&self) -> impl Future<Output = ()> + '_ {
        poll_fn(|context| {
            if self.stopped.get() {
                Poll::Ready(())
            } else {
                self.waiter.replace(Some(context.waker().clone()));
                Poll::Pending
            }
        })
    }

    fn stop(&self) {
        self.stopped.set(true);
        self.waiter
            .take()
            .expect("shutdown signal was polled")
            .wake();
    }
}

#[test]
fn graceful_shutdown_drains_admitted_batches_without_reading_more_input() {
    let calls = Arc::new(Mutex::new(BatchCalls::default()));
    let gate = Gate {
        registry: &controlled_registry(calls.clone()),
        provider_id: "controlled",
        operation: Operation::Extract,
        output_schema: &schema(),
        write_fields: &["total".to_owned()].into(),
        limits: limits(),
    };
    let deadline = Instant::now() + Duration::from_secs(5);
    let pulled = Cell::new(0);
    let input = stream::iter([10, 20, 30]).map(|batch_id| {
        pulled.set(pulled.get() + 1);
        BatchInput {
            batch_id,
            records: records(),
            deadline,
        }
    });
    let shutdown = Shutdown::default();
    let mut output = pin!(gate.run_batches(
        input.take_until(shutdown.signal()),
        NonZeroUsize::new(2).unwrap(),
        OutputOrder::Input,
        &|_, _| true,
    ));
    let mut context = Context::from_waker(Waker::noop());
    assert!(output.as_mut().poll_next(&mut context).is_pending());
    assert_eq!(pulled.get(), 2);
    shutdown.stop();
    assert!(output.as_mut().poll_next(&mut context).is_pending());
    let waker = {
        let mut state = calls.lock().unwrap();
        assert_eq!(state.started, [10, 20]);
        assert!(!state.first_dropped);
        state.first_released = true;
        state.first_waker.take().unwrap()
    };
    waker.wake();
    for batch_id in [10, 20] {
        let completed = run_ready(output.next()).expect("admitted batch must finish");
        assert_eq!(completed.batch_id, batch_id);
        let batch = completed.result.unwrap();
        assert_eq!(batch.outcomes.len(), 2);
        assert!(
            batch
                .outcomes
                .iter()
                .all(|outcome| matches!(outcome, GateOutcome::Accepted { .. }))
        );
    }
    assert!(run_ready(output.next()).is_none());
    assert_eq!(pulled.get(), 2);
    assert_eq!(calls.lock().unwrap().started, [10, 20]);
}

#[test]
fn graceful_shutdown_flushes_records_already_held_in_a_partial_batch() {
    let calls = Arc::new(Mutex::new(BatchCalls::default()));
    let gate = Gate {
        registry: &controlled_registry(calls.clone()),
        provider_id: "controlled",
        operation: Operation::Extract,
        output_schema: &schema(),
        write_fields: &["total".to_owned()].into(),
        limits: limits(),
    };
    let reads = Cell::new(0);
    let input = stream::poll_fn(|_| {
        let index = reads.get();
        reads.set(index + 1);
        match index {
            0 => Poll::Ready(Some(Record {
                id: 101,
                input: raw("{}"),
            })),
            1 => Poll::Pending,
            _ => panic!("stopped input must not be polled"),
        }
    });
    let shutdown = Shutdown::default();
    let settings = BatchSettings {
        max_records: limit(2),
        max_wait_ms: 5_000,
        timeout_ms: limit(5_000),
        max_in_flight: NonZeroUsize::MIN,
        order: OutputOrder::Input,
    };
    let mut output = pin!(
        gate.run_records(input.take_until(shutdown.signal()), settings, &|_, _| true)
            .unwrap()
    );
    let (wake, ready) = mpsc::channel();
    let waker = Waker::from(Arc::new(Notify(wake)));
    let mut context = Context::from_waker(&waker);
    assert!(output.as_mut().poll_next(&mut context).is_pending());
    assert!(calls.lock().unwrap().started.is_empty());

    shutdown.stop();
    ready
        .recv_timeout(Duration::from_secs(2))
        .expect("shutdown must wake the gate");
    let completed = run_ready(output.next()).expect("admitted partial batch must flush");
    assert_eq!(completed.batch_id, 101);
    assert!(matches!(
        completed.result.unwrap().outcomes.as_slice(),
        [GateOutcome::Accepted { id: 101, .. }]
    ));
    assert!(run_ready(output.next()).is_none());
    assert_eq!(reads.get(), 2);
    assert_eq!(calls.lock().unwrap().started, [101]);
}

#[test]
fn record_stream_splits_at_the_wire_limit_and_continues_after_an_oversized_record() {
    let attempts = Arc::new(Mutex::new(Vec::new()));
    let provider = ScriptedProvider {
        fixture: mock(&format!(r#"{{"total":{EXACT}}}"#)),
        script: ProviderScript::BatchFailures(Vec::new()),
        attempts: attempts.clone(),
    };
    let mut registry = Registry::default();
    registry
        .register("sized".to_owned(), Box::new(provider))
        .unwrap();
    let output_schema = schema();
    let row = |id, size| Record {
        id,
        input: raw(&format!(r#"{{"value":"{}"}}"#, "x".repeat(size))),
    };
    let exact = Request {
        version: ProtocolVersion::V1,
        operation: Operation::Extract,
        batch_id: 1,
        output_schema: output_schema.as_raw().to_owned(),
        records: vec![row(1, 32), row(2, 32)],
    };
    let maximum = serde_json::to_vec(&exact).unwrap().len();
    let limits = Limits {
        max_request_bytes: limit(u32::try_from(maximum).unwrap()),
        ..limits()
    };
    let gate = Gate {
        registry: &registry,
        provider_id: "sized",
        operation: Operation::Extract,
        output_schema: &output_schema,
        write_fields: &["total".to_owned()].into(),
        limits,
    };
    let settings = BatchSettings {
        max_records: limit(2),
        max_wait_ms: 5_000,
        timeout_ms: limit(5_000),
        max_in_flight: NonZeroUsize::new(2).unwrap(),
        order: OutputOrder::Input,
    };
    let input = exact.records.into_iter().chain([
        Record {
            id: 7,
            input: raw("{}"),
        },
        row(800, 77),
        row(900, 130),
        row(901, maximum),
        row(44, 1),
    ]);
    let mut output = pin!(
        gate.run_records(stream::iter(input), settings, &|_, _| true)
            .unwrap()
    );
    for (batch_id, expected) in [
        (1, &[1, 2][..]),
        (7, &[7][..]),
        (800, &[800][..]),
        (900, &[][..]),
        (901, &[][..]),
        (44, &[44][..]),
    ] {
        let completed = run_ready(output.next()).expect("expected batch completion");
        assert_eq!(completed.batch_id, batch_id);
        if expected.is_empty() {
            assert_eq!(completed.result.err(), Some(ErrorCode::BudgetExceeded));
        } else {
            let batch = completed.result.unwrap();
            assert_eq!(
                batch
                    .outcomes
                    .iter()
                    .map(GateOutcome::id)
                    .collect::<Vec<_>>(),
                expected
            );
        }
    }
    assert!(run_ready(output.next()).is_none());
    let calls = attempts.lock().unwrap();
    assert_eq!(calls.len(), 4);
    assert_eq!(calls[0].body.len(), maximum);
    assert!(calls.iter().all(|call| call.body.len() <= maximum));
}

#[test]
fn record_stream_uses_provider_capacity_and_flushes_the_final_batch() {
    let calls = Arc::new(Mutex::new(BatchCalls::default()));
    let gate = Gate {
        registry: &controlled_registry(calls.clone()),
        provider_id: "controlled",
        operation: Operation::Extract,
        output_schema: &schema(),
        write_fields: &["total".to_owned()].into(),
        limits: Limits {
            max_records: limit(4),
            ..limits()
        },
    };
    let settings = BatchSettings {
        max_records: limit(3),
        max_wait_ms: 5_000,
        timeout_ms: limit(5_000),
        max_in_flight: NonZeroUsize::new(2).unwrap(),
        order: OutputOrder::Input,
    };
    let records = stream::iter(101..=105).map(|id| Record {
        id,
        input: raw("{}"),
    });
    let mut output = pin!(gate.run_records(records, settings, &|_, _| true).unwrap());
    for (batch_id, record_ids) in [
        (101, &[101, 102][..]),
        (103, &[103, 104][..]),
        (105, &[105][..]),
    ] {
        let completed = run_ready(output.next()).expect("formed batch");
        assert_eq!(completed.batch_id, batch_id);
        let batch = completed.result.unwrap();
        assert_eq!(
            batch
                .outcomes
                .iter()
                .map(GateOutcome::id)
                .collect::<Vec<_>>(),
            record_ids
        );
        assert!(
            batch
                .outcomes
                .iter()
                .all(|outcome| matches!(outcome, GateOutcome::Accepted { .. }))
        );
    }
    assert!(run_ready(output.next()).is_none());
    assert_eq!(calls.lock().unwrap().started, [101, 103, 105]);
}

#[test]
fn record_stream_flushes_a_partial_batch_while_the_source_is_pending() {
    let calls = Arc::new(Mutex::new(BatchCalls::default()));
    let gate = Gate {
        registry: &controlled_registry(calls.clone()),
        provider_id: "controlled",
        operation: Operation::Extract,
        output_schema: &schema(),
        write_fields: &["total".to_owned()].into(),
        limits: limits(),
    };
    let input = stream::iter([Record {
        id: 101,
        input: raw("{}"),
    }])
    .chain(stream::pending());
    let settings = BatchSettings {
        max_records: limit(2),
        max_wait_ms: 150,
        timeout_ms: limit(100),
        max_in_flight: NonZeroUsize::MIN,
        order: OutputOrder::Input,
    };
    let (wake, ready) = mpsc::channel();
    let waker = Waker::from(Arc::new(Notify(wake)));
    let mut context = Context::from_waker(&waker);
    let mut output = pin!(gate.run_records(input, settings, &|_, _| true).unwrap());
    assert!(output.as_mut().poll_next(&mut context).is_pending());
    assert!(calls.lock().unwrap().started.is_empty());
    ready
        .recv_timeout(Duration::from_secs(2))
        .expect("flush must wake the gate while the source is pending");
    let completed = run_ready(output.next()).expect("timed partial batch");
    assert_eq!(completed.batch_id, 101);
    assert!(matches!(
        completed.result.unwrap().outcomes.as_slice(),
        [GateOutcome::Accepted { id: 101, .. }]
    ));
    assert_eq!(calls.lock().unwrap().started, [101]);
}

#[derive(Default)]
struct PendingCall {
    deadline: Mutex<Option<Instant>>,
    dropped: Mutex<bool>,
}

struct PendingProvider {
    capabilities: Capabilities,
    call: Arc<PendingCall>,
}

impl Provider for PendingProvider {
    fn capabilities(&self) -> &Capabilities {
        &self.capabilities
    }

    fn invoke<'a>(&'a self, _: &'a Request, _: Limits, deadline: Instant) -> ProviderFuture<'a> {
        struct CallGuard<'a>(&'a PendingCall);

        impl Drop for CallGuard<'_> {
            fn drop(&mut self) {
                *self.0.dropped.lock().unwrap() = true;
            }
        }

        Box::pin(async move {
            let _guard = CallGuard(&self.call);
            *self.call.deadline.lock().unwrap() = Some(deadline);
            pending().await
        })
    }
}

fn pending_registry(call: Arc<PendingCall>) -> Registry {
    let provider = PendingProvider {
        capabilities: mock("{}").capabilities().clone(),
        call,
    };
    let mut registry = Registry::default();
    registry
        .register("pending".to_owned(), Box::new(provider))
        .unwrap();
    registry
}

struct Notify(mpsc::Sender<()>);

impl Wake for Notify {
    fn wake(self: Arc<Self>) {
        let _ = self.0.send(());
    }
}

struct Attempt {
    body: Vec<u8>,
    deadline: Instant,
    started: Instant,
}

enum ProviderScript {
    BatchFailures(Vec<ErrorCode>),
    RateLimitedRecord,
    BillableRetry,
}

struct ScriptedProvider {
    fixture: MockProvider,
    script: ProviderScript,
    attempts: Arc<Mutex<Vec<Attempt>>>,
}

impl Provider for ScriptedProvider {
    fn capabilities(&self) -> &Capabilities {
        self.fixture.capabilities()
    }

    fn invoke<'a>(
        &'a self,
        request: &'a Request,
        limits: Limits,
        deadline: Instant,
    ) -> ProviderFuture<'a> {
        Box::pin(async move {
            let failure = {
                let mut attempts = self.attempts.lock().unwrap();
                let failure = match &self.script {
                    ProviderScript::BatchFailures(failures) => {
                        failures.get(attempts.len()).copied()
                    }
                    ProviderScript::RateLimitedRecord => None,
                    ProviderScript::BillableRetry => {
                        attempts.is_empty().then_some(ErrorCode::RateLimit)
                    }
                };
                attempts.push(Attempt {
                    body: serde_json::to_vec(request).unwrap(),
                    deadline,
                    started: Instant::now(),
                });
                failure
            };
            if let Some(error) = failure {
                return Err(error);
            }
            let mut response = self.fixture.invoke(request, limits, deadline).await?;
            if matches!(self.script, ProviderScript::BillableRetry) {
                response.usage = Some(Usage {
                    input_tokens: 17,
                    output_tokens: 3,
                });
            }
            if matches!(self.script, ProviderScript::RateLimitedRecord) {
                let first = &mut response.outcomes[0];
                *first = Outcome::Failure {
                    id: first.id(),
                    error: ErrorCode::RateLimit,
                };
            }
            Ok(response)
        })
    }
}

fn retry_registry(
    attempts: Arc<Mutex<Vec<Attempt>>>,
    script: ProviderScript,
    policy: RetryPolicy,
) -> Registry {
    let provider = ScriptedProvider {
        fixture: mock(&format!(r#"{{"total":{EXACT}}}"#)),
        script,
        attempts,
    };
    let mut registry = Registry::default();
    registry
        .register(
            "retry".to_owned(),
            Box::new(RetryProvider::new(provider, policy)),
        )
        .unwrap();
    registry
}

fn wait_for_gate<T>(future: impl Future<Output = T>) -> T {
    let (wake, ready) = mpsc::channel();
    let waker = Waker::from(Arc::new(Notify(wake)));
    let mut context = Context::from_waker(&waker);
    let mut future = pin!(future);
    loop {
        if let Poll::Ready(value) = future.as_mut().poll(&mut context) {
            return value;
        }
        ready
            .recv_timeout(Duration::from_secs(2))
            .expect("gate must wake after backoff");
    }
}

#[derive(Default)]
struct CallRelease {
    ready: AtomicBool,
    waker: AtomicWaker,
}

impl CallRelease {
    async fn wait(&self) {
        poll_fn(|context| {
            self.waker.register(context.waker());
            if self.ready.load(Ordering::Acquire) {
                Poll::Ready(())
            } else {
                Poll::Pending
            }
        })
        .await;
    }

    fn release(&self) {
        self.ready.store(true, Ordering::Release);
        self.waker.wake();
    }
}

enum CircuitStep {
    Reject(ErrorCode),
    Wait(Arc<CallRelease>, Result<(), ErrorCode>),
    Accept,
    ReportUsage(Option<Usage>),
}

struct CircuitFixture {
    fixture: MockProvider,
    steps: Arc<Mutex<VecDeque<CircuitStep>>>,
}

impl Provider for CircuitFixture {
    fn capabilities(&self) -> &Capabilities {
        self.fixture.capabilities()
    }

    fn invoke<'a>(
        &'a self,
        request: &'a Request,
        limits: Limits,
        deadline: Instant,
    ) -> ProviderFuture<'a> {
        Box::pin(async move {
            let step = self
                .steps
                .lock()
                .unwrap()
                .pop_front()
                .expect("unexpected upstream call");
            match step {
                CircuitStep::Reject(error) => return Err(error),
                CircuitStep::Wait(release, result) => {
                    release.wait().await;
                    result?;
                }
                CircuitStep::Accept => {}
                CircuitStep::ReportUsage(usage) => {
                    let mut response = self.fixture.invoke(request, limits, deadline).await?;
                    response.usage = usage;
                    return Ok(response);
                }
            }
            self.fixture.invoke(request, limits, deadline).await
        })
    }
}

fn budgeted_registry(
    budget: Arc<ProviderBudget>,
    steps: Arc<Mutex<VecDeque<CircuitStep>>>,
) -> Registry {
    let mut registry = Registry::default();
    for id in ["first", "second"] {
        let provider = CircuitFixture {
            fixture: mock(&format!(r#"{{"total":{EXACT}}}"#)),
            steps: steps.clone(),
        };
        let provider = BudgetedProvider::new(
            provider,
            budget.clone(),
            TokenPrices {
                currency: *b"EUR",
                input: 2,
                output: 5,
            },
            Usage {
                input_tokens: 3,
                output_tokens: 2,
            },
        )
        .unwrap();
        registry
            .register(id.to_owned(), Box::new(provider))
            .unwrap();
    }
    registry
}

#[test]
fn shared_budget_reserves_cost_before_dispatch_and_keeps_unknown_usage_charged() {
    let release = Arc::new(CallRelease::default());
    let steps = Arc::new(Mutex::new(VecDeque::from([
        CircuitStep::Wait(release.clone(), Ok(())),
        CircuitStep::ReportUsage(Some(Usage {
            input_tokens: 2,
            output_tokens: 1,
        })),
        CircuitStep::ReportUsage(None),
    ])));
    let budget = Arc::new(
        ProviderBudget::new(
            *b"EUR",
            BudgetAllowance {
                tokens: 10,
                cost_pico: 25,
            },
        )
        .unwrap(),
    );
    let registry = budgeted_registry(budget, steps.clone());
    let gate = Gate {
        registry: &registry,
        provider_id: "first",
        operation: Operation::Extract,
        output_schema: &schema(),
        write_fields: &["total".to_owned()].into(),
        limits: limits(),
    };
    let second = Gate {
        provider_id: "second",
        ..gate
    };
    let deadline = Instant::now() + Duration::from_secs(5);
    let rule = |_, _: &_| true;
    let mut active = Box::pin(gate.run(1, records(), deadline, rule));
    let mut context = Context::from_waker(Waker::noop());
    assert!(active.as_mut().poll(&mut context).is_pending());
    assert_eq!(
        run_ready(second.run(2, records(), deadline, rule)).err(),
        Some(ErrorCode::BudgetExceeded)
    );
    release.release();
    assert!(run_ready(active).is_ok());
    let known = run_ready(second.run(3, records(), deadline, rule)).unwrap();
    assert_eq!(known.usage.unwrap().input_tokens, 2);
    let unknown = run_ready(gate.run(4, records(), deadline, rule)).unwrap();
    assert!(unknown.usage.is_none());
    assert_eq!(
        run_ready(second.run(5, records(), deadline, rule)).err(),
        Some(ErrorCode::BudgetExceeded)
    );
    assert!(steps.lock().unwrap().is_empty());
}

#[test]
fn abandoned_reservations_consume_tokens_and_a_ceiling_breach_disables_the_shared_budget() {
    let steps = Arc::new(Mutex::new(VecDeque::from([
        CircuitStep::Wait(Arc::new(CallRelease::default()), Ok(())),
        CircuitStep::ReportUsage(Some(Usage {
            input_tokens: 4,
            output_tokens: 0,
        })),
    ])));
    let budget = Arc::new(
        ProviderBudget::new(
            *b"EUR",
            BudgetAllowance {
                tokens: 5,
                cost_pico: 100,
            },
        )
        .unwrap(),
    );
    let registry = budgeted_registry(budget, steps.clone());
    let gate = Gate {
        registry: &registry,
        provider_id: "first",
        operation: Operation::Extract,
        output_schema: &schema(),
        write_fields: &["total".to_owned()].into(),
        limits: limits(),
    };
    let deadline = Instant::now() + Duration::from_secs(5);
    let rule = |_, _: &_| true;
    let mut active = Box::pin(gate.run(1, records(), deadline, rule));
    let mut context = Context::from_waker(Waker::noop());
    assert!(active.as_mut().poll(&mut context).is_pending());
    drop(active);
    assert_eq!(
        run_ready(gate.run(2, records(), deadline, rule)).err(),
        Some(ErrorCode::BudgetExceeded)
    );
    assert_eq!(steps.lock().unwrap().len(), 1);
    let next_budget = Arc::new(
        ProviderBudget::new(
            *b"EUR",
            BudgetAllowance {
                tokens: 100,
                cost_pico: 100,
            },
        )
        .unwrap(),
    );
    let registry = budgeted_registry(next_budget, steps.clone());
    for (batch_id, provider_id) in [(3, "first"), (4, "second")] {
        let gate = Gate {
            registry: &registry,
            provider_id,
            ..gate
        };
        assert_eq!(
            run_ready(gate.run(batch_id, records(), deadline, rule)).err(),
            Some(ErrorCode::BudgetExceeded)
        );
    }
    assert!(steps.lock().unwrap().is_empty());
}

fn circuit_registry(
    steps: Arc<Mutex<VecDeque<CircuitStep>>>,
    threshold: u32,
    cooldown_ms: u32,
) -> Registry {
    let provider = CircuitBreakerProvider::new(
        CircuitFixture {
            fixture: mock(&format!(r#"{{"total":{EXACT}}}"#)),
            steps,
        },
        CircuitBreakerPolicy {
            failure_threshold: limit(threshold),
            cooldown_ms: limit(cooldown_ms),
        },
    );
    let mut registry = Registry::default();
    registry
        .register("circuit".to_owned(), Box::new(provider))
        .unwrap();
    registry
}

#[test]
fn circuit_allows_one_probe_and_ignores_outcomes_from_before_recovery() {
    use ErrorCode::{ProviderUnavailable, RateLimit};

    let old_release = Arc::new(CallRelease::default());
    let steps = Arc::new(Mutex::new(VecDeque::from([
        CircuitStep::Reject(ProviderUnavailable),
        CircuitStep::Reject(RateLimit),
        CircuitStep::Wait(old_release.clone(), Err(ProviderUnavailable)),
        CircuitStep::Reject(ProviderUnavailable),
        CircuitStep::Wait(Arc::new(CallRelease::default()), Ok(())),
        CircuitStep::Accept,
        CircuitStep::Reject(ProviderUnavailable),
        CircuitStep::Accept,
    ])));
    let cooldown_ms = 250;
    let gate = Gate {
        registry: &circuit_registry(steps.clone(), 2, cooldown_ms),
        provider_id: "circuit",
        operation: Operation::Extract,
        output_schema: &schema(),
        write_fields: &["total".to_owned()].into(),
        limits: limits(),
    };
    let deadline = Instant::now() + Duration::from_secs(5);
    let mut context = Context::from_waker(Waker::noop());
    let run = |batch| gate.run(batch, records(), deadline, |_, _| true);
    assert_eq!(run_ready(run(1)).err(), Some(ProviderUnavailable));
    assert_eq!(run_ready(run(2)).err(), Some(RateLimit));
    let mut old = pin!(run(3));
    assert!(old.as_mut().poll(&mut context).is_pending());
    assert_eq!(run_ready(run(4)).err(), Some(ProviderUnavailable));
    assert_eq!(run_ready(run(5)).err(), Some(ProviderUnavailable));
    assert_eq!(steps.lock().unwrap().len(), 4);

    let cooldown = Duration::from_millis(u64::from(cooldown_ms));
    wait_for_gate(futures_timer::Delay::new(cooldown));
    let mut probe = Box::pin(run(6));
    assert!(probe.as_mut().poll(&mut context).is_pending());
    assert_eq!(run_ready(run(7)).err(), Some(ProviderUnavailable));
    assert_eq!(steps.lock().unwrap().len(), 3);
    drop(probe);
    assert_eq!(run_ready(run(8)).err(), Some(ProviderUnavailable));
    assert_eq!(steps.lock().unwrap().len(), 3);

    wait_for_gate(futures_timer::Delay::new(cooldown));
    assert!(run_ready(run(9)).is_ok());
    assert_eq!(run_ready(run(10)).err(), Some(ProviderUnavailable));
    old_release.release();
    assert!(matches!(
        old.as_mut().poll(&mut context),
        Poll::Ready(Err(ProviderUnavailable))
    ));
    let recovered = run_ready(run(11)).expect("an old failure must not reopen the circuit");
    assert!(
        recovered
            .outcomes
            .iter()
            .all(|row| matches!(row, GateOutcome::Accepted { .. }))
    );
    assert!(steps.lock().unwrap().is_empty());
}

#[test]
fn a_gate_timeout_opens_the_circuit_but_early_cancellation_does_not() {
    let steps = Arc::new(Mutex::new(VecDeque::from([
        CircuitStep::Wait(Arc::new(CallRelease::default()), Ok(())),
        CircuitStep::Wait(Arc::new(CallRelease::default()), Ok(())),
        CircuitStep::Accept,
    ])));
    let gate = Gate {
        registry: &circuit_registry(steps.clone(), 1, 5_000),
        provider_id: "circuit",
        operation: Operation::Extract,
        output_schema: &schema(),
        write_fields: &["total".to_owned()].into(),
        limits: limits(),
    };
    let deadline = Instant::now() + Duration::from_secs(5);
    let mut context = Context::from_waker(Waker::noop());
    let mut cancelled = Box::pin(gate.run(1, records(), deadline, |_, _| true));
    assert!(cancelled.as_mut().poll(&mut context).is_pending());
    drop(cancelled);
    let timeout = Instant::now() + Duration::from_millis(150);
    assert_eq!(
        wait_for_gate(gate.run(2, records(), timeout, |_, _| true)).err(),
        Some(ErrorCode::Timeout)
    );
    assert_eq!(
        run_ready(gate.run(3, records(), deadline, |_, _| true)).err(),
        Some(ErrorCode::ProviderUnavailable)
    );
    assert_eq!(steps.lock().unwrap().len(), 1);
}

#[test]
fn streamed_response_counts_all_wire_bytes_and_validates_reassembled_records() {
    let request = Request {
        version: ProtocolVersion::V1,
        operation: Operation::Extract,
        batch_id: 44,
        output_schema: raw("{}"),
        records: vec![Record {
            id: 20,
            input: raw("{}"),
        }],
    };
    let body = r#"{"version":"1","batch_id":44,"outcomes":[{"success":{"id":20,"output":{"label":"Größe"}}}],"usage":null}"#;
    let limits = Limits {
        max_response_bytes: limit(u32::try_from(body.len()).unwrap()),
        ..limits()
    };
    let response = run_ready(decode_response_stream(
        stream::iter(body.as_bytes().chunks(1).map(Ok)),
        &request,
        limits,
    ))
    .unwrap();
    let [Outcome::Success { id: 20, output }] = response.outcomes.as_slice() else {
        panic!("one correlated provider result is required");
    };
    assert_eq!(output.get(), r#"{"label":"Größe"}"#);
    let other_batch = Request {
        batch_id: 45,
        ..request
    };
    assert_eq!(
        run_ready(decode_response_stream(
            stream::iter([Ok(body.as_bytes())]),
            &other_batch,
            limits
        ))
        .err(),
        Some(ErrorCode::BatchMismatch)
    );
    assert_eq!(
        run_ready(decode_response_stream(
            stream::iter([Ok(&body.as_bytes()[..body.len() - 1])]),
            &other_batch,
            limits
        ))
        .err(),
        Some(ErrorCode::InvalidOutput)
    );
}

#[test]
fn streamed_response_stops_reading_at_the_first_oversized_chunk() {
    let request = Request {
        version: ProtocolVersion::V1,
        operation: Operation::Extract,
        batch_id: 44,
        output_schema: raw("{}"),
        records: vec![Record {
            id: 20,
            input: raw("{}"),
        }],
    };
    let limits = Limits {
        max_response_bytes: limit(12),
        ..limits()
    };
    let reads = Cell::new(0);
    let chunks = stream::iter([&b"1234"[..], &b"567890123"[..], &b"unused"[..]]).map(|chunk| {
        reads.set(reads.get() + 1);
        Ok(chunk)
    });
    assert_eq!(
        run_ready(decode_response_stream(chunks, &request, limits)).err(),
        Some(ErrorCode::BudgetExceeded)
    );
    assert_eq!(reads.get(), 2);
}

#[test]
fn issue_outputs_route_gate_failures_without_raw_payloads_and_propagate_io_errors() {
    let mut registry = Registry::default();
    registry
        .register(
            "fixture".to_owned(),
            Box::new(mock(&format!(r#"{{"total":{EXACT}}}"#))),
        )
        .unwrap();
    let gate = Gate {
        registry: &registry,
        provider_id: "fixture",
        operation: Operation::Extract,
        output_schema: &schema(),
        write_fields: &["total".to_owned()].into(),
        limits: limits(),
    };
    let deadline = Instant::now() + Duration::from_secs(5);
    let batch = BatchCompletion {
        batch_id: 1,
        result: run_ready(gate.run(1, records(), deadline, |id, _| id == 10)),
    };
    let expired = BatchCompletion {
        batch_id: 2,
        result: run_ready(gate.run(2, records(), Instant::now(), |_, _| true)),
    };
    let mut routed = pin!(route_records(
        stream::iter(records()),
        RoutingSettings {
            timeout_ms: limit(5_000),
            max_in_flight: NonZeroUsize::MIN,
            order: OutputOrder::Input
        },
        &|record| if record.id == 20 {
            Err(ErrorCode::SecurityViolation)
        } else {
            Ok(Route::Skip)
        },
        &|_, _, _| true,
    ));
    let mut errors = Vec::new();
    let mut review = Vec::new();
    let mut quarantine = Vec::new();
    let select = |issue: datamorph_ai_runtime::GateIssue| match issue.code {
        ErrorCode::BusinessRuleViolation => IssueDestination::Review,
        ErrorCode::SecurityViolation => IssueDestination::Quarantine,
        _ => IssueDestination::Error,
    };
    let mut sinks = IssueOutputs {
        errors: &mut errors,
        review: &mut review,
        quarantine: &mut quarantine,
    };
    sinks.write_batch(&batch, select).unwrap();
    sinks.write_batch(&expired, select).unwrap();
    while let Some(completion) = run_ready(routed.next()) {
        sinks.write_route(&completion, select).unwrap();
    }
    let result = batch.result.as_ref().unwrap();
    assert!(matches!(
        result.outcomes[1],
        GateOutcome::Accepted { id: 10, .. }
    ));
    assert_eq!(
        errors,
        b"{\"scope\":\"batch\",\"batch_id\":2,\"code\":\"AI_TIMEOUT\"}\n"
    );
    assert_eq!(review, b"{\"scope\":\"record\",\"batch_id\":1,\"record_id\":20,\"code\":\"AI_BUSINESS_RULE_VIOLATION\"}\n");
    assert_eq!(
        quarantine,
        b"{\"scope\":\"routing\",\"record_id\":20,\"code\":\"AI_SECURITY_VIOLATION\"}\n"
    );
    let mut short_buffer: &mut [u8] = &mut [];
    let mut sinks = IssueOutputs {
        errors: &mut short_buffer,
        review: &mut review,
        quarantine: &mut quarantine,
    };
    assert_eq!(
        sinks.write_batch(&expired, select).unwrap_err().kind(),
        std::io::ErrorKind::WriteZero
    );
}

#[test]
fn routing_skips_local_rows_and_only_invokes_the_selected_gate() {
    let calls = Arc::new(Mutex::new(BatchCalls::default()));
    let attempts = Arc::new(Mutex::new(Vec::new()));
    let mut registry = controlled_registry(calls.clone());
    registry
        .register(
            "secondary".to_owned(),
            Box::new(ScriptedProvider {
                fixture: mock(r#"{"label":"secondary"}"#),
                script: ProviderScript::BatchFailures(Vec::new()),
                attempts: attempts.clone(),
            }),
        )
        .unwrap();
    let primary = Gate {
        registry: &registry,
        provider_id: "controlled",
        operation: Operation::Extract,
        output_schema: &schema(),
        write_fields: &["total".to_owned()].into(),
        limits: limits(),
    };
    let secondary_schema = OutputSchema::compile(
        raw(r#"{"type":"object","required":["label"]}"#),
        limit(1024),
    )
    .unwrap();
    let secondary = Gate {
        provider_id: "secondary",
        output_schema: &secondary_schema,
        write_fields: &["label".to_owned()].into(),
        ..primary
    };
    let records = stream::iter([
        Record {
            id: 10,
            input: raw(r#"{"route":"primary"}"#),
        },
        Record {
            id: 20,
            input: raw(r#"{"route":"secondary"}"#),
        },
        Record {
            id: 30,
            input: raw(r#"{"route":"local"}"#),
        },
        Record {
            id: 40,
            input: raw(r#"{"route":"unapproved"}"#),
        },
    ]);
    let select = |record: &Record| match record.input.get() {
        r#"{"route":"primary"}"# => Ok(Route::Invoke(&primary)),
        r#"{"route":"secondary"}"# => Ok(Route::Invoke(&secondary)),
        r#"{"route":"local"}"# => Ok(Route::Skip),
        _ => Err(ErrorCode::SecurityViolation),
    };
    let rules = |gate: &Gate<'_>, _: u32, updates: &datamorph_ai_runtime::FieldUpdates| match gate
        .provider_id
    {
        "controlled" => updates.contains_key("total"),
        "secondary" => updates.contains_key("label"),
        _ => false,
    };
    let mut output = pin!(route_records(
        records,
        RoutingSettings {
            timeout_ms: limit(5_000),
            max_in_flight: NonZeroUsize::new(2).unwrap(),
            order: OutputOrder::Completion,
        },
        &select,
        &rules
    ));
    let result = run_ready(output.next()).unwrap();
    assert_eq!(result.record_id, 20);
    let Ok(RouteOutcome::Invoked(batch)) = result.result else {
        panic!("secondary gate must finish first")
    };
    let [GateOutcome::Accepted { id: 20, updates }] = batch.outcomes.as_slice() else {
        panic!("secondary update")
    };
    assert_eq!(updates["label"].get(), r#""secondary""#);
    let result = run_ready(output.next()).unwrap();
    assert_eq!(result.record_id, 30);
    assert!(matches!(result.result, Ok(RouteOutcome::Skipped)));
    let result = run_ready(output.next()).unwrap();
    assert_eq!(result.record_id, 40);
    assert_eq!(result.result.err(), Some(ErrorCode::SecurityViolation));
    let waker = {
        let mut state = calls.lock().unwrap();
        assert_eq!(state.started, [10]);
        state.first_released = true;
        state.first_waker.take().unwrap()
    };
    waker.wake();
    let result = run_ready(output.next()).unwrap();
    assert_eq!(result.record_id, 10);
    let Ok(RouteOutcome::Invoked(batch)) = result.result else {
        panic!("primary gate must finish")
    };
    let [GateOutcome::Accepted { id: 10, updates }] = batch.outcomes.as_slice() else {
        panic!("primary update")
    };
    assert_eq!(updates["total"].get(), EXACT);
    assert!(run_ready(output.next()).is_none());
    let attempts = attempts.lock().unwrap();
    let [attempt] = attempts.as_slice() else {
        panic!("only the secondary row may reach the second provider")
    };
    assert_eq!(
        Request::from_json(&attempt.body, limits()).unwrap().records[0].id,
        20
    );
}

#[test]
fn field_disclosure_sends_only_literal_approved_fields_and_preserves_values() {
    let attempts = Arc::new(Mutex::new(Vec::new()));
    let fixture = ScriptedProvider {
        fixture: mock(&format!(r#"{{"total":{EXACT}}}"#)),
        script: ProviderScript::BatchFailures(Vec::new()),
        attempts: attempts.clone(),
    };
    let mut registry = Registry::default();
    registry
        .register(
            "disclosed".to_owned(),
            Box::new(FieldDisclosureProvider::new(
                fixture,
                ["note".to_owned(), "public.total".to_owned()].into(),
            )),
        )
        .unwrap();
    let gate = Gate {
        registry: &registry,
        provider_id: "disclosed",
        operation: Operation::Extract,
        output_schema: &schema(),
        write_fields: &["total".to_owned()].into(),
        limits: limits(),
    };
    let deadline = Instant::now() + Duration::from_secs(5);
    let input = vec![
        Record {
            id: 20,
            input: raw(&format!(
                r#"{{"private":"synthetic-private","public":{{"total":"nested"}},"public.total":{EXACT},"note":null}}"#
            )),
        },
        Record {
            id: 10,
            input: raw(r#"{"private":"synthetic-private"}"#),
        },
    ];
    let result = run_ready(gate.run(9, input, deadline, |_, _| true)).unwrap();
    assert_eq!(
        result
            .outcomes
            .iter()
            .map(GateOutcome::id)
            .collect::<Vec<_>>(),
        [20, 10]
    );
    let invalid = vec![Record {
        id: 20,
        input: raw(r#"{"private":1,"private":2,"note":null}"#),
    }];
    assert_eq!(
        run_ready(gate.run(10, invalid, deadline, |_, _| true)).err(),
        Some(ErrorCode::SecurityViolation)
    );

    let attempts = attempts.lock().unwrap();
    let [attempt] = attempts.as_slice() else {
        panic!("only the valid batch may reach the provider")
    };
    let sent = Request::from_json(&attempt.body, limits()).unwrap();
    assert_eq!(sent.batch_id, 9);
    assert_eq!(sent.records[0].id, 20);
    assert_eq!(
        sent.records[0].input.get(),
        format!(r#"{{"note":null,"public.total":{EXACT}}}"#)
    );
    assert_eq!(sent.records[1].id, 10);
    assert_eq!(sent.records[1].input.get(), "{}");
}

#[test]
fn deduplication_shares_active_work_after_the_first_waiter_leaves() {
    let calls = Arc::new(Mutex::new(BatchCalls::default()));
    let mut registry = Registry::default();
    let provider = ControlledProvider {
        fixture: mock(&format!(r#"{{"total":{EXACT}}}"#)),
        calls: calls.clone(),
    };
    registry
        .register(
            "dedup".to_owned(),
            Box::new(DeduplicatingProvider::new(provider, limit(1))),
        )
        .unwrap();
    let gate = Gate {
        registry: &registry,
        provider_id: "dedup",
        operation: Operation::Extract,
        output_schema: &schema(),
        write_fields: &["total".to_owned()].into(),
        limits: limits(),
    };
    let deadline = Instant::now() + Duration::from_secs(5);
    let rule = |_, _: &_| true;
    let mut context = Context::from_waker(Waker::noop());
    let mut first = Box::pin(gate.run(10, records(), deadline, rule));
    let mut second = Box::pin(
        gate.run(
            11,
            [34, 89]
                .map(|id| Record {
                    id,
                    input: raw("{}"),
                })
                .into(),
            deadline,
            rule,
        ),
    );
    let mut third = Box::pin(gate.run(12, records(), deadline, rule));
    assert!(first.as_mut().poll(&mut context).is_pending());
    assert!(second.as_mut().poll(&mut context).is_pending());
    assert!(third.as_mut().poll(&mut context).is_pending());
    drop(first);
    let mut different = records();
    different[0].input = raw(r#"{"value":1}"#);
    assert_eq!(
        run_ready(gate.run(13, different, deadline, rule)).err(),
        Some(ErrorCode::BudgetExceeded)
    );
    let waker = {
        let mut state = calls.lock().unwrap();
        assert_eq!(state.started, [10]);
        assert!(!state.first_dropped);
        state.first_released = true;
        state.first_waker.take().unwrap()
    };
    waker.wake();
    let second = run_ready(second).unwrap();
    assert_eq!(second.batch_id, 11);
    assert_eq!(
        second
            .outcomes
            .iter()
            .map(GateOutcome::id)
            .collect::<Vec<_>>(),
        [89, 34]
    );
    assert_eq!(second.usage.unwrap().input_tokens, 3);
    let third = run_ready(third).unwrap();
    assert_eq!(third.batch_id, 12);
    assert_eq!(third.usage.unwrap().input_tokens, 0);
    assert!(run_ready(gate.run(14, records(), deadline, rule)).is_ok());
    assert_eq!(calls.lock().unwrap().started, [10, 14]);
}

#[test]
fn deduplication_drops_upstream_and_frees_capacity_with_the_last_waiter() {
    let calls = Arc::new(Mutex::new(BatchCalls::default()));
    let mut registry = Registry::default();
    let provider = ControlledProvider {
        fixture: mock(&format!(r#"{{"total":{EXACT}}}"#)),
        calls: calls.clone(),
    };
    registry
        .register(
            "dedup".to_owned(),
            Box::new(DeduplicatingProvider::new(provider, limit(1))),
        )
        .unwrap();
    let gate = Gate {
        registry: &registry,
        provider_id: "dedup",
        operation: Operation::Extract,
        output_schema: &schema(),
        write_fields: &["total".to_owned()].into(),
        limits: limits(),
    };
    let deadline = Instant::now() + Duration::from_secs(5);
    let rule = |_, _: &_| true;
    let mut context = Context::from_waker(Waker::noop());
    let mut first = Box::pin(gate.run(10, records(), deadline, rule));
    let mut second = Box::pin(gate.run(11, records(), deadline, rule));
    assert!(first.as_mut().poll(&mut context).is_pending());
    assert!(second.as_mut().poll(&mut context).is_pending());
    drop(first);
    drop(second);
    assert!(calls.lock().unwrap().first_dropped);
    let short = Instant::now() + Duration::from_millis(150);
    let mut next = Box::pin(gate.run(10, records(), short, rule));
    assert!(next.as_mut().poll(&mut context).is_pending());
    let mut follower = Box::pin(gate.run(12, records(), deadline, rule));
    assert!(follower.as_mut().poll(&mut context).is_pending());
    drop(next);
    assert_eq!(wait_for_gate(follower).err(), Some(ErrorCode::Timeout));
    assert!(run_ready(gate.run(13, records(), deadline, rule)).is_ok());
    assert_eq!(calls.lock().unwrap().started, [10, 10, 13]);
}

#[test]
fn cache_rebinds_ids_and_respects_inputs_schema_and_current_write_policy() {
    let calls = Arc::new(Mutex::new(BatchCalls::default()));
    let mut registry = Registry::default();
    let policy = CachePolicy {
        ttl_ms: limit(5_000),
        max_entries: limit(1),
        max_bytes: limit(4_096),
    };
    for id in ["first", "isolated"] {
        let provider = ControlledProvider {
            fixture: mock(&format!(r#"{{"total":{EXACT}}}"#)),
            calls: calls.clone(),
        };
        registry
            .register(
                id.to_owned(),
                Box::new(CachedProvider::new(provider, policy)),
            )
            .unwrap();
    }
    let gate = Gate {
        registry: &registry,
        provider_id: "first",
        operation: Operation::Extract,
        output_schema: &schema(),
        write_fields: &["total".to_owned()].into(),
        limits: limits(),
    };
    let deadline = Instant::now() + Duration::from_secs(5);
    let rule = |_, _: &_| true;
    assert!(run_ready(gate.run(1, records(), deadline, rule)).is_ok());

    let remapped = [34, 89]
        .map(|id| Record {
            id,
            input: raw("{}"),
        })
        .into();
    let restricted = Gate {
        write_fields: &BTreeSet::new(),
        ..gate
    };
    let hit = run_ready(restricted.run(2, remapped, deadline, rule)).unwrap();
    assert_eq!(hit.batch_id, 2);
    assert!(matches!(
        hit.outcomes.as_slice(),
        [
            GateOutcome::Rejected {
                id: 89,
                error: ErrorCode::SecurityViolation
            },
            GateOutcome::Rejected {
                id: 34,
                error: ErrorCode::SecurityViolation
            }
        ]
    ));
    assert_eq!(calls.lock().unwrap().started, [1]);

    let isolated = Gate {
        provider_id: "isolated",
        ..gate
    };
    assert!(run_ready(isolated.run(3, records(), deadline, rule)).is_ok());
    let alternate_schema = OutputSchema::compile(raw(r#"{"type":"object"}"#), limit(1024)).unwrap();
    let changed = Gate {
        output_schema: &alternate_schema,
        ..gate
    };
    assert!(run_ready(changed.run(4, records(), deadline, rule)).is_ok());
    let mut changed_records = records();
    changed_records[0].input = raw(r#"{"total":99999999999999999999999999999.123456789}"#);
    assert!(run_ready(changed.run(5, changed_records, deadline, rule)).is_ok());
    assert!(run_ready(gate.run(6, records(), deadline, rule)).is_ok());
    assert_eq!(calls.lock().unwrap().started, [1, 3, 4, 5, 6]);
}

#[test]
fn cache_skips_partial_failures_and_entries_larger_than_its_capacity() {
    for (script, maximum) in [
        (ProviderScript::RateLimitedRecord, 4096),
        (ProviderScript::BatchFailures(Vec::new()), 1),
    ] {
        let attempts = Arc::new(Mutex::new(Vec::new()));
        let fixture = ScriptedProvider {
            fixture: mock(&format!(r#"{{"total":{EXACT}}}"#)),
            script,
            attempts: attempts.clone(),
        };
        let mut registry = Registry::default();
        let policy = CachePolicy {
            ttl_ms: limit(5_000),
            max_entries: limit(2),
            max_bytes: limit(maximum),
        };
        registry
            .register(
                "cache".to_owned(),
                Box::new(CachedProvider::new(fixture, policy)),
            )
            .unwrap();
        let gate = Gate {
            registry: &registry,
            provider_id: "cache",
            operation: Operation::Extract,
            output_schema: &schema(),
            write_fields: &["total".to_owned()].into(),
            limits: limits(),
        };
        let deadline = Instant::now() + Duration::from_secs(5);
        for id in [1, 2] {
            assert!(run_ready(gate.run(id, records(), deadline, |_, _| true)).is_ok());
        }
        assert_eq!(attempts.lock().unwrap().len(), 2);
    }
}

#[test]
fn rate_limit_charges_cancelled_calls_and_isolated_registrations_keep_their_own_quota() {
    let steps = Arc::new(Mutex::new(VecDeque::from([
        CircuitStep::Wait(Arc::new(CallRelease::default()), Ok(())),
        CircuitStep::Accept,
    ])));
    let policy = RateLimitPolicy {
        max_requests: limit(1),
        window_ms: limit(250),
    };
    let mut registry = Registry::default();
    let data = format!(r#"{{"total":{EXACT}}}"#);
    registry
        .register(
            "limited".to_owned(),
            Box::new(RateLimitedProvider::new(
                CircuitFixture {
                    fixture: mock(&data),
                    steps: steps.clone(),
                },
                policy,
            )),
        )
        .unwrap();
    registry
        .register(
            "independent".to_owned(),
            Box::new(RateLimitedProvider::new(mock(&data), policy)),
        )
        .unwrap();
    let gate = Gate {
        registry: &registry,
        provider_id: "limited",
        operation: Operation::Extract,
        output_schema: &schema(),
        write_fields: &["total".to_owned()].into(),
        limits: limits(),
    };
    let deadline = Instant::now() + Duration::from_secs(5);
    let mut context = Context::from_waker(Waker::noop());
    let mut active = Box::pin(gate.run(1, records(), deadline, |_, _| true));
    assert!(active.as_mut().poll(&mut context).is_pending());
    assert_eq!(
        run_ready(gate.run(2, records(), deadline, |_, _| true)).err(),
        Some(ErrorCode::RateLimit)
    );
    drop(active);
    assert_eq!(
        run_ready(gate.run(3, records(), deadline, |_, _| true)).err(),
        Some(ErrorCode::RateLimit)
    );
    assert_eq!(steps.lock().unwrap().len(), 1);
    let independent = Gate {
        provider_id: "independent",
        ..gate
    };
    assert!(run_ready(independent.run(4, records(), deadline, |_, _| true)).is_ok());

    wait_for_gate(futures_timer::Delay::new(Duration::from_millis(u64::from(
        policy.window_ms.get(),
    ))));
    let result = run_ready(gate.run(5, records(), deadline, |_, _| true)).unwrap();
    assert!(
        result
            .outcomes
            .iter()
            .all(|row| matches!(row, GateOutcome::Accepted { .. }))
    );
    assert!(steps.lock().unwrap().is_empty());
}

#[test]
fn retries_pass_through_the_provider_rate_limit_before_reaching_the_upstream() {
    let attempts = Arc::new(Mutex::new(Vec::new()));
    let fixture = ScriptedProvider {
        fixture: mock(&format!(r#"{{"total":{EXACT}}}"#)),
        script: ProviderScript::BatchFailures(vec![ErrorCode::RateLimit]),
        attempts: attempts.clone(),
    };
    let limited = RateLimitedProvider::new(
        fixture,
        RateLimitPolicy {
            max_requests: limit(1),
            window_ms: limit(5_000),
        },
    );
    let retry = RetryProvider::new(
        limited,
        RetryPolicy {
            max_attempts: limit(3),
            initial_backoff_ms: limit(2),
            max_backoff_ms: limit(4),
        },
    );
    let mut registry = Registry::default();
    registry
        .register("retry".to_owned(), Box::new(retry))
        .unwrap();
    let gate = Gate {
        registry: &registry,
        provider_id: "retry",
        operation: Operation::Extract,
        output_schema: &schema(),
        write_fields: &BTreeSet::new(),
        limits: limits(),
    };
    let deadline = Instant::now() + Duration::from_secs(2);
    assert_eq!(
        wait_for_gate(gate.run(1, records(), deadline, |_, _| panic!("no result"))).err(),
        Some(ErrorCode::RetryExhausted)
    );
    assert_eq!(attempts.lock().unwrap().len(), 1);
}

#[test]
fn retry_reuses_the_request_and_deadline_until_the_provider_accepts_it() {
    let attempts = Arc::new(Mutex::new(Vec::new()));
    let policy = RetryPolicy {
        max_attempts: limit(3),
        initial_backoff_ms: limit(8),
        max_backoff_ms: limit(12),
    };
    let gate = Gate {
        registry: &retry_registry(
            attempts.clone(),
            ProviderScript::BatchFailures(vec![ErrorCode::RateLimit; 2]),
            policy,
        ),
        provider_id: "retry",
        operation: Operation::Extract,
        output_schema: &schema(),
        write_fields: &["total".to_owned()].into(),
        limits: limits(),
    };
    let deadline = Instant::now() + Duration::from_secs(5);
    let result = wait_for_gate(gate.run(9, records(), deadline, |_, _| true)).unwrap();
    assert_eq!(result.batch_id, 9);
    assert!(matches!(
        result.outcomes.as_slice(),
        [
            GateOutcome::Accepted { id: 20, .. },
            GateOutcome::Accepted { id: 10, .. }
        ]
    ));
    let calls = attempts.lock().unwrap();
    let [first, second, third] = calls.as_slice() else {
        panic!("three attempts expected")
    };
    assert_eq!(first.body, second.body);
    assert_eq!(first.body, third.body);
    assert!(calls.iter().all(|attempt| attempt.deadline == deadline));
    assert!(second.started.duration_since(first.started) >= Duration::from_millis(4));
    assert!(third.started.duration_since(second.started) >= Duration::from_millis(6));
}

#[test]
fn retry_stops_on_ambiguous_failures_attempt_exhaustion_and_insufficient_time() {
    for (failure, max_attempts, backoff_ms, expected_error, expected_attempts) in [
        (ErrorCode::Timeout, 3, 8, ErrorCode::Timeout, 1),
        (ErrorCode::RateLimit, 2, 8, ErrorCode::RetryExhausted, 2),
        (
            ErrorCode::RateLimit,
            3,
            20_000,
            ErrorCode::RetryExhausted,
            1,
        ),
    ] {
        let attempts = Arc::new(Mutex::new(Vec::new()));
        let policy = RetryPolicy {
            max_attempts: limit(max_attempts),
            initial_backoff_ms: limit(backoff_ms),
            max_backoff_ms: limit(backoff_ms),
        };
        let gate = Gate {
            registry: &retry_registry(
                attempts.clone(),
                ProviderScript::BatchFailures(vec![failure; 3]),
                policy,
            ),
            provider_id: "retry",
            operation: Operation::Extract,
            output_schema: &schema(),
            write_fields: &BTreeSet::new(),
            limits: limits(),
        };
        let deadline = Instant::now() + Duration::from_secs(5);
        assert_eq!(
            wait_for_gate(gate.run(9, records(), deadline, |_, _| panic!("no result"))).err(),
            Some(expected_error)
        );
        assert_eq!(attempts.lock().unwrap().len(), expected_attempts);
    }
}

#[test]
fn retry_preserves_partial_provider_results_without_replaying_successful_records() {
    let attempts = Arc::new(Mutex::new(Vec::new()));
    let policy = RetryPolicy {
        max_attempts: limit(3),
        initial_backoff_ms: limit(8),
        max_backoff_ms: limit(12),
    };
    let gate = Gate {
        registry: &retry_registry(attempts.clone(), ProviderScript::RateLimitedRecord, policy),
        provider_id: "retry",
        operation: Operation::Extract,
        output_schema: &schema(),
        write_fields: &["total".to_owned()].into(),
        limits: limits(),
    };
    let deadline = Instant::now() + Duration::from_secs(5);
    let result = run_ready(gate.run(9, records(), deadline, |_, _| true)).unwrap();
    assert!(matches!(
        result.outcomes.as_slice(),
        [
            GateOutcome::Rejected {
                id: 20,
                error: ErrorCode::RateLimit
            },
            GateOutcome::Accepted { id: 10, .. }
        ]
    ));
    assert_eq!(attempts.lock().unwrap().len(), 1);
}

#[test]
fn deadline_wakes_gate_and_drops_a_pending_provider_call() {
    let call = Arc::new(PendingCall::default());
    let gate = Gate {
        registry: &pending_registry(call.clone()),
        provider_id: "pending",
        operation: Operation::Extract,
        output_schema: &schema(),
        write_fields: &BTreeSet::new(),
        limits: limits(),
    };
    assert!(matches!(
        run_ready(gate.run(9, records(), Instant::now(), |_, _| panic!("no result"))),
        Err(ErrorCode::Timeout)
    ));
    assert!(call.deadline.lock().unwrap().is_none());
    let (wake, ready) = mpsc::channel();
    let waker = Waker::from(Arc::new(Notify(wake)));
    let mut context = Context::from_waker(&waker);
    let deadline = Instant::now() + Duration::from_millis(150);
    let mut run = pin!(gate.run(9, records(), deadline, |_, _| panic!("no result")));
    assert!(run.as_mut().poll(&mut context).is_pending());
    assert_eq!(*call.deadline.lock().unwrap(), Some(deadline));
    ready
        .recv_timeout(Duration::from_secs(2))
        .expect("deadline must wake the gate");
    assert!(matches!(
        run.as_mut().poll(&mut context),
        Poll::Ready(Err(ErrorCode::Timeout))
    ));
    assert!(*call.dropped.lock().unwrap());
}

#[test]
fn host_cancellation_drops_the_active_provider_call_before_the_deadline() {
    let call = Arc::new(PendingCall::default());
    let gate = Gate {
        registry: &pending_registry(call.clone()),
        provider_id: "pending",
        operation: Operation::Extract,
        output_schema: &schema(),
        write_fields: &BTreeSet::new(),
        limits: limits(),
    };
    let mut context = Context::from_waker(Waker::noop());
    let cancelled = AtomicBool::new(false);
    let cancellation = poll_fn(|_| {
        if cancelled.load(Ordering::Relaxed) {
            Poll::Ready(())
        } else {
            Poll::Pending
        }
    });
    let deadline = Instant::now() + Duration::from_secs(5);
    let mut run = pin!(
        gate.run_cancellable(9, records(), deadline, cancellation, |_, _| {
            panic!("no result")
        })
    );
    assert!(run.as_mut().poll(&mut context).is_pending());
    assert_eq!(*call.deadline.lock().unwrap(), Some(deadline));
    cancelled.store(true, Ordering::Relaxed);
    assert!(matches!(
        run.as_mut().poll(&mut context),
        Poll::Ready(Err(ErrorCode::Cancelled))
    ));
    assert!(*call.dropped.lock().unwrap());
}

#[test]
fn gate_emits_only_schema_valid_authorized_updates_that_pass_business_rules() {
    let mut registry = Registry::default();
    for (id, output) in [
        ("valid", format!(r#"{{"total":{EXACT},"note":null}}"#)),
        (
            "below_minimum",
            r#"{"total":99999999999999999999999999999.123456788}"#.to_owned(),
        ),
        (
            "unapproved",
            format!(r#"{{"total":{EXACT},"owner":"other"}}"#),
        ),
    ] {
        registry
            .register(id.to_owned(), Box::new(mock(&output)))
            .unwrap();
    }
    let gate = Gate {
        registry: &registry,
        provider_id: "valid",
        operation: Operation::Extract,
        output_schema: &schema(),
        write_fields: &["total".to_owned(), "note".to_owned()].into(),
        limits: limits(),
    };
    let deadline = Instant::now() + Duration::from_secs(5);
    let result = run_ready(gate.run(9, records(), deadline, |id, _| id == 20)).unwrap();
    assert_eq!(result.batch_id, 9);
    assert_eq!(result.usage.unwrap().output_tokens, 0);
    let [
        GateOutcome::Accepted { id: 20, updates },
        GateOutcome::Rejected {
            id: 10,
            error: ErrorCode::BusinessRuleViolation,
        },
    ] = result.outcomes.as_slice()
    else {
        panic!("one accepted row and one business rule rejection expected");
    };
    assert_eq!(updates["total"].get(), EXACT);
    assert_eq!(updates["note"].get(), "null");
    assert_eq!(updates.len(), 2);

    for (provider_id, expected) in [
        ("below_minimum", ErrorCode::SchemaViolation),
        ("unapproved", ErrorCode::SecurityViolation),
    ] {
        let invalid = Gate {
            provider_id,
            ..gate
        };
        let result =
            run_ready(invalid.run(9, records(), deadline, |_, _| panic!("unvalidated result")))
                .unwrap();
        let [
            GateOutcome::Rejected {
                id: 20,
                error: first,
            },
            GateOutcome::Rejected {
                id: 10,
                error: second,
            },
        ] = result.outcomes.as_slice()
        else {
            panic!("each correlated record must have a rejection");
        };
        assert_eq!((*first, *second), (expected, expected));
    }
}

#[test]
fn replayed_results_must_pass_the_current_gate_policy() {
    let fixture = mock(&format!(r#"{{"total":{EXACT}}}"#));
    let capabilities = fixture.capabilities().clone();
    let maximum = limit(4096);
    // Keep an owned recording for a fresh registry without the upstream provider.
    let bytes = Arc::new(Mutex::new(Vec::new()));
    let store = bytes.clone();
    let recording = RecordingProvider::new(fixture, move |exchange: &RecordedExchange| {
        exchange.write_to(&mut *store.lock().unwrap(), maximum)
    });
    let deadline = Instant::now() + Duration::from_secs(5);
    let schema = schema();
    let mut live_registry = Registry::default();
    live_registry
        .register("live".to_owned(), Box::new(recording))
        .unwrap();
    let live_gate = Gate {
        registry: &live_registry,
        provider_id: "live",
        operation: Operation::Extract,
        output_schema: &schema,
        write_fields: &["total".to_owned()].into(),
        limits: limits(),
    };
    let live = run_ready(live_gate.run(9, records(), deadline, |_, _| true)).unwrap();
    assert!(
        live.outcomes
            .iter()
            .all(|outcome| matches!(outcome, GateOutcome::Accepted { .. }))
    );
    drop(live_registry);
    let bytes = Arc::try_unwrap(bytes).unwrap().into_inner().unwrap();
    let exchange = RecordedExchange::from_reader(bytes.as_slice(), maximum, limits()).unwrap();
    let replay = ReplayProvider::new(capabilities, [exchange], limits(), maximum).unwrap();
    let mut registry = Registry::default();
    registry
        .register("replay".to_owned(), Box::new(replay))
        .unwrap();
    let gate = Gate {
        registry: &registry,
        provider_id: "replay",
        operation: Operation::Extract,
        output_schema: &schema,
        write_fields: &BTreeSet::new(),
        limits: limits(),
    };
    let result = run_ready(gate.run(9, records(), deadline, |_, _| true)).unwrap();
    assert!(matches!(
        result.outcomes.as_slice(),
        [
            GateOutcome::Rejected {
                id: 20,
                error: ErrorCode::SecurityViolation
            },
            GateOutcome::Rejected {
                id: 10,
                error: ErrorCode::SecurityViolation
            }
        ]
    ));
}

#[test]
fn disclosed_data_is_masked_before_cache_and_recording_and_audit_has_no_payload() {
    use datamorph_ai_runtime::{AuditEvent, AuditedProvider};

    let attempts = Arc::new(Mutex::new(Vec::new()));
    let fixture = ScriptedProvider {
        fixture: mock(&format!(r#"{{"total":{EXACT}}}"#)),
        script: ProviderScript::BatchFailures(Vec::new()),
        attempts: attempts.clone(),
    };
    let recordings = Arc::new(Mutex::new(Vec::new()));
    let store = Arc::clone(&recordings);
    let recorder = RecordingProvider::new(fixture, move |exchange: &RecordedExchange| {
        let mut bytes = Vec::new();
        exchange.write_to(&mut bytes, limit(4096))?;
        store.lock().unwrap().push(bytes);
        Ok(())
    });
    let cache = CachedProvider::new(
        recorder,
        CachePolicy {
            ttl_ms: limit(3000),
            max_entries: limit(4),
            max_bytes: limit(8192),
        },
    );
    let journal = Arc::new(Mutex::new(Vec::new()));
    let sink = Arc::clone(&journal);
    let audited = AuditedProvider::new(cache, move |entry: AuditEvent| {
        sink.lock()
            .unwrap()
            .push(serde_json::to_string(&entry).unwrap());
        Ok(())
    });
    let secured =
        FieldDisclosureProvider::new(audited, ["note".into(), "identifier".into()].into())
            .with_pii_mask(["identifier".into()].into())
            .unwrap();
    let mut registry = Registry::default();
    registry
        .register("fixture".into(), Box::new(secured))
        .unwrap();
    let gate = Gate {
        registry: &registry,
        provider_id: "fixture",
        operation: Operation::Extract,
        output_schema: &schema(),
        write_fields: &["total".into()].into(),
        limits: limits(),
    };
    for (batch, mailbox) in [(1, "first@example.test"), (2, "second@example.test")] {
        let input = raw(&format!(
            r#"{{"note":{{"email":"{mailbox}","amount":{EXACT}}},"identifier":12345,"private":"synthetic-private"}}"#
        ));
        let result = run_ready(gate.run(
            batch,
            vec![Record { id: 8, input }],
            Instant::now() + Duration::from_secs(2),
            |_, _| true,
        ))
        .unwrap();
        assert!(matches!(&result.outcomes[0], GateOutcome::Accepted { .. }));
    }
    let attempts = attempts.lock().unwrap();
    let [attempt] = attempts.as_slice() else {
        panic!("both versions must share only the masked cache key");
    };
    let sent = Request::from_json(&attempt.body, limits()).unwrap();
    assert_eq!(
        sent.records[0].input.get(),
        format!(
            r#"{{"identifier":"[redacted]","note":{{"amount":{EXACT},"email":"[redacted]"}}}}"#
        )
    );
    let recordings = recordings.lock().unwrap();
    let [exchange] = recordings.as_slice() else {
        panic!("one real exchange");
    };
    let exchange = std::str::from_utf8(exchange).unwrap();
    assert!(!exchange.contains("example.test") && !exchange.contains("synthetic-private"));
    assert!(exchange.contains(EXACT) && exchange.contains("[redacted]"));
    let journal = journal.lock().unwrap();
    assert_eq!(journal.len(), 4);
    assert!(journal[0].contains("\"phase\":\"started\""));
    assert!(journal[1].contains("\"completed\""));
    assert!(
        journal
            .iter()
            .all(|entry| !entry.contains("redacted") && !entry.contains(EXACT))
    );
}

#[test]
fn observability_counts_attempts_retries_cache_reuse_quality_and_batch_backpressure() {
    use datamorph_ai_runtime::{Observability, ObservedProvider, Versions};
    let versions = Versions::new("mock-v1".into(), "prompt-v2".into(), "schema-v3".into()).unwrap();
    let logs = Arc::new(Mutex::new(Vec::new()));
    let writes = Arc::clone(&logs);
    let telemetry = Arc::new(
        Observability::new(
            versions,
            Some(TokenPrices {
                currency: *b"EUR",
                input: 20,
                output: 100,
            }),
        )
        .unwrap()
        .with_log(move |event| {
            writes
                .lock()
                .unwrap()
                .push(serde_json::to_string(event).unwrap())
        }),
    );
    let upstream = ScriptedProvider {
        fixture: mock(&format!(r#"{{"total":{EXACT}}}"#)),
        script: ProviderScript::BillableRetry,
        attempts: Arc::new(Mutex::new(Vec::new())),
    };
    let retry = RetryProvider::new(
        ObservedProvider::new(upstream, Arc::clone(&telemetry)),
        RetryPolicy {
            max_attempts: limit(2),
            initial_backoff_ms: limit(1),
            max_backoff_ms: limit(1),
        },
    )
    .with_observability(Arc::clone(&telemetry));
    let cache = CachedProvider::new(
        retry,
        CachePolicy {
            ttl_ms: limit(10000),
            max_entries: limit(4),
            max_bytes: limit(16_384),
        },
    )
    .with_observability(Arc::clone(&telemetry));
    let mut registry = Registry::default();
    registry
        .register("fixture".into(), Box::new(cache))
        .unwrap();
    let output_schema = schema();
    let gate = Gate {
        registry: &registry,
        provider_id: "fixture",
        operation: Operation::Extract,
        output_schema: &output_schema,
        write_fields: &["total".into()].into(),
        limits: limits(),
    };
    let accept = |id, _: &datamorph_ai_runtime::FieldUpdates| id == 1;
    let input = |id| BatchInput {
        batch_id: id,
        records: vec![Record {
            id,
            input: raw(r#"{"value":"synthetic-private"}"#),
        }],
        deadline: Instant::now() + Duration::from_secs(3),
    };
    let (a, b) = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            let stream = gate.run_batches_observed(
                stream::iter([input(1), input(2)]),
                NonZeroUsize::MIN,
                OutputOrder::Input,
                &accept,
                &telemetry,
            );
            let mut stream = pin!(stream);
            let a = stream.next().await.unwrap().result.unwrap();
            let b = stream.next().await.unwrap().result.unwrap();
            (a, b)
        });
    assert!(matches!(a.outcomes[0], GateOutcome::Accepted { .. }));
    assert!(matches!(
        b.outcomes[0],
        GateOutcome::Rejected {
            error: ErrorCode::BusinessRuleViolation,
            ..
        }
    ));
    telemetry.record_reference_verdict(true);
    let metrics = telemetry.prometheus().unwrap();
    for sample in [
        "provider_duration_seconds_count 2",
        "gate_duration_seconds_count 2",
        "provider_errors_total{code=\"AI_RATE_LIMIT\"} 1",
        "cache_hits_total 1",
        "cache_misses_total 1",
        "retries_total 1",
        "accepted_records_total 1",
        "reference_correct_total 1",
        "rejected_records_total{code=\"AI_BUSINESS_RULE_VIOLATION\"} 1",
        "queue_depth 0",
        "queue_saturations_total 2",
        "usage_unknown_total 1",
        "input_tokens_total 17",
        "output_tokens_total 3",
        "observed_cost_pico_total{currency=\"EUR\"} 640",
    ] {
        assert!(
            metrics.contains(&format!("datamorph_ai_{sample}")),
            "{metrics}"
        );
    }
    let logs = logs.lock().unwrap();
    assert_eq!(logs.len(), 2);
    assert!(logs[0].contains("schema-v3"));
    assert!(
        logs.iter()
            .all(|line| !line.contains("synthetic-private") && !line.contains(EXACT))
    );
}

#[cfg(feature = "otel")]
#[test]
fn opentelemetry_exports_correlated_gate_and_provider_spans_without_payload() {
    use datamorph_ai_runtime::{Observability, ObservedProvider, Versions};
    use opentelemetry_sdk::trace::{SdkTracerProvider, SpanData, SpanExporter};

    #[derive(Debug, Clone, Default)]
    struct Capture(Arc<Mutex<Vec<SpanData>>>);
    impl SpanExporter for Capture {
        async fn export(&self, batch: Vec<SpanData>) -> opentelemetry_sdk::error::OTelSdkResult {
            self.0.lock().unwrap().extend(batch);
            Ok(())
        }
    }
    let capture = Capture::default();
    let provider = SdkTracerProvider::builder()
        .with_simple_exporter(capture.clone())
        .build();
    opentelemetry::global::set_tracer_provider(provider.clone());
    let telemetry = Arc::new(
        Observability::new(
            Versions::new("fixture-v1".into(), "prompt-v1".into(), "schema-v1".into()).unwrap(),
            None,
        )
        .unwrap(),
    );
    let mut registry = Registry::default();
    registry
        .register(
            "fixture".into(),
            Box::new(ObservedProvider::new(
                mock(&format!(r#"{{"total":{EXACT}}}"#)),
                Arc::clone(&telemetry),
            )),
        )
        .unwrap();
    let gate = Gate {
        registry: &registry,
        provider_id: "fixture",
        operation: Operation::Extract,
        output_schema: &schema(),
        write_fields: &["total".into()].into(),
        limits: limits(),
    };
    run_ready(gate.run_observed(
        &telemetry,
        BatchInput {
            batch_id: 3,
            records: vec![Record {
                id: 8,
                input: raw(r#"{"secret":"synthetic-payload"}"#),
            }],
            deadline: Instant::now() + Duration::from_secs(2),
        },
        |_, _| true,
    ))
    .unwrap();
    provider.force_flush().unwrap();
    let spans = capture.0.lock().unwrap();
    let parent = spans
        .iter()
        .find(|span| {
            span.name == "datamorph.ai.gate"
                && span
                    .attributes
                    .iter()
                    .any(|attr| attr.value.to_string() == "fixture-v1")
        })
        .unwrap();
    let child = spans
        .iter()
        .find(|span| {
            span.name == "datamorph.ai.provider"
                && span.parent_span_id == parent.span_context.span_id()
        })
        .unwrap();
    assert_eq!(child.parent_span_id, parent.span_context.span_id());
    assert_eq!(
        child.span_context.trace_id(),
        parent.span_context.trace_id()
    );
    let attributes = format!("{:?}", child.attributes);
    assert!(attributes.contains("schema-v1") && !attributes.contains("synthetic-payload"));
}
