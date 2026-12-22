use std::collections::BTreeSet;
use std::future::{Future, pending, poll_fn};
use std::num::NonZeroU32;
use std::pin::pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::task::{Context, Poll, Wake, Waker};
use std::time::{Duration, Instant};

use datamorph_ai_contract::{
    Capabilities, ErrorCode, Limits, MockProvider, Operation, OutputSchema, ProtocolVersion,
    Provider, ProviderFuture, Record, RecordedExchange, RecordingProvider, Registry,
    ReplayProvider, Request,
};
use datamorph_ai_runtime::{Gate, GateOutcome};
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
