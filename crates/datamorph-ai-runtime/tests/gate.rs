use std::collections::BTreeSet;
use std::future::Future;
use std::num::NonZeroU32;
use std::pin::pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};
use std::time::{Duration, Instant};

use datamorph_ai_contract::{
    Capabilities, ErrorCode, Limits, MockProvider, Operation, OutputSchema, ProtocolVersion,
    Provider, Record, RecordedExchange, RecordingProvider, Registry, ReplayProvider,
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
