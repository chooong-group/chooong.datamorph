#![cfg(feature = "ai-gate")]

use std::num::NonZeroU32;
use std::pin::pin;
use std::task::{Context, Poll, Waker};
use std::time::{Duration, Instant};

use rust::ai_gate::contract::{Limits, Operation, OutputSchema, Record, Registry};
use rust::ai_gate::{Gate, GateOutcome};
use serde_json::value::RawValue;

#[test]
fn core_rust_host_can_run_an_offline_gate_with_the_feature_enabled() {
    let records = NonZeroU32::MIN;
    let bytes = NonZeroU32::new(1_024).unwrap();
    let registry = Registry::from_offline_config(
        br#"{"version":"1","providers":[{"id":"fixture","backend":{"mock":{
            "capabilities":{"version":"1","operations":["classify"],"max_records":1},
            "output":{"category":"sample"}
        }}}]}"#,
        bytes,
        Default::default(),
    )
    .unwrap();
    let schema = OutputSchema::compile(
        RawValue::from_string(r#"{"type":"object","required":["category"]}"#.to_owned()).unwrap(),
        bytes,
    )
    .unwrap();
    let gate = Gate {
        registry: &registry,
        provider_id: "fixture",
        operation: Operation::Classify,
        output_schema: &schema,
        write_fields: &["category".to_owned()].into(),
        limits: Limits {
            max_records: records,
            max_request_bytes: bytes,
            max_response_bytes: bytes,
        },
    };
    let deadline = Instant::now() + Duration::from_secs(5);
    let mut call = pin!(gate.run(
        1,
        vec![Record {
            id: 2,
            input: RawValue::from_string("{}".to_owned()).unwrap()
        }],
        deadline,
        |_, _| true,
    ));
    let Poll::Ready(Ok(result)) = call.as_mut().poll(&mut Context::from_waker(Waker::noop()))
    else {
        panic!("offline gate must return a valid result")
    };
    let [GateOutcome::Accepted { id: 2, updates }] = result.outcomes.as_slice() else {
        panic!("expected an accepted update for the input record")
    };
    assert_eq!(updates["category"].get(), r#""sample""#);
}
