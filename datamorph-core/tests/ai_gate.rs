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

#[cfg(unix)]
#[test]
fn file_checkpoints_resume_a_gate_and_preserve_pending_claims() {
    use std::os::unix::fs::symlink;
    use std::thread;

    use rust::ai_gate::FileCheckpointStore;
    use rust::ai_gate::contract::{
        Capabilities, CheckpointClaim, CheckpointProvider, CheckpointStore, ErrorCode,
        MockProvider, ProtocolVersion,
    };

    let root = tempfile::tempdir().unwrap();
    let directory = root.path().canonicalize().unwrap();
    rust::publication::secure_staging_directory(&directory).unwrap();
    let bytes = NonZeroU32::new(1_024).unwrap();
    let limits = Limits {
        max_records: NonZeroU32::MIN,
        max_request_bytes: bytes,
        max_response_bytes: bytes,
    };
    let open = || FileCheckpointStore::open(&directory, limits, bytes).unwrap();
    let schema = OutputSchema::compile(
        RawValue::from_string(r#"{"type":"object","required":["category"]}"#.to_owned()).unwrap(),
        bytes,
    )
    .unwrap();
    let run = |batch_id, value| {
        let provider = MockProvider::new(
            Capabilities {
                version: ProtocolVersion::V1,
                operations: [Operation::Classify].into(),
                max_records: limits.max_records,
            },
            RawValue::from_string(format!(r#"{{"category":"{value}"}}"#)).unwrap(),
        )
        .unwrap();
        let mut registry = Registry::default();
        registry
            .register(
                "fixture".to_owned(),
                Box::new(CheckpointProvider::new(provider, open())),
            )
            .unwrap();
        let gate = Gate {
            registry: &registry,
            provider_id: "fixture",
            operation: Operation::Classify,
            output_schema: &schema,
            write_fields: &["category".to_owned()].into(),
            limits,
        };
        let mut call = pin!(gate.run(
            batch_id,
            vec![Record {
                id: 2,
                input: RawValue::from_string("{}".to_owned()).unwrap(),
            }],
            Instant::now() + Duration::from_secs(5),
            |_, _| true,
        ));
        let Poll::Ready(result) = call.as_mut().poll(&mut Context::from_waker(Waker::noop()))
        else {
            panic!("offline gate must finish in the current poll");
        };
        result
    };
    for (batch_id, upstream, expected) in [(1, "saved", "saved"), (1, "live", "saved")] {
        let result = run(batch_id, upstream).unwrap();
        let [GateOutcome::Accepted { id: 2, updates }] = result.outcomes.as_slice() else {
            panic!("expected an accepted update for the input record");
        };
        assert_eq!(updates["category"].get(), format!(r#""{expected}""#));
    }

    let claims = thread::scope(|scope| {
        let first = scope.spawn(|| open().claim(2).unwrap());
        let second = scope.spawn(|| open().claim(2).unwrap());
        (first.join().unwrap(), second.join().unwrap())
    });
    assert!(matches!(
        claims,
        (CheckpointClaim::Fresh, CheckpointClaim::Pending)
            | (CheckpointClaim::Pending, CheckpointClaim::Fresh)
    ));
    assert_eq!(run(2, "live").err(), Some(ErrorCode::AmbiguousResult));

    symlink(directory.join("1.json"), directory.join("3.json")).unwrap();
    assert_eq!(run(3, "live").err(), Some(ErrorCode::SecurityViolation));
}
