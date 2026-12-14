use std::future::Future;
use std::num::NonZeroU32;
use std::pin::pin;
use std::task::{Context, Poll, Waker};
use std::time::{Duration, Instant};

use datamorph_ai_contract::{
    Capabilities, ErrorCode, Limits, MockProvider, Operation, Outcome, ProtocolVersion,
    RegistrationError, Registry, Request, Response,
};
use serde_json::value::RawValue;

const REQUEST: &[u8] = br#"{
  "version": "1", "operation": "classify", "batch_id": 13,
  "output_schema": {"type": "object"},
  "records": [
    {"id": 8, "input": {"value": null}},
    {"id": 2, "input": {"value": 99999999999999999999999999999.123456789}}
  ]
}"#;

fn limits() -> Limits {
    Limits {
        max_records: NonZeroU32::new(4).unwrap(),
        max_request_bytes: NonZeroU32::new(1024).unwrap(),
        max_response_bytes: NonZeroU32::new(512).unwrap(),
    }
}

fn mock(output: &str) -> Box<MockProvider> {
    Box::new(
        MockProvider::new(
            Capabilities {
                version: ProtocolVersion::V1,
                operations: [Operation::Classify].into(),
                max_records: limits().max_records,
            },
            RawValue::from_string(output.to_owned()).unwrap(),
        )
        .unwrap(),
    )
}

fn ready<T>(future: impl Future<Output = T>) -> T {
    let mut context = Context::from_waker(Waker::noop());
    match pin!(future).poll(&mut context) {
        Poll::Ready(value) => value,
        Poll::Pending => panic!("the mock must finish in the current poll"),
    }
}

#[test]
fn offline_provider_round_trip_preserves_ids_and_exact_payloads() {
    let limits = limits();
    let request = Request::from_json(REQUEST, limits).unwrap();
    let exact = "99999999999999999999999999999.123456789";
    assert!(request.records[1].input.get().contains(exact));
    let output = format!(r#"{{"class":"synthetic","total":{exact}}}"#);
    let mut registry = Registry::default();
    registry
        .register("fixture".to_owned(), mock(&output))
        .unwrap();
    assert_eq!(
        registry.register("fixture".to_owned(), mock("{}")),
        Err(RegistrationError::DuplicateId)
    );
    let (id, capabilities) = registry.capabilities().next().unwrap();
    assert_eq!(id, "fixture");
    assert!(capabilities.operations.contains(&Operation::Classify));

    let deadline = Instant::now() + Duration::from_secs(5);
    let response = ready(registry.invoke(id, &request, limits, deadline)).unwrap();
    let wire = serde_json::to_vec(&response).unwrap();
    let decoded = Response::from_json(&wire, &request, limits).unwrap();
    assert_eq!(
        decoded.outcomes.iter().map(Outcome::id).collect::<Vec<_>>(),
        [8, 2]
    );
    for outcome in decoded.outcomes {
        let Outcome::Success {
            output: observed, ..
        } = outcome
        else {
            panic!("expected successful result");
        };
        assert_eq!(observed.get(), output);
    }
    let usage = decoded.usage.unwrap();
    assert_eq!((usage.input_tokens, usage.output_tokens), (0, 0));
}

#[test]
fn wire_boundary_rejects_bad_versions_unknown_members_and_mismatched_results() {
    let request = Request::from_json(REQUEST, limits()).unwrap();
    let capabilities = br#"{"version":"1","operations":["classify","classify"],"max_records":4}"#;
    assert!(serde_json::from_slice::<Capabilities>(capabilities).is_err());
    for invalid in [
        br#"{"version":"2","operation":"classify","batch_id":13,"output_schema":{},"records":[{"id":8,"input":{}}]}"#.as_slice(),
        br#"{"version":"1","operation":"classify","batch_id":13,"output_schema":{},"tool_calling":true,"records":[{"id":8,"input":{}}]}"#.as_slice(),
    ] {
        assert_eq!(Request::from_json(invalid, limits()).err(), Some(ErrorCode::SecurityViolation));
    }
    let repeated = br#"{"version":"1","batch_id":13,"outcomes":[
        {"success":{"id":8,"output":{}}},
        {"failure":{"id":8,"error":"AI_MODEL_REFUSAL"}}
    ]}"#;
    assert_eq!(
        Response::from_json(repeated, &request, limits()).err(),
        Some(ErrorCode::BatchMismatch)
    );
    let reordered = br#"{"version":"1","batch_id":13,"outcomes":[
        {"failure":{"id":2,"error":"AI_MODEL_REFUSAL"}},
        {"success":{"id":8,"output":{}}}
    ]}"#;
    let accepted = Response::from_json(reordered, &request, limits()).unwrap();
    assert_eq!(
        accepted
            .outcomes
            .iter()
            .map(Outcome::id)
            .collect::<Vec<_>>(),
        [2, 8]
    );
    assert!(accepted.usage.is_none());
}

#[test]
fn nested_payloads_cannot_silently_overwrite_duplicate_fields() {
    let input = br#"{"version":"1","operation":"classify","batch_id":13,"output_schema":{},
        "records":[{"id":8,"input":{"facts":[{"amount":1,"\u0061mount":2}]}}]}"#;
    assert_eq!(
        Request::from_json(input, limits()).err(),
        Some(ErrorCode::SecurityViolation)
    );
    let request = Request::from_json(REQUEST, limits()).unwrap();
    let output = br#"{"version":"1","batch_id":13,"outcomes":[
        {"success":{"id":8,"output":{"category":{"code":"a","code":"b"}}}},
        {"success":{"id":2,"output":{}}}
    ]}"#;
    assert_eq!(
        Response::from_json(output, &request, limits()).err(),
        Some(ErrorCode::InvalidOutput)
    );
}

#[test]
fn registry_enforces_deadline_capabilities_and_mock_response_budget() {
    let mut request = Request::from_json(REQUEST, limits()).unwrap();
    let mut registry = Registry::default();
    registry.register("fixture".to_owned(), mock("{}")).unwrap();
    assert_eq!(
        ready(registry.invoke("fixture", &request, limits(), Instant::now())).err(),
        Some(ErrorCode::Timeout)
    );
    let deadline = Instant::now() + Duration::from_secs(5);
    request.operation = Operation::Extract;
    assert_eq!(
        ready(registry.invoke("fixture", &request, limits(), deadline)).err(),
        Some(ErrorCode::UnsupportedCapability)
    );
    request.operation = Operation::Classify;
    let limits = Limits {
        max_response_bytes: NonZeroU32::new(64).unwrap(),
        ..limits()
    };
    assert_eq!(
        ready(registry.invoke("fixture", &request, limits, deadline)).err(),
        Some(ErrorCode::BudgetExceeded)
    );
}
