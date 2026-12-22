use std::future::Future;
use std::num::NonZeroU32;
use std::pin::pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};
use std::time::{Duration, Instant};

use datamorph_ai_contract::{
    Capabilities, ErrorCode, Limits, MockProvider, Operation, Outcome, OutputSchema,
    ProtocolVersion, Provider, RecordedExchange, RecordingProvider, RegistrationError, Registry,
    ReplayProvider, Request, Response,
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

fn mock(output: &str) -> MockProvider {
    MockProvider::new(
        Capabilities {
            version: ProtocolVersion::V1,
            operations: [Operation::Classify].into(),
            max_records: limits().max_records,
        },
        RawValue::from_string(output.to_owned()).unwrap(),
    )
    .unwrap()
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
    let mut request = Request::from_json(REQUEST, limits).unwrap();
    let exact = "99999999999999999999999999999.123456789";
    assert!(request.records[1].input.get().contains(exact));
    let schema = format!(
        r##"{{"$schema":"https://json-schema.org/draft/2020-12/schema","type":"object",
        "properties":{{"class":{{"enum":["synthetic"]}},"total":{{"$ref":"#/$defs/total"}}}},
        "$defs":{{"total":{{"type":"number","minimum":{exact},"maximum":{exact}}}}},
        "required":["class","total"],"additionalProperties":false}}"##
    );
    let schema = OutputSchema::compile(
        RawValue::from_string(schema).unwrap(),
        limits.max_request_bytes,
    )
    .unwrap();
    request.output_schema = schema.as_raw().to_owned();
    let output = format!(r#"{{"class":"synthetic","total":{exact}}}"#);
    let config = format!(
        r#"{{"version":"1","providers":[{{"id":"fixture","backend":{{"mock":{{
            "capabilities":{{"version":"1","operations":["classify"],"max_records":4}},
            "output":{output}
        }}}}}}]}}"#
    );
    let mut registry = Registry::from_offline_config(
        config.as_bytes(),
        limits.max_request_bytes,
        Default::default(),
    )
    .unwrap();
    assert_eq!(
        registry.register("fixture".to_owned(), Box::new(mock("{}"))),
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
        assert_eq!(
            schema.validate(&observed, limits.max_response_bytes),
            Ok(())
        );
    }
    let usage = decoded.usage.unwrap();
    assert_eq!((usage.input_tokens, usage.output_tokens), (0, 0));
    let raw = RawValue::from_string(output).unwrap();
    assert_eq!(
        schema.validate(&raw, NonZeroU32::new(1).unwrap()),
        Err(ErrorCode::BudgetExceeded)
    );

    for rejected in [
        r#"{"class":"synthetic","total":99999999999999999999999999999.123456788}"#.to_owned(),
        format!(r#"{{"class":"synthetic","total":{{"$serde_json::private::Number":"{exact}"}}}}"#),
        format!(r#"{{"class":"synthetic","total":{exact},"extra":null}}"#),
        r#"{"class":"synthetic"}"#.to_owned(),
    ] {
        let rejected = RawValue::from_string(rejected).unwrap();
        assert_eq!(
            schema.validate(&rejected, limits.max_response_bytes),
            Err(ErrorCode::SchemaViolation)
        );
    }
}

#[test]
fn offline_configuration_enforces_version_admission_and_budget() {
    let maximum = limits().max_request_bytes;
    for rejected in [
        r#"{"version":"2","providers":[]}"#,
        r#"{"version":"1","providers":[{"id":"fixture","backend":{"http":{}}}]}"#,
        r#"{"version":"1","providers":[{"id":"fixture","backend":{"replay":{"path":"recording.json"}}}]}"#,
        r#"{"version":"1","providers":[{"id":"fixture","backend":{"replay":{"secret_ref":"example"}}}]}"#,
        r#"{"version":"1","providers":[{"id":"../fixture","backend":{"replay":{}}}]}"#,
    ] {
        assert_eq!(
            Registry::from_offline_config(rejected.as_bytes(), maximum, Default::default()).err(),
            Some(ErrorCode::SecurityViolation)
        );
    }

    let empty = br#"{"version":"1","providers":[]}"#;
    assert_eq!(
        Registry::from_offline_config(empty, NonZeroU32::new(1).unwrap(), Default::default()).err(),
        Some(ErrorCode::BudgetExceeded)
    );
    assert_eq!(
        Registry::from_offline_config(empty, maximum, Default::default())
            .unwrap()
            .capabilities()
            .count(),
        0
    );
}

#[test]
fn host_rejects_invalid_schemas_before_provider_invocation() {
    let maximum = limits().max_request_bytes;
    for schema in [
        r#"{"$schema":"http://json-schema.org/draft-07/schema#"}"#,
        r#"{"$ref":"https://example.invalid/schema.json"}"#,
        r#"{"$ref":"file:///schema.json"}"#,
        r#"{"required":"field"}"#,
        r#"{"properties":{"field":{"type":"number","type":"string"}}}"#,
        r#"{"const":{"$serde_json::private::Number":"1"}}"#,
    ] {
        assert_eq!(
            OutputSchema::compile(RawValue::from_string(schema.to_owned()).unwrap(), maximum).err(),
            Some(ErrorCode::SchemaViolation)
        );
    }
    let schema = RawValue::from_string(r#"{"type":"object"}"#.to_owned()).unwrap();
    assert_eq!(
        OutputSchema::compile(schema, NonZeroU32::new(1).unwrap()).err(),
        Some(ErrorCode::BudgetExceeded)
    );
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
    registry
        .register("fixture".to_owned(), Box::new(mock("{}")))
        .unwrap();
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

#[test]
fn records_and_replays_an_exact_exchange_without_an_upstream_backend() {
    let limits = limits();
    let maximum = NonZeroU32::new(4096).unwrap();
    let mut request = Request::from_json(REQUEST, limits).unwrap();
    let fixture = mock(r#"{"exact":999999999999999999.001}"#);
    let capabilities = fixture.capabilities().clone();
    let captured = Arc::new(Mutex::new(Vec::new()));
    let sink = Arc::clone(&captured);
    let recording = RecordingProvider::new(fixture, move |exchange: &RecordedExchange| {
        exchange.write_to(&mut *sink.lock().unwrap(), maximum)
    });
    let mut registry = Registry::default();
    registry
        .register("record".to_owned(), Box::new(recording))
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    let live = ready(registry.invoke("record", &request, limits, deadline)).unwrap();
    // Drop the upstream provider before replay and decode the persisted exchange.
    drop(registry);
    let bytes = Arc::try_unwrap(captured).unwrap().into_inner().unwrap();
    let exchange = || RecordedExchange::from_reader(bytes.as_slice(), maximum, limits).unwrap();
    assert_eq!(
        ReplayProvider::new(
            capabilities.clone(),
            [exchange(), exchange()],
            limits,
            maximum
        )
        .err(),
        Some(ErrorCode::SecurityViolation)
    );
    let too_small = NonZeroU32::new(u32::try_from(bytes.len() - 1).unwrap()).unwrap();
    assert_eq!(
        RecordedExchange::from_reader(bytes.as_slice(), too_small, limits).err(),
        Some(ErrorCode::BudgetExceeded)
    );
    assert_eq!(
        ReplayProvider::new(capabilities.clone(), [exchange()], limits, too_small).err(),
        Some(ErrorCode::BudgetExceeded)
    );
    let provider =
        || ReplayProvider::new(capabilities.clone(), [exchange()], limits, maximum).unwrap();
    let config = br#"{"version":"1","providers":[{"id":"replay","backend":{"replay":{}}}]}"#;
    assert_eq!(
        Registry::from_offline_config(config, maximum, [("other".to_owned(), provider())].into())
            .err(),
        Some(ErrorCode::ProviderUnavailable)
    );
    let duplicate = br#"{"version":"1","providers":[
        {"id":"replay","backend":{"replay":{}}},{"id":"replay","backend":{"replay":{}}}
    ]}"#;
    assert_eq!(
        Registry::from_offline_config(
            duplicate,
            maximum,
            [("replay".to_owned(), provider())].into()
        )
        .err(),
        Some(ErrorCode::SecurityViolation)
    );
    let registry =
        Registry::from_offline_config(config, maximum, [("replay".to_owned(), provider())].into())
            .unwrap();
    let replayed = ready(registry.invoke("replay", &request, limits, deadline)).unwrap();
    assert_eq!(
        serde_json::to_vec(&live).unwrap(),
        serde_json::to_vec(&replayed).unwrap()
    );

    request.records[1].input = RawValue::from_string(r#"{"value":0}"#.to_owned()).unwrap();
    assert_eq!(
        ready(registry.invoke("replay", &request, limits, deadline)).err(),
        Some(ErrorCode::ProviderUnavailable)
    );
}

#[test]
fn recording_replays_a_provider_failure_and_surfaces_an_unsaved_exchange() {
    let request = Request::from_json(REQUEST, limits()).unwrap();
    let maximum = NonZeroU32::new(4096).unwrap();
    let limits = Limits {
        max_response_bytes: NonZeroU32::new(8).unwrap(),
        ..limits()
    };
    let fixture = mock(r#"{"value":"too wide"}"#);
    let capabilities = fixture.capabilities().clone();
    let captured = Arc::new(Mutex::new(Vec::new()));
    let sink = Arc::clone(&captured);
    let recording = RecordingProvider::new(fixture, move |exchange: &RecordedExchange| {
        exchange.write_to(&mut *sink.lock().unwrap(), maximum)
    });
    let deadline = Instant::now() + Duration::from_secs(5);
    assert_eq!(
        ready(recording.invoke(&request, limits, deadline)).err(),
        Some(ErrorCode::BudgetExceeded)
    );
    drop(recording);
    let bytes = Arc::try_unwrap(captured).unwrap().into_inner().unwrap();
    let exchange = RecordedExchange::from_reader(bytes.as_slice(), maximum, limits).unwrap();
    let replay = ReplayProvider::new(capabilities, [exchange], limits, maximum).unwrap();
    assert_eq!(
        ready(replay.invoke(&request, limits, deadline)).err(),
        Some(ErrorCode::BudgetExceeded)
    );
    let recording = RecordingProvider::new(mock("{}"), |exchange: &RecordedExchange| {
        exchange.write_to(std::io::sink(), NonZeroU32::new(1).unwrap())
    });
    assert_eq!(
        ready(recording.invoke(&request, self::limits(), deadline)).err(),
        Some(ErrorCode::BudgetExceeded)
    );
}
