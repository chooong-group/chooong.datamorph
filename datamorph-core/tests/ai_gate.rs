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

#[cfg(unix)]
#[test]
fn file_plan_publishes_ai_updates_and_diagnostics_and_resumes_provider_calls() {
    use std::fs;
    use std::sync::{Arc, Mutex};

    use rust::ai_gate::contract::{
        Capabilities, CheckpointProvider, MockProvider, ProtocolVersion, RecordedExchange,
        RecordingProvider,
    };
    use rust::ai_gate::{AiTextStep, FileCheckpointStore};
    use rust::execution::{FilePipeline, PublicationManifest};
    use rust::native_plugins::NativePlugins;
    use serde_json::{Value, json};

    let root = tempfile::tempdir().unwrap();
    let folder = root.path().canonicalize().unwrap();
    let checkpoints = folder.join("checkpoints");
    fs::create_dir(&checkpoints).unwrap();
    rust::publication::secure_staging_directory(&checkpoints).unwrap();
    fs::write(
        folder.join("input.ndjson"),
        concat!(
            "{\"name\":\"first\",\"private\":\"local-only\"}\n",
            "{\"name\":\"second\",\"private\":\"local-only\"}\n"
        ),
    )
    .unwrap();
    let bytes = NonZeroU32::new(1_024).unwrap();
    let limits = Limits {
        max_request_bytes: bytes,
        max_response_bytes: bytes,
        max_records: NonZeroU32::MIN,
    };
    let calls = Arc::new(Mutex::new(Vec::new()));
    let plugins = NativePlugins::default();
    let pipeline = |batch_rows, manifest| {
        let config = json!({
            "schema_version": 1,
            "source": {"format": "ndjson", "path": "input.ndjson", "schema": [
                {"name": "name", "dtype": "String"}, {"name": "private", "dtype": "String"}
            ]},
            "steps": [
                {"id": "upper", "plugin": "core.text.upper", "inputs": {"value": "name"}, "output": "name"},
                {"id": "classify", "plugin": "ai.text", "inputs": {"value": "name"}, "output": "category"}
            ],
            "sink": {"format": "ndjson", "path": "result.ndjson"},
            "error_handling": {"action": "reject_row", "include_raw_value": true,
                "sink": {"format": "ndjson", "path": "errors.ndjson"}},
            "publication": {"manifest": manifest},
            "execution": {"budgets": {"max_batch_rows": batch_rows}}
        });
        FilePipeline::from_json(&serde_json::to_vec(&config).unwrap(), &folder, None).unwrap()
    };
    assert!(pipeline(1, "unused.json").compile(&plugins).is_err());
    for (batch_rows, manifest) in [(1, "first.json"), (2, "resume.json")] {
        let provider = MockProvider::new(
            Capabilities {
                version: ProtocolVersion::V1,
                operations: [Operation::Classify].into(),
                max_records: limits.max_records,
            },
            RawValue::from_string(r#"{"category":"approved"}"#.to_owned()).unwrap(),
        )
        .unwrap();
        let captured = Arc::clone(&calls);
        let provider = RecordingProvider::new(provider, move |exchange: &RecordedExchange| {
            let mut wire = Vec::new();
            exchange.write_to(&mut wire, bytes)?;
            captured
                .lock()
                .unwrap()
                .push(serde_json::from_slice::<Value>(&wire).unwrap());
            Ok(())
        });
        let mut registry = Registry::default();
        registry
            .register(
                "offline".to_owned(),
                Box::new(CheckpointProvider::new(
                    provider,
                    FileCheckpointStore::open(&checkpoints, limits, bytes).unwrap(),
                )),
            )
            .unwrap();
        let step = AiTextStep {
            registry: Arc::new(registry),
            provider_id: "offline".to_owned(),
            operation: Operation::Classify,
            schema: OutputSchema::compile(
                RawValue::from_string(r#"{"type":"object","required":["category"],"properties":{"category":{"type":"string"}}}"#.to_owned()).unwrap(),
                bytes,
            ).unwrap(),
            input_column: "name".to_owned(),
            output_column: "category".to_owned(),
            limits,
            timeout: Duration::from_secs(5),
            business_rules: Box::new(|id, _| id == 0),
        };
        let plan = pipeline(batch_rows, manifest)
            .compile_with_ai(&plugins, [("classify".to_owned(), step)].into())
            .unwrap();
        assert!(!folder.join(manifest).exists());
        let report = plan.run_published().unwrap();
        assert_eq!(report.report.output_rows, 1);
        assert_eq!(report.report.rejected_rows, 1);
        let result: Value =
            serde_json::from_str(&fs::read_to_string(report.output_file).unwrap()).unwrap();
        assert_eq!(
            result,
            json!({"name": "FIRST", "private": "local-only", "category": "approved"})
        );
        let error: Value =
            serde_json::from_str(&fs::read_to_string(report.error_file.unwrap()).unwrap()).unwrap();
        assert_eq!(error["record_index"], 1);
        assert_eq!(error["code"], "AI_BUSINESS_RULE_VIOLATION");
        assert!(error["raw_value"].is_null());
        PublicationManifest::recover(&report.manifest_file.unwrap()).unwrap();
    }

    let calls = calls.lock().unwrap();
    assert_eq!(calls.len(), 2);
    for (id, name) in ["FIRST", "SECOND"].into_iter().enumerate() {
        let request = &calls[id]["request"];
        assert_eq!(request["batch_id"], id);
        assert_eq!(
            request["records"],
            json!([{"id": id, "input": {"name": name}}])
        );
    }
}
