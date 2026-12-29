#![cfg(feature = "ai-gate")]

use std::num::NonZeroU32;
use std::pin::pin;
use std::task::{Context, Poll, Waker};
use std::time::{Duration, Instant};

use rust::ai_gate::contract::{Limits, Operation, OutputSchema, Record, Registry};
use rust::ai_gate::{Gate, GateOutcome};
use serde_json::value::RawValue;

#[test]
fn native_cli_binds_offline_ai_steps_only_with_matching_host_approval() {
    use std::{fs, process::Command};

    use serde_json::{Value, json};

    let root = tempfile::tempdir().unwrap();
    let directory = root.path();
    let pipeline = include_bytes!("../../examples/native-ai/pipeline.json");
    let host = include_bytes!("../../examples/native-ai/host.json");
    fs::write(directory.join("pipeline.json"), pipeline).unwrap();
    fs::write(directory.join("host.json"), host).unwrap();
    fs::write(
        directory.join("input.ndjson"),
        include_bytes!("../../examples/native-ai/input.ndjson"),
    )
    .unwrap();
    let invoke = |args: &[&str]| {
        Command::new(env!("CARGO_BIN_EXE_datamorph-native"))
            .current_dir(directory)
            .env("PATH", "")
            .args(args)
            .output()
            .unwrap()
    };
    let invoke_host = |command| invoke(&[command, "pipeline.json", "--ai-config", "host.json"]);
    assert!(!invoke(&["run", "pipeline.json"]).status.success());

    let mut unapproved: Value = serde_json::from_slice(pipeline).unwrap();
    unapproved["steps"][0]["inputs"]["value"] = json!("internal_note");
    fs::write(directory.join("pipeline.json"), unapproved.to_string()).unwrap();
    assert!(!invoke_host("run").status.success());
    assert!(!directory.join("result.ndjson").exists());
    fs::write(directory.join("pipeline.json"), pipeline).unwrap();

    let mut invalid_host: Value = serde_json::from_slice(host).unwrap();
    invalid_host["steps"][0]["unknown"] = json!("redacted-fixture");
    fs::write(directory.join("host.json"), invalid_host.to_string()).unwrap();
    let denied = invoke_host("run");
    assert_eq!(denied.status.code(), Some(2));
    let stderr = String::from_utf8_lossy(&denied.stderr);
    assert!(stderr.contains("CONFIGURATION_ERROR"));
    assert!(!stderr.contains("redacted-fixture"));
    assert!(!directory.join("result.ndjson").exists());
    fs::write(directory.join("host.json"), host).unwrap();

    let validation = invoke_host("validate");
    assert!(validation.status.success(), "{:?}", validation);
    let schema: Value = serde_json::from_slice(&validation.stdout).unwrap();
    assert_eq!(schema["output_schema"]["category"], "String");
    assert_eq!(schema["output_schema"]["quantity"], "UInt64");
    let explained = invoke_host("explain");
    assert!(explained.status.success(), "{:?}", explained);
    let explanation: Value = serde_json::from_slice(&explained.stdout).unwrap();
    assert!(explanation["plan"].as_str().unwrap().contains("ai.column"));
    assert!(!directory.join("result.ndjson").exists());

    let mut observed_host: Value = serde_json::from_slice(host).unwrap();
    observed_host["steps"][0]["log_versions"] = json!({
        "model": "fixture-v1", "prompt": "classification-v2", "schema": "category-v1"
    });
    fs::write(directory.join("host.json"), observed_host.to_string()).unwrap();
    let result = invoke_host("run");
    assert!(result.status.success(), "{:?}", result);
    let logs = std::str::from_utf8(&result.stderr).unwrap();
    let event: Value = serde_json::from_str(logs.trim()).unwrap();
    assert_eq!(event["versions"]["schema"], "category-v1");
    assert_eq!(event["accepted"], 1);
    assert!(!logs.contains("Kept in the file pipeline"));
    assert!(!logs.contains("sample"));
    let row: Value =
        serde_json::from_slice(&fs::read(directory.join("result.ndjson")).unwrap()).unwrap();
    assert_eq!(row["category"], "sample");
    assert_eq!(row["quantity"], u64::MAX);
    assert_eq!(row["internal_note"], "Kept in the file pipeline");
}

#[test]
fn standard_profiles_publish_all_operations_and_reject_unapproved_routes_and_overwrites() {
    use std::{fs, path::Path, process::Command};

    use serde_json::{Value, json};

    let root = tempfile::tempdir().unwrap();
    let directory = root.path();
    let mut pipeline: Value = serde_json::from_slice(include_bytes!(
        "../../examples/native-ai/standard/pipeline.json"
    ))
    .unwrap();
    let host = include_bytes!("../../examples/native-ai/standard/host.json");
    fs::write(directory.join("pipeline.json"), pipeline.to_string()).unwrap();
    fs::write(directory.join("host.json"), host).unwrap();
    fs::write(
        directory.join("input.ndjson"),
        include_bytes!("../../examples/native-ai/standard/input.ndjson"),
    )
    .unwrap();
    let invoke = |directory: &Path, command| {
        Command::new(env!("CARGO_BIN_EXE_datamorph-native"))
            .current_dir(directory)
            .env("PATH", "")
            .args([command, "pipeline.json", "--ai-config", "host.json"])
            .output()
            .unwrap()
    };

    let result = invoke(directory, "run");
    assert!(result.status.success(), "{result:?}");
    let original_result = fs::read(directory.join("result.ndjson")).unwrap();
    let row: Value = serde_json::from_slice(&original_result).unwrap();
    assert_eq!(row["category"], "lighting");
    let extracted: std::collections::BTreeMap<String, Box<RawValue>> =
        serde_json::from_str(row["extracted"].as_str().unwrap()).unwrap();
    assert_eq!(extracted["amount"].get(), "9007199254740993.00000000001");
    assert_eq!(
        serde_json::from_str::<Value>(row["enrichment"].as_str().unwrap()).unwrap(),
        json!({"use": "workbench"})
    );
    assert_eq!(row["canonical_code"], "LAMP-17");
    assert_eq!(row["plausible"], true);
    assert_eq!(
        serde_json::from_str::<Value>(row["repair_proposal"].as_str().unwrap()).unwrap(),
        json!({"code": "LAMP-17"})
    );
    assert_eq!(
        serde_json::from_str::<Value>(row["mapping"].as_str().unwrap()).unwrap(),
        json!({"title": "description", "ref": null})
    );
    assert_eq!(row["route_decision"], "lighting-review");
    assert_eq!(row["translated"], "Werkstattlampe");
    assert_eq!(row["anomalous"], Value::Null);
    assert_eq!(row["master_id"], "SKU-17");
    assert_eq!(row["short_title"], "Lamp");
    assert_eq!(row["code"], "lamp 17");
    assert_eq!(row["internal_note"], "Local-only example field");
    assert!(
        fs::read(directory.join("errors.ndjson"))
            .unwrap()
            .is_empty()
    );

    let indexed_host: Value = serde_json::from_slice(host).unwrap();
    let route = indexed_host["steps"]
        .as_array()
        .unwrap()
        .iter()
        .position(|step| step["id"] == "route")
        .unwrap();
    let provider = indexed_host["registry"]["providers"]
        .as_array()
        .unwrap()
        .iter()
        .position(|entry| entry["id"] == "route")
        .unwrap();
    let repair = indexed_host["steps"]
        .as_array()
        .unwrap()
        .iter()
        .position(|step| step["id"] == "repair")
        .unwrap();
    let mut overwritten = indexed_host.clone();
    overwritten["steps"][repair]["output_column"] = json!("code");
    overwritten["steps"][repair]["profile"]["repair"]["output_schema"] = json!({
        "type": "object", "properties": {"code": {"type": "string"}},
        "required": ["code"], "additionalProperties": false
    });
    pipeline["steps"][repair]["output"] = json!("code");
    fs::write(directory.join("pipeline.json"), pipeline.to_string()).unwrap();
    fs::write(directory.join("host.json"), overwritten.to_string()).unwrap();
    assert!(!invoke(directory, "validate").status.success());

    let mut ambiguous = indexed_host.clone();
    ambiguous["steps"][route]["operation"] = json!("route");
    ambiguous["steps"][route]["output_schema"] = json!({"type": "object"});
    pipeline["steps"][repair]["output"] = json!("repair_proposal");
    fs::write(directory.join("pipeline.json"), pipeline.to_string()).unwrap();
    fs::write(directory.join("host.json"), ambiguous.to_string()).unwrap();
    assert!(!invoke(directory, "validate").status.success());
    assert_eq!(
        fs::read(directory.join("result.ndjson")).unwrap(),
        original_result
    );

    let mut forged = indexed_host;
    forged["registry"]["providers"][provider]["backend"]["mock"]["output"]["route_decision"] =
        json!("unapproved-admin-route");
    pipeline["sink"]["path"] = json!("rejected.ndjson");
    pipeline["error_handling"]["sink"]["path"] = json!("rejection.ndjson");
    pipeline["error_handling"]["include_raw_value"] = json!(true);
    fs::write(directory.join("pipeline.json"), pipeline.to_string()).unwrap();
    fs::write(directory.join("host.json"), forged.to_string()).unwrap();
    let result = invoke(directory, "run");
    assert!(result.status.success(), "{result:?}");
    assert!(
        fs::read(directory.join("rejected.ndjson"))
            .unwrap()
            .is_empty()
    );
    let diagnostics = fs::read_to_string(directory.join("rejection.ndjson")).unwrap();
    let diagnostic: Value = serde_json::from_str(&diagnostics).unwrap();
    assert_eq!(diagnostic["record_index"], 0);
    assert_eq!(diagnostic["code"], "AI_SCHEMA_VIOLATION");
    assert!(!diagnostics.contains("unapproved-admin-route"));
    assert!(!diagnostics.contains("Local-only example field"));
    assert_eq!(
        fs::read(directory.join("result.ndjson")).unwrap(),
        original_result
    );
}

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

#[test]
fn file_plan_round_trips_typed_ai_columns_and_rejects_integer_overflow() {
    use std::{collections::BTreeMap, fs, sync::Arc};

    use rust::ai_gate::contract::{
        Capabilities, Outcome, ProtocolVersion, Provider, ProviderFuture, Request, Response,
    };
    use rust::ai_gate::{AiColumnType, AiTextStep};
    use rust::execution::FilePipeline;
    use rust::native_plugins::NativePlugins;
    use serde_json::{Value, json, value::to_raw_value};

    struct Echo(Capabilities);

    impl Provider for Echo {
        fn capabilities(&self) -> &Capabilities {
            &self.0
        }

        fn invoke<'a>(&'a self, request: &'a Request, _: Limits, _: Instant) -> ProviderFuture<'a> {
            Box::pin(async move {
                let [record] = request.records.as_slice() else {
                    panic!("expected exactly one record");
                };
                let values: BTreeMap<String, Box<RawValue>> =
                    serde_json::from_str(record.input.get()).unwrap();
                assert_eq!(values.len(), 1);
                let (column, mut value) = values.into_iter().next().unwrap();
                match (column.as_str(), record.id) {
                    ("quantity", 0) => assert_eq!(value.get(), "18446744073709551615"),
                    ("quantity", 2) => {
                        value = RawValue::from_string("18446744073709551616".to_owned()).unwrap();
                    }
                    ("signed", 0) => assert_eq!(value.get(), "-9223372036854775808"),
                    ("flag", 0) => assert_eq!(value.get(), "true"),
                    ("quantity" | "signed" | "flag", 1) => assert_eq!(value.get(), "null"),
                    _ => panic!("unexpected field or record: {column} {}", record.id),
                }
                let output =
                    to_raw_value(&BTreeMap::from([(format!("{column}_ai"), value)])).unwrap();
                Ok(Response {
                    version: request.version,
                    batch_id: request.batch_id,
                    outcomes: vec![Outcome::Success {
                        id: record.id,
                        output,
                    }],
                    usage: None,
                })
            })
        }
    }

    let root = tempfile::tempdir().unwrap();
    fs::write(
        root.path().join("input.ndjson"),
        concat!(
            "{\"quantity\":18446744073709551615,\"signed\":-9223372036854775808,\"flag\":true,\"local\":\"private\"}\n",
            "{\"quantity\":null,\"signed\":null,\"flag\":null,\"local\":\"private\"}\n",
            "{\"quantity\":1,\"signed\":-1,\"flag\":false,\"local\":\"private\"}\n",
        ),
    ).unwrap();
    let bytes = NonZeroU32::new(1_024).unwrap();
    let limits = Limits {
        max_request_bytes: bytes,
        max_response_bytes: bytes,
        max_records: NonZeroU32::MIN,
    };
    let mut registry = Registry::default();
    registry
        .register(
            "echo".to_owned(),
            Box::new(Echo(Capabilities {
                version: ProtocolVersion::V1,
                operations: [Operation::Extract].into(),
                max_records: limits.max_records,
            })),
        )
        .unwrap();
    let registry = Arc::new(registry);
    let mut steps = Vec::new();
    let mut bindings = BTreeMap::new();
    for (column, dtype, json_type) in [
        ("quantity", AiColumnType::UInt64, "integer"),
        ("signed", AiColumnType::Int64, "integer"),
        ("flag", AiColumnType::Boolean, "boolean"),
    ] {
        let output = format!("{column}_ai");
        let schema = json!({
            "type": "object",
            "required": [output],
            "properties": {(output.clone()): {"type": [json_type, "null"]}}
        });
        steps.push(json!({
            "id": column, "plugin": "ai.column", "inputs": {"value": column}, "output": output
        }));
        let binding = AiTextStep {
            registry: Arc::clone(&registry),
            provider_id: "echo".to_owned(),
            operation: Operation::Extract,
            schema: OutputSchema::compile(to_raw_value(&schema).unwrap(), bytes).unwrap(),
            input_column: column.to_owned(),
            output_column: output,
            limits,
            timeout: Duration::from_secs(5),
            business_rules: Box::new(|_, _| true),
        };
        bindings.insert(column.to_owned(), binding.with_output_type(dtype));
    }
    let config = json!({
        "schema_version": 1,
        "source": {"format": "ndjson", "path": "input.ndjson", "schema": [
            {"name": "quantity", "dtype": "UInt64"}, {"name": "signed", "dtype": "Int64"},
            {"name": "flag", "dtype": "Boolean"}, {"name": "local", "dtype": "String"}
        ]},
        "steps": steps,
        "sink": {"format": "ndjson", "path": "result.ndjson"},
        "error_handling": {"action": "reject_row", "include_raw_value": true,
            "sink": {"format": "ndjson", "path": "errors.ndjson"}}
    });
    let plan = FilePipeline::from_json(&serde_json::to_vec(&config).unwrap(), root.path(), None)
        .unwrap()
        .compile_with_ai_columns(&NativePlugins::default(), bindings)
        .unwrap();
    let result = plan.run_published().unwrap();
    assert_eq!(
        (result.report.output_rows, result.report.rejected_rows),
        (2, 1)
    );
    let output = fs::read_to_string(result.output_file).unwrap();
    let rows: Vec<Value> = output
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(rows[0]["quantity_ai"], u64::MAX);
    assert_eq!(rows[0]["signed_ai"], i64::MIN);
    assert_eq!(rows[0]["flag_ai"], true);
    for column in ["quantity_ai", "signed_ai", "flag_ai"] {
        assert_eq!(rows[1].get(column), Some(&Value::Null));
    }
    let diagnostic: Value =
        serde_json::from_str(&fs::read_to_string(result.error_file.unwrap()).unwrap()).unwrap();
    assert_eq!(diagnostic["record_index"], 2);
    assert_eq!(diagnostic["code"], "AI_INVALID_OUTPUT");
    assert_eq!(diagnostic["raw_value"], Value::Null);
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
    let expired = open().with_resume_deadline(std::time::UNIX_EPOCH);
    assert!(matches!(
        expired.claim(1),
        Err(ErrorCode::SecurityViolation)
    ));
    assert!(matches!(
        expired.claim(4),
        Err(ErrorCode::SecurityViolation)
    ));
    assert!(!directory.join("4.json").exists());
}

#[cfg(unix)]
mod file_pipeline {
    use std::fs;
    use std::os::unix::process::ExitStatusExt;
    use std::path::Path;
    use std::process::Command;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Mutex};

    use rust::ai_gate::contract::{
        Capabilities, CheckpointProvider, ErrorCode, MockProvider, ProtocolVersion,
        RecordedExchange, RecordingProvider,
    };
    use rust::ai_gate::{AiIssueSinks, AiTextStep, FileCheckpointStore, IssueDestination};
    use rust::execution::{FilePipeline, FilePlan, FileReport, PublicationManifest};
    use rust::native_plugins::NativePlugins;
    use serde_json::{Value, json};

    use super::{Duration, Limits, NonZeroU32, Operation, OutputSchema, RawValue, Registry};

    fn fixture_directory() -> tempfile::TempDir {
        let root = tempfile::tempdir().unwrap();
        let checkpoints = root.path().join("checkpoints");
        fs::create_dir(&checkpoints).unwrap();
        rust::publication::secure_staging_directory(&checkpoints).unwrap();
        fs::write(
            root.path().join("input.ndjson"),
            concat!(
                "{\"name\":\"first@example.test\",\"private\":\"local-only\"}\n",
                "{\"name\":\"second\",\"private\":\"local-only\"}\n"
            ),
        )
        .unwrap();
        root
    }

    fn pipeline(folder: &Path, batch_rows: usize, manifest: &str) -> FilePipeline {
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
        FilePipeline::from_json(&serde_json::to_vec(&config).unwrap(), folder, None).unwrap()
    }

    const WIRE_BYTES: NonZeroU32 = NonZeroU32::new(1_024).unwrap();

    fn bind(
        folder: &Path,
        batch_rows: usize,
        manifest: &str,
        record_call: impl Fn(&RecordedExchange) -> Result<(), ErrorCode> + Send + Sync + 'static,
    ) -> FilePlan {
        bind_pipeline(folder, pipeline(folder, batch_rows, manifest), record_call)
    }

    fn bind_pipeline(
        folder: &Path,
        pipeline: FilePipeline,
        record_call: impl Fn(&RecordedExchange) -> Result<(), ErrorCode> + Send + Sync + 'static,
    ) -> FilePlan {
        let limits = Limits {
            max_request_bytes: WIRE_BYTES,
            max_response_bytes: WIRE_BYTES,
            max_records: NonZeroU32::MIN,
        };
        let provider = MockProvider::new(
            Capabilities {
                version: ProtocolVersion::V1,
                operations: [Operation::Classify].into(),
                max_records: limits.max_records,
            },
            RawValue::from_string(r#"{"category":"approved"}"#.to_owned()).unwrap(),
        )
        .unwrap();
        let provider = RecordingProvider::new(provider, record_call);
        let mut registry = Registry::default();
        registry
            .register(
                "offline".to_owned(),
                Box::new(CheckpointProvider::new(
                    provider,
                    FileCheckpointStore::open(&folder.join("checkpoints"), limits, WIRE_BYTES)
                        .unwrap(),
                )),
            )
            .unwrap();
        let step = AiTextStep {
            registry: Arc::new(registry),
            provider_id: "offline".to_owned(),
            operation: Operation::Classify,
            schema: OutputSchema::compile(
                RawValue::from_string(r#"{"type":"object","required":["category"],"properties":{"category":{"type":"string"}}}"#.to_owned()).unwrap(),
                WIRE_BYTES,
            ).unwrap(),
            input_column: "name".to_owned(),
            output_column: "category".to_owned(),
            limits,
            timeout: Duration::from_secs(5),
            business_rules: Box::new(|id, _| id == 0),
        };
        pipeline
            .compile_with_ai_columns(
                &NativePlugins::default(),
                [(
                    "classify".to_owned(),
                    rust::ai_gate::AiColumnStep::from(step).with_pii_mask(),
                )]
                .into(),
            )
            .unwrap()
    }

    #[test]
    fn file_plan_routes_and_verifies_all_ai_issue_artifacts() {
        let root = fixture_directory();
        let folder = root.path().canonicalize().unwrap();
        let source = folder.join("input.ndjson");
        fs::write(
            &source,
            concat!(
                "{\"name\":\"first\",\"private\":\"retained\"}\n",
                "{\"name\":\"second\",\"private\":\"review-original\"}\n",
                "{\"name\":\"third\",\"private\":\"quarantine-original\"}\n",
                "{\"name\":\"fourth\",\"private\":\"error-original\"}\n",
            ),
        )
        .unwrap();
        let issue_sinks = |review: &str| AiIssueSinks {
            review: review.to_owned(),
            quarantine: "quarantine.ndjson".to_owned(),
            select: Box::new(|event| match event.record_index {
                1 => IssueDestination::Review,
                2 => IssueDestination::Quarantine,
                _ => IssueDestination::Error,
            }),
        };
        assert!(
            bind(&folder, 2, "latest.json", |_| Ok(()))
                .with_ai_issue_sinks(issue_sinks("ERRORS.NDJSON"))
                .is_err()
        );
        let plan = bind(&folder, 2, "latest.json", |_| Ok(()))
            .with_ai_issue_sinks(issue_sinks("review.ndjson"))
            .unwrap();
        let report = plan.run_published().unwrap();
        assert_eq!(
            (report.report.output_rows, report.report.rejected_rows),
            (1, 3)
        );
        let manifest_path = report.manifest_file.unwrap();
        let manifest = PublicationManifest::recover(&manifest_path).unwrap();
        assert_eq!(manifest.schema_version, 2);
        assert_eq!(manifest.report.error_count, 3);
        let review = report.review_file.unwrap();
        let quarantine = report.quarantine_file.unwrap();
        let errors = report.error_file.unwrap();
        let output = report.output_file;
        let originals: Vec<Value> = fs::read_to_string(source)
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        for (path, expected_index, expected_original) in [
            (&review, 1, "review-original"),
            (&quarantine, 2, "quarantine-original"),
            (&errors, 3, "error-original"),
        ] {
            assert_eq!(path.parent(), output.parent());
            let line = fs::read_to_string(path).unwrap();
            let event: Value = serde_json::from_str(&line).unwrap();
            let index = usize::try_from(event["record_index"].as_u64().unwrap()).unwrap();
            assert_eq!(index, expected_index);
            assert_eq!(event["code"], "AI_BUSINESS_RULE_VIOLATION");
            assert_eq!(originals[index]["private"], expected_original);
            assert!(!line.contains(expected_original));
            assert!(event["raw_value"].is_null());
        }

        let mut bounded = pipeline(&folder, 2, "bounded.json");
        bounded.limits.output_bytes = Some(
            u128::from(fs::metadata(output).unwrap().len())
                + u128::from(fs::metadata(errors).unwrap().len()),
        );
        let bounded = bind_pipeline(&folder, bounded, |_| Ok(()))
            .with_ai_issue_sinks(issue_sinks("review.ndjson"))
            .unwrap();
        assert!(matches!(
            bounded.run_published(),
            Err(rust::execution::ExecutionError::Component(error))
                if error.is::<rust::run_budget::RunBudgetError>()
        ));
        assert!(!folder.join("bounded.json").exists());
        fs::write(quarantine, b"tampered").unwrap();
        assert!(PublicationManifest::recover(&manifest_path).is_err());
    }

    fn check_publication(report: FileReport, expected_error: ErrorCode) {
        assert_eq!(report.report.output_rows, 1);
        assert_eq!(report.report.rejected_rows, 1);
        let result: Value =
            serde_json::from_str(&fs::read_to_string(report.output_file).unwrap()).unwrap();
        assert_eq!(
            result,
            json!({"name": "FIRST@EXAMPLE.TEST", "private": "local-only", "category": "approved"})
        );
        let error: Value =
            serde_json::from_str(&fs::read_to_string(report.error_file.unwrap()).unwrap()).unwrap();
        assert_eq!(error["record_index"], 1);
        assert_eq!(error["code"], json!(expected_error));
        assert!(error["raw_value"].is_null());
        PublicationManifest::recover(&report.manifest_file.unwrap()).unwrap();
    }

    #[test]
    fn file_plan_publishes_ai_updates_and_diagnostics_and_resumes_provider_calls() {
        let root = fixture_directory();
        let folder = root.path().canonicalize().unwrap();
        assert!(
            pipeline(&folder, 1, "unused.json")
                .compile(&NativePlugins::default())
                .is_err()
        );
        let calls = Arc::new(Mutex::new(Vec::new()));
        for (batch_rows, manifest) in [(1, "first.json"), (2, "resume.json")] {
            let captured = Arc::clone(&calls);
            let plan = bind(&folder, batch_rows, manifest, move |exchange| {
                let mut wire = Vec::new();
                exchange.write_to(&mut wire, WIRE_BYTES)?;
                captured
                    .lock()
                    .unwrap()
                    .push(serde_json::from_slice::<Value>(&wire).unwrap());
                Ok(())
            });
            assert!(!folder.join(manifest).exists());
            check_publication(
                plan.run_published().unwrap(),
                ErrorCode::BusinessRuleViolation,
            );
        }

        let calls = calls.lock().unwrap();
        assert_eq!(calls.len(), 2);
        for (id, name) in ["[redacted]", "SECOND"].into_iter().enumerate() {
            let request = &calls[id]["request"];
            assert_eq!(request["batch_id"], id);
            assert_eq!(
                request["records"],
                json!([{"id": id, "input": {"name": name}}])
            );
        }
    }

    const CRASH_FIXTURE: &str = "DATAMORPH_TEST_AI_CHECKPOINT_CRASH";

    #[test]
    fn file_plan_recovers_after_sigkill_between_provider_calls_and_publication() {
        let root = fixture_directory();
        let folder = root.path().canonicalize().unwrap();
        let child = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "file_pipeline::interrupted_file_plan",
                "--ignored",
            ])
            .current_dir(&folder)
            .env(CRASH_FIXTURE, "1")
            .output()
            .unwrap();
        assert_eq!(
            child.status.signal(),
            Some(libc::SIGKILL),
            "{}\n{}",
            String::from_utf8_lossy(&child.stdout),
            String::from_utf8_lossy(&child.stderr),
        );
        for name in ["manifest.json", "result.ndjson", "errors.ndjson"] {
            assert_eq!(
                folder.join(name).symlink_metadata().unwrap_err().kind(),
                std::io::ErrorKind::NotFound
            );
        }
        let resumed = bind(&folder, 2, "manifest.json", |_| {
            panic!("resuming a completed or pending request must not invoke the provider")
        });
        check_publication(resumed.run_published().unwrap(), ErrorCode::AmbiguousResult);
    }

    #[test]
    #[ignore = "child process for the checkpoint interruption test"]
    fn interrupted_file_plan() {
        if std::env::var_os(CRASH_FIXTURE).as_deref() != Some(std::ffi::OsStr::new("1")) {
            return;
        }
        let first = AtomicBool::new(true);
        let folder = std::env::current_dir().unwrap();
        let plan = bind(&folder, 1, "manifest.json", move |_| {
            if first.swap(false, Ordering::Relaxed) {
                return Ok(());
            }
            // The first checkpoint is committed. The second provider has produced
            // an answer but has not returned it to the checkpoint adapter yet.
            // SAFETY: raise sends SIGKILL to this disposable test process only.
            unsafe { libc::raise(libc::SIGKILL) };
            panic!("SIGKILL did not terminate the child process");
        });
        let result = plan.run_published();
        panic!("child reached the end of the run without being killed: {result:?}");
    }
}
