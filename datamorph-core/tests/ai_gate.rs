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
                "{\"name\":\"first\",\"private\":\"local-only\"}\n",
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
            .compile_with_ai(
                &NativePlugins::default(),
                [("classify".to_owned(), step)].into(),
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
            json!({"name": "FIRST", "private": "local-only", "category": "approved"})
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
        for (id, name) in ["FIRST", "SECOND"].into_iter().enumerate() {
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
