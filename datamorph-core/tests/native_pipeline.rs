use std::{fs, path::Path, process::Command};

use serde_json::{Value, json};

fn invoke(folder: &Path, args: &[&str]) -> std::process::Output {
    Command::new(env!("CARGO_BIN_EXE_datamorph-native"))
        .current_dir(folder)
        .env("PATH", "")
        .args(args)
        .output()
        .unwrap()
}

fn run(folder: &Path, configuration: &Value) -> std::process::Output {
    fs::write(
        folder.join("pipeline.json"),
        serde_json::to_vec(configuration).unwrap(),
    )
    .unwrap();
    invoke(folder, &["run", "pipeline.json"])
}

fn error_code(output: &std::process::Output) -> Value {
    assert!(!output.status.success());
    assert!(output.stdout.is_empty());
    serde_json::from_slice::<Value>(&output.stderr).unwrap()["error"].clone()
}

#[cfg(not(feature = "ai-gate"))]
#[test]
fn native_cli_without_ai_feature_rejects_the_host_flag() {
    let directory = tempfile::tempdir().unwrap();
    let result = invoke(
        directory.path(),
        &["run", "pipeline.json", "--ai-config", "host.json"],
    );
    assert_eq!(result.status.code(), Some(2));
    assert_eq!(error_code(&result)["code"], "USAGE_ERROR");
}

#[test]
fn external_parquet_preserves_rows_across_checkpoints_and_bounds_scratch() {
    let dir = tempfile::tempdir().unwrap();
    let folder = dir.path();
    let fixtures = Path::new(env!("CARGO_MANIFEST_DIR")).join("../tests/fixtures/formats");
    let input = fixtures.join("external-snappy.parquet");
    let mut config = json!({
        "schema_version": 1,
        "source": {"format": "parquet", "path": input},
        "steps": [
            {"id": "select", "plugin": "core.columns.select", "params": {"columns": ["kind", "row"]}},
            {"id": "upper", "plugin": "core.text.upper", "inputs": {"value": "kind"}, "output": "upper"}
        ],
        "sink": {"format": "ndjson", "path": "result.ndjson"},
        "execution": {"budgets": {"max_batch_rows": 1, "max_scratch_bytes": 1}}
    });
    let outcome = run(folder, &config);
    assert_eq!(error_code(&outcome)["code"], "RESOURCE_LIMIT");
    assert!(!folder.join("result.ndjson").exists());

    config["execution"]["budgets"]["max_scratch_bytes"] = json!(1_000_000);
    let outcome = run(folder, &config);
    assert!(
        outcome.status.success(),
        "{}",
        String::from_utf8_lossy(&outcome.stderr)
    );
    let report: Value = serde_json::from_slice(&outcome.stdout).unwrap();
    let output = fs::read_to_string(folder.join("result.ndjson")).unwrap();
    let rows = output
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).unwrap())
        .collect::<Vec<_>>();
    assert_eq!(rows.len(), report["input_rows"].as_u64().unwrap() as usize);
    assert_eq!(
        rows[0],
        json!({"kind": "matched", "row": 2, "upper": "MATCHED"})
    );
    assert_eq!(
        rows[1],
        json!({"kind": "matched", "row": 3, "upper": "MATCHED"})
    );
    config["source"]["path"] = json!(fixtures.join("datasift-envelope.parquet"));
    config["sink"]["path"] = json!("invalid.ndjson");
    let invalid = run(folder, &config);
    assert_eq!(error_code(&invalid)["code"], "SCHEMA_ERROR");
    assert!(!folder.join("invalid.ndjson").exists());
}

#[test]
#[cfg(unix)]
fn native_generation_keeps_source_identity_masks_raw_values_and_detects_tampering() {
    let dir = tempfile::tempdir().unwrap();
    let folder = dir.path();
    fs::write(
        folder.join("input.ndjson"),
        b"{\"id\":1,\"code\":\"4\"}\n{\"id\":\"private\",\"code\":\"3\"}\n{\"id\":2,\"code\":\"bad\"}\n{\"id\":3,\"code\":\"5\"}\n",
    )
    .unwrap();
    let config = json!({
        "schema_version": 1,
        "source": {"format": "ndjson", "path": "input.ndjson",
            "schema": [{"name": "id", "dtype": "Int64"}, {"name": "code", "dtype": "String"}, {"name": "data", "dtype": "Binary"}]},
        "steps": [
            {"id": "select", "plugin": "core.columns.select", "params": {"columns": ["id", "code", "data"]}},
            {"id": "cast", "plugin": "core.cast", "inputs": {"value": "code"}, "output": "number",
                "params": {"dtype": "Int64"}}
        ],
        "error_handling": {"action": "reject_row", "include_raw_value": true,
            "sink": {"format": "ndjson", "path": "errors.ndjson"},
            "raw_value_rules": [{"field": "id", "action": "mask"}]},
        "sink": {"format": "parquet", "path": "result.parquet"},
        "publication": {"manifest": "manifest.json"}
    });
    let output = run(folder, &config);
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let report: Value = serde_json::from_slice(&output.stdout).unwrap();
    let recovered = invoke(folder, &["recover", "manifest.json"]);
    assert!(
        recovered.status.success(),
        "{}",
        String::from_utf8_lossy(&recovered.stderr)
    );
    let manifest: Value = serde_json::from_slice(&recovered.stdout).unwrap();
    assert_eq!(manifest["output_rows"], 2);
    assert_eq!(manifest["rejected_rows"], 2);
    let generation = manifest["run_id"].as_str().unwrap().replace('-', "");
    let directory = folder
        .canonicalize()
        .unwrap()
        .join(format!("datamorph-generation-{generation}"));
    assert_eq!(
        report["output_file"],
        json!(directory.join("result.parquet"))
    );
    assert_eq!(report["error_file"], json!(directory.join("errors.ndjson")));
    assert_eq!(
        report["manifest_file"],
        json!(directory.parent().unwrap().join("manifest.json"))
    );
    let file = std::fs::File::open(directory.join("result.parquet")).unwrap();
    let metadata = polars_parquet::read::read_metadata(&mut std::io::BufReader::new(file)).unwrap();
    let mut schema = polars_parquet::read::infer_schema(&metadata).unwrap();
    use polars_arrow::datatypes::ArrowDataType;
    schema.get_mut("data").unwrap().dtype = ArrowDataType::LargeBinary;
    schema.get_mut("code").unwrap().dtype = ArrowDataType::LargeUtf8;
    let expected = polars_parquet::write::schema_to_metadata_key(&schema);
    assert_eq!(metadata.key_value_metadata, Some(vec![expected]));
    let errors = directory.join("errors.ndjson");
    let data = fs::read_to_string(&errors).unwrap();
    let events = data
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).unwrap())
        .collect::<Vec<_>>();
    assert_eq!(events[0]["record_index"], 1);
    assert_eq!(events[0]["raw_value"], "***");
    assert_eq!(events[1]["record_index"], 2);
    assert_eq!(events[1]["raw_value"], "bad");
    assert!(!folder.join("result.parquet").exists());
    fs::write(errors, "tampered").unwrap();
    let tampered = invoke(folder, &["recover", "manifest.json"]);
    assert_eq!(tampered.status.code(), Some(4));
    assert_eq!(error_code(&tampered)["code"], "PUBLICATION_INTEGRITY_ERROR");
}

#[test]
fn validate_binds_the_run_schema_without_staging_and_rejects_invalid_file_options() {
    let dir = tempfile::tempdir().unwrap();
    let folder = dir.path();
    fs::write(folder.join("input.ndjson"), "{\"amount\":\"4\"}\n").unwrap();
    let mut config = json!({
        "schema_version": 1,
        "source": {"format": "ndjson", "path": "input.ndjson",
            "schema": [{"name": "amount", "dtype": "String"}]},
        "steps": [
            {"id": "cast", "plugin": "core.cast", "inputs": {"value": "amount"}, "output": "result",
                "params": {"dtype": "Int64"}}
        ],
        "sink": {"format": "csv", "path": "output.csv"}
    });
    let config_file = folder.join("pipeline.json");
    fs::write(&config_file, config.to_string()).unwrap();
    let valid = invoke(folder, &["validate", "pipeline.json"]);
    assert!(
        valid.status.success(),
        "{}",
        String::from_utf8_lossy(&valid.stderr)
    );
    assert_eq!(
        serde_json::from_slice::<Value>(&valid.stdout).unwrap(),
        json!({"valid": true, "output_schema": {"amount": "String", "result": "Int64"}})
    );
    let explained = invoke(folder, &["explain", "pipeline.json"]);
    assert!(explained.status.success());
    let explanation: Value = serde_json::from_slice(&explained.stdout).unwrap();
    let description = explanation["plan"].as_str().unwrap();
    assert!(description.contains("cast: core.cast -> result"));
    assert!(description.contains("CSV sink:"));
    let version = invoke(folder, &["version"]);
    assert!(version.status.success());
    assert_eq!(
        serde_json::from_slice::<Value>(&version.stdout).unwrap(),
        json!({"version": env!("CARGO_PKG_VERSION")})
    );
    assert_eq!(fs::read_dir(folder).unwrap().count(), 2);

    let result = invoke(folder, &["run", "pipeline.json"]);
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    assert_eq!(
        fs::read(folder.join("output.csv")).unwrap(),
        b"\"amount\",\"result\"\r\n\"4\",\"4\"\r\n"
    );

    config["source"]["delimiter"] = Value::Null;
    fs::write(&config_file, config.to_string()).unwrap();
    assert!(
        !invoke(folder, &["validate", "pipeline.json"])
            .status
            .success()
    );
    config["source"]
        .as_object_mut()
        .unwrap()
        .remove("delimiter");
    config["sink"]["bom"] = json!(true);
    config["sink"]["encoding"] = json!("windows-1252");
    fs::write(&config_file, config.to_string()).unwrap();
    let invalid = invoke(folder, &["validate", "pipeline.json"]);
    assert_eq!(invalid.status.code(), Some(2));
    assert_eq!(error_code(&invalid)["code"], "CONFIGURATION_ERROR");
    assert_eq!(fs::read_dir(folder).unwrap().count(), 3);
}

#[test]
fn compiled_file_plan_rejects_a_source_changed_after_binding() {
    use rust::{execution::FilePipeline, native_plugins::NativePlugins};
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("input.ndjson");
    fs::write(&path, "{\"value\":1}\n").unwrap();
    let pipeline = FilePipeline::from_json(
        br#"{
            "schema_version": 1,
            "source": {"format": "ndjson", "path": "input.ndjson", "schema": [{"name": "value", "dtype": "Int64"}]},
            "steps": [],
            "sink": {"format": "ndjson", "path": "output.ndjson"}
        }"#,
        dir.path(),
        None,
    ).unwrap();
    let plan = pipeline.compile(&NativePlugins::default()).unwrap();
    fs::write(&path, "{\"value\":123456}\n").unwrap();
    let error = plan.run().unwrap_err();
    assert!(error.to_string().contains("source changed after compile"));
    assert!(!dir.path().join("output.ndjson").exists());
}

#[test]
fn native_catalog_and_binding_require_explicit_plugin_admission() {
    use polars_arrow::datatypes::{ArrowDataType, Field};
    use rust::{
        native_plugins::{NativePluginError, NativePlugins},
        plugin_contract::{PLUGIN_API_VERSION, PluginKind},
    };
    use std::collections::BTreeMap;

    let dir = tempfile::tempdir().unwrap();
    let folder = dir.path();
    let list = invoke(folder, &["plugins", "list"]);
    assert!(
        list.status.success(),
        "{}",
        String::from_utf8_lossy(&list.stderr)
    );
    let defaults: Value = serde_json::from_slice(&list.stdout).unwrap();
    let defaults = defaults["plugins"].as_array().unwrap();
    assert!(
        defaults
            .windows(2)
            .all(|pair| pair[0].as_str() < pair[1].as_str())
    );
    assert!(!defaults.contains(&json!("privacy.pseudonymize")));
    assert!(!defaults.contains(&json!("industry.edifact.extract")));
    assert!(!defaults.contains(&json!("reference.python_batch.increment")));

    let mut registry = NativePlugins::default();
    let id = "privacy.pseudonymize";
    assert!(registry.manifest(id).is_none());
    let fields = [Field::new("source".into(), ArrowDataType::Utf8View, true)];
    let inputs = BTreeMap::from([("value".to_owned(), "source".to_owned())]);
    let params = json!({"scope": "test-registry"})
        .as_object()
        .unwrap()
        .clone();
    assert!(matches!(
        registry.bind(id, &inputs, &params, &fields),
        Err(NativePluginError::UnknownPlugin)
    ));
    assert!(registry.enable_pseudonymization(b"too short").is_err());
    assert!(registry.manifest(id).is_none());

    let key = [42; 32];
    fs::write(folder.join("key"), key).unwrap();
    let listed = invoke(
        folder,
        &["plugins", "list", "--pseudonymization-key-file", "key"],
    );
    assert!(
        listed.status.success(),
        "{}",
        String::from_utf8_lossy(&listed.stderr)
    );
    let listed: Value = serde_json::from_slice(&listed.stdout).unwrap();
    let listed = listed["plugins"].as_array().unwrap();
    assert_eq!(listed.len(), defaults.len() + 1);
    assert!(listed.contains(&json!(id)));

    registry.enable_pseudonymization(&key).unwrap();
    assert!(registry.enable_pseudonymization(&[1; 32]).is_err());
    let bound = registry.bind(id, &inputs, &params, &fields).unwrap();
    let manifest = bound.manifest();
    assert_eq!(manifest.id(), id);
    assert_eq!(manifest.api_version(), PLUGIN_API_VERSION);
    assert!(manifest.kind() == PluginKind::Expression);
    assert_eq!(
        manifest.inputs().collect::<Vec<_>>(),
        vec![("value", Some(&ArrowDataType::Utf8View))]
    );
    assert!(manifest.streamable() && manifest.row_preserving() && manifest.deterministic());
    assert!(!manifest.emits_issues());
    let records = registry.manifest("records.deduplicate").unwrap();
    assert!(!records.streamable() && !records.row_preserving());
}

#[test]
fn cli_reports_configuration_paths_rule_rejections_and_publication_conflicts_as_json() {
    let dir = tempfile::tempdir().unwrap();
    let folder = dir.path();
    fs::write(
        folder.join("input.ndjson"),
        "{\"amount\":\"confidential-record-value\"}\n",
    )
    .unwrap();
    let mut config = json!({
        "schema_version": 1,
        "source": {"format": "ndjson", "path": "input.ndjson",
            "schema": [{"name": "amount", "dtype": "String"}]},
        "steps": [{"id": "amount", "plugin": "core.cast", "inputs": {"value": "amount"},
            "output": "amount", "params": {"dtype": "Int64"}}],
        "sink": {"format": "ndjson", "path": "output.ndjson"}
    });
    let aborted = run(folder, &config);
    assert_eq!(aborted.status.code(), Some(3));
    let failure = error_code(&aborted);
    assert_eq!(failure["code"], "CAST_INVALID");
    assert_eq!(failure["operation"], "run");
    assert_eq!(failure["step_id"], "amount");
    assert_eq!(failure["plugin_id"], "core.cast");
    assert!(!String::from_utf8_lossy(&aborted.stderr).contains("confidential-record-value"));

    let path = folder.join("pipeline.json");
    config["source"]["schema"][0]["dtype"] = json!(["confidential-config-value"]);
    fs::write(&path, config.to_string()).unwrap();
    let invalid = invoke(folder, &["validate", "pipeline.json"]);
    assert_eq!(invalid.status.code(), Some(2));
    let failure = error_code(&invalid);
    assert_eq!(failure["code"], "CONFIGURATION_ERROR");
    assert_eq!(
        failure["config_path"],
        json!(["source", "schema", 0, "dtype"])
    );
    assert!(!String::from_utf8_lossy(&invalid.stderr).contains("confidential-config-value"));

    config["source"]["schema"][0]["dtype"] = json!("String");
    config["steps"][0]["params"]["dtype"] = json!("confidential-config-value");
    fs::write(&path, config.to_string()).unwrap();
    let invalid = invoke(folder, &["validate", "pipeline.json"]);
    assert_eq!(invalid.status.code(), Some(2));
    let failure = error_code(&invalid);
    assert_eq!(failure["code"], "STEP_VALIDATION_ERROR");
    assert_eq!(
        failure["config_path"],
        json!(["steps", 0, "params", "dtype"])
    );
    assert_eq!(failure["plugin_id"], "core.cast");
    assert!(!String::from_utf8_lossy(&invalid.stderr).contains("confidential-config-value"));

    config["steps"][0]["params"]["dtype"] = json!("Int64");
    fs::write(folder.join("output.ndjson"), "existing output").unwrap();
    let conflict = run(folder, &config);
    assert_eq!(conflict.status.code(), Some(4));
    assert_eq!(error_code(&conflict)["code"], "PUBLICATION_CONFLICT");
    assert_eq!(
        fs::read_to_string(folder.join("output.ndjson")).unwrap(),
        "existing output"
    );

    let misuse = invoke(
        folder,
        &["run", "pipeline.json", "--confidential-config-value"],
    );
    assert_eq!(misuse.status.code(), Some(2));
    assert_eq!(error_code(&misuse)["code"], "USAGE_ERROR");
    assert!(!String::from_utf8_lossy(&misuse.stderr).contains("confidential-config-value"));
}

#[test]
fn native_schema_and_inspect_report_the_versioned_contract_for_active_plugins() {
    let dir = tempfile::tempdir().unwrap();
    let output = invoke(dir.path(), &["schema"]);
    assert!(output.status.success());
    let schema: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(schema["$id"], "urn:chooong:datamorph:pipeline:1");
    assert_eq!(
        schema["required"],
        json!(["schema_version", "source", "steps", "sink"])
    );

    let output = invoke(dir.path(), &["plugins", "inspect", "core.cast"]);
    assert!(output.status.success());
    let manifest: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(manifest["backend"], "rust");
    assert_eq!(manifest["distribution"], Value::Null);
    assert_eq!(manifest["input_roles"], json!(["value"]));
    assert_eq!(manifest["parameters_schema"]["required"], json!(["dtype"]));

    let inactive = invoke(dir.path(), &["plugins", "inspect", "privacy.pseudonymize"]);
    assert_eq!(inactive.status.code(), Some(2));
    assert_eq!(error_code(&inactive)["code"], "CONFIGURATION_ERROR");
}

#[test]
#[cfg(unix)]
fn cleanup_removes_only_an_expired_owned_unlocked_workspace() {
    use rust::{publication::PublicationLock, workspace::mark_workspace};
    let temp = tempfile::tempdir().unwrap();
    let folder = temp.path().canonicalize().unwrap();
    let workspace = |suffix: &str| {
        let path = folder.join(format!(".datamorph-run-{suffix}"));
        std::fs::DirBuilder::new()
            .mode(0o700)
            .create(&path)
            .unwrap();
        path
    };
    use std::os::unix::fs::DirBuilderExt;
    let active = workspace("active00");
    let stale = workspace("stale000");
    let foreign = workspace("foreign0");
    let _lease = PublicationLock::acquire(&active).unwrap();
    for path in [&active, &stale] {
        mark_workspace(path).unwrap();
    }
    let cleanup = invoke(&folder, &["cleanup", ".", "--min-age-seconds=0"]);
    assert!(
        cleanup.status.success(),
        "{}",
        String::from_utf8_lossy(&cleanup.stderr)
    );
    let report: Value = serde_json::from_slice(&cleanup.stdout).unwrap();
    assert_eq!(report, json!({"removed": [stale]}));
    assert!(!stale.exists());
    assert!(active.is_dir() && foreign.is_dir());
}
