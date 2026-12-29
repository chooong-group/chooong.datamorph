#![cfg(feature = "ai-gate")]

use std::{
    fs,
    path::Path,
    process::{Command, Output},
};

use serde_json::{Value, json};

const PROJECT: &str = include_str!("../../examples/ai/mapping/project.json");
const PROVIDER: &str = include_str!("../../examples/ai/mapping/provider.json");
const ORDERS: &str = include_str!("../../examples/ai/mapping/orders.csv");
const EXPECTED: &str = include_str!("../../examples/ai/mapping/expected.ndjson");

fn cli(base: &Path, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_datamorph-native"))
        .current_dir(base)
        .args(args)
        .output()
        .unwrap()
}

fn run(base: &Path, args: &[&str]) -> Value {
    let output = cli(base, args);
    assert!(
        output.status.success(),
        "{args:?}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    serde_json::from_slice(&output.stdout).unwrap()
}

fn write_json(base: &Path, path: &str, value: &Value) {
    fs::write(base.join(path), serde_json::to_vec(value).unwrap()).unwrap();
}

fn fixture(base: &Path) {
    fs::write(base.join("project.json"), PROJECT).unwrap();
    fs::write(base.join("provider.json"), PROVIDER).unwrap();
    fs::write(base.join("orders.csv"), ORDERS).unwrap();
    fs::create_dir(base.join("revisions")).unwrap();
}

#[test]
fn proposes_validates_and_runs_an_approved_native_mapping_against_reference_rows() {
    let temp = tempfile::tempdir().unwrap();
    let base = temp.path();
    fixture(base);
    let proposal = run(
        base,
        &[
            "mapping",
            "suggest",
            "project.json",
            "--provider",
            "provider.json",
            "mapping-fixture",
        ],
    );
    assert_eq!(proposal["findings"], json!([]));
    let mut draft = proposal["draft"].clone();
    write_json(base, "draft.json", &draft);
    let validation = run(base, &["mapping", "validate", "draft.json"]);
    assert_eq!(
        validation["required_plugins"],
        json!([
            "core.cast",
            "core.columns.rename",
            "core.columns.select",
            "core.date.parse",
            "core.validate.required"
        ])
    );
    assert!(validation["cases"].as_array().unwrap().iter().any(|case| {
        case["field"] == "delivered"
            && case["input"] == "empty_text"
            && case["expected"] == "rejected"
    }));
    assert_eq!(
        run(base, &["mapping", "dry-run", "draft.json"])["output_rows"],
        2
    );
    assert!(!base.join("mapped.ndjson").exists());

    let approval = run(base, &["mapping", "approve", "draft.json", "revisions"]);
    let first = approval["revision"].as_str().unwrap();
    assert_eq!(
        run(base, &["mapping", "approve", "draft.json", "revisions"]),
        approval
    );
    assert_eq!(fs::read_dir(base.join("revisions")).unwrap().count(), 1);
    let original = run(base, &["mapping", "export", "revisions", first]);

    draft["project"]["target"][1]["dtype"] = json!("UInt64");
    write_json(base, "second.json", &draft);
    let diff = run(base, &["mapping", "diff", "draft.json", "second.json"]);
    assert_eq!(diff["fields"].as_object().unwrap().len(), 1);
    assert_eq!(
        diff["fields"]["quantity"]["after"]["target"]["dtype"],
        "UInt64"
    );
    let approval = run(base, &["mapping", "approve", "second.json", "revisions"]);
    let second = approval["revision"].as_str().unwrap();
    assert_ne!(first, second);
    let rolled_back = run(base, &["mapping", "rollback", "revisions", second, first]);
    assert_eq!(rolled_back, original);
    assert!(!base.join("mapped.ndjson").exists());

    write_json(base, "pipeline.json", &rolled_back);
    run(base, &["run", "pipeline.json"]);
    assert_eq!(
        fs::read_to_string(base.join("mapped.ndjson")).unwrap(),
        EXPECTED
    );
    fs::write(base.join("revisions").join(format!("{first}.json")), "{}").unwrap();
    assert!(
        !cli(base, &["mapping", "export", "revisions", first])
            .status
            .success()
    );
}

#[test]
fn leaves_conflicts_unresolved_and_refuses_to_approve_invalid_rows() {
    let temp = tempfile::tempdir().unwrap();
    let base = temp.path();
    fixture(base);
    let mut project: Value = serde_json::from_str(PROJECT).unwrap();
    project["target"][0]["aliases"] = json!(["customer_no", "pieces"]);
    project["target"][3]["format"] = Value::Null;
    write_json(base, "conflict.json", &project);
    let unresolved = run(base, &["mapping", "suggest", "conflict.json"]);
    assert_eq!(
        unresolved["findings"],
        json!([
            {"target": "customer_id", "status": "ambiguous", "candidates": ["customer_no", "pieces"]},
            {"target": "quantity", "status": "unmapped", "candidates": []},
            {"target": "delivery_date", "status": "incompatible", "candidates": ["delivered"]}
        ])
    );
    write_json(base, "conflict-draft.json", &unresolved["draft"]);
    assert_eq!(
        cli(base, &["mapping", "validate", "conflict-draft.json"])
            .status
            .code(),
        Some(2)
    );

    let proposal = run(
        base,
        &[
            "mapping",
            "suggest",
            "project.json",
            "--provider",
            "provider.json",
            "mapping-fixture",
        ],
    );
    write_json(base, "draft.json", &proposal["draft"]);
    fs::write(
        base.join("orders.csv"),
        "customer_no,pieces,delivered\n00017,invalid,29.02.2024\n",
    )
    .unwrap();
    let failure = cli(base, &["mapping", "approve", "draft.json", "revisions"]);
    assert!(!failure.status.success());
    assert!(String::from_utf8_lossy(&failure.stderr).contains("CAST_INVALID"));
    assert_eq!(fs::read_dir(base.join("revisions")).unwrap().count(), 0);
    assert!(!base.join("mapped.ndjson").exists());
}
