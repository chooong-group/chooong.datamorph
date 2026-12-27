"""Exercise the CLI against files and the installed public contracts."""

import json
import os
import subprocess
import sys
from importlib.metadata import PackageNotFoundError, version
from pathlib import Path

import pytest

from chooong.datamorph import Pipeline, PipelineConfig
from chooong.datamorph.plugins import PluginRegistry


def cli(path: Path, *args: str) -> subprocess.CompletedProcess[str]:
    binary = os.environ.get("DATAMORPH_TEST_CLI")
    command = (
        [str(Path(binary).resolve(strict=True))]
        if binary
        else [sys.executable, "-I", "-m", "chooong.datamorph"]
    )
    return subprocess.run(
        [*command, *args],
        cwd=path,
        capture_output=True,
        text=True,
        encoding="utf-8",
        timeout=30,
        check=False,
    )


@pytest.fixture
def orders(tmp_path: Path) -> Path:
    (tmp_path / "input.ndjson").write_text(
        '{"amount":"12"}\n{"amount":"private-invalid-amount"}\n', encoding="utf-8"
    )
    config = {
        "schema_version": 1,
        "source": {
            "format": "ndjson",
            "path": "input.ndjson",
            "schema": [{"name": "amount", "dtype": "String"}],
        },
        "steps": [
            {
                "id": "amount",
                "plugin": "core.cast",
                "inputs": {"value": "amount"},
                "output": "amount",
                "params": {"dtype": "Int64"},
            }
        ],
        "sink": {"format": "ndjson", "path": "output.ndjson"},
    }
    path = tmp_path / "pipeline.json"
    path.write_text(json.dumps(config), encoding="utf-8")
    return path


def test_validate_explain_and_run_use_the_same_plan(orders: Path) -> None:
    path = orders.parent
    valid = cli(path, "validate", orders.name)
    assert valid.returncode == 0, valid.stderr
    assert json.loads(valid.stdout) == {"valid": True, "output_schema": {"amount": "Int64"}}
    explained = cli(path, "explain", orders.name)
    assert explained.returncode == 0, explained.stderr
    assert "amount: core.cast -> amount" in json.loads(explained.stdout)["plan"]
    assert not (path / "output.ndjson").exists()

    abort = cli(path, "run", orders.name)
    assert abort.returncode == 3
    assert abort.stdout == ""
    assert "private-invalid-amount" not in abort.stderr
    error = json.loads(abort.stderr)["error"]
    assert (error["code"], error["step_id"], error["plugin_id"], error["operation"]) == (
        "CAST_INVALID",
        "amount",
        "core.cast",
        "run",
    )
    assert not (path / "output.ndjson").exists()

    config = json.loads(orders.read_text(encoding="utf-8"))
    config["error_handling"] = {
        "action": "reject_row",
        "sink": {"format": "ndjson", "path": "rejects.ndjson"},
    }
    orders.write_text(json.dumps(config), encoding="utf-8")
    completed = cli(path, "run", orders.name)
    assert completed.returncode == 0, completed.stderr
    report = json.loads(completed.stdout)
    assert (report["input_rows"], report["output_rows"], report["rejected_rows"]) == (2, 1, 1)
    assert report["error_counts_by_code"] == {"CAST_INVALID": 1}
    assert json.loads((path / "output.ndjson").read_text(encoding="utf-8")) == {"amount": 12}
    rejected = json.loads((path / "rejects.ndjson").read_text(encoding="utf-8"))
    assert (rejected["record_index"], rejected["raw_value"]) == (1, None)


def test_schema_version_and_plugin_discovery_report_public_contracts(tmp_path: Path) -> None:
    schema = cli(tmp_path, "schema")
    assert schema.returncode == 0, schema.stderr
    data = json.loads(schema.stdout)
    assert data["$id"] == "urn:chooong:datamorph:pipeline:1"
    assert {"source", "sink", "schema_version"}.issubset(data["required"])
    release = cli(tmp_path, "version")
    assert json.loads(release.stdout) == {"version": version("chooong.datamorph")}
    listing = cli(tmp_path, "plugins", "list")
    plugins = json.loads(listing.stdout)["plugins"]
    assert "core.cast" in plugins
    assert "reference.python_batch.increment" not in plugins
    info = cli(tmp_path, "plugins", "inspect", "core.cast")
    manifest = json.loads(info.stdout)
    assert (manifest["id"], manifest["input_roles"], manifest["backend"]) == (
        "core.cast",
        ["value"],
        "rust" if os.environ.get("DATAMORPH_TEST_CLI") else "polars",
    )
    assert "dtype" in manifest["parameters_schema"]["required"]


def test_embedded_native_schema_matches_the_public_models() -> None:
    from chooong.datamorph_specialized.edifact_directory import load_d96a

    contract = Path(__file__).resolve().parents[1] / "datamorph-core/data/cli-v1.json"
    snapshot = json.loads(contract.read_text(encoding="utf-8"))
    archive = os.environ.get("DATAMORPH_EDIFACT_TEST_D96A")
    registry = PluginRegistry.with_core(
        pseudonymization_key=bytes(range(32)),
        edifact_directory=load_d96a(Path(archive)) if archive else None,
    )
    assert snapshot["pipeline"] == PipelineConfig.model_json_schema()
    for plugin_id in registry.plugin_ids:
        if plugin_id == "reference.python_batch.increment":
            continue
        model = registry.manifest(plugin_id).params_model
        assert snapshot["parameters"][plugin_id] == model.model_json_schema()


def test_configuration_errors_do_not_echo_input_values(orders: Path) -> None:
    config = json.loads(orders.read_text(encoding="utf-8"))
    config["source"]["schema"][0]["dtype"] = ["private-config-value"]
    orders.write_text(json.dumps(config), encoding="utf-8")
    result = cli(orders.parent, "validate", orders.name)
    assert result.returncode == 2
    assert "private-config-value" not in result.stderr
    error = json.loads(result.stderr)["error"]
    assert error["code"] == "CONFIGURATION_ERROR"
    assert error["config_path"] == ["source", "schema", 0, "dtype"]
    result = cli(orders.parent, "run", orders.name, "--private-cli-value")
    assert result.returncode == 2
    assert "private-cli-value" not in result.stderr
    assert json.loads(result.stderr)["error"]["code"] == "USAGE_ERROR"
    key = orders.parent / "secret"
    key.write_bytes(b"synthetic-short-key")
    result = cli(orders.parent, "plugins", "list", "--pseudonymization-key-file", key.name)
    assert result.returncode == 2
    assert "synthetic-short-key" not in result.stderr
    key.write_bytes(bytes(range(32)))
    result = cli(orders.parent, "plugins", "list", "--pseudonymization-key-file", key.name)
    assert result.returncode == 0
    assert "privacy.pseudonymize" in json.loads(result.stdout)["plugins"]
    missing = cli(orders.parent, "run", "missing.json")
    assert missing.returncode == 2
    assert json.loads(missing.stderr)["error"]["code"] == "FILE_NOT_FOUND"


@pytest.mark.skipif(os.name != "posix", reason="POSIX named pipes")
def test_cli_rejects_configuration_fifo_without_waiting_for_a_writer(tmp_path: Path) -> None:
    config = tmp_path / "pipeline.json"
    os.mkfifo(config)
    result = cli(tmp_path, "validate", config.name)
    assert result.returncode == 2
    error = json.loads(result.stderr)["error"]
    assert error["code"] == "CONFIGURATION_ERROR"
    assert error["message"] == "the configuration or command could not be used"


def test_cli_rejects_an_oversized_key_before_loading_plugins(tmp_path: Path) -> None:
    key = tmp_path / "key"
    key.write_bytes(b"x" * 4097)
    result = cli(
        tmp_path, "plugins", "inspect", "core.cast", "--pseudonymization-key-file", key.name
    )
    assert result.returncode == 2
    assert json.loads(result.stderr)["error"]["code"] == "RESOURCE_LIMIT"
    assert "xxxxx" not in result.stderr


@pytest.mark.parametrize(
    ("override", "code", "location", "plugin"),
    [
        ({"plugin": "core.cats"}, "STEP_VALIDATION_ERROR", ["plugin"], "core.cats"),
        (
            {"params": {"dtype": "private-dtype"}},
            "STEP_VALIDATION_ERROR",
            ["params", "dtype"],
            "core.cast",
        ),
        ({"params": {}}, "STEP_VALIDATION_ERROR", ["params", "dtype"], "core.cast"),
        (
            {"params": {"dtype": "Int64", "unknown": "private-value"}},
            "STEP_VALIDATION_ERROR",
            ["params", "unknown"],
            "core.cast",
        ),
        (
            {"plugin": "banking.bic.validate", "params": {"unknown": "private-value"}},
            "STEP_VALIDATION_ERROR",
            ["params", "unknown"],
            "banking.bic.validate",
        ),
        (
            {"inputs": {"value": ["private-column"]}},
            "CONFIGURATION_ERROR",
            ["inputs", "value"],
            "core.cast",
        ),
        ({"inputs": {"value": "private-missing-column"}}, "STEP_VALIDATION_ERROR", [], "core.cast"),
    ],
)
def test_cli_locates_invalid_step_without_echoing_its_values(
    orders: Path, override: dict[str, object], code: str, location: list[str], plugin: str
) -> None:
    config = json.loads(orders.read_text(encoding="utf-8"))
    config["steps"][0]["output"] = "parsed"
    config["steps"].append({**config["steps"][0], "id": "second", **override})
    orders.write_text(json.dumps(config), encoding="utf-8")
    result = cli(orders.parent, "validate", orders.name)
    assert result.returncode == 2
    assert "private-" not in result.stderr
    error = json.loads(result.stderr)["error"]
    assert (error["code"], error["step_id"], error["plugin_id"]) == (code, "second", plugin)
    assert error["config_path"] == ["steps", 1, *location]


def test_cli_filesystem_options_require_a_linux_policy_with_all_roots(orders: Path) -> None:
    root = orders.parent.resolve()
    incomplete = cli(root, "run", orders.name, "--source-root", str(root))
    assert incomplete.returncode == 2
    assert json.loads(incomplete.stderr)["error"]["code"] == "PATH_POLICY_ERROR"
    assert not (root / "output.ndjson").exists()


def test_cli_locates_duplicate_step_id(orders: Path) -> None:
    config = json.loads(orders.read_text(encoding="utf-8"))
    config["steps"].append(config["steps"][0])
    orders.write_text(json.dumps(config), encoding="utf-8")
    result = cli(orders.parent, "run", orders.name)
    assert result.returncode == 2
    error = json.loads(result.stderr)["error"]
    assert (error["code"], error["operation"], error["step_id"], error["plugin_id"]) == (
        "CONFIGURATION_ERROR",
        "configure",
        "amount",
        "core.cast",
    )
    assert error["config_path"] == ["steps", 1, "id"]


def test_cli_reports_wide_integer_parquet_output_as_schema_error(orders: Path) -> None:
    config = json.loads(orders.read_text(encoding="utf-8"))
    config["steps"][0]["params"]["dtype"] = "UInt128"
    config["sink"] = {"format": "parquet", "path": "output.parquet"}
    orders.write_text(json.dumps(config), encoding="utf-8")
    for command, status in (("run", 1), ("validate", 2)):
        result = cli(orders.parent, command, orders.name)
        assert result.returncode == status
        assert json.loads(result.stderr)["error"]["code"] == "SCHEMA_ERROR"
    assert not (orders.parent / "output.parquet").exists()


def test_cli_source_errors_keep_the_same_context_in_run_and_validate(orders: Path) -> None:
    config = json.loads(orders.read_text(encoding="utf-8"))
    missing = orders.parent.resolve() / "missing.ndjson"
    config["source"]["path"] = str(missing)
    orders.write_text(json.dumps(config), encoding="utf-8")
    for command, status in (("run", 1), ("validate", 2)):
        failed = cli(orders.parent, command, orders.name)
        assert failed.returncode == status
        assert failed.stdout == ""
        error = json.loads(failed.stderr)["error"]
        assert (error["code"], error["operation"], error["path"]) == (
            "FILE_NOT_FOUND",
            "read_source",
            str(missing),
        )


def test_cli_validates_the_schema_before_output_directories_exist(orders: Path) -> None:
    config = json.loads(orders.read_text(encoding="utf-8"))
    config["sink"]["path"] = "missing/output.ndjson"
    orders.write_text(json.dumps(config), encoding="utf-8")
    valid = cli(orders.parent, "validate", orders.name)
    assert valid.returncode == 0, valid.stderr
    assert json.loads(valid.stdout)["output_schema"] == {"amount": "Int64"}
    failed = cli(orders.parent, "run", orders.name)
    assert failed.returncode == 1
    error = json.loads(failed.stderr)["error"]
    assert (error["code"], error["operation"]) == ("FILE_NOT_FOUND", "run")
    assert not (orders.parent / "missing").exists()


def test_source_digest_is_checked_by_run_before_publishing(orders: Path) -> None:
    config = json.loads(orders.read_text(encoding="utf-8"))
    config["source"]["sha256"] = "0" * 64
    config["sink"]["overwrite"] = True
    orders.write_text(json.dumps(config), encoding="utf-8")
    output = orders.parent / "output.ndjson"
    output.write_bytes(b'{"amount":42}\n')

    validated = cli(orders.parent, "validate", orders.name)
    assert validated.returncode == 0, validated.stderr
    failed = cli(orders.parent, "run", orders.name)
    assert failed.returncode == 1, failed.stderr
    error = json.loads(failed.stderr)["error"]
    assert (error["code"], error["operation"]) == ("SOURCE_ERROR", "read_source")
    assert output.read_bytes() == b'{"amount":42}\n'


@pytest.mark.skipif(sys.platform != "linux", reason="Linux filesystem policy")
def test_cli_applies_host_roots_to_plan_and_run(orders: Path) -> None:
    root = orders.parent
    source, output, scratch = (root / name for name in ("source", "output", "scratch"))
    for path in (source, output, scratch):
        path.mkdir()
    (root / "input.ndjson").rename(source / "input.ndjson")
    config = json.loads(orders.read_text(encoding="utf-8"))
    config["source"]["path"] = "source/input.ndjson"
    config["error_handling"] = {"action": "reject_row"}
    config["execution"] = {"scratch_directory": "scratch"}
    options = (
        "--source-root",
        str(scratch),
        "--source-root",
        str(source),
        "--output-root",
        str(output),
        "--scratch-root",
        str(scratch),
    )
    orders.write_text(json.dumps(config), encoding="utf-8")
    for command in ("validate", "explain", "run"):
        blocked = cli(root, command, orders.name, *options)
        assert blocked.returncode == (1 if command == "run" else 2)
        assert json.loads(blocked.stderr)["error"]["code"] == "PATH_POLICY_ERROR"
    assert not (root / "output.ndjson").exists()

    config["sink"]["path"] = "output/result.ndjson"
    orders.write_text(json.dumps(config), encoding="utf-8")
    result = cli(root, "run", orders.name, *options)
    assert result.returncode == 0, result.stderr
    assert (output / "result.ndjson").read_text(encoding="utf-8") == '{"amount":12}\n'


@pytest.mark.skipif(not os.environ.get("DATAMORPH_TEST_CLI"), reason="native interpreter option")
def test_native_cli_requires_an_explicit_python_runtime(
    orders: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    tmp_path = orders.parent
    monkeypatch.setenv("DATAMORPH_PYTHON", "untrusted-relative-python")
    monkeypatch.setenv("PATH", str(tmp_path))
    (tmp_path / "input.ndjson").write_text('{"amount":"12"}\n', encoding="utf-8")
    run = cli(tmp_path, "run", orders.name)
    assert run.returncode == 0, run.stderr
    assert (tmp_path / "output.ndjson").read_bytes() == b'{"amount":12}\n'

    pin = ("--trust-distribution", "datamorph-batch-example==0.1.0")
    native = cli(tmp_path, "plugins", "list", *pin)
    assert native.returncode == 0, native.stderr
    assert "reference.python_batch.increment" not in json.loads(native.stdout)["plugins"]
    unavailable = cli(
        tmp_path, "plugins", "list", "--allow-plugin", "reference.python_batch.increment", *pin
    )
    assert unavailable.returncode == 2
    assert json.loads(unavailable.stderr)["error"]["code"] == "PYTHON_RUNTIME_UNAVAILABLE"
    assert "untrusted-relative-python" not in unavailable.stderr


@pytest.fixture
def batch_version() -> str:
    try:
        return version("datamorph-batch-example")
    except PackageNotFoundError:
        pytest.skip("install the external batch fixture wheel first")


@pytest.fixture
def batch_config(tmp_path: Path, batch_version: str) -> Path:
    source = tmp_path / "source.ndjson"
    source.write_text(
        '{"quantity":40}\n{"quantity":9223372036854775807}\n{"quantity":null}\n',
        encoding="utf-8",
    )
    config = tmp_path / "pipeline.json"
    config.write_text(
        json.dumps(
            {
                "schema_version": 1,
                "source": {
                    "format": "ndjson",
                    "path": source.name,
                    "schema": [{"name": "quantity", "dtype": "Int64"}],
                },
                "steps": [
                    {
                        "id": "increment",
                        "plugin": "reference.python_batch.increment",
                        "inputs": {"value": "quantity"},
                        "output": "quantity",
                    },
                    {
                        "id": "native_increment",
                        "plugin": "reference.rust.increment",
                        "inputs": {"value": "quantity"},
                        "output": "quantity",
                    },
                ],
                "sink": {"format": "ndjson", "path": "result.ndjson"},
                "error_handling": {
                    "action": "reject_row",
                    "sink": {"format": "ndjson", "path": "rejects.ndjson"},
                },
                "execution": {"allow_python_batch": True, "python_batch_size": 1},
            }
        ),
        encoding="utf-8",
    )
    return config


@pytest.fixture
def batch_cli_runtime(monkeypatch: pytest.MonkeyPatch) -> None:
    if os.environ.get("DATAMORPH_TEST_CLI"):
        monkeypatch.setenv("DATAMORPH_PYTHON", sys.executable)


def test_cli_runs_only_an_explicitly_approved_external_distribution(
    batch_config: Path, batch_version: str, batch_cli_runtime: None
) -> None:
    tmp_path = batch_config.parent
    plugin = "reference.python_batch.increment"
    pin = ("--trust-distribution", f"datamorph-batch-example=={batch_version}")
    args = ("run", batch_config.name, "--allow-plugin", plugin)
    pin_only = cli(tmp_path, "plugins", "list", *pin)
    assert pin_only.returncode == 0, pin_only.stderr
    assert plugin not in json.loads(pin_only.stdout)["plugins"]
    no_approval = cli(tmp_path, "run", batch_config.name, *pin)
    assert no_approval.returncode == 1
    assert json.loads(no_approval.stderr)["error"]["code"] == "STEP_VALIDATION_ERROR"
    without_pin = cli(tmp_path, *args)
    assert without_pin.returncode == 1
    assert json.loads(without_pin.stderr)["error"]["code"] == "PLUGIN_REGISTRATION_ERROR"
    wrong_version = cli(tmp_path, *args, "--trust-distribution", "datamorph-batch-example==0")
    assert wrong_version.returncode == 1
    assert json.loads(wrong_version.stderr)["error"]["code"] == "PLUGIN_REGISTRATION_ERROR"
    assert not (tmp_path / "result.ndjson").exists()

    approval = (*args[2:], *pin)
    listing = cli(tmp_path, "plugins", "list", *approval)
    assert listing.returncode == 0, listing.stderr
    assert plugin in json.loads(listing.stdout)["plugins"]
    inspecting = cli(tmp_path, "plugins", "inspect", plugin, *approval)
    assert inspecting.returncode == 0, inspecting.stderr
    manifest = json.loads(inspecting.stdout)
    assert manifest["backend"] == "python_batch"
    assert manifest["distribution"] == {"name": "datamorph-batch-example", "version": batch_version}
    valid = cli(tmp_path, "validate", batch_config.name, *approval)
    assert valid.returncode == 0, valid.stderr
    assert json.loads(valid.stdout) == {"valid": True, "output_schema": {"quantity": "Int64"}}
    explained = cli(tmp_path, "explain", batch_config.name, *approval)
    assert explained.returncode == 0, explained.stderr
    plan = json.loads(explained.stdout)["plan"]
    assert f"increment: {plugin} -> quantity" in plan
    assert "Mode: native Rust" in plan
    assert not (tmp_path / "result.ndjson").exists()


def test_cli_and_python_publish_the_same_external_plugin_results(
    batch_config: Path,
    batch_version: str,
    batch_cli_runtime: None,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    tmp_path = batch_config.parent
    plugin = "reference.python_batch.increment"
    approved = cli(
        tmp_path,
        "run",
        batch_config.name,
        "--allow-plugin",
        plugin,
        "--trust-distribution",
        f"datamorph-batch-example=={batch_version}",
    )
    assert approved.returncode == 0, approved.stderr
    report = json.loads(approved.stdout)
    assert (report["input_rows"], report["output_rows"], report["rejected_rows"]) == (3, 2, 1)
    assert report["error_counts_by_code"] == {"INT64_OVERFLOW": 1}
    output = tmp_path / "result.ndjson"
    rejects = tmp_path / "rejects.ndjson"
    expected_output = output.read_bytes()
    expected_rejects = rejects.read_bytes()
    assert expected_output == b'{"quantity":42}\n{"quantity":null}\n'
    rejected = json.loads(expected_rejects)
    assert (rejected["record_index"], rejected["step_id"], rejected["code"]) == (
        1,
        "increment",
        "INT64_OVERFLOW",
    )
    assert rejected["raw_value"] is None
    output.unlink()
    rejects.unlink()

    monkeypatch.chdir(tmp_path)
    registry = PluginRegistry.with_core(
        allowed_external_ids={plugin},
        trusted_distributions={"datamorph-batch-example": batch_version},
    )
    api_plan = Pipeline(PipelineConfig.from_json(batch_config.read_bytes()), registry).compile()
    assert "Mode: native Rust" in api_plan.explain()
    api_report = api_plan.run()
    assert (api_report.input_rows, api_report.output_rows, api_report.rejected_rows) == (3, 2, 1)
    assert api_report.error_counts_by_code == report["error_counts_by_code"]
    assert output.read_bytes() == expected_output
    assert rejects.read_bytes() == expected_rejects


@pytest.mark.skipif(os.name != "posix", reason="POSIX generation publication")
def test_recover_checks_published_artifacts_and_cleanup_keeps_foreign_files(orders: Path) -> None:
    path = orders.parent
    config = json.loads(orders.read_text(encoding="utf-8"))
    config["publication"] = {"manifest": "latest.json"}
    (path / "input.ndjson").write_text('{"amount":"12"}\n', encoding="utf-8")
    orders.write_text(json.dumps(config), encoding="utf-8")
    run = cli(path, "run", orders.name)
    assert run.returncode == 0, run.stderr
    output = Path(json.loads(run.stdout)["output_file"])
    recovered = cli(path, "recover", "latest.json")
    assert recovered.returncode == 0, recovered.stderr
    assert json.loads(recovered.stdout)["output"]["size"] == output.stat().st_size
    output.write_bytes(b"tampered")
    failed = cli(path, "recover", "latest.json")
    assert failed.returncode == 4
    assert json.loads(failed.stderr)["error"]["code"] == "PUBLICATION_INTEGRITY_ERROR"
    missing = cli(path, "cleanup", str(path.resolve() / "missing"))
    assert missing.returncode == 1
    error = json.loads(missing.stderr)["error"]
    assert (error["code"], error["message"]) == ("IO_ERROR", "local file operation failed")
    foreign = path / ".datamorph-run-foreign0"
    foreign.mkdir()
    cleared = cli(path, "cleanup", str(path), "--min-age-seconds", "0")
    assert cleared.returncode == 0, cleared.stderr
    assert json.loads(cleared.stdout)["removed"] == []
    assert foreign.is_dir()
