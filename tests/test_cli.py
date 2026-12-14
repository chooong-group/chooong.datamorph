"""Exercise the CLI against files and the installed public contracts."""

import json
import os
import subprocess
import sys
from importlib.metadata import version
from pathlib import Path

import pytest


def cli(path: Path, *args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, "-I", "-m", "chooong.datamorph", *args],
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
        "polars",
    )
    assert "dtype" in manifest["parameters_schema"]["required"]


def test_configuration_errors_do_not_echo_keys_or_input_values(orders: Path) -> None:
    orders.write_text('{"source":"private-config-value"}', encoding="utf-8")
    result = cli(orders.parent, "validate", orders.name)
    assert result.returncode == 2
    assert "private-config-value" not in result.stderr
    assert json.loads(result.stderr)["error"]["code"] == "CONFIGURATION_ERROR"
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


def test_cli_runs_only_an_explicitly_approved_external_distribution(tmp_path: Path) -> None:
    from importlib.metadata import PackageNotFoundError

    try:
        installed = version("datamorph-batch-example")
    except PackageNotFoundError:
        pytest.skip("install the external batch fixture wheel first")
    source = tmp_path / "source.ndjson"
    source.write_text('{"quantity":41}\n', encoding="utf-8")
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
                ],
                "sink": {"format": "ndjson", "path": "result.ndjson"},
                "execution": {"allow_python_batch": True},
            }
        ),
        encoding="utf-8",
    )
    args = ("run", config.name, "--allow-plugin", "reference.python_batch.increment")
    without_pin = cli(tmp_path, *args)
    assert without_pin.returncode == 1
    assert json.loads(without_pin.stderr)["error"]["code"] == "PLUGIN_REGISTRATION_ERROR"
    wrong_version = cli(tmp_path, *args, "--trust-distribution", "datamorph-batch-example==0")
    assert wrong_version.returncode == 1
    assert json.loads(wrong_version.stderr)["error"]["code"] == "PLUGIN_REGISTRATION_ERROR"
    approved = cli(tmp_path, *args, "--trust-distribution", f"datamorph-batch-example=={installed}")
    assert approved.returncode == 0, approved.stderr
    assert json.loads((tmp_path / "result.ndjson").read_text(encoding="utf-8")) == {"quantity": 42}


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
    foreign = path / ".datamorph-run-foreign0"
    foreign.mkdir()
    cleared = cli(path, "cleanup", str(path), "--min-age-seconds", "0")
    assert cleared.returncode == 0, cleared.stderr
    assert json.loads(cleared.stdout)["removed"] == []
    assert foreign.is_dir()
