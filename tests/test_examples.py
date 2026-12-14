"""Exercise runnable plugin examples in fresh interpreters."""

import json
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from importlib.metadata import PackageNotFoundError, version
from os import environ
from pathlib import Path
from re import findall
from typing import Final

import pytest

from chooong.datamorph.plugins import PluginRegistry
from chooong.datamorph_specialized.edifact_directory import load_d96a

EXAMPLES: Final = Path(__file__).resolve().parents[1] / "examples"
PLUGINS: Final = EXAMPLES / "plugins"


def example_output(script: Path, working_directory: Path, *arguments: str) -> str:
    result = subprocess.run(
        [sys.executable, "-I", "-X", "utf8", str(script), *arguments],
        cwd=working_directory,
        capture_output=True,
        check=False,
        encoding="utf-8",
        errors="replace",
        timeout=30,
    )
    assert result.returncode == 0, f"{script.name}: {result.stderr}"
    return result.stdout


def test_invoice_format_example_round_trips_wide_identifier(tmp_path: Path) -> None:
    output = example_output(EXAMPLES / "formats" / "run.py", tmp_path)
    _, ndjson = output.split("3 invoices → roundtrip.ndjson\n", 1)
    rows = [json.loads(line) for line in ndjson.splitlines()]
    assert [row["invoice_id"] for row in rows] == [170141183460469231731687303715884105770, 2, 3]
    assert rows[0]["amount"] == "9999999999999999999999999999999999.1234"
    assert rows[0]["received_at"] == "2024-07-01T10:00:00.123456789Z"
    assert rows[1]["note"] == ""
    assert rows[2]["note"] is None


@pytest.mark.parametrize(
    ("script", "normalized", "code"),
    [
        ("normalize_email.py", "Demo+Orders@example.com", "EMAIL_FORMAT_INVALID"),
        ("phone.py", "+12025550101", "PHONE_FORMAT_INVALID"),
    ],
)
def test_contact_example_runs_directly(
    script: str, normalized: str, code: str, tmp_path: Path
) -> None:
    output = example_output(PLUGINS / "contact" / script, tmp_path)
    assert normalized in output
    assert code in output


def test_external_batch_example_runs_directly(tmp_path: Path) -> None:
    try:
        version("datamorph-batch-example")
    except PackageNotFoundError:
        pytest.skip("install the external batch fixture wheel first")
    output = example_output(PLUGINS / "reference/python_batch/increment.py", tmp_path)
    assert "incremented_quantity" in output
    assert "INT64_OVERFLOW" in output


@pytest.mark.skipif(
    environ.get("DATAMORPH_VERIFY_EXAMPLES") != "1", reason="installed-wheel examples job"
)
def test_indexed_plugin_examples_use_the_installed_registry(tmp_path: Path) -> None:
    archive = Path(environ["DATAMORPH_EDIFACT_TEST_D96A"])
    registry = PluginRegistry.with_core(
        edifact_directory=load_d96a(archive),
        pseudonymization_key=bytes(range(32)),
        allowed_external_ids={"reference.python_batch.increment"},
        trusted_distributions={"datamorph-batch-example": "0.1.0"},
    )
    index = (EXAMPLES / "README.md").read_text(encoding="utf-8")
    rows = findall(r"(?m)^\| (`[^|\n]+`) \| \[[^]]+\]\(([^)]+)\)", index)
    examples = {
        plugin: EXAMPLES / script
        for ids, script in rows
        for plugin in findall(r"`([a-z0-9_.]+)`", ids)
    }
    assert set(registry.plugin_ids) == examples.keys()

    def run(script: Path) -> None:
        work = tmp_path / script.relative_to(EXAMPLES).with_suffix("")
        work.mkdir(parents=True)
        args = (str(archive),) if script.name == "edifact_pipeline.py" else ()
        output = example_output(script, work, *args)
        assert output.strip(), script

    with ThreadPoolExecutor(max_workers=4) as executor:
        tuple(executor.map(run, sorted(set(examples.values()))))
