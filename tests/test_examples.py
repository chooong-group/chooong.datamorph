"""Exercise runnable plugin examples in fresh interpreters."""

import subprocess
import sys
from importlib.metadata import PackageNotFoundError, version
from pathlib import Path
from typing import Final

import pytest

PLUGINS: Final = Path(__file__).resolve().parents[1] / "examples" / "plugins"


def example_output(script: str, working_directory: Path) -> str:
    result = subprocess.run(
        [sys.executable, "-E", str(PLUGINS / script)],
        cwd=working_directory,
        capture_output=True,
        check=False,
        encoding="utf-8",
        errors="replace",
        timeout=30,
    )
    assert result.returncode == 0, result.stderr
    return result.stdout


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
    output = example_output(f"contact/{script}", tmp_path)
    assert normalized in output
    assert code in output


def test_external_batch_example_runs_directly(tmp_path: Path) -> None:
    try:
        version("datamorph-batch-example")
    except PackageNotFoundError:
        pytest.skip("install the external batch fixture wheel first")
    output = example_output("reference/python_batch/increment.py", tmp_path)
    assert "incremented_quantity" in output
    assert "INT64_OVERFLOW" in output
