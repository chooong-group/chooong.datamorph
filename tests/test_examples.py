"""Verify that the shipped example scripts run as documented."""

import subprocess
import sys
from pathlib import Path
from typing import Final

import pytest

_EXAMPLES: Final = Path(__file__).resolve().parents[1] / "examples"
_SCRIPTS: Final = sorted(path.relative_to(_EXAMPLES).as_posix() for path in _EXAMPLES.rglob("*.py"))


@pytest.mark.parametrize("script", _SCRIPTS)
def test_example_runs_directly_from_installed_package(script: str, tmp_path: Path) -> None:
    result = subprocess.run(
        [sys.executable, "-E", str(_EXAMPLES / script)],
        cwd=tmp_path,
        capture_output=True,
        check=False,
        encoding="utf-8",
        errors="replace",
        timeout=30,
    )
    assert result.returncode == 0, result.stderr
    assert result.stdout.strip()
