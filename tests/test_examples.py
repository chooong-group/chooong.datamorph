"""Guard direct execution of the contact examples against stdlib shadowing."""

import subprocess
import sys
from pathlib import Path
from typing import Final

import pytest

_CONTACT: Final = Path(__file__).resolve().parents[1] / "examples" / "plugins" / "contact"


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
    result = subprocess.run(
        [sys.executable, "-E", str(_CONTACT / script)],
        cwd=tmp_path,
        capture_output=True,
        check=False,
        encoding="utf-8",
        errors="replace",
        timeout=30,
    )
    assert result.returncode == 0, result.stderr
    assert normalized in result.stdout
    assert code in result.stdout
