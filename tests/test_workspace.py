"""Verify that workspace cleanup distinguishes active and foreign directories."""

import os
import signal
import subprocess
import sys
from pathlib import Path

import pytest

from chooong.datamorph import RunInterrupted, cancel_on_sigterm, cleanup_workspaces
from chooong.datamorph.adapters.workspace import hold_workspace


@pytest.mark.skipif(os.name != "posix", reason="POSIX workspace locks")
def test_cleanup_after_hard_kill(tmp_path: Path) -> None:
    directory = tmp_path.resolve()
    foreign = directory / ".datamorph-run-foreign0"
    foreign.mkdir(mode=0o700)
    scratch = directory / ".datamorph-run-crashed0"
    scratch.mkdir(mode=0o700)
    script = """
import sys
import time
from pathlib import Path
from chooong.datamorph.adapters.workspace import hold_workspace
with hold_workspace(Path(sys.argv[1])):
    print("locked", flush=True)
    time.sleep(20)
"""
    with subprocess.Popen(
        [sys.executable, "-c", script, str(scratch)],
        stdout=subprocess.PIPE,
        text=True,
    ) as worker:
        assert worker.stdout is not None
        try:
            assert worker.stdout.readline().strip() == "locked"
            assert cleanup_workspaces(directory, min_age_seconds=0) == ()
        finally:
            worker.kill()
            worker.wait(timeout=10)
    assert cleanup_workspaces(directory, min_age_seconds=0) == (scratch,)
    assert foreign.is_dir()


@pytest.mark.skipif(os.name != "posix", reason="POSIX workspace locks")
def test_retention_and_signal_handler(tmp_path: Path) -> None:
    scratch = tmp_path.resolve() / ".datamorph-run-retain00"
    scratch.mkdir(mode=0o700)
    with hold_workspace(scratch):
        pass
    assert cleanup_workspaces(scratch.parent) == ()
    previous = signal.getsignal(signal.SIGTERM)
    with pytest.raises(RunInterrupted, match="SIGTERM"), cancel_on_sigterm():
        signal.raise_signal(signal.SIGTERM)
    assert signal.getsignal(signal.SIGTERM) is previous


@pytest.mark.skipif(os.name != "posix", reason="POSIX workspace locks")
def test_cleanup_ignores_workspaces_with_linked_ownership_markers(tmp_path: Path) -> None:
    directory = tmp_path.resolve()
    marked = directory / "foreign"
    marked.mkdir(mode=0o700)
    with hold_workspace(marked):
        pass
    owner = marked / ".owner"
    symlink = directory / ".datamorph-run-symlink0"
    hardlink = directory / ".datamorph-run-hardlink"
    symlink.mkdir(mode=0o700)
    hardlink.mkdir(mode=0o700)
    (symlink / ".owner").symlink_to(owner)
    (hardlink / ".owner").hardlink_to(owner)

    assert cleanup_workspaces(directory, min_age_seconds=0) == ()
    assert (symlink / ".owner").is_symlink()
    assert (hardlink / ".owner").samefile(owner)
