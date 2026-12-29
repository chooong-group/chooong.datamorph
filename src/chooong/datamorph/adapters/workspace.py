"""Own scratch workspaces and remove stale runs without disturbing active writers."""

import os
import signal
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from shutil import rmtree
from time import time_ns
from types import FrameType
from typing import Final, Never

from chooong.datamorph.adapters.filesystem import directory_chain
from chooong.datamorph.adapters.publication import publication_lock

if os.name == "posix":
    from chooong.datamorph.rust import lease_workspace_for_cleanup, mark_workspace

NANOSECONDS: Final = 1_000_000_000
DAY_SECONDS: Final = 86_400


class RunInterrupted(KeyboardInterrupt):
    """A host requested cancellation with SIGTERM."""


@contextmanager
def cancel_on_sigterm() -> Iterator[None]:
    """Convert SIGTERM to an exception within a host's main-thread run block."""

    def interrupt(signum: int, frame: FrameType | None) -> Never:
        raise RunInterrupted("run interrupted by SIGTERM")

    previous = signal.signal(signal.SIGTERM, interrupt)
    try:
        yield
    finally:
        signal.signal(signal.SIGTERM, previous)


@contextmanager
def hold_workspace(directory: Path) -> Iterator[None]:
    if os.name != "posix":
        yield
        return
    with publication_lock(directory):
        mark_workspace(directory)
        yield


def remove_workspace(directory: Path, cutoff: int) -> bool:
    lease = lease_workspace_for_cleanup(directory, cutoff)
    if lease is None:
        return False
    try:
        rmtree(directory)
    finally:
        lease.close()
    return True


def cleanup_workspaces(directory: Path, *, min_age_seconds: int = DAY_SECONDS) -> tuple[Path, ...]:
    """Remove owned inactive scratch directories older than the retention interval."""
    if os.name != "posix" or not rmtree.avoids_symlink_attacks:
        raise OSError("workspace cleanup requires POSIX locks and symlink-safe directory removal")
    if min_age_seconds < 0:
        raise ValueError("the workspace retention interval cannot be negative")
    parent = directory.absolute()
    directory_chain(parent)
    cutoff = max(time_ns() - min_age_seconds * NANOSECONDS, -(2**127))
    with publication_lock(parent):
        return tuple(
            candidate
            for candidate in sorted(parent.iterdir())
            if remove_workspace(candidate, cutoff)
        )
