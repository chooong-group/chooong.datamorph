"""Own scratch workspaces and remove stale runs without disturbing active writers."""

import errno
import os
import re
import signal
import stat
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from shutil import rmtree
from time import time_ns
from types import FrameType
from typing import Final, Never

if os.name == "posix":
    from fcntl import LOCK_EX, LOCK_NB, flock

from chooong.datamorph.core.filesystem import _directory_chain
from chooong.datamorph.core.publication import _publication_lock

_WORKSPACE_NAME: Final = re.compile(r"\.datamorph-run-[a-z0-9_]{8}")
_OWNER_FILE: Final = ".owner"
_OWNER_RECORD: Final = b"DataMorph workspace v1\n"
_NANOSECONDS: Final = 1_000_000_000
_DAY_SECONDS: Final = 86_400


class RunInterrupted(KeyboardInterrupt):
    """A host requested cancellation with SIGTERM."""


@contextmanager
def cancel_on_sigterm() -> Iterator[None]:
    """Convert SIGTERM to an exception within a host's main-thread run block."""

    def interrupt(_signum: int, _frame: FrameType | None) -> Never:
        raise RunInterrupted("run interrupted by SIGTERM")

    previous = signal.signal(signal.SIGTERM, interrupt)
    try:
        yield
    finally:
        signal.signal(signal.SIGTERM, previous)


@contextmanager
def _hold_workspace(directory: Path) -> Iterator[None]:
    if os.name != "posix":
        yield
        return
    with _publication_lock(directory):
        with (directory / _OWNER_FILE).open("xb") as file:
            file.write(_OWNER_RECORD)
        yield


def _marked_workspace(directory_fd: int) -> bool:
    try:
        fd = os.open(_OWNER_FILE, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=directory_fd)
    except FileNotFoundError:
        return False
    except OSError as exc:
        if exc.errno == errno.ELOOP:
            return False
        raise
    try:
        info = os.fstat(fd)
        return (
            stat.S_ISREG(info.st_mode)
            and info.st_uid == os.geteuid()
            and info.st_nlink == 1
            and os.read(fd, len(_OWNER_RECORD) + 1) == _OWNER_RECORD
        )
    finally:
        os.close(fd)


def _remove_workspace(directory: Path, cutoff: int) -> bool:
    try:
        fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    except OSError as exc:
        if exc.errno in (errno.ENOENT, errno.ELOOP, errno.ENOTDIR):
            return False
        raise
    try:
        info = os.fstat(fd)
        if info.st_uid != os.geteuid() or info.st_mode & 0o077 or info.st_mtime_ns >= cutoff:
            return False
        try:
            flock(fd, LOCK_EX | LOCK_NB)
        except BlockingIOError:
            return False
        try:
            current = directory.lstat()
        except FileNotFoundError:
            return False
        if not os.path.samestat(current, info) or not _marked_workspace(fd):
            return False
        rmtree(directory)
        return True
    finally:
        os.close(fd)


def cleanup_workspaces(directory: Path, *, min_age_seconds: int = _DAY_SECONDS) -> tuple[Path, ...]:
    """Remove owned inactive scratch directories older than the retention interval."""
    if os.name != "posix" or not rmtree.avoids_symlink_attacks:
        raise OSError("workspace cleanup requires POSIX locks and symlink-safe directory removal")
    if min_age_seconds < 0:
        raise ValueError("the workspace retention interval cannot be negative")
    parent = directory.absolute()
    _directory_chain(parent)
    cutoff = time_ns() - min_age_seconds * _NANOSECONDS
    with _publication_lock(parent):
        return tuple(
            candidate
            for candidate in sorted(parent.iterdir())
            if _WORKSPACE_NAME.fullmatch(candidate.name) and _remove_workspace(candidate, cutoff)
        )
