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

from chooong.datamorph.adapters.filesystem import directory_chain
from chooong.datamorph.adapters.publication import publication_lock

WORKSPACE_NAME: Final = re.compile(r"\.datamorph-run-[a-z0-9_]{8}")
OWNER_FILE: Final = ".owner"
OWNER_RECORD: Final = b"DataMorph workspace v1\n"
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
        with (directory / OWNER_FILE).open("xb") as file:
            file.write(OWNER_RECORD)
        yield


def marked_workspace(directory_fd: int) -> bool:
    try:
        fd = os.open(OWNER_FILE, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=directory_fd)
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
            and os.read(fd, len(OWNER_RECORD) + 1) == OWNER_RECORD
        )
    finally:
        os.close(fd)


def remove_workspace(directory: Path, cutoff: int) -> bool:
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
        if not os.path.samestat(current, info) or not marked_workspace(fd):
            return False
        rmtree(directory)
        return True
    finally:
        os.close(fd)


def cleanup_workspaces(directory: Path, *, min_age_seconds: int = DAY_SECONDS) -> tuple[Path, ...]:
    """Remove owned inactive scratch directories older than the retention interval."""
    if os.name != "posix" or not rmtree.avoids_symlink_attacks:
        raise OSError("workspace cleanup requires POSIX locks and symlink-safe directory removal")
    if min_age_seconds < 0:
        raise ValueError("the workspace retention interval cannot be negative")
    parent = directory.absolute()
    directory_chain(parent)
    cutoff = time_ns() - min_age_seconds * NANOSECONDS
    with publication_lock(parent):
        return tuple(
            candidate
            for candidate in sorted(parent.iterdir())
            if WORKSPACE_NAME.fullmatch(candidate.name) and remove_workspace(candidate, cutoff)
        )
