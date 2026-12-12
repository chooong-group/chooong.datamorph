"""Host-defined containment for pipeline-controlled local paths."""

import os
import stat
from dataclasses import dataclass
from pathlib import Path
from platform import system

from chooong.datamorph.core.errors import DataMorphError


class PathPolicyError(DataMorphError, ValueError):
    """A local path violates the host's filesystem policy."""

    code = "PATH_POLICY_ERROR"


def _directory_chain(path: Path) -> None:
    if ".." in path.parts:
        raise PathPolicyError("restricted paths cannot contain parent traversal")
    for parent in (*reversed(path.parents), path):
        info = parent.lstat()
        if not stat.S_ISDIR(info.st_mode):
            raise PathPolicyError("restricted paths require directories without symlinks")
        # A sticky ancestor such as /tmp still protects entries owned by the
        # service or root. The root and working directories must be private
        # against writes by other uids.
        trusted = info.st_uid in (0, os.geteuid())
        writable = bool(info.st_mode & (stat.S_IWGRP | stat.S_IWOTH))
        sticky_ancestor = parent != path and bool(info.st_mode & stat.S_ISVTX)
        if not trusted or (writable and not sticky_ancestor):
            raise PathPolicyError("restricted parent directories must have trusted writers")


def _inside(path: Path, roots: tuple[Path, ...]) -> None:
    if not any(path.is_relative_to(root) for root in roots):
        raise PathPolicyError("pipeline path is outside the configured roots")


def _check_file(path: Path, roots: tuple[Path, ...], *, output: bool = False) -> None:
    path = path.absolute()
    _inside(path, roots)
    _directory_chain(path.parent)
    try:
        info = path.lstat()
    except FileNotFoundError:
        if output:
            return
        raise
    if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
        raise PathPolicyError("restricted paths require regular files without links")
    if info.st_uid not in (0, os.geteuid()) or info.st_mode & (stat.S_IWGRP | stat.S_IWOTH):
        raise PathPolicyError("restricted files must have trusted writers")


@dataclass(frozen=True, slots=True)
class FileSystemPolicy:
    """Restrict local pipeline paths to Linux trees controlled by the service or root."""

    source_roots: tuple[Path, ...]
    output_roots: tuple[Path, ...]
    scratch_roots: tuple[Path, ...]

    def __post_init__(self) -> None:
        if system() != "Linux":
            raise PathPolicyError("restricted filesystem mode requires Linux")
        for roots in (self.source_roots, self.output_roots, self.scratch_roots):
            if not roots:
                raise PathPolicyError("each filesystem allowlist requires at least one root")
            for root in roots:
                if not root.is_absolute():
                    raise PathPolicyError("filesystem roots must be absolute")
                _directory_chain(root)

    def _check(self, source: Path, sinks: tuple[Path, ...], scratch: Path | None) -> None:
        _check_file(source, self.source_roots)
        for sink in sinks:
            _check_file(sink, self.output_roots, output=True)
        # Final output still stages on the destination filesystem. Only
        # intermediate checkpoints can use a separate scratch directory.
        if scratch is not None:
            scratch = scratch.absolute()
            _inside(scratch, self.scratch_roots)
            _directory_chain(scratch)


@dataclass(frozen=True, slots=True)
class _PathScope:
    policy: FileSystemPolicy
    source: Path
    sinks: tuple[Path, ...]
    scratch: Path | None

    def check(self) -> None:
        self.policy._check(self.source, self.sinks, self.scratch)
