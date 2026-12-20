"""Host-defined containment for pipeline-controlled local paths."""

from __future__ import annotations

import errno
import os
import stat
from dataclasses import dataclass
from pathlib import Path
from platform import system

from chooong.datamorph.adapters.publication import publication_lock, set_publication_permissions
from chooong.datamorph.core.config import ErrorFormat
from chooong.datamorph.core.errors import (
    ConfigurationError,
    ErrorContext,
    ErrorOperation,
    PublicationConflictError,
    SecurityError,
    SourceError,
    file_errors,
)
from chooong.datamorph.rust import commit_staged_file

if os.name == "posix":
    from chooong.datamorph.rust import (
        RestrictedPathViolation,
        check_directory_chain,
        check_filesystem_roots,
        check_restricted_file,
        check_restricted_scratch,
    )


class PathPolicyError(SecurityError):
    """A local path violates the host's filesystem policy."""

    code = "PATH_POLICY_ERROR"


def directory_chain(path: Path) -> None:
    try:
        check_directory_chain(path)
    except RestrictedPathViolation as cause:
        raise PathPolicyError(str(cause)) from None


@dataclass(frozen=True, slots=True)
class FileSystemPolicy:
    """Restrict local pipeline paths to Linux trees controlled by the service or root."""

    source_roots: tuple[Path, ...]
    output_roots: tuple[Path, ...]
    scratch_roots: tuple[Path, ...]

    def __post_init__(self) -> None:
        if system() != "Linux":
            raise PathPolicyError("restricted filesystem mode requires Linux")
        try:
            check_filesystem_roots(self.source_roots, self.output_roots, self.scratch_roots)
        except RestrictedPathViolation as cause:
            raise PathPolicyError(str(cause)) from None

    def validate_contract(
        self, source: Path, sinks: tuple[Path, ...], scratch: Path | None
    ) -> None:
        try:
            check_restricted_file(source.absolute(), self.source_roots, False)
            for sink in sinks:
                check_restricted_file(sink.absolute(), self.output_roots, True)
            # Only intermediate checkpoints can use a separate scratch directory.
            if scratch is not None:
                check_restricted_scratch(scratch.absolute(), self.scratch_roots)
        except RestrictedPathViolation as cause:
            raise PathPolicyError(str(cause)) from None


@dataclass(frozen=True, slots=True)
class PathScope:
    policy: FileSystemPolicy
    source: Path
    sinks: tuple[Path, ...]
    scratch: Path | None

    def check(self) -> None:
        self.policy.validate_contract(self.source, self.sinks, self.scratch)


@dataclass(frozen=True, slots=True)
class SourceVersion:
    device: int
    inode: int
    size: int
    modified_ns: int
    changed_ns: int

    @classmethod
    def from_stat(cls, info: os.stat_result) -> SourceVersion:
        return cls(info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns)


def stat_if_present(path: Path, *, follow_symlinks: bool = True) -> os.stat_result | None:
    try:
        return path.stat(follow_symlinks=follow_symlinks)
    except FileNotFoundError:
        return None


def same_file(first: Path, second: Path) -> bool:
    if os.fspath(first.resolve()) == os.fspath(second.resolve()):
        return True
    before, after = stat_if_present(first), stat_if_present(second)
    return before is not None and after is not None and os.path.samestat(before, after)


def occupied(path: Path) -> PublicationConflictError:
    failure = PublicationConflictError(errno.EEXIST, os.strerror(errno.EEXIST), path)
    failure.context = ErrorContext(ErrorOperation.PUBLISH, path)
    return failure


@dataclass(frozen=True, slots=True)
class Destination:
    path: Path
    overwrite: bool

    def check(self, *, require_absent: bool = False) -> None:
        if (
            require_absent
            and not self.overwrite
            and stat_if_present(self.path, follow_symlinks=False)
        ):
            raise occupied(self.path)
        info = stat_if_present(self.path)
        if info is not None and not stat.S_ISREG(info.st_mode):
            raise ValueError(f"sink must be a regular file: {self.path}")

    def snapshot(self) -> SourceVersion | None:
        info = stat_if_present(self.path, follow_symlinks=False)
        return SourceVersion.from_stat(info) if info is not None else None

    def publish(self, staged: Path, expected: SourceVersion | None) -> None:
        if self.overwrite and expected is not None:
            with publication_lock(self.path.parent):
                self.commit(staged, expected)
        else:
            self.commit(staged, expected)

    def commit(
        self, staged: Path, expected: SourceVersion | None, *, durable: bool = False
    ) -> None:
        with file_errors(ErrorOperation.PUBLISH, self.path):
            self.commit_file(staged, expected, durable=durable)

    def commit_file(self, staged: Path, expected: SourceVersion | None, *, durable: bool) -> None:
        replace = self.prepare_commit(staged, expected, durable=durable)
        commit_staged_file(staged, self.path, replace=replace)

    def prepare_commit(
        self, staged: Path, expected: SourceVersion | None, *, durable: bool
    ) -> bool:
        current = None
        if self.overwrite and expected is not None:
            current = stat_if_present(self.path, follow_symlinks=False)
            if current is None or SourceVersion.from_stat(current) != expected:
                raise occupied(self.path)
            if not stat.S_ISREG(current.st_mode):
                raise OSError(
                    errno.EINVAL, "overwrite requires a regular destination entry", self.path
                )
        set_publication_permissions(
            staged, self.path if current is not None else None, durable=durable
        )
        if current is not None and self.snapshot() != expected:
            raise occupied(self.path)
        # A free name always uses no-clobber, even if overwrite was enabled.
        return self.overwrite and expected is not None


@dataclass(frozen=True, slots=True)
class ErrorTarget:
    destination: Destination
    format: ErrorFormat


def check_paths(source: Path, output: Destination, error: ErrorTarget | None) -> SourceVersion:
    with file_errors(ErrorOperation.READ_SOURCE, source):
        source_stat = source.stat()
    if not stat.S_ISREG(source_stat.st_mode):
        raise SourceError(f"source must be a regular file: {source}")
    if same_file(source, output.path):
        raise ConfigurationError("source and sink must designate different files")
    output.check()
    if error is not None:
        path = error.destination.path
        if same_file(source, path) or same_file(output.path, path):
            raise ConfigurationError("source, result and error sink must designate different files")
        error.destination.check()
    return SourceVersion.from_stat(source_stat)
