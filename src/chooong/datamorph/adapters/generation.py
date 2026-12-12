"""Write and verify generations addressed by a single commit manifest."""

from __future__ import annotations

import hashlib
import os
import stat
from collections.abc import Iterator
from contextlib import contextmanager
from io import BufferedReader
from pathlib import Path
from typing import Annotated, Literal, Self
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, ValidationError, model_validator

from chooong.datamorph.core.errors import (
    ErrorContext,
    ErrorOperation,
    PublicationError,
    PublicationIntegrityError,
    file_errors,
)

Count = Annotated[int, Field(ge=0)]


def validate_artifact_name(name: str) -> None:
    if (
        not name
        or name in (".", "..")
        or ":" in name
        or "/" in name
        or "\\" in name
        or "\0" in name
        or name.endswith((".", " "))
    ):
        raise ValueError("generation artifacts require portable, single-component filenames")


class PublicationDurabilityError(PublicationError, OSError):
    """The commit became visible, but syncing its directory failed."""

    code = "PUBLICATION_DURABILITY_ERROR"

    def __init__(self, manifest: Path) -> None:
        self.manifest = manifest
        self.context = ErrorContext(ErrorOperation.PUBLISH, manifest)
        super().__init__("publication manifest is visible; directory sync failed")


class PublicationArtifact(BaseModel):
    """Filename, byte length and SHA-256 digest within a committed generation."""

    model_config = ConfigDict(frozen=True, strict=True, extra="forbid", hide_input_in_errors=True)
    name: str
    size: Count
    sha256: Annotated[str, Field(pattern=r"^[a-f0-9]{64}$")]

    @model_validator(mode="after")
    def valid_name(self) -> Self:
        validate_artifact_name(self.name)
        return self


class PublicationManifest(BaseModel):
    """Versioned commit record for the result, optional diagnostics, and row counts."""

    model_config = ConfigDict(frozen=True, strict=True, extra="forbid", hide_input_in_errors=True)
    schema_version: Literal[1]
    run_id: UUID
    output: PublicationArtifact
    errors: PublicationArtifact | None
    input_rows: Count
    output_rows: Count
    rejected_rows: Count
    duplicate_rows_removed: Count
    error_count: Count
    error_counts_by_code: dict[str, Count]

    @property
    def generation(self) -> str:
        """Return the generation directory name relative to the manifest's parent."""
        return f"datamorph-generation-{self.run_id.hex}"

    @model_validator(mode="after")
    def valid_counts(self) -> Self:
        if self.input_rows != self.output_rows + self.rejected_rows + self.duplicate_rows_removed:
            raise ValueError("publication row counts do not balance")
        if self.error_count != sum(self.error_counts_by_code.values()):
            raise ValueError("publication error counts do not balance")
        if self.errors is not None and self.errors.name.casefold() == self.output.name.casefold():
            raise ValueError("publication output and diagnostics filenames must be distinct")
        return self


def sync_directory(path: Path) -> None:
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def read_artifact_metadata(file: BufferedReader, name: str) -> PublicationArtifact:
    return PublicationArtifact(
        name=name,
        size=os.fstat(file.fileno()).st_size,
        sha256=hashlib.file_digest(file, "sha256").hexdigest(),
    )


def write_artifact(staged: Path, folder: Path, name: str) -> PublicationArtifact:
    with staged.open("rb") as file:
        os.fchmod(file.fileno(), 0o600)
        os.fsync(file.fileno())
        artifact = read_artifact_metadata(file, name)
    staged.rename(folder / name)
    return artifact


def write_manifest(path: Path, manifest: PublicationManifest) -> None:
    with path.open("x", encoding="utf-8", newline="\n") as file:
        os.fchmod(file.fileno(), 0o600)
        file.write(manifest.model_dump_json() + "\n")
        file.flush()
        os.fsync(file.fileno())


@contextmanager
def read_regular(parent: int, name: str) -> Iterator[BufferedReader]:
    # O_NONBLOCK prevents waiting on a FIFO before descriptor validation.
    fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=parent)
    try:
        if not stat.S_ISREG(os.fstat(fd).st_mode):
            raise PublicationIntegrityError("publication files must be regular files")
        with os.fdopen(fd, "rb", closefd=False) as file:
            yield file
    finally:
        os.close(fd)


def verify_artifact(parent: int, artifact: PublicationArtifact) -> None:
    with read_regular(parent, artifact.name) as file:
        if read_artifact_metadata(file, artifact.name) != artifact:
            raise PublicationIntegrityError(
                f"committed artifact {artifact.name!r} failed integrity verification"
            )


def recover_publication(manifest: Path) -> PublicationManifest:
    """Read the visible commit and verify its files against the recorded checksums."""
    with file_errors(ErrorOperation.RECOVER, manifest):
        return recover_published_generation(manifest)


def recover_published_generation(manifest: Path) -> PublicationManifest:
    if os.name != "posix":
        raise ValueError("generation recovery requires POSIX file descriptors")
    parent = os.open(manifest.parent, os.O_RDONLY | os.O_DIRECTORY)
    try:
        with read_regular(parent, manifest.name) as file:
            try:
                record = PublicationManifest.model_validate_json(file.read())
            except ValidationError as cause:
                raise PublicationIntegrityError("invalid publication manifest") from cause
        generation = os.open(
            record.generation, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=parent
        )
        try:
            verify_artifact(generation, record.output)
            if record.errors is not None:
                verify_artifact(generation, record.errors)
        finally:
            os.close(generation)
    finally:
        os.close(parent)
    return record
