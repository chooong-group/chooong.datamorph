"""Write and verify generations addressed by a single commit manifest."""

from __future__ import annotations

import os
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
from chooong.datamorph.rust import validate_artifact_name as validate_artifact_name

if os.name == "posix":
    from chooong.datamorph.rust import (
        InvalidPublicationFile,
        RecoveryDirectory,
        prepare_generation_artifact,
    )

Count = Annotated[int, Field(ge=0)]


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


def write_artifact(staged: Path, folder: Path, name: str) -> PublicationArtifact:
    size, sha256 = prepare_generation_artifact(staged)
    artifact = PublicationArtifact(name=name, size=size, sha256=sha256)
    staged.rename(folder / name)
    return artifact


def write_manifest(path: Path, manifest: PublicationManifest) -> None:
    with path.open("x", encoding="utf-8", newline="\n") as file:
        os.fchmod(file.fileno(), 0o600)
        file.write(manifest.model_dump_json() + "\n")
        file.flush()
        os.fsync(file.fileno())


def verify_artifact(parent: RecoveryDirectory, artifact: PublicationArtifact) -> None:
    size, sha256 = parent.fingerprint(artifact.name)
    if size != artifact.size or sha256 != artifact.sha256:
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
    parent = RecoveryDirectory(manifest.parent)
    try:
        try:
            record = PublicationManifest.model_validate_json(parent.read_manifest(manifest.name))
        except ValidationError as cause:
            raise PublicationIntegrityError("invalid publication manifest") from cause
        generation = parent.open_child(record.generation)
        try:
            verify_artifact(generation, record.output)
            if record.errors is not None:
                verify_artifact(generation, record.errors)
        finally:
            generation.close()
    except InvalidPublicationFile as cause:
        raise PublicationIntegrityError(str(cause)) from None
    finally:
        parent.close()
    return record
