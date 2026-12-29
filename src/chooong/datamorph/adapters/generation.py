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
    schema_version: Literal[1, 2]
    run_id: UUID
    output: PublicationArtifact
    errors: PublicationArtifact | None
    review: PublicationArtifact | None = Field(default=None, exclude_if=lambda value: value is None)
    quarantine: PublicationArtifact | None = Field(
        default=None, exclude_if=lambda value: value is None
    )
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

    def artifacts(self) -> tuple[PublicationArtifact, ...]:
        """Return the files covered by this commit record."""
        return tuple(
            item
            for item in (self.output, self.errors, self.review, self.quarantine)
            if item is not None
        )

    @model_validator(mode="after")
    def valid_counts(self) -> Self:
        if self.input_rows != self.output_rows + self.rejected_rows + self.duplicate_rows_removed:
            raise ValueError("publication row counts do not balance")
        if self.error_count != sum(self.error_counts_by_code.values()):
            raise ValueError("publication error counts do not balance")
        if self.schema_version == 1:
            if self.review is not None or self.quarantine is not None:
                raise ValueError(
                    "review and quarantine artifacts require publication schema version 2"
                )
        elif self.errors is None or self.review is None or self.quarantine is None:
            raise ValueError("publication schema version 2 requires all three diagnostic artifacts")
        artifacts = self.artifacts()
        if len({item.name.casefold() for item in artifacts}) != len(artifacts):
            raise ValueError("publication output and diagnostics filenames must be distinct")
        return self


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
        parent.verify_generation(
            record.generation,
            [
                (item.name, item.size if item.size <= 2**64 - 1 else None, item.sha256)
                for item in record.artifacts()
            ],
        )
    except InvalidPublicationFile as cause:
        raise PublicationIntegrityError(str(cause)) from None
    finally:
        parent.close()
    return record
