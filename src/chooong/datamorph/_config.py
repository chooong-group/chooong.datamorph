"""Validation for the local Parquet pipeline configuration."""

from enum import StrEnum
from pathlib import Path
from typing import Annotated, Self

from pydantic import BaseModel, BeforeValidator, ConfigDict, Field, model_validator

from chooong.datamorph.plugins import Step


def _local_path(value: object) -> str:
    if isinstance(value, Path):
        value = str(value)
    if not isinstance(value, str) or not value.strip() or "\0" in value or "://" in value:
        raise ValueError("expected a local file path")
    return value


_LocalPath = Annotated[Path, Field(strict=False), BeforeValidator(_local_path)]


class _Format(StrEnum):
    PARQUET = "parquet"


class _Action(StrEnum):
    ABORT = "abort"
    REJECT_ROW = "reject_row"


class _ErrorFormat(StrEnum):
    NDJSON = "ndjson"
    PARQUET = "parquet"


class _Config(BaseModel):
    model_config = ConfigDict(
        extra="forbid",
        strict=True,
        frozen=True,
        revalidate_instances="always",
        hide_input_in_errors=True,
    )


class ParquetSource(_Config):
    format: Annotated[_Format, Field(strict=False)]
    path: _LocalPath


class ParquetSink(ParquetSource):
    overwrite: bool = False


class _ErrorSink(_Config):
    format: Annotated[_ErrorFormat, Field(strict=False)]
    path: _LocalPath
    overwrite: bool = False


class _ErrorHandling(_Config):
    action: Annotated[_Action, Field(strict=False)] = _Action.ABORT
    include_raw_value: bool = False
    sink: _ErrorSink | None = None

    @model_validator(mode="after")
    def _reject_options(self) -> Self:
        if self.action is _Action.ABORT and (self.include_raw_value or self.sink is not None):
            raise ValueError("the error sink and raw values require action 'reject_row'")
        return self


class PipelineConfig(_Config):
    """Version 1 of the JSON pipeline configuration."""

    schema_version: Annotated[int, Field(ge=1, le=1)]
    source: ParquetSource
    steps: Annotated[tuple[Step, ...], Field(strict=False)]
    sink: ParquetSink
    error_handling: _ErrorHandling = Field(default_factory=_ErrorHandling)

    @model_validator(mode="after")
    def _unique_steps(self) -> Self:
        seen: set[str] = set()
        for step in self.steps:
            if step.id in seen:
                raise ValueError(f"duplicate step ID {step.id!r}")
            seen.add(step.id)
        return self
