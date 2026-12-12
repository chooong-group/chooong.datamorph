"""Validation for local pipeline configuration."""

from enum import StrEnum
from pathlib import Path
from typing import Annotated, Literal, Self

from pydantic import BaseModel, BeforeValidator, ConfigDict, Field, ValidationError, model_validator

from chooong.datamorph.core.diagnostics import DiagnosticRule
from chooong.datamorph.core.errors import ConfigurationError
from chooong.datamorph.core.plugin_api import Step
from chooong.datamorph.core.spreadsheet import _escape_label


def _local_path(value: object) -> str:
    if isinstance(value, Path):
        value = str(value)
    if not isinstance(value, str) or not value.strip() or "\0" in value or "://" in value:
        raise ValueError("expected a local file path")
    return value


_LocalPath = Annotated[Path, Field(strict=False), BeforeValidator(_local_path)]


class _Format(StrEnum):
    PARQUET = "parquet"
    CSV = "csv"
    NDJSON = "ndjson"

    @property
    def label(self) -> str:
        return "Parquet" if self is _Format.PARQUET else self.value.upper()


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
    format: Literal[_Format.PARQUET]
    path: _LocalPath


class ParquetSink(ParquetSource):
    overwrite: bool = False


class _TextColumn(_Config):
    name: Annotated[str, Field(min_length=1)]
    dtype: Annotated[str, Field(min_length=1)]


class _TextSource(_Config):
    model_config = ConfigDict(serialize_by_alias=True)

    path: _LocalPath
    columns: Annotated[tuple[_TextColumn, ...], Field(alias="schema", min_length=1, strict=False)]

    @model_validator(mode="after")
    def _unique_columns(self) -> Self:
        if len({column.name for column in self.columns}) != len(self.columns):
            raise ValueError("the text schema contains duplicate column names")
        return self


class _CsvOptions(_Config):
    delimiter: Annotated[str, Field(min_length=1, max_length=1, pattern=r"^[\x20-\x7e\t]$")] = ","
    null_marker: Annotated[str, Field(min_length=1)] = r"\N"

    @model_validator(mode="after")
    def _csv_dialect(self) -> Self:
        if self.delimiter == '"':
            raise ValueError("the CSV delimiter cannot be a double quote")
        if any(char in self.null_marker for char in (self.delimiter, '"', "\r", "\n", "\0")):
            raise ValueError(
                "the CSV null marker cannot contain the delimiter, quotes, CR, LF or NUL"
            )
        self.null_marker.encode("utf-8")
        return self


class CsvSource(_TextSource, _CsvOptions):
    format: Literal[_Format.CSV]


class NdjsonSource(_TextSource):
    format: Literal[_Format.NDJSON]


class CsvSink(_CsvOptions):
    format: Literal[_Format.CSV]
    path: _LocalPath
    overwrite: bool = False
    spreadsheet_safe: bool = Field(default=False, exclude_if=lambda value: not value)

    @model_validator(mode="after")
    def _spreadsheet_null_marker(self) -> Self:
        if self.spreadsheet_safe and _escape_label(self.null_marker) != self.null_marker:
            raise ValueError("the CSV null marker starts with an unsafe spreadsheet prefix")
        return self


class NdjsonSink(_Config):
    format: Literal[_Format.NDJSON]
    path: _LocalPath
    overwrite: bool = False


type _SourceConfig = ParquetSource | CsvSource | NdjsonSource
type _TextSourceConfig = CsvSource | NdjsonSource
type _SinkConfig = ParquetSink | CsvSink | NdjsonSink
type _TextSinkConfig = CsvSink | NdjsonSink


class _ErrorSink(_Config):
    format: Annotated[_ErrorFormat, Field(strict=False)]
    path: _LocalPath
    overwrite: bool = False


class _ErrorHandling(_Config):
    action: Annotated[_Action, Field(strict=False)] = _Action.ABORT
    include_raw_value: bool = False
    sink: _ErrorSink | None = None
    raw_value_rules: tuple[DiagnosticRule, ...] = Field(
        default=(), strict=False, exclude_if=lambda value: not value
    )

    @model_validator(mode="after")
    def _reject_options(self) -> Self:
        if self.action is _Action.ABORT and (self.include_raw_value or self.sink is not None):
            raise ValueError("the error sink and raw values require action 'reject_row'")
        if self.raw_value_rules and self.sink is None:
            raise ValueError("diagnostic value policies require an error sink")
        if len({rule.field for rule in self.raw_value_rules}) != len(self.raw_value_rules):
            raise ValueError("diagnostic value policies must have distinct fields")
        return self


class _Execution(_Config):
    allow_python_batch: bool = False
    python_batch_size: Annotated[int, Field(ge=1, le=65_536)] = 16_384
    scratch_directory: _LocalPath | None = Field(
        default=None, exclude_if=lambda value: value is None
    )


class PublicationConfig(_Config):
    """Commit a complete result generation through one manifest in the sink directory."""

    manifest: _LocalPath
    overwrite: bool = False


class PipelineConfig(_Config):
    """Version 1 of the JSON pipeline configuration."""

    schema_version: Annotated[int, Field(ge=1, le=1)]
    source: Annotated[_SourceConfig, Field(discriminator="format")]
    steps: Annotated[tuple[Step, ...], Field(strict=False)]
    sink: Annotated[_SinkConfig, Field(discriminator="format")]
    error_handling: _ErrorHandling = Field(default_factory=_ErrorHandling)
    execution: _Execution = Field(default_factory=_Execution)
    publication: PublicationConfig | None = Field(
        default=None, exclude_if=lambda value: value is None
    )

    @classmethod
    def from_json(cls, data: str | bytes | bytearray) -> Self:
        """Parse pipeline JSON with a stable DataMorph configuration error."""
        try:
            return cls.model_validate_json(data)
        except ValidationError as cause:
            raise ConfigurationError("invalid pipeline configuration") from cause

    @model_validator(mode="after")
    def _unique_steps(self) -> Self:
        seen: set[str] = set()
        for step in self.steps:
            if step.id in seen:
                raise ValueError(f"duplicate step ID {step.id!r}")
            seen.add(step.id)
        return self
