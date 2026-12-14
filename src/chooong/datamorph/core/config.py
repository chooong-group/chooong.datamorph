"""Validation for local pipeline configuration."""

from enum import StrEnum
from pathlib import Path
from typing import Annotated, Literal, Self

from pydantic import BaseModel, BeforeValidator, ConfigDict, Field, ValidationError, model_validator

from chooong.datamorph.core.diagnostics import DiagnosticRule
from chooong.datamorph.core.errors import ConfigurationError, ErrorContext, ErrorOperation
from chooong.datamorph.core.plugin_api import Step, StepValidationError
from chooong.datamorph.core.resources import MAX_CONFIG_BYTES, ResourceBudget, limit
from chooong.datamorph.core.spreadsheet import escape_label


def local_path(value: object) -> str:
    if isinstance(value, Path):
        value = str(value)
    if not isinstance(value, str) or not value.strip() or "\0" in value or "://" in value:
        raise ValueError("expected a local file path")
    return value


LocalPath = Annotated[Path, Field(strict=False), BeforeValidator(local_path)]


class Format(StrEnum):
    PARQUET = "parquet"
    CSV = "csv"
    NDJSON = "ndjson"

    @property
    def label(self) -> str:
        return "Parquet" if self is Format.PARQUET else self.value.upper()


class Action(StrEnum):
    ABORT = "abort"
    REJECT_ROW = "reject_row"


class ErrorFormat(StrEnum):
    NDJSON = "ndjson"
    PARQUET = "parquet"


class Config(BaseModel):
    model_config = ConfigDict(
        extra="forbid",
        strict=True,
        frozen=True,
        revalidate_instances="always",
        hide_input_in_errors=True,
    )


class SourceChecks(Config):
    min_rows: Annotated[int, Field(ge=0)] = 0
    max_rows: Annotated[int, Field(ge=0)] | None = None
    sha256: Annotated[str, Field(pattern=r"^[a-f0-9]{64}$")] | None = None

    @model_validator(mode="after")
    def row_range(self) -> Self:
        if self.max_rows is not None and self.min_rows > self.max_rows:
            raise ValueError("min_rows must not exceed max_rows")
        return self


class ParquetSource(SourceChecks):
    format: Literal[Format.PARQUET]
    path: LocalPath


class WideIntegers(StrEnum):
    REJECT = "reject"
    STRING = "string"


class ParquetSink(Config):
    format: Literal[Format.PARQUET]
    path: LocalPath
    wide_integers: Annotated[WideIntegers, Field(strict=False)] = WideIntegers.REJECT
    overwrite: bool = False


class TextColumn(Config):
    name: Annotated[str, Field(min_length=1)]
    dtype: Annotated[str, Field(min_length=1)]


class TextSource(SourceChecks):
    model_config = ConfigDict(serialize_by_alias=True)

    path: LocalPath
    columns: Annotated[tuple[TextColumn, ...], Field(alias="schema", min_length=1, strict=False)]

    @model_validator(mode="after")
    def unique_columns(self) -> Self:
        if len({column.name for column in self.columns}) != len(self.columns):
            raise ValueError("the text schema contains duplicate column names")
        return self


class CsvOptions(Config):
    delimiter: Annotated[str, Field(min_length=1, max_length=1, pattern=r"^[\x20-\x7e\t]$")] = ","
    null_marker: Annotated[str, Field(min_length=1)] = r"\N"

    @model_validator(mode="after")
    def csv_dialect(self) -> Self:
        if self.delimiter == '"':
            raise ValueError("the CSV delimiter cannot be a double quote")
        if any(char in self.null_marker for char in (self.delimiter, '"', "\r", "\n", "\0")):
            raise ValueError(
                "the CSV null marker cannot contain the delimiter, quotes, CR, LF or NUL"
            )
        self.null_marker.encode("utf-8")
        return self


class CsvEncoding(StrEnum):
    UTF8 = "utf-8"
    WINDOWS1252 = "windows-1252"
    LATIN1 = "iso-8859-1"


class CsvNested(StrEnum):
    REJECT = "reject"
    JSON = "json"


class CsvSource(TextSource, CsvOptions):
    format: Literal[Format.CSV]
    encoding: Annotated[CsvEncoding, Field(strict=False)] = CsvEncoding.UTF8
    nested: Annotated[CsvNested, Field(strict=False)] = CsvNested.REJECT


class UnknownFields(StrEnum):
    ERROR = "error"
    IGNORE = "ignore"


class MissingFields(StrEnum):
    NULL = "null"
    ERROR = "error"


class NdjsonSource(TextSource):
    format: Literal[Format.NDJSON]
    unknown_fields: Annotated[UnknownFields, Field(strict=False)] = UnknownFields.ERROR
    missing_fields: Annotated[MissingFields, Field(strict=False)] = MissingFields.NULL


class CsvSink(CsvOptions):
    format: Literal[Format.CSV]
    path: LocalPath
    overwrite: bool = False
    encoding: Annotated[CsvEncoding, Field(strict=False)] = CsvEncoding.UTF8
    nested: Annotated[CsvNested, Field(strict=False)] = CsvNested.REJECT
    bom: bool = False
    spreadsheet_safe: bool = Field(default=False, exclude_if=lambda value: not value)

    @model_validator(mode="after")
    def spreadsheet_null_marker(self) -> Self:
        if self.bom and self.encoding is not CsvEncoding.UTF8:
            raise ValueError("CSV BOM requires UTF-8 output")
        if self.spreadsheet_safe and escape_label(self.null_marker) != self.null_marker:
            raise ValueError("the CSV null marker starts with an unsafe spreadsheet prefix")
        return self


class NdjsonSink(Config):
    format: Literal[Format.NDJSON]
    path: LocalPath
    overwrite: bool = False


type SourceConfig = ParquetSource | CsvSource | NdjsonSource
type TextSourceConfig = CsvSource | NdjsonSource
type SinkConfig = ParquetSink | CsvSink | NdjsonSink
type TextSinkConfig = CsvSink | NdjsonSink


class ErrorSink(Config):
    format: Annotated[ErrorFormat, Field(strict=False)]
    path: LocalPath
    overwrite: bool = False


class ErrorHandling(Config):
    action: Annotated[Action, Field(strict=False)] = Action.ABORT
    include_raw_value: bool = False
    sink: ErrorSink | None = None
    raw_value_rules: tuple[DiagnosticRule, ...] = Field(
        default=(), strict=False, exclude_if=lambda value: not value
    )

    @model_validator(mode="after")
    def reject_options(self) -> Self:
        if self.action is Action.ABORT and (self.include_raw_value or self.sink is not None):
            raise ValueError("the error sink and raw values require action 'reject_row'")
        if self.raw_value_rules and self.sink is None:
            raise ValueError("diagnostic value policies require an error sink")
        if len({rule.field for rule in self.raw_value_rules}) != len(self.raw_value_rules):
            raise ValueError("diagnostic value policies must have distinct fields")
        return self


class Execution(Config):
    allow_python_batch: bool = False
    python_batch_size: Annotated[int, Field(ge=1, le=65_536)] = 16_384
    budgets: ResourceBudget = Field(default_factory=ResourceBudget)
    scratch_directory: LocalPath | None = Field(
        default=None, exclude_if=lambda value: value is None
    )


class PublicationConfig(Config):
    """Commit a complete result generation through one manifest in the sink directory."""

    manifest: LocalPath
    overwrite: bool = False


class PipelineConfig(Config):
    """Version 1 of the JSON pipeline configuration."""

    model_config = ConfigDict(json_schema_extra={"$id": "urn:chooong:datamorph:pipeline:1"})

    schema_version: Annotated[int, Field(ge=1, le=1)]
    source: Annotated[SourceConfig, Field(discriminator="format")]
    steps: Annotated[tuple[Step, ...], Field(strict=False)]
    sink: Annotated[SinkConfig, Field(discriminator="format")]
    error_handling: ErrorHandling = Field(default_factory=ErrorHandling)
    execution: Execution = Field(default_factory=Execution)
    publication: PublicationConfig | None = Field(
        default=None, exclude_if=lambda value: value is None
    )

    @classmethod
    def from_json(cls, data: str | bytes | bytearray, *, max_bytes: int = MAX_CONFIG_BYTES) -> Self:
        """Parse pipeline JSON with a stable DataMorph configuration error."""
        limit("configuration bytes", len(data), max_bytes)
        limit(
            "configuration bytes",
            len(data.encode("utf-8")) if isinstance(data, str) else len(data),
            max_bytes,
        )
        try:
            return cls.model_validate_json(data)
        except ValidationError as cause:
            error = cause.errors(include_url=False, include_input=False)[0]
            path = error["loc"]
            nested = error.get("ctx", {}).get("error")
            failure = ConfigurationError("invalid pipeline configuration")
            if isinstance(nested, StepValidationError) and nested.context is not None:
                context = nested.context
                failure.context = ErrorContext(
                    ErrorOperation.CONFIGURE,
                    step_id=context.step_id,
                    plugin_id=context.plugin_id,
                    config_path=(*path, *(context.config_path or ())),
                )
            else:
                # The discriminator's branch name is part of Pydantic's location, not the JSON.
                if path in (("source",), ("sink",)) and error["type"].startswith("union_tag_"):
                    path = (*path, "format")
                elif path[:1] in (("source",), ("sink",)) and any(
                    path[1:2] == (format_,) for format_ in Format
                ):
                    path = (path[0], *path[2:])
                failure.context = ErrorContext(ErrorOperation.CONFIGURE, config_path=path)
            raise failure from cause

    @model_validator(mode="after")
    def unique_steps(self) -> Self:
        seen: set[str] = set()
        for index, step in enumerate(self.steps):
            if step.id in seen:
                raise StepValidationError(
                    f"duplicate step ID {step.id!r}",
                    context=ErrorContext(
                        ErrorOperation.CONFIGURE,
                        step_id=step.id,
                        plugin_id=step.plugin,
                        config_path=("steps", index, "id"),
                    ),
                )
            seen.add(step.id)
        return self
