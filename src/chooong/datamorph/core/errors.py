"""Public categories shared by the pipeline and plugin APIs."""

import errno
import os
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from enum import StrEnum
from pathlib import Path

from polars.exceptions import ComputeError
from pydantic import ValidationError

type ConfigPath = tuple[str | int, ...]


def first_validation_path(exc: ValidationError) -> ConfigPath:
    return exc.errors(include_url=False, include_context=False, include_input=False)[0]["loc"]


class ErrorOperation(StrEnum):
    """Public stages that can report a DataMorph error."""

    CONFIGURE = "configure"
    COMPILE = "compile"
    READ_SOURCE = "read_source"
    RUN = "run"
    WRITE_OUTPUT = "write_output"
    PUBLISH = "publish"
    RECOVER = "recover"


@dataclass(frozen=True, slots=True)
class ErrorContext:
    """Source-free context available to API and CLI consumers."""

    operation: ErrorOperation
    path: Path | None = None
    step_id: str | None = None
    plugin_id: str | None = None
    config_path: ConfigPath | None = None


class DataMorphError(Exception):
    """Base for DataMorph errors with a stable code and optional record context."""

    code = "DATAMORPH_ERROR"
    record_index: int | None = None
    field: str | None = None
    context: ErrorContext | None = None


class ConfigurationError(DataMorphError, ValueError):
    """A pipeline configuration cannot be loaded or used."""

    code = "CONFIGURATION_ERROR"
    context = ErrorContext(ErrorOperation.CONFIGURE)


class ResourceLimitError(DataMorphError, ValueError):
    """An input or output would exceed a configured resource bound."""

    code = "RESOURCE_LIMIT"


class SourceError(DataMorphError, ValueError):
    """An input cannot be used as a pipeline source."""

    code = "SOURCE_ERROR"


class SourceErrorCode(StrEnum):
    """Source failure codes suitable for machine-readable diagnostics."""

    STRUCTURE_INVALID = "SOURCE_STRUCTURE_INVALID"
    VALUE_INVALID = "SOURCE_VALUE_INVALID"
    RESOURCE_LIMIT = "SOURCE_RESOURCE_LIMIT"


class SourceRecordError(SourceError, ComputeError):
    """A text source had malformed structure or a field of an invalid type."""

    context = ErrorContext(ErrorOperation.READ_SOURCE)

    def __init__(
        self,
        code: SourceErrorCode,
        message: str,
        record_index: int | None,
        field: str | None = None,
    ) -> None:
        self.code = code
        self.record_index = record_index
        self.field = field
        super().__init__(message)


class SourceLimitError(SourceRecordError, ResourceLimitError):
    """A source record exceeded a parser limit."""


class OutputLimitError(ResourceLimitError, OSError):
    """A serialized output record exceeded its size limit."""

    context = ErrorContext(ErrorOperation.WRITE_OUTPUT)

    def __init__(self, message: str, record_index: int | None) -> None:
        self.record_index = record_index
        super().__init__(message)


class SourceChangedError(DataMorphError, RuntimeError):
    """A compiled plan's source changed since its schema was checked."""

    code = "SOURCE_CHANGED"


class SchemaError(DataMorphError, ValueError):
    """A source or output schema is unsupported."""

    code = "SCHEMA_ERROR"


class SecurityError(DataMorphError, ValueError):
    """A host security policy prevented the operation."""

    code = "SECURITY_ERROR"


class PluginError(DataMorphError):
    """A plugin could not be validated, registered or executed."""

    code = "PLUGIN_ERROR"


class PublicationError(DataMorphError):
    """A run encountered a failure while publishing its output."""

    code = "PUBLICATION_ERROR"


class ExecutionError(DataMorphError, ComputeError):
    """The execution engine failed while evaluating a compiled plan."""

    code = "EXECUTION_ERROR"
    context = ErrorContext(ErrorOperation.RUN)


class DataMorphIOError(DataMorphError, OSError):
    """A DataMorph file operation failed."""

    code = "IO_ERROR"


class MissingFileError(DataMorphIOError, FileNotFoundError):
    """An input or required directory was absent."""

    code = "FILE_NOT_FOUND"


class FileAccessError(DataMorphIOError, PermissionError):
    """The host denied access to a required local file."""

    code = "FILE_ACCESS_DENIED"


class PublicationIOError(PublicationError, DataMorphIOError):
    """The system refused to publish a result artifact."""

    code = "PUBLICATION_IO_ERROR"


class PublicationConflictError(PublicationIOError, FileExistsError):
    """A destination is occupied or changed before commit."""

    code = "PUBLICATION_CONFLICT"


class PublicationIntegrityError(PublicationError, ValueError):
    """A publication manifest or artifact failed verification."""

    code = "PUBLICATION_INTEGRITY_ERROR"
    context = ErrorContext(ErrorOperation.RECOVER)


@contextmanager
def file_errors(operation: ErrorOperation, path: Path | None = None) -> Iterator[None]:
    try:
        yield
    except OSError as cause:
        if isinstance(cause, DataMorphError):
            raise
        category: type[DataMorphIOError]
        if operation is ErrorOperation.PUBLISH:
            category = (
                PublicationConflictError
                if isinstance(cause, FileExistsError)
                else (PublicationIOError)
            )
        elif isinstance(cause, FileNotFoundError):
            category = MissingFileError
        elif isinstance(cause, PermissionError):
            category = FileAccessError
        else:
            category = DataMorphIOError
        number = cause.errno or errno.EIO
        failure = category(number, os.strerror(number), cause.filename or path)
        failure.context = ErrorContext(operation, path)
        raise failure from cause
