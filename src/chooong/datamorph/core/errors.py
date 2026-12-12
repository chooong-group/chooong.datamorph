"""Public categories shared by the pipeline and plugin APIs."""

from enum import StrEnum

from polars.exceptions import ComputeError


class DataMorphError(Exception):
    """Base for DataMorph errors with a stable code and optional record context."""

    code = "DATAMORPH_ERROR"
    record_index: int | None = None
    field: str | None = None


class SourceError(DataMorphError, ValueError):
    """An input cannot be used as a pipeline source."""

    code = "SOURCE_ERROR"


class SourceErrorCode(StrEnum):
    """Source failure codes suitable for machine-readable diagnostics."""

    STRUCTURE_INVALID = "SOURCE_STRUCTURE_INVALID"
    VALUE_INVALID = "SOURCE_VALUE_INVALID"


class SourceRecordError(SourceError, ComputeError):
    """A text source had malformed structure or a field of an invalid type."""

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


class SourceChangedError(DataMorphError, RuntimeError):
    """A compiled plan's source changed since its schema was checked."""

    code = "SOURCE_CHANGED"


class SchemaError(DataMorphError, ValueError):
    """A source or output schema is unsupported."""

    code = "SCHEMA_ERROR"


class PluginError(DataMorphError):
    """A plugin could not be validated, registered or executed."""

    code = "PLUGIN_ERROR"


class PublicationError(DataMorphError):
    """A run encountered a failure while publishing its output."""

    code = "PUBLICATION_ERROR"
