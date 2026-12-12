"""Public categories shared by the pipeline and plugin APIs."""

from typing import ClassVar


class DataMorphError(Exception):
    """Base for DataMorph errors with a stable code and optional record context."""

    code = "DATAMORPH_ERROR"
    record_index: ClassVar[int | None] = None
    field: str | None = None


class SourceError(DataMorphError, ValueError):
    """An input cannot be used as a pipeline source."""

    code = "SOURCE_ERROR"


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
