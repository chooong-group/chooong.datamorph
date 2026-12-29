"""DataMorph's public pipeline API and native Rust module."""

from chooong.datamorph import rust
from chooong.datamorph.adapters.filesystem import FileSystemPolicy, PathPolicyError
from chooong.datamorph.adapters.generation import (
    PublicationArtifact,
    PublicationDurabilityError,
    PublicationManifest,
    recover_publication,
)
from chooong.datamorph.adapters.native_plan import NativeExecutionPlan
from chooong.datamorph.adapters.workspace import (
    RunInterrupted,
    cancel_on_sigterm,
    cleanup_workspaces,
)
from chooong.datamorph.core.config import PipelineConfig, PublicationConfig
from chooong.datamorph.core.diagnostics import DiagnosticAction, DiagnosticRule
from chooong.datamorph.core.errors import (
    ConfigurationError,
    DataMorphError,
    DataMorphIOError,
    ErrorContext,
    ErrorOperation,
    ExecutionError,
    FileAccessError,
    MissingFileError,
    OutputLimitError,
    PluginError,
    PublicationConflictError,
    PublicationError,
    PublicationIntegrityError,
    PublicationIOError,
    ResourceLimitError,
    SchemaError,
    SecurityError,
    SourceChangedError,
    SourceError,
    SourceErrorCode,
    SourceLimitError,
    SourceRecordError,
)
from chooong.datamorph.pipeline import (
    ExecutionPlan,
    ExecutionReport,
    PartialPublicationError,
    Pipeline,
    PipelineAbort,
)

__all__ = [
    "ConfigurationError",
    "DataMorphError",
    "DataMorphIOError",
    "DiagnosticAction",
    "DiagnosticRule",
    "ErrorContext",
    "ErrorOperation",
    "ExecutionError",
    "ExecutionPlan",
    "ExecutionReport",
    "FileAccessError",
    "FileSystemPolicy",
    "MissingFileError",
    "NativeExecutionPlan",
    "OutputLimitError",
    "PartialPublicationError",
    "PathPolicyError",
    "Pipeline",
    "PipelineAbort",
    "PipelineConfig",
    "PluginError",
    "PublicationArtifact",
    "PublicationConfig",
    "PublicationConflictError",
    "PublicationDurabilityError",
    "PublicationError",
    "PublicationIntegrityError",
    "PublicationIOError",
    "PublicationManifest",
    "ResourceLimitError",
    "RunInterrupted",
    "SchemaError",
    "SecurityError",
    "SourceChangedError",
    "SourceError",
    "SourceErrorCode",
    "SourceLimitError",
    "SourceRecordError",
    "cancel_on_sigterm",
    "cleanup_workspaces",
    "recover_publication",
    "rust",
]
