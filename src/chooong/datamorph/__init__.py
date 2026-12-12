"""DataMorph's public pipeline API and native Rust module."""

from chooong.datamorph import rust
from chooong.datamorph.core.config import PipelineConfig, PublicationConfig
from chooong.datamorph.core.diagnostics import DiagnosticAction, DiagnosticRule
from chooong.datamorph.core.engine import (
    ExecutionPlan,
    ExecutionReport,
    PartialPublicationError,
    Pipeline,
    PipelineAbort,
)
from chooong.datamorph.core.errors import (
    DataMorphError,
    PluginError,
    PublicationError,
    SchemaError,
    SourceChangedError,
    SourceError,
    SourceErrorCode,
    SourceRecordError,
)
from chooong.datamorph.core.filesystem import FileSystemPolicy, PathPolicyError
from chooong.datamorph.core.generation import (
    PublicationArtifact,
    PublicationDurabilityError,
    PublicationManifest,
    recover_publication,
)
from chooong.datamorph.core.workspace import RunInterrupted, cancel_on_sigterm, cleanup_workspaces

__all__ = [
    "DataMorphError",
    "DiagnosticAction",
    "DiagnosticRule",
    "ExecutionPlan",
    "ExecutionReport",
    "FileSystemPolicy",
    "PartialPublicationError",
    "PathPolicyError",
    "Pipeline",
    "PipelineAbort",
    "PipelineConfig",
    "PluginError",
    "PublicationArtifact",
    "PublicationConfig",
    "PublicationDurabilityError",
    "PublicationError",
    "PublicationManifest",
    "RunInterrupted",
    "SchemaError",
    "SourceChangedError",
    "SourceError",
    "SourceErrorCode",
    "SourceRecordError",
    "cancel_on_sigterm",
    "cleanup_workspaces",
    "recover_publication",
    "rust",
]
