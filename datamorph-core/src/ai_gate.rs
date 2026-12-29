//! Optional AI runtime and adapters for Rust hosts.

pub use datamorph_ai_runtime::*;

mod file_step;
pub use file_step::{AiColumnStep, AiColumnType, AiTextStep};
pub(crate) use file_step::{is_ai_file_step, wait};

/// Additional NDJSON artifacts for AI diagnostics in a POSIX generation.
#[cfg(unix)]
pub struct AiIssueSinks {
    pub review: String,
    pub quarantine: String,
    pub select: Box<dyn Fn(&crate::execution::DiagnosticEvent) -> IssueDestination + Send + Sync>,
}

#[cfg(unix)]
mod checkpoint;
#[cfg(unix)]
pub use checkpoint::FileCheckpointStore;
