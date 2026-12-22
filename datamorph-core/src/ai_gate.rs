//! Optional AI runtime and adapters for Rust hosts.

pub use datamorph_ai_runtime::*;

mod file_step;
pub use file_step::AiTextStep;

#[cfg(unix)]
mod checkpoint;
#[cfg(unix)]
pub use checkpoint::FileCheckpointStore;
