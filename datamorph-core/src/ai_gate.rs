//! Optional AI runtime and adapters for Rust hosts.

pub use datamorph_ai_runtime::*;

#[cfg(unix)]
mod checkpoint;
#[cfg(unix)]
pub use checkpoint::FileCheckpointStore;
