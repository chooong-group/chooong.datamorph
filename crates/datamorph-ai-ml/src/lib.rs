//! Optional, local inference and vector operations. The file engine has no dependency on this crate.

mod classical;
mod registry;
mod vectors;

#[cfg(feature = "onnx")]
pub mod onnx;

pub use classical::{Anomaly, LinearClassifier, NearestCentroid, ZScoreDetector};
pub use registry::{Artifact, ModelKey, ModelRegistry, ModelSpec, Sha256Digest};
pub use vectors::{Embedding, EmbeddingProvider, Neighbor, VectorIndex};

/// Stable errors omit the local path, model payload and input data.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum MlError {
    InvalidConfiguration,
    DuplicateModel,
    ModelNotFound,
    AssetUnavailable,
    ChecksumMismatch,
    LimitExceeded,
    InvalidModel,
    RuntimeUnavailable,
    BackendUnavailable,
    InvalidInput,
    InvalidOutput,
    DuplicateItem,
}

impl std::fmt::Display for MlError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "{self:?}")
    }
}

impl std::error::Error for MlError {}
