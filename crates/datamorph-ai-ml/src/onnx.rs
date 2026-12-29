//! ONNX inference using a host-provisioned shared library and verified in-memory model graphs.

mod embedded;
mod text;

use std::num::NonZeroUsize;
use std::path::Path;

use ort::environment::Environment;
use ort::ep;
use ort::logging::LogLevel;
use ort::session::Session;
use ort::value::{Outlet, TensorElementType, TensorRef, ValueType};

use crate::{Embedding, MlError, ModelKey, ModelSpec};

pub use text::{EmbeddingSettings, OnnxEmbedding, Pooling};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Backend {
    Cpu,
    #[cfg(feature = "coreml")]
    CoreMl,
    #[cfg(feature = "cuda")]
    Cuda,
}

#[derive(Clone, Copy)]
pub struct Execution {
    pub backend: Backend,
    pub threads: NonZeroUsize,
}

#[derive(Clone, Copy)]
pub struct InferenceLimits {
    pub max_model_bytes: NonZeroUsize,
    pub max_batch: NonZeroUsize,
    pub max_tensor_elements: NonZeroUsize,
}

/// Own the ORT environment explicitly and reuse it for the process's sessions.
pub struct OnnxRuntime {
    environment: Environment,
}

impl OnnxRuntime {
    /// Initialize once with an explicit, trusted ONNX Runtime 1.31 shared library.
    pub fn load(library: &Path) -> Result<Self, MlError> {
        let path = library
            .canonicalize()
            .map_err(|_| MlError::RuntimeUnavailable)?;
        let environment = ort::init_from(path)
            .map_err(|_| MlError::RuntimeUnavailable)?
            .with_telemetry(false)
            .with_logger(std::sync::Arc::new(|_, _, _, _, _| {}))
            .build()
            .map_err(|_| MlError::RuntimeUnavailable)?;
        Ok(Self { environment })
    }

    fn session(
        &self,
        spec: &ModelSpec,
        execution: Execution,
        limits: InferenceLimits,
    ) -> Result<Session, MlError> {
        let bytes = spec.graph.read_verified(limits.max_model_bytes)?;
        embedded::validate(&bytes)?;
        let mut builder = Session::builder(&self.environment)
            .map_err(|_| MlError::RuntimeUnavailable)?
            .with_log_level(LogLevel::Error)
            .map_err(|_| MlError::RuntimeUnavailable)?
            .with_intra_threads(execution.threads.get())
            .map_err(|_| MlError::InvalidConfiguration)?
            .with_intra_op_spinning(false)
            .map_err(|_| MlError::InvalidConfiguration)?;
        let provider: Option<ep::ExecutionProviderDispatch> = match execution.backend {
            Backend::Cpu => None,
            #[cfg(feature = "coreml")]
            Backend::CoreMl => Some(
                ep::CoreML::default()
                    .with_compute_units(ep::coreml::ComputeUnits::CPUAndGPU)
                    .with_model_format(ep::coreml::ModelFormat::MLProgram)
                    .build(),
            ),
            #[cfg(feature = "cuda")]
            Backend::Cuda => Some(ep::CUDA::default().build()),
        };
        if let Some(provider) = provider {
            builder = builder
                .with_execution_providers([provider.error_on_failure()])
                .map_err(|_| MlError::BackendUnavailable)?
                .with_disable_cpu_fallback()
                .map_err(|_| MlError::BackendUnavailable)?;
        }
        builder
            .commit_from_memory(&bytes)
            .map_err(|_| match execution.backend {
                Backend::Cpu => MlError::InvalidModel,
                #[cfg(any(feature = "cuda", feature = "coreml"))]
                _ => MlError::BackendUnavailable,
            })
    }
}

/// A float32, rank-two ONNX projection with one input and one output tensor.
pub struct OnnxProjection {
    session: Session,
    limits: InferenceLimits,
    model: ModelKey,
    input_width: NonZeroUsize,
    output_width: NonZeroUsize,
}

impl OnnxProjection {
    pub fn load(
        runtime: &OnnxRuntime,
        spec: &ModelSpec,
        execution: Execution,
        limits: InferenceLimits,
        input_width: NonZeroUsize,
        output_width: NonZeroUsize,
    ) -> Result<Self, MlError> {
        elements(limits, limits.max_batch.get(), input_width.get())?;
        elements(limits, limits.max_batch.get(), output_width.get())?;
        let session = runtime.session(spec, execution, limits)?;
        let [input] = session.inputs() else {
            return Err(MlError::InvalidModel);
        };
        let [output] = session.outputs() else {
            return Err(MlError::InvalidModel);
        };
        check_tensor(
            input,
            TensorElementType::Float32,
            &[None, Some(input_width.get())],
        )?;
        check_tensor(
            output,
            TensorElementType::Float32,
            &[None, Some(output_width.get())],
        )?;
        Ok(Self {
            session,
            limits,
            model: spec.key.clone(),
            input_width,
            output_width,
        })
    }

    pub fn run(&mut self, rows: NonZeroUsize, values: &[f32]) -> Result<Vec<Embedding>, MlError> {
        let rows = rows.get();
        let expected = elements(self.limits, rows, self.input_width.get())?;
        if expected != values.len() || values.iter().any(|value| !value.is_finite()) {
            return Err(MlError::InvalidInput);
        }
        let tensor = TensorRef::from_array_view(([rows, self.input_width.get()], values))
            .map_err(|_| MlError::InvalidInput)?;
        let outputs = self
            .session
            .run(ort::inputs![tensor])
            .map_err(|_| MlError::InvalidInput)?;
        let (_, output) = outputs.iter().next().ok_or(MlError::InvalidOutput)?;
        let (shape, values) = output
            .try_extract_tensor::<f32>()
            .map_err(|_| MlError::InvalidOutput)?;
        let width = self.output_width.get();
        if **shape != [rows as i64, width as i64]
            || values.len() != elements(self.limits, rows, width)?
        {
            return Err(MlError::InvalidOutput);
        }
        values
            .chunks_exact(width)
            .map(|row| {
                Embedding::for_model(row.to_vec(), self.model.clone())
                    .map_err(|_| MlError::InvalidOutput)
            })
            .collect()
    }
}

fn elements(limits: InferenceLimits, rows: usize, width: usize) -> Result<usize, MlError> {
    if rows > limits.max_batch.get() {
        return Err(MlError::LimitExceeded);
    }
    rows.checked_mul(width)
        .filter(|&count| count <= limits.max_tensor_elements.get() && i64::try_from(count).is_ok())
        .ok_or(MlError::LimitExceeded)
}

fn check_tensor(
    outlet: &Outlet,
    kind: TensorElementType,
    dims: &[Option<usize>],
) -> Result<(), MlError> {
    let ValueType::Tensor { ty, shape, .. } = outlet.dtype() else {
        return Err(MlError::InvalidModel);
    };
    if *ty != kind
        || shape.len() != dims.len()
        || shape.iter().zip(dims).any(|(&actual, required)| {
            actual < -1
                || actual == 0
                || (actual != -1 && required.is_some_and(|dim| i64::try_from(dim) != Ok(actual)))
        })
    {
        return Err(MlError::InvalidModel);
    }
    Ok(())
}
