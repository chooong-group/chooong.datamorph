//! Measure local text embeddings and the same projection on different execution providers.

use std::{
    env, fs,
    hint::black_box,
    num::NonZeroUsize,
    path::{Path, PathBuf},
    time::Instant,
};

use datamorph_ai_ml::onnx::{
    Backend, EmbeddingSettings, Execution, InferenceLimits, OnnxEmbedding, OnnxProjection,
    OnnxRuntime, Pooling,
};
use datamorph_ai_ml::{EmbeddingProvider, MlError, ModelKey, ModelRegistry, ModelSpec};
use serde_json::{Value, json};

const BATCH: usize = 64;
const WIDTH: usize = 128;

fn nz(n: usize) -> NonZeroUsize {
    NonZeroUsize::new(n).expect("positive fixture limit")
}

fn benchmark(
    count: NonZeroUsize,
    records: usize,
    mut run: impl FnMut() -> Result<(), MlError>,
) -> Result<Value, MlError> {
    for _ in 0..10 {
        run()?;
    }
    let mut times = Vec::with_capacity(count.get());
    for _ in 0..count.get() {
        let start = Instant::now();
        run()?;
        times.push(start.elapsed().as_secs_f64());
    }
    times.sort_unstable_by(f64::total_cmp);
    let quantile = |percent: usize| times[(count.get() * percent).div_ceil(100) - 1] * 1000.0;
    Ok(json!({
        "batch_records": records, "iterations": count.get(),
        "p50_ms": quantile(50), "p95_ms": quantile(95), "p99_ms": quantile(99),
        "records_per_second": (records * count.get()) as f64 / times.iter().sum::<f64>(),
    }))
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<_> = env::args().skip(1).collect();
    let [library, backend, threads, count] = args.as_slice() else {
        return Err("Usage: benchmark ONNX_LIBRARY cpu|coreml|cuda THREADS ITERATIONS".into());
    };
    let backend = match backend.as_str() {
        "cpu" => Backend::Cpu,
        #[cfg(feature = "coreml")]
        "coreml" => Backend::CoreMl,
        #[cfg(feature = "cuda")]
        "cuda" => Backend::Cuda,
        _ => return Err("Backend is unavailable in this build".into()),
    };
    let threads: NonZeroUsize = threads.parse()?;
    let count: NonZeroUsize = count.parse()?;
    if count.get() > 100_000 {
        return Err("Use at most 100000 iterations".into());
    }
    let execution = Execution { backend, threads };
    let limits = InferenceLimits {
        max_model_bytes: nz(128 * 1024),
        max_batch: nz(BATCH),
        max_tensor_elements: nz(32 * 1024),
    };
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../examples/local-ml");
    let mut registry = ModelRegistry::default();
    for mut spec in serde_json::from_slice::<Vec<ModelSpec>>(&fs::read(root.join("models.json"))?)?
    {
        spec.graph.path = root.join(&spec.graph.path);
        if let Some(tokenizer) = &mut spec.tokenizer {
            tokenizer.path = root.join(&tokenizer.path);
        }
        registry.register(spec)?;
    }
    let runtime = OnnxRuntime::load(Path::new(library))?;
    let key = |name: &str| ModelKey::new(name.into(), "1.0.0".parse().expect("fixture version"));
    let projection = registry.get(&key("projection-fixture")?)?;
    let mut projection = OnnxProjection::load(
        &runtime,
        projection,
        execution,
        limits,
        nz(WIDTH),
        nz(WIDTH),
    )?;
    let input = vec![2.0; BATCH * WIDTH];
    let expected = projection.run(nz(BATCH), &input)?;
    if expected.len() != BATCH
        || !expected
            .iter()
            .flat_map(|vector| vector.values())
            .all(|value| (value - 2.25).abs() <= 0.001)
    {
        return Err("Unexpected projection result".into());
    }
    let projection = benchmark(count, BATCH, || {
        black_box(projection.run(nz(BATCH), black_box(&input))?);
        Ok(())
    })?;
    let spec = registry.get(&key("text-fixture")?)?;
    let mut text = OnnxEmbedding::load(
        &runtime,
        spec,
        Execution {
            backend: Backend::Cpu,
            threads,
        },
        limits,
        EmbeddingSettings {
            sequence_length: nz(6),
            dimension: nz(3),
            max_text_bytes: nz(128),
            max_tokenizer_bytes: nz(4096),
            pad_token_id: 0,
            output: "embeddings".into(),
            pooling: Pooling::Mean,
        },
    )?;
    let input = ["Lamp light desk"; BATCH];
    let text = benchmark(count, BATCH, || {
        black_box(text.embed(black_box(&input))?);
        Ok(())
    })?;
    println!(
        "{}",
        json!({
            "architecture": env::consts::ARCH, "os": env::consts::OS,
            "projection_backend": format!("{backend:?}"), "text_backend": "Cpu",
            "cpu_threads": threads, "projection": projection, "text": text,
        })
    );
    Ok(())
}
