#![cfg(feature = "onnx")]

use std::fs;
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};

use datamorph_ai_ml::onnx::{
    Backend, EmbeddingSettings, Execution, InferenceLimits, OnnxEmbedding, OnnxProjection,
    OnnxRuntime, Pooling,
};
use datamorph_ai_ml::{
    EmbeddingProvider, MlError, ModelKey, ModelRegistry, ModelSpec, VectorIndex,
};

fn nz(value: usize) -> NonZeroUsize {
    NonZeroUsize::new(value).unwrap()
}

#[test]
#[ignore = "requires an explicit host-provisioned ONNX Runtime 1.31 shared library"]
fn runs_verified_offline_text_and_numeric_embeddings_with_real_onnx() {
    let library = std::env::var_os("DATAMORPH_ONNX_LIBRARY").expect("set DATAMORPH_ONNX_LIBRARY");
    let runtime = OnnxRuntime::load(Path::new(&library)).unwrap();
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../examples/local-ml");
    let specs: Vec<ModelSpec> =
        serde_json::from_slice(&fs::read(root.join("models.json")).unwrap()).unwrap();
    let mut registry = ModelRegistry::default();
    for mut spec in specs {
        spec.graph.path = root.join(&spec.graph.path);
        if let Some(tokenizer) = &mut spec.tokenizer {
            tokenizer.path = root.join(&tokenizer.path);
        }
        registry.register(spec).unwrap();
    }
    let execution = Execution {
        backend: Backend::Cpu,
        threads: nz(1),
    };
    let limits = InferenceLimits {
        max_model_bytes: nz(128 * 1024),
        max_batch: nz(64),
        max_tensor_elements: nz(32 * 1024),
    };
    let name = |model: &str| ModelKey::new(model.to_owned(), "1.0.0".parse().unwrap()).unwrap();

    let spec = registry.get(&name("text-fixture")).unwrap();
    let mut model = OnnxEmbedding::load(
        &runtime,
        spec,
        execution,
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
    )
    .unwrap();
    let vectors = model.embed(&["LAMP light", "vendor", "light"]).unwrap();
    assert_eq!(vectors[0].values(), &[0.95, 0.05, 0.0]);
    assert_eq!(vectors[1].values(), &[0.0, 1.0, 0.0]);
    assert_eq!(vectors[2].values(), &[0.9, 0.1, 0.0]);
    let mut index = VectorIndex::for_model(model.dimension(), nz(2), model.model().clone());
    index
        .insert("supplier-reference".into(), vectors[1].clone())
        .unwrap();
    index
        .insert("lighting-reference".into(), vectors[2].clone())
        .unwrap();
    assert_eq!(
        index.search(&vectors[0], nz(1)).unwrap()[0].id,
        "lighting-reference"
    );
    assert!(matches!(
        model.embed(&["a a a a a a a"]),
        Err(MlError::LimitExceeded)
    ));

    let spec = registry.get(&name("projection-fixture")).unwrap();
    let mut projection =
        OnnxProjection::load(&runtime, spec, execution, limits, nz(128), nz(128)).unwrap();
    let vectors = projection.run(nz(64), &vec![2.0; 64 * 128]).unwrap();
    assert_eq!(vectors.len(), 64);
    assert!(
        vectors
            .iter()
            .all(|vector| vector.values().iter().all(|value| *value == 2.25))
    );
    assert!(matches!(
        projection.run(nz(1), &[f32::NAN]),
        Err(MlError::InvalidInput)
    ));
}
