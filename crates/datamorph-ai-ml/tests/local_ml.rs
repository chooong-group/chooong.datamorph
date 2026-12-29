use std::fs;
use std::num::NonZeroUsize;

use datamorph_ai_ml::{
    Artifact, Embedding, LinearClassifier, MlError, ModelKey, ModelRegistry, ModelSpec,
    NearestCentroid, VectorIndex, ZScoreDetector,
};

fn nz(value: usize) -> NonZeroUsize {
    NonZeroUsize::new(value).unwrap()
}

fn key(version: &str) -> ModelKey {
    ModelKey::new("reference".into(), version.parse().unwrap()).unwrap()
}

#[test]
fn registry_resolves_explicit_versions_and_rejects_changed_or_oversized_assets() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("model.onnx");
    fs::write(&path, b"abc").unwrap();

    let build = |version| ModelSpec {
        key: key(version),
        graph: Artifact {
            path: path.clone(),
            sha256: "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
                .parse()
                .unwrap(),
        },
        tokenizer: None,
    };
    let mut registry = ModelRegistry::default();
    registry.register(build("1.0.0")).unwrap();
    registry.register(build("2.0.0")).unwrap();
    assert_eq!(
        registry.register(build("1.0.0")),
        Err(MlError::DuplicateModel)
    );
    assert!(matches!(
        registry.get(&key("1.0.1")),
        Err(MlError::ModelNotFound)
    ));
    let selected = registry.get(&key("1.0.0")).unwrap();
    assert_eq!(selected.graph.read_verified(nz(3)).unwrap(), b"abc");
    assert_eq!(
        selected.graph.read_verified(nz(2)),
        Err(MlError::LimitExceeded)
    );
    fs::write(path, b"abd").unwrap();
    assert_eq!(
        selected.graph.read_verified(nz(3)),
        Err(MlError::ChecksumMismatch)
    );
}

#[test]
fn similarity_search_has_stable_ties_and_rejects_other_model_versions() {
    let model = key("1.0.0");
    let embed = |vector| Embedding::for_model(vector, model.clone()).unwrap();
    let mut index = VectorIndex::for_model(nz(2), nz(3), model.clone());
    index.insert("b".into(), embed(vec![1.0, 0.0])).unwrap();
    index.insert("a".into(), embed(vec![2.0, 0.0])).unwrap();
    index.insert("other".into(), embed(vec![0.0, 1.0])).unwrap();
    assert_eq!(
        index.insert("extra".into(), embed(vec![0.1, 1.0])),
        Err(MlError::LimitExceeded)
    );
    let query = embed(vec![1.0, 0.0]);
    let hits = index.search(&query, nz(2)).unwrap();
    assert_eq!(
        hits.iter()
            .map(|hit| (hit.id, hit.score))
            .collect::<Vec<_>>(),
        [("a", 1.0), ("b", 1.0)]
    );
    let incompatible = Embedding::for_model(vec![1.0, 0.0], key("2.0.0")).unwrap();
    assert!(matches!(
        index.search(&incompatible, nz(1)),
        Err(MlError::InvalidInput)
    ));
    assert_eq!(query.cosine(&incompatible), Err(MlError::InvalidInput));
    assert!(matches!(
        Embedding::new(vec![f32::NAN]),
        Err(MlError::InvalidInput)
    ));
}

#[test]
fn classical_models_classify_and_report_anomalies_including_constant_features() {
    let linear = LinearClassifier::new(
        vec!["lighting".into(), "tools".into()],
        vec![vec![2.0, -1.0], vec![-1.0, 2.0]],
        vec![0.0, 0.0],
    )
    .unwrap();
    let centroid = NearestCentroid::fit(&[
        ("lighting", &[9.0, 2.0]),
        ("lighting", &[11.0, 2.0]),
        ("tools", &[2.0, 9.0]),
        ("tools", &[2.0, 11.0]),
    ])
    .unwrap();
    for (sample, label) in [([8.0, 3.0], "lighting"), ([3.0, 8.0], "tools")] {
        assert_eq!(linear.predict(&sample).unwrap(), label);
        assert_eq!(centroid.predict(&sample).unwrap(), label);
    }
    assert_eq!(linear.predict(&[1.0]), Err(MlError::InvalidInput));

    let model = ZScoreDetector::fit(&[&[9.0, 2.0], &[11.0, 2.0]], 3.0).unwrap();
    assert!(!model.inspect(&[11.0, 2.0]).unwrap().anomalous);
    let far = model.inspect(&[14.0, 2.0]).unwrap();
    assert!(far.anomalous);
    assert_eq!(far.score, Some(4.0));
    let constant = model.inspect(&[10.0, 3.0]).unwrap();
    assert!(constant.anomalous);
    assert_eq!(constant.score, None);
}
