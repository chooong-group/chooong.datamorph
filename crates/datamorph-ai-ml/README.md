# DataMorph Local ML

Optional Rust APIs for local text and numeric embeddings, exact cosine search,
classical classification and anomaly detection. The file engine and its
standard builds have no dependency on this crate. The classical models and
vector search build with Rust 1.95 and need no system ML runtime.

## Run the example

Use an approved ONNX Runtime 1.31 shared library for your platform. Provide
its absolute path. DataMorph loads it locally and disables runtime telemetry.
The optional ONNX build pins the `ort` 2.0.0-rc.15 Rust bindings for the
tested ONNX Runtime API level.
The example uses the original synthetic graphs and tokenizer in
[examples/local-ml](../../examples/local-ml).

```sh
cargo run --release --locked --manifest-path crates/datamorph-ai-ml/Cargo.toml \
  --features onnx --example benchmark -- /approved/path/to/libonnxruntime.so cpu 1 200
```

The example verifies the projection's expected values before timing and
reports p50, p95, p99 and records per second. It benchmarks the projection
on the selected backend and the text model on CPU. Compare the same graph,
batch size and iteration count on one idle host. Use an operating system
process monitor for peak RSS and CPU time. The fixture measures execution
cost and has no claim to general embedding quality.

Use Cargo feature `coreml` and backend `coreml` for macOS with a Core ML
enabled library. It requests Core ML's CPU/GPU compute policy. Core ML
decides which device executes each supported operation. Use feature `cuda`
and backend `cuda` with a CUDA-enabled library and its runtime dependencies.
An explicit accelerator request fails if ONNX Runtime cannot place the
graph on that provider. CPU is available through the `onnx` feature.
[ONNX Runtime execution providers](https://onnxruntime.ai/docs/execution-providers/).

## Rust host API

- Register each host-approved `ModelSpec` in a `ModelRegistry` and look it
  up by exact `ModelKey` (name and SemVer version). Resolve manifest artifact
  paths in host code. Keep the approved SHA-256 values in trusted
  configuration. Both the graph and tokenizer are read under supplied size
  caps and verified before loading. The ONNX loader accepts self-contained
  inference graphs and rejects external tensors and training graphs.
- Initialize one `onnx::OnnxRuntime` and reuse it across loaded models.
  `OnnxEmbedding` implements `EmbeddingProvider`. It accepts a local
  Hugging Face tokenizer JSON, standard int64 inputs `input_ids`,
  optional `attention_mask` and optional `token_type_ids`, and float32
  sentence embeddings or token embeddings with masked-mean pooling.
  Choose the graph's output tensor and configure its sequence length,
  dimension, right-padding token and byte limits. Oversized input returns an
  error. `OnnxProjection` runs rank-two float32 feature batches.
- Use `VectorIndex::for_model` for tagged embeddings. A different model
  version cannot enter or query that index, even with the same dimension.
  Scores are exact cosine similarities in descending order, with
  lexicographic ID order for ties. Choose a capacity appropriate for
  in-memory search.
- Use `LinearClassifier` with approved coefficients or fit
  `NearestCentroid` from labeled examples. Fit `ZScoreDetector` from a
  reference baseline and supply the cutoff. A deviation from a constant
  feature is anomalous with an undefined z-score.

## Verify

```sh
cargo test --locked --manifest-path crates/datamorph-ai-ml/Cargo.toml
DATAMORPH_ONNX_LIBRARY=/approved/path/to/libonnxruntime.so \
  cargo test --locked --manifest-path crates/datamorph-ai-ml/Cargo.toml \
  --features onnx --test onnx -- --ignored
```

The [Local ML CUDA workflow](../../.github/workflows/local-ml-cuda.yml) runs
the checked numeric projection on the organization runner `GPU-Runner`.
Use a GitHub-hosted larger runner and a runner group whose repository
access is restricted to this repository. The image must provide a C
compiler. The workflow checks the runner type before checkout.
Apply the `ci:cuda` label to a pull request from a branch in this repository,
or select **Run workflow** once the workflow is on the default branch. The
workflow checks the image's NVIDIA driver and loads the pinned ONNX Runtime
and CUDA shared libraries. Ordinary CI runs the CPU checks.

Regenerate the sample assets only when changing the fixture. The generator
uses the Python ONNX package as a development tool. Run it from the
repository root with
`uv run --no-project --python 3.13 --with onnx==1.23.0 python examples/local-ml/make_models.py`.
The native benchmark and inference tests load the shared library directly.


## Artifact licenses

The repository's two ONNX fixtures, tokenizer JSON and generator are original
synthetic examples covered by the repository's Apache-2.0 license. The examples
contain no third-party model weights. When provisioning a different model,
record the origin, exact revision and license for both its graph and tokenizer
alongside the approved checksums. A checksum identifies bytes and does not
grant a license.

[ONNX Runtime 1.31.1](https://github.com/microsoft/onnxruntime/blob/v1.31.1/LICENSE)
uses the MIT license. The optional CI GPU job downloads separate NVIDIA
[CUDA](https://docs.nvidia.com/cuda/eula/index.html) and
[cuDNN](https://docs.nvidia.com/deeplearning/cudnn/latest/reference/eula.html)
runtime packages. Their exact versions and hashes are listed in
[`ci/cuda-linux-x64.txt`](ci/cuda-linux-x64.txt). The checked-in fixtures are
distributed with DataMorph. The host supplies the ONNX Runtime and accelerator
libraries.
