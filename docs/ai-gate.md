# AI Gate

The PyPI package omits the AI Gate and `datamorph-native`. Build both from
a source checkout.

## Build the native CLI

Build with Rust 1.95 and select the feature for the providers you need.

| Feature | Use |
| --- | --- |
| `ai-gate` | Offline providers and the mapping assistant |
| `ai-provider-http` | Offline features plus authenticated OpenAI and vLLM registrations in the CLI |

```bash
cargo build --manifest-path datamorph-core/Cargo.toml --release --locked \
  --no-default-features --features ai-gate --bin datamorph-native
```

Pass `--ai-config PATH` to `datamorph-native validate`, `explain` or `run`.
The host file binds pipeline step IDs to providers, approved input columns,
result schemas and deadlines. See the [offline example](https://github.com/chooong-group/chooong.datamorph/blob/main/examples/README.md#run-offline-ai-steps)
and the [12 operation profiles](https://github.com/chooong-group/chooong.datamorph/blob/main/examples/README.md#run-all-standard-ai-operations).

For live requests, follow the [HTTPS provider setup](cli.md#authenticated-ai-providers).
Use the [mapping assistant](cli.md#mapping-assistant) to review and export
approved mappings as version 1 pipeline JSON.

## Embed in a Rust host

Enable the Core feature `ai-gate` to import `rust::ai_gate`. The
[runtime guide](https://github.com/chooong-group/chooong.datamorph/blob/main/crates/datamorph-ai-runtime/README.md)
covers the provider contract, field approval, checkpoints, diagnostics and
telemetry. Its `provider-http` feature supports OpenAI, Anthropic, Azure OpenAI,
Ollama, vLLM and llama.cpp through the Rust API.

The [Pydantic AI sidecar](https://github.com/chooong-group/chooong.datamorph/blob/main/sidecars/pydantic-ai/README.md)
runs as a separate service. The [Local ML crate](https://github.com/chooong-group/chooong.datamorph/blob/main/crates/datamorph-ai-ml/README.md)
provides ONNX embeddings, vector search, classification and anomaly detection.

Read the [provider security policy](https://github.com/chooong-group/chooong.datamorph/blob/main/SECURITY.md#ai-providers)
before connecting a provider to application data.
