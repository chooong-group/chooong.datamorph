# chooong.datamorph

DataMorph transforms local CSV, NDJSON and Parquet files. A pipeline
reads a source file, runs configured plugins and writes the result. It can
reject individual rows and write separate diagnostics. Prepare or extract
the source data before running DataMorph.

[Installation](docs/installation.md) · [Quickstart](docs/quickstart.md) ·
[Using plugins](docs/using-plugins.md) · [Plugin catalog](docs/plugin-catalog.md) ·
[Python API](docs/python-api.md) · [CLI](docs/cli.md)

## Install and run

Use CPython 3.12–3.14. A compatible wheel bundles the native runtime and
all official plugins. PyPI publication is pending. After publication, run
`python -m pip install chooong.datamorph` in your application's environment.
To try a candidate, [install a supplied wheel](docs/installation.md#install-a-supplied-wheel).

The [VIN quickstart](docs/quickstart.md) checks two sample records with the
US check-digit profile, writes an NDJSON result and explains the rejection.
All bundled integrations are available through the standard registry.
Run `datamorph validate pipeline.json` before `datamorph run pipeline.json`
to check the configured source and output schemas. On Linux, the
[CLI's host options](docs/cli.md#host-options) can restrict pipeline file paths.
Run only [trusted configurations](SECURITY.md#trust-model).
Plugins with the Python batch backend require
[`execution.allow_python_batch`](docs/using-plugins.md#enable-python-batch-execution).

| Domain | Plugin guides |
| --- | --- |
| Automotive | [VINs and odometers](integrations/automotive/README.md) |
| Banking and commerce | [IBAN, BIC, GTIN and supplier SKU](integrations/banking-commerce/README.md) |
| Electronics | [Part numbers, BOMs, component values and declarations](integrations/electronics/README.md) |
| Finance | [Currency precision and historical FX](integrations/finance/README.md) |
| Insurance | [Policy revisions and claim dates](integrations/insurance/README.md) |
| Tax, geo and industry | [VAT, coordinates, EDIFACT, UBL 2.1 and offline invoice profiles](integrations/tax-geo-industry/README.md) |

## Run without Python

Build the standalone runner with Rust 1.95 and run a version 1 configuration
from the directory its relative paths refer to.

```sh
cargo build --manifest-path datamorph-core/Cargo.toml --release --locked --no-default-features --bin datamorph-native
datamorph-core/target/release/datamorph-native validate pipeline.json
datamorph-core/target/release/datamorph-native run pipeline.json
```

`validate` reports the output schema. `explain` shows the planned steps and
file destinations. Both commands leave the result files untouched.
`schema` exports the v1 JSON Schema. `plugins list` shows available native
plugin IDs, and `plugins inspect ID` reports a plugin's manifest and parameters. Pass
`--pseudonymization-key-file` or `--edifact-archive` to enable the matching
plugins for a command.
`run` loads native plugins and writes the row counts as JSON. It supports
CSV, NDJSON and Parquet inputs and outputs, and NDJSON and Parquet diagnostics.
On POSIX, use `datamorph-native recover MANIFEST` to verify a published
generation and `datamorph-native cleanup DIRECTORY` to remove expired scratch workspaces. Linux also supports the file root options described in the
[CLI guide](docs/cli.md#host-options). This runner is built from the checkout.
The wheel provides the Python API and the `datamorph` CLI.
For explicitly configured HTTPS AI providers in the native runner, see the
[CLI provider setup](docs/cli.md#authenticated-ai-providers).
In Python, `Pipeline(config).compile_native()` selects the same Rust file
executor for bundled plugins and registered Python expressions and batch plugins.
See the [Python API](docs/python-api.md#native-file-execution).
For explicitly approved Python plugins, set `DATAMORPH_PYTHON` to an interpreter
with the wheel and plugin installed. See the [CLI guide](docs/cli.md#native-cli)
for the exact approval options.
The native Parquet reader limits footers to 64 MiB and row groups to 256 MiB
and 1,048,576 rows. For stateful duplicate processing, configure
`source.max_rows` or a hard Linux memory budget.

## Python API and development

Import `PipelineConfig` and `Pipeline` from `chooong.datamorph`.
The configuration defines `source`, `steps`, `sink`, and optional
`error_handling` and `execution`. `Pipeline(config).compile().run()` returns
an `ExecutionReport` with row counts and output paths. The
[Python API](docs/python-api.md) lists the supported imports and the
[pipeline guide](docs/pipelines.md) covers schemas, errors and publication.
To use generic EDIFACT pipeline steps offline, supply a local UNECE directory
to the registry. See the [EDIFACT setup](integrations/tax-geo-industry/README.md#edifact-pipeline-steps).

The Python API compiles file pipelines to an `ExecutionPlan`. The Python CLI
and standalone CLI use the same Rust engine for file execution and publication.
Registered Python plugins run through an adapter inside the Rust plan.
Rust hosts can bind the bundled plugins through `native_plugins::NativePlugins`
and apply them to Arrow batches without Python. Its `manifest(id)` method
reports the active plugin's input roles, types and execution capabilities. EDIFACT extraction and
transformation require the original D.96A archive at registration.
Native UBL validation and extraction use the bundled schemas and require
libxml2 from the host. On Windows, install the DLL in a trusted loader directory.
[Plugin authoring](docs/plugins.md) covers registration, third-party approval
and execution backends. [Contributing](CONTRIBUTING.md) covers the checkout,
build tools and checks. [Benchmarks](docs/benchmarks.md) cover throughput and
memory checks on installed wheels.

Rust hosts can enable the optional Core feature `ai-gate` and import the
[AI Gate runtime](crates/datamorph-ai-runtime/README.md) as `rust::ai_gate`.
The feature exposes host-managed provider calls, typed AI results for Rust
file plans, POSIX checkpoint storage and review and quarantine artifacts.
The native CLI can bind all [12 standard AI operations](examples/README.md#run-all-standard-ai-operations)
with offline providers from an explicit host file. The
[mapping assistant](docs/cli.md#mapping-assistant) drafts and validates
mappings, then exports approved native pipelines that run without AI.
Standard builds leave the feature disabled.
See [AI provider security](SECURITY.md#ai-providers) for field disclosure, TLS,
tenant isolation and retention. The [runtime operations guide](crates/datamorph-ai-runtime/README.md#observability-and-operations)
covers logs, traces and Prometheus metrics.

Rust hosts can enable the standalone runtime's optional `provider-http`
feature to use [native providers](crates/datamorph-ai-runtime/README.md#native-providers)
for OpenAI, Anthropic, Azure OpenAI, Ollama, vLLM or llama.cpp.
The [Pydantic AI sidecar](sidecars/pydantic-ai/README.md) runs as a separate
optional service and uses the same provider contract.
The standalone [Local ML crate](crates/datamorph-ai-ml/README.md) provides
offline ONNX embeddings, vector search, classifiers and anomaly detection.

[Changelog](CHANGELOG.md) · [Security](SECURITY.md) · [Apache-2.0 license](LICENSE) ·
[Third-party notices](THIRD_PARTY_NOTICES.txt)
