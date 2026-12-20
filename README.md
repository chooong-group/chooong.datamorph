# chooong.datamorph

DataMorph transforms local CSV, NDJSON and Parquet files in Python. A pipeline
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

## Python API and development

Import `PipelineConfig` and `Pipeline` from `chooong.datamorph`.
The configuration defines `source`, `steps`, `sink`, and optional
`error_handling` and `execution`. `Pipeline(config).compile().run()` returns
an `ExecutionReport` with row counts and output paths. The
[Python API](docs/python-api.md) lists the supported imports and the
[pipeline guide](docs/pipelines.md) covers schemas, errors and publication.
To use generic EDIFACT pipeline steps offline, supply a local UNECE directory
to the registry. See the [EDIFACT setup](integrations/tax-geo-industry/README.md#edifact-pipeline-steps).

The Python API compiles and runs the pipeline with Polars. The Rust module
handles CSV and NDJSON result encoding, typed text batches including nested
records, Parquet checkpoints, diagnostic events, resource checks and POSIX
publication.
Rust hosts can bind the bundled plugins through `native_plugins::NativePlugins`
and apply them to Arrow batches without Python. EDIFACT extraction and
transformation require the original D.96A archive at registration.
Native UBL validation and extraction use the bundled schemas and require
libxml2 from the host. On Windows, install the DLL in a trusted loader directory.
[Plugin authoring](docs/plugins.md) covers registration, third-party approval
and execution backends. [Contributing](CONTRIBUTING.md) covers the checkout,
build tools and checks. [Benchmarks](docs/benchmarks.md) cover throughput and
memory checks on installed wheels.

[Changelog](CHANGELOG.md) · [Security](SECURITY.md) · [Apache-2.0 license](LICENSE) ·
[Third-party notices](THIRD_PARTY_NOTICES.txt)
