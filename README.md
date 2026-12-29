# chooong.datamorph

[![CI][ci-badge]][ci]
[![PyPI version][pypi-badge]][pypi]
[![Python versions][python-badge]][installation]
[![License: Apache-2.0][license-badge]][license]

[ci-badge]: https://github.com/chooong-group/chooong.datamorph/actions/workflows/ci.yml/badge.svg
[ci]: https://github.com/chooong-group/chooong.datamorph/actions/workflows/ci.yml
[pypi-badge]: https://img.shields.io/pypi/v/chooong.datamorph.svg
[pypi]: https://pypi.org/project/chooong.datamorph/
[python-badge]: https://img.shields.io/badge/python-3.12%20%7C%203.13%20%7C%203.14-blue
[license-badge]: https://img.shields.io/badge/license-Apache--2.0-blue
[installation]: https://github.com/chooong-group/chooong.datamorph/blob/main/docs/installation.md
[license]: https://github.com/chooong-group/chooong.datamorph/blob/main/LICENSE

DataMorph transforms local CSV, NDJSON and Parquet files. A pipeline
reads a source file, runs configured plugins and writes the result. It can
reject individual rows and write separate diagnostics. Prepare or extract
the source data before running DataMorph.

[Installation](https://github.com/chooong-group/chooong.datamorph/blob/main/docs/installation.md) · [Quickstart](https://github.com/chooong-group/chooong.datamorph/blob/main/docs/quickstart.md) ·
[Using plugins](https://github.com/chooong-group/chooong.datamorph/blob/main/docs/using-plugins.md) · [Plugin catalog](https://github.com/chooong-group/chooong.datamorph/blob/main/docs/plugin-catalog.md) ·
[Python API](https://github.com/chooong-group/chooong.datamorph/blob/main/docs/python-api.md) · [CLI](https://github.com/chooong-group/chooong.datamorph/blob/main/docs/cli.md)

## Installation

Requires CPython 3.12–3.14.

```bash
python -m pip install chooong.datamorph
```

A compatible wheel includes the Rust extension, the `datamorph` CLI and
all six official integrations. See the [installation guide][installation]
for wheel targets and build requirements.

## Run a pipeline

The [CLI quickstart](https://github.com/chooong-group/chooong.datamorph/blob/main/docs/quickstart.md#run-from-the-cli) validates two VINs from a CSV file
and writes accepted rows and rejection details to separate NDJSON files.

```bash
datamorph validate pipeline.json
datamorph run pipeline.json
```

Run these commands from the directory your relative paths refer to.
Use only [trusted configurations](https://github.com/chooong-group/chooong.datamorph/blob/main/SECURITY.md#trust-model).

In Python, load the same configuration with `PipelineConfig.from_json()`
and run `Pipeline(config).compile().run()`. The
[Python API](https://github.com/chooong-group/chooong.datamorph/blob/main/docs/python-api.md) lists the report fields and the
[pipeline guide](https://github.com/chooong-group/chooong.datamorph/blob/main/docs/pipelines.md) covers schemas, errors and output files.

## Bundled integrations

The default registry includes these plugins. Python batch plugins require
[`execution.allow_python_batch`](https://github.com/chooong-group/chooong.datamorph/blob/main/docs/using-plugins.md#enable-python-batch-execution).

| Domain | Plugin guides |
| --- | --- |
| Automotive | [VINs and odometers](https://github.com/chooong-group/chooong.datamorph/blob/main/integrations/automotive/README.md) |
| Banking and commerce | [IBAN, BIC, GTIN and supplier SKU](https://github.com/chooong-group/chooong.datamorph/blob/main/integrations/banking-commerce/README.md) |
| Electronics | [Part numbers, BOMs, component values and declarations](https://github.com/chooong-group/chooong.datamorph/blob/main/integrations/electronics/README.md) |
| Finance | [Currency precision and historical FX](https://github.com/chooong-group/chooong.datamorph/blob/main/integrations/finance/README.md) |
| Insurance | [Policy revisions and claim dates](https://github.com/chooong-group/chooong.datamorph/blob/main/integrations/insurance/README.md) |
| Tax, geo and industry | [VAT, coordinates, EDIFACT, UBL 2.1 and offline invoice profiles](https://github.com/chooong-group/chooong.datamorph/blob/main/integrations/tax-geo-industry/README.md) |

## Standalone Rust runner

Build [`datamorph-native`](https://github.com/chooong-group/chooong.datamorph/blob/main/docs/cli.md#native-cli) from a checkout with the
pinned Rust toolchain. It runs version 1 file pipelines without Python.
The PyPI package provides the Python API and the `datamorph` CLI.

## AI Gate

The PyPI package omits the AI Gate and `datamorph-native`. Build both from
a source checkout. The [AI Gate guide](https://github.com/chooong-group/chooong.datamorph/blob/main/docs/ai-gate.md) covers the Cargo
features, host configuration and provider examples.

## Development

[Contributing](https://github.com/chooong-group/chooong.datamorph/blob/main/CONTRIBUTING.md) · [Plugin authoring](https://github.com/chooong-group/chooong.datamorph/blob/main/docs/plugins.md) ·
[Benchmarks](https://github.com/chooong-group/chooong.datamorph/blob/main/docs/benchmarks.md) · [Releasing](https://github.com/chooong-group/chooong.datamorph/blob/main/.github/RELEASING.md)

[Changelog](https://github.com/chooong-group/chooong.datamorph/blob/main/CHANGELOG.md) · [Security](https://github.com/chooong-group/chooong.datamorph/blob/main/SECURITY.md) · [Apache-2.0 license](https://github.com/chooong-group/chooong.datamorph/blob/main/LICENSE) ·
[Third-party notices](https://github.com/chooong-group/chooong.datamorph/blob/main/THIRD_PARTY_NOTICES.txt)
