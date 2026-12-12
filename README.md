# chooong.datamorph

Transform local CSV, NDJSON and Parquet files in Python. A DataMorph pipeline
specifies the input file, the plugins to run in order, and the output file.
For example, trim text in a CSV, convert a quantity to an integer, and write
valid rows to Parquet with a separate file for rejected records.

[Installation](docs/installation.md) · [Quickstart](docs/quickstart.md) · [Using plugins](docs/using-plugins.md) · [Plugin catalog](docs/plugin-catalog.md) · [Python API](docs/python-api.md)

## Install from the repository

Requires CPython 3.12–3.14. Building the native base wheel needs Rust, Cargo
and a native linker. The checkout pins the Rust and build-tool versions.
Install [uv](https://docs.astral.sh/uv/getting-started/installation/) to run
the commands below.

```bash
git clone https://github.com/chooong-group/chooong.datamorph.git
cd chooong.datamorph
uv sync --frozen --no-dev
```

This installs DataMorph in the checkout's `.venv`. To install it into a
separate application environment, follow the [wheel installation guide](docs/installation.md#install-wheels-in-an-application).

## Run your first pipeline

Save the code as `example.py` and run `uv run --frozen --no-sync python example.py`.
The script creates a CSV, runs two built-in plugins, reads the result and
prints the diagnostic for the rejected row.

```python
import json
from pathlib import Path
from tempfile import TemporaryDirectory

from chooong.datamorph import Pipeline, PipelineConfig

with TemporaryDirectory() as directory:
    work = Path(directory)
    source = work / "input.csv"
    target = work / "result.ndjson"
    diagnostics = work / "errors.ndjson"
    source.write_text("id,quantity\n001, 42 \n002,bad\n003,7\n", encoding="utf-8")

    config = PipelineConfig.model_validate(
        {
            "schema_version": 1,
            "source": {
                "format": "csv",
                "path": source,
                "schema": [
                    {"name": "id", "dtype": "String"},
                    {"name": "quantity", "dtype": "String"},
                ],
            },
            "steps": [
                {
                    "id": "trim_quantity",
                    "plugin": "core.text.strip",
                    "inputs": {"value": "quantity"},
                    "output": "quantity",
                },
                {
                    "id": "parse_quantity",
                    "plugin": "core.cast",
                    "inputs": {"value": "quantity"},
                    "output": "quantity",
                    "params": {"dtype": "Int64"},
                },
            ],
            "sink": {"format": "ndjson", "path": target},
            "error_handling": {
                "action": "reject_row",
                "sink": {"format": "ndjson", "path": diagnostics},
            },
        }
    )
    report = Pipeline(config).compile().run()
    print(report.output_file.read_text(encoding="utf-8"), end="")
    assert report.error_file is not None
    error = json.loads(report.error_file.read_text(encoding="utf-8"))
    print("Rejected row:", error["record_index"], error["code"])
```

Expected output

```text
{"id":"001","quantity":42}
{"id":"003","quantity":7}
Rejected row: 1 CAST_INVALID
```

The source schema keeps `id` as text so the leading zeroes survive. Both
steps write to `quantity`. The first trims it and the second replaces it
with an integer. `compile()` checks the configuration and the schema at
each step. `run()` writes the result. `record_index` starts at zero and the
CSV header is excluded, so `1` identifies the second data row.

Use [generation publication](docs/pipelines.md#publishing-complete-generations)
on supported POSIX filesystems when readers need one commit for the result,
diagnostics and row counts.

Use `PipelineConfig.from_json()` and catch `DataMorphError` when reporting
structured failures from an application. See the [Python error reference](docs/python-api.md#errors).

## Choose a plugin

| Task | Start with |
| --- | --- |
| Clean text, join columns in a specific order or add fixed text | `core.text.strip`, `core.text.concat`, `core.text.replace`. [Column order and fixed text](docs/pipelines.md#combine-text-columns) |
| Parse decimals, money, dates or time zones | `core.number.parse_decimal`, `core.money.parse`, `core.date.parse`, `core.timezone.localize`. [Type and format examples](docs/pipelines.md#regional-and-reference-operations) |
| Validate rows and keep the original position of each error | `core.validate.required`, `core.validate.range`, `core.validate.regex`. [Reject individual rows](docs/pipelines.md#reject-individual-rows) |
| Normalize contacts and countries, detect duplicates, or mask fields | Bundled contact, country, records and privacy plugins. [Standard plugins](docs/standard-plugins.md) |
| Pass extracted spreadsheet data to DataMorph | Export from DataSift as Parquet or NDJSON and configure it as the source. [DataSift exports](docs/pipelines.md#datasift-exports) |

Use the [plugin catalog](docs/plugin-catalog.md) for exact IDs, their packages
and runnable examples. In a step, `inputs` maps the plugin's role names to
source columns, `output` names the result column, and `params` supplies the
plugin-specific settings.

## Install and activate an integration plugin

The `chooong.datamorph` wheel contains the bundled plugins and the native
runtime. The six top-level `integrations/` directories are separate wheel
projects. Build the wheel for the domain you need and install it in the same
Python environment as the matching base wheel.

| Domain | Installable wheel | Usage and examples |
| --- | --- | --- |
| Banking and commerce | `chooong.datamorph-domains` | [IBAN, BIC, GTIN and supplier SKU](integrations/banking-commerce/README.md) |
| Finance | `chooong.datamorph-finance` | [Currency precision and historical FX](integrations/finance/README.md) |
| Tax, geo and industry | `chooong.datamorph-specialized` | [VAT, coordinates, EDIFACT and UBL XML](integrations/tax-geo-industry/README.md) |
| Insurance | `chooong.datamorph-insurance` | [Policy revisions and claim dates](integrations/insurance/README.md) |
| Automotive | `chooong.datamorph-automotive` | [VINs and odometer readings](integrations/automotive/README.md) |
| Electronics | `chooong.datamorph-electronics` | [MPNs, BOMs, component values and declarations](integrations/electronics/README.md) |

For example, install the Banking and Commerce wheel in the checkout environment.

```bash
uv build --wheel --out-dir dist/plugins integrations/banking-commerce
uv pip install --find-links dist/plugins chooong.datamorph-domains==0.1.0
```

Your application approves the plugin ID and the installed wheel version, then passes
the resulting registry to the pipeline. Save this block as `gtin_example.py` and run
`uv run --frozen --no-sync python gtin_example.py`.

```python
from pathlib import Path
from tempfile import TemporaryDirectory

from chooong.datamorph import Pipeline, PipelineConfig
from chooong.datamorph.plugins import PluginRegistry

plugin_id = "commerce.gtin.normalize"
registry = PluginRegistry.with_core(
    allowed_external_ids={plugin_id},
    trusted_distributions={"chooong.datamorph-domains": "0.1.0"},
)

with TemporaryDirectory() as directory:
    work = Path(directory)
    source = work / "products.csv"
    target = work / "products.ndjson"
    source.write_text("gtin\n036000291452\n036000291453\n", encoding="utf-8")

    config = PipelineConfig.model_validate(
        {
            "schema_version": 1,
            "source": {
                "format": "csv",
                "path": source,
                "schema": [{"name": "gtin", "dtype": "String"}],
            },
            "steps": [
                {
                    "id": "normalize_gtin",
                    "plugin": plugin_id,
                    "inputs": {"value": "gtin"},
                    "output": "gtin14",
                }
            ],
            "sink": {"format": "ndjson", "path": target},
            "error_handling": {"action": "reject_row"},
        }
    )
    report = Pipeline(config, registry=registry).compile().run()
    print(report.output_file.read_text(encoding="utf-8"), end="")
    print("Rejected rows:", report.rejected_rows)
```

Expected output

```text
{"gtin":"036000291452","gtin14":"00036000291452"}
Rejected rows: 1
```

For Python batch plugins, also set `execution.allow_python_batch` to `true`.
The [plugin guide](docs/using-plugins.md) explains how to check installed entry
points, approve plugin IDs and diagnose missing plugins.

## Documentation and development

- [File pipelines](docs/pipelines.md) covers file schemas, diagnostics and output publication.
- [Python API](docs/python-api.md) lists the supported imports and the pipeline lifecycle.
- [Plugin authoring](docs/plugins.md) covers manifests, registration and execution backends.
- [Contributing](CONTRIBUTING.md) covers builds and checks. Run `uv sync --frozen`
  and `uv run --frozen --no-sync mkdocs serve` to preview the documentation locally.
- [Benchmarks](docs/benchmarks.md) explain how to compare installed wheels, verify
  their output, and check throughput and memory regressions.

[Changelog](CHANGELOG.md) · [Security](SECURITY.md) · [Apache-2.0 license](LICENSE) · [Third-party notices](THIRD_PARTY_NOTICES.txt)

The pipeline connects typed configuration and plugin contracts to the file
adapters. The [Python API guide](docs/python-api.md) lists the supported
import paths and the [plugin guide](docs/plugins.md#isolated-batch-plugins)
describes the optional isolated batch runner.
