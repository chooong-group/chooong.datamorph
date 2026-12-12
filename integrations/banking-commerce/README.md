# Banking and Commerce plugins

Package `chooong.datamorph-domains`

| Plugin ID | Input roles → output | Rules and diagnostics |
| --- | --- | --- |
| `banking.iban.normalize` | `value: String → String` | Uppercases ASCII letters and removes spaces. Set `spaces: "ascii"` for ASCII space only. The default also removes NBSP and narrow NBSP. Empty output or forbidden characters report `IBAN_FORMAT_INVALID`. |
| `banking.iban.validate` | `value: String → String` | Checks canonical syntax, national BBAN layout and Mod-97. Takes `registry_version` and `formats` with `country` and `bban` per entry. Returns the original IBAN. Codes `IBAN_FORMAT_INVALID`, `IBAN_COUNTRY_UNSUPPORTED`, `IBAN_CHECKSUM_INVALID`. |
| `banking.bic.validate` | `value: String → String` | Checks an 8-character BIC or 11-character BIC with branch code and an assigned ISO 3166-1 country. Returns the original BIC. Codes `BIC_FORMAT_INVALID`, `BIC_COUNTRY_UNSUPPORTED`. |
| `commerce.gtin.validate` | `value: String → String` | Checks 8, 12, 13 or 14 ASCII digits and the GS1 check digit. Preserves width and leading zeros. Codes `GTIN_FORMAT_INVALID`, `GTIN_CHECKSUM_INVALID`. |
| `commerce.gtin.normalize` | `value: String → String` | Validates the GTIN and pads it to 14 digits with leading zeros. Uses the same error codes as validation. |
| `commerce.sku.lookup` | `supplier: String`, `sku: String → String` | Resolves the exact pair using `catalog_version` and `entries` with `supplier`, `sku` and `product`. Duplicate pairs fail compilation. An absent pair reports `SKU_UNKNOWN`. |

## Run from the checkout

```bash
uv sync --frozen
uv build --wheel --out-dir dist/domains integrations/banking-commerce
uv pip install --no-deps dist/domains/chooong_datamorph_domains-*.whl
```

The host passes the registry to `Pipeline(config, registry=registry)`. Use the
same plugin ID in the step's `plugin` field. All six plugins use native Polars
expressions and propagate nulls. Banking diagnostics omit raw input values.

## Examples

Copy any Python block to `example.py` and run `uv run --frozen --no-sync python example.py`.

| Plugin ID | Example | Script |
| --- | --- | --- |
| `banking.iban.normalize` | [IBAN normalization](#iban-normalization) | [`iban_normalize.py`](../../examples/integrations/banking/iban_normalize.py) |
| `banking.iban.validate` | [IBAN validation](#iban-validation) | [`iban_validate.py`](../../examples/integrations/banking/iban_validate.py) |
| `banking.bic.validate` | [BIC validation](#bic-validation) | [`bic_validate.py`](../../examples/integrations/banking/bic_validate.py) |
| `commerce.gtin.validate` | [GTIN validation](#gtin-validation) | [`gtin_validate.py`](../../examples/integrations/commerce/gtin_validate.py) |
| `commerce.gtin.normalize` | [GTIN normalization](#gtin-normalization) | [`gtin_normalize.py`](../../examples/integrations/commerce/gtin_normalize.py) |
| `commerce.sku.lookup` | [SKU lookup](#sku-lookup) | [`sku_lookup.py`](../../examples/integrations/commerce/sku_lookup.py) |

### IBAN normalization

<details>
<summary>Python and expected output</summary>

```python
from pathlib import Path
from tempfile import TemporaryDirectory

import polars as pl

from chooong.datamorph import Pipeline, PipelineConfig
from chooong.datamorph.plugins import PluginRegistry

source = pl.DataFrame({"value": ["de89 3704 0044 0532 0130 00", "DE89-123", None]})
plugin_id = "banking.iban.normalize"
step = {
    "id": "iban_normalize",
    "plugin": plugin_id,
    "inputs": {"value": "value"},
    "output": "iban",
}

with TemporaryDirectory() as directory:
    input_file = Path(directory) / "input.parquet"
    output_file = Path(directory) / "output.parquet"
    source.write_parquet(input_file)
    config = PipelineConfig.model_validate(
        {
            "schema_version": 1,
            "source": {"format": "parquet", "path": input_file},
            "steps": [step],
            "sink": {"format": "parquet", "path": output_file},
            "error_handling": {"action": "reject_row"},
        }
    )
    registry = PluginRegistry.with_core(
        allowed_external_ids={plugin_id},
        trusted_distributions={"chooong.datamorph-domains": "0.1.0"},
    )
    report = Pipeline(config, registry=registry).compile().run()
    print(pl.read_parquet(report.output_file)["iban"].to_list())
    errors = {str(code): count for code, count in sorted(report.error_counts_by_code.items())}
    print("Errors by code:", errors)
```

Expected output

```text
['DE89370400440532013000', None]
Errors by code: {'IBAN_FORMAT_INVALID': 1}
```

</details>

### IBAN validation

<details>
<summary>Python and expected output</summary>

```python
from pathlib import Path
from tempfile import TemporaryDirectory

import polars as pl

from chooong.datamorph import Pipeline, PipelineConfig
from chooong.datamorph.plugins import PluginRegistry, Step

plugin_id = "banking.iban.validate"
registry = PluginRegistry.with_core(
    allowed_external_ids={plugin_id}, trusted_distributions={"chooong.datamorph-domains": "0.1.0"}
)

with TemporaryDirectory() as directory:
    source = Path(directory) / "input.parquet"
    target = Path(directory) / "output.parquet"
    pl.DataFrame({"iban": ["DE89370400440532013000", "DE88370400440532013000"]}).write_parquet(
        source
    )

    step = Step(
        id="iban_validate",
        plugin=plugin_id,
        inputs={"value": "iban"},
        output="checked_iban",
        params={
            "registry_version": "example-de",
            "formats": [{"country": "DE", "bban": "18!n"}],
        },
    )
    config = PipelineConfig.model_validate(
        {
            "schema_version": 1,
            "source": {"format": "parquet", "path": source},
            "steps": [step],
            "sink": {"format": "parquet", "path": target},
            "error_handling": {"action": "reject_row"},
        }
    )
    report = Pipeline(config, registry=registry).compile().run()
    print(pl.read_parquet(report.output_file)["checked_iban"].to_list())
    print(
        "Errors by code:", {str(code): count for code, count in report.error_counts_by_code.items()}
    )
```

Expected output

```text
['DE89370400440532013000']
Errors by code: {'IBAN_CHECKSUM_INVALID': 1}
```

</details>

### BIC validation

<details>
<summary>Python and expected output</summary>

```python
from pathlib import Path
from tempfile import TemporaryDirectory

import polars as pl

from chooong.datamorph import Pipeline, PipelineConfig
from chooong.datamorph.plugins import PluginRegistry

source = pl.DataFrame({"value": ["A1BCDE00", "ABCDGB00XXX", "ABCDZZ00", None]})
plugin_id = "banking.bic.validate"
step = {
    "id": "bic_validate",
    "plugin": plugin_id,
    "inputs": {"value": "value"},
    "output": "value",
}

with TemporaryDirectory() as directory:
    input_file = Path(directory) / "input.parquet"
    output_file = Path(directory) / "output.parquet"
    source.write_parquet(input_file)
    config = PipelineConfig.model_validate(
        {
            "schema_version": 1,
            "source": {"format": "parquet", "path": input_file},
            "steps": [step],
            "sink": {"format": "parquet", "path": output_file},
            "error_handling": {"action": "reject_row"},
        }
    )
    registry = PluginRegistry.with_core(
        allowed_external_ids={plugin_id},
        trusted_distributions={"chooong.datamorph-domains": "0.1.0"},
    )
    report = Pipeline(config, registry=registry).compile().run()
    print(pl.read_parquet(report.output_file)["value"].to_list())
    errors = {str(code): count for code, count in sorted(report.error_counts_by_code.items())}
    print("Errors by code:", errors)
```

Expected output

```text
['A1BCDE00', 'ABCDGB00XXX', None]
Errors by code: {'BIC_COUNTRY_UNSUPPORTED': 1}
```

</details>

### GTIN validation

<details>
<summary>Python and expected output</summary>

```python
from pathlib import Path
from tempfile import TemporaryDirectory

import polars as pl

from chooong.datamorph import Pipeline, PipelineConfig
from chooong.datamorph.plugins import PluginRegistry

source = pl.DataFrame({"value": ["036000291452", "6291041500214", None]})
plugin_id = "commerce.gtin.validate"
step = {
    "id": "gtin_validate",
    "plugin": plugin_id,
    "inputs": {"value": "value"},
    "output": "value",
}

with TemporaryDirectory() as directory:
    input_file = Path(directory) / "input.parquet"
    output_file = Path(directory) / "output.parquet"
    source.write_parquet(input_file)
    config = PipelineConfig.model_validate(
        {
            "schema_version": 1,
            "source": {"format": "parquet", "path": input_file},
            "steps": [step],
            "sink": {"format": "parquet", "path": output_file},
            "error_handling": {"action": "reject_row"},
        }
    )
    registry = PluginRegistry.with_core(
        allowed_external_ids={plugin_id},
        trusted_distributions={"chooong.datamorph-domains": "0.1.0"},
    )
    report = Pipeline(config, registry=registry).compile().run()
    print(pl.read_parquet(report.output_file)["value"].to_list())
    errors = {str(code): count for code, count in sorted(report.error_counts_by_code.items())}
    print("Errors by code:", errors)
```

Expected output

```text
['036000291452', None]
Errors by code: {'GTIN_CHECKSUM_INVALID': 1}
```

</details>

### GTIN normalization

<details>
<summary>Python and expected output</summary>

```python
from pathlib import Path
from tempfile import TemporaryDirectory

import polars as pl

from chooong.datamorph import Pipeline, PipelineConfig
from chooong.datamorph.plugins import PluginRegistry

source = pl.DataFrame({"value": ["96385074", "036000291452", "6291041500214", None]})
plugin_id = "commerce.gtin.normalize"
step = {
    "id": "gtin_normalize",
    "plugin": plugin_id,
    "inputs": {"value": "value"},
    "output": "gtin14",
}

with TemporaryDirectory() as directory:
    input_file = Path(directory) / "input.parquet"
    output_file = Path(directory) / "output.parquet"
    source.write_parquet(input_file)
    config = PipelineConfig.model_validate(
        {
            "schema_version": 1,
            "source": {"format": "parquet", "path": input_file},
            "steps": [step],
            "sink": {"format": "parquet", "path": output_file},
            "error_handling": {"action": "reject_row"},
        }
    )
    registry = PluginRegistry.with_core(
        allowed_external_ids={plugin_id},
        trusted_distributions={"chooong.datamorph-domains": "0.1.0"},
    )
    report = Pipeline(config, registry=registry).compile().run()
    print(pl.read_parquet(report.output_file)["gtin14"].to_list())
    errors = {str(code): count for code, count in sorted(report.error_counts_by_code.items())}
    print("Errors by code:", errors)
```

Expected output

```text
['00000096385074', '00036000291452', None]
Errors by code: {'GTIN_CHECKSUM_INVALID': 1}
```

</details>

### SKU lookup

<details>
<summary>Python and expected output</summary>

```python
from pathlib import Path
from tempfile import TemporaryDirectory

import polars as pl

from chooong.datamorph import Pipeline, PipelineConfig
from chooong.datamorph.plugins import PluginRegistry

source = pl.DataFrame({"supplier": ["A", "B", "A"], "sku": ["001", "001", "404"]})
plugin_id = "commerce.sku.lookup"
step = {
    "id": "sku_lookup",
    "plugin": plugin_id,
    "inputs": {"supplier": "supplier", "sku": "sku"},
    "output": "product",
    "params": {
        "catalog_version": "example-2026-12",
        "entries": [
            {"supplier": "A", "sku": "001", "product": "P-100"},
            {"supplier": "B", "sku": "001", "product": "P-200"},
        ],
    },
}

with TemporaryDirectory() as directory:
    input_file = Path(directory) / "input.parquet"
    output_file = Path(directory) / "output.parquet"
    source.write_parquet(input_file)
    config = PipelineConfig.model_validate(
        {
            "schema_version": 1,
            "source": {"format": "parquet", "path": input_file},
            "steps": [step],
            "sink": {"format": "parquet", "path": output_file},
            "error_handling": {"action": "reject_row"},
        }
    )
    registry = PluginRegistry.with_core(
        allowed_external_ids={plugin_id},
        trusted_distributions={"chooong.datamorph-domains": "0.1.0"},
    )
    report = Pipeline(config, registry=registry).compile().run()
    output = pl.read_parquet(report.output_file)
    print(output.select("supplier", "sku", "product").rows())
    errors = {str(code): count for code, count in sorted(report.error_counts_by_code.items())}
    print("Errors by code:", errors)
```

Expected output

```text
[('A', '001', 'P-100'), ('B', '001', 'P-200')]
Errors by code: {'SKU_UNKNOWN': 1}
```

</details>

National IBAN formats are supplied by the host. For the BBAN notation and
reference sources, see the [Banking and Commerce reference](../../docs/standard-plugins.md#banking-and-commerce).
