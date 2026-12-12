# Electronics plugins

Package `chooong.datamorph-electronics`

| Plugin ID | Input roles → output | Rules and diagnostics |
| --- | --- | --- |
| `electronics.mpn.normalize` | `manufacturer_id`, `mpn` as `String → String` | Applies the exact manufacturer's regex with optional ASCII trimming and uppercasing. Preserves leading zeros, suffixes and case unless `uppercase` is enabled. Codes `MPN_PROFILE_UNKNOWN`, `MPN_FORMAT_INVALID`. |
| `electronics.bom.lookup` | `manufacturer_id`, `mpn` as `String → Struct` | Looks up the exact pair and returns `product_id`, `package_code` and `snapshot_version` as `String`. Reports `ELECTRONICS_PART_UNKNOWN`. Duplicate pairs fail compilation. |
| `electronics.component_value.parse` | `value: String → Struct{amount: Decimal(38,18), unit: String}` | Parses the configured resistor or capacitor notation and returns ohms (`Ω`) or farads (`F`). Codes `COMPONENT_VALUE_INVALID`, `COMPONENT_UNIT_UNSUPPORTED`, `COMPONENT_VALUE_OVERFLOW`. |
| `electronics.package.normalize` | `package_label: String → String` | Resolves an exact alias in the selected measurement system. A label requiring a system reports `PACKAGE_CODE_AMBIGUOUS` when none was selected. A missing alias reports `PACKAGE_CODE_UNKNOWN`. |
| `electronics.declaration.validate_metadata` | `issuer`, `reference`, `document_version`, `manufacturer_id`, `mpn` as `String`, `issued_on: Date → Struct` | Preserves the supplied metadata and adds `profile_version: String` and `metadata_complete: Boolean`. Blank or missing fields report `DECLARATION_METADATA_REQUIRED` per field. The recorded result describes the supplied fields. |

## Run from the checkout

```bash
uv sync --frozen
uv build --wheel --out-dir dist/electronics integrations/electronics
uv pip install --no-deps dist/electronics/chooong_datamorph_electronics-*.whl
```

Approve each configured ID using `PluginRegistry.with_core(allowed_external_ids={...}, trusted_distributions={"chooong.datamorph-electronics": "0.1.0"})`
and pass the registry to `Pipeline(config, registry=registry)`. The component
parser requires `execution.allow_python_batch=true`. Use Parquet for the
structured results. Raw values are omitted from row diagnostics.

## Configuration

| Operation | Parameters |
| --- | --- |
| MPN normalization | `source`, `version` and up to 32 `profiles` with `manufacturer_id`, full-match `pattern`, optional `trim` and `uppercase`. Input text uses printable ASCII. |
| BOM lookup | `source`, `version` and up to 16,384 `entries` with `manufacturer_id`, `mpn`, `product_id` and `package_code`. Matching is case-sensitive. |
| Package normalization | `source`, `version`, optional `measurement_system` (`metric` or `imperial`) and `entries` with `label`, `package_code` and optional `measurement_system`. Unit-independent aliases apply in either system. |
| Component parser | `family` (`resistance` or `capacitance`), optional `allow_embedded_marker` and `allow_implicit_unit`. Decimal points use a dot. Resistance accepts `Ω`, `Ohm` or `ohm`, capacitance `F`. Prefixes are `p`, `n`, `u`/`µ`/`μ`, `m`, `k`, `M`, `G` and `T`. Embedded notation such as `4k7` is enabled only for resistance. The input limit is 128 UTF-8 bytes. |
| Declaration metadata | `source` and `version` identify the profile for the supplied metadata. The plugin checks field presence and outputs the exact declared manufacturer and part number for downstream matching. |

The conversion preserves SI prefix case. A value that needs more fractional
places than `Decimal(38,18)` reports `COMPONENT_VALUE_OVERFLOW`.
[BIPM SI prefixes](https://www.bipm.org/en/measurement-units/si-prefixes)

## Examples

Copy any Python block to `example.py` and run `uv run --frozen --no-sync python example.py`.

| Plugin ID | Example | Script |
| --- | --- | --- |
| `electronics.mpn.normalize` | [MPN normalization](#mpn-normalization) | [`mpn_normalize.py`](../../examples/integrations/electronics/mpn_normalize.py) |
| `electronics.bom.lookup` | [BOM lookup](#bom-lookup) | [`bom_lookup.py`](../../examples/integrations/electronics/bom_lookup.py) |
| `electronics.component_value.parse` | [Component value](#component-value) | [`component_value_parse.py`](../../examples/integrations/electronics/component_value_parse.py) |
| `electronics.package.normalize` | [Package alias](#package-alias) | [`package_normalize.py`](../../examples/integrations/electronics/package_normalize.py) |
| `electronics.declaration.validate_metadata` | [Declaration metadata](#declaration-metadata) | [`declaration_validate_metadata.py`](../../examples/integrations/electronics/declaration_validate_metadata.py) |

### MPN normalization

<details>
<summary>Python and expected output</summary>

```python
from pathlib import Path
from tempfile import TemporaryDirectory

import polars as pl

from chooong.datamorph import Pipeline, PipelineConfig
from chooong.datamorph.plugins import PluginRegistry

source = pl.DataFrame({"manufacturer": ["VENDOR-A", "VENDOR-B"], "part": [" 000a-B ", "000a-B"]})
plugin_id = "electronics.mpn.normalize"
step = {
    "id": "mpn_normalize",
    "plugin": plugin_id,
    "inputs": {"manufacturer_id": "manufacturer", "mpn": "part"},
    "output": "result",
    "params": {
        "profiles": [{"manufacturer_id": "VENDOR-A", "pattern": "[A-Za-z0-9-]+", "trim": True}],
        "source": "synthetic",
        "version": "mpn-1",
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
        trusted_distributions={"chooong.datamorph-electronics": "0.1.0"},
    )
    report = Pipeline(config, registry=registry).compile().run()
    print(pl.read_parquet(report.output_file)["result"].to_list())
    errors = {str(code): count for code, count in sorted(report.error_counts_by_code.items())}
    print("Errors by code:", errors)
```

Expected output

```text
['000a-B']
Errors by code: {'MPN_PROFILE_UNKNOWN': 1}
```

</details>

### BOM lookup

<details>
<summary>Python and expected output</summary>

```python
from pathlib import Path
from tempfile import TemporaryDirectory

import polars as pl

from chooong.datamorph import Pipeline, PipelineConfig
from chooong.datamorph.plugins import PluginRegistry

source = pl.DataFrame({"manufacturer": ["VENDOR-A", "VENDOR-B"], "part": ["000a-B", "000a-B"]})
plugin_id = "electronics.bom.lookup"
step = {
    "id": "bom_lookup",
    "plugin": plugin_id,
    "inputs": {"manufacturer_id": "manufacturer", "mpn": "part"},
    "output": "result",
    "params": {
        "entries": [
            {
                "manufacturer_id": "VENDOR-A",
                "mpn": "000a-B",
                "package_code": "QFN-16",
                "product_id": "part-42",
            }
        ],
        "source": "synthetic",
        "version": "bom-1",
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
        trusted_distributions={"chooong.datamorph-electronics": "0.1.0"},
    )
    report = Pipeline(config, registry=registry).compile().run()
    print(pl.read_parquet(report.output_file)["result"].to_list())
    errors = {str(code): count for code, count in sorted(report.error_counts_by_code.items())}
    print("Errors by code:", errors)
```

Expected output

```text
[{'product_id': 'part-42', 'package_code': 'QFN-16', 'snapshot_version': 'bom-1'}]
Errors by code: {'ELECTRONICS_PART_UNKNOWN': 1}
```

</details>

### Component value

<details>
<summary>Python and expected output</summary>

```python
from pathlib import Path
from tempfile import TemporaryDirectory

import polars as pl

from chooong.datamorph import Pipeline, PipelineConfig
from chooong.datamorph.plugins import PluginRegistry, Step

plugin_id = "electronics.component_value.parse"
registry = PluginRegistry.with_core(
    allowed_external_ids={plugin_id},
    trusted_distributions={"chooong.datamorph-electronics": "0.1.0"},
)

with TemporaryDirectory() as directory:
    source = Path(directory) / "input.parquet"
    target = Path(directory) / "output.parquet"
    pl.DataFrame({"marking": ["4k7", "1 mΩ", "4F"]}).write_parquet(source)

    step = Step(
        id="component_value_parse",
        plugin=plugin_id,
        inputs={"value": "marking"},
        output="resistance",
        params={"family": "resistance", "allow_embedded_marker": True},
    )
    config = PipelineConfig.model_validate(
        {
            "schema_version": 1,
            "source": {"format": "parquet", "path": source},
            "steps": [step],
            "sink": {"format": "parquet", "path": target},
            "error_handling": {"action": "reject_row"},
            "execution": {"allow_python_batch": True},
        }
    )
    report = Pipeline(config, registry=registry).compile().run()
    for value in pl.read_parquet(report.output_file)["resistance"]:
        print(value["amount"], value["unit"])
    print(
        "Errors by code:", {str(code): count for code, count in report.error_counts_by_code.items()}
    )
```

Expected output

```text
4700.000000000000000000 Ω
0.001000000000000000 Ω
Errors by code: {'COMPONENT_UNIT_UNSUPPORTED': 1}
```

</details>

### Package alias

<details>
<summary>Python and expected output</summary>

```python
from pathlib import Path
from tempfile import TemporaryDirectory

import polars as pl

from chooong.datamorph import Pipeline, PipelineConfig
from chooong.datamorph.plugins import PluginRegistry

source = pl.DataFrame({"label": ["QFN16", "0603"]})
plugin_id = "electronics.package.normalize"
step = {
    "id": "package_normalize",
    "plugin": plugin_id,
    "inputs": {"package_label": "label"},
    "output": "result",
    "params": {
        "entries": [
            {"label": "QFN16", "package_code": "QFN-16"},
            {"label": "0603", "measurement_system": "metric", "package_code": "metric-0603"},
            {"label": "0603", "measurement_system": "imperial", "package_code": "imperial-0603"},
        ],
        "source": "synthetic",
        "version": "packages-1",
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
        trusted_distributions={"chooong.datamorph-electronics": "0.1.0"},
    )
    report = Pipeline(config, registry=registry).compile().run()
    print(pl.read_parquet(report.output_file)["result"].to_list())
    errors = {str(code): count for code, count in sorted(report.error_counts_by_code.items())}
    print("Errors by code:", errors)
```

Expected output

```text
['QFN-16']
Errors by code: {'PACKAGE_CODE_AMBIGUOUS': 1}
```

</details>

### Declaration metadata

<details>
<summary>Python and expected output</summary>

```python
from datetime import date
from pathlib import Path
from tempfile import TemporaryDirectory

import polars as pl

from chooong.datamorph import Pipeline, PipelineConfig
from chooong.datamorph.plugins import PluginRegistry

source = pl.DataFrame(
    {
        "issuer": ["Supplier A", None],
        "reference": ["DoC-42"] * 2,
        "document_version": ["v1"] * 2,
        "manufacturer_id": ["VENDOR-A"] * 2,
        "mpn": ["000a-B"] * 2,
        "issued_on": [date(2026, 12, 12)] * 2,
    }
)
plugin_id = "electronics.declaration.validate_metadata"
step = {
    "id": "declaration_validate_metadata",
    "plugin": plugin_id,
    "output": "result",
    "inputs": {
        "document_version": "document_version",
        "issued_on": "issued_on",
        "issuer": "issuer",
        "manufacturer_id": "manufacturer_id",
        "mpn": "mpn",
        "reference": "reference",
    },
    "params": {"source": "synthetic", "version": "declarations-1"},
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
        trusted_distributions={"chooong.datamorph-electronics": "0.1.0"},
    )
    report = Pipeline(config, registry=registry).compile().run()
    for row in pl.read_parquet(report.output_file)["result"]:
        print(row["reference"], row["mpn"], row["profile_version"], row["metadata_complete"])
    errors = {str(code): count for code, count in sorted(report.error_counts_by_code.items())}
    print("Errors by code:", errors)
```

Expected output

```text
DoC-42 000a-B declarations-1 True
Errors by code: {'DECLARATION_METADATA_REQUIRED': 1}
```

</details>
