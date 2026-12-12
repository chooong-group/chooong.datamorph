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

Approve each configured ID using `PluginRegistry.with_core(allowed_external_ids={...})`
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

## Parse resistor markings as ohms

Save this as `example.py` and run `uv run --frozen --no-sync python example.py`.

```python
from pathlib import Path
from tempfile import TemporaryDirectory

import polars as pl

from chooong.datamorph import Pipeline, PipelineConfig
from chooong.datamorph.plugins import PluginRegistry, Step

plugin_id = "electronics.component_value.parse"
registry = PluginRegistry.with_core(allowed_external_ids={plugin_id})

with TemporaryDirectory() as directory:
    source = Path(directory) / "input.parquet"
    target = Path(directory) / "output.parquet"
    pl.DataFrame({"marking": ["4k7", "1 mΩ", "4F"]}).write_parquet(source)

    step = Step(
        id="resistance",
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

## Standalone examples

| Script | Result and diagnostics |
| --- | --- |
| [MPN normalization](../../examples/integrations/electronics/mpn_normalize.py) | ` 000a-B ` becomes `000a-B`. A manufacturer without a profile reports `MPN_PROFILE_UNKNOWN`. |
| [BOM lookup](../../examples/integrations/electronics/bom_lookup.py) | `VENDOR-A` and `000a-B` resolve to `part-42` in `QFN-16` from `bom-1`. The same MPN for a different manufacturer reports `ELECTRONICS_PART_UNKNOWN`. |
| [Component value](../../examples/integrations/electronics/component_value_parse.py) | `4k7`, `1 mΩ` and `1 MΩ` yield `4700`, `0.001` and `1000000 Ω`. A farad value in the resistance profile reports `COMPONENT_UNIT_UNSUPPORTED`. |
| [Package alias](../../examples/integrations/electronics/package_normalize.py) | `QFN16` becomes `QFN-16`. `0603` without a measurement system reports `PACKAGE_CODE_AMBIGUOUS`. |
| [Declaration metadata](../../examples/integrations/electronics/declaration_validate_metadata.py) | A complete `DoC-42` record returns profile `declarations-1` and `metadata_complete=true`. A missing issuer produces one `DECLARATION_METADATA_REQUIRED` event. |
