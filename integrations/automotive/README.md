# Automotive and fleet plugins

Package `chooong.datamorph-automotive`

| Plugin ID | Input roles → output | Rules and diagnostics |
| --- | --- | --- |
| `automotive.vin.normalize` | `vin: String → String` | Trims outer ASCII whitespace, uppercases ASCII and checks the 17-character VIN alphabet. Set `separator` to `hyphen` or `space` for an import that uses that character. Default `none`. Reports `VIN_FORMAT_INVALID`. |
| `automotive.vin.validate` | `vin: String → String` | Checks a canonical VIN and returns it unchanged. Choose `profile: "format"` for the alphabet and length or `profile: "us"` to verify the ninth character and US check digit as well. Codes `VIN_FORMAT_INVALID`, `VIN_CHECKSUM_INVALID`. |
| `automotive.odometer.convert` | `reading: Decimal`, `unit: String → Decimal(38,12)` | Converts `km` or international land miles (`mi`) to kilometres. Accepts nonnegative Decimal inputs and calculates exactly. An excessive or unrepresentable result reports `ODOMETER_OVERFLOW`. Other codes are `ODOMETER_UNIT_UNKNOWN` and `ODOMETER_NEGATIVE`. |
| `automotive.odometer.compare` | `previous_at`, `current_at` as `Datetime`, `previous_km`, `current_km` as `Decimal → Decimal` | Compares already matched readings for the same vehicle. Timestamps must share a dtype and zone. Readings must share a Decimal precision and scale. The current timestamp must be strictly later. A decrease after a valid timestamp order reports `ODOMETER_READING_DECREASED`. Reversed or equal times report `ODOMETER_TIMESTAMP_ORDER_INVALID`. |

The US validation checks transcription with the official position weights.
One international land mile equals exactly `1.609344 km`. Decimal conversion
keeps the fixed twelve-place output when it can represent the exact value.
[49 CFR § 565.15](https://www.govinfo.gov/content/pkg/CFR-2025-title49-vol6/xhtml/CFR-2025-title49-vol6-part565.html) · [NIST Handbook 44](https://nvlpubs.nist.gov/nistpubs/hb/2026/NIST.HB.44-2026.pdf#page=544)

## Run from the checkout

```bash
uv sync --frozen
uv build --wheel --out-dir dist/automotive integrations/automotive
uv pip install --no-deps dist/automotive/chooong_datamorph_automotive-*.whl
```

Approve IDs through `PluginRegistry.with_core(allowed_external_ids={...}, trusted_distributions={"chooong.datamorph-automotive": "0.1.0"})`
and pass the registry to `Pipeline(config, registry=registry)`. All four
plugins use native Polars expressions. VINs and readings are omitted from
raw diagnostic fields. The comparison can report time order whenever both
timestamps exist. A missing operand leaves a null result.

## Examples

Copy any Python block to `example.py` and run `uv run --frozen --no-sync python example.py`.

| Plugin ID | Example | Script |
| --- | --- | --- |
| `automotive.vin.normalize` | [VIN normalization](#vin-normalization) | [`vin_normalize.py`](../../examples/integrations/automotive/vin_normalize.py) |
| `automotive.vin.validate` | [VIN validation](#vin-validation) | [`vin_validate.py`](../../examples/integrations/automotive/vin_validate.py) |
| `automotive.odometer.convert` | [Odometer conversion](#odometer-conversion) | [`odometer_convert.py`](../../examples/integrations/automotive/odometer_convert.py) |
| `automotive.odometer.compare` | [Odometer comparison](#odometer-comparison) | [`odometer_compare.py`](../../examples/integrations/automotive/odometer_compare.py) |

### VIN normalization

<details>
<summary>Python and expected output</summary>

```python
from pathlib import Path
from tempfile import TemporaryDirectory

import polars as pl

from chooong.datamorph import Pipeline, PipelineConfig
from chooong.datamorph.plugins import PluginRegistry

source = pl.DataFrame({"vin": [" 1m8-gdm9axkp042788 ", "1M8GDM9AXKP O42788"]})
plugin_id = "automotive.vin.normalize"
step = {
    "id": "vin_normalize",
    "plugin": plugin_id,
    "inputs": {"vin": "vin"},
    "output": "result",
    "params": {"separator": "hyphen"},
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
        trusted_distributions={"chooong.datamorph-automotive": "0.1.0"},
    )
    report = Pipeline(config, registry=registry).compile().run()
    print(pl.read_parquet(report.output_file)["result"].to_list())
    errors = {str(code): count for code, count in sorted(report.error_counts_by_code.items())}
    print("Errors by code:", errors)
```

Expected output

```text
['1M8GDM9AXKP042788']
Errors by code: {'VIN_FORMAT_INVALID': 1}
```

</details>

### VIN validation

<details>
<summary>Python and expected output</summary>

```python
from pathlib import Path
from tempfile import TemporaryDirectory

import polars as pl

from chooong.datamorph import Pipeline, PipelineConfig
from chooong.datamorph.plugins import PluginRegistry

source = pl.DataFrame({"vin": ["1M8GDM9AXKP042788", "1M8GDM9A8KP042788"]})
plugin_id = "automotive.vin.validate"
step = {
    "id": "vin_validate",
    "plugin": plugin_id,
    "inputs": {"vin": "vin"},
    "output": "result",
    "params": {"profile": "us"},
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
        trusted_distributions={"chooong.datamorph-automotive": "0.1.0"},
    )
    report = Pipeline(config, registry=registry).compile().run()
    print(pl.read_parquet(report.output_file)["result"].to_list())
    errors = {str(code): count for code, count in sorted(report.error_counts_by_code.items())}
    print("Errors by code:", errors)
```

Expected output

```text
['1M8GDM9AXKP042788']
Errors by code: {'VIN_CHECKSUM_INVALID': 1}
```

</details>

### Odometer conversion

<details>
<summary>Python and expected output</summary>

```python
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory

import polars as pl

from chooong.datamorph import Pipeline, PipelineConfig
from chooong.datamorph.plugins import PluginRegistry, Step

plugin_id = "automotive.odometer.convert"
registry = PluginRegistry.with_core(
    allowed_external_ids={plugin_id},
    trusted_distributions={"chooong.datamorph-automotive": "0.1.0"},
)

with TemporaryDirectory() as directory:
    source = Path(directory) / "input.parquet"
    target = Path(directory) / "output.parquet"
    pl.DataFrame(
        {
            "reading": pl.Series(
                [Decimal("1.000"), Decimal("2.500"), Decimal("-1.000")], dtype=pl.Decimal(12, 3)
            ),
            "unit": ["mi", "km", "km"],
        }
    ).write_parquet(source)

    step = Step(
        id="odometer_convert",
        plugin=plugin_id,
        inputs={"reading": "reading", "unit": "unit"},
        output="kilometres",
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
    print(pl.read_parquet(report.output_file)["kilometres"].to_list())
    print(
        "Errors by code:", {str(code): count for code, count in report.error_counts_by_code.items()}
    )
```

Expected output

```text
[Decimal('1.609344000000'), Decimal('2.500000000000')]
Errors by code: {'ODOMETER_NEGATIVE': 1}
```

</details>

### Odometer comparison

<details>
<summary>Python and expected output</summary>

```python
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory

import polars as pl

from chooong.datamorph import Pipeline, PipelineConfig
from chooong.datamorph.plugins import PluginRegistry

source = pl.DataFrame(
    {
        "previous_at": [datetime(2026, 12, 11, tzinfo=UTC)] * 2,
        "current_at": [datetime(2026, 12, 12, tzinfo=UTC)] * 2,
        "previous_km": pl.Series([Decimal("100"), Decimal("100")], dtype=pl.Decimal(12, 3)),
        "current_km": pl.Series([Decimal("100"), Decimal("99")], dtype=pl.Decimal(12, 3)),
    }
)
plugin_id = "automotive.odometer.compare"
step = {
    "id": "odometer_compare",
    "plugin": plugin_id,
    "output": "result",
    "inputs": {
        "current_at": "current_at",
        "current_km": "current_km",
        "previous_at": "previous_at",
        "previous_km": "previous_km",
    },
    "params": {},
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
        trusted_distributions={"chooong.datamorph-automotive": "0.1.0"},
    )
    report = Pipeline(config, registry=registry).compile().run()
    print(pl.read_parquet(report.output_file)["result"].to_list())
    errors = {str(code): count for code, count in sorted(report.error_counts_by_code.items())}
    print("Errors by code:", errors)
```

Expected output

```text
[Decimal('100.000')]
Errors by code: {'ODOMETER_READING_DECREASED': 1}
```

</details>
