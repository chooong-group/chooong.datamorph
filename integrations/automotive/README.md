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

Approve IDs through `PluginRegistry.with_core(allowed_external_ids={...})`
and pass the registry to `Pipeline(config, registry=registry)`. All four
plugins use native Polars expressions. VINs and readings are omitted from
raw diagnostic fields. The comparison can report time order whenever both
timestamps exist. A missing operand leaves a null result.

## Convert odometer readings to kilometres

Save this as `example.py` and run `uv run --frozen --no-sync python example.py`.

```python
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory

import polars as pl

from chooong.datamorph import Pipeline, PipelineConfig
from chooong.datamorph.plugins import PluginRegistry, Step

plugin_id = "automotive.odometer.convert"
registry = PluginRegistry.with_core(allowed_external_ids={plugin_id})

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
        id="kilometres",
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

## Standalone examples

| Script | Result and diagnostics |
| --- | --- |
| [VIN normalization](../../examples/integrations/automotive/vin_normalize.py) | ` 1m8-gdm9axkp042788 ` normalizes to `1M8GDM9AXKP042788` with the hyphen profile. A malformed VIN reports `VIN_FORMAT_INVALID`. |
| [VIN validation](../../examples/integrations/automotive/vin_validate.py) | The VIN with check digit `X` passes. Changing it to `8` reports `VIN_CHECKSUM_INVALID`. |
| [Odometer conversion](../../examples/integrations/automotive/odometer_convert.py) | `1 mi` gives `1.609344000000 km`. `-1 km` reports `ODOMETER_NEGATIVE`. |
| [Odometer comparison](../../examples/integrations/automotive/odometer_compare.py) | `100.000 → 100.000 km` passes. `100.000 → 99.000 km` with advancing time reports `ODOMETER_READING_DECREASED`. |
