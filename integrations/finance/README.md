# Finance plugins

Package `chooong.datamorph-finance`

| Plugin ID | Input roles → output | Rules and diagnostics |
| --- | --- | --- |
| `finance.currency.minor_units` | `currency: String → Int8` | Returns the configured currency exponent. Codes `CURRENCY_UNKNOWN` and `CURRENCY_MINOR_UNITS_UNDEFINED`. |
| `finance.amount.validate_scale` | `amount: Decimal`, `currency: String → Decimal` | Preserves value, precision and scale. Extra fractional zeros are permitted. A nonzero digit below the minor unit reports `AMOUNT_SCALE_EXCEEDED`. Uses the same currency codes as exponent lookup. |
| `finance.fx.convert` | `amount: Decimal`, `source_currency: String`, `rate_date: Date → Struct` | Matches the directed rate and exact date, multiplies in fixed point and rounds once to the target exponent. Returns `amount: Decimal(38,4)`, `currency: String`, `rate_date: Date`, `snapshot_version: String`. Codes `FX_CURRENCY_UNSUPPORTED`, `FX_RATE_MISSING`, `FX_AMOUNT_OVERFLOW`. |

## Run from the checkout

```bash
uv sync --frozen
uv build --wheel --out-dir dist/finance integrations/finance
uv pip install --no-deps dist/finance/chooong_datamorph_finance-*.whl
```

Add the IDs you use to `PluginRegistry.with_core(allowed_external_ids={...}, trusted_distributions={"chooong.datamorph-finance": "0.1.0"})`
and pass the registry to `Pipeline(config, registry=registry)`. Give every
step `params.currencies` with `source`, `version` and `entries`. Each entry
has a unique uppercase `code` and an `exponent` of 0–4 or null.

For FX, also choose `target_currency`, `mode` (`half_to_even` or
`half_away_from_zero`) and a `rates` snapshot with `source`, `version`,
`rate_type` and up to 16,384 quotes. Each quote contains `source_currency`,
`target_currency`, `rate_date` (`YYYY-MM-DD`) and a positive decimal `rate`
as a string. Quote direction is target units per source unit. Duplicate
quotes and coefficients that exceed signed Int128 fail at compilation.
Use Parquet for the conversion struct. Missing input roles give a null
result. Row diagnostics omit raw values.

## Examples

Copy any Python block to `example.py` and run `uv run --frozen --no-sync python example.py`.

| Plugin ID | Example | Script |
| --- | --- | --- |
| `finance.currency.minor_units` | [Minor units](#minor-units) | [`minor_units.py`](../../examples/integrations/finance/minor_units.py) |
| `finance.amount.validate_scale` | [Amount scale](#amount-scale) | [`validate_scale.py`](../../examples/integrations/finance/validate_scale.py) |
| `finance.fx.convert` | [FX conversion](#fx-conversion) | [`fx_convert.py`](../../examples/integrations/finance/fx_convert.py) |

- [Reporting](../../examples/integrations/finance/reporting.py) · The combined run prints target amounts, dates and snapshot versions alongside row diagnostics.

### Minor units

<details>
<summary>Python and expected output</summary>

```python
from pathlib import Path
from tempfile import TemporaryDirectory

import polars as pl

from chooong.datamorph import Pipeline, PipelineConfig
from chooong.datamorph.plugins import PluginRegistry

source = pl.DataFrame({"code": ["JPY", "EUR", "KWD", "XAU", None]})
currencies = {
    "source": "synthetic example",
    "version": "currency-example-1",
    "entries": [
        {"code": "JPY", "exponent": 0},
        {"code": "USD", "exponent": 2},
        {"code": "KWD", "exponent": 3},
        {"code": "EUR", "exponent": 2},
        {"code": "XAU", "exponent": None},
    ],
}
plugin_id = "finance.currency.minor_units"
step = {
    "id": "minor_units",
    "plugin": plugin_id,
    "inputs": {"currency": "code"},
    "output": "exponent",
    "params": {"currencies": currencies},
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
        trusted_distributions={"chooong.datamorph-finance": "0.1.0"},
    )
    report = Pipeline(config, registry=registry).compile().run()
    output = pl.read_parquet(report.output_file)
    print(output.select("code", "exponent").rows())
    errors = {str(code): count for code, count in sorted(report.error_counts_by_code.items())}
    print("Errors by code:", errors)
```

Expected output

```text
[('JPY', 0), ('EUR', 2), ('KWD', 3), (None, None)]
Errors by code: {'CURRENCY_MINOR_UNITS_UNDEFINED': 1}
```

</details>

### Amount scale

<details>
<summary>Python and expected output</summary>

```python
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory

import polars as pl

from chooong.datamorph import Pipeline, PipelineConfig
from chooong.datamorph.plugins import PluginRegistry

source = pl.DataFrame(
    {
        "amount": pl.Series(
            [Decimal("1.2340"), Decimal("-1.2340"), Decimal("2.00")], dtype=pl.Decimal(10, 4)
        ),
        "code": ["USD", "KWD", "JPY"],
    }
)
currencies = {
    "source": "synthetic example",
    "version": "currency-example-1",
    "entries": [
        {"code": "JPY", "exponent": 0},
        {"code": "USD", "exponent": 2},
        {"code": "KWD", "exponent": 3},
        {"code": "EUR", "exponent": 2},
        {"code": "XAU", "exponent": None},
    ],
}
plugin_id = "finance.amount.validate_scale"
step = {
    "id": "validate_scale",
    "plugin": plugin_id,
    "inputs": {"amount": "amount", "currency": "code"},
    "output": "amount",
    "params": {"currencies": currencies},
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
        trusted_distributions={"chooong.datamorph-finance": "0.1.0"},
    )
    report = Pipeline(config, registry=registry).compile().run()
    output = pl.read_parquet(report.output_file)
    print(output.select("code", "amount").rows())
    errors = {str(code): count for code, count in sorted(report.error_counts_by_code.items())}
    print("Errors by code:", errors)
```

Expected output

```text
[('KWD', Decimal('-1.2340')), ('JPY', Decimal('2.0000'))]
Errors by code: {'AMOUNT_SCALE_EXCEEDED': 1}
```

</details>

### FX conversion

<details>
<summary>Python and expected output</summary>

```python
from datetime import date
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory

import polars as pl

from chooong.datamorph import Pipeline, PipelineConfig
from chooong.datamorph.plugins import PluginRegistry, Step

plugin_id = "finance.fx.convert"
registry = PluginRegistry.with_core(
    allowed_external_ids={plugin_id}, trusted_distributions={"chooong.datamorph-finance": "0.1.0"}
)

with TemporaryDirectory() as directory:
    source = Path(directory) / "input.parquet"
    target = Path(directory) / "output.parquet"
    pl.DataFrame(
        {
            "amount": pl.Series([Decimal("100.00")] * 3, dtype=pl.Decimal(10, 2)),
            "currency": ["USD"] * 3,
            "booked_on": [date(2026, 12, 8), date(2026, 12, 9), date(2026, 12, 10)],
        }
    ).write_parquet(source)

    step = Step(
        id="fx_convert",
        plugin=plugin_id,
        inputs={"amount": "amount", "source_currency": "currency", "rate_date": "booked_on"},
        output="converted",
        params={
            "target_currency": "EUR",
            "mode": "half_to_even",
            "currencies": {
                "source": "example",
                "version": "currencies-1",
                "entries": [{"code": "USD", "exponent": 2}, {"code": "EUR", "exponent": 2}],
            },
            "rates": {
                "source": "example",
                "version": "rates-1",
                "rate_type": "closing_mid",
                "entries": [
                    {
                        "source_currency": "USD",
                        "target_currency": "EUR",
                        "rate_date": "2026-12-08",
                        "rate": "0.91",
                    },
                    {
                        "source_currency": "USD",
                        "target_currency": "EUR",
                        "rate_date": "2026-12-09",
                        "rate": "0.92",
                    },
                ],
            },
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
    for row in pl.read_parquet(report.output_file)["converted"]:
        print(row["rate_date"], row["amount"], row["currency"], row["snapshot_version"])
    print(
        "Errors by code:", {str(code): count for code, count in report.error_counts_by_code.items()}
    )
```

Expected output

```text
2026-12-08 91.0000 EUR rates-1
2026-12-09 92.0000 EUR rates-1
Errors by code: {'FX_RATE_MISSING': 1}
```

</details>

See the [Finance reference](../../docs/finance-plugins.md) for complete
snapshot examples and rounding behavior.
