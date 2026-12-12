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

Add the IDs you use to `PluginRegistry.with_core(allowed_external_ids={...})`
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

## Convert three USD rows using dated rates

Save this as `example.py` and run `uv run --frozen --no-sync python example.py`.

```python
from datetime import date
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory

import polars as pl

from chooong.datamorph import Pipeline, PipelineConfig
from chooong.datamorph.plugins import PluginRegistry, Step

plugin_id = "finance.fx.convert"
registry = PluginRegistry.with_core(allowed_external_ids={plugin_id})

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
        id="converted",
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

## Standalone examples

| Script | Result and diagnostics |
| --- | --- |
| [Minor units](../../examples/integrations/finance/minor_units.py) | `JPY`, `EUR` and `KWD` give `0`, `2` and `3`. `XAU` reports `CURRENCY_MINOR_UNITS_UNDEFINED` in the fixture. |
| [Amount scale](../../examples/integrations/finance/validate_scale.py) | `-1.2340 KWD` and `2.0000 JPY` pass through. `1.2340 USD` reports `AMOUNT_SCALE_EXCEEDED`. |
| [FX conversion](../../examples/integrations/finance/fx_convert.py) | The same `100.00 USD` gives `91.0000 EUR` and `92.0000 EUR` on two dates. A third date reports `FX_RATE_MISSING`. |
| [Reporting](../../examples/integrations/finance/reporting.py) | The combined run prints target amounts, dates and snapshot versions alongside row diagnostics. |

See the [Finance reference](../../docs/finance-plugins.md) for complete
snapshot examples and rounding behavior.
