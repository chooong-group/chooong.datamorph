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
uv run --frozen --no-sync python examples/integrations/finance/reporting.py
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

## Expected example results

| Script | Result and diagnostics |
| --- | --- |
| [Minor units](../../examples/integrations/finance/minor_units.py) | `JPY`, `EUR` and `KWD` give `0`, `2` and `3`. `XAU` reports `CURRENCY_MINOR_UNITS_UNDEFINED` in the fixture. |
| [Amount scale](../../examples/integrations/finance/validate_scale.py) | `-1.2340 KWD` and `2.0000 JPY` pass through. `1.2340 USD` reports `AMOUNT_SCALE_EXCEEDED`. |
| [FX conversion](../../examples/integrations/finance/fx_convert.py) | The same `100.00 USD` gives `91.0000 EUR` and `92.0000 EUR` on two dates. A third date reports `FX_RATE_MISSING`. |
| [Reporting](../../examples/integrations/finance/reporting.py) | The combined run prints target amounts, dates and snapshot versions alongside row diagnostics. |

See the [Finance reference](../../docs/finance-plugins.md) for complete
snapshot examples and rounding behavior.
