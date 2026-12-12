# Finance plugins

Install `chooong.datamorph-finance` alongside the Core wheel from the same
source revision. The host approves individual IDs with
`PluginRegistry.with_core(allowed_external_ids={...}, trusted_distributions={"chooong.datamorph-finance": "0.1.0"})` and passes the
registry to `Pipeline(config, registry=registry)`. All three plugins use
native Polars expressions.

```bash
uv build --wheel --out-dir dist/finance integrations/finance
uv pip install --find-links dist/finance chooong.datamorph-finance==0.1.0
```

Run these commands after [installing DataMorph in the checkout](installation.md#install-from-a-checkout).

| Plugin | Input roles | Output |
| --- | --- | --- |
| `finance.currency.minor_units` | `currency: String` | `Int8` with the configured exponent. |
| `finance.amount.validate_scale` | `amount: Decimal`, `currency: String` | Exact original amount with the original Decimal dtype. Trailing zero digits may extend beyond the currency exponent. |
| `finance.fx.convert` | `amount: Decimal`, `source_currency: String`, `rate_date: Date` | A `Struct` with `amount: Decimal(38,4)`, `currency: String`, `rate_date: Date` and `snapshot_version: String`. |

Any null input role gives a null result. For amount validation and
conversion, the source Parquet Decimal may have any supported precision
and scale. Use Parquet for the conversion struct. Apply the
[Core struct-field operation](pipelines.md#text-mappings-and-structure)
to expose individual fields for flat output.

## Currency reference data

All three plugins require `params.currencies` with `source`, `version` and a
nonempty `entries` list. Each entry supplies a unique three-letter uppercase
`code` and `exponent` from 0 to 4, or `null` for undefined minor units. Input
codes use the same uppercase form. The host supplies the ISO 4217 snapshot
applicable to the reporting data. [ISO 4217 Maintenance Agency](https://www.six-group.com/en/products-services/financial-information/market-reference-data/data-standards.html)

```json
{
  "source": "synthetic example",
  "version": "currencies-1",
  "entries": [
    {"code": "EUR", "exponent": 2},
    {"code": "USD", "exponent": 2},
    {"code": "XAU", "exponent": null}
  ]
}
```

## Historical exchange rates

Configure `target_currency`, the rounding `mode`
(`half_to_even` or `half_away_from_zero`) and `params.rates` in the same step
as the currency snapshot. The target needs a defined exponent.

```json
{
  "source": "synthetic example",
  "version": "rates-2026-12-11",
  "rate_type": "closing_mid",
  "entries": [
    {"source_currency": "USD", "target_currency": "EUR", "rate_date": "2026-12-08", "rate": "0.91"},
    {"source_currency": "USD", "target_currency": "EUR", "rate_date": "2026-12-09", "rate": "0.92"}
  ]
}
```

Each rate is a positive fixed-point string giving target units per one source
unit. The key is the directed pair and exact row date. To convert a currency
to itself, supply an explicit rate of one for that date. Each quote needs
two currencies with defined exponents and a Gregorian date in `YYYY-MM-DD`
format. A snapshot can contain up to 16,384 quotes. The compiler rejects
duplicate keys, inconsistent identity rates and invalid reference data.
For historical reference feeds, map their quote direction when preparing
the snapshot. [ECB exchange-rate methodology](https://data.ecb.europa.eu/methodology/exchange-rates)

The compiler checks whether each applicable rate coefficient multiplied by
the maximum source Decimal coefficient fits in signed Int128. The pipeline
multiplies exactly, rounds once to the target exponent and then writes the
rounded value at the fixed output scale of four. The output carries the
matched date and rate snapshot version. Rate source and type belong to the
versioned step configuration.

## Diagnostics

| Code | Condition |
| --- | --- |
| `CURRENCY_UNKNOWN` | Currency code is absent from the currency snapshot. |
| `CURRENCY_MINOR_UNITS_UNDEFINED` | A known currency has an undefined exponent. |
| `AMOUNT_SCALE_EXCEEDED` | The amount needs more fractional digits than the currency permits. |
| `FX_CURRENCY_UNSUPPORTED` | The source currency is unknown or has an undefined exponent. |
| `FX_RATE_MISSING` | An otherwise supported source currency has no directed rate for the exact date. |
| `FX_AMOUNT_OVERFLOW` | The rounded result exceeds the fixed Decimal output range. |

The [pipeline error channel](pipelines.md#reject-individual-rows) preserves
field names and original record indices. Finance diagnostics omit raw values.
A mismatched input type or invalid configuration fails compilation.

Run the [Finance examples](https://github.com/chooong-group/chooong.datamorph/blob/main/examples/README.md#finance-plugins)
for each plugin and a combined reporting pipeline.
