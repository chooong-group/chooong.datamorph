# Finance plugins

Read currency minor units, check amount precision and convert historical
amounts against dated snapshots. All three plugins run offline as Polars
expressions. Start with the [installation and pipeline quickstart](../../docs/quickstart.md).
See [row diagnostics](../../docs/pipelines.md#reject-individual-rows)
and the [Python API](../../docs/python-api.md). Finance issue rules omit raw input.

## Currency reference data

All three plugins require `params.currencies`, a snapshot with `source`,
`version` and `entries`. Source and version are nonblank strings with at least one
non-whitespace character. Supply 1–17,576 entries, each with a unique `code` of three uppercase
ASCII letters and a required `exponent` of 0–4 or null for undefined minor
units. The application supplies the snapshot applicable to the data. The
plugin uses exact case-sensitive matching and preserves snapshot-defined
codes. [ISO 4217 Maintenance Agency](https://www.six-group.com/en/products-services/financial-information/market-reference-data/data-standards.html)

## finance.currency.minor_units

Map required `currency: String` to the source code. The output is an `Int8`
exponent. The required [currency snapshot](#currency-reference-data) is
the only parameter. Null yields null. `CURRENCY_UNKNOWN` means a non-null
code, including an empty or lowercase code, has no exact match.
`CURRENCY_MINOR_UNITS_UNDEFINED` means the matching entry's exponent is null.

```json
{"id":"minor_units","plugin":"finance.currency.minor_units","inputs":{"currency":"code"},"output":"exponent",
 "params":{"currencies":{"source":"Example","version":"currencies-1","entries":[
   {"code":"JPY","exponent":0},{"code":"XAU","exponent":null}]}}}
```

`JPY` yields `0`; `XAU` emits `CURRENCY_MINOR_UNITS_UNDEFINED`.
[Run minor_units.py](../../examples/integrations/finance/minor_units.py)

## finance.amount.validate_scale

Map required `amount: Decimal` and `currency: String` to the amount and its
currency code. The output is the unchanged amount with the original
Decimal precision and scale. The required
[currency snapshot](#currency-reference-data) is the only parameter.
The plugin checks whether the amount can be expressed in that currency's
minor units. Extra fractional zeros are permitted, including for negative
amounts. There is no rounding or rescaling.

A null operand yields null without a diagnostic. When both operands are
present, `CURRENCY_UNKNOWN` means the code is absent and
`CURRENCY_MINOR_UNITS_UNDEFINED` means the matching exponent is null.
`AMOUNT_SCALE_EXCEEDED` means the amount has nonzero digits below the
known minor unit.

```json
{"id":"check_scale","plugin":"finance.amount.validate_scale",
 "inputs":{"amount":"amount","currency":"code"},"output":"checked_amount",
 "params":{"currencies":{"source":"Example","version":"currencies-1","entries":[{"code":"KWD","exponent":3}]}}}
```

For `KWD`, Decimal `-1.2340` stays unchanged and `1.2341` emits
`AMOUNT_SCALE_EXCEEDED`. [Run validate_scale.py](../../examples/integrations/finance/validate_scale.py)

## finance.fx.convert

Map required `amount: Decimal`, `source_currency: String` and
`rate_date: Date` to the amount, source code and exact historical rate date.
The output `Struct` contains `amount: Decimal(38,4)`, `currency: String`,
`rate_date: Date` and `snapshot_version: String` (the rate snapshot's version).

Supply the [currency snapshot](#currency-reference-data), `target_currency`
(a three-letter uppercase ASCII code with a defined exponent), `mode` and
`rates`. All are required. The rounding mode is `half_to_even` or
`half_away_from_zero`. The plugin multiplies in fixed point, rounds once
to the target minor unit and stores that result at scale four.

The rate snapshot has required `source`, `version` and `rate_type` (nonblank
strings with at least one non-whitespace character) and `entries` (0–16,384 quotes). Each quote requires
`source_currency`, `target_currency` (both with a defined exponent),
`rate_date` (Gregorian `YYYY-MM-DD`), and a positive fixed-point `rate` string
of up to 128 characters with digits and an optional decimal point and
fractional digits. The exact rate must fit Decimal precision 38 after
dropping trailing fractional zeros. A rate expresses target units per one
source unit. Same-currency conversion requires an explicit quote of one.
Quotes match the directed pair and exact row date. Duplicate keys fail
compilation, as do target quotes whose coefficient multiplied by the
maximum declared input coefficient exceeds signed Int128. Align the quote
direction when importing rates. [ECB euro reference rates](https://www.ecb.europa.eu/stats/policy_and_exchange_rates/euro_reference_exchange_rates/html/index.en.html)

Any null input yields null. `FX_CURRENCY_UNSUPPORTED` means the source
currency is absent or has an undefined exponent. `FX_RATE_MISSING` means
a supported currency has no quote in that direction for that date.
`FX_AMOUNT_OVERFLOW` means the rounded result cannot fit `Decimal(38,4)`.

```json
{"id":"historical_fx","plugin":"finance.fx.convert",
 "inputs":{"amount":"amount","source_currency":"code","rate_date":"rate_date"},"output":"converted",
 "params":{"target_currency":"EUR","mode":"half_to_even",
   "currencies":{"source":"Example","version":"currencies-1","entries":[
     {"code":"USD","exponent":2},{"code":"EUR","exponent":2}]},
   "rates":{"source":"Example","version":"rates-1","rate_type":"closing_mid","entries":[
     {"source_currency":"USD","target_currency":"EUR","rate_date":"2026-12-08","rate":"0.91"}]}}}
```

`100.00 USD` on `2026-12-08` yields `91.0000 EUR`, that date and
`snapshot_version: "rates-1"`. On `2026-12-09` this step emits
`FX_RATE_MISSING`. Use Parquet or NDJSON for the struct, or extract its fields
with [`core.struct.field`](../../docs/pipelines.md#text-mappings-and-structure).
[Run fx_convert.py](../../examples/integrations/finance/fx_convert.py) ·
[Run the combined reporting example](../../examples/integrations/finance/reporting.py)
