# Automotive and fleet plugins

Normalize vehicle identifiers, check the US VIN check digit, and prepare
and compare odometer readings. These bundled plugins run as Polars expressions.
The [quickstart](../../docs/quickstart.md) shows installation and a complete
VIN pipeline. See [row diagnostics](../../docs/pipelines.md#reject-individual-rows)
and the [Python API](../../docs/python-api.md). Automotive issue rules omit raw input.

## automotive.vin.normalize

Map the required `vin: String` role to the imported VIN column. The output is
a canonical `String`. The plugin trims surrounding spaces, tabs, CR and LF,
then removes the configured separator anywhere in the value. `separator`
is optional and accepts `none` (default), `space` (ASCII space) or `hyphen`.
It checks 17 ASCII letters and digits, excluding I, O and Q in either case,
then uppercases the result. A null yields null. A non-null empty string or
any value that still fails the alphabet or length check emits
`VIN_FORMAT_INVALID`. Use the validation plugin for the US check digit.

```json
{"id":"clean_vin","plugin":"automotive.vin.normalize","inputs":{"vin":"imported_vin"},
 "output":"canonical_vin","params":{"separator":"hyphen"}}
```

A lowercase test VIN with an internal hyphen becomes uppercase with the
hyphen removed. A value containing `O` still fails. [Run vin_normalize.py](../../examples/integrations/automotive/vin_normalize.py)

## automotive.vin.validate

Map the required `vin: String` role to a canonical VIN column. The output
is the original `String` on success. Set the required `profile` to `format`
for length and uppercase alphabet (17 ASCII alphanumerics excluding I,
O and Q), or to `us` to also require a digit or `X` in position nine and
check it using the US position weights and modulus 11. Input is used as
supplied, including case and whitespace. A null yields null. An empty
string, invalid length or alphabet, or invalid ninth-character class in
the US profile emits `VIN_FORMAT_INVALID`. A syntactically eligible US VIN
with the wrong check digit emits `VIN_CHECKSUM_INVALID`. This checks
identifier syntax and transcription. [49 CFR § 565.15](https://www.govinfo.gov/content/pkg/CFR-2025-title49-vol6/xhtml/CFR-2025-title49-vol6-part565.html)

```json
{"id":"check_vin","plugin":"automotive.vin.validate","inputs":{"vin":"canonical_vin"},
 "output":"checked_vin","params":{"profile":"us"}}
```

A synthetic VIN with a correct `X` in position nine passes unchanged.
Replacing that `X` with `8` triggers `VIN_CHECKSUM_INVALID`.
[Run vin_validate.py](../../examples/integrations/automotive/vin_validate.py)

## automotive.odometer.convert

Map required roles `reading: Decimal` and `unit: String` to a nonnegative
reading and its exact, case-sensitive unit. There are no parameters. The
output is kilometres as `Decimal(38,12)`. The plugin uses fixed-point
arithmetic and converts an international land mile to exactly 1.609344 km.
The supported unit strings are `km` and `mi`. A null operand yields null
and suppresses the checks for that row.

- `ODOMETER_UNIT_UNKNOWN` for any other non-null unit, including an empty string.
- `ODOMETER_NEGATIVE` for a negative reading. It can occur alongside an unknown unit.
- `ODOMETER_OVERFLOW` when a nonnegative reading in a known unit cannot fit
  exactly within 26 integer and 12 fractional digits. There is no rounding.

[NIST Handbook 44](https://nvlpubs.nist.gov/nistpubs/hb/2026/NIST.HB.44-2026.pdf#page=544)

```json
{"id":"to_km","plugin":"automotive.odometer.convert",
 "inputs":{"reading":"reading","unit":"unit"},"output":"kilometres"}
```

`1.000 mi` becomes `1.609344000000` km. `-1.000 km` emits
`ODOMETER_NEGATIVE`. [Run odometer_convert.py](../../examples/integrations/automotive/odometer_convert.py)

## automotive.odometer.compare

Supply already paired readings for the same vehicle in kilometres. Map
`previous_at` and `current_at` to `Datetime` columns with identical time unit
and zone, and `previous_km` and `current_km` to `Decimal` columns with identical
precision and scale. All four roles are required. No parameters. The output
is the current reading in its original Decimal dtype. Equal readings are
allowed. Normalize units and handle meter replacements before this step.

- `ODOMETER_TIMESTAMP_ORDER_INVALID` when both timestamps exist and the current
  timestamp is at or before the previous one, even if a reading is null.
- `ODOMETER_READING_DECREASED` when the current timestamp is later and both
  readings exist with the current reading below the previous one.

A missing timestamp or reading yields null. Differing dtypes fail compilation.

```json
{"id":"check_reading","plugin":"automotive.odometer.compare","output":"checked_km",
 "inputs":{"previous_at":"earlier_time","current_at":"later_time",
           "previous_km":"earlier_km","current_km":"later_km"}}
```

With a later timestamp, `100.000 → 100.000` produces `100.000`, while
`100.000 → 99.000` emits `ODOMETER_READING_DECREASED`.
[Run odometer_compare.py](../../examples/integrations/automotive/odometer_compare.py)
