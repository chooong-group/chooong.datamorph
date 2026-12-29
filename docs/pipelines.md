# Local file pipelines

## Parquet example

Create an example input and save the following configuration as `pipeline.json`.

```python
import polars as pl

pl.DataFrame(
    {"id": [3, 1, 2], "menge": [" 42 ", " -7 ", None]}
).write_parquet("input.parquet")
```

```json
{
  "schema_version": 1,
  "source": {"format": "parquet", "path": "input.parquet"},
  "steps": [
    {"id": "trim", "plugin": "core.text.strip",
     "inputs": {"value": "menge"}, "output": "menge"},
    {"id": "parse", "plugin": "core.cast",
     "inputs": {"value": "menge"}, "output": "menge",
     "params": {"dtype": "Int64", "strict": true}}
  ],
  "sink": {"format": "parquet", "path": "output.parquet", "overwrite": false}
}
```

```python
from pathlib import Path

from chooong.datamorph import Pipeline, PipelineConfig

config = PipelineConfig.model_validate_json(
    Path("pipeline.json").read_text(encoding="utf-8")
)
plan = Pipeline(config).compile()
print(plan.explain())
report = plan.run()

assert report.input_rows == report.output_rows == 3
assert report.rejected_rows == report.error_count == 0
assert not report.error_counts_by_code
assert report.output_file == Path("output.parquet").resolve()
assert report.error_file is None
```

The output has `id=[3, 1, 2]` and `menge=[42, -7, null]` with `menge`
typed as `Int64`. A step replaces an existing output column in place or
appends a new one. Row order and other columns are preserved.

| Plugin | Input | Output | Parameters and null behavior |
| --- | --- | --- | --- |
| `core.text.strip` | `String` | `String` | Removes leading and trailing whitespace. Interior whitespace and nulls are preserved. Whitespace-only strings become empty strings. |
| `core.cast` | `String` in this example | `Int64` | Set `dtype: "Int64"`. See [Casting columns](#casting-columns). |

Steps run in configuration order and have unique IDs. `compile()` reads
Parquet metadata or the declared text schema and validates each step against
the schema at that point. Text data and CSV headers are validated by `run()`.
`compile()` and `explain()` leave the filesystem untouched. Reuse an
`ExecutionPlan` while the source stays unchanged. After replacing or modifying
the input, compile a new plan.

The default error action is the same as `"error_handling": {"action": "abort"}`.
If a strict cast fails, `run()` raises `PipelineAbort` with attributes
`code` (`CAST_INVALID`), `step_id`, `plugin_id`, and `field`. File,
schema and plugin failures surface as technical exceptions. The staged file is
removed on failure, and an existing destination remains intact.

The default registry includes Core transformations, all official integration
plugins, and the Rust reference expression. The [plugin guide](using-plugins.md)
shows how to use their IDs and enable Python batch execution.

## Casting columns

Set `params.dtype` to a name from [Type names and text mappings](#type-names-and-text-mappings).
With the default `strict: true`, an invalid non-null value produces `CAST_INVALID` and follows
the pipeline's error action. With `strict: false`, that value becomes null. Input nulls stay null.
Unsupported combinations fail compilation.

| Conversion | Rule |
| --- | --- |
| String to scalar | Use the text spelling below. Integers must fit the target width. Decimals accept extra trailing fractional zeros. Binary uses canonical Base64. |
| String to Float32 or Float64 | The default `float_rounding: "exact"` requires the parsed value to equal the decimal literal. Set `"nearest"` to accept a finite IEEE result. Overflow and rounding a nonzero value to zero produce an issue in both modes. |
| Integer, Boolean, Decimal and float | Integer widths, integer/Decimal, Decimal scale, integer/float, floating widths and Boolean with integer or float use exact round-trip checks. Only 0 and 1 map to Boolean. Float/Decimal and Boolean/Decimal pairs are unsupported. Integer or Boolean targets reject negative zero. |
| Date and Datetime | Date to naive Datetime starts at midnight. Naive Datetime to Date requires midnight. Datetime unit changes preserve the instant and fail if the target drops fractional precision or overflows. Two aware timestamp types may have different zones. Use the timezone plugins to localize naive values. |
| Duration to Duration | Signed ticks must survive the time-unit change exactly. |
| Scalar to String | Uses the same scalar spelling as the CSV writer, including UTC and Base64. |
| List and Array | Convert the elements recursively. A fixed-length Array target also requires the declared number of elements. |
| Struct to Struct | Field names must match. Child types can change and fields can be reordered. |
| Null | Null is allowed with every supported dtype. A non-null value cannot be represented by the Null target. |

A nested conversion reports a single issue for its column if any child fails. NaN and
infinity can remain floating-point values in Parquet. Text output rejects non-finite floats.

## Core transformations and validation

Create this input and save the JSON below as `customers.json`.

```python
import polars as pl

pl.DataFrame(
    {
        "customer": ["straße", None, "iıİ", ""],
        "region": ["North", "West", "South", ""],
        "quantity": [7, 3, 11, None],
    }
).write_parquet("customers.parquet")
```

```json
{
  "schema_version": 1,
  "source": {"format": "parquet", "path": "customers.parquet"},
  "steps": [
    {"id": "uppercase", "plugin": "core.text.upper",
     "inputs": {"value": "customer"}, "output": "customer"},
    {"id": "label", "plugin": "core.text.concat", "output": "label",
     "params": {"columns": ["customer", "region"], "separator": " / "}},
    {"id": "default_quantity", "plugin": "core.fill_null",
     "inputs": {"value": "quantity"}, "output": "quantity", "params": {"value": 0}},
    {"id": "required_label", "plugin": "core.validate.required",
     "inputs": {"value": "label"}, "output": "label"},
    {"id": "rename", "plugin": "core.columns.rename",
     "params": {"mapping": {"label": "customer_label", "quantity": "units"}}},
    {"id": "select", "plugin": "core.columns.select",
     "params": {"columns": ["customer_label", "units"]}},
    {"id": "check_units", "plugin": "core.validate.range",
     "inputs": {"value": "units"}, "output": "units",
     "params": {"minimum": 0, "maximum": 10}}
  ],
  "sink": {"format": "parquet", "path": "clean-customers.parquet"},
  "error_handling": {
    "action": "reject_row",
    "sink": {"format": "ndjson", "path": "customer-errors.ndjson"}
  }
}
```

```python
from pathlib import Path

import polars as pl

from chooong.datamorph import Pipeline, PipelineConfig

config = PipelineConfig.model_validate_json(
    Path("customers.json").read_text(encoding="utf-8")
)
report = Pipeline(config).compile().run()
result = pl.read_parquet(report.output_file)
assert result.columns == ["customer_label", "units"]
assert result.rows() == [("STRASSE / North", 7), (" / ", 0)]
assert report.input_rows == 4 and report.output_rows == report.rejected_rows == 2
assert report.error_counts_by_code == {
    "REQUIRED_VALUE_MISSING": 1,
    "VALUE_OUT_OF_RANGE": 1,
}
```

| Plugin | Configuration and behavior |
| --- | --- |
| `core.text.upper` | Accepts a String input. Unicode uppercase maps `straße` to `STRASSE`, `iıİ` to `IIİ`, and `e\u0301` to `E\u0301` without normalizing the combining mark. Null and empty strings are preserved. |
| `core.text.concat` | Joins String columns in `params.columns` order with a fixed separator. See [Combine text columns](#combine-text-columns) for complete examples. |
| `core.fill_null` | Replaces nulls with `params.value`, preserving the bound input dtype and every non-null value. The compiler checks the replacement before reading records. |
| `core.columns.select` | Keeps the nonempty `params.columns` list in the configured order. Every name must exist and appear once. |
| `core.columns.rename` | Applies `params.mapping` from existing names to new names simultaneously in source-column order. Swaps such as `{"a": "b", "b": "a"}` work. Duplicate targets and targets occupied by an untouched column fail at compile time. |
| `core.validate.required` | Reports `REQUIRED_VALUE_MISSING` for null. Empty strings pass and valid values retain their original dtype and value. |
| `core.validate.range` | Reports `VALUE_OUT_OF_RANGE` outside the inclusive limits. Set at least one of `minimum` and `maximum`. Bounds must fit the input dtype and be in ascending order. Null passes and floating-point NaN fails. |

Use the `value` input role and an explicit `output` for `upper`, `fill_null`,
`required` and `range`. Diagnostic fields name the actual input column,
including any earlier rename.

For `fill_null`, use JSON strings or Booleans for those dtypes. Integer columns
take JSON integers within the exact signed or unsigned width. Float columns
take finite numbers that fit the dtype exactly after JSON decoding. For
example, `0.125` fits Float32 and `0.1` is rounded by Float32 and rejected.
Decimal columns take JSON integers or fixed-point strings such as
`"12.30"`, within the column's precision and scale. Additional trailing
fractional zeros are allowed. A timezone-aware Datetime replacement uses an
ISO 8601 string with an explicit UTC offset and must fit the column's time
unit exactly. Other replacement dtypes, including nested types and Null,
are unsupported. The numeric forms apply to `range` on Integer, Float and
Decimal columns as well. Choose a decoder that preserves wide JSON integers
and use strings for fractional Decimal literals.

Select and rename omit `inputs` and `output`. They preserve row count and row
order. Later steps bind to the visible columns after each operation. The
engine retains internal indices and pending issue masks through projections,
and omits them from the result. The compiler accepts these two Core column
operations and rejects other `PipelinePlugin` steps, including plugins that
declare `row_preserving=True`.

### Regional and reference operations

Run an individual plugin example from the repository root.

```bash
uv run --frozen --no-sync python examples/plugins/number/parse_decimal.py
```

The [example index](https://github.com/chooong-group/chooong.datamorph/blob/main/examples/README.md#standalone-plugin-examples)
links to a runnable script for each plugin.

Expression steps use the `value` input role unless the table specifies other
roles. Parameters and input types are checked at compile time. The [format mappings](#type-names-and-text-mappings) show how to read and write date,
timestamp and struct values.

#### Decimals and money

| Plugin | Configuration and result |
| --- | --- |
| `core.number.parse_decimal` | `String → Decimal(precision, scale)`. Set `decimal_separator` to dot or comma and specify `precision` from 1 through 38 and `scale` from 0 through precision. Optionally set a distinct `grouping_separator` to dot, comma, space, non-breaking space, narrow non-breaking space, or apostrophe. Surrounding whitespace is stripped. The integer part is required and grouping uses blocks of three. An optional leading sign and ASCII digits are accepted. Trailing fractional zeros are allowed beyond the scale. Other excess digits, scientific notation, malformed grouping and overflow report `NUMBER_INVALID`. |
| `core.money.parse` | Uses the same decimal parameters. Set a three-uppercase-letter `currency` code and `placement` (`prefix` or `suffix`). The affix uses the code or an explicit `symbol`, separated from the signed number by `separator` (defaults to one space, can be empty). Returns `Struct` with `amount: Decimal` and `currency: String`. A malformed amount or missing or wrong affix reports `MONEY_INVALID`. |
| `core.money.format` | `Decimal → String` for one configured currency. Set the same separators and affix as for parsing. All fractional digits at the input scale are shown. Grouping is applied when configured. |
| `core.money.round` | `Decimal → Decimal(38, scale)`. Set the output `scale` at or below the input scale and an explicit `mode` of `half_to_even` or `half_away_from_zero`. Rounding and carry use exact integer arithmetic over the decimal coefficient. |
| `core.currency.normalize` | `String → String`. Configure `aliases` such as `{"€": "EUR", "US Dollar": "USD"}`. Recognizes the configured codes themselves as well. Keys are stripped and uppercased, and conflicting aliases fail compilation. Unknown non-null values report `CURRENCY_UNKNOWN`. |
| `core.currency.minor_units` | Bind `value`. Select one `currency` from the `currencies` snapshot. `direction: "to_minor"` maps `Decimal → Int64` exactly. `direction: "to_major"` maps `Int64 → Decimal(precision, exponent)` with explicit `precision`. |
| `core.currency.convert` | Bind `amount: Decimal` and `source_currency: String`. Set `target_currency`, `precision`, and the rounding `mode`. Supply `currencies` and `rates` snapshots. The output is `Decimal(precision, target_exponent)`. |

These operations preserve nulls. The money affix and currency aliases are
pipeline configuration. Currency symbols, codes and decimal scale carry the
meaning assigned by that configuration. For example, `core.money.parse`
with `decimal_separator: ","`, `grouping_separator: "."`, `precision: 10`,
`scale: 2`, `currency: "EUR"`, `symbol: "€"` and `placement: "suffix"`
converts `1.234,50 €` to `{amount: 1234.50, currency: "EUR"}`.

##### Currency snapshots and exact conversion

Supply `currencies` with `source`, `version` and `entries`. Each entry has a
three-letter uppercase `code` and an integer `exponent` from 0 to 4, or
`null` for undefined minor units. Supply the ISO 4217 snapshot applicable
to the data. A configured currency needs defined minor units. [ISO 4217 Maintenance Agency](https://www.six-group.com/en/products-services/financial-information/market-reference-data/data-standards.html)

The `rates` snapshot declares `source`, `version`, `as_of` (`YYYY-MM-DD`)
and `entries`. Each entry contains `source_currency`, `target_currency` and
a positive fixed-point `rate` as a string. One source unit equals `rate`
target units. Each directed pair appears at most once. Same-currency
conversion requires an explicit `"1"` rate. The compiled step uses the
chosen target and snapshot for every row. Each row with a missing operand
produces a null result.

```json
{
  "target_currency": "EUR",
  "precision": 18,
  "mode": "half_to_even",
  "currencies": {
    "source": "synthetic example",
    "version": "example-1",
    "entries": [{"code": "USD", "exponent": 2}, {"code": "EUR", "exponent": 2}]
  },
  "rates": {
    "source": "synthetic example",
    "version": "example-1",
    "as_of": "2026-12-11",
    "entries": [{"source_currency": "USD", "target_currency": "EUR", "rate": "1.005"}]
  }
}
```

Conversion multiplies exact integer coefficients and rounds once to
the target exponent using `half_to_even` or `half_away_from_zero`. For the
chosen target, the compiler aligns rates to their largest fractional scale
after removing trailing fractional zeros. The largest aligned rate
coefficient times the input schema's maximum Decimal coefficient must fit
in signed Int128. An unsupported precision/rate combination fails
compilation. Configure `precision` from 1 to 38, at least as large as the
target exponent. A value exceeding the output range after rounding reports
`CURRENCY_AMOUNT_OVERFLOW`.

`core.currency.convert` reports `CURRENCY_UNKNOWN` for an unmapped source
code, `CURRENCY_MINOR_UNITS_UNDEFINED` for a known source with undefined
minor units and `CURRENCY_RATE_MISSING` for a missing directed pair.
`core.currency.minor_units` reports `CURRENCY_AMOUNT_INEXACT` if a major
amount would require a fractional minor unit and
`CURRENCY_AMOUNT_OVERFLOW` if conversion exceeds its output range.
`precision` is required for `to_major` and omitted for `to_minor`.

#### Dates and time zones

| Plugin | Configuration and result |
| --- | --- |
| `core.date.parse` | `String → Date`. Set an explicit `format` containing each of `%Y`, `%m` and `%d` once. The entire input must match, with a four-digit year and two-digit month and day. Invalid Gregorian dates and years outside 0001–9999 report `DATE_INVALID`. |
| `core.date.format` | `Date → String`. Set a `format` using `%Y`, `%m`, `%d`, literals and `%%` for a percent sign. |
| `core.date.add` | `Date → Date`. Set signed `months` and/or `days` (default 0). Calendar months are applied first and clamp to the final day of shorter months. |
| `core.date.convert_calendar` | `String → String` in `YYYY-MM-DD` form. Bind `value` and set `source_calendar` and `target_calendar` to different values from `gregorian` and `persian`. See [calendar conversion](#gregorian-and-persian-calendar-conversion) for the supported period. |
| `core.date.diff` | `Date, Date → Int64`. Bind `start` and `end`. The output is signed elapsed calendar days, calculated as end minus start. |
| `core.date.business_days` | `start: Date, end: Date → Int64`. Counts workdays in the half-open ascending interval and negates the count for reversed inputs. Set `weekend` to distinct ISO weekdays (default `[6, 7]`) and `holidays` to distinct ISO dates (default empty). Equal dates give zero and a missing endpoint gives null. |
| `core.date.fiscal_period` | `Date → Struct` with `fiscal_year: Int32`, `quarter: Int8` and `period: Int8`. Set `start_month` (1–12) and `year_label` (`start` or `end`). Period 1 starts on the first day of the configured month. Each quarter has three periods. |
| `core.date.extract` | `Date → Int32`. Set `part` to `year`, `month`, `day`, `quarter`, `iso_year`, `iso_week` or `weekday` (Monday is 1). |
| `core.datetime.parse` | `String → Datetime("us")`. Set a complete date format plus `%H`, `%M`, and `%S` once each. Optional `%.3f` or `%.6f` immediately after seconds requires exactly that many fractional digits. A final `%:z` requires `Z` or an explicit `±HH:MM` offset and returns UTC. An omitted offset directive produces a naive timestamp. Leap seconds and the unknown offset `-00:00` report `DATETIME_INVALID`, as do other malformed timestamps. |
| `core.timezone.localize` | Naive `Datetime →` aware `Datetime` at the same precision. Set an IANA `timezone`, `ambiguous` (`error`, `null`, `earliest`, `latest`) and `nonexistent` (`error`, `null`). The earliest/latest options choose the earlier/later instant during a repeated hour. `error` reports `LOCAL_TIME_INVALID`; `null` keeps the record with a null result. UTC instants outside the supported years or the input precision's range report `DATETIME_OUT_OF_RANGE`. |
| `core.timezone.convert` | Aware `Datetime →` aware `Datetime`. Set the target IANA `timezone` to change the local representation while preserving the instant and precision. |

Nulls propagate. Formatting, adding, extracting and the business and fiscal
calendar operations report `DATE_OUT_OF_RANGE` for dates outside years
0001–9999. The fiscal operation also checks the selected year label. The `Date` operations use the Gregorian
calendar. For example, localizing `2026-12-31 15:30:00` to `Europe/Berlin`
and converting the result to `UTC` yields `2026-12-31 14:30:00Z`.

##### Gregorian and Persian calendar conversion

`core.date.convert_calendar` uses the modern Iranian Solar Hijri (Jalali)
calendar. The supported interval is Persian `1304-01-01` through
`1498-12-30`, corresponding to Gregorian `1925-03-21` through `2120-03-20`,
both inclusive. Input and output use ASCII digits and zero-padded months
and days. For example, Gregorian `2025-03-20` becomes Persian `1403-12-30`.

Null passes through. Malformed or impossible source dates report
`DATE_INVALID`. Dates outside the supported interval report
`DATE_OUT_OF_RANGE`. For Persian years outside the interval, only the
fixed month/day limits can be checked, so a structurally valid Esfand 30
reports `DATE_OUT_OF_RANGE`.

The bundled extension uses [ICU4X `icu_calendar` 2.4.0](https://docs.rs/crate/icu_calendar/2.4.0)
to supply New Year boundaries at pipeline compilation. Polars converts
dates by applying exact day offsets within those years. The verification
test compares every supported day in both directions against dates and
leap flags published by the University of Tehran Calendar Center.
The [CC0 transcription](https://github.com/roozbehp/persiancalendar/blob/bc1a519a68b5b0cc78c1d74b6fdb41825c677a65/kabise.txt)
was cross-checked with the independent
[astronomical year table](https://github.com/Goudarz/PersianCalendar/blob/ee6173408c8169ba5a86ee61da57571b3380e915/data/years.csv),
including the following New Year used as the exclusive upper boundary.
Conversion requires no network access.

Run the [calendar conversion example](https://github.com/chooong-group/chooong.datamorph/blob/main/examples/plugins/date/convert_calendar.py)
from the repository root.

#### Text, mappings and structure

| Plugin | Configuration and result |
| --- | --- |
| `core.text.lower` | Unicode lowercase, independent of locale. Null propagates. |
| `core.text.normalize` | Unicode `form` of `NFC` (default), `NFD`, `NFKC` or `NFKD`. Null propagates. |
| `core.text.replace` | Replace all matches in a String with `replacement`. Set `pattern` and optionally `regex: true` for Polars regex and capture substitutions such as `${1}`. The default matches literally. Null propagates. |
| `core.null.normalize` | Replace exact String markers in `values` with null. Matching is case-sensitive and includes whitespace. Existing nulls stay null. |
| `core.mapping.replace` | Apply an inline String-to-String `mapping` using exact keys. Unknown values and nulls pass through. |
| `core.lookup` | Set a nonempty `version` and inline String-to-String `mapping`. The captured configuration defines the result. Unmatched non-null keys report `LOOKUP_KEY_UNKNOWN` and null passes. Each key has one configured result and the operation preserves row identity. |
| `core.conditional.when` | Bind Boolean `condition` and equal-type `then` and `otherwise` columns. True takes the former, false or null takes the latter. The selected value can be null. |
| `core.validate.regex` | Check a String against `pattern` using Polars regex search. Use `\A` and `\z` to match the full value. Missing matches report `REGEX_MISMATCH`. Null passes, and the value is preserved. |
| `core.validate.compare` | Bind `value` and `other` of the same numeric, temporal, Boolean or String dtype. Set `operator` to `eq`, `ne`, `lt`, `le`, `gt` or `ge`. Both values must be present for a check. A false comparison or floating-point NaN reports `COMPARISON_FAILED`. The output preserves `value`. |
| `core.columns.split` | Split a String on a literal `separator` into an ordered Struct with named `fields` (2–256 unique names). The last field takes the unsplit remainder. Missing fields are null, empty segments are empty strings, and a null input gives a null Struct. |
| `core.struct.field` | Extract one literal `field` from a Struct. Output retains the field dtype and propagates null. |

Each issue names the original bound input and follows the pipeline's configured
error action. Reference mappings are embedded in the pipeline JSON. Keep the
version and its contents together to reproduce results.


### Combine text columns

`core.text.concat` joins columns from the same row. List them in
`params.columns` in the order you want in the output. The order of the
columns in the source file has no effect. Set `output` and omit `inputs`.
Every listed column must exist at that step and have type `String`.
Prepare the desired text representation upstream for numbers and dates.
A column can appear more than once. For `"A"` and `"B"`, the order
`["value1", "value2", "value1"]` with `"--"` produces `A--B--A`.

`separator` is literal text inserted between every pair of values.
It defaults to `""`, so `"A"` and `"B"` become `"AB"`. The same separator
and column order apply to every row in that step. Empty strings participate
in the join. A null in any selected column makes the result null.

#### Append fixed text and reverse the column order

This example builds `value1 + "--" + value2 + "end"` and shows the reverse
order in a second output column. The source deliberately lists `value2` first.
`core.text.replace` uses regex `\z` to insert `end` at the absolute end of the
joined value. To prepend text, use `\A` instead. In JSON, write these patterns
as `"\\z"` and `"\\A"`.

```python
from pathlib import Path
from tempfile import TemporaryDirectory

import polars as pl

from chooong.datamorph import Pipeline, PipelineConfig
from chooong.datamorph.plugins import Step


def main() -> None:
    source = pl.DataFrame({"value2": ["B", "", None, ""], "value1": ["A", "A", "A", ""]})
    steps = [
        Step(
            id="join_values",
            plugin="core.text.concat",
            output="joined",
            params={"columns": ["value1", "value2"], "separator": "--"},
        ),
        Step(
            id="append_end",
            plugin="core.text.replace",
            inputs={"value": "joined"},
            output="combined",
            params={"pattern": r"\z", "replacement": "end", "regex": True},
        ),
        Step(
            id="join_in_reverse",
            plugin="core.text.concat",
            output="reversed",
            params={"columns": ["value2", "value1"], "separator": "--"},
        ),
    ]

    with TemporaryDirectory() as workdir:
        root = Path(workdir)
        input_file = root / "input.parquet"
        source.write_parquet(input_file)
        config = PipelineConfig.model_validate(
            {
                "schema_version": 1,
                "source": {"format": "parquet", "path": input_file},
                "steps": steps,
                "sink": {"format": "parquet", "path": root / "output.parquet"},
            }
        )
        report = Pipeline(config).compile().run()
        result = pl.read_parquet(report.output_file).select(
            "value1", "value2", "combined", "reversed"
        )
        for row in result.iter_rows():
            print(row)


if __name__ == "__main__":
    main()
```

Expected output shows `value1`, `value2`, `combined` and `reversed`, in that
order. `None` represents a null value in the printed Python rows.

```text
('A', 'B', 'A--Bend', 'B--A')
('A', '', 'A--end', '--A')
('A', None, None, None)
('', '', '--end', '--')
```

You can also run the [standalone script](https://github.com/chooong-group/chooong.datamorph/blob/main/examples/plugins/text/concat.py) from the repository root.

```bash
uv run --frozen --no-sync python examples/plugins/text/concat.py
```

#### Use different separators and wrap the result

For `value1 + "--" + value2 + "/" + value3`, first join `value1` and
`value2` with `--`, then join the intermediate value and `value3` with `/`.
The last step below adds both a prefix and a suffix. The regex captures the
whole value, including any line breaks, and `${1}` inserts that capture.
Use `$$` in a regex replacement for a literal dollar sign.

With `value1="A"`, `value2="B"` and `value3="C"`, these `steps` produce
`start[A--B/C]end` in `label`.

```json
[
  {"id": "join_first_pair", "plugin": "core.text.concat", "output": "label",
   "params": {"columns": ["value1", "value2"], "separator": "--"}},
  {"id": "join_third_value", "plugin": "core.text.concat", "output": "label",
   "params": {"columns": ["label", "value3"], "separator": "/"}},
  {"id": "wrap_label", "plugin": "core.text.replace",
   "inputs": {"value": "label"}, "output": "label",
   "params": {"pattern": "(?s)\\A(.*)\\z", "replacement": "start[${1}]end", "regex": true}}
]
```

If the fixed fragments are already String columns, list them alongside the
other columns in a single step and omit `separator`. Given a row with `"A"`,
`"--"`, `"B"` and `"end"` in the four named columns, this step returns
`A--Bend`.

```json
{"id": "join_fragments", "plugin": "core.text.concat", "output": "label",
 "params": {"columns": ["value1", "separator_text", "value2", "suffix_text"]}}
```

#### Choose the order per row

Build both orders, then use a Boolean column to choose one. For `"A"` and
`"B"`, `reverse_order=true` yields `B--A`. `false` or null yields `A--B`.
Use these `steps` with a source that includes the Boolean `reverse_order`
column.

```json
[
  {"id": "join_forward", "plugin": "core.text.concat", "output": "forward_text",
   "params": {"columns": ["value1", "value2"], "separator": "--"}},
  {"id": "join_reverse", "plugin": "core.text.concat", "output": "reverse_text",
   "params": {"columns": ["value2", "value1"], "separator": "--"}},
  {"id": "choose_order", "plugin": "core.conditional.when", "output": "label",
   "inputs": {"condition": "reverse_order", "then": "reverse_text", "otherwise": "forward_text"}}
]
```

#### Use a fallback for missing text

Fill the missing operand before joining when the partially populated label
should still be usable. The following `steps` write the filled value to
`value2_filled` and join that column.
For `value1="A"` and `value2=null`, the result is `A--`. A nonempty fallback
such as `"unknown"` gives `A--unknown` instead.

```json
[
  {"id": "default_value2", "plugin": "core.fill_null",
   "inputs": {"value": "value2"}, "output": "value2_filled", "params": {"value": ""}},
  {"id": "join_with_fallback", "plugin": "core.text.concat", "output": "label",
   "params": {"columns": ["value1", "value2_filled"], "separator": "--"}}
]
```

## CSV and NDJSON example

Set `source.format` and `sink.format` independently to `csv`, `ndjson` or
`parquet`. CSV and NDJSON sources require an ordered `schema` of named fields
and types. Use `String` for values that a plugin should interpret. Save this
script in an empty working directory and run it with DataMorph installed.

```python
import json
from pathlib import Path

from chooong.datamorph import Pipeline, PipelineConfig

Path("input.csv").write_bytes(b'id;value\r\n1;42\r\n2;12x\r\n3;\\N\r\n')
config = PipelineConfig.model_validate({
    "schema_version": 1,
    "source": {
        "format": "csv", "path": "input.csv", "delimiter": ";",
        "schema": [
            {"name": "id", "dtype": "UInt64"},
            {"name": "value", "dtype": "String"},
        ],
    },
    "steps": [
        {"id": "parse", "plugin": "core.cast", "inputs": {"value": "value"},
         "output": "value", "params": {"dtype": "Int64"}},
    ],
    "sink": {"format": "ndjson", "path": "result.ndjson"},
    "error_handling": {
        "action": "reject_row",
        "sink": {"format": "ndjson", "path": "errors.ndjson"},
    },
})
plan = Pipeline(config).compile()
report = plan.run()

assert report.input_rows == 3 and report.output_rows == 2
assert report.rejected_rows == 1 and report.error_counts_by_code == {"CAST_INVALID": 1}
result = Path("result.ndjson").read_text(encoding="utf-8").splitlines()
assert [json.loads(line) for line in result] == [{"id": 1, "value": 42}, {"id": 3, "value": None}]
assert json.loads(Path("errors.ndjson").read_text(encoding="utf-8"))["record_index"] == 1
```

To turn that result into Parquet, use the result's field types as the NDJSON
source schema.

```python
config = PipelineConfig.model_validate({
    "schema_version": 1,
    "source": {
        "format": "ndjson", "path": "result.ndjson",
        "schema": [
            {"name": "id", "dtype": "UInt64"},
            {"name": "value", "dtype": "Int64"},
        ],
    },
    "steps": [],
    "sink": {"format": "parquet", "path": "result.parquet"},
})
assert Pipeline(config).compile().run().output_rows == 2
```

### Text record size

A CSV header, a logical CSV record or an NDJSON line can contain up to 8 MiB
(8,388,608 bytes) of UTF-8 input, including quotes and line endings. Embedded
CSV line endings count toward the same record. An oversized input aborts the
run even with `reject_row`. The error identifies the CSV header or the
one-based data record number.

CSV and NDJSON result output use the same limit for each serialized record.
CSV counts added quotes, quote escaping, delimiters and CRLF, including in
the header. NDJSON counts the UTF-8 bytes from the JSON encoder, including
escaping and the line ending. If serialization exceeds the limit, the
writer reports the output position and aborts before publication.

### CSV

CSV defaults to UTF-8. Set `encoding` to `windows-1252` or `iso-8859-1` on
either endpoint when needed. UTF-8 input accepts an initial byte order mark.
Set `bom: true` on a UTF-8 sink to emit one. A header must match the names
and order declared in the read schema.
Set `delimiter` on either endpoint to a printable ASCII character other than
a double quote, or to a tab. The default is comma. An input accepts LF, CRLF
or CR record endings and an optional final record ending. Quoted fields can
contain delimiters and embedded line endings, which remain part of the value.
Write a literal double quote inside a quoted field as `""`. Outside quotes,
spaces are literal. A quote inside a bare field, text after a closing quote,
an unclosed quote or the wrong field count aborts the run. The writer emits a
header and quoted fields with CRLF record endings.

The configured `null_marker` defaults to `\N`. A field that decodes to the
marker is null even when quoted. A field with no characters, such as `""`,
is an empty string in a `String` column. The marker must be nonempty and
cannot contain the delimiter, double quote, CR, LF or NUL. The writer checks
every non-null value after converting it to text. If its spelling equals the
marker, the run fails with the column and type. Choose a marker outside the
result's value domain. A zero-byte or header-only source with an explicit
schema has zero rows.

For spreadsheet exports, set `spreadsheet_safe: true` on the CSV sink.
It prefixes formula-like headers and string values with `text: `.
The prefix becomes part of the CSV value. Typed numbers keep their spelling.

### NDJSON

NDJSON uses UTF-8, accepts an initial byte order mark and reads one JSON object per line.
An absent key becomes null by default. Set `missing_fields: "error"` to report a missing
declared field while still accepting explicit `null`. Set `unknown_fields: "ignore"` to
ignore undeclared keys. These rules also apply inside declared Struct values.

Duplicate keys, malformed JSON, blank lines, non-object records and nonstandard constants
such as `NaN` abort the run. The writer emits every declared key in column order.

### Type names and text mappings

| Declared type | CSV value before quoting | NDJSON value |
| --- | --- | --- |
| `String` | `München` or an empty field | `"München"` or `""` |
| `Boolean` | `true` or `false` | JSON Boolean |
| `Int8`, `Int16`, `Int32`, `Int64`, `Int128` and the corresponding `UInt` types | Signed or unsigned integer | JSON integer |
| `Float32`, `Float64` | `1.25` | Finite JSON number |
| `Decimal(38,4)` | `1.2500` | Fixed-point string `"1.2500"` |
| `Date` | `2024-02-29` | ISO date string |
| `Time` | `10:00:00.123456789` | Time string with up to nine fractional digits |
| `Datetime(ns, Europe/Berlin)` | `2024-07-01T10:00:00.123456789Z` | ISO timestamp string with an offset |
| `Datetime(us)` | `2024-07-01T10:00:00.123456` | ISO timestamp string without an offset |
| `Duration(us)` | Signed ticks | JSON integer ticks |
| `Binary` | `AQI=` | Canonical Base64 string |
| `Null` or a null value in any column | `\N` by default | `null` |
| `List(Int64)`, `Array(Int64,2)`, `Struct({"id":"Int64"})` | JSON string in the cell with `nested: "json"` | JSON array or object |

Decimal input must fit its precision and scale. The writer includes the declared scale.
A timestamp or time must fit the declared resolution exactly. Aware timestamps use UTC on
write and recover the named zone from the read schema. JSON consumers must be able to
decode integers at the declared width. Floating-point text is rounded to the declared
IEEE type. Overflow and underflow to zero fail.

In CSV, set `nested: "json"` on each source or sink that handles arrays or objects.
Array widths and Struct field names are validated. In both formats a field that violates
the schema raises `SourceRecordError` in abort mode. In reject mode it emits
`SOURCE_VALUE_INVALID` at the original record index. Malformed records abort the run.

Each source accepts optional `min_rows`, `max_rows` and lowercase hex `sha256`.
Set `min_rows: 1` to require data. The run checks the source row count before
publishing, counting rows before rejects and deduplication. For stateful
Parquet steps, compilation also checks the configured upper bound. Each run
checks the digest of the original file bytes before staging results or
diagnostics.

### Parquet compatibility

Parquet preserves supported nested values and signed and unsigned integers through
64 bits. Decimal supports precision up to 38. Polars can read its own Int128 and UInt128
extensions from older files. The published sink rejects these dtypes during compilation,
including nested fields. Narrow them with `core.cast` when the values fit or set
`sink.wide_integers: "string"` to write the exact base-10 spelling. The conversion
preserves nulls and nesting. Reader support for annotations such as time zones varies.
[Parquet logical types](https://parquet.apache.org/docs/file-format/types/logicaltypes/)

### DataSift exports

Flat matched NDJSON from DataSift can be read with a matching text schema.
The checked-in export from DataSift `8f2c18d` uses `String` fields `ID`,
`Amount` and `Country`, with values such as `"1234,56"` kept as text.
A tagged or nested DataSift NDJSON export needs a schema that matches its actual fields. DataSift's Parquet envelope
contains `values[].decimal` as `Decimal(76,28)`. DataMorph rejects this type
at compile time because the Polars runtime cannot decode that precision.
Parquet files using supported nested types, Decimal precision up to 38,
and supported timestamp types retain their columns, order and types.

## Reject individual rows

Choose how to handle data validation failures with `error_handling.action`.
The default, `abort`, raises `PipelineAbort` when a plugin issue rule matches.
Inspect its `code`, `step_id`, `plugin_id` and `field`. An invalid typed
source field in abort mode raises `SourceRecordError`. Aborted runs do
not return an execution report and leave existing outputs in place if
they fail before publication. A diagnostic sink is only valid in
`reject_row` mode.

To keep the remaining rows and optionally write diagnostics, set

```json
{
  "error_handling": {
    "action": "reject_row",
    "sink": {"format": "ndjson", "path": "errors.ndjson"}
  }
}
```

Each step evaluates every issue rule against the columns as they exist
on entry to the step, including when a step overwrites an input column.
Each matching rule emits one event. The engine removes each matching row
once and passes the remaining rows to the next step in source order.
The compiler requires deterministic, row-preserving, streamable
expressions, including supported Rust and enabled Python batch
expressions. Core select and rename and the bundled
[duplicate operations](standard-plugins.md#duplicate-detection-and-removal)
also support this mode. Malformed files, a null issue mask, plugin
execution failures and write errors abort the run in either mode.
See [target publication](#target-publication) for failures at commit time.

In a successful [execution report](python-api.md#execution-report),
`input_rows == output_rows + rejected_rows + duplicate_rows_removed`.
`error_count` counts events, including several for one row.
`error_counts_by_code` adds occurrences of the same code across rules
and steps, and its values sum to `error_count`. Omit `error_handling.sink`
to retain the same filtering and counts without producing a file.
In that case `report.error_file` is `None`.

### Diagnostic schema v1

| Field | Parquet type | NDJSON value | Origin |
| --- | --- | --- | --- |
| `record_index` | `UInt64` | Nonnegative JSON integer | Zero-based logical record position in the original file. |
| `step_id` | `String` | JSON string | Configured step `id`, or `source` for text-source field errors. |
| `plugin` | `String` | JSON string | Registered plugin ID, or `source.csv` / `source.ndjson` for those source errors. |
| `code` | `String` | JSON string | The plugin rule code, or `SOURCE_VALUE_INVALID` from the text reader. |
| `message` | `String` | JSON string | Text supplied by the rule, or a type diagnostic from the source reader. Use `code` for program logic. |
| `field` | Nullable `String` | JSON string or null | The field named by the rule, commonly the bound input column. Batch issues name the mapped column when they declare an input role. Text-source errors name the declared column. |
| `raw_value` | Nullable `String` | JSON string or null | The rule's value on step input or the source reader's invalid cell text, subject to the value policy below. |

The source index survives batching, filtering and renames. A CSV header
consumes no index; quoted multiline fields still belong to one logical
record. A configured sink writes one record per event in NDJSON or
Parquet. Use an NDJSON decoder that preserves 64-bit indices beyond the
exact range of IEEE 754 doubles. Zero events yield a zero-byte NDJSON
file or a zero-row Parquet file with the full schema. The
[quickstart](quickstart.md) shows how to read an NDJSON file.

#### Protect diagnostic values

`include_raw_value` defaults to false. With a sink and explicit opt-in,
the default raw policy casts a provided plugin value to text and retains
at most 256 Unicode code points. Text-source errors can include the
reader's representation of the invalid input under the same limit.
A plugin rule without a raw value, or with a null raw expression result,
writes null. Official integration rules omit raw values; if the text reader
rejects a value before the step, its own value policy applies.

With an error sink, use `error_handling.raw_value_rules` to override the
default for specific fields, even when `include_raw_value` is false.
Each rule matches one exact, distinct `field`. Policies apply only where
an event has a value that the reader or plugin can supply.

| `action` | Output in `raw_value` |
| --- | --- |
| `exclude` | Null. |
| `mask` | `***` for a supplied non-null value. |
| `pseudonymize` | A 64-digit hexadecimal HMAC-SHA-256 of the full text, scoped by field and domain. |

Pseudonymization requires a `domain` of 1–128 ASCII letters, digits or
`._:/-` starting with a letter or digit, and a key of at least 32 bytes
supplied as `Pipeline(diagnostic_key=...)`. Only this action accepts
a domain. Keep the key outside pipeline configuration. Use different
domains for separate purposes and track key versions with the consuming
application. For rotation, switch the host-supplied key between runs.
Pseudonyms change with the key. If existing data must remain joinable,
reprocess the data within the required retention window using the new key.
Pseudonyms remain linkable within a scope. Restrict access to pseudonyms and diagnostic files and retain them only as
long as needed. Value policies affect diagnostic values; configure result
projections and source storage separately.

### Target publication

Destination directories must exist. Relative paths resolve from the working
directory at compilation. The source, result and error sink must designate
distinct files, including through symbolic and hard links.
When both targets are free in the same directory, `run()` probes the
filesystem's filename matching in a temporary location before staging.
`compile()` and `explain()` create no files.

Each target has its own `overwrite` setting and defaults to false. An occupied
target, including a dangling symbolic link, causes `FileExistsError` before
staging when overwrite is disabled. Publication to a free name uses an
atomic hard link. With overwrite enabled, an existing target can be replaced
atomically if its version still matches the one seen at the start of the run.
Concurrent DataMorph publishers in the same destination directory serialize
the version check and replacement with an OS-managed lock. The operating
system releases ownership when the writer exits, including after a hard kill.

The engine writes both artifacts to private files before publishing either
one, then publishes the result first. Each path is published independently.
If the error file fails to publish, `PartialPublicationError` provides
`output_file` for the published result and `error_file` for the attempted
destination. Its cause is the publication error. The engine leaves the
published result and any competing artifact in place.

New POSIX files use mode `0600`. Overwrites preserve the owner, group, mode
and supported Linux or macOS ACLs. On Windows, new files are accessible to
the owner and SYSTEM. Overwrites preserve the owner and ordered access entries
as an explicit ACL, so future inheritance changes require updating the file.

### Publishing complete generations

Set `"publication": {"manifest": "latest.json", "overwrite": true}` on a
local POSIX filesystem that supports directory sync and locking. Configure
the result, error sink and manifest in the same directory. The sink filenames
are used inside each generation directory. Read the manifest once per run.
`recover_publication(Path("latest.json"))` checks the manifest, file sizes and
SHA-256 digests. The execution report gives the artifact and manifest paths.
Rust hosts can add review and quarantine files through the optional AI
Gate. Those generations use manifest version 2. Recovery in Rust and Python
verifies both additional artifacts. Standard file plans use version 1.

The manifest is the commit point. If the last directory sync fails,
`PublicationDurabilityError` gives the visible manifest path for verification.
An interrupted write can leave an unreferenced generation. Retain old
generations until their readers finish. Rerun the pipeline after an interruption.

### Restricted paths and scratch files

On Linux, pass `FileSystemPolicy(source_roots, output_roots, scratch_roots)`
to `Pipeline`. Use absolute roots with trusted writers. The policy rejects
paths outside those roots, parent traversal, symlinks, hardlinks and special
files. Processes running under the service UID share its filesystem access.

Set `execution.scratch_directory` to move intermediate checkpoints and
diagnostic fragments. Final staging stays beside the output. Use encrypted
volumes for both directories when temporary data must be encrypted.
`cleanup_workspaces(parent, min_age_seconds=86400)` removes old, inactive
workspaces owned by the caller on POSIX. Call it for each staging parent.
Wrap the run in `cancel_on_sigterm()` in the main thread to run normal cleanup
when the host signals termination.

## Resource budgets

Set limits under `execution.budgets`. Omit a setting to use the normal engine defaults.

| Settings | Enforcement |
| --- | --- |
| `memory_bytes`, `cpu_millicores`, `max_tasks` | The process must already be in a Linux cgroup v2 with at least these restrictions. DataMorph verifies them before compiling and before running. Set `POLARS_MAX_THREADS` before importing Polars. |
| `wall_seconds` | Checks elapsed time at staging boundaries and before publication. Use a supervisor deadline for a hard limit on native work. |
| `max_batch_rows`, `max_batch_bytes`, `max_record_bytes` | Bound encoded text reads and batches delivered to Python plugins. A Parquet source with a record limit checks decoded row size. The Polars engine manages its native allocations. |
| `max_steps`, `max_config_bytes`, `max_parameter_items` | Limit the number of steps, validated configuration size and collection sizes in plugin parameters, including inline lookups. Use `PipelineConfig.from_json(data, max_bytes=...)` to cap the raw document before validation. |
| `max_json_depth`, `max_json_nodes` | Limit the nesting and object/array contents of each JSON record or CSV JSON cell. |
| `max_scratch_bytes`, `max_output_bytes`, `max_errors` | Check staged checkpoints and fragments, combined result and diagnostic bytes, and counted diagnostic events. A private disk quota on the staging volumes is needed for a hard disk-usage cap during writes. |

The Rust file plan writes diagnostics directly to their staged output file.
Those bytes count toward `max_output_bytes`. The scratch limit applies when
the plan writes intermediate tables or diagnostic fragments.

Exact deduplication retains state across records. Inspect `registry.manifest(plugin_id).streamable`
when selecting plugins. For deduplication, bound input rows or run the pipeline under a hard
memory cap. Installed plug-in manifests declare streaming behavior and trusted callbacks must
meet their contract. The [isolated worker](plugins.md#isolated-batch-plugins) has its own limits.

## Row counts and large inputs

In `abort` mode, issue masks form a validation key in the streaming query.
For Parquet-to-Parquet pipelines with issue rules, the native sink writes
to an already open staged file and aborts on a failing key. A late writer
cannot recreate the staging directory after an abort. Successful runs read
the row count from the staged Parquet metadata. Text results and Parquet
results from text sources count rows in validated streaming batches.
An unresolved `null` mask raises `PluginExecutionError` with the step, plugin
and rule code. Within a row, this takes priority over a rule that returns
`true`. Validation and writing use one scan of the source.

In `reject_row` mode, each step with rules is evaluated once. With a Parquet
source, each such step writes a private checkpoint with the transformed
columns, original row indices and issue masks. Counting, filtering and
diagnostics read the materialized masks.

With a CSV or NDJSON source, the checkpoint writer separates valid rows
from matching or null masks. The reject partition holds the original row
indices, issue masks and any configured diagnostic values. Counts and
diagnostics read that partition. If the last step has rules and the result
is CSV or NDJSON, valid rows go directly to the staged result. All issue
counts and null-mask checks complete before publication.

Multiple issue-producing steps can stage one diagnostic fragment per
step. The Rust checkpoint reader emits diagnostic batches in step order, then source
record order, then rule declaration order. Budget for adjacent checkpoints, reject
partitions, diagnostic fragments, staged outputs and existing destinations.
Text-reader batches contain up to 8,192 records and 16 MiB of encoded input.
The Rust reader sends typed CSV and NDJSON batches to Polars through Arrow,
including multiline CSV records and nested lists, arrays and structs.
It also limits the number of Arrow values in each nested batch, including
the slots occupied by null fixed-size arrays. The Python reader can resume
at the first record that needs its compatibility handling and preserves
the original diagnostic position.
Parquet results and checkpoints from text sources size each row group using
estimated in-memory width, with targets of 16 MiB and 8,192 rows. A wider
individual row receives its own group.

`explain()` lists the planned source scan, checkpoint writers, readers for
counting and valid rows, and any diagnostic readers, fragments and sinks.
These are logical I/O operations. Physical device I/O depends on projection,
predicate pushdown, caching and the filesystem. The benchmark reports device
measurements separately.

Enable the `big-index` extra for files above the default Polars limit of
2³²−1 rows. This selects the 64-bit index and writer counters before the
scan. The 32-bit runtime rejects files beyond its index range.

```bash
python -c "import polars; assert polars.get_index_type() == polars.UInt64"
```

See the [performance and qualification record](benchmarks.md) for the measured
limits, run settings and reproducible commands.
