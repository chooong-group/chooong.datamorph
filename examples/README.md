# DataMorph examples

[Install DataMorph](../docs/installation.md), then download the standalone
script you want to run. Use the same Python environment to run the script
from any directory. Each standalone script provides its own input data,
prints its results and cleans up its temporary files. Repository developers
can use the [checkout environment](../CONTRIBUTING.md#setup-and-checks).

## Standalone plugin examples

Each file contains its own sample data and a runnable pipeline. Run the file
directly and edit its input or steps to try other values. Scripts that reject
rows also print the NDJSON diagnostics.

```bash
python -I -X utf8 /path/to/parse.py
```

Install the fixture package before running the
[Python batch example](#run-rust-and-python-batch-plugins).

[Run the native `ai.text` and `ai.column` steps offline](#run-offline-ai-steps).

| Plugin ID | Example |
| --- | --- |
| `core.cast` | [cast.py](plugins/cast.py) |
| `core.columns.rename` | [columns/rename.py](plugins/columns/rename.py) |
| `core.columns.select` | [columns/select.py](plugins/columns/select.py) |
| `core.columns.split` | [columns/split.py](plugins/columns/split.py) |
| `core.conditional.when` | [conditional/when.py](plugins/conditional/when.py) |
| `core.currency.convert` | [currency/convert.py](plugins/currency/convert.py) |
| `core.currency.minor_units` | [currency/minor_units.py](plugins/currency/minor_units.py) |
| `core.currency.normalize` | [currency/normalize.py](plugins/currency/normalize.py) |
| `core.date.add` | [date/add.py](plugins/date/add.py) |
| `core.date.business_days` | [date/business_days.py](plugins/date/business_days.py) |
| `core.date.convert_calendar` | [date/convert_calendar.py](plugins/date/convert_calendar.py) |
| `core.date.diff` | [date/diff.py](plugins/date/diff.py) |
| `core.date.extract` | [date/extract.py](plugins/date/extract.py) |
| `core.date.fiscal_period` | [date/fiscal_period.py](plugins/date/fiscal_period.py) |
| `core.date.format` | [date/format.py](plugins/date/format.py) |
| `core.date.parse` | [date/parse.py](plugins/date/parse.py) |
| `core.datetime.parse` | [datetime/parse.py](plugins/datetime/parse.py) |
| `core.fill_null` | [fill_null.py](plugins/fill_null.py) |
| `core.lookup` | [lookup.py](plugins/lookup.py) |
| `core.mapping.replace` | [mapping/replace.py](plugins/mapping/replace.py) |
| `core.money.format` | [money/format.py](plugins/money/format.py) |
| `core.money.parse` | [money/parse.py](plugins/money/parse.py) |
| `core.money.round` | [money/round.py](plugins/money/round.py) |
| `core.null.normalize` | [null/normalize.py](plugins/null/normalize.py) |
| `core.number.parse_decimal` | [number/parse_decimal.py](plugins/number/parse_decimal.py) |
| `core.struct.field` | [struct/field.py](plugins/struct/field.py) |
| `core.text.concat` | [text/concat.py](plugins/text/concat.py) · [Column order and fixed text](../docs/pipelines.md#combine-text-columns) |
| `core.text.lower` | [text/lower.py](plugins/text/lower.py) |
| `core.text.normalize` | [text/normalize.py](plugins/text/normalize.py) |
| `core.text.replace` | [text/replace.py](plugins/text/replace.py) |
| `core.text.strip` | [text/strip.py](plugins/text/strip.py) |
| `core.text.upper` | [text/upper.py](plugins/text/upper.py) |
| `core.timezone.convert` | [timezone/convert.py](plugins/timezone/convert.py) |
| `core.timezone.localize` | [timezone/localize.py](plugins/timezone/localize.py) |
| `core.validate.compare` | [validate/compare.py](plugins/validate/compare.py) |
| `core.validate.range` | [validate/range.py](plugins/validate/range.py) |
| `core.validate.regex` | [validate/regex.py](plugins/validate/regex.py) |
| `core.validate.required` | [validate/required.py](plugins/validate/required.py) |
| `reference.python_batch.increment` | [reference/python_batch/increment.py](plugins/reference/python_batch/increment.py) |
| `reference.rust.increment` | [reference/rust/increment.py](plugins/reference/rust/increment.py) |

### Standard plugins

| Plugin ID | Example |
| --- | --- |
| `banking.bic.validate` | [integrations/banking/bic_validate.py](integrations/banking/bic_validate.py) |
| `banking.iban.normalize` | [integrations/banking/iban_normalize.py](integrations/banking/iban_normalize.py) |
| `banking.iban.validate` | [integrations/banking/iban_validate.py](integrations/banking/iban_validate.py) |
| `commerce.gtin.normalize` | [integrations/commerce/gtin_normalize.py](integrations/commerce/gtin_normalize.py) |
| `commerce.gtin.validate` | [integrations/commerce/gtin_validate.py](integrations/commerce/gtin_validate.py) |
| `commerce.sku.lookup` | [integrations/commerce/sku_lookup.py](integrations/commerce/sku_lookup.py) |
| `contact.email.normalize` | [plugins/contact/normalize_email.py](plugins/contact/normalize_email.py) |
| `contact.phone.normalize` | [plugins/contact/phone.py](plugins/contact/phone.py) |
| `country.normalize` | [plugins/country/normalize.py](plugins/country/normalize.py) |
| `dedup.mark` | [plugins/dedup/mark.py](plugins/dedup/mark.py) |
| `math.calculate` | [plugins/math/calculate.py](plugins/math/calculate.py) |
| `privacy.anonymize` | [plugins/privacy/anonymize.py](plugins/privacy/anonymize.py) |
| `privacy.mask` | [plugins/privacy/mask.py](plugins/privacy/mask.py) |
| `privacy.pseudonymize` | [plugins/privacy/pseudonymize.py](plugins/privacy/pseudonymize.py) |
| `records.deduplicate` | [plugins/records/deduplicate.py](plugins/records/deduplicate.py) |
| `units.convert` | [plugins/units/convert.py](plugins/units/convert.py) |

### Finance plugins

The finance examples use synthetic snapshots.

| Plugin ID | Example |
| --- | --- |
| `finance.currency.minor_units` | [minor_units.py](integrations/finance/minor_units.py) |
| `finance.amount.validate_scale` | [validate_scale.py](integrations/finance/validate_scale.py) |
| `finance.fx.convert` | [fx_convert.py](integrations/finance/fx_convert.py) |

The [reporting pipeline](integrations/finance/reporting.py) combines all three
plugins and prints the rate date, snapshot version and row diagnostics.

### Tax, Geo and Industry plugins

The offline VAT, EDIFACT and XML examples enable Python batch execution.

| Plugin ID | Example |
| --- | --- |
| `geo.coordinates.validate` | [integrations/geo/coordinates_validate.py](integrations/geo/coordinates_validate.py) |
| `geo.coordinates.transform` | [integrations/geo/coordinates_transform.py](integrations/geo/coordinates_transform.py) |
| `geo.distance.haversine` | [integrations/geo/distance_haversine.py](integrations/geo/distance_haversine.py) |
| `geo.geojson.point` | [integrations/geo/geojson_point.py](integrations/geo/geojson_point.py) |
| `industry.edifact.orders.parse` | [integrations/industry/edifact_orders.py](integrations/industry/edifact_orders.py) |
| `industry.edifact.extract`, `industry.edifact.transform` | [integrations/industry/edifact_pipeline.py](integrations/industry/edifact_pipeline.py) with a local D.96A archive |
| `industry.xml.validate` | [integrations/industry/xml_validate.py](integrations/industry/xml_validate.py) |
| `industry.xml.extract` | [integrations/industry/xml_extract.py](integrations/industry/xml_extract.py) |
| `tax.vat.validate` | [integrations/tax/vat_validate.py](integrations/tax/vat_validate.py) |
| `tax.vat.vies.validate` | [integrations/tax/vies_validate.py](integrations/tax/vies_validate.py) |

For the Python format APIs, see the [EDIFACT interchange](integrations/industry/edifact_interchange.py)
[D.96A validation](integrations/industry/edifact_directory.py),
[streamed XML records](integrations/industry/xml_documents.py), and
[offline invoice validation](integrations/industry/invoice_profiles.py) examples.
The invoice example uses [local rule files](../integrations/tax-geo-industry/README.md#offline-invoice-profiles).

The VIES example replays a synthetic snapshot by default. Pass `--live-test`
to submit the documented synthetic IDs to the European Commission test service.

### Insurance, Automotive and Electronics plugins

The domain guides list the parameters and expected output. [Insurance](../integrations/insurance/README.md) · [Automotive](../integrations/automotive/README.md) · [Electronics](../integrations/electronics/README.md)

| Plugin ID | Example |
| --- | --- |
| `insurance.policy.id.normalize` | [policy_id_normalize.py](integrations/insurance/policy_id_normalize.py) |
| `insurance.policy.period.validate` | [policy_period_validate.py](integrations/insurance/policy_period_validate.py) |
| `insurance.policy.lookup` | [policy_lookup.py](integrations/insurance/policy_lookup.py) |
| `insurance.claim.dates.validate` | [claim_dates_validate.py](integrations/insurance/claim_dates_validate.py) |
| `automotive.vin.normalize` | [vin_normalize.py](integrations/automotive/vin_normalize.py) |
| `automotive.vin.validate` | [vin_validate.py](integrations/automotive/vin_validate.py) |
| `automotive.odometer.convert` | [odometer_convert.py](integrations/automotive/odometer_convert.py) |
| `automotive.odometer.compare` | [odometer_compare.py](integrations/automotive/odometer_compare.py) |
| `electronics.mpn.normalize` | [mpn_normalize.py](integrations/electronics/mpn_normalize.py) |
| `electronics.bom.lookup` | [bom_lookup.py](integrations/electronics/bom_lookup.py) |
| `electronics.component_value.parse` | [component_value_parse.py](integrations/electronics/component_value_parse.py) |
| `electronics.package.normalize` | [package_normalize.py](integrations/electronics/package_normalize.py) |
| `electronics.declaration.validate_metadata` | [declaration_validate_metadata.py](integrations/electronics/declaration_validate_metadata.py) |

[vehicle_claim.py](integrations/insurance/vehicle_claim.py) uses the
Insurance and Automotive wheels to stage a claim with a validated vehicle
key and the selected policy revision.

## Run offline AI steps

From the repository root, build the CLI and run the example in a temporary
directory. The mock providers return a sample category and a UInt64 value.

```sh
cargo build --manifest-path datamorph-core/Cargo.toml --locked --no-default-features --features ai-gate --bin datamorph-native
native="$PWD/datamorph-core/target/debug/datamorph-native"
demo="$(mktemp -d)"
cp examples/native-ai/*.json examples/native-ai/input.ndjson "$demo/"
(cd "$demo" && "$native" run pipeline.json --ai-config host.json)
cat "$demo/result.ndjson"
```

The [host file](native-ai/host.json) approves the input column and defines
each provider, result type, schema, deadline and byte limits.

### Run all standard AI operations

Use the same native binary with the [standard profile host file](native-ai/standard/host.json).
The example writes one result column for each operation. Inspect
`mapping`, `repair_proposal` and `extracted` for JSON text, and
`anomalous` for an explicit null result.

```sh
native="$PWD/datamorph-core/target/debug/datamorph-native"
demo="$(mktemp -d)"
cp examples/native-ai/standard/*.json examples/native-ai/standard/input.ndjson "$demo/"
(cd "$demo" && "$native" run pipeline.json --ai-config host.json)
cat "$demo/result.ndjson"
```

## Draft and approve a mapping

Build `datamorph-native` from the repository root, then run the mapping
commands on a copy of the example. This example uses `jq` to extract
the draft and revision ID.

```bash
cargo build --manifest-path datamorph-core/Cargo.toml --locked --no-default-features --features ai-gate --bin datamorph-native
native="$PWD/datamorph-core/target/debug/datamorph-native"
workdir=$(mktemp -d)
cp examples/ai/mapping/* "$workdir"
cd "$workdir"
mkdir revisions
"$native" mapping suggest project.json --provider provider.json mapping-fixture > proposal.json
jq '.findings' proposal.json
jq '.draft' proposal.json > draft.json
"$native" mapping validate draft.json
"$native" mapping dry-run draft.json
"$native" mapping approve draft.json revisions > approval.json
"$native" mapping export revisions "$(jq -r '.revision' approval.json)" > pipeline.json
"$native" run pipeline.json
diff -u expected.ndjson mapped.ndjson
```

The example keeps customer IDs as text, emits both the raw and integer
quantity, and parses delivery dates with the input's day-month-year pattern. The
mock provider suggests the quantity field. The checked-in expected output
gives independent reference rows for comparing the result.

## Integration examples

The [Local ML example](../crates/datamorph-ai-ml/README.md#run-the-example)
uses the synthetic models in [local-ml](local-ml/) for native offline
embeddings and a CPU or accelerator comparison.

```bash
uv run --frozen --no-sync python examples/orders/run.py
uv run --frozen --no-sync python examples/error_handling.py
uv run --frozen --no-sync python examples/formats/run.py
uv run --frozen --no-sync python examples/datasift_export.py
uv run --frozen --no-sync python examples/custom_expression.py
```

### Clean an order export

[orders.csv](orders/orders.csv) contains six orders. The JSON
[pipeline](orders/pipeline.json) combines Core plugins to trim and uppercase
customer names, build labels, parse quantities, fill missing quantities, and
select and rename the columns for the Parquet result. Required labels and the
inclusive quantity range `0…10` are checked along the way.

| order_id | customer_label | units (`Int64`) |
| --- | --- | ---: |
| 1001 | STRASSE / DE | 2 |
| 1002 | ADA / NL | 0 |
| 1006 | KAI / AT | 10 |

The NDJSON diagnostics show one event each for `CAST_INVALID`,
`REQUIRED_VALUE_MISSING` and `VALUE_OUT_OF_RANGE`. A diagnostic's zero-based
`record_index` points to the original CSV data row, excluding the header.
For example, the invalid quantity `12x` is on record index `2`. Raw values
are explicitly enabled for this synthetic dataset. Add `--explain` to the
command to see the compiled steps, streaming mode and planned I/O.

### Choose how invalid quantities are handled

[error_handling.py](error_handling.py) runs the same Parquet input through four
configurations.

| Configuration | What happens to `12x` |
| --- | --- |
| Strict cast with the default `abort` action | Raises `PipelineAbort` with `CAST_INVALID`. The previous result remains `[99]`, even with `overwrite: true`. |
| `reject_row` with no error sink | Keeps `[2, null]` and reports one error in memory. |
| `reject_row` with a Parquet error sink | Keeps `[2, null]` and writes an issue for record index `1`. The raw value is `null` because raw values are disabled by default. |
| Cast with `strict: false` | Keeps all three rows as `[2, null, null]`. |

### Convert invoices between file formats

[formats/run.py](formats/run.py) converts three [invoices](formats/invoices.ndjson)
from NDJSON to Parquet, then to semicolon-delimited CSV and back to NDJSON.
The script prints the Parquet schema and the intermediate CSV. The Parquet sink
stores the wide invoice identifier as decimal text with `wide_integers: "string"`.
The CSV source's explicit schema restores the identifier to `UInt128` and
preserves the `Decimal(38,4)` amount and the
nanosecond instant. The text writer renders the instant in UTC. The CSV's
`MISSING` marker keeps null distinct from the empty note on invoice `2`.

### Transform a DataSift export

[datasift_export.py](datasift_export.py) reads the repository's checked-in flat
DataSift NDJSON export into Parquet. It casts `ID` to `Int64` and keeps the
comma-decimal `Amount` values as text. Use a matching explicit schema for your
own flat export. See the [format guide](../docs/pipelines.md#datasift-exports)
for the DataSift export modes and their limits.

### Add a Polars expression plugin

[custom_expression.py](custom_expression.py) registers a local plugin that checks
the per-order limit and available stock. It uses typed input roles and a
Pydantic parameter model. The first order passes. The second order is rejected
once and produces two events, `ORDER_LIMIT_EXCEEDED` and `INSUFFICIENT_STOCK`.

## Run Rust and Python batch plugins

The bundled Rust plugin requires Polars **1.44.2**, pinned by `uv.lock`. Build
and install the external Python example into the same environment first.

```bash
uv build --wheel --out-dir dist/plugin-example tests/fixtures/batch_plugin
uv pip install --no-deps dist/plugin-example/datamorph_batch_example-0.1.0-py3-none-any.whl
uv run --frozen --no-sync python examples/plugins/reference/python_batch/increment.py
```

For the 64-bit Polars index runtime, use `uv sync --frozen --extra big-index`
for the initial sync and then run the same plugin setup and example.

[plugin_backends.py](plugin_backends.py) runs both plugins on the same input.
Each increments `0` to `1`, preserves null and rejects the maximum `Int64` with
`INT64_OVERFLOW`. The host approves the installed entry-point ID and exact distribution
version. The pipeline opts into Python batches with a maximum of two
rows per callback.
Read the [batch callback](../tests/fixtures/batch_plugin/src/datamorph_batch_example/__init__.py)
and the [plugin API](../docs/plugins.md) to build your own.
