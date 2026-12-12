# Plugin catalog

Find an exact plugin ID, its execution backend and an example. Each script
creates input data, runs a pipeline and reads the result. The package READMEs
also show expected output for each integration plugin.

[Installation](installation.md) · [Configure and activate plugins](using-plugins.md)

## Bundled plugins

These ship in `chooong.datamorph`. Use `Pipeline(config)` for the default
registry. `privacy.pseudonymize` becomes available when the host configures a
key. The Rust reference expression requires its documented Polars version.
[Privacy configuration](standard-plugins.md#privacy) · [Rust runtime contract](plugins.md#checked-int64-increment)

### Text and columns

| Plugin ID | Use | Backend | Example |
| --- | --- | --- | --- |
| `core.text.strip` | Trim leading and trailing whitespace. | Polars | [`strip.py`](https://github.com/chooong-group/chooong.datamorph/blob/main/examples/plugins/text/strip.py) |
| `core.text.upper` | Uppercase text with Unicode rules. | Polars | [`upper.py`](https://github.com/chooong-group/chooong.datamorph/blob/main/examples/plugins/text/upper.py) |
| `core.text.lower` | Lowercase text with Unicode rules. | Polars | [`lower.py`](https://github.com/chooong-group/chooong.datamorph/blob/main/examples/plugins/text/lower.py) |
| `core.text.normalize` | Normalize the Unicode representation. | Polars | [`normalize.py`](https://github.com/chooong-group/chooong.datamorph/blob/main/examples/plugins/text/normalize.py) |
| `core.text.replace` | Replace literal or regex matches. | Polars | [`replace.py`](https://github.com/chooong-group/chooong.datamorph/blob/main/examples/plugins/text/replace.py) |
| `core.text.concat` | Join text columns in order with a fixed separator. | Polars | [`concat.py`](https://github.com/chooong-group/chooong.datamorph/blob/main/examples/plugins/text/concat.py) |
| `core.columns.rename` | Rename columns simultaneously. | Polars | [`rename.py`](https://github.com/chooong-group/chooong.datamorph/blob/main/examples/plugins/columns/rename.py) |
| `core.columns.select` | Keep the configured columns in order. | Polars | [`select.py`](https://github.com/chooong-group/chooong.datamorph/blob/main/examples/plugins/columns/select.py) |
| `core.columns.split` | Split a string into named Struct fields. | Polars | [`split.py`](https://github.com/chooong-group/chooong.datamorph/blob/main/examples/plugins/columns/split.py) |
| `core.struct.field` | Read one named field from a Struct. | Polars | [`field.py`](https://github.com/chooong-group/chooong.datamorph/blob/main/examples/plugins/struct/field.py) |

### Nulls, mappings and validation

| Plugin ID | Use | Backend | Example |
| --- | --- | --- | --- |
| `core.fill_null` | Fill nulls with a typed constant. | Polars | [`fill_null.py`](https://github.com/chooong-group/chooong.datamorph/blob/main/examples/plugins/fill_null.py) |
| `core.null.normalize` | Convert matching text markers to null. | Polars | [`normalize.py`](https://github.com/chooong-group/chooong.datamorph/blob/main/examples/plugins/null/normalize.py) |
| `core.mapping.replace` | Replace text values from an exact mapping. | Polars | [`replace.py`](https://github.com/chooong-group/chooong.datamorph/blob/main/examples/plugins/mapping/replace.py) |
| `core.lookup` | Resolve a key in a versioned inline mapping. | Polars | [`lookup.py`](https://github.com/chooong-group/chooong.datamorph/blob/main/examples/plugins/lookup.py) |
| `core.conditional.when` | Choose between columns by a Boolean condition. | Polars | [`when.py`](https://github.com/chooong-group/chooong.datamorph/blob/main/examples/plugins/conditional/when.py) |
| `core.validate.required` | Report a missing value. | Polars | [`required.py`](https://github.com/chooong-group/chooong.datamorph/blob/main/examples/plugins/validate/required.py) |
| `core.validate.range` | Check inclusive bounds. | Polars | [`range.py`](https://github.com/chooong-group/chooong.datamorph/blob/main/examples/plugins/validate/range.py) |
| `core.validate.compare` | Compare two compatible columns. | Polars | [`compare.py`](https://github.com/chooong-group/chooong.datamorph/blob/main/examples/plugins/validate/compare.py) |
| `core.validate.regex` | Check a string against a regular expression. | Polars | [`regex.py`](https://github.com/chooong-group/chooong.datamorph/blob/main/examples/plugins/validate/regex.py) |

### Numbers, money and currency

| Plugin ID | Use | Backend | Example |
| --- | --- | --- | --- |
| `core.cast` | Convert between supported types with loss checks. | Polars | [`cast.py`](https://github.com/chooong-group/chooong.datamorph/blob/main/examples/plugins/cast.py) |
| `core.number.parse_decimal` | Parse locale-formatted text as an exact Decimal. | Polars | [`parse_decimal.py`](https://github.com/chooong-group/chooong.datamorph/blob/main/examples/plugins/number/parse_decimal.py) |
| `core.money.parse` | Parse an exact amount and currency. | Polars | [`parse.py`](https://github.com/chooong-group/chooong.datamorph/blob/main/examples/plugins/money/parse.py) |
| `core.money.format` | Format an amount and currency as text. | Polars | [`format.py`](https://github.com/chooong-group/chooong.datamorph/blob/main/examples/plugins/money/format.py) |
| `core.money.round` | Round an exact Decimal at a chosen scale. | Polars | [`round.py`](https://github.com/chooong-group/chooong.datamorph/blob/main/examples/plugins/money/round.py) |
| `core.currency.normalize` | Normalize a configured currency code. | Polars | [`normalize.py`](https://github.com/chooong-group/chooong.datamorph/blob/main/examples/plugins/currency/normalize.py) |
| `core.currency.minor_units` | Convert between major and minor currency units. | Polars | [`minor_units.py`](https://github.com/chooong-group/chooong.datamorph/blob/main/examples/plugins/currency/minor_units.py) |
| `core.currency.convert` | Convert amounts using a directed rate snapshot. | Polars | [`convert.py`](https://github.com/chooong-group/chooong.datamorph/blob/main/examples/plugins/currency/convert.py) |
| `math.calculate` | Apply arithmetic to two Float64 input columns. | Polars | [`calculate.py`](https://github.com/chooong-group/chooong.datamorph/blob/main/examples/plugins/math/calculate.py) |
| `units.convert` | Convert numeric measurements within one unit dimension. | Polars | [`convert.py`](https://github.com/chooong-group/chooong.datamorph/blob/main/examples/plugins/units/convert.py) |

### Dates and times

| Plugin ID | Use | Backend | Example |
| --- | --- | --- | --- |
| `core.date.parse` | Parse a date from text with a configured format. | Polars | [`parse.py`](https://github.com/chooong-group/chooong.datamorph/blob/main/examples/plugins/date/parse.py) |
| `core.date.format` | Format a Date as text. | Polars | [`format.py`](https://github.com/chooong-group/chooong.datamorph/blob/main/examples/plugins/date/format.py) |
| `core.date.add` | Shift a Date by a configured offset. | Polars | [`add.py`](https://github.com/chooong-group/chooong.datamorph/blob/main/examples/plugins/date/add.py) |
| `core.date.diff` | Count days between two Date columns. | Polars | [`diff.py`](https://github.com/chooong-group/chooong.datamorph/blob/main/examples/plugins/date/diff.py) |
| `core.date.extract` | Extract one selected calendar part from a Date. | Polars | [`extract.py`](https://github.com/chooong-group/chooong.datamorph/blob/main/examples/plugins/date/extract.py) |
| `core.date.business_days` | Count business days using a work calendar. | Polars | [`business_days.py`](https://github.com/chooong-group/chooong.datamorph/blob/main/examples/plugins/date/business_days.py) |
| `core.date.fiscal_period` | Find the configured fiscal period of a Date. | Polars | [`fiscal_period.py`](https://github.com/chooong-group/chooong.datamorph/blob/main/examples/plugins/date/fiscal_period.py) |
| `core.date.convert_calendar` | Convert between Gregorian and Persian calendar strings. | Polars | [`convert_calendar.py`](https://github.com/chooong-group/chooong.datamorph/blob/main/examples/plugins/date/convert_calendar.py) |
| `core.datetime.parse` | Parse Datetime text using the configured format. | Polars | [`parse.py`](https://github.com/chooong-group/chooong.datamorph/blob/main/examples/plugins/datetime/parse.py) |
| `core.timezone.localize` | Attach a timezone to a naive Datetime. | Polars | [`localize.py`](https://github.com/chooong-group/chooong.datamorph/blob/main/examples/plugins/timezone/localize.py) |
| `core.timezone.convert` | Express an aware Datetime in another timezone. | Polars | [`convert.py`](https://github.com/chooong-group/chooong.datamorph/blob/main/examples/plugins/timezone/convert.py) |

### Records, contact data and privacy

| Plugin ID | Use | Backend | Example |
| --- | --- | --- | --- |
| `country.normalize` | Resolve a country name or code to the chosen ISO form. | Polars | [`normalize.py`](https://github.com/chooong-group/chooong.datamorph/blob/main/examples/plugins/country/normalize.py) |
| `contact.email.normalize` | Normalize supported email addresses. | Polars | [`normalize_email.py`](https://github.com/chooong-group/chooong.datamorph/blob/main/examples/plugins/contact/normalize_email.py) |
| `contact.phone.normalize` | Normalize international phone syntax. | Polars | [`phone.py`](https://github.com/chooong-group/chooong.datamorph/blob/main/examples/plugins/contact/phone.py) |
| `dedup.mark` | Mark rows belonging to duplicate key groups. | Polars | [`mark.py`](https://github.com/chooong-group/chooong.datamorph/blob/main/examples/plugins/dedup/mark.py) |
| `records.deduplicate` | Keep one row per duplicate key group. | Polars | [`deduplicate.py`](https://github.com/chooong-group/chooong.datamorph/blob/main/examples/plugins/records/deduplicate.py) |
| `privacy.mask` | Mask a string with an optional visible suffix. | Polars | [`mask.py`](https://github.com/chooong-group/chooong.datamorph/blob/main/examples/plugins/privacy/mask.py) |
| `privacy.anonymize` | Replace a field with typed nulls. | Polars | [`anonymize.py`](https://github.com/chooong-group/chooong.datamorph/blob/main/examples/plugins/privacy/anonymize.py) |
| `privacy.pseudonymize` | Pseudonymize values using a host key and a scope. | Python batch | [`pseudonymize.py`](https://github.com/chooong-group/chooong.datamorph/blob/main/examples/plugins/privacy/pseudonymize.py) |

### Bundled native example

| Plugin ID | Use | Backend | Example |
| --- | --- | --- | --- |
| `reference.rust.increment` | Increment Int64 and detect overflow. | Rust expression | [`increment.py`](https://github.com/chooong-group/chooong.datamorph/blob/main/examples/plugins/reference/rust/increment.py) |

## Separately installed plugins

Each section names the wheel that supplies its IDs. Build and install that
wheel alongside `chooong.datamorph`, then approve each ID in the host registry.
For rows marked **Python batch**, also enable `execution.allow_python_batch`.
[Install an integration](installation.md#what-each-package-contains)

### Banking and Commerce

Wheel `chooong.datamorph-domains` · [Usage and printed results](https://github.com/chooong-group/chooong.datamorph/blob/main/integrations/banking-commerce/README.md)

| Plugin ID | Use | Backend | Example |
| --- | --- | --- | --- |
| `banking.iban.normalize` | Normalize spaced or lowercase IBANs. | Polars | [`iban_normalize.py`](https://github.com/chooong-group/chooong.datamorph/blob/main/examples/integrations/banking/iban_normalize.py) |
| `banking.iban.validate` | Check IBAN layout and checksum. | Polars | [`iban_validate.py`](https://github.com/chooong-group/chooong.datamorph/blob/main/examples/integrations/banking/iban_validate.py) |
| `banking.bic.validate` | Check canonical BIC structure. | Polars | [`bic_validate.py`](https://github.com/chooong-group/chooong.datamorph/blob/main/examples/integrations/banking/bic_validate.py) |
| `commerce.gtin.validate` | Check GTIN width and check digit. | Polars | [`gtin_validate.py`](https://github.com/chooong-group/chooong.datamorph/blob/main/examples/integrations/commerce/gtin_validate.py) |
| `commerce.gtin.normalize` | Normalize a valid GTIN to 14 digits. | Polars | [`gtin_normalize.py`](https://github.com/chooong-group/chooong.datamorph/blob/main/examples/integrations/commerce/gtin_normalize.py) |
| `commerce.sku.lookup` | Resolve an exact supplier and SKU pair. | Polars | [`sku_lookup.py`](https://github.com/chooong-group/chooong.datamorph/blob/main/examples/integrations/commerce/sku_lookup.py) |

### Finance

Wheel `chooong.datamorph-finance` · [Usage and printed results](https://github.com/chooong-group/chooong.datamorph/blob/main/integrations/finance/README.md)

| Plugin ID | Use | Backend | Example |
| --- | --- | --- | --- |
| `finance.currency.minor_units` | Get the currency exponent from a snapshot. | Polars | [`minor_units.py`](https://github.com/chooong-group/chooong.datamorph/blob/main/examples/integrations/finance/minor_units.py) |
| `finance.amount.validate_scale` | Check whether an amount fits the currency scale. | Polars | [`validate_scale.py`](https://github.com/chooong-group/chooong.datamorph/blob/main/examples/integrations/finance/validate_scale.py) |
| `finance.fx.convert` | Convert an amount at an exact historical date. | Polars | [`fx_convert.py`](https://github.com/chooong-group/chooong.datamorph/blob/main/examples/integrations/finance/fx_convert.py) |

### Tax, Geo and Industry

Wheel `chooong.datamorph-specialized` · [Usage and printed results](https://github.com/chooong-group/chooong.datamorph/blob/main/integrations/tax-geo-industry/README.md)

| Plugin ID | Use | Backend | Example |
| --- | --- | --- | --- |
| `tax.vat.validate` | Check national VAT format and checksum. | Python batch | [`vat_validate.py`](https://github.com/chooong-group/chooong.datamorph/blob/main/examples/integrations/tax/vat_validate.py) |
| `tax.vat.vies.validate` | Replay a saved VIES snapshot by VAT ID. | Polars | [`vies_validate.py`](https://github.com/chooong-group/chooong.datamorph/blob/main/examples/integrations/tax/vies_validate.py) |
| `geo.coordinates.validate` | Validate longitude and latitude. | Polars | [`coordinates_validate.py`](https://github.com/chooong-group/chooong.datamorph/blob/main/examples/integrations/geo/coordinates_validate.py) |
| `geo.coordinates.transform` | Reproject between EPSG:4326 and EPSG:3857. | Polars | [`coordinates_transform.py`](https://github.com/chooong-group/chooong.datamorph/blob/main/examples/integrations/geo/coordinates_transform.py) |
| `geo.distance.haversine` | Calculate spherical distance in metres. | Polars | [`distance_haversine.py`](https://github.com/chooong-group/chooong.datamorph/blob/main/examples/integrations/geo/distance_haversine.py) |
| `geo.geojson.point` | Write a GeoJSON point. | Polars | [`geojson_point.py`](https://github.com/chooong-group/chooong.datamorph/blob/main/examples/integrations/geo/geojson_point.py) |
| `industry.edifact.orders.parse` | Parse an EDIFACT ORDERS D.96A profile. | Python batch | [`edifact_orders.py`](https://github.com/chooong-group/chooong.datamorph/blob/main/examples/integrations/industry/edifact_orders.py) |
| `industry.xml.validate` | Validate a UBL 2.1 Order against its local schema. | Python batch | [`xml_validate.py`](https://github.com/chooong-group/chooong.datamorph/blob/main/examples/integrations/industry/xml_validate.py) |
| `industry.xml.extract` | Extract an order and typed line items from UBL XML. | Python batch | [`xml_extract.py`](https://github.com/chooong-group/chooong.datamorph/blob/main/examples/integrations/industry/xml_extract.py) |

### Insurance

Wheel `chooong.datamorph-insurance` · [Usage and printed results](https://github.com/chooong-group/chooong.datamorph/blob/main/integrations/insurance/README.md)

| Plugin ID | Use | Backend | Example |
| --- | --- | --- | --- |
| `insurance.policy.id.normalize` | Normalize an insurer-specific policy ID. | Polars | [`policy_id_normalize.py`](https://github.com/chooong-group/chooong.datamorph/blob/main/examples/integrations/insurance/policy_id_normalize.py) |
| `insurance.policy.period.validate` | Validate a policy date interval. | Polars | [`policy_period_validate.py`](https://github.com/chooong-group/chooong.datamorph/blob/main/examples/integrations/insurance/policy_period_validate.py) |
| `insurance.policy.lookup` | Select the policy revision effective on a date. | Python batch | [`policy_lookup.py`](https://github.com/chooong-group/chooong.datamorph/blob/main/examples/integrations/insurance/policy_lookup.py) |
| `insurance.claim.dates.validate` | Check claim and reporting dates against the policy. | Polars | [`claim_dates_validate.py`](https://github.com/chooong-group/chooong.datamorph/blob/main/examples/integrations/insurance/claim_dates_validate.py) |

### Automotive

Wheel `chooong.datamorph-automotive` · [Usage and printed results](https://github.com/chooong-group/chooong.datamorph/blob/main/integrations/automotive/README.md)

| Plugin ID | Use | Backend | Example |
| --- | --- | --- | --- |
| `automotive.vin.normalize` | Normalize VIN spelling from an import. | Polars | [`vin_normalize.py`](https://github.com/chooong-group/chooong.datamorph/blob/main/examples/integrations/automotive/vin_normalize.py) |
| `automotive.vin.validate` | Check VIN format or the US check digit. | Polars | [`vin_validate.py`](https://github.com/chooong-group/chooong.datamorph/blob/main/examples/integrations/automotive/vin_validate.py) |
| `automotive.odometer.convert` | Convert land miles and kilometres to exact kilometres. | Polars | [`odometer_convert.py`](https://github.com/chooong-group/chooong.datamorph/blob/main/examples/integrations/automotive/odometer_convert.py) |
| `automotive.odometer.compare` | Compare two matched readings and timestamps. | Polars | [`odometer_compare.py`](https://github.com/chooong-group/chooong.datamorph/blob/main/examples/integrations/automotive/odometer_compare.py) |

### Electronics

Wheel `chooong.datamorph-electronics` · [Usage and printed results](https://github.com/chooong-group/chooong.datamorph/blob/main/integrations/electronics/README.md)

| Plugin ID | Use | Backend | Example |
| --- | --- | --- | --- |
| `electronics.mpn.normalize` | Normalize part numbers with manufacturer rules. | Polars | [`mpn_normalize.py`](https://github.com/chooong-group/chooong.datamorph/blob/main/examples/integrations/electronics/mpn_normalize.py) |
| `electronics.bom.lookup` | Resolve a manufacturer and part number in a catalog. | Polars | [`bom_lookup.py`](https://github.com/chooong-group/chooong.datamorph/blob/main/examples/integrations/electronics/bom_lookup.py) |
| `electronics.component_value.parse` | Parse resistance or capacitance as an exact SI value. | Python batch | [`component_value_parse.py`](https://github.com/chooong-group/chooong.datamorph/blob/main/examples/integrations/electronics/component_value_parse.py) |
| `electronics.package.normalize` | Resolve package aliases by measurement system. | Polars | [`package_normalize.py`](https://github.com/chooong-group/chooong.datamorph/blob/main/examples/integrations/electronics/package_normalize.py) |
| `electronics.declaration.validate_metadata` | Check required supplier declaration fields. | Polars | [`declaration_validate_metadata.py`](https://github.com/chooong-group/chooong.datamorph/blob/main/examples/integrations/electronics/declaration_validate_metadata.py) |

## Plugin authoring fixture

`reference.python_batch.increment` belongs to the standalone demonstration
wheel in `tests/fixtures/batch_plugin`. Build it from that directory to try
registration and the Python batch adapter. [Fixture installation](plugins.md#external-python-batches)
