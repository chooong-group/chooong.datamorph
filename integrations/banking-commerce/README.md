# Banking and commerce plugins

Prepare and check IBANs, BICs and GTINs, or map supplier SKUs to product
keys. Checks run offline using Polars expressions and cover identifier
syntax, checksums and configured reference data. Account existence, BIC
assignment and product ownership require separate verification.

Start with the [installation and pipeline quickstart](../../docs/quickstart.md).
See [row diagnostics](../../docs/pipelines.md#reject-individual-rows)
and the [Python API](../../docs/python-api.md). These plugins omit raw input
from diagnostic events.

## banking.iban.normalize

Map the required `value: String` role to the imported IBAN. The output
`String` has ASCII letters uppercased and retains leading zeros. Optional
`spaces` accepts `common` (default, removes ASCII space, U+00A0 and U+202F
throughout) or `ascii` (removes only ASCII space). Null yields null.
`IBAN_FORMAT_INVALID` means the remaining string is empty or contains
characters outside ASCII letters and digits. National format and
checksum checks belong in the validation step.

```json
{"id":"clean_iban","plugin":"banking.iban.normalize","inputs":{"value":"iban_import"},"output":"iban"}
```

A grouped lowercase IBAN becomes one uppercase string. An input
containing a hyphen emits `IBAN_FORMAT_INVALID`.
[Run iban_normalize.py](../../examples/integrations/banking/iban_normalize.py)

## banking.iban.validate

Map the required `value: String` role to the canonical IBAN. The output
passes the `String` through unchanged for valid values. Null yields null.
Supply `registry_version` (1–128 characters with at least one non-whitespace
character) and `formats` (1–676 entries). Each entry requires a unique
two-letter uppercase ASCII `country` and a `bban` pattern of up to 90
characters. Concatenate exact-width parts such as `4!a14!n`, where `a`
means uppercase ASCII letters, `n` ASCII digits and `c` either. Combined
BBAN width is at most 30. Keep the national layouts and version together
using the dated [SWIFT IBAN register](https://www.swift.com/standards/data-standards/iban-international-bank-account-number).

- `IBAN_FORMAT_INVALID` for noncanonical syntax (two uppercase ASCII letters,
  two digits and 1–30 uppercase ASCII alphanumerics) or a known country's
  mismatched BBAN layout. Empty input fails syntax.
- `IBAN_COUNTRY_UNSUPPORTED` for canonical syntax with a country absent from the snapshot.
- `IBAN_CHECKSUM_INVALID` for a matching national format when the check
  digits are outside 02–98 or the ISO 7064 Mod-97 remainder is not 1.

```json
{"id":"check_iban","plugin":"banking.iban.validate","inputs":{"value":"iban"},
 "output":"checked_iban","params":{"registry_version":"example-gb","formats":[{"country":"GB","bban":"4!a14!n"}]}}
```

The example accepts a canonical GB test IBAN with check digits `82`.
Changing them to `83` while keeping the BBAN emits `IBAN_CHECKSUM_INVALID`.
[Run iban_validate.py](../../examples/integrations/banking/iban_validate.py)

## banking.bic.validate

Map required `value: String` to the canonical BIC. Valid input passes
through as a `String`; null yields null. No parameters. The supported ISO
9362 shape is four uppercase ASCII alphanumerics, an assigned ISO 3166-1
alpha-2 country code, two uppercase ASCII alphanumerics and an optional
three-alphanumeric branch. `BIC_FORMAT_INVALID` covers an empty string or
any other shape, including lowercase; `BIC_COUNTRY_UNSUPPORTED` covers
a correctly shaped BIC with an unassigned country code.
[SWIFT BIC structure](https://www.swift.com/standards/data-standards/bic-business-identifier-code)

```json
{"id":"check_bic","plugin":"banking.bic.validate","inputs":{"value":"bic"},"output":"checked_bic"}
```

`ABCDGB00XXX` passes as supplied. `ABCDZZ00` emits
`BIC_COUNTRY_UNSUPPORTED`. [Run bic_validate.py](../../examples/integrations/banking/bic_validate.py)

## commerce.gtin.validate

Map required `value: String` to a product identifier. The output `String`
preserves the input width and leading zeros. No parameters. Checks 8, 12,
13 or 14 ASCII digits and the GS1 check digit (alternating weights from the
right and modulus 10). A null yields null. An empty input, a different
length or any nondigit emits `GTIN_FORMAT_INVALID`. The code
`GTIN_CHECKSUM_INVALID` means the shape is valid but the check digit differs.
[GS1 check-digit method](https://www.help.gs1us.org/check-digit-calculator)

```json
{"id":"check_gtin","plugin":"commerce.gtin.validate","inputs":{"value":"gtin"},"output":"checked_gtin"}
```

`036000291452` stays unchanged. `6291041500214` emits
`GTIN_CHECKSUM_INVALID`. [Run gtin_validate.py](../../examples/integrations/commerce/gtin_validate.py)

## commerce.gtin.normalize

Map required `value: String` to the product identifier. The output is a
14-character `String` with leading zeros added as needed. No parameters.
It applies the same length and GS1 check-digit rules as
[`commerce.gtin.validate`](#commercegtinvalidate). The normalized result can
be normalized again with the same result. Null yields null.
`GTIN_FORMAT_INVALID` means the input is empty, the wrong length or contains
nondigits. `GTIN_CHECKSUM_INVALID` means the check digit fails for a valid shape.

```json
{"id":"normalize_gtin","plugin":"commerce.gtin.normalize","inputs":{"value":"gtin"},"output":"gtin14"}
```

`96385074` becomes `00000096385074`. `6291041500214` emits
`GTIN_CHECKSUM_INVALID`. [Run gtin_normalize.py](../../examples/integrations/commerce/gtin_normalize.py)

## commerce.sku.lookup

Map required `supplier: String` and `sku: String` roles to the imported keys.
The output `String` is the configured product identifier. Required
`catalog_version` has 1–128 characters with at least one non-whitespace
character. Required `entries` contains 1–10,000 objects, each with
`supplier`, `sku` and `product` strings of 1–1,024 characters without NUL.
The compiler rejects repeated supplier/SKU pairs. Matching is exact and
case-sensitive. A null key yields null. A non-null pair absent from the
snapshot, including a pair with an empty component, emits `SKU_UNKNOWN`.

```json
{"id":"product_key","plugin":"commerce.sku.lookup","inputs":{"supplier":"vendor","sku":"vendor_sku"},
 "output":"product","params":{"catalog_version":"example-1","entries":[
   {"supplier":"A","sku":"001","product":"P-100"},{"supplier":"B","sku":"001","product":"P-200"}]}}
```

`(A, 001)` and `(B, 001)` return different product IDs. `(A, 404)` emits
`SKU_UNKNOWN`. [Run sku_lookup.py](../../examples/integrations/commerce/sku_lookup.py)
