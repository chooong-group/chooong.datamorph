# Standard plugins

The default registry includes Math, Country, Contact, Units, Dedup, Records
and the Privacy field transformations. The host supplies a key to register
pseudonymization. Banking and Commerce use the optional domain wheel.

Expression steps use `inputs` and `output`. The output can reuse an input
column name. Null propagates unless stated otherwise. With several required
roles, any null operand produces a null result. Invalid values use the
[standard error channel](pipelines.md#reject-individual-rows).

## Math, country, contact and units

| Plugin | Input and output | Parameters and rules |
| --- | --- | --- |
| `math.calculate` | `left: Float64, right: Float64 → Float64` | Set `operation` to `add`, `subtract`, `multiply`, `divide`, `modulo` or `power`. Modulo uses the divisor's sign. Operations use binary floating-point arithmetic. Issues are `MATH_NON_FINITE_INPUT`, `MATH_ZERO_DIVISOR` and `MATH_NON_FINITE_RESULT`, checked in that order. |
| `country.normalize` | `value: String → String` | Recognizes assigned ISO 3166-1 alpha-2, alpha-3, zero-padded numeric codes and English snapshot names after NFC normalization, trimming and lowercasing. Set `output_code` to `alpha2` (default), `alpha3` or `numeric`. Add localized names with `aliases: [{"name": "Deutschland", "alpha2": "DE"}]`. Conflicts and invalid targets fail compilation. Unknown data reports `COUNTRY_UNKNOWN`. |
| `contact.phone.normalize` | `value: String → String` | Accepts an explicit `+` or `00` international prefix, ASCII digits and space, NBSP, narrow NBSP, dot, hyphen or parenthesized digit groups as formatting. Returns a plus sign and 2–15 digits starting with 1–9. National forms, optional `(0)` trunk prefixes and extensions report `PHONE_FORMAT_INVALID`. The check covers international syntax. |
| `contact.email.normalize` | `value: String → String` | Trims surrounding ASCII spaces and lowercases the domain. The local part deliberately retains case. Accepts an ASCII dot-atom local part and a dotted DNS-style domain with labels up to 63 octets, a local part up to 64 and a mailbox up to 254. Other forms report `EMAIL_FORMAT_INVALID`. The check is offline and syntactic. |
| `units.convert` | `value: Float64 → Float64` | Set `from_unit` and `to_unit` from the same dimension. Cross-dimension parameters fail compilation. Nonfinite measurements or results report `UNIT_NON_FINITE`. The conversion uses binary floating-point arithmetic and treats temperatures as absolute readings. |

The country table contains the 249 assigned entries from the
[iso-3166 3.0.0 snapshot](https://github.com/wooorm/iso-3166). Configure
additional names explicitly when an input uses a different spelling.
Contact diagnostics include the field name and omit the original value
even when raw diagnostics are enabled. The contact syntax follows the
covered parts of [ITU-T E.164](https://www.itu.int/rec/T-REC-E.164-202602-I/en)
and [SMTP mailbox syntax](https://datatracker.ietf.org/doc/html/rfc5321).

| Dimension | Unit identifiers |
| --- | --- |
| Length | `mm`, `cm`, `m`, `km`, `in`, `ft`, `yd`, `mi` |
| Mass | `mg`, `g`, `kg`, `t`, `oz`, `lb` |
| Volume | `mL`, `L`, `m3`, `gal_us` |
| Temperature | `degC`, `degF`, `K` |

## Duplicate detection and removal

Both operations use `params.columns`, a nonempty list of distinct existing
scalar columns. They compare complete keys exactly, including matching nulls
at the same positions. Matching is case-sensitive for strings.

The two operations require `source.max_rows` or a verified hard memory budget.

- `dedup.mark` writes a Boolean column named by `params.output`. Every member
  of a group containing two or more rows gets `true`.
- `records.deduplicate` keeps the first row for each key by default. Set
  `params.keep` to `last` to keep the last instead. The surviving rows retain
  their relative source order. The report counts removed rows in
  `duplicate_rows_removed`.

These are pipeline steps. Specify their columns in `params` and omit top-level
`inputs` and `output`. Each step compares the rows that reach it. Rejections
from earlier steps are therefore excluded in `reject_row` mode, and later
diagnostics identify original source records. With `abort`, an invalid row
before removal aborts the run even if a later deduplication would drop it.

Both operations work across the full step input. Global grouping uses memory
that depends on the input and the cardinality of its keys.

## Privacy

| Plugin | Contract |
| --- | --- |
| `privacy.mask` | `String → String`. Replaces Unicode code points with `*`. `keep_last` defaults to 0 and accepts 0–128. A value of length at most `keep_last` is completely masked. A null stays null. Masking exposes the input length and the configured visible suffix on longer values. |
| `privacy.anonymize` | `String → String`. Suppresses the entire field by writing a typed null for every row. Use the same input and output column to remove the original values from the result. Assess identification risk across all other output fields before treating a dataset as anonymous. |
| `privacy.pseudonymize` | `String → String`. Returns a 64-digit lowercase hexadecimal HMAC-SHA-256 of the UTF-8 input under the host's key. Set `scope` to a stable, public identifier of 1–128 ASCII characters from letters, digits and `._:/-`, starting with a letter or digit. The same key, scope and exact input produce the same pseudonym. Different scopes separate pseudonyms in different datasets or fields. |

The host loads a high-entropy secret of at least 32 bytes and passes it as
`PluginRegistry.with_core(pseudonymization_key=key_bytes)`. Set
`execution.allow_python_batch=true` to run the bounded Python callback. A new
key changes the pseudonyms. To publish only the pseudonym, overwrite the
original field or remove it with a column projection.

## Banking and Commerce

After [installing DataMorph in the checkout](installation.md#install-from-a-checkout),
build and install the Banking and Commerce wheel in the same environment.

```bash
uv build --wheel --out-dir dist/plugins integrations/banking-commerce
uv pip install --find-links dist/plugins chooong.datamorph-domains==0.1.0
```

The host approves individual IDs with
`PluginRegistry.with_core(allowed_external_ids={"banking.iban.validate"}, trusted_distributions={"chooong.datamorph-domains": "0.1.0"})`.
Pass that registry to `Pipeline(config, registry=registry)`. These plugins
use native Polars expressions. They process records offline with the supplied
reference data. Syntax and checksum validation cover the identifier itself.
Banking diagnostics retain the field name and omit raw values even under
`include_raw_value=true`.

| Plugin | Input and output | Parameters and rules |
| --- | --- | --- |
| `banking.iban.normalize` | `value: String → String` | Removes ASCII spaces, NBSP and narrow NBSP by default. Set `spaces: "ascii"` for ASCII space only. Uppercases ASCII letters and retains leading zeros. Empty output and other characters report `IBAN_FORMAT_INVALID`. |
| `banking.iban.validate` | `value: String → String` | Configure `registry_version` and `formats`. Checks canonical uppercase syntax and snapshot membership, then national BBAN structure, then Mod-97 and the check-digit range. Reports `IBAN_FORMAT_INVALID`, `IBAN_COUNTRY_UNSUPPORTED` or `IBAN_CHECKSUM_INVALID`. Valid values pass through. |
| `banking.bic.validate` | `value: String → String` | Checks ISO 9362 structure. Four uppercase ASCII alphanumerics, two assigned ISO 3166-1 alpha-2 letters, two alphanumerics and an optional three-alphanumeric branch. Reports `BIC_FORMAT_INVALID` or `BIC_COUNTRY_UNSUPPORTED`. Valid values pass through. |
| `commerce.gtin.validate` | `value: String → String` | Checks 8, 12, 13 or 14 ASCII digits and the GS1 check digit. Reports `GTIN_FORMAT_INVALID` or `GTIN_CHECKSUM_INVALID`. Preserves input width and leading zeros. |
| `commerce.gtin.normalize` | `value: String → String` | Applies the same checks and left-pads valid values with zeros to 14 digits. Applying the normalizer again gives the same value. |
| `commerce.sku.lookup` | `supplier: String, sku: String → String` | Set `catalog_version` and `entries`, each with `supplier`, `sku` and `product` Strings. Matching is exact across the pair. Duplicate pairs fail compilation. Unknown non-null pairs report `SKU_UNKNOWN`. |

For IBAN validation, populate the authorized national formats with a dated
[SWIFT register](https://www.swift.com/standards/data-standards/iban-international-bank-account-number).
Each entry has a two-letter `country` and a SWIFT-style `bban` pattern.
`n` means ASCII digits, `a` means uppercase letters and `c` means either.
For example, a subset with Germany and the UK can use the following parameters.

```json
{
  "registry_version": "SWIFT 103, 2026-09 (DE, GB subset)",
  "formats": [
    {"country": "DE", "bban": "18!n"},
    {"country": "GB", "bban": "4!a14!n"}
  ]
}
```

Each country can appear once and each BBAN has at most 30 characters. The
plugin validates the snapshot at compile time. The deployment controls which
countries the snapshot covers. The other identifier checks follow
[SWIFT's BIC structure](https://www.swift.com/standards/data-standards/bic-business-identifier-code)
and the [GS1 check-digit method](https://www.gs1us.org/tools/check-digit-calculator).

Run the scripts in the
[standalone example index](https://github.com/chooong-group/chooong.datamorph/blob/main/examples/README.md#standard-plugins)
to see the public pipeline calls and diagnostics for each operation.
