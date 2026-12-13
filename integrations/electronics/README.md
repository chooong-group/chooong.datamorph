# Electronics plugins

Normalize manufacturer part numbers and package labels, resolve parts from
a bill of materials, parse SI values, and check declaration metadata.
Start with the [installation and pipeline quickstart](../../docs/quickstart.md).
See [row diagnostics](../../docs/pipelines.md#reject-individual-rows)
and the [Python API](../../docs/python-api.md). Electronics issues omit raw input.

For the versioned profiles below, `source` is required and has at most 128
characters with at least one non-whitespace character. `version` and fields
described as profile labels are required strings of 1–128 printable ASCII
characters with no leading or trailing space. Keep the source, version and
entries together so a subsequent run uses the same reference data.

## electronics.mpn.normalize

Map required `manufacturer_id: String` and `mpn: String` to the manufacturer's
exact key and imported part number. Output is the normalized MPN as a
`String`, preserving leading zeros and suffixes. Supply `source`,
`version` and 1–32 `profiles`. Each profile has a unique `manufacturer_id`
(profile label) and a required Polars regex `pattern` (1–128 characters,
automatically anchored to the entire value). The Boolean options `trim`
and `uppercase` default to false. With trimming, surrounding ASCII spaces,
tabs, CR and LF are removed. The remaining MPN must be a profile label.
The regex runs after optional ASCII uppercasing.

Any null operand yields null. `MPN_PROFILE_UNKNOWN` means both roles
are present but the exact manufacturer has no profile, including an empty
manufacturer ID. `MPN_FORMAT_INVALID` means a known manufacturer's MPN is
empty, outside the label constraints or fails its regex. Patterns come
from the manufacturer or the importing system.

```json
{"id":"clean_part","plugin":"electronics.mpn.normalize",
 "inputs":{"manufacturer_id":"manufacturer","mpn":"part"},"output":"mpn",
 "params":{"source":"Example vendor","version":"mpn-1","profiles":[
   {"manufacturer_id":"VENDOR-A","pattern":"[0-9]{3}[a-z]-[A-Z]","trim":true}]}}
```

`(VENDOR-A, " 000a-B ")` becomes `"000a-B"`. A present but unlisted vendor emits
`MPN_PROFILE_UNKNOWN`. [Run mpn_normalize.py](../../examples/integrations/electronics/mpn_normalize.py)

## electronics.bom.lookup

Map required `manufacturer_id: String` and `mpn: String` to exact,
case-sensitive catalog keys. The output is a `Struct` with `product_id`,
`package_code` and `snapshot_version`, all `String`. Provide `source`,
`version` and `entries` (0–16,384 objects). Each entry requires
`manufacturer_id`, `mpn`, `product_id` and `package_code` as profile labels.
Duplicate manufacturer/MPN pairs fail compilation. Normalize imported
keys upstream when their spelling differs from the snapshot.

Any null operand yields null. `ELECTRONICS_PART_UNKNOWN` means a non-null
pair is absent, including pairs with an empty component.

```json
{"id":"find_part","plugin":"electronics.bom.lookup","inputs":{"manufacturer_id":"manufacturer","mpn":"mpn"},
 "output":"part","params":{"source":"Example BOM","version":"bom-1","entries":[
   {"manufacturer_id":"VENDOR-A","mpn":"000a-B","product_id":"part-42","package_code":"QFN-16"}]}}
```

`(VENDOR-A, 000a-B)` returns `{product_id: "part-42", package_code: "QFN-16",
snapshot_version: "bom-1"}`. Changing the MPN's case emits
`ELECTRONICS_PART_UNKNOWN`. [Run bom_lookup.py](../../examples/integrations/electronics/bom_lookup.py)

## electronics.component_value.parse

Map required `value: String` to component markings. The output `Struct`
contains `amount: Decimal(38,18)` and `unit: String`, using ohms (`Ω`) for
`family: "resistance"` or farads (`F`) for `family: "capacitance"`.
`family` is required. Set `execution.allow_python_batch: true` on the pipeline.

Values use unsigned ASCII digits with an optional dot and fractional
digits. A suffix may follow immediately or after one ASCII space.
Resistance suffixes are `Ω`, `Ohm` and `ohm`; capacitance uses `F`.
The optional case-sensitive prefixes are `p`, `n`, `u`/`µ`/`μ`, `m`, `k`,
`M`, `G` and `T`. `allow_embedded_marker` (Boolean, default false) enables
resistance markings with `R`, `m`, `k`, `M`, `G` or `T` between two runs of
digits. `allow_implicit_unit` (Boolean, default false) accepts bare numbers
in the family's base unit. Conversion is exact, with up to 20 integer
and 18 fractional digits. [BIPM SI prefixes](https://www.bipm.org/en/measurement-units/si-prefixes)

A null yields null. Empty input, malformed numbers, disabled embedded
notation and values longer than 128 UTF-8 bytes emit
`COMPONENT_VALUE_INVALID`. Missing or unsupported suffixes on otherwise
parsed numbers emit `COMPONENT_UNIT_UNSUPPORTED`. Values that cannot be
represented exactly at the output precision emit `COMPONENT_VALUE_OVERFLOW`.

```json
{"id":"parse_resistance","plugin":"electronics.component_value.parse","inputs":{"value":"marking"},
 "output":"resistance","params":{"family":"resistance","allow_embedded_marker":true}}
```

`4k7` yields `{amount: 4700.000000000000000000, unit: "Ω"}`.
`1 nF` emits `COMPONENT_UNIT_UNSUPPORTED`.
[Run component_value_parse.py](../../examples/integrations/electronics/component_value_parse.py)

## electronics.package.normalize

Map required `package_label: String` to the imported package label. The
output is the configured canonical package code as a `String`. Provide
`source`, `version` and 1–16,384 `entries`, each with `label` and
`package_code` (profile labels). The step and each entry accept optional
`measurement_system` (`metric`, `imperial` or null, default null). Matching
is exact. An entry with null system applies to both systems. Repeated
label/system pairs and mixing a general and a system-specific entry for
the same label fail compilation.

A null yields null. `PACKAGE_CODE_AMBIGUOUS` means the input has a
system-specific entry and the step supplies no system, even when only one
entry for that label exists. `PACKAGE_CODE_UNKNOWN` means the label,
including an empty string, has no applicable entry in the selected system.

```json
{"id":"map_package","plugin":"electronics.package.normalize","inputs":{"package_label":"label"},
 "output":"package","params":{"source":"Example profile","version":"packages-1","entries":[
   {"label":"QFN16","package_code":"QFN-16"},
   {"label":"0603","measurement_system":"imperial","package_code":"1608-METRIC"}]}}
```

`QFN16` maps to `QFN-16`. `0603` emits `PACKAGE_CODE_AMBIGUOUS` with
this step. [Run package_normalize.py](../../examples/integrations/electronics/package_normalize.py)

## electronics.declaration.validate_metadata

Map required `issuer`, `reference`, `document_version`, `manufacturer_id`
and `mpn` roles to `String` columns and `issued_on` to a `Date` column.
Provide `source` and `version`. The output is a `Struct` containing all six
fields under their role names with original values and types, plus
`profile_version: String` and `metadata_complete: Boolean` (true). The
check covers metadata presence. Document authenticity, substance content
and regulatory conformity require separate verification.

A null date or null, empty or whitespace-only text emits
`DECLARATION_METADATA_REQUIRED` for that field. Several fields can fail in
one row. Any missing field makes the result null.

```json
{"id":"check_declaration","plugin":"electronics.declaration.validate_metadata",
 "inputs":{"issuer":"issuer","reference":"declaration_id","document_version":"doc_version",
           "manufacturer_id":"manufacturer","mpn":"part","issued_on":"date"},
 "output":"declaration","params":{"source":"Supplier example","version":"declarations-1"}}
```

A complete record with reference `DoC-42` and date `2026-12-12` keeps those
values and adds `metadata_complete: true`. A blank issuer emits
`DECLARATION_METADATA_REQUIRED`.
[Run declaration_validate_metadata.py](../../examples/integrations/electronics/declaration_validate_metadata.py)
