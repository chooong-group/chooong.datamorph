# Tax, geo and industry plugins

Check EU and Northern Ireland VAT IDs, process WGS 84 and Web Mercator
coordinates, and read the supported UN/EDIFACT D.96A and UBL 2.1 Order profiles.
Start with the [installation and pipeline quickstart](../../docs/quickstart.md).
See [row diagnostics](../../docs/pipelines.md#reject-individual-rows)
and the [Python API](../../docs/python-api.md). These plugins omit raw input
from diagnostic events. Local VAT, EDIFACT and both XML plugins require
`execution.allow_python_batch: true`.

## tax.vat.validate

Map required `value: String` to a canonical VAT ID. The output is the
original `String` on success. No parameters. The offline check uses
python-stdnum 2.2 for national syntax and checksums. The supported prefixes
are AT, BE, BG, CY, CZ, DE, DK, EE, EL (Greece), ES, FI, FR, HR, HU, IE, IT,
LT, LU, LV, MT, NL, PL, PT, RO, SE, SI, SK and XI (Northern Ireland).
Use a VIES result when you need the status of an actual registration.
[python-stdnum EU VAT](https://arthurdejong.org/python-stdnum/doc/2.2/stdnum.eu.vat)

A null yields null. The plugin emits one event per invalid input.

- `VAT_FORMAT_INVALID` for an empty or malformed string, a national format
  failure other than checksum, or a value differing from its canonical
  spelling. The initial shape is two uppercase letters and 2–13 uppercase
  ASCII letters or digits. An all-zero Polish NIP also fails this check.
- `VAT_COUNTRY_UNSUPPORTED` for a syntactically eligible prefix outside the list.
- `VAT_CHECKSUM_INVALID` when the national validator reports a checksum failure.

```json
{"id":"check_vat_format","plugin":"tax.vat.validate","inputs":{"value":"vat"},"output":"checked_vat"}
```

The example keeps `EL123456783` and null; a wrong national check digit
emits `VAT_CHECKSUM_INVALID`. [Run vat_validate.py](../../examples/integrations/tax/vat_validate.py)

## tax.vat.vies.validate

Map required `value: String` to the exact VAT ID used in saved VIES results.
A positive match yields a `Struct` with `vat_id: String`, `request_date: Date`,
`snapshot_version: String` and `environment: String`. The plugin replays
the supplied result offline. Its request date records when the service
checked the number.

Set required `snapshot` with `version` (1–80 ASCII letters, digits or
`._-`, starting with a letter or digit), `environment` (`production` or
`test`) and `entries` (0–16,384 unique VAT IDs). Each entry requires
`value` (uppercase VAT ID, 4–15 characters with a supported prefix) and
`status` (`valid`, `invalid` or `unavailable`). `request_date` uses
`YYYY-MM-DD` and must be present for a definitive status; it is null or
omitted for `unavailable`. Synthetic VIES test numbers are required in
test snapshots and forbidden in production snapshots.

A null yields null. `VIES_NOT_CHECKED` means the exact non-null input,
including an empty string, has no saved entry. `VIES_UNAVAILABLE` means the
saved service result was inconclusive. `VIES_INVALID` means VIES returned
a definitive negative result.

```json
{"id":"replay_vies","plugin":"tax.vat.vies.validate","inputs":{"value":"vat"},"output":"vies_result",
 "params":{"snapshot":{"version":"fixture-1","environment":"test","entries":[
   {"value":"DE100","status":"valid","request_date":"2026-12-11"},
   {"value":"DE200","status":"invalid","request_date":"2026-12-11"},
   {"value":"DE301","status":"unavailable"}]}}}
```

`DE100` yields its recorded date, `fixture-1` and `test`. `DE200` emits
`VIES_INVALID`, `DE301` emits `VIES_UNAVAILABLE` and an absent ID emits
`VIES_NOT_CHECKED`. [Run vies_validate.py offline](../../examples/integrations/tax/vies_validate.py)

### Record a VIES check

The separate Python client `chooong.datamorph_specialized.vies.check_vat` sends
one VAT ID to the fixed European Commission HTTPS endpoint. It uses
`ViesEnvironment.PRODUCTION` by default. Pass `ViesEnvironment.TEST` for
a documented synthetic number such as `DE100`, `DE200` or `DE301`.
The `timeout` argument sets the connection, I/O and overall deadline for
the single-attempt helper. It defaults to 10 seconds and accepts values
greater than zero through 30. The helper shares a rate limiter and circuit
breaker per environment within the process.

Use a reusable `ViesClient(environment=..., policy=ViesPolicy(...))` when
you need separate limits or retries. The default policy uses five seconds
for connection and TLS, five seconds for each I/O wait and ten seconds
overall, including retry delays. It allows up to two attempts with
exponential backoff and jitter and starts attempts at least one second
apart. Rate limiting is local to the client and a concurrent or early call
returns `RATE_LIMITED`. Three consecutive service failures open the circuit
for 30 seconds. The first call after the cooldown probes the service.
HTTP 429 produces `HTTP_RATE_LIMITED`. Certificate failures and definitive
VIES answers use a single attempt. Reuse a client for calls that should
share these limits.

The explicit call requires network access and transmits the VAT ID.
The client discards trader names and addresses. Service faults, timeouts
and unexpected responses yield `unavailable` with a failure reason.
Build a replayable snapshot from these results with
`ViesSnapshot.from_checks(checks, version=..., environment=..., captured_on=...)`.
Pass its `model_dump(mode="json")` as the plugin's `snapshot`. A snapshot
with provenance adds `source` and `captured_on: Date` to the evidence
struct. Earlier snapshots still replay with the fields documented above.
Store snapshots under the same access controls as the VAT IDs they contain.
[European Commission VIES](https://europa.eu/youreurope/business/finance-and-tax/vat/check-vat-number-vies/index_en.htm) ·
[Service WSDL](https://ec.europa.eu/taxation_customs/vies/services/checkVatService.wsdl) ·
[Test WSDL](https://ec.europa.eu/taxation_customs/vies/test-services/checkVatTestService.wsdl)

## geo.coordinates.validate

Map required `longitude: Float64` and `latitude: Float64` to WGS 84 decimal
degrees. No parameters. The output `Struct` contains those values as
`longitude: Float64` and `latitude: Float64`. The ranges are ±180° and ±90°,
inclusive. Any null operand yields null and skips coordinate checks.
For fully present rows, each nonfinite axis emits `GEO_COORDINATE_INVALID`
and each finite axis outside its interval emits `GEO_COORDINATE_OUT_OF_RANGE`.
An empty string is a source type error for a Float64 column.

```json
{"id":"check_point","plugin":"geo.coordinates.validate",
 "inputs":{"longitude":"lon","latitude":"lat"},"output":"point"}
```

`(13.4, 52.5)` produces `{longitude: 13.4, latitude: 52.5}`. A longitude
of `181.0` emits `GEO_COORDINATE_OUT_OF_RANGE`.
[Run coordinates_validate.py](../../examples/integrations/geo/coordinates_validate.py)

## geo.distance.haversine

Map required `from_lon`, `from_lat`, `to_lon` and `to_lat` to `Float64`
WGS 84 decimal degrees with the [same ranges as point validation](#geocoordinatesvalidate).
No parameters. The output `Float64` is the shortest spherical distance
in metres, using radius 6,371,008.8 m. The plugin wraps the longitude
delta at the antimeridian and returns zero for equivalent positions
at a pole. Use an ellipsoidal calculation if the spherical approximation
is unsuitable. [Reference mean Earth radius](https://ntrs.nasa.gov/api/citations/20060028164/downloads/20060028164.pdf#page=11)

Any null role yields null and skips the checks. With all roles present,
each NaN or infinity emits `GEO_COORDINATE_INVALID` and each finite out-of-range
axis emits `GEO_COORDINATE_OUT_OF_RANGE`.

```json
{"id":"distance","plugin":"geo.distance.haversine",
 "inputs":{"from_lon":"from_lon","from_lat":"from_lat","to_lon":"to_lon","to_lat":"to_lat"},"output":"metres"}
```

`(179.0, 0.0) → (-179.0, 0.0)` yields about `222390.16` metres.
A latitude of `91.0` emits `GEO_COORDINATE_OUT_OF_RANGE`.
[Run distance_haversine.py](../../examples/integrations/geo/distance_haversine.py)

## geo.geojson.point

Map required `longitude: Float64` and `latitude: Float64` to WGS 84 decimal
degrees. No parameters. The output is a `String` containing a GeoJSON
Point geometry, with coordinates in longitude, latitude order. The
plugin emits a geometry without Feature properties or altitude.
[RFC 7946](https://www.rfc-editor.org/rfc/rfc7946.html#section-3.1.1)

Any null operand yields null and skips checks. For fully present rows,
`GEO_COORDINATE_INVALID` means a nonfinite axis and
`GEO_COORDINATE_OUT_OF_RANGE` means a finite value outside ±180° longitude
or ±90° latitude. Each axis is checked independently.

```json
{"id":"point_geometry","plugin":"geo.geojson.point",
 "inputs":{"longitude":"lon","latitude":"lat"},"output":"geometry"}
```

`(13.4, 52.5)` produces the text `{"type":"Point","coordinates":[13.4,52.5]}`.
A latitude of `100.0` emits `GEO_COORDINATE_OUT_OF_RANGE`.
[Run geojson_point.py](../../examples/integrations/geo/geojson_point.py)

## geo.coordinates.transform

Map required `x: Float64` and `y: Float64` to the first and second axes
of the source CRS. The output is `Struct{x: Float64, y: Float64}` in target
axis order. Both `source` and `target` are required objects with all three
fields below. They must use different CRSs.

| `crs` | `axis_order` | `unit` |
| --- | --- | --- |
| `EPSG:4326` | `longitude_latitude` or `latitude_longitude` | `degree` |
| `EPSG:3857` | `easting_northing` or `northing_easting` | `metre` |

Both directions use EPSG method 1024 with WGS 84 semi-major axis 6,378,137 m.
Forward bounds are ±180° longitude and ±85.06° latitude. Inverse bounds
are the projection of those limits, about ±20,037,508.34 m easting and
±20,048,966.10 m northing. The bounds are inclusive. This is floating-point
reprojection for those two CRSs and uses no grids or live CRS lookups.
[IOGP Guidance Note 7-2](https://www.iogp.org/wp-content/uploads/2019/09/373-07-02.pdf#page=44) ·
[EPSG method 1024](https://epsg.io/1024-method)

Any null operand yields null and skips checks. With both axes present,
a nonfinite axis emits `GEO_COORDINATE_INVALID`. A finite axis outside
its source domain emits `GEO_COORDINATE_OUT_OF_RANGE`. Both axes are
checked independently.

```json
{"id":"project","plugin":"geo.coordinates.transform","inputs":{"x":"lon","y":"lat"},"output":"projected",
 "params":{"source":{"crs":"EPSG:4326","axis_order":"longitude_latitude","unit":"degree"},
           "target":{"crs":"EPSG:3857","axis_order":"easting_northing","unit":"metre"}}}
```

`(13.4, 52.5)` yields about `{x: 1491681.18, y: 6891041.72}`.
A latitude of `86.0` emits `GEO_COORDINATE_OUT_OF_RANGE`.
[Run coordinates_transform.py](../../examples/integrations/geo/coordinates_transform.py)

## industry.edifact.orders.parse

Map required `message: String` to one standalone message per row. Required
`profile` accepts `d96a_basic`. Optional integer `max_message_bytes` is
1–65,536 (default 65,536 UTF-8 bytes) and `max_lines` is 1–500 (default 500).
The profile reads original purchase orders in a fixed sequence, using
printable ASCII plus CR/LF between segments. Interchange and group
envelopes, other messages/releases and segments outside this profile are
outside its scope. [UN/EDIFACT D.96A ORDERS](https://service.unece.org/trade/untdid/d96a/trmd/orders_t.htm)

| Segment | Supported profile |
| --- | --- |
| `UNA` | Optional service string advice at the start. Default `UNA:+.? '`. Component, element, release and segment characters must be distinct printable ASCII punctuation, separate from the decimal mark (`.` or `,`) and the reserved space. The release character escapes a separator or itself. |
| `UNH` | A message reference of up to 14 characters and `ORDERS:D:96A:UN`. |
| `BGM` | Order code `220`, order number up to 35 characters and original-order function `9`. |
| `DTM` | One real Gregorian date in `137:YYYYMMDD:102` format. |
| `LIN` | A unique positive line number of up to six digits, an empty second element and item code up to 35 characters with qualifier `BP`, `SA` or `EN`. |
| `QTY` | Immediately after each `LIN`. Qualifier `21`; positive quantity with up to 15 integer and 3 fractional digits; optional unit of 1–3 uppercase ASCII letters or digits. |
| `UNS`, `CNT` | `UNS+S` after at least one line. Optional `CNT` with qualifier `2` and the exact line count. |
| `UNT` | Inclusive segment count from `UNH` through `UNT` and the same message reference as in `UNH`. |

Output is a `Struct` with `message_reference: String`, `order_number: String`,
`order_date: Date` and `lines: List(Struct)` in message order. Line fields
are `line_number: UInt32`, `item_code: String`, `item_qualifier: String`,
`quantity: Decimal(18,3)` and nullable `unit: String`. Identifiers are
nonempty without outer whitespace and retain leading zeros. Quantities
are exact. A null message yields null. Invalid messages emit one code.

| Code | Trigger |
| --- | --- |
| `EDI_SYNTAX_INVALID` | Empty string, non-ASCII input, invalid service advice, character, segment tag shape, escape or framing, or an invalid `UNT` trailer (including count/reference or trailing supported segment). |
| `EDI_PROFILE_UNSUPPORTED` | Unsupported segment tag, message identifier, order code or order function. |
| `EDI_SEGMENT_INVALID` | A required segment or field is missing, repeated, out of order or invalid, including a bad date, quantity, unit, line number or `CNT` count. |
| `EDI_LIMIT_EXCEEDED` | The byte or order-line limit is exceeded. |

```json
{"id":"parse_order","plugin":"industry.edifact.orders.parse","inputs":{"message":"edi_text"},
 "output":"order","params":{"profile":"d96a_basic"}}
```

`UNH+42+ORDERS:D:96A:UN'BGM+220+SYNTHETIC-ORDER+9'DTM+137:20261211:102'LIN+1++ITEM-001:SA'QTY+21:2.125:PCE'UNS+S'UNT+7+42'`
yields order `SYNTHETIC-ORDER` dated `2026-12-11`, with line 1 and
quantity `2.125 PCE`. Replacing `UNT+7` with `UNT+6` emits
`EDI_SYNTAX_INVALID`. [Run edifact_orders.py](../../examples/integrations/industry/edifact_orders.py)

## EDIFACT interchange syntax in Python

`chooong.datamorph_specialized.edifact.read_interchanges(chunks)` yields
one typed batch interchange at a time from decoded text chunks. Each
interchange carries its service advice, header, messages or functional groups,
and trailer. The reader handles printable separators, legacy control
separators for syntax 1–3, UNA overrides, escaped separators, composites,
omitted positions and syntax 4 repetitions. It checks UNZ, UNE and UNT
counts and their references. Decode UNOA and UNOB as ASCII and UNOC
through UNOL as ISO 8859-1, -2, -5, -7, -3, -4, -6, -8, -9 and -15
respectively. UNOY, UNOW and UNOX can be read as decoded Unicode text.
Use `chooong.datamorph_specialized.edifact_bytes.read_encoded_interchange(data)`
for one complete interchange as bytes. The ISO 646 bootstrap ends at S001.
Its fourth component (0133) can select a wire encoding from codes 1–8.
UTF-16 and UCS-4 use big-endian order unless a BOM declares the order.
UCS-2 rejects supplementary code points. A mutually agreed encoding
(`ZZZ`) must be decoded by the host before calling the text reader.

UNOW supports the ISO-IR UTF-8 switches, including the ISO/IEC 10646
implementation levels. UNOX also supports the ISO-IR UCS-2, UCS-4 and
UTF-16 switches, plus ISO 2022 designations and shifts. Built-in graphic
sets cover ISO 646, UNOC–UNOL ISO 8859, JIS X 0201/0208/0212, GB 2312 and
KS X 1001. Supply other registered graphic tables locally as
`graphic_sets=(Iso2022GraphicSet(registration, tail, positions, characters),)`.
`tail` is the part of the designation following the G-slot prefix,
`positions` is 94 or 96, and `characters` maps GL byte sequences to Unicode
characters. Pass an optional `revision` byte for a revised registration.
Unknown designations report `EDI_PROFILE_UNSUPPORTED`. Invalid encodings
and broken switches report `EDI_SYNTAX_INVALID`.
[ISO/UNECE character repertoires](https://service.gefeg.com/jwg1/Archive/cl/v4x/40215/cl1.htm)
· [0133 encoding codes](https://service.gefeg.com/jwg1/Archive/cl/v4x/40218/cl17.htm)
· [ISO-IR 196 registration](https://itscj.ipsj.or.jp/ir/196.pdf)
· [ISO/IEC 2022 designation and invocation](https://ecma-international.org/publications-and-standards/standards/ecma-35/)

`serialize_encoded_interchange(document)` writes bytes using the declared
repertoire. Read with `preserve_layout=True` to retain the original byte
sequence for an unchanged interchange, including its ISO 2022 designations.
After a change, the writer uses 0133 when specified. Otherwise UNOW and
UNOX use the UTF-8 code extension for non-ASCII text.

The default limits are 65,536 characters per segment and a maximum
of 16,777,216 characters and 100,000 segments per interchange, including
framing. The byte reader also limits input to 64 MiB. Increase the limits with
`EdifactLimits` when needed. Invalid syntax and unsupported syntax IDs
produce `EdifactError` without payload text. `serialize_interchange()`
yields text segments in wire order and preserves the element hierarchy
and literal data. Pass `preserve_layout=True` to `read_interchanges()`
when exact decoded-text round trips must retain CR/LF around segments and
interchanges. In that mode the reader consumes the line breaks after each
trailer before yielding the interchange.
[UNECE syntax rules](https://unece.org/trade/uncefact/unedifact/part-4-chapter-22-syntax-rules) ·
[Run edifact_interchange.py](../../examples/integrations/industry/edifact_interchange.py)

### Validate against the offline D.96A directory

Provision the original UNECE D.96A ZIP on the host. A [tagged source mirror](https://github.com/smooks/unedifact/blob/5d11e96017dfb63f6b049066817039665c530b5d/d96a/mapping/d96a.zip)
contains the release archive with its original README and audit statement.
The archive is subject to the [UNECE directory terms](https://service.unece.org/trade/untdid/license.htm).
Its expected SHA-256 is
`1f94c7663a48bbc99d48e93bab16ed2ee127fda73682e6f4c80363256cbcdcd2`.

`chooong.datamorph_specialized.edifact_directory.load_directory(path, version="96A")`
loads and verifies the local archive. `load_d96a(path)` is the D.96A shortcut.
Load it once and reuse the result.
`directory.messages` exposes the 125 published message types and their
segment usage, nested groups and cardinalities. `directory.validate(interchange)`
checks the structure, field requirements, representations and code values
listed in the archive. It checks dates, times and periods described by
element 2379, and takes the required UNS section marker from the message
table. CNT compares qualifiers 2 and 10 with LIN and CNI when the message
has those structures. INVOIC qualifier 4 counts invoice lines and IFTIAG
qualifier 16 counts equipment.

The directory applies message-specific requirements for document numbers
and header dates where the message description requires them. IFTIAG
changes and replacements require a header reference to the previous
message. INVRPT accepts the package count in the line's packing group.
ORDRSP and PRICAT require both parties in the header. REMADV uses one
settlement currency for its summary and identifies one settlement date.
The date restriction allows an exception for commercial disputes.
Message-specific field requirements report `EDI_DIRECTORY_MESSAGE_RULE_FAILED`.
The basic ORDERS plugin uses the same parser and grammar engine
with its narrower purchase-order profile. `DirectoryError` exposes the
error code and, when available, the failing segment and element identifiers.

Use the installer with a verified release archive obtained outside the
pipeline. The script checks the pinned byte length, digest and cross-references
between the directory tables. It emits the version and sorted message inventory
as JSON and atomically installs the original ZIP when given `--install-to`.
When adding support for a new UNECE release, review the source and license,
pin its digest, size, version and message count in `directory_releases()`'s
source table and verify that the archive layout and importer match that release.

```bash
python scripts/check_edifact_directory.py 96A /path/to/d96a.zip --install-to /srv/edifact
python examples/integrations/industry/edifact_directory.py /srv/edifact/96A/original.zip
```

CONTRL is a syntax service message. Use
`chooong.datamorph_specialized.edifact_contrl.validate_contrl(message)`
with a parsed `CONTRL:4:1:UN` message. It checks the ISO 9735-4 structure,
the exclusive group branches, service fields, reporting-level error
codes and acknowledgement dependencies.
[ISO 9735-4 service message](https://service.gefeg.com/jwg1/Files/v4-9735-4.pdf)

### Partner and industry profiles

Set `id`, `version`, `directory`, `message`, `source` and `rules` in a local
JSON profile. Record the agreement or implementation guide in `source`.
Optional `sender`, `receiver` and `association` bind the profile to the
business exchange. Passing a profile requires each message in the
interchange to match those conditions.

A field selector uses a segment tag and one-based `element` and `component`
positions, both defaulting to 1. `equals` filters that component by value.
`qualifier` filters occurrences by a different `qualifier_component`.
Rules can bound occurrences, require unique values, require a field when
another is present, bind a code list, or check an explicit count or sum
against values selected from other segments. Rules only act on fields present
in the message unless you require their presence with `occurrences` or
`required_with`.

For example, this buyer requires a contract reference and checks the item
number against its January assortment.

```json
{
  "id": "buyer-orders", "version": "2.1", "directory": "96A", "message": "ORDERS",
  "receiver": "BUYER", "source": "Procurement agreement 2.1",
  "rules": [
    {"kind": "occurrences", "field": {"segment": "RFF", "equals": "CT"}, "minimum": 1},
    {"kind": "codes", "field": {"segment": "LIN", "element": 3},
     "code_list": {"id": "buyer-skus", "version": "2026-01"}}
  ]
}
```

The code list JSON contains `id`, `version` and a list of `codes`.
`edifact_profiles.load_code_list(path, sha256=expected_digest)` verifies
the local payload against the host's record of its SHA-256.
`edifact_profiles.load_profile(path, code_lists=(codes,))` binds the exact
versions. Supply the returned profile to `directory.validate(document, profile=profile)`.

### EDIFACT pipeline steps

Set `PluginRegistry.with_core(edifact_directory=directory, edifact_profile=profile)`
and pass the registry to `Pipeline`. Omit `edifact_profile` to apply the
directory rules alone. Set `execution.allow_python_batch=true`.

| Step | Parameters and result |
| --- | --- |
| `industry.edifact.extract` | `field` selects a component. Returns its nonempty values, in wire order, as `List(String)`. No match produces an empty list. |
| `industry.edifact.transform` | `replacements` contains 1–32 entries with a `field` selector and a replacement `value`. Applies replacements in order and returns escaped interchange text. Both the input and the result must pass directory and profile validation. |

Both steps take decoded `message: String`, propagate null and accept an optional
`max_message_bytes` from 1 to 65,536 (default 65,536). The limit also applies to
transform output. Syntax, directory and profile errors use the pipeline's normal
error channel with no EDIFACT payload in diagnostics.

```bash
python examples/integrations/industry/edifact_pipeline.py /srv/edifact/96A/original.zip
```

## industry.xml.validate

Map required `document: String` to one XML document per row. The output is
the original XML `String` on success. Required `profile` accepts
`ubl_order_2_1` for orders only and `ubl_2_1` for all 65 UBL 2.1 document
types. With either profile the validator selects a normative XSD from the
bundled OASIS catalog using the root name and namespace. Prefix spelling
does not affect selection. When present, `cbc:UBLVersionID` must equal
`2.1`. The catalog resolves schema imports offline. UBL XSD validation
covers document structure and types. Peppol, XRechnung and ZUGFeRD/Factur-X
require separate business rules and, where applicable, container validation.
[OASIS UBL 2.1 schemas](https://docs.oasis-open.org/ubl/os-UBL-2.1/UBL-2.1.html#S-UBL-2.1-SCHEMAS) ·
[Bundled schema notices](../../licenses/NOTICE-UBL-2.1.txt)

The Python function
`chooong.datamorph_specialized.ubl.ubl_document_types()` lists every
supported expanded root name and schema path. To rebuild the bundled
catalog from the upstream release ZIP, run
`python scripts/bundle_ubl.py /path/to/UBL-2.1.zip`.
The script checks the release hash before copying the normative XSDs
unchanged.

Both plugins parse UTF-8 with external resources disabled, including entity
resolution. These optional integer limits start at 1 and default to their
respective maxima:

| Parameter | Default and maximum |
| --- | --- |
| `max_document_bytes` | 65,536 UTF-8 bytes |
| `max_depth` | 32 levels, counting the root as one |
| `max_elements` | 4,096 elements |
| `max_lines` | 500 direct OrderLine elements |

A null document yields null. Both plugins can emit:

- `XML_SYNTAX_INVALID` for an empty string, malformed XML or a forbidden DOCTYPE.
- `XML_PROFILE_MISMATCH` for a different root name/namespace or explicit UBL version.
- `XML_SCHEMA_INVALID` when the document violates the bundled XSD.
- `XML_LIMIT_EXCEEDED` when a configured limit or an XML parser resource limit is exceeded.

```json
{"id":"check_order","plugin":"industry.xml.validate","inputs":{"document":"xml"},
 "output":"checked_xml","params":{"profile":"ubl_order_2_1"}}
```

The fixture's valid UBL Order with ID `00042` is returned as unchanged text.
An unnamespaced, well-formed `<Order/>` emits `XML_PROFILE_MISMATCH`.
[Run xml_validate.py with a complete UBL Order](../../examples/integrations/industry/xml_validate.py)

## industry.xml.extract

Map required `document: String` to one UTF-8 XML document per row. Use
`profile: "ubl_order_2_1"` and the same optional
[XML limits](#industryxmlvalidate). The output `Struct` contains
`order_id: String` from `cbc:ID`, `issue_date: Date` from `cbc:IssueDate`,
and `lines: List(Struct)` in document order from `cac:OrderLine/cac:LineItem`.

Each line has `line_id: String` from `cbc:ID`, `seller_item_id: String`
from `cac:Item/cac:SellersItemIdentification/cbc:ID`, `quantity: Decimal(18,3)`
from `cbc:Quantity`, and nullable `unit: String` from its `unitCode`
attribute. IDs preserve leading zeros, are nonblank, have up to 100
characters and permit no outer whitespace. Line IDs must be unique.
The date must be a real Gregorian `YYYY-MM-DD`; quantity is positive with
at most 15 integer and 3 fractional digits (no rounding). A present unit
must have 1–3 uppercase ASCII letters or digits. Use Parquet or NDJSON
for nested output.

A null yields null. The extractor checks the profile and limits, reads the
selected fields, then validates the XSD. It emits the first applicable
failure (one event per document). In addition to
[`XML_SYNTAX_INVALID`, `XML_PROFILE_MISMATCH`, `XML_LIMIT_EXCEEDED` and `XML_SCHEMA_INVALID`](#industryxmlvalidate),
the extraction checks emit:

- `XML_FIELD_REQUIRED` when a required selected element is missing or has
  blank text, or the document has no order line.
- `XML_FIELD_AMBIGUOUS` when a selected singleton element or a line ID is repeated.
- `XML_SCHEMA_INVALID` also covers a selected field failing the stricter
  extraction rules for IDs, dates, quantities or unit codes.

```json
{"id":"extract_order","plugin":"industry.xml.extract","inputs":{"document":"xml"},
 "output":"order","params":{"profile":"ubl_order_2_1"}}
```

The fixture yields `order_id: "00042"`, date `2026-12-11` and a line with
ID `001`, seller item `SKU-01` and `2.125 C62`. Removing the seller item ID
emits `XML_FIELD_REQUIRED`. [Run xml_extract.py](../../examples/integrations/industry/xml_extract.py)


## General XML in Python

The `chooong.datamorph_specialized.xml` module provides the following
functions for XML outside the UBL order profile.

- `parse_xml(data, limits=...)` parses one byte document using its declared
  encoding. The default limits are 8 MiB, 64 levels and 65,536 elements.
- `compile_xsd(main, schemas)` builds a validator from trusted XSD bytes
  supplied in a local catalog. Include and import paths must resolve to
  catalog entries. Use the resulting XMLSchema's `validate(root)` method.
- `select_xml(root, path, namespaces=...)` accepts relative XPath with named
  child paths, an optional leading `.//` and optional final `/text()` or
  `/@name`. It returns matches in document order. Prefixes use the supplied
  namespace mapping. This subset excludes arbitrary XPath expressions.
- `iter_xml_children(stream, limits=...)` yields each direct child of a
  container from a binary stream. It discards processed children and limits
  the bytes read between records, including framing and read-ahead. Complete
  the iteration before publishing results because malformed trailing XML
  fails the stream even if previous children were valid.
- `compile_schematron(data, phase=...)` compiles trusted standalone ISO
  Schematron with the XPath 1.0 query binding. Call `validate(root)` on the
  compiled rules to evaluate assertions. External includes and XSLT I/O
  are disabled. This layer is independent of XSD validation.
- `serialize_xml(root)` writes a parsed or generated lxml element as a
  standalone UTF-8 document.

DOCTYPEs and external resource resolution are blocked during document
parsing. Size or syntax failures report an `XmlError` code.
[Run xml_documents.py](../../examples/integrations/industry/xml_documents.py)

## Offline invoice profiles

Use the explicit Python `InvoiceValidator` when you need invoice business
rules or Factur-X PDF validation. It uses versioned files provisioned on
the host and verifies each file against the pinned size and SHA-256
before reading its rules or launching Java. Validation and package
installation run offline. Store the release files separately under an
application-controlled directory. The regular XML plugins still use
their bundled OASIS XSDs.

| Profile | Accepted formats | Required local release files |
| --- | --- | --- |
| `xrechnung` | UBL 2.1 and CII D16B XML | [KoSIT validator 1.6.3](https://github.com/itplr-kosit/validator/releases/tag/v1.6.3) and [XRechnung 3.0.2 rules dated 2026-08-31](https://github.com/itplr-kosit/validator-configuration-xrechnung/releases/tag/v2026-08-31) |
| `peppol_bis_billing` | UBL 2.1 Invoice and CreditNote XML | [KoSIT validator 1.6.3](https://github.com/itplr-kosit/validator/releases/tag/v1.6.3) and [KoSIT Peppol BIS Billing 3.0.21 rules](https://github.com/itplr-kosit/validator-configuration-bis/releases/tag/release-3.0.21) |
| `factur_x_zugferd` | Factur-X/ZUGFeRD 2 CII XML and hybrid PDF | [Mustang CLI 2.27.0](https://github.com/ZUGFeRD/mustangproject/releases/tag/core-2.27.0), which includes its Factur-X/ZUGFeRD 2.6 rules and PDF/A validator |

Keep the KoSIT configuration ZIP files intact. Call
`chooong.datamorph_specialized.invoice.invoice_rule_packs()` for exact
release filenames, sizes and digests. The profile engine requires a
locally installed Java 17 executable and is invoked in a temporary
directory without opening a service port. Each invocation has a 256 MiB
Java heap limit and a 30-second process timeout by default. XML inputs
are limited to 8 MiB and PDF inputs to 16 MiB. The input XML is parsed
with DTD and external resolution disabled before Java receives it.

```bash
python examples/integrations/industry/invoice_profiles.py xrechnung invoice.xml --assets /path/to/rule-files
python examples/integrations/industry/invoice_profiles.py factur_x_zugferd invoice.pdf --assets /path/to/rule-files
```

`InvoiceValidator.validate(data, profile=..., format=...)` returns a typed
verdict and the rule-pack version. KoSIT rejections include available
business-rule IDs. Report text and invoice contents stay out of the
return value. A missing, altered or failed validator raises
`InvoiceValidatorError`. PDF validation requires a valid PDF part and
a valid embedded invoice from the selected Factur-X/ZUGFeRD family.
