# Tax, Geo and Industry plugins

The `chooong.datamorph-specialized` wheel adds tax, geospatial, UN/EDIFACT
and UBL Order XML operations. Install it alongside the matching version of
`chooong.datamorph`.

```bash
uv build --wheel --out-dir dist/specialized integrations/tax-geo-industry
uv pip install dist/specialized/chooong_datamorph_specialized-*.whl
```

The host approves each ID when creating its registry. Pass the resulting
registry to `Pipeline(config, registry=registry)`.

```python
from chooong.datamorph.plugins import PluginRegistry

registry = PluginRegistry.with_core(
    allowed_external_ids={"tax.vat.validate", "geo.geojson.point"}
)
```

Set `execution.allow_python_batch=true` for local VAT, EDIFACT and XML steps.
Geo and VIES replay use native expressions. All plugins preserve row order,
propagate nulls and use the pipeline error channel. [Row diagnostics](pipelines.md#reject-individual-rows)

## Tax

`tax.vat.validate` takes `value: String`, returns the input unchanged and
accepts empty `params`. Supply the full canonical VAT ID in uppercase ASCII
with its country prefix, national body and any leading zeros. Greece uses
`EL` and Northern Ireland uses `XI`. The plugin covers the 27 EU countries
and `XI`.

| Code | Condition |
| --- | --- |
| `VAT_FORMAT_INVALID` | Input has a malformed prefix, invalid characters, the wrong national length or a noncanonical national structure. |
| `VAT_COUNTRY_UNSUPPORTED` | The otherwise syntactically valid input has a prefix outside the supported list. |
| `VAT_CHECKSUM_INVALID` | The applicable national checksum fails. |

The plugin uses [python-stdnum 2.2](https://arthurdejong.org/python-stdnum/doc/2.2/stdnum.eu.vat)
for national format and checksum rules. It is installed as a separate pure
Python dependency under LGPL 2.1 or later. [European Commission VAT identification numbers](https://taxation-customs.ec.europa.eu/taxation/vat/vat-directive/vat-identification-numbers_en)

### VIES registration status

Call `chooong.datamorph_specialized.vies.check_vat(value)` from your data
preparation code to submit one uppercase VAT ID to the European Commission
over HTTPS. The default socket timeout is 10 seconds, configurable up to 30.
The client uses the Certifi CA bundle by default. `SSL_CERT_FILE` or
`SSL_CERT_DIR` selects Python's configured trust store. The client limits the
response to 64 KiB and makes one attempt per call. It retains the VAT ID,
result and VIES request date, and discards returned trader names and addresses.
Service faults, transport issues and unexpected responses return `unavailable`
with a failure code. A definitive negative response returns `invalid`.
[European Commission VIES](https://europa.eu/youreurope/business/finance-and-tax/vat/check-vat-number-vies/index_en.htm) · [Service contract (WSDL)](https://ec.europa.eu/taxation_customs/vies/services/checkVatService.wsdl) · [Certifi](https://pypi.org/project/certifi/)

For a synthetic live check, pass `environment=ViesEnvironment.TEST` with one
of the documented test numbers, such as `DE100`, `DE200` or `DE301`.
The returned status and date refer to that request. [Test service contract (WSDL)](https://ec.europa.eu/taxation_customs/vies/services/checkVatTestService.wsdl)

Pass the saved results to `tax.vat.vies.validate` via `params.snapshot`.
Choose a version identifier and an `environment` (`production` or `test`)
and supply up to 16,384 unique entries with `value`, `status` and
`request_date` in `YYYY-MM-DD` form for definitive results. An unavailable
entry has a null or omitted date. `ViesCheck.to_snapshot_entry()` supplies
the entry fields for serialization. Select one result per VAT ID when you
record or update the snapshot. For example, a test snapshot can contain:

```json
{
  "version": "example-1",
  "environment": "test",
  "entries": [
    {"value": "DE100", "status": "valid", "request_date": "2026-12-11"},
    {"value": "DE200", "status": "invalid", "request_date": "2026-12-11"},
    {"value": "DE301", "status": "unavailable"}
  ]
}
```

The plugin reads `value: String`. A positive match produces a `Struct` with
`vat_id: String`, `request_date: Date`, `snapshot_version: String` and
`environment: String`. The pipeline reads only the supplied snapshot, so a
rerun uses the same evidence.

| Code | Condition |
| --- | --- |
| `VIES_INVALID` | VIES explicitly reported the ID as invalid. |
| `VIES_UNAVAILABLE` | The recorded lookup returned no definitive response. |
| `VIES_NOT_CHECKED` | The snapshot contains no entry for the ID. |

## Geo

All coordinate roles accept `Float64` WGS 84 decimal degrees and all three
plugins accept empty `params`. Longitude ranges from −180 to 180 and
latitude from −90 to 90, inclusive. If any role is null, the entire result
is null. Each invalid axis produces one issue and names the source column.
NaN or infinity reports `GEO_COORDINATE_INVALID`. A finite value outside
the permitted range reports `GEO_COORDINATE_OUT_OF_RANGE`.

| Plugin | Input roles | Output |
| --- | --- | --- |
| `geo.coordinates.validate` | `longitude`, `latitude` | `Struct` with `longitude: Float64` and `latitude: Float64`. |
| `geo.distance.haversine` | `from_lon`, `from_lat`, `to_lon`, `to_lat` | Shortest spherical distance in metres as `Float64`. |
| `geo.geojson.point` | `longitude`, `latitude` | GeoJSON geometry as `String` with `type: "Point"` and `coordinates: [longitude, latitude]`. |

The distance uses a mean Earth radius of 6,371,008.8 metres. Identical points
return zero, including equivalent meridians at the antimeridian and
equivalent positions at a pole. Tests compare spherical reference angles
to within (10^{-7}) metre. The GeoJSON coordinate order follows RFC 7946.
[NGA Earth radius](https://msi.nga.mil/api/publications/download?key=16693975%2FSFH00000%2FBowditch_Vol_2_LoRes_2019.pdf#page=250) · [RFC 7946](https://www.rfc-editor.org/rfc/rfc7946.html#section-3.1.1)

### Reproject coordinates

`geo.coordinates.transform` takes `x: Float64` and `y: Float64` and returns
`Struct{x: Float64, y: Float64}`. It supports both directions between
EPSG:4326 and EPSG:3857. Set `params.source` and `params.target` with explicit
`crs`, `axis_order` and `unit` fields. `x` is the first configured axis and
`y` is the second, independently for input and output.

| CRS | Axis orders | Unit |
| --- | --- | --- |
| `EPSG:4326` | `longitude_latitude`, `latitude_longitude` | `degree` |
| `EPSG:3857` | `easting_northing`, `northing_easting` | `metre` |

Longitude is limited to ±180° and latitude to ±85.06°, inclusive. For
projected inputs the corresponding easting and northing bounds apply.
Both directions use EPSG method 1024 with the WGS 84 semi-major axis of
6,378,137 metres, compiled as native Polars expressions. They run locally
without projection grids or runtime CRS lookups. The forward test uses
the published EPSG control point with a tolerance of 0.01 metre. The
plugin reports a finite axis outside the area as `GEO_COORDINATE_OUT_OF_RANGE`
and a non-finite one as `GEO_COORDINATE_INVALID`.
[IOGP Guidance Note 7-2](https://www.iogp.org/wp-content/uploads/2019/09/373-07-02.pdf#page=44) · [EPSG method 1024 worked example](https://epsg.io/1024-method)

## Industry

`industry.edifact.orders.parse` reads one standalone ORDERS message per
input row in the `message: String` role. Set
`params.profile: "d96a_basic"` to select the DataMorph profile of
UN/EDIFACT ORDERS D.96A. The profile uses a fixed sequence and supports
original purchase orders. Source preparation supplies one `UNH` through
`UNT` message per DataMorph row. [UN/EDIFACT D.96A ORDERS](https://service.unece.org/trade/untdid/d96a/trmd/orders_t.htm)

| Segment | Profile rule |
| --- | --- |
| `UNA` | Optional service string advice at the start. Defaults to `UNA:+.? '`. The component, element, release and segment characters must be distinct printable ASCII punctuation. The decimal mark is dot or comma and the reserved character is a space. |
| `UNH` | One message reference (up to 14 characters) and `ORDERS:D:96A:UN`. |
| `BGM` | `220`, the order number (up to 35 characters) and function `9` for an original order. |
| `DTM` | One document date in `137:YYYYMMDD:102` format. |
| `LIN` | A unique positive line number of up to six digits, an empty second element and the item code with qualifier `BP`, `SA` or `EN`. Item codes contain up to 35 characters. |
| `QTY` | Immediately after each `LIN`. Qualifier `21`, a positive quantity with up to 15 integer and 3 fractional digits and an optional 1–3 character alphanumeric unit code. |
| `UNS` | `S` starts the summary after at least one line. An optional `CNT` with qualifier `2` states the number of lines. |
| `UNT` | The inclusive segment count from `UNH` to `UNT` and the matching message reference. |

The parser accepts printable ASCII and CR/LF between segments. The release
character quotes component, element, segment or release characters.
Identifiers preserve their text, including leading zeroes, and require
nonblank contents without outer spaces. Line numbers are parsed as integers.

The plugin writes a `Struct` with `message_reference: String`,
`order_number: String`, `order_date: Date` and a list of line structs.
Each line contains `line_number: UInt32`, `item_code: String`,
`item_qualifier: String`, `quantity: Decimal(18,3)` and nullable
`unit: String`. Use Parquet for the nested output.

| Code | Condition |
| --- | --- |
| `EDI_SYNTAX_INVALID` | Invalid characters, service advice, escape sequence, segment framing or message trailer. |
| `EDI_PROFILE_UNSUPPORTED` | Unsupported message identifier, segment or order function. |
| `EDI_SEGMENT_INVALID` | Missing, repeated, out-of-order or invalid profile data. |
| `EDI_LIMIT_EXCEEDED` | The message exceeds the configured UTF-8 byte limit or line count. |

The maximum defaults are 65,536 bytes per message and 500 lines. Parameters
`max_message_bytes` and `max_lines` can set lower positive limits. The adapter
checks byte lengths before copying strings to Python and converts at most
128 rows at a time into Python objects. Polars still buffers input batches and
typed results according to the execution configuration.

### UBL 2.1 Order XML

`industry.xml.validate` and `industry.xml.extract` take one UTF-8 XML document
per `document: String` input row. Set `params.profile` to `ubl_order_2_1`.
The plugins check the expanded name of `Order` and require `cbc:UBLVersionID`
to be `2.1` when present. Prefix spelling is independent of namespace identity.
The XSD validator uses the UBL 2.1 Order runtime schema and the original
transitive XSD files bundled in the wheel. The check covers XSD structure and
data types. Each partner can apply its business rules downstream.
[OASIS UBL 2.1 Order](https://docs.oasis-open.org/ubl/os-UBL-2.1/UBL-2.1.html#S-ORDER) · [Schema validator](https://lxml.de/6.2/validation.html#xmlschema)

The validator returns the original XML string. The extractor reads the direct
`cbc:ID`, `cbc:IssueDate` and `cac:OrderLine/cac:LineItem` elements. The result
is a `Struct` with `order_id: String`, `issue_date: Date` and `lines: List(Struct)`.
Each line has `line_id: String`, `seller_item_id: String` from
`cac:Item/cac:SellersItemIdentification/cbc:ID`, `quantity: Decimal(18,3)`
and a nullable `unit: String` from `cbc:Quantity/@unitCode`. Identifiers
preserve leading zeroes, have at most 100 characters and must contain
nonblank text without outer whitespace. Line IDs must be unique within an
order. Dates use `YYYY-MM-DD`. Quantities are positive with up to 15 integer
and 3 fractional digits. If present, the unit uses 1–3 uppercase ASCII
letters or digits. Use Parquet for the extracted structure.

| Code | Condition |
| --- | --- |
| `XML_SYNTAX_INVALID` | Empty or malformed XML or a forbidden DOCTYPE declaration. |
| `XML_PROFILE_MISMATCH` | Document root, namespace or explicit UBL version differs from the profile. |
| `XML_SCHEMA_INVALID` | Document violates the XSD or the extractor's field types. |
| `XML_FIELD_REQUIRED` | The extractor encountered a missing or blank required field. |
| `XML_FIELD_AMBIGUOUS` | The extractor encountered repeated singleton fields or line IDs. |
| `XML_LIMIT_EXCEEDED` | The document exceeds the configured byte, depth, element or order-line limit. |

The default caps are 65,536 UTF-8 bytes, 32 nesting levels, 4,096 elements
and 500 order lines per document. `max_document_bytes`, `max_depth`,
`max_elements` and `max_lines` can set lower positive caps. Byte length
is checked before copying text to Python. XML parsing rejects DOCTYPE,
disables external entity resolution and resolves schema imports from the
bundled catalog. Schema hints, URLs and paths in input documents are inert.
The pinned lxml wheel provides XSD validation. It is installed separately
under BSD-3-Clause and includes upstream native dependency notices.
[lxml distribution](https://pypi.org/project/lxml/6.2.1/)

Geo, Tax and Industry omit raw coordinate values, VAT IDs and documents from
diagnostics even with raw-value capture enabled. XML, EDIFACT and local VAT
events identify the source record and step through the batch error channel.

[Standalone examples](https://github.com/chooong-group/chooong.datamorph/blob/main/examples/README.md#tax-geo-and-industry-plugins)
show the pipeline, expected output and diagnostic file for each plugin.
