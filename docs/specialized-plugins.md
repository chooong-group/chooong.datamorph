# P2 specialized plugins

The `chooong.datamorph-specialized` wheel adds offline tax, geospatial and
UN/EDIFACT operations. Install it alongside the matching version of
`chooong.datamorph`.

```bash
uv build --wheel --out-dir dist/specialized integrations/p2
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

Set `execution.allow_python_batch=true` for VAT and EDIFACT steps. Geo steps
use native expressions. All five plugins preserve row order and propagate
nulls. They use the [pipeline error channel](pipelines.md#reject-individual-rows).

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
Python dependency under LGPL 2.1 or later. Checking registration status
requires a separate VIES lookup. [European Commission VAT identification numbers](https://taxation-customs.ec.europa.eu/taxation/vat/vat-directive/vat-identification-numbers_en) · [VIES](https://europa.eu/youreurope/business/finance-and-tax/vat/check-vat-number-vies/index_en.htm)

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

Geo, Tax and Industry omit raw coordinate values, VAT IDs and messages from
diagnostics even with raw-value capture enabled. VAT and EDIFACT events
identify the source record and pipeline step through the batch error channel.

[Standalone examples](https://github.com/chooong-group/chooong.datamorph/blob/main/examples/README.md#p2-specialized-plugins)
show the pipeline, expected output and diagnostic file for each plugin.
