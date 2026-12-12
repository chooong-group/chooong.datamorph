# Tax, Geo and Industry plugins

Package `chooong.datamorph-specialized`

| Plugin ID | Input roles → output | Rules and diagnostics |
| --- | --- | --- |
| `tax.vat.validate` | `value: String → String` | Checks canonical EU and Northern Ireland VAT format and national checksum. Codes `VAT_FORMAT_INVALID`, `VAT_COUNTRY_UNSUPPORTED`, `VAT_CHECKSUM_INVALID`. |
| `tax.vat.vies.validate` | `value: String → Struct` | Replays a versioned VIES snapshot by exact VAT ID. A valid match yields `vat_id`, `request_date: Date`, `snapshot_version` and `environment`. Codes `VIES_INVALID`, `VIES_UNAVAILABLE`, `VIES_NOT_CHECKED`. |
| `geo.coordinates.validate` | `longitude`, `latitude` as `Float64 → Struct` | Checks degree ranges and finite values. Returns both coordinates. |
| `geo.distance.haversine` | `from_lon`, `from_lat`, `to_lon`, `to_lat` as `Float64 → Float64` | Returns spherical distance in metres. Supports crossings of the antimeridian. |
| `geo.geojson.point` | `longitude`, `latitude` as `Float64 → String` | Emits a GeoJSON Point with `[longitude, latitude]`. |
| `geo.coordinates.transform` | `x`, `y` as `Float64 → Struct{x: Float64, y: Float64}` | Projects between `EPSG:4326` and `EPSG:3857` in either direction. Specify `source` and `target` with `crs`, `axis_order` and `unit`. |
| `industry.edifact.orders.parse` | `message: String → Struct` | Reads profile `d96a_basic`. Returns `message_reference`, `order_number`, `order_date: Date` and typed `lines` with `quantity: Decimal(18,3)`. Codes `EDI_SYNTAX_INVALID`, `EDI_PROFILE_UNSUPPORTED`, `EDI_SEGMENT_INVALID`, `EDI_LIMIT_EXCEEDED`. |
| `industry.xml.validate` | `document: String → String` | Validates profile `ubl_order_2_1` with the local XSD and returns the original XML. Codes `XML_SYNTAX_INVALID`, `XML_PROFILE_MISMATCH`, `XML_SCHEMA_INVALID`, `XML_LIMIT_EXCEEDED`. |
| `industry.xml.extract` | `document: String → Struct` | Checks that profile and returns `order_id`, `issue_date: Date` and `lines` with `line_id`, `seller_item_id`, `quantity: Decimal(18,3)` and nullable `unit`. Also reports `XML_FIELD_REQUIRED` and `XML_FIELD_AMBIGUOUS`. |

Geo plugins report `GEO_COORDINATE_INVALID` for NaN or infinity and
`GEO_COORDINATE_OUT_OF_RANGE` for finite coordinates outside the applicable
range. Each error identifies the axis column. Row diagnostics omit raw data.

## Run from the checkout

```bash
uv sync --frozen
uv build --wheel --out-dir dist/specialized integrations/tax-geo-industry
uv pip install --no-deps dist/specialized/chooong_datamorph_specialized-*.whl
```

Approve IDs with `PluginRegistry.with_core(allowed_external_ids={...})` and
pass the registry to `Pipeline(config, registry=registry)`. Enable
`execution.allow_python_batch` for `tax.vat.validate` and the Industry
plugins. Use Parquet for structured output. An XML input row contains one
UTF-8 document up to 64 KiB, 32 levels, 4,096 elements and 500 order lines.
The XML parser rejects DOCTYPE and resolves XSD imports from its packaged catalog.

Call `chooong.datamorph_specialized.vies.check_vat(value)` explicitly before
running the pipeline to send one VAT ID to the official service over HTTPS.
Save the reply in `params.snapshot` with `version`, `environment` and `entries`.
A definitive entry includes `value`, `status` and `request_date`. A service
failure produces `unavailable` and has no request date. Running the pipeline
with the saved snapshot requires no network access.

## Extract a UBL order from an XML column

Save this as `example.py` and run `uv run --frozen --no-sync python example.py`.

```python
from pathlib import Path
from tempfile import TemporaryDirectory

import polars as pl

from chooong.datamorph import Pipeline, PipelineConfig
from chooong.datamorph.plugins import PluginRegistry, Step

order = """<Order xmlns="urn:oasis:names:specification:ubl:schema:xsd:Order-2"
       xmlns:cbc="urn:oasis:names:specification:ubl:schema:xsd:CommonBasicComponents-2"
       xmlns:cac="urn:oasis:names:specification:ubl:schema:xsd:CommonAggregateComponents-2">
  <cbc:UBLVersionID>2.1</cbc:UBLVersionID>
  <cbc:ID>00042</cbc:ID><cbc:IssueDate>2026-12-11</cbc:IssueDate>
  <cac:BuyerCustomerParty/><cac:SellerSupplierParty/>
  <cac:OrderLine><cac:LineItem>
    <cbc:ID>001</cbc:ID><cbc:Quantity unitCode="C62">2.125</cbc:Quantity>
    <cac:Item><cac:SellersItemIdentification><cbc:ID>SKU-01</cbc:ID>
      </cac:SellersItemIdentification></cac:Item>
  </cac:LineItem></cac:OrderLine>
</Order>"""

plugin_id = "industry.xml.extract"
registry = PluginRegistry.with_core(allowed_external_ids={plugin_id})

with TemporaryDirectory() as directory:
    source = Path(directory) / "input.parquet"
    target = Path(directory) / "output.parquet"
    pl.DataFrame({"document": [order, "<Order"]}).write_parquet(source)

    step = Step(
        id="parsed_order",
        plugin=plugin_id,
        inputs={"document": "document"},
        output="parsed_order",
        params={"profile": "ubl_order_2_1"},
    )
    config = PipelineConfig.model_validate(
        {
            "schema_version": 1,
            "source": {"format": "parquet", "path": source},
            "steps": [step],
            "sink": {"format": "parquet", "path": target},
            "error_handling": {"action": "reject_row"},
            "execution": {"allow_python_batch": True},
        }
    )
    report = Pipeline(config, registry=registry).compile().run()
    parsed = pl.read_parquet(report.output_file)["parsed_order"][0]
    print("Order:", parsed["order_id"], parsed["issue_date"])
    for line in parsed["lines"]:
        print("Item:", line["seller_item_id"], line["quantity"], line["unit"])
    print(
        "Errors by code:", {str(code): count for code, count in report.error_counts_by_code.items()}
    )
```

Expected output

```text
Order: 00042 2026-12-11
Item: SKU-01 2.125 C62
Errors by code: {'XML_SYNTAX_INVALID': 1}
```

## Standalone examples

| Script | Result and diagnostics |
| --- | --- |
| [Local VAT](../../examples/integrations/tax/vat_validate.py) | Valid `DE` and `EL` IDs pass through. A changed digit reports `VAT_CHECKSUM_INVALID`. |
| [VIES](../../examples/integrations/tax/vies_validate.py) | The `DE100` test fixture returns a dated positive match. `DE200`, `DE301` and the missing ID exercise the three separate codes. `--live-test` contacts the EU test service with the documented synthetic IDs. |
| [Coordinate validation](../../examples/integrations/geo/coordinates_validate.py) | `(13.4, 52.5)` passes. Longitude `181` reports `GEO_COORDINATE_OUT_OF_RANGE`. |
| [Distance](../../examples/integrations/geo/distance_haversine.py) | `179°E` to `179°W` along the equator is about `222,390 m`. Latitude `91` is rejected. |
| [GeoJSON](../../examples/integrations/geo/geojson_point.py) | Produces a Point with coordinates `[13.4, 52.5]`. Latitude `92` is rejected. |
| [Reprojection](../../examples/integrations/geo/coordinates_transform.py) | `(13.4°, 52.5°)` becomes about `(1491681.177, 6891041.724)` metres. Latitude `86` is rejected. |
| [EDIFACT](../../examples/integrations/industry/edifact_orders.py) | `SYNTHETIC-ORDER` has one line with `2.125 PCE`. A wrong segment count reports `EDI_SYNTAX_INVALID`. |
| [XML validation](../../examples/integrations/industry/xml_validate.py) | The valid input is returned byte-for-byte as text. A truncated document reports `XML_SYNTAX_INVALID`. |
| [XML extraction](../../examples/integrations/industry/xml_extract.py) | Order `00042` has one line with `2.125 C62`. A missing order ID reports `XML_FIELD_REQUIRED`. |

See the [profile reference](../../docs/specialized-plugins.md) and
[third-party schema notices](NOTICE-UBL-2.1.txt).
