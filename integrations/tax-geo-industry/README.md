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

Approve IDs with `PluginRegistry.with_core(allowed_external_ids={...}, trusted_distributions={"chooong.datamorph-specialized": "0.1.0"})` and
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

## Examples

Copy any Python block to `example.py` and run `uv run --frozen --no-sync python example.py`.

| Plugin ID | Example | Script |
| --- | --- | --- |
| `tax.vat.validate` | [Local VAT](#local-vat) | [`vat_validate.py`](../../examples/integrations/tax/vat_validate.py) |
| `tax.vat.vies.validate` | [VIES](#vies) | [`vies_validate.py`](../../examples/integrations/tax/vies_validate.py) |
| `geo.coordinates.validate` | [Coordinate validation](#coordinate-validation) | [`coordinates_validate.py`](../../examples/integrations/geo/coordinates_validate.py) |
| `geo.distance.haversine` | [Distance](#distance) | [`distance_haversine.py`](../../examples/integrations/geo/distance_haversine.py) |
| `geo.geojson.point` | [GeoJSON](#geojson) | [`geojson_point.py`](../../examples/integrations/geo/geojson_point.py) |
| `geo.coordinates.transform` | [Reprojection](#reprojection) | [`coordinates_transform.py`](../../examples/integrations/geo/coordinates_transform.py) |
| `industry.edifact.orders.parse` | [EDIFACT](#edifact) | [`edifact_orders.py`](../../examples/integrations/industry/edifact_orders.py) |
| `industry.xml.validate` | [XML validation](#xml-validation) | [`xml_validate.py`](../../examples/integrations/industry/xml_validate.py) |
| `industry.xml.extract` | [XML extraction](#xml-extraction) | [`xml_extract.py`](../../examples/integrations/industry/xml_extract.py) |

### Local VAT

<details>
<summary>Python and expected output</summary>

```python
from pathlib import Path
from tempfile import TemporaryDirectory

import polars as pl

from chooong.datamorph import Pipeline, PipelineConfig
from chooong.datamorph.plugins import PluginRegistry

source = pl.DataFrame({"value": ["DE136695976", "DE136695977", "EL123456783", None]})
plugin_id = "tax.vat.validate"
step = {
    "id": "vat_validate",
    "plugin": plugin_id,
    "inputs": {"value": "value"},
    "output": "vat_id",
}

with TemporaryDirectory() as directory:
    input_file = Path(directory) / "input.parquet"
    output_file = Path(directory) / "output.parquet"
    source.write_parquet(input_file)
    config = PipelineConfig.model_validate(
        {
            "schema_version": 1,
            "source": {"format": "parquet", "path": input_file},
            "steps": [step],
            "sink": {"format": "parquet", "path": output_file},
            "error_handling": {"action": "reject_row"},
            "execution": {"allow_python_batch": True},
        }
    )
    registry = PluginRegistry.with_core(
        allowed_external_ids={plugin_id},
        trusted_distributions={"chooong.datamorph-specialized": "0.1.0"},
    )
    report = Pipeline(config, registry=registry).compile().run()
    print(pl.read_parquet(report.output_file)["vat_id"].to_list())
    errors = {str(code): count for code, count in sorted(report.error_counts_by_code.items())}
    print("Errors by code:", errors)
```

Expected output

```text
['DE136695976', 'EL123456783', None]
Errors by code: {'VAT_CHECKSUM_INVALID': 1}
```

</details>

### VIES

<details>
<summary>Python and expected output</summary>

```python
from pathlib import Path
from tempfile import TemporaryDirectory

import polars as pl

from chooong.datamorph import Pipeline, PipelineConfig
from chooong.datamorph.plugins import PluginRegistry

source = pl.DataFrame({"vat": ["DE100", "DE200", "DE301", "DE500"]})
plugin_id = "tax.vat.vies.validate"
step = {
    "id": "vies_validate",
    "plugin": plugin_id,
    "inputs": {"value": "vat"},
    "output": "vies_evidence",
    "params": {
        "snapshot": {
            "version": "example-fixture-1",
            "environment": "test",
            "entries": [
                {"value": "DE100", "status": "valid", "request_date": "2026-12-11"},
                {"value": "DE200", "status": "invalid", "request_date": "2026-12-11"},
                {"value": "DE301", "status": "unavailable"},
            ],
        }
    },
}

with TemporaryDirectory() as directory:
    input_file = Path(directory) / "input.parquet"
    output_file = Path(directory) / "output.parquet"
    source.write_parquet(input_file)
    config = PipelineConfig.model_validate(
        {
            "schema_version": 1,
            "source": {"format": "parquet", "path": input_file},
            "steps": [step],
            "sink": {"format": "parquet", "path": output_file},
            "error_handling": {"action": "reject_row"},
        }
    )
    registry = PluginRegistry.with_core(
        allowed_external_ids={plugin_id},
        trusted_distributions={"chooong.datamorph-specialized": "0.1.0"},
    )
    report = Pipeline(config, registry=registry).compile().run()
    for evidence in pl.read_parquet(report.output_file)["vies_evidence"]:
        print(evidence["vat_id"], evidence["request_date"], evidence["environment"])
    errors = {str(code): count for code, count in sorted(report.error_counts_by_code.items())}
    print("Errors by code:", errors)
```

Expected output

```text
DE100 2026-12-11 test
Errors by code: {'VIES_INVALID': 1, 'VIES_NOT_CHECKED': 1, 'VIES_UNAVAILABLE': 1}
```

</details>

Run the [VIES script](../../examples/integrations/tax/vies_validate.py) with `--live-test` to query the EU test service with the documented synthetic IDs.

### Coordinate validation

<details>
<summary>Python and expected output</summary>

```python
from pathlib import Path
from tempfile import TemporaryDirectory

import polars as pl

from chooong.datamorph import Pipeline, PipelineConfig
from chooong.datamorph.plugins import PluginRegistry

source = pl.DataFrame({"lon": [13.4, 181.0, None], "lat": [52.5, 0.0, 10.0]})
plugin_id = "geo.coordinates.validate"
step = {
    "id": "coordinates_validate",
    "plugin": plugin_id,
    "inputs": {"longitude": "lon", "latitude": "lat"},
    "output": "point",
}

with TemporaryDirectory() as directory:
    input_file = Path(directory) / "input.parquet"
    output_file = Path(directory) / "output.parquet"
    source.write_parquet(input_file)
    config = PipelineConfig.model_validate(
        {
            "schema_version": 1,
            "source": {"format": "parquet", "path": input_file},
            "steps": [step],
            "sink": {"format": "parquet", "path": output_file},
            "error_handling": {"action": "reject_row"},
        }
    )
    registry = PluginRegistry.with_core(
        allowed_external_ids={plugin_id},
        trusted_distributions={"chooong.datamorph-specialized": "0.1.0"},
    )
    report = Pipeline(config, registry=registry).compile().run()
    print(pl.read_parquet(report.output_file)["point"].to_list())
    errors = {str(code): count for code, count in sorted(report.error_counts_by_code.items())}
    print("Errors by code:", errors)
```

Expected output

```text
[{'longitude': 13.4, 'latitude': 52.5}, None]
Errors by code: {'GEO_COORDINATE_OUT_OF_RANGE': 1}
```

</details>

### Distance

<details>
<summary>Python and expected output</summary>

```python
from pathlib import Path
from tempfile import TemporaryDirectory

import polars as pl

from chooong.datamorph import Pipeline, PipelineConfig
from chooong.datamorph.plugins import PluginRegistry

source = pl.DataFrame(
    {
        "from_lon": [179.0, 0.0],
        "from_lat": [0.0, 0.0],
        "to_lon": [-179.0, 0.0],
        "to_lat": [0.0, 91.0],
    }
)
plugin_id = "geo.distance.haversine"
step = {
    "id": "distance_haversine",
    "plugin": plugin_id,
    "inputs": {role: role for role in ("from_lon", "from_lat", "to_lon", "to_lat")},
    "output": "metres",
}

with TemporaryDirectory() as directory:
    input_file = Path(directory) / "input.parquet"
    output_file = Path(directory) / "output.parquet"
    source.write_parquet(input_file)
    config = PipelineConfig.model_validate(
        {
            "schema_version": 1,
            "source": {"format": "parquet", "path": input_file},
            "steps": [step],
            "sink": {"format": "parquet", "path": output_file},
            "error_handling": {"action": "reject_row"},
        }
    )
    registry = PluginRegistry.with_core(
        allowed_external_ids={plugin_id},
        trusted_distributions={"chooong.datamorph-specialized": "0.1.0"},
    )
    report = Pipeline(config, registry=registry).compile().run()
    for metres in pl.read_parquet(report.output_file)["metres"]:
        print(f"{metres:.3f} m")
    errors = {str(code): count for code, count in sorted(report.error_counts_by_code.items())}
    print("Errors by code:", errors)
```

Expected output

```text
222390.160 m
Errors by code: {'GEO_COORDINATE_OUT_OF_RANGE': 1}
```

</details>

### GeoJSON

<details>
<summary>Python and expected output</summary>

```python
from pathlib import Path
from tempfile import TemporaryDirectory

import polars as pl

from chooong.datamorph import Pipeline, PipelineConfig
from chooong.datamorph.plugins import PluginRegistry

source = pl.DataFrame({"lon": [13.4, 10.0], "lat": [52.5, 92.0]})
plugin_id = "geo.geojson.point"
step = {
    "id": "geojson_point",
    "plugin": plugin_id,
    "inputs": {"longitude": "lon", "latitude": "lat"},
    "output": "geometry",
}

with TemporaryDirectory() as directory:
    input_file = Path(directory) / "input.parquet"
    output_file = Path(directory) / "output.parquet"
    source.write_parquet(input_file)
    config = PipelineConfig.model_validate(
        {
            "schema_version": 1,
            "source": {"format": "parquet", "path": input_file},
            "steps": [step],
            "sink": {"format": "parquet", "path": output_file},
            "error_handling": {"action": "reject_row"},
        }
    )
    registry = PluginRegistry.with_core(
        allowed_external_ids={plugin_id},
        trusted_distributions={"chooong.datamorph-specialized": "0.1.0"},
    )
    report = Pipeline(config, registry=registry).compile().run()
    print(pl.read_parquet(report.output_file)["geometry"].to_list())
    errors = {str(code): count for code, count in sorted(report.error_counts_by_code.items())}
    print("Errors by code:", errors)
```

Expected output

```text
['{"type":"Point","coordinates":[13.4,52.5]}']
Errors by code: {'GEO_COORDINATE_OUT_OF_RANGE': 1}
```

</details>

### Reprojection

<details>
<summary>Python and expected output</summary>

```python
from pathlib import Path
from tempfile import TemporaryDirectory

import polars as pl

from chooong.datamorph import Pipeline, PipelineConfig
from chooong.datamorph.plugins import PluginRegistry

source = pl.DataFrame({"lon": [13.4, 10.0, None], "lat": [52.5, 86.0, 0.0]})
plugin_id = "geo.coordinates.transform"
step = {
    "id": "coordinates_transform",
    "plugin": plugin_id,
    "inputs": {"x": "lon", "y": "lat"},
    "output": "web_mercator",
    "params": {
        "source": {"crs": "EPSG:4326", "axis_order": "longitude_latitude", "unit": "degree"},
        "target": {"crs": "EPSG:3857", "axis_order": "easting_northing", "unit": "metre"},
    },
}

with TemporaryDirectory() as directory:
    input_file = Path(directory) / "input.parquet"
    output_file = Path(directory) / "output.parquet"
    source.write_parquet(input_file)
    config = PipelineConfig.model_validate(
        {
            "schema_version": 1,
            "source": {"format": "parquet", "path": input_file},
            "steps": [step],
            "sink": {"format": "parquet", "path": output_file},
            "error_handling": {"action": "reject_row"},
        }
    )
    registry = PluginRegistry.with_core(
        allowed_external_ids={plugin_id},
        trusted_distributions={"chooong.datamorph-specialized": "0.1.0"},
    )
    report = Pipeline(config, registry=registry).compile().run()
    output = pl.read_parquet(report.output_file)
    for point in output["web_mercator"].drop_nulls():
        print(f"x={point['x']:.3f} m, y={point['y']:.3f} m")
    errors = {str(code): count for code, count in sorted(report.error_counts_by_code.items())}
    print("Errors by code:", errors)
```

Expected output

```text
x=1491681.177 m, y=6891041.724 m
Errors by code: {'GEO_COORDINATE_OUT_OF_RANGE': 1}
```

</details>

### EDIFACT

<details>
<summary>Python and expected output</summary>

```python
from pathlib import Path
from tempfile import TemporaryDirectory

import polars as pl

from chooong.datamorph import Pipeline, PipelineConfig
from chooong.datamorph.plugins import PluginRegistry

message = (
    "UNH+42+ORDERS:D:96A:UN'"
    "BGM+220+SYNTHETIC-ORDER+9'"
    "DTM+137:20261211:102'"
    "LIN+1++ITEM-001:SA'"
    "QTY+21:2.125:PCE'"
    "UNS+S'"
    "UNT+7+42'"
)
source = pl.DataFrame({"message": [message, message.replace("UNT+7", "UNT+6"), None]})
plugin_id = "industry.edifact.orders.parse"
step = {
    "id": "edifact_orders",
    "plugin": plugin_id,
    "inputs": {"message": "message"},
    "output": "order",
    "params": {"profile": "d96a_basic"},
}

with TemporaryDirectory() as directory:
    input_file = Path(directory) / "input.parquet"
    output_file = Path(directory) / "output.parquet"
    source.write_parquet(input_file)
    config = PipelineConfig.model_validate(
        {
            "schema_version": 1,
            "source": {"format": "parquet", "path": input_file},
            "steps": [step],
            "sink": {"format": "parquet", "path": output_file},
            "error_handling": {"action": "reject_row"},
            "execution": {"allow_python_batch": True},
        }
    )
    registry = PluginRegistry.with_core(
        allowed_external_ids={plugin_id},
        trusted_distributions={"chooong.datamorph-specialized": "0.1.0"},
    )
    report = Pipeline(config, registry=registry).compile().run()
    output = pl.read_parquet(report.output_file)
    for order in output["order"].drop_nulls():
        print("Order:", order["order_number"], order["order_date"])
        for line in order["lines"]:
            print("Item:", line["item_code"], line["quantity"], line["unit"])
    errors = {str(code): count for code, count in sorted(report.error_counts_by_code.items())}
    print("Errors by code:", errors)
```

Expected output

```text
Order: SYNTHETIC-ORDER 2026-12-11
Item: ITEM-001 2.125 PCE
Errors by code: {'EDI_SYNTAX_INVALID': 1}
```

</details>

### XML validation

<details>
<summary>Python and expected output</summary>

```python
from pathlib import Path
from tempfile import TemporaryDirectory

import polars as pl

from chooong.datamorph import Pipeline, PipelineConfig
from chooong.datamorph.plugins import PluginRegistry

ORDER = """<Order xmlns="urn:oasis:names:specification:ubl:schema:xsd:Order-2"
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
source = pl.DataFrame({"xml": [ORDER, ORDER.replace("</Order>", "")]})
plugin_id = "industry.xml.validate"
step = {
    "id": "xml_validate",
    "plugin": plugin_id,
    "inputs": {"document": "xml"},
    "output": "result",
    "params": {"profile": "ubl_order_2_1"},
}

with TemporaryDirectory() as directory:
    input_file = Path(directory) / "input.parquet"
    output_file = Path(directory) / "output.parquet"
    source.write_parquet(input_file)
    config = PipelineConfig.model_validate(
        {
            "schema_version": 1,
            "source": {"format": "parquet", "path": input_file},
            "steps": [step],
            "sink": {"format": "parquet", "path": output_file},
            "error_handling": {"action": "reject_row"},
            "execution": {"allow_python_batch": True},
        }
    )
    registry = PluginRegistry.with_core(
        allowed_external_ids={plugin_id},
        trusted_distributions={"chooong.datamorph-specialized": "0.1.0"},
    )
    report = Pipeline(config, registry=registry).compile().run()
    output = pl.read_parquet(report.output_file)
    print("XML preserved:", output["result"][0] == ORDER)
    errors = {str(code): count for code, count in sorted(report.error_counts_by_code.items())}
    print("Errors by code:", errors)
```

Expected output

```text
XML preserved: True
Errors by code: {'XML_SYNTAX_INVALID': 1}
```

</details>

### XML extraction

<details>
<summary>Python and expected output</summary>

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
registry = PluginRegistry.with_core(
    allowed_external_ids={plugin_id},
    trusted_distributions={"chooong.datamorph-specialized": "0.1.0"},
)

with TemporaryDirectory() as directory:
    source = Path(directory) / "input.parquet"
    target = Path(directory) / "output.parquet"
    pl.DataFrame({"document": [order, "<Order"]}).write_parquet(source)

    step = Step(
        id="xml_extract",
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

</details>

See the [profile reference](../../docs/specialized-plugins.md) and
[third-party schema notices](NOTICE-UBL-2.1.txt).
