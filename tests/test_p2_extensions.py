"""Public pipeline and VIES client tests for the installed P2 extensions."""

import ssl
from datetime import date
from decimal import Decimal
from importlib.metadata import entry_points
from pathlib import Path
from typing import Self
from xml.etree import ElementTree

import polars as pl
import pytest

from chooong.datamorph import Pipeline, PipelineAbort, PipelineConfig
from chooong.datamorph.plugins import ENTRY_POINT_GROUP, PluginRegistry, Step, StepValidationError

TRANSFORM = "geo.coordinates.transform"
VALIDATE = "industry.xml.validate"
EXTRACT = "industry.xml.extract"
VIES = "tax.vat.vies.validate"
IDS = {TRANSFORM, VALIDATE, EXTRACT, VIES}
WGS84 = {"crs": "EPSG:4326", "axis_order": "latitude_longitude", "unit": "degree"}
MERCATOR = {"crs": "EPSG:3857", "axis_order": "northing_easting", "unit": "metre"}
UBL = """<?xml version="1.0" encoding="UTF-8"?>
<Order xmlns="urn:oasis:names:specification:ubl:schema:xsd:Order-2"
       xmlns:cbc="urn:oasis:names:specification:ubl:schema:xsd:CommonBasicComponents-2"
       xmlns:cac="urn:oasis:names:specification:ubl:schema:xsd:CommonAggregateComponents-2">
  <cbc:UBLVersionID>2.1</cbc:UBLVersionID>
  <cbc:ID>00042</cbc:ID><cbc:IssueDate>2024-02-29</cbc:IssueDate>
  <cac:BuyerCustomerParty/><cac:SellerSupplierParty/>
  <cac:OrderLine><cac:LineItem>
    <cbc:ID>001</cbc:ID><cbc:Quantity unitCode="C62">2.125</cbc:Quantity>
    <cac:Item><cbc:Name>Größe 42</cbc:Name><cac:SellersItemIdentification>
      <cbc:ID>SKU-01</cbc:ID></cac:SellersItemIdentification></cac:Item>
  </cac:LineItem></cac:OrderLine>
</Order>"""
SOAP_START = b'<s:Envelope xmlns:s="http://schemas.xmlsoap.org/soap/envelope/"><s:Body>'
SOAP_END = b"</s:Body></s:Envelope>"
OK_RESPONSE = b"".join(
    (
        SOAP_START,
        b'<checkVatResponse xmlns="urn:ec.europa.eu:taxud:vies:services:checkVat:types">',
        b"<countryCode>DE</countryCode><vatNumber>100</vatNumber>",
        b"<requestDate>2026-12-11+01:00</requestDate><valid>true</valid>",
        b"<name>discarded test name</name><address>discarded test address</address>",
        b"</checkVatResponse>",
        SOAP_END,
    )
)


@pytest.fixture
def p2_extensions() -> PluginRegistry:
    installed = {entry.name for entry in entry_points(group=ENTRY_POINT_GROUP)}
    if "geo.coordinates.validate" not in installed:
        pytest.skip("install the separately built DataMorph specialized wheel")
    assert installed >= IDS
    assert not IDS.intersection(PluginRegistry.with_core().plugin_ids)
    return PluginRegistry.with_core(
        allowed_external_ids=IDS, trusted_distributions={"chooong.datamorph-specialized": "0.1.0"}
    )


def make_config(
    path: Path, steps: list[Step], *, batch: bool = False, reject: bool = True
) -> PipelineConfig:
    return PipelineConfig.model_validate(
        {
            "schema_version": 1,
            "source": {"format": "parquet", "path": path / "source.parquet"},
            "steps": steps,
            "sink": {"format": "parquet", "path": path / "result.parquet", "overwrite": True},
            "error_handling": {
                "action": "reject_row",
                "include_raw_value": True,
                "sink": {"format": "parquet", "path": path / "issues.parquet", "overwrite": True},
            }
            if reject
            else {"action": "abort"},
            "execution": {"allow_python_batch": batch, "python_batch_size": 2},
        }
    )


def xml_step(plugin: str, **limits: int | str) -> Step:
    return Step(
        id="order",
        plugin=plugin,
        inputs={"document": "order"},
        output="order",
        params={"profile": "ubl_order_2_1", **limits},
    )


def vies_step(entries: list[dict[str, str]], environment: str = "test") -> Step:
    return Step.model_validate(
        {
            "id": "vies",
            "plugin": VIES,
            "inputs": {"value": "vat"},
            "output": "vies",
            "params": {
                "snapshot": {"version": "test-1", "environment": environment, "entries": entries}
            },
        }
    )


def transform_step(
    name: str,
    x: str,
    y: str,
    source: dict[str, str],
    target: dict[str, str],
) -> Step:
    return Step.model_validate(
        {
            "id": name,
            "plugin": TRANSFORM,
            "inputs": {"x": x, "y": y},
            "output": name,
            "params": {"source": source, "target": target},
        }
    )


def test_transform_epsg_control_and_envelope(tmp_path: Path, p2_extensions: PluginRegistry) -> None:
    latitude = 24 + 22 / 60 + 54.433 / 3600
    longitude = -(100 + 20 / 60)
    pl.DataFrame(
        {
            "latitude": [latitude, 85.06, -85.06, 85.061, None, float("nan")],
            "longitude": [longitude, 180.0, -180.0, 0.0, 0.0, float("inf")],
        }
    ).write_parquet(tmp_path / "source.parquet")
    forward = transform_step("projected", "latitude", "longitude", WGS84, MERCATOR)
    split_x = Step(
        id="px",
        plugin="core.struct.field",
        inputs={"value": "projected"},
        output="px",
        params={"field": "x"},
    )
    split_y = Step(
        id="py",
        plugin="core.struct.field",
        inputs={"value": "projected"},
        output="py",
        params={"field": "y"},
    )
    reverse = transform_step("coordinates", "px", "py", MERCATOR, WGS84)
    report = (
        Pipeline(make_config(tmp_path, [forward, split_x, split_y, reverse]), p2_extensions)
        .compile()
        .run()
    )
    result = pl.read_parquet(report.output_file)
    assert result["projected"].to_list()[0] == pytest.approx(
        {"x": 2_800_000.0, "y": -11_169_055.58}, abs=0.01
    )
    expect_coordinates = ((latitude, longitude), (85.06, 180.0), (-85.06, -180.0))
    for value, (lat, lon) in zip(
        result["coordinates"].to_list()[:3], expect_coordinates, strict=True
    ):
        assert value == pytest.approx({"x": lat, "y": lon}, abs=1e-12)
    assert result["coordinates"].to_list()[-1] is None
    assert report.error_counts_by_code == {
        "GEO_COORDINATE_OUT_OF_RANGE": 1,
        "GEO_COORDINATE_INVALID": 2,
    }
    assert report.error_file is not None
    issues = pl.read_parquet(report.error_file).sort("record_index", "field")
    assert issues.select("record_index", "field", "raw_value").rows() == [
        (3, "latitude", None),
        (5, "latitude", None),
        (5, "longitude", None),
    ]


@pytest.mark.parametrize(
    "source", [{**WGS84, "crs": "EPSG:25832"}, {**WGS84, "unit": "metre"}, MERCATOR]
)
def test_transform_rejects_bad_source_configuration(
    tmp_path: Path, p2_extensions: PluginRegistry, source: dict[str, str]
) -> None:
    pl.DataFrame({"x": [0.0], "y": [0.0]}).write_parquet(tmp_path / "source.parquet")
    step = transform_step("point", "x", "y", source, MERCATOR)
    with pytest.raises(StepValidationError, match="params:"):
        Pipeline(make_config(tmp_path, [step]), p2_extensions).compile()


def test_xml_validation_preserves_original_value_and_rejects_bad_documents(
    tmp_path: Path, p2_extensions: PluginRegistry
) -> None:
    with_hint = UBL.replace(
        "<Order xmlns=",
        '<Order xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance" '
        'xsi:schemaLocation="urn:oasis:names:specification:ubl:schema:xsd:Order-2 '
        'file:///unused.xsd" xmlns=',
    )
    documents = [
        UBL,
        None,
        with_hint,
        "",
        UBL.replace("</Order>", ""),
        UBL.replace("Order-2", "Order-9"),
        UBL.replace(">2.1<", ">2.3<"),
        UBL.replace("<cac:BuyerCustomerParty/>", ""),
        UBL.replace("\n<Order", "\n<!DOCTYPE Order>\n<Order"),
        "ü" * 32_769,
        UBL.replace("<cbc:Name>Größe 42</cbc:Name>", "<Extra>" * 33 + "</Extra>" * 33),
    ]
    pl.DataFrame({"order": documents}).write_parquet(tmp_path / "source.parquet")
    step = xml_step(VALIDATE)
    with pytest.raises(StepValidationError, match="allow_python_batch"):
        Pipeline(make_config(tmp_path, [step]), p2_extensions).compile()
    report = Pipeline(make_config(tmp_path, [step], batch=True), p2_extensions).compile().run()
    assert pl.read_parquet(report.output_file)["order"].to_list() == [UBL, None, with_hint]
    assert report.error_file is not None
    issues = pl.read_parquet(report.error_file).sort("record_index")
    assert issues.select("record_index", "code", "raw_value").rows() == [
        (3, "XML_SYNTAX_INVALID", None),
        (4, "XML_SYNTAX_INVALID", None),
        (5, "XML_PROFILE_MISMATCH", None),
        (6, "XML_PROFILE_MISMATCH", None),
        (7, "XML_SCHEMA_INVALID", None),
        (8, "XML_SYNTAX_INVALID", None),
        (9, "XML_LIMIT_EXCEEDED", None),
        (10, "XML_LIMIT_EXCEEDED", None),
    ]


def test_xml_extraction_keeps_typed_lines_and_first_failure(
    tmp_path: Path, p2_extensions: PluginRegistry
) -> None:
    line = UBL[UBL.index("  <cac:OrderLine>") : UBL.index("</Order>")]
    two = UBL.replace(
        "</Order>", line.replace("001", "002").replace("SKU-01", "SKU-02") + "</Order>"
    )
    docs = [
        two,
        None,
        UBL.replace("<cbc:ID>00042</cbc:ID>", ""),
        UBL.replace("<cbc:ID>00042</cbc:ID>", "<cbc:ID>1</cbc:ID><cbc:ID>2</cbc:ID>"),
        UBL.replace("</Order>", line + "</Order>"),
        UBL.replace("2.125", "2.1251"),
        UBL.replace("2024-02-29", "2025-02-29"),
    ]
    pl.DataFrame({"order": docs}).write_parquet(tmp_path / "source.parquet")
    report = (
        Pipeline(make_config(tmp_path, [xml_step(EXTRACT)], batch=True), p2_extensions)
        .compile()
        .run()
    )
    result = pl.read_parquet(report.output_file)["order"]
    assert result.to_list() == [
        {
            "order_id": "00042",
            "issue_date": date(2024, 2, 29),
            "lines": [
                {
                    "line_id": "001",
                    "seller_item_id": "SKU-01",
                    "quantity": Decimal("2.125"),
                    "unit": "C62",
                },
                {
                    "line_id": "002",
                    "seller_item_id": "SKU-02",
                    "quantity": Decimal("2.125"),
                    "unit": "C62",
                },
            ],
        },
        None,
    ]
    assert result.struct.field("lines").list.first().struct.field("quantity").dtype == pl.Decimal(
        18, 3
    )
    assert report.error_counts_by_code == {
        "XML_FIELD_REQUIRED": 1,
        "XML_FIELD_AMBIGUOUS": 2,
        "XML_SCHEMA_INVALID": 2,
    }
    with pytest.raises(StepValidationError, match="params:"):
        Pipeline(
            make_config(tmp_path, [xml_step(EXTRACT, profile="ubl_order_3_0")], batch=True),
            p2_extensions,
        ).compile()
    existing = report.output_file.read_bytes()
    with pytest.raises(PipelineAbort):
        Pipeline(
            make_config(tmp_path, [xml_step(EXTRACT, max_lines=1)], batch=True, reject=False),
            p2_extensions,
        ).compile().run()
    assert report.output_file.read_bytes() == existing


def test_replays_definitive_and_unavailable_vies_results(
    tmp_path: Path, p2_extensions: PluginRegistry
) -> None:
    pl.DataFrame({"vat": ["DE100", "DE200", "DE301", "DE500", None, "DE100"]}).write_parquet(
        tmp_path / "source.parquet"
    )
    checked = "2026-12-11"
    entries = [
        {"value": "DE100", "status": "valid", "request_date": checked},
        {"value": "DE200", "status": "invalid", "request_date": checked},
        {"value": "DE301", "status": "unavailable"},
    ]
    compiled = Pipeline(make_config(tmp_path, [vies_step(entries)]), p2_extensions).compile()
    report = compiled.run()
    result = pl.read_parquet(report.output_file)
    assert result["vies"].to_list() == [
        {
            "vat_id": "DE100",
            "request_date": date.fromisoformat(checked),
            "snapshot_version": "test-1",
            "environment": "test",
        },
        None,
        {
            "vat_id": "DE100",
            "request_date": date.fromisoformat(checked),
            "snapshot_version": "test-1",
            "environment": "test",
        },
    ]
    assert result.equals(pl.read_parquet(compiled.run().output_file))
    assert report.error_file is not None
    issues = pl.read_parquet(report.error_file).sort("record_index")
    assert issues.select("record_index", "code", "raw_value").rows() == [
        (1, "VIES_INVALID", None),
        (2, "VIES_UNAVAILABLE", None),
        (3, "VIES_NOT_CHECKED", None),
    ]
    for step in (
        vies_step([*entries, entries[0]]),
        vies_step(entries, "production"),
        vies_step([{"value": "DE100", "status": "valid"}]),
    ):
        with pytest.raises(StepValidationError, match="params:"):
            Pipeline(make_config(tmp_path, [step]), p2_extensions).compile()
    empty = Pipeline(make_config(tmp_path, [vies_step([])]), p2_extensions).compile().run()
    assert empty.error_counts_by_code == {"VIES_NOT_CHECKED": 5}


class Response:
    def __init__(self, status: int, data: bytes, length: int | None = None) -> None:
        self.status = status
        self.data = data
        self.length = length

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *_: object) -> None:
        pass

    def read(self, size: int) -> bytes:
        return self.data[:size]


def test_vies_client_checks_framing_and_preserves_service_failure(
    p2_extensions: PluginRegistry, monkeypatch: pytest.MonkeyPatch
) -> None:
    from chooong.datamorph_specialized import vies

    fault = SOAP_START + b"<s:Fault><faultstring>MS_UNAVAILABLE</faultstring></s:Fault>" + SOAP_END
    responses = iter(
        [
            Response(200, OK_RESPONSE),
            Response(200, OK_RESPONSE.replace(b"true", b"0")),
            Response(500, fault),
            Response(200, OK_RESPONSE.replace(b">100<", b">200<")),
            Response(200, OK_RESPONSE, len(OK_RESPONSE) + 1),
            Response(302, OK_RESPONSE),
            Response(200, b" " * (64 * 1024 + 1)),
        ]
    )

    class Connection:
        def __init__(self, host: str, *, timeout: float, context: ssl.SSLContext) -> None:
            assert host == "ec.europa.eu"
            assert timeout == 10.0
            assert context.check_hostname
            assert context.verify_mode is ssl.CERT_REQUIRED

        def request(self, method: str, path: str, body: bytes, *, headers: dict[str, str]) -> None:
            assert method == "POST"
            assert path == "/taxation_customs/vies/test-services/checkVatTestService"
            assert headers["SOAPAction"] == '""'
            root = ElementTree.fromstring(body)
            assert root.findtext(".//{*}countryCode") == "DE"
            assert root.findtext(".//{*}vatNumber") == "100"

        def getresponse(self) -> Response:
            return next(responses)

        def close(self) -> None:
            pass

    monkeypatch.setattr(vies, "HTTPSConnection", Connection)
    with pytest.raises(ValueError, match="test service"):
        vies.check_vat("DE100")
    environment = vies.ViesEnvironment.TEST
    valid = vies.check_vat("DE100", environment=environment)
    assert valid.status is vies.ViesStatus.VALID
    assert valid.request_date == date(2026, 12, 11)
    assert "DE100" not in repr(valid)
    invalid = vies.check_vat("DE100", environment=environment)
    assert invalid.status is vies.ViesStatus.INVALID
    assert invalid.failure is None
    for failure in (
        vies.ViesFailure.MEMBER_STATE,
        vies.ViesFailure.RESPONSE,
        vies.ViesFailure.RESPONSE,
        vies.ViesFailure.HTTP,
        vies.ViesFailure.RESPONSE,
    ):
        unseen = vies.check_vat("DE100", environment=environment)
        assert unseen.status is vies.ViesStatus.UNAVAILABLE
        assert unseen.failure is failure
        assert unseen.request_date is None
