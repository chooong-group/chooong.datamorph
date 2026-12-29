"""Public pipeline tests for the installed Tax, Geo and Industry entry points."""

import json
import math
from datetime import date
from decimal import Decimal
from os import environ
from pathlib import Path

import polars as pl
import pytest

from chooong.datamorph import Pipeline, PipelineAbort, PipelineConfig
from chooong.datamorph.core.plugin_api import JsonValue
from chooong.datamorph.plugins import PluginRegistry, Step, StepValidationError

TAX = "tax.vat.validate"
COORDINATES = "geo.coordinates.validate"
GEOJSON = "geo.geojson.point"
DISTANCE = "geo.distance.haversine"
ORDERS = "industry.edifact.orders.parse"
PROFILE = "d96a_basic"
RADIUS = 6_371_008.8
POINT = {"longitude": "lon", "latitude": "lat"}
PAIRS = {"from_lon": "from_lon", "from_lat": "from_lat", "to_lon": "to_lon", "to_lat": "to_lat"}
ORDER = (
    "UNH+42+ORDERS:D:96A:UN'\r\n"
    "BGM+220+PO?+42+9'\r\n"
    "DTM+137:20240229:102'\r\n"
    "LIN+01++ITEM?:A:BP'QTY+21:2.125:PCE'\r\n"
    "LIN+2++ITEM??B:SA'QTY+21:4'\r\n"
    "UNS+S'CNT+2:2'UNT+10+42'"
)
ORDER_CUSTOM_UNA = (
    "UNA;|,! ~"
    "UNH|7|ORDERS;D;96A;UN~BGM|220|PO!~X|9~DTM|137;20261211;102~"
    "LIN|15||SKU!|01;SA~QTY|21;2,125;PCE~UNS|S~UNT|7|7~"
)


def make_config(
    path: Path,
    steps: list[Step],
    *,
    batch: bool = False,
    batch_size: int = 1024,
    reject: bool = True,
) -> PipelineConfig:
    errors: dict[str, object] = {"action": "abort"}
    if reject:
        errors = {
            "action": "reject_row",
            "include_raw_value": True,
            "sink": {"format": "parquet", "path": path / "issues.parquet", "overwrite": True},
        }
    return PipelineConfig.model_validate(
        {
            "schema_version": 1,
            "source": {"format": "parquet", "path": path / "source.parquet"},
            "steps": steps,
            "sink": {"format": "parquet", "path": path / "result.parquet", "overwrite": True},
            "error_handling": errors,
            "execution": {"allow_python_batch": batch, "python_batch_size": batch_size},
        }
    )


def orders(**limits: int) -> Step:
    return Step(
        id="orders",
        plugin=ORDERS,
        inputs={"message": "message"},
        output="order",
        params={"profile": PROFILE, **limits},
    )


@pytest.fixture
def specialized() -> PluginRegistry:
    return PluginRegistry.with_core()


@pytest.mark.parametrize("native", [False, True])
def test_bundled_vat_still_needs_batch_opt_in(tmp_path: Path, native: bool) -> None:
    pl.DataFrame({"value": ["DE136695976"]}).write_parquet(tmp_path / "source.parquet")
    step = Step(id="vat", plugin=TAX, inputs={"value": "value"}, output="value")
    pipeline = Pipeline(make_config(tmp_path, [step]))
    with pytest.raises(StepValidationError, match="allow_python_batch"):
        (pipeline.compile_native if native else pipeline.compile)()


def test_vat_canonical_prefixes_and_redacted_diagnostics(
    tmp_path: Path, specialized: PluginRegistry
) -> None:
    valid = [
        "DE136695976",
        "FR61954506077",
        "ATU57194903",
        "BE0697449992",
        "EL123456783",
        "XI123456782",
    ]
    malformed = [
        "DE13669597",
        "de136695976",
        "DE 136695976",
        "DE１３６６９５９７６",
        "BE697449992",
        "PL0000000000",
        "",
        "D" * 100_000,
    ]
    unknown = ["GB123456782", "GR123456783", "ZZ12345678"]
    bad_checksum = ["DE136695977"]
    source = pl.DataFrame({"value": [*valid, *malformed, *unknown, *bad_checksum, None]})
    source.write_parquet(tmp_path / "source.parquet")
    step = Step(id="vat", plugin=TAX, inputs={"value": "value"}, output="value")
    report = Pipeline(make_config(tmp_path, [step], batch=True), specialized).compile().run()
    assert pl.read_parquet(report.output_file)["value"].to_list() == [*valid, None]
    assert report.error_counts_by_code == {
        "VAT_FORMAT_INVALID": len(malformed),
        "VAT_COUNTRY_UNSUPPORTED": len(unknown),
        "VAT_CHECKSUM_INVALID": len(bad_checksum),
    }
    assert report.error_file is not None
    issues = pl.read_parquet(report.error_file).sort("record_index")
    assert issues["record_index"].to_list() == list(range(len(valid), source.height - 1))
    assert issues.select("field", "raw_value").rows() == [(None, None)] * report.error_count


def test_geo_validation_distinguishes_axis_errors_and_preserves_nulls(
    tmp_path: Path, specialized: PluginRegistry
) -> None:
    pl.DataFrame(
        {
            "lon": [13.5, -180.0, 180.0, 181.0, 0.0, float("nan"), 100.0, None],
            "lat": [52.0, 90.0, -90.0, 91.0, float("inf"), 0.0, 35.0, float("nan")],
        }
    ).write_parquet(tmp_path / "source.parquet")
    valid = Step(id="coords", plugin=COORDINATES, inputs=POINT, output="point")
    render = Step(id="json", plugin=GEOJSON, inputs=POINT, output="geojson")
    report = Pipeline(make_config(tmp_path, [valid, render]), specialized).compile().run()
    result = pl.read_parquet(report.output_file)
    assert result.schema["point"] == pl.Struct(
        {"longitude": pl.Float64(), "latitude": pl.Float64()}
    )
    assert result["point"].to_list() == [
        {"longitude": 13.5, "latitude": 52.0},
        {"longitude": -180.0, "latitude": 90.0},
        {"longitude": 180.0, "latitude": -90.0},
        {"longitude": 100.0, "latitude": 35.0},
        None,
    ]
    geojson = [json.loads(value) if value is not None else None for value in result["geojson"]]
    assert geojson == [
        {"type": "Point", "coordinates": [13.5, 52.0]},
        {"type": "Point", "coordinates": [-180.0, 90.0]},
        {"type": "Point", "coordinates": [180.0, -90.0]},
        {"type": "Point", "coordinates": [100.0, 35.0]},
        None,
    ]
    assert report.rejected_rows == 3
    assert report.error_count == 4
    assert report.error_file is not None
    assert pl.read_parquet(report.error_file).sort("record_index", "field").select(
        "record_index", "field", "code", "raw_value"
    ).rows() == [
        (3, "lat", "GEO_COORDINATE_OUT_OF_RANGE", None),
        (3, "lon", "GEO_COORDINATE_OUT_OF_RANGE", None),
        (4, "lat", "GEO_COORDINATE_INVALID", None),
        (5, "lon", "GEO_COORDINATE_INVALID", None),
    ]


def test_haversine_reference_angles_and_invalid_inputs(
    tmp_path: Path, specialized: PluginRegistry
) -> None:
    positions = [
        (13.5, 52.0, 13.5, 52.0),
        (0.0, 0.0, 1e-8, 0.0),
        (179.9, 0.0, -179.9, 0.0),
        (-180.0, 0.0, 180.0, 0.0),
        (1.0, 90.0, 179.0, 90.0),
        (0.0, 49.0, 180.0, -49.0),
        (0.0, 0.0, 179.999999, 0.0),
        (0.0, 0.0, 0.0, 90.0),
        (0.0, 0.0, 0.0, 91.0),
        (0.0, 0.0, None, 2.0),
    ]
    pl.DataFrame(positions, schema=list(PAIRS), orient="row").write_parquet(
        tmp_path / "source.parquet"
    )
    step = Step(id="dist", plugin=DISTANCE, inputs=PAIRS, output="metres")
    report = Pipeline(make_config(tmp_path, [step]), specialized).compile().run()
    actual = pl.read_parquet(report.output_file)["metres"].to_list()
    degrees = [0.0, 1e-8, 0.2, 0.0, 0.0, 180.0, 179.999999, 90.0]
    assert actual[:-1] == pytest.approx(
        [math.radians(delta) * RADIUS for delta in degrees], abs=1e-7, rel=0
    )
    assert actual[-1] is None
    assert report.error_counts_by_code == {"GEO_COORDINATE_OUT_OF_RANGE": 1}


def test_geojson_handles_its_own_validation_and_compile_rejects_wrong_dtype(
    tmp_path: Path, specialized: PluginRegistry
) -> None:
    source = tmp_path / "source.parquet"
    step = Step(id="point", plugin=GEOJSON, inputs=POINT, output="point")
    pl.DataFrame({"lon": [13.0], "lat": [52]}).write_parquet(source)
    with pytest.raises(StepValidationError, match="requires Float64"):
        Pipeline(make_config(tmp_path, [step]), specialized).compile()
    pl.DataFrame({"lon": [30.0, 30.0], "lat": [100.0, 50.0]}).write_parquet(source)
    report = Pipeline(make_config(tmp_path, [step]), specialized).compile().run()
    assert report.error_counts_by_code == {"GEO_COORDINATE_OUT_OF_RANGE": 1}
    (point,) = pl.read_parquet(report.output_file)["point"].to_list()
    assert json.loads(point) == {"type": "Point", "coordinates": [30.0, 50.0]}


def test_edifact_struct_escapes_una_and_batch_invariance(
    tmp_path: Path, specialized: PluginRegistry
) -> None:
    messages = [ORDER, ORDER_CUSTOM_UNA, None, ORDER.replace("96A", "01B")] * 40
    pl.DataFrame({"message": messages}).write_parquet(
        tmp_path / "source.parquet", row_group_size=145
    )
    outputs = []
    for batch_size in (1, 200):
        config = make_config(tmp_path, [orders()], batch=True, batch_size=batch_size)
        report = Pipeline(config, specialized).compile().run()
        assert report.error_counts_by_code == {"EDI_PROFILE_UNSUPPORTED": 40}
        assert report.error_file is not None
        diagnostics = pl.read_parquet(report.error_file).sort("record_index")
        assert diagnostics["record_index"].to_list() == list(range(3, len(messages), 4))
        assert diagnostics["raw_value"].null_count() == 40
        result = pl.read_parquet(report.output_file)["order"]
        outputs.append(result)
    assert outputs[0].equals(outputs[1])
    first, alternate, null = outputs[0].head(3).to_list()
    assert first == {
        "message_reference": "42",
        "order_number": "PO+42",
        "order_date": date(2024, 2, 29),
        "lines": [
            {
                "line_number": 1,
                "item_code": "ITEM:A",
                "item_qualifier": "BP",
                "quantity": Decimal("2.125"),
                "unit": "PCE",
            },
            {
                "line_number": 2,
                "item_code": "ITEM?B",
                "item_qualifier": "SA",
                "quantity": Decimal("4.000"),
                "unit": None,
            },
        ],
    }
    assert alternate["order_number"] == "PO~X"
    assert alternate["lines"][0]["item_code"] == "SKU|01"
    assert alternate["lines"][0]["quantity"] == Decimal("2.125")
    assert null is None
    expected = pl.Struct(
        {
            "message_reference": pl.String(),
            "order_number": pl.String(),
            "order_date": pl.Date(),
            "lines": pl.List(
                pl.Struct(
                    {
                        "line_number": pl.UInt32(),
                        "item_code": pl.String(),
                        "item_qualifier": pl.String(),
                        "quantity": pl.Decimal(18, 3),
                        "unit": pl.String(),
                    }
                )
            ),
        }
    )
    assert outputs[0].dtype == expected


@pytest.mark.parametrize("native", [False, True])
def test_edifact_pipeline_transforms_then_extracts_validated_orders(
    tmp_path: Path, native: bool
) -> None:
    from chooong.datamorph_specialized.edifact_directory import load_d96a

    if (path := environ.get("DATAMORPH_EDIFACT_TEST_D96A")) is None:
        pytest.skip("local original UNECE D.96A archive was not provisioned")
    registry = PluginRegistry.with_core(edifact_directory=load_d96a(Path(path)))
    wire = (
        "UNB+UNOC:3+SUPPLIER+BUYER+261213:1200+I1'\r\n"
        "UNH+42+ORDERS:D:96A:UN'BGM+220+PO-42+9'DTM+137:20261213:102'"
        "LIN+1++GASKET-EPDM:SA'QTY+21:2:PCE'UNS+S'CNT+2:1'UNT+8+42'UNZ+1+I1'"
    )
    pl.DataFrame({"wire": [wire, wire.replace("CNT+2:1", "CNT+2:9"), None]}).write_parquet(
        tmp_path / "source.parquet"
    )
    selector: dict[str, JsonValue] = {
        "segment": "LIN",
        "element": 3,
        "qualifier": "SA",
        "qualifier_component": 2,
    }
    steps = [
        Step(
            id="map-supplier-item",
            plugin="industry.edifact.transform",
            inputs={"message": "wire"},
            output="mapped",
            params={"replacements": [{"field": selector, "value": "SEAL+EPDM"}]},
        ),
        Step(
            id="read-mapped-item",
            plugin="industry.edifact.extract",
            inputs={"message": "mapped"},
            output="items",
            params={"field": selector},
        ),
    ]
    pipeline = Pipeline(make_config(tmp_path, steps, batch=True, batch_size=1), registry)
    plan = pipeline.compile_native() if native else pipeline.compile()
    report = plan.run()
    result = pl.read_parquet(report.output_file)
    assert result.select("mapped", "items").rows() == [
        (wire.replace("GASKET-EPDM", "SEAL?+EPDM"), ["SEAL+EPDM"]),
        (None, None),
    ]
    assert report.error_counts_by_code == {"EDI_DIRECTORY_TOTAL_MISMATCH": 1}
    assert report.error_file is not None
    issues = pl.read_parquet(report.error_file)
    assert issues.select("record_index", "step_id", "raw_value").row(0) == (
        1,
        "map-supplier-item",
        None,
    )


def test_edifact_rejects_malformed_and_unsupported_documents(
    tmp_path: Path, specialized: PluginRegistry
) -> None:
    cases = [
        ("", "EDI_SYNTAX_INVALID"),
        (ORDER[:-1], "EDI_SYNTAX_INVALID"),
        (ORDER + "?", "EDI_SYNTAX_INVALID"),
        (ORDER.replace("PO?+", "PO?X"), "EDI_SYNTAX_INVALID"),
        (ORDER.replace("PO?+", "POñ"), "EDI_SYNTAX_INVALID"),
        (ORDER.replace("UNT+10+42", "UNT+9+42"), "EDI_SYNTAX_INVALID"),
        (ORDER.replace("UNT+10+42", "UNT+10+43"), "EDI_SYNTAX_INVALID"),
        (ORDER + ORDER, "EDI_SYNTAX_INVALID"),
        (ORDER.replace("96A", "01B"), "EDI_PROFILE_UNSUPPORTED"),
        (ORDER.replace("DTM+", "NAD+"), "EDI_PROFILE_UNSUPPORTED"),
        (ORDER.replace("20240229", "20260229"), "EDI_SEGMENT_INVALID"),
        (ORDER.replace("LIN+2", "LIN+1"), "EDI_SEGMENT_INVALID"),
        (ORDER.replace("QTY+21:4", "QTY+21:4.0001"), "EDI_SEGMENT_INVALID"),
        (ORDER_CUSTOM_UNA.replace("2,125", "2.125"), "EDI_SEGMENT_INVALID"),
        (ORDER.replace("CNT+2:2", "CNT+2:3"), "EDI_SEGMENT_INVALID"),
        (ORDER.replace("DTM+137:20240229:102'\r\n", ""), "EDI_SEGMENT_INVALID"),
    ]
    pl.DataFrame({"message": [message for message, _ in cases]}).write_parquet(
        tmp_path / "source.parquet"
    )
    report = Pipeline(make_config(tmp_path, [orders()], batch=True), specialized).compile().run()
    assert report.output_rows == 0
    assert report.rejected_rows == len(cases)
    assert report.error_file is not None
    issues = pl.read_parquet(report.error_file).sort("record_index")
    assert issues["code"].to_list() == [code for _, code in cases]
    assert issues["raw_value"].null_count() == len(cases)
    assert issues["field"].null_count() == len(cases)


def test_edifact_limits_count_utf8_bytes_and_abort_preserves_output(
    tmp_path: Path, specialized: PluginRegistry
) -> None:
    allowed_bytes = max(len(ORDER), len(ORDER_CUSTOM_UNA))
    pl.DataFrame(
        {"message": [ORDER_CUSTOM_UNA, ORDER, "é" * (allowed_bytes // 2 + 1)]}
    ).write_parquet(tmp_path / "source.parquet")
    step = orders(max_lines=1, max_message_bytes=allowed_bytes)
    report = Pipeline(make_config(tmp_path, [step], batch=True), specialized).compile().run()
    assert report.error_counts_by_code == {"EDI_LIMIT_EXCEEDED": 2}
    assert report.output_rows == 1
    original = report.output_file.read_bytes()
    with pytest.raises(PipelineAbort, match="EDI_LIMIT_EXCEEDED"):
        Pipeline(
            make_config(tmp_path, [step], batch=True, reject=False), specialized
        ).compile().run()
    assert report.output_file.read_bytes() == original
    invalid = step.model_copy(update={"params": {"profile": "invalid"}})
    with pytest.raises(StepValidationError, match="profile"):
        Pipeline(make_config(tmp_path, [invalid], batch=True), specialized).compile()
