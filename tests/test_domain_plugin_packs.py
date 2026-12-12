"""Public pipeline coverage for the installed insurance, automotive and electronics wheels."""

from collections.abc import Mapping
from datetime import UTC, date, datetime
from decimal import Decimal
from importlib.metadata import entry_points
from pathlib import Path

import polars as pl
import pytest

from chooong.datamorph import Pipeline, PipelineAbort, PipelineConfig
from chooong.datamorph.plugins import ENTRY_POINT_GROUP, PluginRegistry, Step, StepValidationError

_IDS = {
    "insurance.policy.id.normalize",
    "insurance.policy.period.validate",
    "insurance.policy.lookup",
    "insurance.claim.dates.validate",
    "automotive.vin.normalize",
    "automotive.vin.validate",
    "automotive.odometer.convert",
    "automotive.odometer.compare",
    "electronics.mpn.normalize",
    "electronics.bom.lookup",
    "electronics.component_value.parse",
    "electronics.package.normalize",
    "electronics.declaration.validate_metadata",
}
_OLD_START = "2025-01-01"
_CUTOVER = "2025-03-01"
_LATER = "2025-04-01"
_VIN_WITH_X = "1M8GDM9AXKP042788"
_REGULATORY_VIN = "1G4AH59H45G118341"
_SNAPSHOT = {"source": "synthetic", "version": "rev-1"}


@pytest.fixture
def registry() -> PluginRegistry:
    installed = {entry.name for entry in entry_points(group=ENTRY_POINT_GROUP)}
    if not installed & _IDS:
        pytest.skip("install the insurance, automotive and electronics wheels")
    assert installed >= _IDS
    assert not _IDS.intersection(PluginRegistry.with_core().plugin_ids)
    selected = PluginRegistry.with_core(allowed_external_ids=_IDS)
    assert set(selected.plugin_ids) >= _IDS
    return selected


def _step(
    plugin: str,
    inputs: dict[str, str],
    params: Mapping[str, object] | None = None,
    *,
    output: str = "result",
) -> Step:
    return Step.model_validate(
        {
            "id": "check",
            "plugin": plugin,
            "inputs": inputs,
            "output": output,
            "params": params or {},
        }
    )


def _pipeline(
    path: Path,
    source: pl.DataFrame,
    steps: list[Step],
    registry: PluginRegistry,
    *,
    batch: bool = True,
    abort: bool = False,
) -> Pipeline:
    source.write_parquet(path / "input.parquet")
    errors = (
        {"action": "abort"}
        if abort
        else {
            "action": "reject_row",
            "include_raw_value": True,
            "sink": {"format": "parquet", "path": path / "issues.parquet", "overwrite": True},
        }
    )
    config = PipelineConfig.model_validate(
        {
            "schema_version": 1,
            "source": {"format": "parquet", "path": path / "input.parquet"},
            "sink": {"format": "parquet", "path": path / "output.parquet", "overwrite": True},
            "steps": steps,
            "error_handling": errors,
            "execution": {"allow_python_batch": batch, "python_batch_size": 2},
        }
    )
    return Pipeline(config, registry=registry)


def test_policy_normalization_checks_reference_collisions(
    tmp_path: Path, registry: PluginRegistry
) -> None:
    profile = {
        "insurer_id": "ACME",
        "version": "ids-1",
        "trim": True,
        "uppercase": True,
        "prefix": "AB-",
        "pattern": "[0-9]{4}",
        "remove_hyphens": True,
        "reference_ids": [" ab-00-42 "],
    }
    frame = pl.DataFrame({"policy": [" ab-00-42 ", "00-42", "AB-ü", None]})
    plugin = "insurance.policy.id.normalize"
    step = _step(plugin, {"policy_id": "policy"}, {"profile": profile}, output="policy")
    report = _pipeline(tmp_path, frame, [step], registry).compile().run()
    assert pl.read_parquet(report.output_file)["policy"].to_list() == ["0042", None]
    assert report.error_counts_by_code == {"POLICY_ID_INVALID": 2}
    conflicting = {**profile, "reference_ids": [" ab-00-42 ", "AB-0042"]}
    bad = _step(plugin, {"policy_id": "policy"}, {"profile": conflicting})
    with pytest.raises(StepValidationError, match="distinct reference policy IDs"):
        _pipeline(tmp_path, frame, [bad], registry).compile()


@pytest.mark.parametrize(
    ("inclusive", "open_end", "errors"),
    [
        (False, True, {"POLICY_PERIOD_INVALID": 2, "POLICY_PERIOD_START_MISSING": 1}),
        (
            True,
            False,
            {
                "POLICY_PERIOD_INVALID": 1,
                "POLICY_PERIOD_START_MISSING": 1,
                "POLICY_PERIOD_END_MISSING": 1,
            },
        ),
    ],
)
def test_policy_period_end_rules(
    tmp_path: Path,
    registry: PluginRegistry,
    inclusive: bool,
    open_end: bool,
    errors: dict[str, int],
) -> None:
    day = date(2025, 1, 1)
    frame = pl.DataFrame(
        {"from": [day, day, day, None], "until": [day, None, date(2024, 12, 31), day]}
    )
    step = _step(
        "insurance.policy.period.validate",
        {"valid_from": "from", "valid_until": "until"},
        {"end_inclusive": inclusive, "allow_open_end": open_end},
    )
    report = _pipeline(tmp_path, frame, [step], registry).compile().run()
    assert pl.read_parquet(report.output_file)["result"].to_list() == [day]
    assert report.error_counts_by_code == errors


def test_policy_lookup_respects_effective_dates_and_rejects_overlaps(
    tmp_path: Path, registry: PluginRegistry
) -> None:
    first = {
        "insurer_id": "A",
        "policy_id": "0001",
        "policy_key": "A1",
        "revision": "old",
        "valid_from": _OLD_START,
        "valid_until": _CUTOVER,
    }
    second = {**first, "revision": "new", "valid_from": _CUTOVER, "valid_until": "2025-03-04"}
    open_period = {**first, "revision": "renewed", "valid_from": _LATER, "valid_until": None}
    other = {**open_period, "insurer_id": "B", "policy_key": "B1", "valid_from": _OLD_START}
    frame = pl.DataFrame(
        {
            "insurer": ["A", "A", "A", "A", "B", "Z", None, "A"],
            "policy": ["0001"] * 8,
            "when": [
                date.fromisoformat(x)
                for x in (
                    _OLD_START,
                    _CUTOVER,
                    "2025-03-04",
                    _LATER,
                    _CUTOVER,
                    _LATER,
                    _LATER,
                    "2024-12-15",
                )
            ],
        }
    )
    inputs = {"insurer_id": "insurer", "policy_id": "policy", "reference_date": "when"}
    snapshot = {**_SNAPSHOT, "entries": [open_period, other, second, first]}
    step = _step("insurance.policy.lookup", inputs, {"end_inclusive": False, "snapshot": snapshot})
    with pytest.raises(StepValidationError, match="allow_python_batch"):
        _pipeline(tmp_path, frame, [step], registry, batch=False).compile()
    run = _pipeline(tmp_path, frame, [step], registry).compile()
    report = run.run()
    result = pl.read_parquet(report.output_file)["result"]
    assert result.struct.field("revision").to_list() == ["old", "new", "renewed", "renewed", None]
    assert result.struct.field("policy_key").to_list() == ["A1", "A1", "A1", "B1", None]
    assert result.struct.field("snapshot_version").to_list() == ["rev-1"] * 4 + [None]
    assert result.struct.field("valid_until").to_list()[-3:] == [None] * 3
    assert result.equals(pl.read_parquet(run.run().output_file)["result"])
    assert report.error_counts_by_code == {"POLICY_UNKNOWN": 1, "POLICY_REVISION_MISSING": 2}
    assert report.error_file is not None
    assert pl.read_parquet(report.error_file).sort("record_index")["record_index"].to_list() == [
        2,
        5,
        7,
    ]
    invalid = _step(step.plugin, inputs, {"end_inclusive": True, "snapshot": snapshot})
    with pytest.raises(StepValidationError, match="overlapping policy intervals"):
        _pipeline(tmp_path, frame, [invalid], registry).compile()
    amended = {**first, "valid_from": "2024-12-01"}
    corrected = {**snapshot, "version": "rev-2", "entries": [amended, second, open_period, other]}
    update = _step(step.plugin, inputs, {"end_inclusive": False, "snapshot": corrected})
    update_report = _pipeline(tmp_path, frame, [update], registry).compile().run()
    selected = pl.read_parquet(update_report.output_file)["result"]
    assert selected.struct.field("revision").to_list() == [*result.struct.field("revision"), "old"]
    assert selected.struct.field("valid_from")[-1] == date(2024, 12, 1)
    assert selected.struct.field("snapshot_version")[-1] == "rev-2"


def test_claim_emits_both_independent_redacted_issues(
    tmp_path: Path, registry: PluginRegistry
) -> None:
    day = date(2025, 6, 1)
    early = date(2025, 5, 31)
    frame = pl.DataFrame(
        {
            "event": [day, day, early, None],
            "reported": [early, day, None, None],
            "from": [None, day, day, day],
            "until": [day, None, None, None],
        }
    )
    step = _step(
        "insurance.claim.dates.validate",
        {
            "event_date": "event",
            "reported_on": "reported",
            "valid_from": "from",
            "valid_until": "until",
        },
        {"end_inclusive": False},
    )
    report = _pipeline(tmp_path, frame, [step], registry).compile().run()
    assert pl.read_parquet(report.output_file)["result"].to_list() == [day, None]
    assert report.rejected_rows == 2
    assert report.error_file is not None
    assert pl.read_parquet(report.error_file).sort("record_index", "code").select(
        "record_index", "code", "raw_value"
    ).rows() == [
        (0, "CLAIM_EVENT_OUTSIDE_PERIOD", None),
        (0, "CLAIM_REPORTED_BEFORE_EVENT", None),
        (2, "CLAIM_EVENT_OUTSIDE_PERIOD", None),
    ]


def test_vin_normalization_and_regulatory_check_digit(
    tmp_path: Path, registry: PluginRegistry
) -> None:
    raw = pl.DataFrame(
        {
            "vin": [
                " 1m8-gdm9axkp042788\n",
                _REGULATORY_VIN,
                _VIN_WITH_X.replace("X", "8"),
                _VIN_WITH_X.replace("0", "O"),
                _VIN_WITH_X[:-1],
                None,
            ]
        }
    )
    normalize = _step(
        "automotive.vin.normalize", {"vin": "vin"}, {"separator": "hyphen"}, output="vin"
    )
    validate = Step(
        id="validate",
        plugin="automotive.vin.validate",
        inputs={"vin": "vin"},
        output="vin",
        params={"profile": "us"},
    )
    report = _pipeline(tmp_path, raw, [normalize, validate], registry).compile().run()
    assert pl.read_parquet(report.output_file)["vin"].to_list() == [
        _VIN_WITH_X,
        _REGULATORY_VIN,
        None,
    ]
    assert report.error_counts_by_code == {"VIN_FORMAT_INVALID": 2, "VIN_CHECKSUM_INVALID": 1}
    leading = raw.slice(0, 0).vstack(
        pl.DataFrame({"vin": ["0" + _VIN_WITH_X[1:8] + "A" + _VIN_WITH_X[9:]]})
    )
    format_only = _step(validate.plugin, {"vin": "vin"}, {"profile": "format"})
    result = _pipeline(tmp_path, leading, [format_only], registry).compile().run()
    assert pl.read_parquet(result.output_file)["result"].item() == leading["vin"].item()


def test_odometer_conversion_exact_and_bounded(tmp_path: Path, registry: PluginRegistry) -> None:
    maximum_whole_km = Decimal("9" * 26)
    readings = [
        Decimal("1.234567"),
        Decimal("0"),
        maximum_whole_km,
        maximum_whole_km,
        Decimal("0.000000000001"),
        Decimal("-1"),
        Decimal("1"),
        None,
    ]
    frame = pl.DataFrame(
        {
            "reading": pl.Series(readings, dtype=pl.Decimal(38, 12)),
            "unit": ["mi", "mi", "km", "mi", "mi", "km", "miles", "km"],
        }
    )
    step = _step("automotive.odometer.convert", {"reading": "reading", "unit": "unit"})
    report = _pipeline(tmp_path, frame, [step], registry).compile().run()
    result = pl.read_parquet(report.output_file)["result"]
    assert result.dtype == pl.Decimal(38, 12)
    assert result.to_list() == [
        Decimal("1.234567") * Decimal("1.609344"),
        Decimal(0),
        maximum_whole_km,
        None,
    ]
    assert report.error_counts_by_code == {
        "ODOMETER_OVERFLOW": 2,
        "ODOMETER_NEGATIVE": 1,
        "ODOMETER_UNIT_UNKNOWN": 1,
    }
    original = report.output_file.read_bytes()
    with pytest.raises(PipelineAbort):
        _pipeline(tmp_path, frame, [step], registry, abort=True).compile().run()
    assert report.output_file.read_bytes() == original


def test_odometer_pair_requires_order_and_comparable_types(
    tmp_path: Path, registry: PluginRegistry
) -> None:
    start = datetime(2026, 1, 1, tzinfo=UTC)
    later = datetime(2026, 1, 2, tzinfo=UTC)
    frame = pl.DataFrame(
        {
            "previous_at": [start, start, start, later, None],
            "current_at": [later, later, start, start, later],
            "previous_km": pl.Series([Decimal("500")] * 5, dtype=pl.Decimal(15, 3)),
            "current_km": pl.Series(
                [Decimal("500"), Decimal("499"), Decimal("100"), None, Decimal("500")],
                dtype=pl.Decimal(15, 3),
            ),
        }
    )
    step = _step("automotive.odometer.compare", {column: column for column in frame.columns})
    report = _pipeline(tmp_path, frame, [step], registry).compile().run()
    assert pl.read_parquet(report.output_file)["result"].to_list() == [Decimal("500"), None]
    assert report.error_counts_by_code == {
        "ODOMETER_TIMESTAMP_ORDER_INVALID": 2,
        "ODOMETER_READING_DECREASED": 1,
    }
    with pytest.raises(StepValidationError, match="same Datetime"):
        _pipeline(
            tmp_path,
            frame.with_columns(pl.col("current_at").dt.replace_time_zone(None)),
            [step],
            registry,
        ).compile()


def test_manufacturer_format_and_exact_bom_keys(tmp_path: Path, registry: PluginRegistry) -> None:
    frame = pl.DataFrame(
        {
            "manufacturer": ["A", "AB", "A", "A", "B", "A", None],
            "part": [" 000a-B ", "C", "c", "C", "C", "ß", "C"],
        }
    )
    roles = {"manufacturer_id": "manufacturer", "mpn": "part"}
    params = {
        **_SNAPSHOT,
        "profiles": [
            {"manufacturer_id": "A", "pattern": "[A-Za-z0-9-]+", "trim": True},
            {"manufacturer_id": "AB", "pattern": "[A-Z]+", "uppercase": True},
        ],
    }
    normalize = _step("electronics.mpn.normalize", roles, params, output="part")
    catalog = [
        {"manufacturer_id": vendor, "mpn": part, "product_id": product, "package_code": "QFN-16"}
        for vendor, part, product in [
            ("A", "000a-B", "p0"),
            ("AB", "C", "p1"),
            ("A", "BC", "p2"),
            ("A", "c", "p3"),
        ]
    ]
    lookup = Step.model_validate(
        {
            "id": "bom",
            "plugin": "electronics.bom.lookup",
            "inputs": roles,
            "output": "result",
            "params": {**_SNAPSHOT, "entries": catalog},
        }
    )
    report = _pipeline(tmp_path, frame, [normalize, lookup], registry).compile().run()
    result = pl.read_parquet(report.output_file)
    assert result["part"].to_list() == ["000a-B", "C", "c", None]
    assert result["result"].struct.field("product_id").to_list() == ["p0", "p1", "p3", None]
    assert report.error_counts_by_code == {
        "MPN_PROFILE_UNKNOWN": 1,
        "MPN_FORMAT_INVALID": 1,
        "ELECTRONICS_PART_UNKNOWN": 1,
    }
    duplicate = _step(lookup.plugin, roles, {**_SNAPSHOT, "entries": [*catalog, catalog[0]]})
    with pytest.raises(StepValidationError, match="duplicate manufacturer and MPN"):
        _pipeline(tmp_path, frame, [duplicate], registry).compile()


def test_package_alias_requires_measurement_system(
    tmp_path: Path, registry: PluginRegistry
) -> None:
    frame = pl.DataFrame({"label": ["0603", "QFN16", "unknown", None]})
    params = {
        **_SNAPSHOT,
        "entries": [
            {"label": "0603", "measurement_system": "metric", "package_code": "metric-0603"},
            {"label": "0603", "measurement_system": "imperial", "package_code": "imperial-0603"},
            {"label": "QFN16", "package_code": "QFN-16"},
        ],
    }
    roles = {"package_label": "label"}
    step = _step("electronics.package.normalize", roles, params)
    report = _pipeline(tmp_path, frame, [step], registry).compile().run()
    assert report.error_counts_by_code == {"PACKAGE_CODE_AMBIGUOUS": 1, "PACKAGE_CODE_UNKNOWN": 1}
    metric = _step(step.plugin, roles, {**params, "measurement_system": "metric"})
    resolved = _pipeline(tmp_path, frame, [metric], registry).compile().run()
    assert pl.read_parquet(resolved.output_file)["result"].to_list() == [
        "metric-0603",
        "QFN-16",
        None,
    ]


@pytest.mark.parametrize(
    ("family", "texts", "amounts", "unit"),
    [
        (
            "resistance",
            ["4k7", "1 mΩ", "1 MΩ", "4F", "broken", "9" * 21 + " Ω", "3", None],
            [Decimal("4700"), Decimal("0.001"), Decimal("1000000")],
            "Ω",
        ),
        (
            "capacitance",
            ["100 nF", "1µF", "1μF", "4Ω", "broken", "0.0000000000000000001 F", "3", None],
            [Decimal("0.0000001"), Decimal("0.000001"), Decimal("0.000001")],
            "F",
        ),
    ],
)
def test_component_value_exact_si_and_syntax(
    tmp_path: Path,
    registry: PluginRegistry,
    family: str,
    texts: list[str | None],
    amounts: list[Decimal],
    unit: str,
) -> None:
    step = _step(
        "electronics.component_value.parse",
        {"value": "text"},
        {"family": family, "allow_embedded_marker": family == "resistance"},
    )
    report = _pipeline(tmp_path, pl.DataFrame({"text": texts}), [step], registry).compile().run()
    result = pl.read_parquet(report.output_file)["result"]
    assert result.struct.field("amount").to_list() == [*amounts, None]
    assert result.struct.field("unit").to_list() == [unit, unit, unit, None]
    assert result.struct.field("amount").dtype == pl.Decimal(38, 18)
    assert report.error_counts_by_code == {
        "COMPONENT_VALUE_INVALID": 1,
        "COMPONENT_UNIT_UNSUPPORTED": 2,
        "COMPONENT_VALUE_OVERFLOW": 1,
    }


def test_declaration_reports_missing_metadata_per_field(
    tmp_path: Path, registry: PluginRegistry
) -> None:
    issued = date(2026, 12, 12)
    frame = pl.DataFrame(
        {
            "issuer": ["Supplier", " "],
            "reference": ["DoC-1", None],
            "document_version": ["V1", "V1"],
            "manufacturer_id": ["Vendor", "Vendor"],
            "mpn": ["00ab", "00ab"],
            "issued_on": [issued, issued],
        }
    )
    step = _step(
        "electronics.declaration.validate_metadata",
        {column: column for column in frame.columns},
        _SNAPSHOT,
    )
    report = _pipeline(tmp_path, frame, [step], registry).compile().run()
    assert pl.read_parquet(report.output_file)["result"].to_list() == [
        {
            "issuer": "Supplier",
            "reference": "DoC-1",
            "document_version": "V1",
            "manufacturer_id": "Vendor",
            "mpn": "00ab",
            "issued_on": issued,
            "profile_version": "rev-1",
            "metadata_complete": True,
        }
    ]
    assert report.rejected_rows == 1
    assert report.error_counts_by_code == {"DECLARATION_METADATA_REQUIRED": 2}
