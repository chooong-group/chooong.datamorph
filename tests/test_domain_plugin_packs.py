"""Public pipeline coverage for the bundled insurance, automotive and electronics plugins."""

from collections.abc import Mapping
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path

import polars as pl
import pytest

from chooong.datamorph import Pipeline, PipelineAbort, PipelineConfig
from chooong.datamorph.plugins import PluginRegistry, Step, StepValidationError

OLD_START = "2025-01-01"
CUTOVER = "2025-03-01"
LATER = "2025-04-01"
VIN_WITH_X = "1M8GDM9AXKP042788"
REGULATORY_VIN = "1G4AH59H45G118341"
SNAPSHOT = {"source": "synthetic", "version": "rev-1"}


@pytest.fixture
def registry() -> PluginRegistry:
    return PluginRegistry.with_core()


def make_step(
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


def build_pipeline(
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
    step = make_step(plugin, {"policy_id": "policy"}, {"profile": profile}, output="policy")
    report = build_pipeline(tmp_path, frame, [step], registry).compile().run()
    assert pl.read_parquet(report.output_file)["policy"].to_list() == ["0042", None]
    assert report.error_counts_by_code == {"POLICY_ID_INVALID": 2}
    conflicting = {**profile, "reference_ids": [" ab-00-42 ", "AB-0042"]}
    bad = make_step(plugin, {"policy_id": "policy"}, {"profile": conflicting})
    with pytest.raises(StepValidationError, match="distinct reference policy IDs"):
        build_pipeline(tmp_path, frame, [bad], registry).compile()
    invalid_reference = {**profile, "reference_ids": ["ZZ-0042"]}
    bad = make_step(plugin, {"policy_id": "policy"}, {"profile": invalid_reference})
    with pytest.raises(StepValidationError, match="reference policy ID fails"):
        build_pipeline(tmp_path, frame, [bad], registry).compile()

    identity = make_step(
        plugin,
        {"policy_id": "policy"},
        {"profile": {"insurer_id": "ACME", "version": "ids-2", "pattern": None}},
    )
    canonical = pl.DataFrame({"policy": ["ab-00-42", "AB-00-42", None]})
    plain = build_pipeline(tmp_path, canonical, [identity], registry).compile().run()
    assert pl.read_parquet(plain.output_file)["result"].to_list() == canonical["policy"].to_list()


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
    step = make_step(
        "insurance.policy.period.validate",
        {"valid_from": "from", "valid_until": "until"},
        {"end_inclusive": inclusive, "allow_open_end": open_end},
    )
    report = build_pipeline(tmp_path, frame, [step], registry).compile().run()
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
        "valid_from": OLD_START,
        "valid_until": CUTOVER,
    }
    second = {**first, "revision": "new", "valid_from": CUTOVER, "valid_until": "2025-03-04"}
    open_period = {**first, "revision": "renewed", "valid_from": LATER, "valid_until": None}
    other = {**open_period, "insurer_id": "B", "policy_key": "B1", "valid_from": OLD_START}
    frame = pl.DataFrame(
        {
            "insurer": ["A", "A", "A", "A", "B", "Z", None, "A"],
            "policy": ["0001"] * 8,
            "when": [
                date.fromisoformat(x)
                for x in (
                    OLD_START,
                    CUTOVER,
                    "2025-03-04",
                    LATER,
                    CUTOVER,
                    LATER,
                    LATER,
                    "2024-12-15",
                )
            ],
        }
    )
    inputs = {"insurer_id": "insurer", "policy_id": "policy", "reference_date": "when"}
    snapshot = {**SNAPSHOT, "entries": [open_period, other, second, first]}
    step = make_step(
        "insurance.policy.lookup", inputs, {"end_inclusive": False, "snapshot": snapshot}
    )
    with pytest.raises(StepValidationError, match="allow_python_batch"):
        build_pipeline(tmp_path, frame, [step], registry, batch=False).compile()
    run = build_pipeline(tmp_path, frame, [step], registry).compile()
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
    invalid = make_step(step.plugin, inputs, {"end_inclusive": True, "snapshot": snapshot})
    with pytest.raises(StepValidationError, match="overlapping policy intervals"):
        build_pipeline(tmp_path, frame, [invalid], registry).compile()
    reversed_snapshot = {**snapshot, "entries": [{**first, "valid_until": "2024-12-31"}]}
    reversed_period = make_step(
        step.plugin, inputs, {"end_inclusive": False, "snapshot": reversed_snapshot}
    )
    with pytest.raises(StepValidationError, match="reversed or empty policy interval"):
        build_pipeline(tmp_path, frame, [reversed_period], registry).compile()
    amended = {**first, "valid_from": "2024-12-01"}
    corrected = {**snapshot, "version": "rev-2", "entries": [amended, second, open_period, other]}
    update = make_step(step.plugin, inputs, {"end_inclusive": False, "snapshot": corrected})
    update_report = build_pipeline(tmp_path, frame, [update], registry).compile().run()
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
    step = make_step(
        "insurance.claim.dates.validate",
        {
            "event_date": "event",
            "reported_on": "reported",
            "valid_from": "from",
            "valid_until": "until",
        },
        {"end_inclusive": False},
    )
    report = build_pipeline(tmp_path, frame, [step], registry).compile().run()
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
                REGULATORY_VIN,
                VIN_WITH_X.replace("X", "8"),
                VIN_WITH_X.replace("0", "O"),
                VIN_WITH_X[:-1],
                None,
            ]
        }
    )
    normalize = make_step(
        "automotive.vin.normalize", {"vin": "vin"}, {"separator": "hyphen"}, output="vin"
    )
    validate = Step(
        id="validate",
        plugin="automotive.vin.validate",
        inputs={"vin": "vin"},
        output="vin",
        params={"profile": "us"},
    )
    report = build_pipeline(tmp_path, raw, [normalize, validate], registry).compile().run()
    assert pl.read_parquet(report.output_file)["vin"].to_list() == [
        VIN_WITH_X,
        REGULATORY_VIN,
        None,
    ]
    assert report.error_counts_by_code == {"VIN_FORMAT_INVALID": 2, "VIN_CHECKSUM_INVALID": 1}
    leading = raw.slice(0, 0).vstack(
        pl.DataFrame({"vin": ["0" + VIN_WITH_X[1:8] + "A" + VIN_WITH_X[9:]]})
    )
    format_only = make_step(validate.plugin, {"vin": "vin"}, {"profile": "format"})
    result = build_pipeline(tmp_path, leading, [format_only], registry).compile().run()
    assert pl.read_parquet(result.output_file)["result"].item() == leading["vin"].item()


@pytest.mark.parametrize(
    ("separator", "accepted", "rejected"),
    [
        ("none", VIN_WITH_X, "1M8 GDM9AXKP042788"),
        ("space", "1M8 GDM9AXKP042788", "1M8-GDM9AXKP042788"),
    ],
)
def test_vin_normalizes_only_the_configured_separator(
    tmp_path: Path, registry: PluginRegistry, separator: str, accepted: str, rejected: str
) -> None:
    config = make_step("automotive.vin.normalize", {"vin": "vin"}, {"separator": separator})
    frame = pl.DataFrame({"vin": [accepted, rejected]})
    report = build_pipeline(tmp_path, frame, [config], registry).compile().run()
    assert pl.read_parquet(report.output_file)["result"].to_list() == [VIN_WITH_X]
    assert report.error_counts_by_code == {"VIN_FORMAT_INVALID": 1}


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
    step = make_step("automotive.odometer.convert", {"reading": "reading", "unit": "unit"})
    report = build_pipeline(tmp_path, frame, [step], registry).compile().run()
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
        build_pipeline(tmp_path, frame, [step], registry, abort=True).compile().run()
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
    step = make_step("automotive.odometer.compare", {column: column for column in frame.columns})
    report = build_pipeline(tmp_path, frame, [step], registry).compile().run()
    assert pl.read_parquet(report.output_file)["result"].to_list() == [Decimal("500"), None]
    assert report.error_counts_by_code == {
        "ODOMETER_TIMESTAMP_ORDER_INVALID": 2,
        "ODOMETER_READING_DECREASED": 1,
    }
    with pytest.raises(StepValidationError, match="same Datetime"):
        build_pipeline(
            tmp_path,
            frame.with_columns(pl.col("current_at").dt.replace_time_zone(None)),
            [step],
            registry,
        ).compile()
    with pytest.raises(StepValidationError, match="same Decimal"):
        build_pipeline(
            tmp_path,
            frame.with_columns(pl.col("current_km").cast(pl.Decimal(15, 2))),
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
        **SNAPSHOT,
        "profiles": [
            {"manufacturer_id": "A", "pattern": "[A-Za-z0-9-]+", "trim": True},
            {"manufacturer_id": "AB", "pattern": "[A-Z]+", "uppercase": True},
        ],
    }
    normalize = make_step("electronics.mpn.normalize", roles, params, output="part")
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
            "params": {**SNAPSHOT, "entries": catalog},
        }
    )
    report = build_pipeline(tmp_path, frame, [normalize, lookup], registry).compile().run()
    result = pl.read_parquet(report.output_file)
    assert result["part"].to_list() == ["000a-B", "C", "c", None]
    assert result["result"].struct.field("product_id").to_list() == ["p0", "p1", "p3", None]
    assert report.error_counts_by_code == {
        "MPN_PROFILE_UNKNOWN": 1,
        "MPN_FORMAT_INVALID": 1,
        "ELECTRONICS_PART_UNKNOWN": 1,
    }
    duplicate = make_step(lookup.plugin, roles, {**SNAPSHOT, "entries": [*catalog, catalog[0]]})
    with pytest.raises(StepValidationError, match="duplicate manufacturer and MPN"):
        build_pipeline(tmp_path, frame, [duplicate], registry).compile()
    invalid_pattern = make_step(
        normalize.plugin,
        roles,
        {**SNAPSHOT, "profiles": [{"manufacturer_id": "A", "pattern": "[A-Z"}]},
    )
    with pytest.raises(StepValidationError, match="invalid regex"):
        build_pipeline(tmp_path, frame, [invalid_pattern], registry).compile()


def test_package_alias_requires_measurement_system(
    tmp_path: Path, registry: PluginRegistry
) -> None:
    frame = pl.DataFrame({"label": ["0603", "QFN16", "unknown", None]})
    params = {
        **SNAPSHOT,
        "entries": [
            {"label": "0603", "measurement_system": "metric", "package_code": "metric-0603"},
            {"label": "0603", "measurement_system": "imperial", "package_code": "imperial-0603"},
            {"label": "QFN16", "package_code": "QFN-16"},
        ],
    }
    roles = {"package_label": "label"}
    step = make_step("electronics.package.normalize", roles, params)
    report = build_pipeline(tmp_path, frame, [step], registry).compile().run()
    assert report.error_counts_by_code == {"PACKAGE_CODE_AMBIGUOUS": 1, "PACKAGE_CODE_UNKNOWN": 1}
    metric = make_step(step.plugin, roles, {**params, "measurement_system": "metric"})
    resolved = build_pipeline(tmp_path, frame, [metric], registry).compile().run()
    assert pl.read_parquet(resolved.output_file)["result"].to_list() == [
        "metric-0603",
        "QFN-16",
        None,
    ]
    alias = {"label": "0603", "package_code": "other-0603"}
    for conflicting, message in (
        ({**alias, "measurement_system": "metric"}, "duplicate aliases"),
        (alias, "both unit-independent and unit-specific"),
    ):
        invalid = make_step(
            step.plugin, roles, {**SNAPSHOT, "entries": [*params["entries"], conflicting]}
        )
        with pytest.raises(StepValidationError, match=message):
            build_pipeline(tmp_path, frame, [invalid], registry).compile()


@pytest.mark.parametrize(
    ("family", "texts", "amounts", "unit"),
    [
        (
            "resistance",
            ["4k7", "4R7", "1 mΩ", "1 MΩ", "4F", "broken", "9" * 21 + " Ω", "3", None],
            [Decimal("4700"), Decimal("4.7"), Decimal("0.001"), Decimal("1000000")],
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
    step = make_step(
        "electronics.component_value.parse",
        {"value": "text"},
        {"family": family, "allow_embedded_marker": family == "resistance"},
    )
    report = (
        build_pipeline(tmp_path, pl.DataFrame({"text": texts}), [step], registry).compile().run()
    )
    result = pl.read_parquet(report.output_file)["result"]
    assert result.struct.field("amount").to_list() == [*amounts, None]
    assert result.struct.field("unit").to_list() == [unit] * len(amounts) + [None]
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
    step = make_step(
        "electronics.declaration.validate_metadata",
        {column: column for column in frame.columns},
        SNAPSHOT,
    )
    report = build_pipeline(tmp_path, frame, [step], registry).compile().run()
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
