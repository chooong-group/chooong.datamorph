"""Core plugin configuration and execution through public pipeline entry points."""

import json
import unicodedata
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path

import polars as pl
import pytest
from polars.testing import assert_frame_equal

from chooong.datamorph import Pipeline, PipelineAbort, PipelineConfig
from chooong.datamorph.plugins import StepValidationError


def make_config(
    tmp_path: Path,
    steps: list[dict[str, object]],
    *,
    reject: bool = False,
    overwrite: bool = False,
    wide: bool = False,
) -> PipelineConfig:
    return PipelineConfig.model_validate_json(
        json.dumps(
            {
                "schema_version": 1,
                "source": {"format": "parquet", "path": str(tmp_path / "input.parquet")},
                "steps": steps,
                "sink": {
                    "format": "parquet",
                    "path": str(tmp_path / "output.parquet"),
                    "overwrite": overwrite,
                    "wide_integers": "string" if wide else "reject",
                },
                "error_handling": {"action": "reject_row" if reject else "abort"},
            }
        )
    )


def value_step(
    plugin: str,
    params: dict[str, object] | None = None,
    *,
    column: str = "value",
    output: str = "value",
) -> dict[str, object]:
    return {
        "id": plugin,
        "plugin": plugin,
        "inputs": {"value": column},
        "output": output,
        "params": {} if params is None else params,
    }


def column_step(plugin: str, params: dict[str, object]) -> dict[str, object]:
    return {"id": plugin, "plugin": plugin, "params": params}


@pytest.mark.parametrize(
    ("params", "expected"), [({}, "STRASSE END"), ({"separator": "/"}, "/STRASSE/ END/")]
)
def test_text_plugins(tmp_path: Path, params: dict[str, object], expected: str) -> None:
    source = pl.DataFrame(
        {
            "value": ["straße", "iıİ", "e\u0301", None, ""],
            "*": ["", "", "", "", ""],
            "^tail$": ["\u00a0END", "", "", "x", ""],
        }
    )
    source.write_parquet(tmp_path / "input.parquet")
    config = make_config(
        tmp_path,
        [
            value_step("core.text.upper", output="upper"),
            {
                "id": "join",
                "plugin": "core.text.concat",
                "output": "joined",
                "params": {"columns": ["*", "upper", "^tail$", "*"], **params},
            },
        ],
    )
    result = pl.read_parquet(Pipeline(config).compile().run().output_file)
    separator = "/" if params else ""
    assert_frame_equal(
        result,
        source.with_columns(
            pl.Series("upper", ["STRASSE", "IIİ", "E\u0301", None, ""]),
            pl.Series(
                "joined",
                [
                    expected,
                    f"{separator}IIİ{separator * 2}",
                    f"{separator}E\u0301{separator * 2}",
                    None,
                    separator * 3,
                ],
            ),
        ),
    )


def test_unicode_cleanup_and_exact_mapping_match_python(tmp_path: Path) -> None:
    values = ["ΟΣ", "İ", "Ｅ\u0301", "Ⅳ", ".+", "", None]
    pl.DataFrame({"value": values}).write_parquet(tmp_path / "input.parquet")
    replacements = {"é": "mapped", "mapped": "must not recursively replace", ".+": "literal"}
    config = make_config(
        tmp_path,
        [
            value_step("core.text.lower", output="lower"),
            value_step(
                "core.text.normalize", {"form": "NFKC"}, column="lower", output="normalized"
            ),
            value_step(
                "core.mapping.replace",
                {"mapping": replacements},
                column="normalized",
                output="mapped",
            ),
        ],
    )
    result = pl.read_parquet(Pipeline(config).compile().run().output_file)
    lower = [value.lower() if value is not None else None for value in values]
    normalized = [
        unicodedata.normalize("NFKC", value) if value is not None else None for value in lower
    ]
    mapped = [replacements.get(value, value) if value is not None else None for value in normalized]
    assert result["lower"].to_list() == lower
    assert result["normalized"].to_list() == normalized
    assert result["mapped"].to_list() == mapped


@pytest.mark.parametrize(
    ("source", "replacement", "expected"),
    [
        (pl.Series("value", [True, None], dtype=pl.Boolean), False, False),
        (pl.Series("value", ["", None], dtype=pl.String), "*", "*"),
        (pl.Series("value", [-1, None], dtype=pl.Int8), -128, -128),
        (pl.Series("value", [0, None], dtype=pl.UInt128), 2**128 - 1, 2**128 - 1),
        (pl.Series("value", [0.0, None], dtype=pl.Float32), 0.125, 0.125),
        (
            pl.Series("value", [Decimal("0"), None], dtype=pl.Decimal(38, 4)),
            "9999999999999999999999999999999999.123400",
            Decimal("9999999999999999999999999999999999.1234"),
        ),
    ],
)
def test_fill_null_keeps_dtype_and_non_null_values(
    tmp_path: Path, source: pl.Series, replacement: object, expected: object
) -> None:
    source.to_frame().write_parquet(tmp_path / "input.parquet")
    config = make_config(
        tmp_path,
        [value_step("core.fill_null", {"value": replacement})],
        wide=source.dtype == pl.UInt128,
    )
    report = Pipeline(config).compile().run()
    result = pl.read_parquet(report.output_file)
    expected_values = pl.Series("value", [source[0], expected], dtype=source.dtype)
    if source.dtype == pl.UInt128:
        expected_values = expected_values.cast(pl.String)
    assert_frame_equal(result, expected_values.to_frame())


@pytest.mark.parametrize(
    ("dtype", "value"),
    [
        (pl.String(), False),
        (pl.Boolean(), 1),
        (pl.Int8(), 128),
        (pl.UInt64(), -1),
        (pl.UInt128(), 2**128),
        (pl.Int64(), 1.0),
        (pl.Float32(), 0.1),
        (pl.Float32(), 1e40),
        (pl.Float64(), 2**53 + 1),
        (pl.Decimal(3, 2), "1.001"),
        (pl.Decimal(3, 2), "10.00"),
        (pl.Decimal(3, 2), 0.5),
        (pl.Datetime("ms", "UTC"), "2026-01-01T00:00:00.0001Z"),
        (pl.String(), None),
    ],
)
@pytest.mark.parametrize("native", [False, True])
def test_fill_null_rejects_incompatible_or_inexact_literals(
    tmp_path: Path, dtype: pl.DataType, value: object, native: bool
) -> None:
    pl.DataFrame(schema={"value": dtype}).write_parquet(tmp_path / "input.parquet")
    config = make_config(tmp_path, [value_step("core.fill_null", {"value": value})])
    pipeline = Pipeline(config)
    with pytest.raises(StepValidationError, match=r"core\.fill_null.*value") as error:
        (pipeline.compile_native if native else pipeline.compile)()
    assert error.value.context is not None
    assert error.value.context.plugin_id == "core.fill_null"
    if native:
        assert error.value.context.config_path == ("steps", 0, "params", "value")
    assert not config.sink.path.exists()


def test_fill_datetime_keeps_nanoseconds_and_timezone(tmp_path: Path) -> None:
    dtype = pl.Datetime("ns", "Europe/Berlin")
    pl.DataFrame({"value": pl.Series([None], dtype=dtype)}).write_parquet(
        tmp_path / "input.parquet"
    )
    config = make_config(
        tmp_path, [value_step("core.fill_null", {"value": "1970-01-01T01:00:00.123456789+01:00"})]
    )
    result = pl.read_parquet(Pipeline(config).compile().run().output_file)
    assert result.schema == pl.Schema({"value": dtype})
    assert result["value"].cast(pl.Int64).to_list() == [123456789]


@pytest.mark.parametrize(
    ("values", "bounds", "survivors"),
    [
        (
            pl.Series("value", [2**128 - 2, 2**128 - 1, None], dtype=pl.UInt128),
            {"minimum": 2**128 - 1},
            [2**128 - 1, None],
        ),
        (
            pl.Series(
                "value",
                [
                    Decimal("9999999999999999999999999999999999.1233"),
                    Decimal("9999999999999999999999999999999999.1234"),
                    Decimal("9999999999999999999999999999999999.1235"),
                    None,
                ],
                dtype=pl.Decimal(38, 4),
            ),
            {
                "minimum": "9999999999999999999999999999999999.1234",
                "maximum": "9999999999999999999999999999999999.1234",
            },
            [Decimal("9999999999999999999999999999999999.1234"), None],
        ),
        (
            pl.Series(
                "value", [float("nan"), float("inf"), float("-inf"), 0.125, None], dtype=pl.Float32
            ),
            {"maximum": 0.125},
            [float("-inf"), 0.125, None],
        ),
    ],
)
def test_range_uses_inclusive_typed_bounds(
    tmp_path: Path, values: pl.Series, bounds: dict[str, object], survivors: list[object]
) -> None:
    values.to_frame().write_parquet(tmp_path / "input.parquet")
    config = make_config(
        tmp_path,
        [value_step("core.validate.range", bounds, output="checked")],
        reject=True,
        wide=values.dtype == pl.UInt128,
    )
    report = Pipeline(config).compile().run()
    expected = pl.Series("value", survivors, dtype=values.dtype)
    if values.dtype == pl.UInt128:
        expected = expected.cast(pl.String)
    assert_frame_equal(
        pl.read_parquet(report.output_file),
        expected.to_frame().with_columns(pl.col("value").alias("checked")),
    )
    assert report.rejected_rows == report.error_count == len(values) - len(survivors)
    assert report.error_counts_by_code == {"VALUE_OUT_OF_RANGE": report.error_count}


@pytest.mark.parametrize(
    ("dtype", "bounds", "message"),
    [
        (pl.Int8(), {}, "specify at least one"),
        (pl.Int8(), {"maximum": 128}, "integer in the declared range"),
        (pl.Int8(), {"minimum": 2, "maximum": 1}, "minimum must be less"),
        (pl.Int64(), {"minimum": True}, "params"),
        (pl.Decimal(3, 2), {"minimum": "0.001"}, "declared precision and scale"),
        (pl.String(), {"maximum": 1}, "expected an Integer, Float or Decimal"),
    ],
)
@pytest.mark.parametrize("native", [False, True])
def test_range_rejects_invalid_bounds(
    tmp_path: Path, dtype: pl.DataType, bounds: dict[str, object], message: str, native: bool
) -> None:
    pl.DataFrame(schema={"value": dtype}).write_parquet(tmp_path / "input.parquet")
    config = make_config(tmp_path, [value_step("core.validate.range", bounds)])
    pipeline = Pipeline(config)
    with pytest.raises(StepValidationError, match=message):
        (pipeline.compile_native if native else pipeline.compile)()
    assert not config.sink.path.exists()


def test_select_and_simultaneous_rename_preserve_order(tmp_path: Path) -> None:
    pl.DataFrame({"value": [7, 3], "*": [1, None], "^tail$": [4, 8]}).write_parquet(
        tmp_path / "input.parquet"
    )
    config = make_config(
        tmp_path,
        [
            column_step("core.columns.select", {"columns": ["^tail$", "*", "value"]}),
            column_step("core.columns.rename", {"mapping": {"*": "value", "value": "*"}}),
        ],
    )
    report = Pipeline(config).compile().run()
    result = pl.read_parquet(report.output_file)
    assert result.columns == ["^tail$", "value", "*"]
    assert result.rows() == [(4, 1, 7), (8, None, 3)]
    assert report.input_rows == report.output_rows == 2


@pytest.mark.parametrize(
    ("step", "message"),
    [
        (value_step("core.text.upper", column="other"), "requires String"),
        (value_step("core.text.upper", {"separator": "-"}), "Extra inputs"),
        (value_step("core.validate.required", {"value": False}), "Extra inputs"),
        (
            {
                "id": "join",
                "plugin": "core.text.concat",
                "output": "label",
                "params": {"columns": []},
            },
            "at least 1",
        ),
        (
            {
                "id": "join",
                "plugin": "core.text.concat",
                "output": "label",
                "params": {"columns": ["value", "other"]},
            },
            "requires String",
        ),
        (
            {
                "id": "join",
                "plugin": "core.text.concat",
                "output": "label",
                "params": {"columns": ["missing"]},
            },
            "missing input column",
        ),
        (column_step("core.columns.select", {"columns": []}), "at least 1"),
        (column_step("core.columns.select", {"columns": ["value", "value"]}), "duplicate names"),
        (column_step("core.columns.select", {"columns": ["missing"]}), "missing column"),
        (column_step("core.columns.rename", {"mapping": {"missing": "new"}}), "missing column"),
        (
            column_step("core.columns.rename", {"mapping": {"value": "new", "other": "new"}}),
            "duplicate targets",
        ),
        (column_step("core.columns.rename", {"mapping": {"value": "other"}}), "untouched columns"),
    ],
)
@pytest.mark.parametrize("native", [False, True])
def test_core_compile_rejects_invalid_parameters_and_columns(
    tmp_path: Path, step: dict[str, object], message: str, native: bool
) -> None:
    pl.DataFrame({"value": ["a"], "other": [1]}).write_parquet(tmp_path / "input.parquet")
    config = make_config(tmp_path, [step])
    pipeline = Pipeline(config)
    with pytest.raises(StepValidationError, match=message):
        (pipeline.compile_native if native else pipeline.compile)()


def test_removed_columns_and_private_index_are_invisible(tmp_path: Path) -> None:
    pl.DataFrame({"value": ["a"], "other": ["b"]}).write_parquet(tmp_path / "input.parquet")
    config = make_config(
        tmp_path,
        [
            column_step("core.columns.select", {"columns": ["value"]}),
            column_step("core.columns.rename", {"mapping": {"value": "label"}}),
            value_step("core.text.upper", column="value"),
        ],
    )
    with pytest.raises(StepValidationError, match="missing input column 'value'"):
        Pipeline(config).compile()
    config = make_config(
        tmp_path,
        [column_step("core.columns.select", {"columns": ["__datamorph_issue_0"]})],
        reject=True,
    )
    with pytest.raises(StepValidationError, match="missing column"):
        Pipeline(config).compile()


def test_abort_keeps_pending_required_mask_through_rename_and_select(tmp_path: Path) -> None:
    pl.DataFrame({"value": ["", None], "id": [3, 4]}).write_parquet(tmp_path / "input.parquet")
    target = tmp_path / "output.parquet"
    pl.DataFrame({"existing": ["preserved"]}).write_parquet(target)
    before = target.read_bytes()
    config = make_config(
        tmp_path,
        [
            value_step("core.validate.required", output="copy"),
            column_step("core.columns.rename", {"mapping": {"value": "__datamorph_issue_0"}}),
            column_step("core.columns.select", {"columns": ["id", "__datamorph_issue_0"]}),
        ],
        overwrite=True,
    )
    plan = Pipeline(config).compile()
    with pytest.raises(PipelineAbort) as error:
        plan.run()
    assert error.value.code == "REQUIRED_VALUE_MISSING"
    assert error.value.step_id == error.value.plugin_id == "core.validate.required"
    assert error.value.field == "value"
    assert target.read_bytes() == before
    assert set(tmp_path.iterdir()) == {config.source.path, target}


def test_required_after_normalize_rejects_only_nulls_and_exact_markers(tmp_path: Path) -> None:
    pl.DataFrame({"value": ["N/A", "n/a", "N/A ", "", None]}).write_parquet(
        tmp_path / "input.parquet"
    )
    config = make_config(
        tmp_path,
        [
            value_step("core.null.normalize", {"values": ["N/A", "N/A"]}),
            value_step("core.validate.required"),
        ],
        reject=True,
    )
    settings = config.model_dump(mode="json")
    settings["error_handling"] = {
        "action": "reject_row",
        "sink": {"format": "ndjson", "path": str(tmp_path / "errors.ndjson")},
    }
    report = Pipeline(PipelineConfig.model_validate(settings)).compile().run()
    assert pl.read_parquet(report.output_file)["value"].to_list() == ["n/a", "N/A ", ""]
    assert report.error_counts_by_code == {"REQUIRED_VALUE_MISSING": 2}
    assert report.error_file is not None
    assert pl.read_ndjson(report.error_file).select("record_index", "message").rows() == [
        (0, "Required value is null"),
        (4, "Required value is null"),
    ]


def test_regional_decimal_validates_syntax_and_scale(tmp_path: Path) -> None:
    values = [
        " +000.000.001,2300 ",
        "12.34,00",
        "1,234",
        "999.999.999.999.999.999.999.999.999.999.999.999,99",
        "1.000.000.000.000.000.000.000.000.000.000.000.000,00",
        "١,٢",
        "1,20\n2,30",
        None,
    ]
    pl.DataFrame({"value": values}).write_parquet(tmp_path / "input.parquet")
    step = value_step(
        "core.number.parse_decimal",
        {"decimal_separator": ",", "grouping_separator": ".", "precision": 38, "scale": 2},
        output="amount",
    )
    config = make_config(tmp_path, [step], reject=True)
    report = Pipeline(config).compile().run()
    result = pl.read_parquet(report.output_file)
    assert result.schema["amount"] == pl.Decimal(38, 2)
    assert result["amount"].to_list() == [Decimal("1.23"), Decimal("9" * 36 + ".99"), None]
    assert report.error_counts_by_code == {"NUMBER_INVALID": 5}


@pytest.mark.parametrize(
    ("mode", "expected"),
    [
        ("half_to_even", Decimal("0")),
        ("half_away_from_zero", Decimal("1")),
    ],
)
def test_money_round_handles_scale_38_and_signed_ties(
    tmp_path: Path, mode: str, expected: Decimal
) -> None:
    # A Decimal(38,38) cannot hold the intermediate value 1 at scale 38.
    source = pl.DataFrame(
        {"value": [Decimal("0.5"), Decimal("-0.5"), Decimal("0." + "9" * 38), None]},
        schema={"value": pl.Decimal(38, 38)},
    )
    source.write_parquet(tmp_path / "input.parquet")
    config = make_config(tmp_path, [value_step("core.money.round", {"scale": 0, "mode": mode})])
    result = pl.read_parquet(Pipeline(config).compile().run().output_file)
    assert result.schema["value"] == pl.Decimal(38, 0)
    assert result["value"].to_list() == [expected, -expected, Decimal("1"), None]


def test_money_round_trip_with_grouping_and_rounding(tmp_path: Path) -> None:
    source = pl.DataFrame(
        {"value": ["EUR\u00a0-1\u202f234,565", "EUR\u00a01,235", "USD\u00a01,235", None]}
    )
    source.write_parquet(tmp_path / "input.parquet")
    format_params: dict[str, object] = {
        "decimal_separator": ",",
        "grouping_separator": "\u202f",
        "currency": "EUR",
        "placement": "prefix",
        "separator": "\u00a0",
    }
    config = make_config(
        tmp_path,
        [
            value_step(
                "core.money.parse", {**format_params, "precision": 10, "scale": 3}, output="money"
            ),
            value_step("core.struct.field", {"field": "amount"}, column="money", output="amount"),
            value_step(
                "core.money.round",
                {"scale": 2, "mode": "half_away_from_zero"},
                column="amount",
                output="rounded",
            ),
            value_step("core.money.format", format_params, column="rounded", output="display"),
        ],
        reject=True,
    )
    report = Pipeline(config).compile().run()
    result = pl.read_parquet(report.output_file)
    assert result["rounded"].to_list() == [Decimal("-1234.57"), Decimal("1.24"), None]
    assert result["display"].to_list() == ["EUR\u00a0-1\u202f234,57", "EUR\u00a01,24", None]
    assert result["money"].struct.field("currency").to_list() == ["EUR", "EUR", None]
    assert report.error_counts_by_code == {"MONEY_INVALID": 1}


def test_dates_parse_and_add_calendar_month_before_days(tmp_path: Path) -> None:
    pl.DataFrame(
        {"value": ["31.01.2024", "29.02.2025", "1.02.2024", "31.12.9999", None]}
    ).write_parquet(tmp_path / "input.parquet")
    config = make_config(
        tmp_path,
        [
            value_step("core.date.parse", {"format": "%d.%m.%Y"}, output="date"),
            value_step("core.date.add", {"months": 1, "days": 1}, column="date", output="next"),
            value_step(
                "core.date.format", {"format": "%Y-%m-%d"}, column="next", output="formatted"
            ),
        ],
        reject=True,
    )
    report = Pipeline(config).compile().run()
    assert pl.read_parquet(report.output_file)["formatted"].to_list() == ["2024-03-01", None]
    assert report.error_counts_by_code == {"DATE_INVALID": 2, "DATE_OUT_OF_RANGE": 1}


def test_date_difference_and_iso_parts_match_gregorian_reference(tmp_path: Path) -> None:
    starts = [date(2019, 12, 30), date(2021, 1, 1), date(1, 1, 1), None]
    ends = [date(2020, 1, 2), date(2020, 12, 31), date(9999, 12, 31), date(2020, 2, 29)]
    pl.DataFrame({"start": starts, "end": ends}).write_parquet(tmp_path / "input.parquet")
    weeks = value_step("core.date.extract", {"part": "iso_week"}, column="start", output="iso_week")
    years = value_step("core.date.extract", {"part": "iso_year"}, column="start", output="iso_year")
    years["id"] = "extract_iso_year"
    config = make_config(
        tmp_path,
        [
            {
                "id": "diff",
                "plugin": "core.date.diff",
                "inputs": {"start": "start", "end": "end"},
                "output": "days",
            },
            weeks,
            years,
        ],
    )
    result = pl.read_parquet(Pipeline(config).compile().run().output_file)
    assert result["days"].to_list() == [
        (end - start).days if start is not None else None
        for start, end in zip(starts, ends, strict=True)
    ]
    assert result["iso_week"].to_list() == [
        start.isocalendar().week if start is not None else None for start in starts
    ]
    assert result["iso_year"].to_list() == [
        start.isocalendar().year if start is not None else None for start in starts
    ]


@pytest.mark.parametrize(
    ("ambiguous", "nonexistent", "indexes", "utc_ticks", "errors"),
    [
        ("earliest", "null", [0, 1, 2, 3], [None, 1_792_888_200_000_000_123, 123, None], 0),
        ("latest", "error", [1, 2, 3], [1_792_891_800_000_000_123, 123, None], 1),
        ("error", "null", [0, 2, 3], [None, 123, None], 1),
        ("null", "error", [1, 2, 3], [None, 123, None], 1),
        ("error", "error", [2, 3], [123, None], 2),
    ],
)
def test_timezone_localize_dst_policies_preserve_nanoseconds(
    tmp_path: Path,
    ambiguous: str,
    nonexistent: str,
    indexes: list[int],
    utc_ticks: list[int | None],
    errors: int,
) -> None:
    local = pl.Series(
        "value",
        [
            datetime(2026, 3, 29, 2, 30),
            datetime(2026, 10, 25, 2, 30),
            datetime(1970, 1, 1, 1),
            None,
        ],
        dtype=pl.Datetime("ns"),
    )
    source = (local.cast(pl.Int64) + 123).cast(pl.Datetime("ns")).to_frame().with_row_index("id")
    source.write_parquet(tmp_path / "input.parquet")
    config = make_config(
        tmp_path,
        [
            value_step(
                "core.timezone.localize",
                {"timezone": "Europe/Berlin", "ambiguous": ambiguous, "nonexistent": nonexistent},
                output="localized",
            ),
            value_step(
                "core.timezone.convert", {"timezone": "UTC"}, column="localized", output="utc"
            ),
        ],
        reject=True,
    )
    report = Pipeline(config).compile().run()
    result = pl.read_parquet(report.output_file)
    assert result["id"].to_list() == indexes
    assert result.schema["utc"] == pl.Datetime("ns", "UTC")
    assert result["utc"].cast(pl.Int64).to_list() == utc_ticks
    assert report.error_counts_by_code == ({"LOCAL_TIME_INVALID": errors} if errors else {})


def test_lookup_after_validation_keeps_original_record_indexes(tmp_path: Path) -> None:
    pl.DataFrame({"value": ["A-01", "xyz", "N/A", "B-00", "C-00", None]}).write_parquet(
        tmp_path / "input.parquet"
    )
    config = make_config(
        tmp_path,
        [
            value_step("core.null.normalize", {"values": ["N/A"]}),
            value_step("core.validate.regex", {"pattern": r"\A[A-Z]-[0-9]{2}\z"}),
            value_step(
                "core.lookup",
                {"version": "2026-12", "mapping": {"A-01": "4711", "C-00": ""}},
                output="sku",
            ),
        ],
        reject=True,
    )
    settings = config.model_dump(mode="json")
    settings["error_handling"] = {
        "action": "reject_row",
        "sink": {"format": "ndjson", "path": str(tmp_path / "errors.ndjson")},
    }
    report = Pipeline(PipelineConfig.model_validate(settings)).compile().run()
    assert pl.read_parquet(report.output_file)["sku"].to_list() == ["4711", None, "", None]
    assert report.rejected_rows == report.error_count == 2
    events = pl.read_ndjson(tmp_path / "errors.ndjson")
    assert events.select("record_index", "code", "field").rows() == [
        (1, "REGEX_MISMATCH", "value"),
        (3, "LOOKUP_KEY_UNKNOWN", "value"),
    ]
    assert events["message"].to_list() == [
        "Value does not match the configured pattern",
        "Key is absent from the configured reference data",
    ]


@pytest.mark.parametrize(
    ("plugin", "params", "message"),
    [
        (
            "core.number.parse_decimal",
            {"decimal_separator": ",", "grouping_separator": ",", "precision": 2, "scale": 2},
            "separators must differ",
        ),
        ("core.lookup", {"mapping": {"A": "B"}}, "required"),
        ("core.date.parse", {"format": "%d/%m"}, "required date/time field"),
        ("core.datetime.parse", {"format": "%H:%M:%S"}, "required date/time field"),
        (
            "core.text.replace",
            {"pattern": "[", "replacement": "", "regex": True},
            "valid Polars regex",
        ),
        ("core.validate.regex", {"pattern": "["}, "valid Polars regex"),
        ("core.currency.normalize", {"aliases": {"EUR": "USD", "€": "EUR"}}, "conflicting alias"),
    ],
)
@pytest.mark.parametrize("native", [False, True])
def test_standard_plugins_fail_invalid_configuration_at_compile(
    tmp_path: Path, plugin: str, params: dict[str, object], message: str, native: bool
) -> None:
    pl.DataFrame(schema={"value": pl.String}).write_parquet(tmp_path / "input.parquet")
    config = make_config(tmp_path, [value_step(plugin, params)])
    pipeline = Pipeline(config)
    with pytest.raises(StepValidationError, match=message):
        (pipeline.compile_native if native else pipeline.compile)()
    assert not config.sink.path.exists()


def test_currency_aliases_normalize_before_binding_and_keep_nulls(tmp_path: Path) -> None:
    pl.DataFrame({"value": ["eur", " straße ", "STRASSE", "usd", "?", None]}).write_parquet(
        tmp_path / "input.parquet"
    )
    step = value_step(
        "core.currency.normalize",
        {"aliases": {" Straße ": "EUR", "strasse": "EUR", "US Dollar": "USD"}},
        output="currency",
    )
    report = Pipeline(make_config(tmp_path, [step], reject=True)).compile().run()
    assert pl.read_parquet(report.output_file)["currency"].to_list() == [
        "EUR",
        "EUR",
        "EUR",
        "USD",
        None,
    ]
    assert report.error_counts_by_code == {"CURRENCY_UNKNOWN": 1}


def test_datetime_parser_requires_complete_offset_and_preserves_microseconds(
    tmp_path: Path,
) -> None:
    pl.DataFrame(
        {
            "value": [
                "2026-12-31T15:30:00.123456+01:00",
                "2026-12-31T14:30:00.123456Z",
                "2026-12-31T14:30:00.123456",
                "2026-12-31T14:30:00.123456-00:00",
                "2026-12-31T14:30:60.123456Z",
                None,
            ]
        }
    ).write_parquet(tmp_path / "input.parquet")
    config = make_config(
        tmp_path,
        [value_step("core.datetime.parse", {"format": "%Y-%m-%dT%H:%M:%S%.6f%:z"})],
        reject=True,
    )
    report = Pipeline(config).compile().run()
    instant = datetime(2026, 12, 31, 14, 30, 0, 123456, tzinfo=UTC)
    result = pl.read_parquet(report.output_file)
    assert result.schema["value"] == pl.Datetime("us", "UTC")
    assert result["value"].to_list() == [instant, instant, None]
    assert report.error_counts_by_code == {"DATETIME_INVALID": 3}


def test_conditional_and_compare_preserve_nulls_and_reject_nan(tmp_path: Path) -> None:
    pl.DataFrame(
        {
            "value": [1.0, float("nan"), 2.0, None, 1.0],
            "fallback": [2.0, 2.0, None, 3.0, 0.0],
            "use_value": [True, False, None, True, False],
        }
    ).write_parquet(tmp_path / "input.parquet")
    config = make_config(
        tmp_path,
        [
            {
                "id": "compare",
                "plugin": "core.validate.compare",
                "inputs": {"value": "value", "other": "fallback"},
                "output": "checked",
                "params": {"operator": "le"},
            },
            {
                "id": "choose",
                "plugin": "core.conditional.when",
                "inputs": {"condition": "use_value", "then": "checked", "otherwise": "fallback"},
                "output": "result",
            },
        ],
        reject=True,
    )
    report = Pipeline(config).compile().run()
    assert pl.read_parquet(report.output_file)["result"].to_list() == [1.0, None, None]
    assert report.error_counts_by_code == {"COMPARISON_FAILED": 2}


def test_conditional_preserves_selected_nested_nulls(tmp_path: Path) -> None:
    long_value = "a string stored in a shared Arrow buffer"
    source = pl.DataFrame(
        {
            "condition": [False, True, None, False, True, False],
            "preferred": [[], [long_value, None], ["skip"], [], None, []],
            "fallback": [["first"], [], ["fallback"], None, ["skip"], ["last"]],
        }
    )
    source.write_parquet(tmp_path / "input.parquet")
    config = make_config(
        tmp_path,
        [
            {
                "id": "choose",
                "plugin": "core.conditional.when",
                "inputs": {
                    "condition": "condition",
                    "then": "preferred",
                    "otherwise": "fallback",
                },
                "output": "chosen",
            },
        ],
    )
    output = pl.read_parquet(Pipeline(config).compile().run().output_file)
    expected = pl.Series(
        "chosen",
        [["first"], [long_value, None], ["fallback"], None, None, ["last"]],
        dtype=pl.List(pl.String),
    )
    assert_frame_equal(output, source.with_columns(expected))


def test_split_extracts_literal_fields_and_keeps_unsplit_remainder(tmp_path: Path) -> None:
    pl.DataFrame({"value": ["Aβ|β|Cβ|D", "Aβ|", "", "β|B", None]}).write_parquet(
        tmp_path / "input.parquet"
    )
    config = make_config(
        tmp_path,
        [
            value_step(
                "core.columns.split",
                {"separator": "β|", "fields": ["first", "*", "last"]},
                output="parts",
            ),
            value_step("core.struct.field", {"field": "*"}, column="parts", output="selected"),
        ],
    )
    report = Pipeline(config).compile().run()
    result = pl.read_parquet(report.output_file)
    assert result["selected"].to_list() == ["", "", None, "B", None]
    assert result["parts"].to_list() == [
        {"first": "A", "*": "", "last": "Cβ|D"},
        {"first": "A", "*": "", "last": None},
        {"first": "", "*": None, "last": None},
        {"first": "", "*": "B", "last": None},
        None,
    ]
    duplicate = make_config(
        tmp_path, [value_step("core.columns.split", {"separator": "β|", "fields": ["x", "x"]})]
    )
    with pytest.raises(StepValidationError, match="fields must be unique"):
        Pipeline(duplicate).compile()


def test_cast_rejects_overflow_fractions_and_negative_zero(tmp_path: Path) -> None:
    values = pl.Series("value", [127.0, 128.0, -0.0, 1.5, None])
    values.to_frame().write_parquet(tmp_path / "input.parquet")
    config = make_config(
        tmp_path, [value_step("core.cast", {"dtype": "Int8"}, output="converted")], reject=True
    )
    report = Pipeline(config).compile().run()
    assert report.error_counts_by_code == {"CAST_INVALID": 3}
    actual = pl.read_parquet(report.output_file)
    assert actual["converted"].dtype == pl.Int8
    assert actual["converted"].to_list() == [127, None]


@pytest.mark.parametrize(
    ("mode", "expected", "errors"),
    [
        ("exact", [1.5, None], 7),
        ("nearest", [1.5, 1.0, 1.0, 1.0 + 2**-23, -(1.0 + 2**-23), (2 - 2**-23) * 2**127, None], 2),
    ],
)
def test_cast_float32_handles_binary32_midpoints(
    tmp_path: Path, mode: str, expected: list[float | None], errors: int
) -> None:
    # Between 1 and 1 + 2**-23 the exact midpoint is
    # 1.000000059604644775390625. The adjacent decimal literals straddle it.
    literals = [
        "1.5",
        "1.000000059604644775390624",
        "1.000000059604644775390625",
        "1.000000059604644775390626",
        "-1.000000059604644775390626",
        "3.40282356779733661637539395458142568447e38",
        "3.40282356779733661637539395458142568448e38",
        "1e-46",
        None,
    ]
    pl.DataFrame({"value": literals}).write_parquet(tmp_path / "input.parquet")
    config = make_config(
        tmp_path,
        [value_step("core.cast", {"dtype": "Float32", "float_rounding": mode}, output="rounded")],
        reject=True,
    )
    report = Pipeline(config).compile().run()
    result = pl.read_parquet(report.output_file)
    assert result.schema["rounded"] == pl.Float32
    assert result["rounded"].to_list() == expected
    assert report.error_counts_by_code == {"CAST_INVALID": errors}


def test_cast_checks_nested_values_and_fixed_width(tmp_path: Path) -> None:
    source = pl.DataFrame({"value": [[1, None], [1], [1, 200], None]})
    source.write_parquet(tmp_path / "input.parquet")
    config = make_config(
        tmp_path,
        [value_step("core.cast", {"dtype": "Array(Int8,2)"}, output="converted")],
        reject=True,
    )
    report = Pipeline(config).compile().run()
    assert report.error_counts_by_code == {"CAST_INVALID": 2}
    assert pl.read_parquet(report.output_file)["converted"].to_list() == [[1, None], None]


def test_cast_decimal_scale_rejects_nonzero_discarded_digits_and_overflow(tmp_path: Path) -> None:
    source = pl.Series(
        "value",
        [Decimal(value) for value in ("12.340", "-12.345", "99.990", "100.000")] + [None],
        dtype=pl.Decimal(9, 3),
    )
    source.to_frame().write_parquet(tmp_path / "input.parquet")
    config = make_config(
        tmp_path,
        [value_step("core.cast", {"dtype": "Decimal(4,2)"}, output="amount")],
        reject=True,
    )
    report = Pipeline(config).compile().run()
    result = pl.read_parquet(report.output_file)["amount"]
    assert result.dtype == pl.Decimal(4, 2)
    assert result.to_list() == [Decimal("12.34"), Decimal("99.99"), None]
    assert report.error_counts_by_code == {"CAST_INVALID": 2}


def test_timezone_plugins_accept_iana_etc_gmt_zones(tmp_path: Path) -> None:
    # IANA's etcetera file uses POSIX signs: Etc/GMT+5 is UTC minus five hours.
    pl.DataFrame({"value": [datetime(2026, 1, 3, 10), None]}).write_parquet(
        tmp_path / "input.parquet"
    )
    config = make_config(
        tmp_path,
        [
            value_step(
                "core.timezone.localize",
                {"timezone": "Etc/GMT+5", "ambiguous": "error", "nonexistent": "error"},
                output="local",
            ),
            value_step(
                "core.timezone.convert", {"timezone": "Etc/GMT-3"}, column="local", output="target"
            ),
        ],
    )
    target = pl.read_parquet(Pipeline(config).compile().run().output_file)["target"]
    assert target.dtype == pl.Datetime("us", "Etc/GMT-3")
    assert target.dt.hour().to_list() == [18, None]
    assert target.dt.convert_time_zone("UTC").to_list() == [
        datetime(2026, 1, 3, 15, tzinfo=UTC),
        None,
    ]
