"""Core plugin configuration and execution through public pipeline entry points."""

import json
from decimal import Decimal
from pathlib import Path

import polars as pl
import pytest
from polars.testing import assert_frame_equal

from chooong.datamorph import Pipeline, PipelineAbort, PipelineConfig
from chooong.datamorph.plugins import StepValidationError


def _config(
    tmp_path: Path,
    steps: list[dict[str, object]],
    *,
    reject: bool = False,
    overwrite: bool = False,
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
                },
                "error_handling": {"action": "reject_row" if reject else "abort"},
            }
        )
    )


def _value_step(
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


def _column_step(plugin: str, params: dict[str, object]) -> dict[str, object]:
    return {"id": plugin, "plugin": plugin, "params": params}


@pytest.mark.parametrize(
    ("params", "expected"), [({}, "STRASSE END"), ({"separator": "/"}, "/STRASSE/ END")]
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
    config = _config(
        tmp_path,
        [
            _value_step("core.text.upper", output="upper"),
            {
                "id": "join",
                "plugin": "core.text.concat",
                "output": "joined",
                "params": {"columns": ["*", "upper", "^tail$"], **params},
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
                    f"{separator}IIİ{separator}",
                    f"{separator}E\u0301{separator}",
                    None,
                    separator * 2,
                ],
            ),
        ),
    )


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
    config = _config(tmp_path, [_value_step("core.fill_null", {"value": replacement})])
    report = Pipeline(config).compile().run()
    result = pl.read_parquet(report.output_file)
    assert_frame_equal(
        result, pl.Series("value", [source[0], expected], dtype=source.dtype).to_frame()
    )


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
def test_fill_null_rejects_incompatible_or_inexact_literals(
    tmp_path: Path, dtype: pl.DataType, value: object
) -> None:
    pl.DataFrame(schema={"value": dtype}).write_parquet(tmp_path / "input.parquet")
    config = _config(tmp_path, [_value_step("core.fill_null", {"value": value})])
    with pytest.raises(StepValidationError, match=r"core\.fill_null.*value"):
        Pipeline(config).compile()
    assert not config.sink.path.exists()


def test_fill_datetime_keeps_nanoseconds_and_timezone(tmp_path: Path) -> None:
    dtype = pl.Datetime("ns", "Europe/Berlin")
    pl.DataFrame({"value": pl.Series([None], dtype=dtype)}).write_parquet(
        tmp_path / "input.parquet"
    )
    config = _config(
        tmp_path, [_value_step("core.fill_null", {"value": "1970-01-01T01:00:00.123456789+01:00"})]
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
            pl.Series("value", [float("nan"), 0.25, 0.125, None], dtype=pl.Float32),
            {"maximum": 0.125},
            [0.125, None],
        ),
    ],
)
def test_range_uses_inclusive_typed_bounds(
    tmp_path: Path, values: pl.Series, bounds: dict[str, object], survivors: list[object]
) -> None:
    values.to_frame().write_parquet(tmp_path / "input.parquet")
    config = _config(
        tmp_path, [_value_step("core.validate.range", bounds, output="checked")], reject=True
    )
    report = Pipeline(config).compile().run()
    assert_frame_equal(
        pl.read_parquet(report.output_file),
        pl.DataFrame(
            {"value": survivors, "checked": survivors},
            schema={"value": values.dtype, "checked": values.dtype},
        ),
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
def test_range_rejects_invalid_bounds(
    tmp_path: Path, dtype: pl.DataType, bounds: dict[str, object], message: str
) -> None:
    pl.DataFrame(schema={"value": dtype}).write_parquet(tmp_path / "input.parquet")
    config = _config(tmp_path, [_value_step("core.validate.range", bounds)])
    with pytest.raises(StepValidationError, match=message):
        Pipeline(config).compile()


def test_select_and_simultaneous_rename_preserve_order(tmp_path: Path) -> None:
    pl.DataFrame({"value": [7, 3], "*": [1, None], "^tail$": [4, 8]}).write_parquet(
        tmp_path / "input.parquet"
    )
    config = _config(
        tmp_path,
        [
            _column_step("core.columns.select", {"columns": ["^tail$", "*", "value"]}),
            _column_step("core.columns.rename", {"mapping": {"*": "value", "value": "*"}}),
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
        (_value_step("core.text.upper", column="other"), "requires String"),
        (_value_step("core.text.upper", {"separator": "-"}), "Extra inputs"),
        (_value_step("core.validate.required", {"value": False}), "Extra inputs"),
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
        (_column_step("core.columns.select", {"columns": []}), "at least 1"),
        (_column_step("core.columns.select", {"columns": ["value", "value"]}), "duplicate names"),
        (_column_step("core.columns.select", {"columns": ["missing"]}), "missing column"),
        (_column_step("core.columns.rename", {"mapping": {"missing": "new"}}), "missing column"),
        (
            _column_step("core.columns.rename", {"mapping": {"value": "new", "other": "new"}}),
            "duplicate targets",
        ),
        (_column_step("core.columns.rename", {"mapping": {"value": "other"}}), "untouched columns"),
    ],
)
def test_core_compile_rejects_invalid_parameters_and_columns(
    tmp_path: Path, step: dict[str, object], message: str
) -> None:
    pl.DataFrame({"value": ["a"], "other": [1]}).write_parquet(tmp_path / "input.parquet")
    config = _config(tmp_path, [step])
    with pytest.raises(StepValidationError, match=message):
        Pipeline(config).compile()


def test_removed_columns_and_private_index_are_invisible(tmp_path: Path) -> None:
    pl.DataFrame({"value": ["a"], "other": ["b"]}).write_parquet(tmp_path / "input.parquet")
    config = _config(
        tmp_path,
        [
            _column_step("core.columns.select", {"columns": ["value"]}),
            _column_step("core.columns.rename", {"mapping": {"value": "label"}}),
            _value_step("core.text.upper", column="value"),
        ],
    )
    with pytest.raises(StepValidationError, match="missing input column 'value'"):
        Pipeline(config).compile()
    config = _config(
        tmp_path,
        [_column_step("core.columns.select", {"columns": ["__datamorph_issue_0"]})],
        reject=True,
    )
    with pytest.raises(StepValidationError, match="missing column"):
        Pipeline(config).compile()


def test_abort_keeps_pending_required_mask_through_rename_and_select(tmp_path: Path) -> None:
    pl.DataFrame({"value": ["", None], "id": [3, 4]}).write_parquet(tmp_path / "input.parquet")
    target = tmp_path / "output.parquet"
    pl.DataFrame({"existing": ["preserved"]}).write_parquet(target)
    before = target.read_bytes()
    config = _config(
        tmp_path,
        [
            _value_step("core.validate.required", output="copy"),
            _column_step("core.columns.rename", {"mapping": {"value": "__datamorph_issue_0"}}),
            _column_step("core.columns.select", {"columns": ["id", "__datamorph_issue_0"]}),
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
