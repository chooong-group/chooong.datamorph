"""Verify the bundled conversion against independent Iranian calendar data."""

import json
from datetime import date, timedelta
from pathlib import Path

import polars as pl
import pytest
from polars.testing import assert_frame_equal

from chooong.datamorph import Pipeline, PipelineAbort, PipelineConfig
from chooong.datamorph.plugins import StepValidationError

REFERENCE = Path(__file__).parent / "fixtures/calendars/tehran-persian-new-years.txt"
PLUGIN = "core.date.convert_calendar"


def make_step(
    source_calendar: str, target_calendar: str, source: str = "date_text", target: str = "result"
) -> dict[str, object]:
    return {
        "id": target,
        "plugin": PLUGIN,
        "inputs": {"value": source},
        "output": target,
        "params": {"source_calendar": source_calendar, "target_calendar": target_calendar},
    }


def make_config(
    root: Path, steps: list[dict[str, object]], *, reject: bool = False
) -> PipelineConfig:
    config: dict[str, object] = {
        "schema_version": 1,
        "source": {"format": "parquet", "path": root / "input.parquet"},
        "steps": steps,
        "sink": {"format": "parquet", "path": root / "output.parquet"},
    }
    if reject:
        config["error_handling"] = {
            "action": "reject_row",
            "include_raw_value": True,
            "sink": {"format": "ndjson", "path": root / "errors.ndjson"},
        }
    return PipelineConfig.model_validate(config)


def reference_dates() -> pl.DataFrame:
    gregorian: list[str] = []
    persian: list[str] = []
    for line in REFERENCE.read_text(encoding="ascii").splitlines():
        if not line or line.startswith("#"):
            continue
        year_field, start_field = line.split()
        year = int(year_field.rstrip("*"))
        if not 1304 <= year <= 1498:
            continue
        start = date.fromisoformat(start_field)
        lengths = [31] * 6 + [30] * 5 + [30 if year_field.endswith("*") else 29]
        for month, length in enumerate(lengths, start=1):
            for day in range(1, length + 1):
                gregorian.append((start + timedelta(days=day - 1)).isoformat())
                persian.append(f"{year:04d}-{month:02d}-{day:02d}")
            start += timedelta(days=length)
    return pl.DataFrame({"gregorian": gregorian, "persian": persian})


def test_every_supported_day_both_directions(tmp_path: Path) -> None:
    reference = reference_dates()
    assert reference.height == (date(2120, 3, 21) - date(1925, 3, 21)).days
    assert reference["gregorian"].first() == "1925-03-21"
    assert reference["gregorian"].last() == "2120-03-20"
    reference.write_parquet(tmp_path / "input.parquet", row_group_size=8192)
    config = make_config(
        tmp_path,
        [
            make_step("gregorian", "persian", "gregorian", "to_persian"),
            make_step("persian", "gregorian", "persian", "to_gregorian"),
        ],
    )
    report = Pipeline(config).compile().run()
    assert_frame_equal(
        pl.read_parquet(report.output_file),
        reference.with_columns(
            to_persian=pl.col("persian"),
            to_gregorian=pl.col("gregorian"),
        ),
    )


@pytest.mark.parametrize(
    ("source", "target", "values", "converted"),
    [
        (
            "gregorian",
            "persian",
            [
                "2025-03-20",
                None,
                "1900-02-29",
                "2026-2-03",
                "0000-01-01",
                "1925-03-20",
                "2120-03-21",
                "2000-02-29",
            ],
            ["1403-12-30", None, "1378-12-10"],
        ),
        (
            "persian",
            "gregorian",
            [
                "1403-12-30",
                None,
                "1404-12-30",
                "1404-07-31",
                "۱۴۰۴-۰۱-۰۱",
                "1303-12-29",
                "1499-01-01",
                "1498-12-30",
            ],
            ["2025-03-20", None, "2120-03-20"],
        ),
    ],
)
def test_invalid_and_out_of_range_dates_are_rejected(
    tmp_path: Path, source: str, target: str, values: list[str | None], converted: list[str | None]
) -> None:
    pl.DataFrame({"date_text": values}).write_parquet(tmp_path / "input.parquet")
    report = (
        Pipeline(make_config(tmp_path, [make_step(source, target)], reject=True)).compile().run()
    )
    assert report.error_counts_by_code == {"DATE_INVALID": 3, "DATE_OUT_OF_RANGE": 2}
    result = pl.read_parquet(report.output_file)
    assert result["date_text"].to_list() == [values[index] for index in (0, 1, 7)]
    assert result["result"].to_list() == converted
    errors = [
        json.loads(line)
        for line in (tmp_path / "errors.ndjson").read_text(encoding="utf-8").splitlines()
    ]
    assert [
        (error["record_index"], error["field"], error["code"], error["raw_value"])
        for error in errors
    ] == [
        (index, "date_text", "DATE_INVALID" if index < 5 else "DATE_OUT_OF_RANGE", values[index])
        for index in range(2, 7)
    ]


def test_default_action_aborts_on_out_of_range_date(tmp_path: Path) -> None:
    pl.DataFrame({"date_text": ["1925-03-20"]}).write_parquet(tmp_path / "input.parquet")
    config = make_config(tmp_path, [make_step("gregorian", "persian")])
    with pytest.raises(PipelineAbort, match="DATE_OUT_OF_RANGE"):
        Pipeline(config).compile().run()
    assert not (tmp_path / "output.parquet").exists()


@pytest.mark.parametrize(("source", "target"), [("gregorian", "gregorian"), ("persian", "julian")])
def test_only_gregorian_persian_conversions_are_configurable(
    tmp_path: Path, source: str, target: str
) -> None:
    pl.DataFrame({"date_text": ["2026-03-21"]}).write_parquet(tmp_path / "input.parquet")
    with pytest.raises(StepValidationError, match=PLUGIN):
        Pipeline(make_config(tmp_path, [make_step(source, target)])).compile()
