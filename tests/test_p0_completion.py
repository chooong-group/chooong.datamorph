"""Public Parquet pipeline tests for the four remaining P0 Core plugins."""

from datetime import date, timedelta
from decimal import ROUND_HALF_EVEN, ROUND_HALF_UP, Decimal, localcontext
from pathlib import Path
from random import Random

import polars as pl
import pytest

from chooong.datamorph import Pipeline, PipelineAbort, PipelineConfig
from chooong.datamorph.plugins import Step, StepValidationError

BUSINESS = "core.date.business_days"
FISCAL = "core.date.fiscal_period"
MINOR = "core.currency.minor_units"
CONVERT = "core.currency.convert"
CURRENCIES = {
    "source": "synthetic ISO 4217 subset",
    "version": "test-1",
    "entries": [
        {"code": "JPY", "exponent": 0},
        {"code": "EUR", "exponent": 2},
        {"code": "USD", "exponent": 2},
        {"code": "KWD", "exponent": 3},
        {"code": "CLF", "exponent": 4},
        {"code": "XAU", "exponent": None},
    ],
}


def make_config(
    root: Path,
    steps: list[Step],
    *,
    reject: bool = True,
    diagnostics: bool = True,
) -> PipelineConfig:
    errors: dict[str, object] = {"action": "reject_row" if reject else "abort"}
    if reject and diagnostics:
        errors["include_raw_value"] = True
        errors["sink"] = {"format": "parquet", "path": root / "issues.parquet", "overwrite": True}
    return PipelineConfig.model_validate(
        {
            "schema_version": 1,
            "source": {"format": "parquet", "path": root / "input.parquet"},
            "steps": steps,
            "sink": {"format": "parquet", "path": root / "output.parquet", "overwrite": True},
            "error_handling": errors,
        }
    )


def business(**params: object) -> Step:
    return Step.model_validate(
        {
            "id": "business",
            "plugin": BUSINESS,
            "inputs": {"start": "a", "end": "b"},
            "output": "days",
            "params": params,
        }
    )


def fiscal(start_month: int, year_label: str, *, id: str = "fiscal") -> Step:
    return Step.model_validate(
        {
            "id": id,
            "plugin": FISCAL,
            "inputs": {"value": "a"},
            "output": id,
            "params": {"start_month": start_month, "year_label": year_label},
        }
    )


def minor_units_step(currency: str = "EUR", *, precision: int | None = None) -> Step:
    to_major = precision is not None
    params: dict[str, object] = {
        "currency": currency,
        "currencies": CURRENCIES,
        "direction": "to_major" if to_major else "to_minor",
    }
    if to_major:
        params["precision"] = precision
    return Step.model_validate(
        {
            "id": "major" if to_major else "minor",
            "plugin": MINOR,
            "inputs": {"value": "amount"},
            "output": "amount",
            "params": params,
        }
    )


def fx(
    rates: list[tuple[str, str, str]],
    *,
    target: str = "EUR",
    precision: int = 18,
    mode: str = "half_to_even",
) -> Step:
    return Step.model_validate(
        {
            "id": "exchange",
            "plugin": CONVERT,
            "output": "amount",
            "inputs": {"amount": "amount", "source_currency": "code"},
            "params": {
                "target_currency": target,
                "precision": precision,
                "mode": mode,
                "currencies": CURRENCIES,
                "rates": {
                    "source": "synthetic",
                    "version": "test-1",
                    "as_of": "2026-12-11",
                    "entries": [
                        {"source_currency": source, "target_currency": destination, "rate": rate}
                        for source, destination, rate in rates
                    ],
                },
            },
        }
    )


def business_reference(start: date, end: date, weekend: list[int], holidays: list[date]) -> int:
    lower, upper = sorted((start, end))
    span = (lower + timedelta(days=offset) for offset in range((upper - lower).days))
    days = sum(day.isoweekday() not in weekend and day not in holidays for day in span)
    return -days if start > end else days


@pytest.mark.parametrize("weekend", [[6, 7], [5, 6], []])
def test_business_days_matches_day_by_day_reference(tmp_path: Path, weekend: list[int]) -> None:
    base = date(2023, 12, 24)
    dates = [base + timedelta(days=offset) for offset in range(90)]
    holidays = [date(2023, 12, 25), date(2024, 1, 1), date(2024, 1, 6), date(2024, 2, 29)]
    pairs = [(start, end) for start in dates[::7] for end in dates[::6]] + [
        (date.min, date.min),
        (date.max, date.max),
    ]
    frame = pl.DataFrame(
        [*pairs, (None, dates[1]), (dates[2], None)], schema=["a", "b"], orient="row"
    )
    frame.write_parquet(tmp_path / "input.parquet", row_group_size=12)
    step = business(weekend=weekend, holidays=[day.isoformat() for day in holidays])
    report = Pipeline(make_config(tmp_path, [step])).compile().run()
    values = pl.read_parquet(report.output_file)["days"]
    assert values.dtype == pl.Int64
    expected = [business_reference(start, end, weekend, holidays) for start, end in pairs]
    assert values.to_list() == [*expected, None, None]
    assert report.error_count == 0


def test_fiscal_labels_and_nested_parquet_contract(tmp_path: Path) -> None:
    source = pl.DataFrame(
        {"a": [date(2024, 2, 29), date(2025, 6, 30), date(2025, 7, 1), date(2025, 10, 1), None]}
    )
    source.write_parquet(tmp_path / "input.parquet")
    steps = [fiscal(7, "end"), fiscal(7, "start", id="start"), fiscal(1, "end", id="jan")]
    report = Pipeline(make_config(tmp_path, steps)).compile().run()
    result = pl.read_parquet(report.output_file).select("fiscal", "start", "jan")
    assert result.schema["fiscal"] == pl.Struct(
        {"fiscal_year": pl.Int32(), "quarter": pl.Int8(), "period": pl.Int8()}
    )
    assert result.select(pl.col("fiscal").struct.unnest()).rows() == [
        (2024, 3, 8),
        (2025, 4, 12),
        (2026, 1, 1),
        (2026, 2, 4),
        (None, None, None),
    ]
    assert result["fiscal"].is_null().to_list() == [False] * 4 + [True]
    assert result["start"].struct.field("fiscal_year").to_list() == [2023, 2024, 2025, 2025, None]
    assert result["jan"].struct.field("fiscal_year").to_list() == [2024, 2025, 2025, 2025, None]


def test_date_boundaries_and_original_diagnostic_fields(tmp_path: Path) -> None:
    first = (date.min - date(1970, 1, 1)).days
    last = (date.max - date(1970, 1, 1)).days
    pl.DataFrame(
        {"a": [first - 1, first, last, None], "b": [last + 1, first, last, last + 1]},
        schema={"a": pl.Int32, "b": pl.Int32},
    ).cast(pl.Date).write_parquet(tmp_path / "input.parquet")
    steps = [business(), fiscal(2, "start"), fiscal(2, "end", id="end")]
    report = Pipeline(make_config(tmp_path, steps)).compile().run()
    assert report.output_rows == 1
    assert report.error_counts_by_code == {"DATE_OUT_OF_RANGE": 4}
    assert report.error_file is not None
    assert pl.read_parquet(report.error_file).sort("record_index", "field").select(
        "record_index", "field", "step_id"
    ).rows() == [(0, "a", "business"), (0, "b", "business"), (1, "a", "fiscal"), (2, "a", "end")]


@pytest.mark.parametrize(
    "step",
    [
        business(weekend=[6, 6]),
        business(weekend=[0]),
        business(weekend=list(range(1, 8))),
        business(holidays=["20260101"]),
        business(holidays=["2025-02-29"]),
        business(holidays=["2025-01-01", "2025-01-01"]),
        fiscal(13, "end"),
        fiscal(2, "other"),
    ],
)
@pytest.mark.parametrize("native", [False, True])
def test_invalid_date_parameters_fail_before_execution(
    tmp_path: Path, step: Step, native: bool
) -> None:
    pl.DataFrame(schema={"a": pl.Date, "b": pl.Date}).write_parquet(tmp_path / "input.parquet")
    pipeline = Pipeline(make_config(tmp_path, [step]))
    with pytest.raises(StepValidationError, match="params"):
        (pipeline.compile_native if native else pipeline.compile)()


@pytest.mark.parametrize(("currency", "exponent"), [("JPY", 0), ("EUR", 2), ("KWD", 3), ("CLF", 4)])
def test_minor_units_roundtrip_preserves_int64_limits(
    tmp_path: Path, currency: str, exponent: int
) -> None:
    amounts = [-(2**63), 2**63 - 1, -3, 0, None]
    pl.DataFrame({"amount": pl.Series(amounts, dtype=pl.Int64())}).write_parquet(
        tmp_path / "input.parquet"
    )
    major = minor_units_step(currency, precision=19).model_copy(update={"output": "major"})
    minor = minor_units_step(currency).model_copy(
        update={"inputs": {"value": "major"}, "output": "minor"}
    )
    report = Pipeline(make_config(tmp_path, [major, minor])).compile().run()
    result = pl.read_parquet(report.output_file)
    assert result.schema["major"] == pl.Decimal(19, exponent)
    assert result["major"].to_list() == [
        Decimal(value).scaleb(-exponent) if value is not None else None for value in amounts
    ]
    assert result["minor"].to_list() == amounts


def test_minor_units_rejects_fraction_and_overflow(tmp_path: Path) -> None:
    amounts = [
        Decimal("1.2300"),
        Decimal("-1.2301"),
        Decimal("92233720368547758.0800"),
        Decimal("-92233720368547758.0800"),
        None,
    ]
    pl.DataFrame({"amount": pl.Series(amounts, dtype=pl.Decimal(23, 4))}).write_parquet(
        tmp_path / "input.parquet"
    )
    report = Pipeline(make_config(tmp_path, [minor_units_step()])).compile().run()
    assert report.error_counts_by_code == {
        "CURRENCY_AMOUNT_INEXACT": 1,
        "CURRENCY_AMOUNT_OVERFLOW": 1,
    }
    assert pl.read_parquet(report.output_file)["amount"].to_list() == [123, -(2**63), None]
    pl.DataFrame({"amount": [999_999, -999, None]}, schema={"amount": pl.Int64}).write_parquet(
        tmp_path / "input.parquet"
    )
    report = Pipeline(make_config(tmp_path, [minor_units_step(precision=3)])).compile().run()
    assert report.error_counts_by_code == {"CURRENCY_AMOUNT_OVERFLOW": 1}
    assert pl.read_parquet(report.output_file)["amount"].to_list() == [Decimal("-9.99"), None]


@pytest.mark.parametrize(
    ("mode", "rounding"),
    [("half_to_even", ROUND_HALF_EVEN), ("half_away_from_zero", ROUND_HALF_UP)],
)
def test_exact_fx_against_independent_decimal_reference(
    tmp_path: Path, mode: str, rounding: str
) -> None:
    generator = Random(42)
    amounts = [Decimal("1.000"), Decimal("-1.000"), Decimal("3.000"), Decimal("-3.000")]
    amounts += [Decimal(generator.randrange(-(10**24), 10**24)).scaleb(-3) for _ in range(70)]
    codes = ["USD"] * 4 + ["USD", "KWD"] * 35
    rates = {"USD": "1.005", "KWD": "98765.432123"}
    frame = pl.DataFrame({"amount": pl.Series(amounts, dtype=pl.Decimal(25, 3)), "code": codes})
    frame.write_parquet(tmp_path / "input.parquet", row_group_size=12)
    step = fx([(source, "EUR", rate) for source, rate in rates.items()], precision=37, mode=mode)
    report = Pipeline(make_config(tmp_path, [step])).compile().run()
    output = pl.read_parquet(report.output_file)
    with localcontext() as context:
        context.prec = 100
        expected = [
            (amount * Decimal(rates[code])).quantize(Decimal("0.01"), rounding=rounding)
            for amount, code in zip(amounts, codes, strict=True)
        ]
    assert output.schema["amount"] == pl.Decimal(37, 2)
    assert output["amount"].to_list() == expected


def test_fx_scale_increase_tiny_rate_and_wide_lookup(tmp_path: Path) -> None:
    pl.DataFrame(
        {"amount": pl.Series([Decimal("1.25")], dtype=pl.Decimal(4, 2)), "code": ["USD"]}
    ).write_parquet(tmp_path / "input.parquet")
    cases = [
        ("3", "CLF", Decimal("3.7500")),
        ("0." + "0" * 37 + "1", "JPY", Decimal("0")),
        ("100000000000000000001", "EUR", Decimal("125000000000000000001.25")),
    ]
    for rate, target, expected in cases:
        step = fx([("USD", target, rate)], target=target, precision=30)
        report = Pipeline(make_config(tmp_path, [step])).compile().run()
        assert pl.read_parquet(report.output_file)["amount"].item() == expected


def test_fx_errors_diagnostic_parity_and_abort_keeps_existing_result(tmp_path: Path) -> None:
    pl.DataFrame(
        {
            "amount": pl.Series(
                [
                    Decimal("1.00"),
                    Decimal("2.00"),
                    Decimal("2.00"),
                    Decimal("2.00"),
                    Decimal("9.99"),
                    None,
                    Decimal("3"),
                    Decimal("1.25"),
                ],
                dtype=pl.Decimal(6, 2),
            ),
            "code": ["USD", "ZZZ", "XAU", "EUR", "USD", "ZZZ", None, "KWD"],
        }
    ).write_parquet(tmp_path / "input.parquet")
    # The first USD product rounds to 1.00. The second rounds to 10.00.
    rates = [("USD", "EUR", "1.0015"), ("KWD", "EUR", "1"), ("EUR", "USD", "0.5")]
    step = fx(rates, precision=3)
    report = Pipeline(make_config(tmp_path, [step])).compile().run()
    expected = {
        "CURRENCY_UNKNOWN": 1,
        "CURRENCY_MINOR_UNITS_UNDEFINED": 1,
        "CURRENCY_RATE_MISSING": 1,
        "CURRENCY_AMOUNT_OVERFLOW": 1,
    }
    assert report.error_counts_by_code == expected
    assert report.error_file is not None
    assert pl.read_parquet(report.error_file).sort("record_index").select(
        "record_index", "field", "code", "raw_value"
    ).rows() == [
        (1, "code", "CURRENCY_UNKNOWN", None),
        (2, "code", "CURRENCY_MINOR_UNITS_UNDEFINED", None),
        (3, "code", "CURRENCY_RATE_MISSING", None),
        (4, "amount", "CURRENCY_AMOUNT_OVERFLOW", None),
    ]
    assert pl.read_parquet(report.output_file)["amount"].to_list() == [
        Decimal("1.00"),
        None,
        None,
        Decimal("1.25"),
    ]
    original = report.output_file.read_bytes()
    no_sink = Pipeline(make_config(tmp_path, [step], diagnostics=False)).compile().run()
    assert no_sink.error_counts_by_code == expected
    assert no_sink.error_file is None
    with pytest.raises(PipelineAbort, match="CURRENCY_"):
        Pipeline(make_config(tmp_path, [step], reject=False)).compile().run()
    assert report.output_file.read_bytes() == original


def test_fx_reuses_bound_snapshot_and_combines_with_minor_units(tmp_path: Path) -> None:
    source = pl.DataFrame(
        {
            "code": ["USD", "KWD", "EUR"],
            "amount": pl.Series(
                [Decimal("2"), Decimal("-3"), Decimal("1.25")], dtype=pl.Decimal(10, 2)
            ),
        }
    )
    source.write_parquet(tmp_path / "input.parquet")
    rates = [("USD", "EUR", "1.50"), ("KWD", "EUR", "2"), ("EUR", "EUR", "1.0")]
    steps = [fx(rates), minor_units_step(), minor_units_step(precision=18)]
    plan = Pipeline(make_config(tmp_path, steps)).compile()
    first = pl.read_parquet(plan.run().output_file)
    assert first["amount"].to_list() == [Decimal("3.00"), Decimal("-6.00"), Decimal("1.25")]
    assert first.equals(pl.read_parquet(plan.run().output_file))
    second = fx([("USD", "EUR", "2.00"), *rates[1:]])
    config = make_config(tmp_path, [second, *steps[1:]])
    changed = pl.read_parquet(Pipeline(config).compile().run().output_file)
    assert changed["amount"].to_list() == [Decimal("4.00"), Decimal("-6.00"), Decimal("1.25")]


@pytest.mark.parametrize(
    ("step", "message"),
    [
        (fx([("USD", "EUR", "2"), ("USD", "EUR", "3")]), "duplicate directed pairs"),
        (fx([("USD", "EUR", "0")]), "positive"),
        (fx([("EUR", "EUR", "1.01")]), "same-currency"),
        (fx([("USD", "EUR", "1E2")]), "params"),
        (fx([("USD", "EUR", "2")], target="ZZZ"), "absent"),
        (fx([("XAU", "EUR", "2")]), "no defined minor units"),
        (fx([("USD", "EUR", "2")]), "exact Int128"),
        (minor_units_step("CLF", precision=3), "currency exponent"),
        (minor_units_step("XAU"), "no defined minor units"),
        (minor_units_step("ZZZ"), "absent"),
    ],
)
@pytest.mark.parametrize("native", [False, True])
def test_invalid_currency_config(tmp_path: Path, step: Step, message: str, native: bool) -> None:
    dtype = pl.Int64() if step.id == "major" else pl.Decimal(38, 2)
    pl.DataFrame(schema={"amount": dtype, "code": pl.String}).write_parquet(
        tmp_path / "input.parquet"
    )
    pipeline = Pipeline(make_config(tmp_path, [step]))
    with pytest.raises(StepValidationError, match=message):
        (pipeline.compile_native if native else pipeline.compile)()


def test_empty_source_and_compile_rejects_wrong_dtypes(tmp_path: Path) -> None:
    path = tmp_path / "input.parquet"
    steps = [business(), fiscal(1, "start"), fx([]), minor_units_step()]
    pl.DataFrame(
        schema={"a": pl.Date, "b": pl.Date, "amount": pl.Decimal(10, 2), "code": pl.String}
    ).write_parquet(path)
    report = Pipeline(make_config(tmp_path, steps)).compile().run()
    assert report.input_rows == report.output_rows == report.error_count == 0
    assert pl.read_parquet(report.output_file).schema["days"] == pl.Int64
    pl.DataFrame(
        schema={"a": pl.String, "b": pl.Date, "amount": pl.Float64, "code": pl.String}
    ).write_parquet(path)
    for step, message in [
        (business(), "requires Date"),
        (fiscal(1, "start"), "requires Date"),
        (minor_units_step(), "requires Decimal"),
        (minor_units_step(precision=4), "requires Int64"),
        (fx([]), "requires Decimal"),
    ]:
        with pytest.raises(StepValidationError, match=message):
            Pipeline(make_config(tmp_path, [step])).compile()
