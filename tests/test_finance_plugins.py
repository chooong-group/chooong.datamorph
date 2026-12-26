"""Public Parquet pipeline tests for the installed Finance plugins."""

from datetime import date
from decimal import ROUND_HALF_EVEN, ROUND_HALF_UP, Decimal, localcontext
from pathlib import Path
from random import Random

import polars as pl
import pytest

from chooong.datamorph import Pipeline, PipelineAbort, PipelineConfig
from chooong.datamorph.plugins import PluginRegistry, Step, StepValidationError

MINOR = "finance.currency.minor_units"
SCALE = "finance.amount.validate_scale"
FX = "finance.fx.convert"
BEFORE_EPOCH = date(1969, 12, 31)
D1 = date(2026, 12, 8)
D2 = date(2026, 12, 9)
D3 = date(2026, 12, 10)
CURRENCIES = {
    "source": "synthetic ISO 4217 subset",
    "version": "currency-test-1",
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


def minor_units_step() -> Step:
    return Step.model_validate(
        {
            "id": "minor",
            "plugin": MINOR,
            "inputs": {"currency": "code"},
            "output": "exponent",
            "params": {"currencies": CURRENCIES},
        }
    )


def scale() -> Step:
    return Step.model_validate(
        {
            "id": "scale",
            "plugin": SCALE,
            "inputs": {"amount": "amount", "currency": "code"},
            "output": "amount",
            "params": {"currencies": CURRENCIES},
        }
    )


def fx(
    rows: list[tuple[str, str, date, str]],
    *,
    target: str = "EUR",
    mode: str = "half_to_even",
    version: str = "rate-test-1",
) -> Step:
    return Step.model_validate(
        {
            "id": "fx",
            "plugin": FX,
            "output": "converted",
            "inputs": {"amount": "amount", "source_currency": "code", "rate_date": "date"},
            "params": {
                "currencies": CURRENCIES,
                "target_currency": target,
                "mode": mode,
                "rates": {
                    "source": "synthetic desk",
                    "version": version,
                    "rate_type": "closing_mid",
                    "entries": [
                        {
                            "source_currency": source,
                            "target_currency": target,
                            "rate": rate,
                            "rate_date": day.isoformat(),
                        }
                        for source, target, day, rate in rows
                    ],
                },
            },
        }
    )


@pytest.fixture
def finance() -> PluginRegistry:
    return PluginRegistry.with_core()


def test_minor_exponents_and_independent_diagnostics(
    tmp_path: Path, finance: PluginRegistry
) -> None:
    pl.DataFrame({"code": ["JPY", "EUR", "KWD", "CLF", None, "XAU", "ZZZ", ""]}).write_parquet(
        tmp_path / "input.parquet"
    )
    report = Pipeline(make_config(tmp_path, [minor_units_step()]), finance).compile().run()
    output = pl.read_parquet(report.output_file)["exponent"]
    assert output.dtype == pl.Int8()
    assert output.to_list() == [0, 2, 3, 4, None]
    assert report.error_counts_by_code == {
        "CURRENCY_UNKNOWN": 2,
        "CURRENCY_MINOR_UNITS_UNDEFINED": 1,
    }
    assert report.error_file is not None
    assert pl.read_parquet(report.error_file).sort("record_index").select(
        "record_index", "field", "raw_value"
    ).rows() == [(5, "code", None), (6, "code", None), (7, "code", None)]


@pytest.mark.parametrize("dtype", [pl.Decimal(10, 5), pl.Decimal(38, 6)])
def test_scale_preserves_decimal_type_and_checks_exactness(
    tmp_path: Path, finance: PluginRegistry, dtype: pl.Decimal
) -> None:
    amounts = [
        Decimal("3.00000"),
        Decimal("3.00001"),
        Decimal("-3.4500"),
        Decimal("-1.23400"),
        Decimal("1.23401"),
        Decimal("0"),
        Decimal("4.12"),
        None,
        Decimal("3"),
        Decimal("2"),
    ]
    codes = ["JPY", "JPY", "EUR", "KWD", "KWD", "CLF", None, "ZZZ", "XAU", "ZZZ"]
    pl.DataFrame({"amount": pl.Series(amounts, dtype=dtype), "code": codes}).write_parquet(
        tmp_path / "input.parquet"
    )
    report = Pipeline(make_config(tmp_path, [scale()]), finance).compile().run()
    output = pl.read_parquet(report.output_file)["amount"]
    assert output.dtype == dtype
    assert output.to_list() == [amounts[0], amounts[2], amounts[3], amounts[5], None, None]
    assert report.error_counts_by_code == {
        "AMOUNT_SCALE_EXCEEDED": 2,
        "CURRENCY_UNKNOWN": 1,
        "CURRENCY_MINOR_UNITS_UNDEFINED": 1,
    }
    assert report.error_file is not None
    assert pl.read_parquet(report.error_file).sort("record_index").select(
        "record_index", "field", "raw_value"
    ).rows() == [(1, "amount", None), (4, "amount", None), (8, "code", None), (9, "code", None)]


@pytest.mark.parametrize(
    ("mode", "rounding"),
    [("half_to_even", ROUND_HALF_EVEN), ("half_away_from_zero", ROUND_HALF_UP)],
)
def test_fx_exact_decimal_rounding_and_dated_provenance(
    tmp_path: Path, finance: PluginRegistry, mode: str, rounding: str
) -> None:
    random = Random(23)
    amounts = [Decimal("1"), Decimal("-1"), Decimal("3"), Decimal("-3")]
    amounts += [Decimal(random.randrange(-(10**22), 10**22)).scaleb(-3) for _ in range(70)]
    amounts.append(Decimal("1.234"))
    days = [D1] * 4 + [D1, D2] * 35 + [BEFORE_EPOCH]
    pl.DataFrame(
        {
            "amount": pl.Series(amounts, dtype=pl.Decimal(23, 3)),
            "code": ["USD"] * len(amounts),
            "date": days,
        }
    ).write_parquet(tmp_path / "input.parquet", row_group_size=12)
    rates = {D1: "1.005", D2: "98765.432123", BEFORE_EPOCH: "2.5"}
    step = fx([("USD", "EUR", day, rate) for day, rate in rates.items()], mode=mode)
    report = Pipeline(make_config(tmp_path, [step]), finance).compile().run()
    output = pl.read_parquet(report.output_file).select(pl.col("converted").struct.unnest())
    assert output.schema == {
        "amount": pl.Decimal(38, 4),
        "currency": pl.String(),
        "rate_date": pl.Date(),
        "snapshot_version": pl.String(),
    }
    with localcontext() as context:
        context.prec = 100
        expected = [
            (amount * Decimal(rates[day])).quantize(Decimal("0.01"), rounding=rounding)
            for amount, day in zip(amounts, days, strict=True)
        ]
    assert output["amount"].to_list() == expected
    assert output["rate_date"].to_list() == days
    assert output["currency"].to_list() == ["EUR"] * len(days)
    assert output["snapshot_version"].to_list() == ["rate-test-1"] * len(days)


def test_fx_one_fixed_schema_for_different_target_exponents(
    tmp_path: Path, finance: PluginRegistry
) -> None:
    source = pl.DataFrame(
        {
            "amount": pl.Series([Decimal("1.25")], dtype=pl.Decimal(4, 2)),
            "code": ["USD"],
            "date": [D1],
        }
    )
    source.write_parquet(tmp_path / "input.parquet")
    cases = [
        ("JPY", "2", Decimal("2.0000")),
        ("KWD", "1.234", Decimal("1.5420")),
        ("CLF", "1.234", Decimal("1.5425")),
        ("JPY", "0." + "0" * 37 + "1", Decimal("0.0000")),
    ]
    for target, rate, expected in cases:
        step = fx([("USD", target, D1, rate)], target=target)
        report = Pipeline(make_config(tmp_path, [step]), finance).compile().run()
        values = pl.read_parquet(report.output_file).select(pl.col("converted").struct.unnest())
        assert values.schema["amount"] == pl.Decimal(38, 4)
        assert values["amount"].item() == expected
        assert values["amount"].item().as_tuple().exponent == -4


def test_invoice_amount_cascade_uses_the_published_ecb_quote(
    tmp_path: Path, finance: PluginRegistry
) -> None:
    # Official Journal C/2024/570, ECB quote on 2 Jan 2024: 1 EUR = 155.68 JPY.
    quote_date = date(2024, 1, 2)
    pl.DataFrame(
        {
            "text": ["1.250,00 EUR", "1,25 EUR", "1,25 EUR", "12,501 EUR", None],
            "day": ["2024-01-02", "2024-01-02", "2024-01-01", "2024-01-02", None],
        }
    ).write_parquet(tmp_path / "input.parquet", row_group_size=1)
    conversion = fx([("EUR", "JPY", quote_date, "155.68")], target="JPY", version="C/2024/570")
    steps = [
        Step(
            id="read-amount",
            plugin="core.money.parse",
            inputs={"value": "text"},
            output="money",
            params={
                "decimal_separator": ",",
                "grouping_separator": ".",
                "precision": 14,
                "scale": 3,
                "currency": "EUR",
                "placement": "suffix",
            },
        ),
        Step(
            id="amount",
            plugin="core.struct.field",
            inputs={"value": "money"},
            output="amount",
            params={"field": "amount"},
        ),
        Step(
            id="currency",
            plugin="core.struct.field",
            inputs={"value": "money"},
            output="code",
            params={"field": "currency"},
        ),
        Step(
            id="read-date",
            plugin="core.date.parse",
            inputs={"value": "day"},
            output="date",
            params={"format": "%Y-%m-%d"},
        ),
        minor_units_step(),
        scale(),
        conversion,
    ]
    report = Pipeline(make_config(tmp_path, steps), finance).compile().run()
    result = pl.read_parquet(report.output_file)
    assert result["exponent"].to_list() == [2, 2, None]
    assert result["converted"].to_list() == [
        {
            "amount": Decimal("194600"),
            "currency": "JPY",
            "rate_date": quote_date,
            "snapshot_version": "C/2024/570",
        },
        {
            "amount": Decimal("195"),
            "currency": "JPY",
            "rate_date": quote_date,
            "snapshot_version": "C/2024/570",
        },
        None,
    ]
    assert report.error_file is not None
    assert pl.read_parquet(report.error_file).sort("record_index").select(
        "record_index", "code"
    ).rows() == [
        (2, "FX_RATE_MISSING"),
        (3, "AMOUNT_SCALE_EXCEEDED"),
    ]


def test_fx_missing_rate_overflow_nulls_and_publication(
    tmp_path: Path, finance: PluginRegistry
) -> None:
    biggest = Decimal("9" * 34)
    overflow = Decimal("1" + "0" * 34)
    pl.DataFrame(
        {
            "amount": pl.Series(
                [
                    biggest,
                    overflow,
                    Decimal(1),
                    Decimal(1),
                    Decimal(1),
                    None,
                    Decimal(1),
                    Decimal(1),
                ],
                dtype=pl.Decimal(38, 0),
            ),
            "code": ["USD", "USD", "USD", "ZZZ", "XAU", "ZZZ", None, "USD"],
            "date": [D1, D1, D2, D1, D1, D1, D1, None],
        }
    ).write_parquet(tmp_path / "input.parquet")
    step = fx([("USD", "JPY", D1, "1")], target="JPY")
    report = Pipeline(make_config(tmp_path, [step]), finance).compile().run()
    counts = {"FX_AMOUNT_OVERFLOW": 1, "FX_RATE_MISSING": 1, "FX_CURRENCY_UNSUPPORTED": 2}
    assert report.error_counts_by_code == counts
    assert report.rejected_rows == 4
    assert report.error_file is not None
    assert pl.read_parquet(report.error_file).sort("record_index").select(
        "record_index", "code", "field", "raw_value"
    ).rows() == [
        (1, "FX_AMOUNT_OVERFLOW", "amount", None),
        (2, "FX_RATE_MISSING", "date", None),
        (3, "FX_CURRENCY_UNSUPPORTED", "code", None),
        (4, "FX_CURRENCY_UNSUPPORTED", "code", None),
    ]
    output = pl.read_parquet(report.output_file)
    assert output["converted"].struct.field("amount").to_list() == [biggest, None, None, None]
    assert output["converted"].is_null().to_list() == [False, True, True, True]
    original = report.output_file.read_bytes()
    no_sink = Pipeline(make_config(tmp_path, [step], diagnostics=False), finance).compile().run()
    assert no_sink.error_counts_by_code == counts
    assert output.equals(pl.read_parquet(no_sink.output_file))
    with pytest.raises(PipelineAbort, match="FX_"):
        Pipeline(make_config(tmp_path, [step], reject=False), finance).compile().run()
    assert report.output_file.read_bytes() == original


def test_fx_explicit_direction_and_bound_snapshot(tmp_path: Path, finance: PluginRegistry) -> None:
    path = tmp_path / "input.parquet"
    pl.DataFrame(
        {
            "amount": pl.Series([Decimal(1)] * 3, dtype=pl.Decimal(5, 2)),
            "code": ["USD", "USD", "EUR"],
            "date": [D1, D2, D1],
        }
    ).write_parquet(path)
    rates = [
        ("USD", "EUR", D1, "0.91"),
        ("USD", "EUR", D2, "0.92"),
        ("EUR", "USD", D1, "1.20"),
        ("EUR", "EUR", D1, "1"),
    ]
    step = fx(rates)
    plan = Pipeline(make_config(tmp_path, [step]), finance).compile()
    first = pl.read_parquet(plan.run().output_file)
    assert first.equals(pl.read_parquet(plan.run().output_file))
    assert first["converted"].struct.field("amount").to_list() == [
        Decimal("0.91"),
        Decimal("0.92"),
        Decimal(1),
    ]
    changed = fx([("USD", "EUR", D1, "0.99"), *rates[1:]], version="rate-test-2")
    output = pl.read_parquet(
        Pipeline(make_config(tmp_path, [changed]), finance).compile().run().output_file
    )
    assert output["converted"].struct.field("amount").to_list() == [
        Decimal("0.99"),
        Decimal("0.92"),
        Decimal(1),
    ]
    assert output["converted"].struct.field("snapshot_version").to_list() == ["rate-test-2"] * 3
    reverse = Pipeline(make_config(tmp_path, [fx(rates, target="USD")]), finance).compile().run()
    assert reverse.error_counts_by_code == {"FX_RATE_MISSING": 2}
    assert pl.read_parquet(reverse.output_file)["converted"].struct.field(
        "amount"
    ).item() == Decimal("1.20")


@pytest.mark.parametrize(
    ("step", "message"),
    [
        (fx([("USD", "EUR", D1, "1"), ("USD", "EUR", D1, "2")]), "duplicate currency"),
        (fx([("USD", "EUR", D1, "0")]), "positive"),
        (fx([("EUR", "EUR", D1, "1.01")]), "same-currency"),
        (fx([("XAU", "EUR", D1, "2")]), "no defined minor units"),
        (fx([("XXX", "EUR", D1, "1")]), "absent"),
        (fx([("USD", "EUR", D1, "2")]), "Int128"),
        (fx([], target="XXX"), "absent"),
    ],
)
@pytest.mark.parametrize("native", [False, True])
def test_fx_rejects_bad_reference_data_at_compile(
    tmp_path: Path, finance: PluginRegistry, step: Step, message: str, native: bool
) -> None:
    pl.DataFrame(
        schema={"amount": pl.Decimal(38, 4), "code": pl.String, "date": pl.Date}
    ).write_parquet(tmp_path / "input.parquet")
    pipeline = Pipeline(make_config(tmp_path, [step]), finance)
    with pytest.raises(StepValidationError, match=message) as error:
        (pipeline.compile_native if native else pipeline.compile)()
    assert error.value.context is not None
    assert error.value.context.plugin_id == "finance.fx.convert"


def test_empty_source_and_wrong_input_types(tmp_path: Path, finance: PluginRegistry) -> None:
    path = tmp_path / "input.parquet"
    pl.DataFrame(
        schema={"amount": pl.Decimal(12, 2), "code": pl.String, "date": pl.Date}
    ).write_parquet(path)
    report = (
        Pipeline(make_config(tmp_path, [minor_units_step(), scale(), fx([])]), finance)
        .compile()
        .run()
    )
    assert report.input_rows == report.output_rows == report.error_count == 0
    assert isinstance(pl.read_parquet(report.output_file).schema["converted"], pl.Struct)
    pl.DataFrame(schema={"amount": pl.Float64, "code": pl.String, "date": pl.Date}).write_parquet(
        path
    )
    for step in (scale(), fx([])):
        with pytest.raises(StepValidationError, match="requires Decimal"):
            Pipeline(make_config(tmp_path, [step]), finance).compile()
    pl.DataFrame(
        schema={"amount": pl.Decimal(12, 2), "code": pl.String, "date": pl.String}
    ).write_parquet(path)
    with pytest.raises(StepValidationError, match="requires Date"):
        Pipeline(make_config(tmp_path, [fx([])]), finance).compile()
