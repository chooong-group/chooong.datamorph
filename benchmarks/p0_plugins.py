"""Measure the P0 pipeline with a large synthetic rate snapshot under cgroup v2."""

import argparse
import json
from datetime import date
from decimal import ROUND_HALF_EVEN, Decimal
from itertools import islice, product
from pathlib import Path
from string import ascii_uppercase
from typing import Final

import polars as pl

from benchmarks.measurements import Measurement, digest
from benchmarks.parquet_engine import CGROUP, bytes_or_none, sample_staging
from chooong.datamorph import Pipeline, PipelineConfig

RATE_COUNT: Final = 1_024
INVALID_INTERVAL: Final = 997
START: Final = date(2026, 12, 24)
END: Final = date(2026, 12, 29)
AMOUNT: Final = Decimal("10.05")
TARGET: Final = "ZZX"
PAYLOAD_BYTES: Final = 128
EXPECTED_FISCAL_YEAR: Final = 2027
EXPECTED_QUARTER: Final = 2
EXPECTED_PERIOD: Final = 6
EXPECTED_WORKDAYS: Final = 2
CODES: Final = tuple(
    "".join(code) for code in islice(product(ascii_uppercase, repeat=3), RATE_COUNT)
)
CURRENCIES: Final = {
    "source": "synthetic",
    "version": "bench-1",
    "entries": [{"code": code, "exponent": 2} for code in (*CODES, TARGET)],
}


def generate_input(path: Path, rows: int) -> None:
    idx = pl.col("id")
    forward = idx % 2 == 0
    code = pl.lit(list(CODES), dtype=pl.List(pl.String)).list.get(idx % RATE_COUNT)
    (
        pl.LazyFrame()
        .select(pl.int_range(rows, dtype=pl.Int64).alias("id"))
        .with_columns(
            pl.when(idx % INVALID_INTERVAL == 0).then(pl.lit("ZZZ")).otherwise(code).alias("code"),
            pl.when(forward).then(pl.lit(START)).otherwise(pl.lit(END)).alias("start"),
            pl.when(forward).then(pl.lit(END)).otherwise(pl.lit(START)).alias("end"),
            pl.when(forward)
            .then(AMOUNT)
            .otherwise(-AMOUNT)
            .cast(pl.Decimal(10, 2))
            .alias("amount"),
            idx.cast(pl.String).str.pad_start(PAYLOAD_BYTES, "0").alias("payload"),
        )
        .sink_parquet(path, compression="uncompressed", row_group_size=16_384, engine="streaming")
    )


def rate(index: int) -> Decimal:
    return Decimal(100 + index).scaleb(-2)


def make_config(directory: Path, diagnostics: bool) -> PipelineConfig:
    errors: dict[str, object] = {"action": "reject_row"}
    if diagnostics:
        errors["sink"] = {"format": "parquet", "path": directory / "issues.parquet"}
    entries = [
        {"source_currency": code, "target_currency": TARGET, "rate": format(rate(index), "f")}
        for index, code in enumerate(CODES)
    ]
    return PipelineConfig.model_validate(
        {
            "schema_version": 1,
            "source": {"format": "parquet", "path": directory / "input.parquet"},
            "sink": {"format": "parquet", "path": directory / "output.parquet"},
            "error_handling": errors,
            "steps": [
                {
                    "id": "days",
                    "plugin": "core.date.business_days",
                    "output": "days",
                    "inputs": {"start": "start", "end": "end"},
                    "params": {"holidays": ["2026-12-25", "2026-12-26"]},
                },
                {
                    "id": "fiscal",
                    "plugin": "core.date.fiscal_period",
                    "output": "fiscal",
                    "inputs": {"value": "start"},
                    "params": {"start_month": 7, "year_label": "end"},
                },
                {
                    "id": "fx",
                    "plugin": "core.currency.convert",
                    "output": "amount",
                    "inputs": {"amount": "amount", "source_currency": "code"},
                    "params": {
                        "target_currency": TARGET,
                        "precision": 18,
                        "mode": "half_to_even",
                        "currencies": CURRENCIES,
                        "rates": {
                            "source": "synthetic",
                            "version": "bench-1",
                            "as_of": "2026-12-11",
                            "entries": entries,
                        },
                    },
                },
                {
                    "id": "minor",
                    "plugin": "core.currency.minor_units",
                    "output": "minor",
                    "inputs": {"value": "amount"},
                    "params": {
                        "currency": TARGET,
                        "direction": "to_minor",
                        "currencies": CURRENCIES,
                    },
                },
            ],
        }
    )


def verify(output: Path, errors: Path | None, rows: int) -> None:
    expected = [
        (AMOUNT * rate(index)).quantize(Decimal("0.01"), rounding=ROUND_HALF_EVEN)
        for index in range(RATE_COUNT)
    ]
    references = pl.DataFrame(
        {
            "rate_index": range(RATE_COUNT),
            "expected": pl.Series(expected, dtype=pl.Decimal(18, 2)),
            "expected_minor": [int(amount.scaleb(2)) for amount in expected],
        }
    ).lazy()
    index = pl.col("id")
    sign = pl.when(index % 2 == 0).then(1).otherwise(-1)
    fiscal = pl.col("fiscal")
    valid = (
        index.is_between(0, rows - 1)
        & (index % INVALID_INTERVAL != 0)
        & (index.diff() > 0).fill_null(True)
        & (fiscal.struct.field("fiscal_year") == EXPECTED_FISCAL_YEAR)
        & (fiscal.struct.field("quarter") == EXPECTED_QUARTER)
        & (fiscal.struct.field("period") == EXPECTED_PERIOD)
        & (pl.col("days") == EXPECTED_WORKDAYS * sign)
        & (pl.col("payload") == index.cast(pl.String).str.pad_start(PAYLOAD_BYTES, "0"))
        & (pl.col("amount").abs() == pl.col("expected"))
        & (pl.col("minor") == pl.col("expected_minor") * sign)
    ).fill_null(False)
    result_ok = (
        pl.scan_parquet(output)
        .with_columns((index % RATE_COUNT).alias("rate_index"))
        .join(references, on="rate_index", how="left", maintain_order="left")
        .select(valid.all())
        .collect(engine="streaming")
        .item()
    )
    if not result_ok:
        raise ValueError("the P0 result disagrees with the independent reference")
    if errors is not None:
        checks = (
            (pl.col("record_index") < rows)
            & (pl.col("record_index") % INVALID_INTERVAL == 0)
            & (pl.col("code") == "CURRENCY_UNKNOWN")
            & (pl.col("field") == "code")
        )
        valid_events, unique_positions = (
            pl.scan_parquet(errors)
            .select(
                checks.fill_null(False).all().alias("valid"),
                pl.col("record_index").n_unique().alias("unique_positions"),
            )
            .collect(engine="streaming")
            .row(0)
        )
        if (
            not valid_events
            or unique_positions != (rows + INVALID_INTERVAL - 1) // INVALID_INTERVAL
        ):
            raise ValueError("unexpected diagnostic records")


def measure_run(directory: Path, rows: int, diagnostics: bool) -> None:
    limit = bytes_or_none(CGROUP / "memory.max")
    swap = bytes_or_none(CGROUP / "memory.swap.max")
    if limit is None or swap != 0:
        raise ValueError("measurement requires a fixed cgroup memory.max and swap disabled")
    config = make_config(directory, diagnostics)
    errors = None if config.error_handling.sink is None else config.error_handling.sink.path
    with sample_staging(config.sink.path, errors, enabled=True) as staged:
        measurement = Measurement.start()
        report = Pipeline(config).compile().run()
        metrics = measurement.finish(report.input_rows)
    peak = bytes_or_none(CGROUP / "memory.peak")
    rejected = (rows + INVALID_INTERVAL - 1) // INVALID_INTERVAL
    if (
        report.input_rows != rows
        or report.output_rows != rows - rejected
        or report.rejected_rows != rejected
        or report.error_counts_by_code != {"CURRENCY_UNKNOWN": rejected}
    ):
        raise ValueError("unexpected execution counts")
    verify(report.output_file, report.error_file, rows)
    print(  # noqa: T201
        json.dumps(
            {
                **metrics,
                "input_rows": rows,
                "input_bytes": config.source.path.stat().st_size,
                "input_sha256": digest(config.source.path),
                "rate_count": RATE_COUNT,
                "diagnostics": diagnostics,
                "elapsed_seconds": metrics["seconds"],
                "rows_per_second": metrics["rows_s"],
                "memory_max_bytes": limit,
                "cgroup_peak_bytes": peak,
                "peak_staging_bytes_sampled": staged().total_bytes,
                "rejected_rows": rejected,
                "output_bytes": report.output_file.stat().st_size,
                "output_sha256": digest(report.output_file),
                "diagnostic_sha256": digest(report.error_file) if report.error_file else None,
                "exit_status": 0,
            }
        )
    )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("generate", "measure"))
    parser.add_argument("directory", type=Path)
    parser.add_argument("--rows", type=int, required=True)
    parser.add_argument("--diagnostics", action="store_true")
    args = parser.parse_args()
    args.directory.mkdir(parents=True, exist_ok=True)
    if args.action == "generate":
        generate_input(args.directory / "input.parquet", args.rows)
    else:
        measure_run(args.directory, args.rows, args.diagnostics)


if __name__ == "__main__":
    main()
