"""Measure dated Finance conversion with the full inline snapshot under cgroup v2."""

import argparse
import json
from datetime import date, timedelta
from decimal import ROUND_HALF_EVEN, Decimal
from itertools import islice, product
from pathlib import Path
from string import ascii_uppercase
from typing import Final

import polars as pl

from benchmarks.measurements import Measurement, digest
from benchmarks.parquet_engine import CGROUP, bytes_or_none, sample_staging
from chooong.datamorph import Pipeline, PipelineConfig
from chooong.datamorph.plugins import PluginRegistry

DAYS: Final = 128
CODES_COUNT: Final = 128
QUOTES: Final = DAYS * CODES_COUNT
CODES: Final = tuple(
    "".join(code) for code in islice(product(ascii_uppercase, repeat=3), CODES_COUNT)
)
START: Final = date(2026, 1, 1)
VERSION: Final = "synthetic-daily-1"
TARGET: Final = "ZZX"
AMOUNT: Final = Decimal("10.05")
EXPONENT: Final = 2


def generate_input(path: Path, rows: int, invalid_every: int) -> None:
    idx = pl.col("id")
    slot = idx % QUOTES
    code = pl.lit(list(CODES), dtype=pl.List(pl.String)).list.get(slot // DAYS)
    (
        pl.LazyFrame()
        .select(pl.int_range(rows, dtype=pl.Int64).alias("id"))
        .with_columns(
            code.alias("code"),
            pl.when(idx % invalid_every == 0)
            .then(pl.lit(START + timedelta(days=DAYS)))
            .otherwise(pl.lit(START) + pl.duration(days=slot % DAYS))
            .alias("rate_date"),
            pl.when(idx % 2 == 0)
            .then(AMOUNT)
            .otherwise(-AMOUNT)
            .cast(pl.Decimal(12, 4))
            .alias("amount"),
        )
        .sink_parquet(path, compression="uncompressed", row_group_size=16_384, engine="streaming")
    )


def rate(slot: int) -> Decimal:
    return Decimal(1005 + slot).scaleb(-3)


def make_config(directory: Path, input_file: Path, diagnostics: bool) -> PipelineConfig:
    errors: dict[str, object] = {"action": "reject_row"}
    if diagnostics:
        errors["sink"] = {"format": "parquet", "path": directory / "issues.parquet"}
    entries = [
        {
            "source_currency": CODES[slot // DAYS],
            "target_currency": TARGET,
            "rate_date": (START + timedelta(days=slot % DAYS)).isoformat(),
            "rate": format(rate(slot), "f"),
        }
        for slot in range(QUOTES)
    ]
    currencies = {
        "source": "synthetic",
        "version": "bench-1",
        "entries": [{"code": code, "exponent": EXPONENT} for code in (*CODES, TARGET)],
    }
    return PipelineConfig.model_validate(
        {
            "schema_version": 1,
            "source": {"format": "parquet", "path": input_file},
            "sink": {"format": "parquet", "path": directory / "output.parquet"},
            "error_handling": errors,
            "steps": [
                {
                    "id": "minor",
                    "plugin": "finance.currency.minor_units",
                    "output": "exponent",
                    "inputs": {"currency": "code"},
                    "params": {"currencies": currencies},
                },
                {
                    "id": "scale",
                    "plugin": "finance.amount.validate_scale",
                    "output": "amount",
                    "inputs": {"amount": "amount", "currency": "code"},
                    "params": {"currencies": currencies},
                },
                {
                    "id": "fx",
                    "plugin": "finance.fx.convert",
                    "output": "converted",
                    "inputs": {
                        "amount": "amount",
                        "source_currency": "code",
                        "rate_date": "rate_date",
                    },
                    "params": {
                        "target_currency": TARGET,
                        "mode": "half_to_even",
                        "currencies": currencies,
                        "rates": {
                            "source": "synthetic",
                            "version": VERSION,
                            "rate_type": "closing_mid",
                            "entries": entries,
                        },
                    },
                },
            ],
        }
    )


def verify(output: Path, errors: Path | None, rows: int, invalid_every: int) -> None:
    amounts = [
        (AMOUNT * rate(slot)).quantize(Decimal("0.01"), rounding=ROUND_HALF_EVEN)
        for slot in range(QUOTES)
    ]
    reference = pl.DataFrame(
        {
            "slot": range(QUOTES),
            "expected": pl.Series(amounts, dtype=pl.Decimal(38, 4)),
        }
    ).lazy()
    index = pl.col("id")
    converted = pl.col("converted")
    sign = pl.when(index % 2 == 0).then(1).otherwise(-1)
    valid = (
        index.is_between(0, rows - 1)
        & (index % invalid_every != 0)
        & (index.diff() > 0).fill_null(True)
        & (pl.col("exponent") == EXPONENT)
        & (converted.struct.field("currency") == TARGET)
        & (converted.struct.field("snapshot_version") == VERSION)
        & (converted.struct.field("rate_date") == pl.col("rate_date"))
        & (converted.struct.field("amount") == pl.col("expected") * sign)
    ).fill_null(False)
    result_ok = (
        pl.scan_parquet(output)
        .with_columns((index % QUOTES).alias("slot"))
        .join(reference, on="slot", how="left", maintain_order="left")
        .select(valid.all())
        .collect(engine="streaming")
        .item()
    )
    if not result_ok:
        raise ValueError("the Finance result disagrees with the independent reference")
    if errors is not None:
        checks = (
            (pl.col("record_index") < rows)
            & (pl.col("record_index") % invalid_every == 0)
            & (pl.col("code") == "FX_RATE_MISSING")
            & (pl.col("field") == "rate_date")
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
        if not valid_events or unique_positions != (rows + invalid_every - 1) // invalid_every:
            raise ValueError("unexpected Finance diagnostic records")


def measure_run(
    directory: Path, input_file: Path, rows: int, invalid_every: int, diagnostics: bool
) -> None:
    limit = bytes_or_none(CGROUP / "memory.max")
    swap = bytes_or_none(CGROUP / "memory.swap.max")
    if limit is None or swap != 0:
        raise ValueError("measurement requires a fixed cgroup memory.max and swap disabled")
    config = make_config(directory, input_file, diagnostics)
    registry = PluginRegistry.with_core(
        allowed_external_ids={step.plugin for step in config.steps},
        trusted_distributions={"chooong.datamorph-finance": "0.1.0"},
    )
    errors = None if config.error_handling.sink is None else config.error_handling.sink.path
    with sample_staging(config.sink.path, errors, enabled=True) as staged:
        measurement = Measurement.start()
        report = Pipeline(config, registry=registry).compile().run()
        metrics = measurement.finish(report.input_rows)
    peak = bytes_or_none(CGROUP / "memory.peak")
    rejected = (rows + invalid_every - 1) // invalid_every
    if (
        report.input_rows != rows
        or report.output_rows != rows - rejected
        or report.rejected_rows != rejected
        or report.error_counts_by_code != {"FX_RATE_MISSING": rejected}
    ):
        raise ValueError("unexpected Finance execution counts")
    verify(report.output_file, report.error_file, rows, invalid_every)
    print(  # noqa: T201
        json.dumps(
            {
                **metrics,
                "input_rows": rows,
                "input_bytes": input_file.stat().st_size,
                "input_sha256": digest(input_file),
                "quote_count": QUOTES,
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
    parser.add_argument("--invalid-every", type=int, default=997)
    parser.add_argument("--diagnostics", action="store_true")
    parser.add_argument("--input", type=Path)
    args = parser.parse_args()
    if args.rows < 1 or args.invalid_every < 1:
        parser.error("--rows and --invalid-every must be positive")
    args.directory.mkdir(parents=True, exist_ok=True)
    path = args.input if args.input is not None else args.directory / "input.parquet"
    if args.action == "generate":
        generate_input(path, args.rows, args.invalid_every)
    else:
        measure_run(args.directory, path, args.rows, args.invalid_every, args.diagnostics)


if __name__ == "__main__":
    main()
