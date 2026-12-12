"""Validate reporting amounts and convert them using dated rate snapshots."""

# ruff: noqa: T201

from datetime import date
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory

import polars as pl

from chooong.datamorph import Pipeline, PipelineConfig
from chooong.datamorph.plugins import PluginRegistry


def main() -> None:
    source = pl.DataFrame(
        {
            "amount": pl.Series(
                [Decimal("100.00"), Decimal("100.00"), Decimal("1.234"), Decimal("100.00")],
                dtype=pl.Decimal(12, 3),
            ),
            "code": ["USD"] * 4,
            "rate_date": [date(2026, 12, day) for day in (8, 9, 8, 10)],
        }
    )
    currencies = {
        "source": "synthetic example",
        "version": "currency-example-1",
        "entries": [
            {"code": "JPY", "exponent": 0},
            {"code": "USD", "exponent": 2},
            {"code": "KWD", "exponent": 3},
            {"code": "EUR", "exponent": 2},
            {"code": "XAU", "exponent": None},
        ],
    }
    steps = [
        {
            "id": "minor",
            "plugin": "finance.currency.minor_units",
            "inputs": {"currency": "code"},
            "output": "exponent",
            "params": {"currencies": currencies},
        },
        {
            "id": "scale",
            "plugin": "finance.amount.validate_scale",
            "inputs": {"amount": "amount", "currency": "code"},
            "output": "amount",
            "params": {"currencies": currencies},
        },
        {
            "id": "fx",
            "plugin": "finance.fx.convert",
            "inputs": {"amount": "amount", "source_currency": "code", "rate_date": "rate_date"},
            "output": "converted",
            "params": {
                "currencies": currencies,
                "target_currency": "EUR",
                "mode": "half_to_even",
                "rates": {
                    "source": "synthetic example",
                    "version": "rates-example-1",
                    "rate_type": "closing_mid",
                    "entries": [
                        {
                            "source_currency": "USD",
                            "target_currency": "EUR",
                            "rate_date": "2026-12-08",
                            "rate": "0.91",
                        },
                        {
                            "source_currency": "USD",
                            "target_currency": "EUR",
                            "rate_date": "2026-12-09",
                            "rate": "0.92",
                        },
                    ],
                },
            },
        },
    ]
    with TemporaryDirectory() as workdir:
        root = Path(workdir)
        input_file = root / "input.parquet"
        errors = root / "issues.ndjson"
        source.write_parquet(input_file)
        config = PipelineConfig.model_validate(
            {
                "schema_version": 1,
                "source": {"format": "parquet", "path": input_file},
                "steps": steps,
                "sink": {"format": "parquet", "path": root / "output.parquet"},
                "error_handling": {
                    "action": "reject_row",
                    "sink": {"format": "ndjson", "path": errors},
                },
            }
        )
        registry = PluginRegistry.with_core(
            allowed_external_ids={step.plugin for step in config.steps},
            trusted_distributions={"chooong.datamorph-finance": "0.1.0"},
        )
        report = Pipeline(config, registry=registry).compile().run()
        print(pl.read_parquet(report.output_file))
        print(errors.read_text(encoding="utf-8"), end="")


if __name__ == "__main__":
    main()
