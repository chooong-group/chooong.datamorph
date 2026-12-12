"""Check actual fractional digits without changing the amount's Decimal type."""

# ruff: noqa: T201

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
                [Decimal("1.2340"), Decimal("-1.2340"), Decimal("2.00")], dtype=pl.Decimal(10, 4)
            ),
            "code": ["USD", "KWD", "JPY"],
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
            "id": "scale",
            "plugin": "finance.amount.validate_scale",
            "inputs": {"amount": "amount", "currency": "code"},
            "output": "amount",
            "params": {"currencies": currencies},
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
