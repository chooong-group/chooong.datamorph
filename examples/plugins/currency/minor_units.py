"""Round-trip exact major and minor units."""

# ruff: noqa: T201

from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory

import polars as pl

from chooong.datamorph import Pipeline, PipelineConfig


def main() -> None:
    source = pl.DataFrame(
        {
            "amount": pl.Series(
                [Decimal("12.340"), Decimal("-1.255"), Decimal("-3.000"), None],
                dtype=pl.Decimal(10, 3),
            )
        }
    )
    currencies = {
        "source": "synthetic example",
        "version": "example-1",
        "entries": [{"code": "EUR", "exponent": 2}],
    }
    steps = [
        {
            "id": "minor",
            "plugin": "core.currency.minor_units",
            "inputs": {"value": "amount"},
            "output": "minor",
            "params": {"direction": "to_minor", "currency": "EUR", "currencies": currencies},
        },
        {
            "id": "major",
            "plugin": "core.currency.minor_units",
            "inputs": {"value": "minor"},
            "output": "major",
            "params": {
                "direction": "to_major",
                "currency": "EUR",
                "currencies": currencies,
                "precision": 10,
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
        report = Pipeline(config).compile().run()
        print(pl.read_parquet(report.output_file))
        print(errors.read_text(encoding="utf-8"), end="")


if __name__ == "__main__":
    main()
