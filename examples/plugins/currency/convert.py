"""Convert with a synthetic directed rate snapshot."""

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
                [Decimal("1"), Decimal("-1"), Decimal("2"), None], dtype=pl.Decimal(10, 2)
            ),
            "currency": ["USD", "USD", "JPY", None],
        }
    )
    steps = [
        {
            "id": "convert",
            "plugin": "core.currency.convert",
            "inputs": {"amount": "amount", "source_currency": "currency"},
            "output": "eur",
            "params": {
                "target_currency": "EUR",
                "precision": 10,
                "mode": "half_away_from_zero",
                "currencies": {
                    "source": "synthetic example",
                    "version": "example-1",
                    "entries": [
                        {"code": "USD", "exponent": 2},
                        {"code": "EUR", "exponent": 2},
                        {"code": "JPY", "exponent": 0},
                    ],
                },
                "rates": {
                    "source": "synthetic example",
                    "version": "example-1",
                    "as_of": "2026-12-11",
                    "entries": [
                        {"source_currency": "USD", "target_currency": "EUR", "rate": "1.005"}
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
        report = Pipeline(config).compile().run()
        print(pl.read_parquet(report.output_file))
        print(errors.read_text(encoding="utf-8"), end="")


if __name__ == "__main__":
    main()
