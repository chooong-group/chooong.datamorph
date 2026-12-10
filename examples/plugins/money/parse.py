"""Parse German euro amounts into a struct with a Decimal and a currency code."""

# ruff: noqa: T201

from pathlib import Path
from tempfile import TemporaryDirectory

import polars as pl

from chooong.datamorph import Pipeline, PipelineConfig


def main() -> None:
    source = pl.DataFrame({"price_text": ["1.234,50 €", "1.234,50 $", None]})
    step = {
        "id": "parse",
        "plugin": "core.money.parse",
        "inputs": {"value": "price_text"},
        "output": "money",
        "params": {
            "decimal_separator": ",",
            "grouping_separator": ".",
            "precision": 10,
            "scale": 2,
            "currency": "EUR",
            "symbol": "€",
            "placement": "suffix",
        },
    }

    with TemporaryDirectory() as workdir:
        root = Path(workdir)
        input_file = root / "input.parquet"
        source.write_parquet(input_file)
        errors = root / "errors.ndjson"
        config = PipelineConfig.model_validate(
            {
                "schema_version": 1,
                "source": {"format": "parquet", "path": input_file},
                "steps": [step],
                "sink": {"format": "parquet", "path": root / "output.parquet"},
                "error_handling": {
                    "action": "reject_row",
                    "sink": {"format": "ndjson", "path": errors},
                },
            }
        )
        report = Pipeline(config).compile().run()
        print("Input", source, sep="\n")
        print("Output", pl.read_parquet(report.output_file), sep="\n")
        print("Diagnostics", errors.read_text(encoding="utf-8"), sep="\n", end="")


if __name__ == "__main__":
    main()
