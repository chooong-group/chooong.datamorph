"""Format exact decimals as euros with German separators."""

# ruff: noqa: T201

from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory

import polars as pl

from chooong.datamorph import Pipeline, PipelineConfig


def main() -> None:
    source = pl.DataFrame(
        {"amount": [Decimal("1234.50"), Decimal("-1.20"), None]},
        schema={"amount": pl.Decimal(10, 2)},
    )
    step = {
        "id": "format",
        "plugin": "core.money.format",
        "inputs": {"value": "amount"},
        "output": "display_price",
        "params": {
            "decimal_separator": ",",
            "grouping_separator": ".",
            "currency": "EUR",
            "symbol": "€",
            "placement": "suffix",
        },
    }

    with TemporaryDirectory() as workdir:
        root = Path(workdir)
        input_file = root / "input.parquet"
        source.write_parquet(input_file)
        config = PipelineConfig.model_validate(
            {
                "schema_version": 1,
                "source": {"format": "parquet", "path": input_file},
                "steps": [step],
                "sink": {"format": "parquet", "path": root / "output.parquet"},
            }
        )
        report = Pipeline(config).compile().run()
        print("Input", source, sep="\n")
        print("Output", pl.read_parquet(report.output_file), sep="\n")


if __name__ == "__main__":
    main()
