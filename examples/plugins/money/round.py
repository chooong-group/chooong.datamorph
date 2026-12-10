"""Round exact decimals to cents using ties-to-even."""

# ruff: noqa: T201

from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory

import polars as pl

from chooong.datamorph import Pipeline, PipelineConfig


def main() -> None:
    source = pl.DataFrame(
        {"amount": [Decimal("1.245"), Decimal("1.255"), Decimal("-1.235"), None]},
        schema={"amount": pl.Decimal(10, 3)},
    )
    step = {
        "id": "round",
        "plugin": "core.money.round",
        "inputs": {"value": "amount"},
        "output": "rounded_amount",
        "params": {"scale": 2, "mode": "half_to_even"},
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
