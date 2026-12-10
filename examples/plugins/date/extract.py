"""Extract the ISO week number across a year boundary."""

# ruff: noqa: T201

from datetime import date
from pathlib import Path
from tempfile import TemporaryDirectory

import polars as pl

from chooong.datamorph import Pipeline, PipelineConfig


def main() -> None:
    source = pl.DataFrame({"ordered_on": [date(2025, 12, 29), date(2026, 1, 4), None]})
    step = {
        "id": "extract",
        "plugin": "core.date.extract",
        "inputs": {"value": "ordered_on"},
        "output": "iso_week",
        "params": {"part": "iso_week"},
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
