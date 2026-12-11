"""Add one calendar month and clamp dates at the end of shorter months."""

# ruff: noqa: T201

from datetime import date
from pathlib import Path
from tempfile import TemporaryDirectory

import polars as pl

from chooong.datamorph import Pipeline, PipelineConfig


def main() -> None:
    source = pl.DataFrame({"ordered_on": [date(2024, 1, 31), date(2026, 1, 31), None]})
    step = {
        "id": "add",
        "plugin": "core.date.add",
        "inputs": {"value": "ordered_on"},
        "output": "due_on",
        "params": {"months": 1},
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
