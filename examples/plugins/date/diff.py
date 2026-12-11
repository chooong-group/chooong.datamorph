"""Calculate signed elapsed days between order and shipment."""

# ruff: noqa: T201

from datetime import date
from pathlib import Path
from tempfile import TemporaryDirectory

import polars as pl

from chooong.datamorph import Pipeline, PipelineConfig


def main() -> None:
    source = pl.DataFrame(
        {
            "ordered_on": [date(2026, 1, 31), date(2026, 12, 31), None],
            "shipped_on": [date(2026, 2, 1), date(2026, 12, 30), date(2027, 1, 1)],
        }
    )
    step = {
        "id": "diff",
        "plugin": "core.date.diff",
        "inputs": {"end": "shipped_on", "start": "ordered_on"},
        "output": "elapsed_days",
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
