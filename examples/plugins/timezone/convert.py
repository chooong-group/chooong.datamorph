"""Display a UTC instant in Europe/Berlin."""

# ruff: noqa: T201

from datetime import UTC, datetime
from pathlib import Path
from tempfile import TemporaryDirectory

import polars as pl

from chooong.datamorph import Pipeline, PipelineConfig


def main() -> None:
    source = pl.DataFrame(
        {"ordered_at": [datetime(2026, 12, 31, 14, 30, tzinfo=UTC), None]},
        schema={"ordered_at": pl.Datetime("us", "UTC")},
    )
    step = {
        "id": "convert",
        "plugin": "core.timezone.convert",
        "inputs": {"value": "ordered_at"},
        "output": "berlin_time",
        "params": {"timezone": "Europe/Berlin"},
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
