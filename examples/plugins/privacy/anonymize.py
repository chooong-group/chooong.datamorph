"""Suppress an entire String field before publication."""

# ruff: noqa: T201

from pathlib import Path
from tempfile import TemporaryDirectory

import polars as pl

from chooong.datamorph import Pipeline, PipelineConfig


def main() -> None:
    source = pl.DataFrame({"value": ["sample-12", "sample-13", None]})
    step = {
        "id": "p1",
        "plugin": "privacy.anonymize",
        "inputs": {"value": "value"},
        "output": "value",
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
        print(pl.read_parquet(report.output_file))


if __name__ == "__main__":
    main()
