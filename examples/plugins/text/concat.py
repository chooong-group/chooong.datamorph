"""Combine text columns in either order and append a fixed suffix."""

# ruff: noqa: T201

from pathlib import Path
from tempfile import TemporaryDirectory

import polars as pl

from chooong.datamorph import Pipeline, PipelineConfig
from chooong.datamorph.plugins import Step


def main() -> None:
    source = pl.DataFrame({"value2": ["B", "", None, ""], "value1": ["A", "A", "A", ""]})
    steps = [
        Step(
            id="join_values",
            plugin="core.text.concat",
            output="joined",
            params={"columns": ["value1", "value2"], "separator": "--"},
        ),
        Step(
            id="append_end",
            plugin="core.text.replace",
            inputs={"value": "joined"},
            output="combined",
            params={"pattern": r"\z", "replacement": "end", "regex": True},
        ),
        Step(
            id="join_in_reverse",
            plugin="core.text.concat",
            output="reversed",
            params={"columns": ["value2", "value1"], "separator": "--"},
        ),
    ]

    with TemporaryDirectory() as workdir:
        root = Path(workdir)
        input_file = root / "input.parquet"
        source.write_parquet(input_file)
        config = PipelineConfig.model_validate(
            {
                "schema_version": 1,
                "source": {"format": "parquet", "path": input_file},
                "steps": steps,
                "sink": {"format": "parquet", "path": root / "output.parquet"},
            }
        )
        report = Pipeline(config).compile().run()
        result = pl.read_parquet(report.output_file).select(
            "value1", "value2", "combined", "reversed"
        )
        for row in result.iter_rows():
            print(row)


if __name__ == "__main__":
    main()
