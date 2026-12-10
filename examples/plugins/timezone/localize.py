"""Choose the earlier repeated hour and reject the missing DST hour."""

# ruff: noqa: T201

from datetime import datetime
from pathlib import Path
from tempfile import TemporaryDirectory

import polars as pl

from chooong.datamorph import Pipeline, PipelineConfig


def main() -> None:
    source = pl.DataFrame(
        {
            "local_time": [
                datetime.fromisoformat("2026-03-29T02:30"),
                datetime.fromisoformat("2026-10-25T02:30"),
                datetime.fromisoformat("2026-12-31T15:30"),
                None,
            ]
        },
        schema={"local_time": pl.Datetime("us")},
    )
    step = {
        "id": "localize",
        "plugin": "core.timezone.localize",
        "inputs": {"value": "local_time"},
        "output": "berlin_time",
        "params": {"timezone": "Europe/Berlin", "ambiguous": "earliest", "nonexistent": "error"},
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
