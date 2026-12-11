"""Convert a Gregorian date to Persian and back, with structured diagnostics."""

# ruff: noqa: T201

from pathlib import Path
from tempfile import TemporaryDirectory

import polars as pl

from chooong.datamorph import Pipeline, PipelineConfig


def main() -> None:
    source = pl.DataFrame({"date_text": ["2025-03-20", "2025-02-29", "1925-03-20", None]})
    steps = [
        {
            "id": "to_persian",
            "plugin": "core.date.convert_calendar",
            "inputs": {"value": "date_text"},
            "output": "persian",
            "params": {"source_calendar": "gregorian", "target_calendar": "persian"},
        },
        {
            "id": "to_gregorian",
            "plugin": "core.date.convert_calendar",
            "inputs": {"value": "persian"},
            "output": "gregorian",
            "params": {"source_calendar": "persian", "target_calendar": "gregorian"},
        },
    ]

    with TemporaryDirectory() as workdir:
        root = Path(workdir)
        input_file = root / "input.parquet"
        source.write_parquet(input_file)
        errors = root / "errors.ndjson"
        config = PipelineConfig.model_validate(
            {
                "schema_version": 1,
                "source": {"format": "parquet", "path": input_file},
                "steps": steps,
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
