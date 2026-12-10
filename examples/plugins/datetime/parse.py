"""Parse timestamps with explicit offsets into UTC."""

# ruff: noqa: T201

from pathlib import Path
from tempfile import TemporaryDirectory

import polars as pl

from chooong.datamorph import Pipeline, PipelineConfig


def main() -> None:
    source = pl.DataFrame(
        {
            "timestamp_text": [
                "2026-12-31T15:30:00+01:00",
                "2026-12-31T14:30:00Z",
                "2026-12-31T15:30:00",
                None,
            ]
        }
    )
    step = {
        "id": "parse",
        "plugin": "core.datetime.parse",
        "inputs": {"value": "timestamp_text"},
        "output": "ordered_at",
        "params": {"format": "%Y-%m-%dT%H:%M:%S%:z"},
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
