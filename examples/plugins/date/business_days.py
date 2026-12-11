"""Count signed working days with an explicit holiday calendar."""

# ruff: noqa: T201

from datetime import date
from pathlib import Path
from tempfile import TemporaryDirectory

import polars as pl

from chooong.datamorph import Pipeline, PipelineConfig


def main() -> None:
    source = pl.DataFrame(
        {
            "start": [date(2026, 12, 24), date(2026, 12, 29), None],
            "end": [date(2026, 12, 29), date(2026, 12, 24), date(2026, 12, 25)],
        }
    )
    steps = [
        {
            "id": "business",
            "plugin": "core.date.business_days",
            "inputs": {"start": "start", "end": "end"},
            "output": "days",
            "params": {"weekend": [6, 7], "holidays": ["2026-12-25", "2026-12-26"]},
        }
    ]
    with TemporaryDirectory() as workdir:
        root = Path(workdir)
        input_file = root / "input.parquet"
        errors = root / "issues.ndjson"
        source.write_parquet(input_file)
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
        print(pl.read_parquet(report.output_file))
        print(errors.read_text(encoding="utf-8"), end="")


if __name__ == "__main__":
    main()
