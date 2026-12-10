"""Reject shipments dated before their order."""

# ruff: noqa: T201

from datetime import date
from pathlib import Path
from tempfile import TemporaryDirectory

import polars as pl

from chooong.datamorph import Pipeline, PipelineConfig


def main() -> None:
    source = pl.DataFrame(
        {
            "ordered_on": [date(2026, 1, 31), date(2026, 12, 31), date(2027, 1, 1)],
            "shipped_on": [date(2026, 2, 1), date(2026, 12, 30), None],
        }
    )
    step = {
        "id": "compare",
        "plugin": "core.validate.compare",
        "inputs": {"other": "ordered_on", "value": "shipped_on"},
        "output": "shipped_on",
        "params": {"operator": "ge"},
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
