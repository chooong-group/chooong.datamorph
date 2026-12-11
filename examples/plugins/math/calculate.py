"""Divide two Float64 columns and report division by zero."""

# ruff: noqa: T201

from pathlib import Path
from tempfile import TemporaryDirectory

import polars as pl

from chooong.datamorph import Pipeline, PipelineConfig


def main() -> None:
    source = pl.DataFrame({"numerator": [12.0, 3.0, None], "denominator": [4.0, 0.0, 4.0]})
    step = {
        "id": "p1",
        "plugin": "math.calculate",
        "inputs": {"left": "numerator", "right": "denominator"},
        "output": "quotient",
        "params": {"operation": "divide"},
    }
    with TemporaryDirectory() as workdir:
        root = Path(workdir)
        input_file = root / "input.parquet"
        source.write_parquet(input_file)
        errors = root / "issues.ndjson"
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
        print(pl.read_parquet(report.output_file))
        print(errors.read_text(encoding="utf-8"), end="")


if __name__ == "__main__":
    main()
