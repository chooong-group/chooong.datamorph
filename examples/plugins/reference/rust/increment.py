"""Run the bundled Rust expression and report Int64 overflow."""

# ruff: noqa: T201

from pathlib import Path
from tempfile import TemporaryDirectory

import polars as pl

from chooong.datamorph import Pipeline, PipelineConfig


def main() -> None:
    source = pl.DataFrame({"quantity": [0, None, 2**63 - 1]}, schema={"quantity": pl.Int64})
    step = {
        "id": "increment",
        "plugin": "reference.rust.increment",
        "inputs": {"value": "quantity"},
        "output": "incremented_quantity",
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
