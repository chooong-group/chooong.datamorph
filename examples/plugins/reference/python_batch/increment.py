"""Run the installed Python batch plugin with explicit host approval."""

# ruff: noqa: T201

from pathlib import Path
from tempfile import TemporaryDirectory

import polars as pl

from chooong.datamorph import Pipeline, PipelineConfig
from chooong.datamorph.plugins import PluginRegistry


def main() -> None:
    source = pl.DataFrame({"quantity": [0, None, 2**63 - 1]}, schema={"quantity": pl.Int64})
    step = {
        "id": "increment",
        "plugin": "reference.python_batch.increment",
        "inputs": {"value": "quantity"},
        "output": "incremented_quantity",
    }

    registry = PluginRegistry.with_core(
        allowed_external_ids={"reference.python_batch.increment"},
        trusted_distributions={"datamorph-batch-example": "0.1.0"},
    )
    if "reference.python_batch.increment" not in registry.plugin_ids:
        raise SystemExit("Install the external batch plugin first. See examples/README.md.")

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
                "execution": {"allow_python_batch": True, "python_batch_size": 2},
            }
        )
        report = Pipeline(config, registry=registry).compile().run()
        print("Input", source, sep="\n")
        print("Output", pl.read_parquet(report.output_file), sep="\n")
        print("Diagnostics", errors.read_text(encoding="utf-8"), sep="\n", end="")


if __name__ == "__main__":
    main()
