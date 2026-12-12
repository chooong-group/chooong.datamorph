"""Run checked Int64 increment using Rust and an installed Python batch plugin."""

# ruff: noqa: T201

from pathlib import Path
from tempfile import TemporaryDirectory

import polars as pl

from chooong.datamorph import Pipeline, PipelineConfig
from chooong.datamorph.plugins import PluginRegistry

RUST_PLUGIN = "reference.rust.increment"
PYTHON_PLUGIN = "reference.python_batch.increment"


def increment(source: Path, plugin_id: str, registry: PluginRegistry) -> None:
    config = PipelineConfig.model_validate(
        {
            "schema_version": 1,
            "source": {"format": "parquet", "path": source},
            "steps": [
                {
                    "id": "increment",
                    "plugin": plugin_id,
                    "inputs": {"value": "quantity"},
                    "output": "quantity",
                }
            ],
            "sink": {"format": "ndjson", "path": source.with_name(f"{plugin_id}.ndjson")},
            "error_handling": {"action": "reject_row"},
            "execution": {"allow_python_batch": plugin_id == PYTHON_PLUGIN, "python_batch_size": 2},
        }
    )
    report = Pipeline(config, registry=registry).compile().run()
    print(plugin_id)
    print(report.output_file.read_text(encoding="utf-8"), end="")
    print(f"Rejected {report.rejected_rows}: {dict(report.error_counts_by_code)}")


def main() -> None:
    with TemporaryDirectory() as workdir:
        source = Path(workdir) / "input.parquet"
        pl.DataFrame(
            {"quantity": [0, None, 2**63 - 1]}, schema={"quantity": pl.Int64}
        ).write_parquet(source)

        increment(source, RUST_PLUGIN, PluginRegistry.with_core())
        # Host allowlist and pipeline execution permission are separate opt-ins.
        registry = PluginRegistry.with_core(
            allowed_external_ids={PYTHON_PLUGIN},
            trusted_distributions={"datamorph-batch-example": "0.1.0"},
        )
        increment(source, PYTHON_PLUGIN, registry)


if __name__ == "__main__":
    main()
