"""Resolve alias labels and mark unit-dependent codes."""

# ruff: noqa: T201

from pathlib import Path
from tempfile import TemporaryDirectory

import polars as pl

from chooong.datamorph import Pipeline, PipelineConfig
from chooong.datamorph.plugins import PluginRegistry


def main() -> None:
    source = pl.DataFrame({"label": ["QFN16", "0603"]})
    plugin = "electronics.package.normalize"
    step = {
        "id": "check",
        "plugin": plugin,
        "inputs": {"package_label": "label"},
        "output": "result",
        "params": {
            "entries": [
                {"label": "QFN16", "package_code": "QFN-16"},
                {"label": "0603", "measurement_system": "metric", "package_code": "metric-0603"},
                {
                    "label": "0603",
                    "measurement_system": "imperial",
                    "package_code": "imperial-0603",
                },
            ],
            "source": "synthetic",
            "version": "packages-1",
        },
    }
    with TemporaryDirectory() as workdir:
        root = Path(workdir)
        input_file = root / "input.parquet"
        errors = root / "issues.ndjson"
        source.write_parquet(input_file)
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
        registry = PluginRegistry.with_core(
            allowed_external_ids={plugin},
            trusted_distributions={"chooong.datamorph-electronics": "0.1.0"},
        )
        report = Pipeline(config, registry=registry).compile().run()
        print(pl.read_parquet(report.output_file)["result"].to_list())
        print(errors.read_text(encoding="utf-8"), end="")


if __name__ == "__main__":
    main()
