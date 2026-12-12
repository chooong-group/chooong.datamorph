"""Normalize a part number using a manufacturer profile."""

# ruff: noqa: T201

from pathlib import Path
from tempfile import TemporaryDirectory

import polars as pl

from chooong.datamorph import Pipeline, PipelineConfig
from chooong.datamorph.plugins import PluginRegistry


def main() -> None:
    source = pl.DataFrame(
        {"manufacturer": ["VENDOR-A", "VENDOR-B"], "part": [" 000a-B ", "000a-B"]}
    )
    plugin = "electronics.mpn.normalize"
    step = {
        "id": "check",
        "plugin": plugin,
        "inputs": {"manufacturer_id": "manufacturer", "mpn": "part"},
        "output": "result",
        "params": {
            "profiles": [{"manufacturer_id": "VENDOR-A", "pattern": "[A-Za-z0-9-]+", "trim": True}],
            "source": "synthetic",
            "version": "mpn-1",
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
