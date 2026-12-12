"""Check the required metadata for a supplier declaration."""

# ruff: noqa: T201

from datetime import date
from pathlib import Path
from tempfile import TemporaryDirectory

import polars as pl

from chooong.datamorph import Pipeline, PipelineConfig
from chooong.datamorph.plugins import PluginRegistry


def main() -> None:
    source = pl.DataFrame(
        {
            "issuer": ["Supplier A", None],
            "reference": ["DoC-42"] * 2,
            "document_version": ["v1"] * 2,
            "manufacturer_id": ["VENDOR-A"] * 2,
            "mpn": ["000a-B"] * 2,
            "issued_on": [date(2026, 12, 12)] * 2,
        }
    )
    plugin = "electronics.declaration.validate_metadata"
    step = {
        "id": "check",
        "plugin": plugin,
        "inputs": {
            "document_version": "document_version",
            "issued_on": "issued_on",
            "issuer": "issuer",
            "manufacturer_id": "manufacturer_id",
            "mpn": "mpn",
            "reference": "reference",
        },
        "output": "result",
        "params": {"source": "synthetic", "version": "declarations-1"},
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
