"""Check IBANs using an inline subset of a versioned registry."""

# ruff: noqa: T201

from pathlib import Path
from tempfile import TemporaryDirectory

import polars as pl

from chooong.datamorph import Pipeline, PipelineConfig
from chooong.datamorph.plugins import PluginRegistry


def main() -> None:
    source = pl.DataFrame({"value": ["GB82WEST12345698765432", "GB83WEST12345698765432", None]})
    step = {
        "id": "p1",
        "plugin": "banking.iban.validate",
        "inputs": {"value": "value"},
        "output": "value",
        "params": {
            "registry_version": "SWIFT 103, 2026-09 (example subset)",
            "formats": [{"country": "GB", "bban": "4!a14!n"}],
        },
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
        registry = PluginRegistry.with_core(
            allowed_external_ids={"banking.iban.validate"},
            trusted_distributions={"chooong.datamorph-domains": "0.1.0"},
        )
        report = Pipeline(config, registry=registry).compile().run()
        print(pl.read_parquet(report.output_file))
        print(errors.read_text(encoding="utf-8"), end="")


if __name__ == "__main__":
    main()
