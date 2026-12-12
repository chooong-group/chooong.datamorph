"""Find the product assigned to a supplier and its SKU."""

# ruff: noqa: T201

from pathlib import Path
from tempfile import TemporaryDirectory

import polars as pl

from chooong.datamorph import Pipeline, PipelineConfig
from chooong.datamorph.plugins import PluginRegistry


def main() -> None:
    source = pl.DataFrame({"supplier": ["A", "B", "A"], "sku": ["001", "001", "404"]})
    step = {
        "id": "p1",
        "plugin": "commerce.sku.lookup",
        "inputs": {"supplier": "supplier", "sku": "sku"},
        "output": "product",
        "params": {
            "catalog_version": "example-2026-12",
            "entries": [
                {"supplier": "A", "sku": "001", "product": "P-100"},
                {"supplier": "B", "sku": "001", "product": "P-200"},
            ],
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
            allowed_external_ids={"commerce.sku.lookup"},
            trusted_distributions={"chooong.datamorph-domains": "0.1.0"},
        )
        report = Pipeline(config, registry=registry).compile().run()
        print(pl.read_parquet(report.output_file))
        print(errors.read_text(encoding="utf-8"), end="")


if __name__ == "__main__":
    main()
