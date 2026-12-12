"""Parse a synthetic EDIFACT order into nested Parquet data."""

# ruff: noqa: T201

from pathlib import Path
from tempfile import TemporaryDirectory

import polars as pl

from chooong.datamorph import Pipeline, PipelineConfig
from chooong.datamorph.plugins import PluginRegistry


def main() -> None:
    message = (
        "UNH+42+ORDERS:D:96A:UN'"
        "BGM+220+SYNTHETIC-ORDER+9'"
        "DTM+137:20261211:102'"
        "LIN+1++ITEM-001:SA'"
        "QTY+21:2.125:PCE'"
        "UNS+S'"
        "UNT+7+42'"
    )
    source = pl.DataFrame({"message": [message, message.replace("UNT+7", "UNT+6"), None]})
    plugin = "industry.edifact.orders.parse"
    step = {
        "id": "p2",
        "plugin": plugin,
        "inputs": {"message": "message"},
        "output": "order",
        "params": {"profile": "d96a_basic"},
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
                "execution": {"allow_python_batch": True},
            }
        )
        registry = PluginRegistry.with_core(
            allowed_external_ids={plugin},
            trusted_distributions={"chooong.datamorph-specialized": "0.1.0"},
        )
        report = Pipeline(config, registry=registry).compile().run()
        print(pl.read_parquet(report.output_file))
        print(errors.read_text(encoding="utf-8"), end="")


if __name__ == "__main__":
    main()
