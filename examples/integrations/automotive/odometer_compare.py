"""Compare two already matched readings for the same vehicle."""

# ruff: noqa: T201

from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory

import polars as pl

from chooong.datamorph import Pipeline, PipelineConfig
from chooong.datamorph.plugins import PluginRegistry


def main() -> None:
    source = pl.DataFrame(
        {
            "previous_at": [datetime(2026, 12, 11, tzinfo=UTC)] * 2,
            "current_at": [datetime(2026, 12, 12, tzinfo=UTC)] * 2,
            "previous_km": pl.Series([Decimal("100"), Decimal("100")], dtype=pl.Decimal(12, 3)),
            "current_km": pl.Series([Decimal("100"), Decimal("99")], dtype=pl.Decimal(12, 3)),
        }
    )
    plugin = "automotive.odometer.compare"
    step = {
        "id": "check",
        "plugin": plugin,
        "inputs": {
            "current_at": "current_at",
            "current_km": "current_km",
            "previous_at": "previous_at",
            "previous_km": "previous_km",
        },
        "output": "result",
        "params": {},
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
            trusted_distributions={"chooong.datamorph-automotive": "0.1.0"},
        )
        report = Pipeline(config, registry=registry).compile().run()
        print(pl.read_parquet(report.output_file)["result"].to_list())
        print(errors.read_text(encoding="utf-8"), end="")


if __name__ == "__main__":
    main()
