"""Check a claim against its policy dates and reporting date."""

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
            "event": [date(2025, 2, 1), date(2025, 3, 1)],
            "reported": [date(2025, 2, 2), date(2025, 2, 28)],
            "start": [date(2025, 1, 1)] * 2,
            "end": [date(2025, 3, 1)] * 2,
        }
    )
    plugin = "insurance.claim.dates.validate"
    step = {
        "id": "check",
        "plugin": plugin,
        "inputs": {
            "event_date": "event",
            "reported_on": "reported",
            "valid_from": "start",
            "valid_until": "end",
        },
        "output": "result",
        "params": {"end_inclusive": False},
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
            trusted_distributions={"chooong.datamorph-insurance": "0.1.0"},
        )
        report = Pipeline(config, registry=registry).compile().run()
        print(pl.read_parquet(report.output_file)["result"].to_list())
        print(errors.read_text(encoding="utf-8"), end="")


if __name__ == "__main__":
    main()
