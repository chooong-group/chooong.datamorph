"""Select the policy revision effective on a reference date."""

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
            "insurer": ["INS-A", "INS-A"],
            "policy": ["0042", "missing"],
            "when": [date(2025, 3, 1)] * 2,
        }
    )
    plugin = "insurance.policy.lookup"
    step = {
        "id": "check",
        "plugin": plugin,
        "inputs": {"insurer_id": "insurer", "policy_id": "policy", "reference_date": "when"},
        "output": "result",
        "params": {
            "end_inclusive": False,
            "snapshot": {
                "entries": [
                    {
                        "insurer_id": "INS-A",
                        "policy_id": "0042",
                        "policy_key": "policy-42",
                        "revision": "r1",
                        "valid_from": "2025-01-01",
                        "valid_until": "2025-03-01",
                    },
                    {
                        "insurer_id": "INS-A",
                        "policy_id": "0042",
                        "policy_key": "policy-42",
                        "revision": "r2",
                        "valid_from": "2025-03-01",
                    },
                ],
                "source": "synthetic",
                "version": "policies-1",
            },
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
                "execution": {"allow_python_batch": True},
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
