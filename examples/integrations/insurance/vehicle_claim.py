"""Stage a claim with a canonical vehicle ID and the effective policy revision."""

# ruff: noqa: T201

from datetime import date
from pathlib import Path
from tempfile import TemporaryDirectory

import polars as pl

from chooong.datamorph import Pipeline, PipelineConfig
from chooong.datamorph.plugins import PluginRegistry, Step


def main() -> None:
    steps = [
        Step(
            id="normalize_vin",
            plugin="automotive.vin.normalize",
            inputs={"vin": "vin"},
            output="vin",
        ),
        Step(
            id="validate_vin",
            plugin="automotive.vin.validate",
            inputs={"vin": "vin"},
            output="vehicle_key",
            params={"profile": "us"},
        ),
        Step(
            id="normalize_policy",
            plugin="insurance.policy.id.normalize",
            inputs={"policy_id": "policy"},
            output="policy",
            params={
                "profile": {
                    "insurer_id": "INS-A",
                    "version": "ids-1",
                    "prefix": "AB-",
                    "pattern": "[0-9]{4}",
                }
            },
        ),
        Step(
            id="select_revision",
            plugin="insurance.policy.lookup",
            inputs={"insurer_id": "insurer", "policy_id": "policy", "reference_date": "event"},
            output="revision",
            params={
                "end_inclusive": False,
                "snapshot": {
                    "source": "synthetic",
                    "version": "policies-1",
                    "entries": [
                        {
                            "insurer_id": "INS-A",
                            "policy_id": "0042",
                            "policy_key": "policy-42",
                            "revision": "r2",
                            "valid_from": "2026-03-01",
                        },
                    ],
                },
            },
        ),
        Step(
            id="effective_start",
            plugin="core.struct.field",
            inputs={"value": "revision"},
            output="valid_from",
            params={"field": "valid_from"},
        ),
        Step(
            id="effective_end",
            plugin="core.struct.field",
            inputs={"value": "revision"},
            output="valid_until",
            params={"field": "valid_until"},
        ),
        Step(
            id="check_claim",
            plugin="insurance.claim.dates.validate",
            inputs={
                "event_date": "event",
                "reported_on": "reported",
                "valid_from": "valid_from",
                "valid_until": "valid_until",
            },
            output="event",
            params={"end_inclusive": False},
        ),
    ]
    with TemporaryDirectory() as workdir:
        root = Path(workdir)
        issues = root / "issues.ndjson"
        source = root / "input.parquet"
        pl.DataFrame(
            {
                "vin": [" 1m8gdm9axkp042788 "] * 2,
                "insurer": ["INS-A"] * 2,
                "policy": ["AB-0042"] * 2,
                "event": [date(2026, 12, 12)] * 2,
                "reported": [date(2026, 12, 12), date(2026, 12, 11)],
            }
        ).write_parquet(source)
        config = PipelineConfig.model_validate(
            {
                "schema_version": 1,
                "source": {"format": "parquet", "path": source},
                "steps": steps,
                "sink": {"format": "parquet", "path": root / "staging.parquet"},
                "execution": {"allow_python_batch": True},
                "error_handling": {
                    "action": "reject_row",
                    "sink": {"format": "ndjson", "path": issues},
                },
            }
        )
        allowed = {step.plugin for step in steps if not step.plugin.startswith("core.")}
        report = (
            Pipeline(
                config,
                registry=PluginRegistry.with_core(
                    allowed_external_ids=allowed,
                    trusted_distributions={
                        "chooong.datamorph-insurance": "0.1.0",
                        "chooong.datamorph-automotive": "0.1.0",
                    },
                ),
            )
            .compile()
            .run()
        )
        print(
            pl.read_parquet(report.output_file)
            .select("vehicle_key", "revision", "event")
            .to_dicts()
        )
        print(issues.read_text(encoding="utf-8"), end="")


if __name__ == "__main__":
    main()
