"""Replay VIES evidence, optionally obtained from the official test service."""

# ruff: noqa: T201

from argparse import ArgumentParser
from dataclasses import asdict
from datetime import date
from pathlib import Path
from tempfile import TemporaryDirectory

import polars as pl
from chooong.datamorph_specialized.vies import ViesCheck, ViesEnvironment, ViesStatus, check_vat

from chooong.datamorph import Pipeline, PipelineConfig
from chooong.datamorph.plugins import PluginRegistry


def main() -> None:
    parser = ArgumentParser(description=__doc__)
    parser.add_argument(
        "--live-test", action="store_true", help="Send synthetic IDs to the EU test service"
    )
    live_test = parser.parse_args().live_test is True
    environment = ViesEnvironment.TEST
    test_ids = ("DE100", "DE200", "DE301")
    checked = date(2026, 12, 11)
    checks = (
        [check_vat(value, environment=environment) for value in test_ids]
        if live_test
        else [
            ViesCheck("DE100", environment, ViesStatus.VALID, checked),
            ViesCheck("DE200", environment, ViesStatus.INVALID, checked),
            ViesCheck("DE301", environment, ViesStatus.UNAVAILABLE, None),
        ]
    )
    entries: list[dict[str, object]] = []
    for result in checks:
        entry = asdict(result.to_snapshot_entry())
        when = result.request_date
        entry["request_date"] = when.isoformat() if when is not None else None
        entries.append(entry)
        if live_test:
            print(result)

    plugin = "tax.vat.vies.validate"
    step = {
        "id": "vies",
        "plugin": plugin,
        "inputs": {"value": "vat"},
        "output": "vies_evidence",
        "params": {
            "snapshot": {
                "version": "example-live-1" if live_test else "example-fixture-1",
                "environment": environment.value,
                "entries": entries,
            }
        },
    }
    with TemporaryDirectory() as workdir:
        root = Path(workdir)
        input_file = root / "input.parquet"
        errors = root / "issues.ndjson"
        pl.DataFrame({"vat": [*test_ids, "DE500", None]}).write_parquet(input_file)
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
            trusted_distributions={"chooong.datamorph-specialized": "0.1.0"},
        )
        report = Pipeline(config, registry=registry).compile().run()
        print(pl.read_parquet(report.output_file)["vies_evidence"].to_list())
        print(errors.read_text(encoding="utf-8"), end="")


if __name__ == "__main__":
    main()
