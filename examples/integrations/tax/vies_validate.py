"""Replay VIES evidence, optionally obtained from the official test service."""

# ruff: noqa: T201

from argparse import ArgumentParser
from datetime import UTC, date, datetime
from pathlib import Path
from tempfile import TemporaryDirectory
from time import sleep

import polars as pl

from chooong.datamorph import Pipeline, PipelineConfig
from chooong.datamorph_specialized.vies import (
    ViesCheck,
    ViesClient,
    ViesEnvironment,
    ViesPolicy,
    ViesSnapshot,
    ViesSnapshotSource,
    ViesStatus,
)


def main() -> None:
    parser = ArgumentParser(description=__doc__)
    parser.add_argument(
        "--live-test", action="store_true", help="Send synthetic IDs to the EU test service"
    )
    live_test = parser.parse_args().live_test is True
    environment = ViesEnvironment.TEST
    test_ids = ("DE100", "DE200", "DE301")
    checked = date(2026, 12, 11)
    if live_test:
        policy = ViesPolicy(max_attempts=1)
        client = ViesClient(environment=environment, policy=policy)
        checks = []
        for index, value in enumerate(test_ids):
            if index:
                sleep(policy.min_interval)
            check = client.check_vat(value)
            checks.append(check)
            print(check)
    else:
        checks = [
            ViesCheck("DE100", environment, ViesStatus.VALID, checked),
            ViesCheck("DE200", environment, ViesStatus.INVALID, checked),
            ViesCheck("DE301", environment, ViesStatus.UNAVAILABLE, None),
        ]
    snapshot = ViesSnapshot.from_checks(
        checks,
        environment=environment,
        version="example-live-1" if live_test else "example-fixture-1",
        captured_on=datetime.now(UTC).date() if live_test else checked,
        source=(
            ViesSnapshotSource.EUROPEAN_COMMISSION_VIES
            if live_test
            else ViesSnapshotSource.SYNTHETIC
        ),
    )

    plugin = "tax.vat.vies.validate"
    step = {
        "id": "vies",
        "plugin": plugin,
        "inputs": {"value": "vat"},
        "output": "vies_evidence",
        "params": {"snapshot": snapshot.model_dump(mode="json")},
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
        report = Pipeline(config).compile().run()
        print(pl.read_parquet(report.output_file)["vies_evidence"].to_list())
        print(errors.read_text(encoding="utf-8"), end="")


if __name__ == "__main__":
    main()
