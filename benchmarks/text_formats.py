"""Generate and independently verify streaming CSV and NDJSON benchmark files."""

# ruff: noqa: T201
from __future__ import annotations

import argparse
import csv
import hashlib
import json
from collections.abc import Iterator
from enum import StrEnum
from pathlib import Path
from typing import Final

from measurements import Measurement, digest
from parquet_engine import positive, sample_staging

from chooong.datamorph import ExecutionReport, Pipeline, PipelineConfig

PAYLOAD_PATTERNS: Final = 8192
PAYLOAD_WIDTH: Final = 256
NAMES: Final = ("id", "value", "payload")


class Format(StrEnum):
    CSV = "csv"
    NDJSON = "ndjson"


def iter_payloads() -> tuple[str, ...]:
    return tuple(
        hashlib.shake_256(str(i).encode("ascii")).hexdigest(PAYLOAD_WIDTH // 2)
        for i in range(PAYLOAD_PATTERNS)
    )


def invalid_coefficient(index: int, reject_every: int) -> bool:
    return reject_every > 0 and (index + 1) % reject_every == 0


def generate(format: Format, path: Path, rows: int, reject_every: int) -> None:
    payloads = iter_payloads()
    with path.open("x", encoding="utf-8", newline="") as file:
        writer = csv.writer(file) if format is Format.CSV else None
        if writer is not None:
            writer.writerow(NAMES)
        for index in range(rows):
            value = "12x" if invalid_coefficient(index, reject_every) else str(index + 1)
            payload = payloads[index % len(payloads)]
            if writer is not None:
                writer.writerow((index, value, payload))
            else:
                file.write(json.dumps({"id": index, "value": value, "payload": payload}) + "\n")


def records(format: Format, path: Path) -> Iterator[dict[str, object]]:
    with path.open(encoding="utf-8", newline="") as file:
        if format is Format.CSV:
            reader = csv.reader(file, strict=True)
            if next(reader, None) != list(NAMES):
                raise ValueError("unexpected CSV result header")
            for row in reader:
                yield dict(zip(NAMES, row, strict=True))
        else:
            for line in file:
                record: dict[str, object] = json.loads(line)
                yield record


def verify(format: Format, output: Path, errors: Path | None, rows: int, reject_every: int) -> None:
    payloads = iter_payloads()
    expected = (index for index in range(rows) if not invalid_coefficient(index, reject_every))
    for index, record in zip(expected, records(format, output), strict=True):
        expected_id = str(index) if format is Format.CSV else index
        expected_value = str(index + 1) if format is Format.CSV else index + 1
        if tuple(record) != NAMES or record != {
            "id": expected_id,
            "value": expected_value,
            "payload": payloads[index % len(payloads)],
        }:
            raise ValueError(f"unexpected result at input record {index}")
    if errors is not None:
        indices = range(reject_every - 1, rows, reject_every) if reject_every else range(0)
        for index, event in zip(indices, records(Format.NDJSON, errors), strict=True):
            if (
                type(event["record_index"]) is not int
                or event["record_index"] != index
                or event["code"] != "CAST_INVALID"
                or event["step_id"] != "cast"
                or event["plugin"] != "core.cast"
            ):
                raise ValueError(f"unexpected cast diagnostic at input record {index}")


def measure(
    format: Format, source: Path, output: Path, rows: int, reject_every: int, *, reject_row: bool
) -> None:
    errors = output.with_name(output.name + ".errors.ndjson") if reject_row else None
    handling: dict[str, object] = {}
    if errors is not None:
        handling = {"action": "reject_row", "sink": {"format": "ndjson", "path": errors}}
    raw = {
        "schema_version": 1,
        "source": {
            "format": format,
            "path": source,
            "schema": [
                {"name": name, "dtype": dtype}
                for name, dtype in zip(NAMES, ("UInt64", "String", "String"), strict=True)
            ],
        },
        "steps": [
            {
                "id": "cast",
                "plugin": "core.cast",
                "inputs": {"value": "value"},
                "output": "value",
                "params": {"dtype": "Int64"},
            }
        ],
        "sink": {"format": format, "path": output},
        "error_handling": handling,
    }
    input_size = source.stat().st_size
    with sample_staging(output, errors, enabled=True) as staged:
        measurement = Measurement.start()
        report = Pipeline(PipelineConfig.model_validate(raw)).compile().run()
        metrics = measurement.finish(report.input_rows)
    rejected = rows // reject_every if reject_every else 0
    expected = ExecutionReport(
        rows,
        rows - rejected,
        rejected,
        rejected,
        {"CAST_INVALID": rejected} if rejected else {},
        output.resolve(),
        errors.resolve() if errors is not None else None,
    )
    if report != expected:
        raise ValueError(f"unexpected execution report: {report}")
    output_bytes = output.stat().st_size
    error_bytes = errors.stat().st_size if errors is not None else 0
    staging = staged()
    verify(format, output, errors, rows, reject_every)
    print(
        json.dumps(
            {
                "format": format,
                **metrics,
                "input_rows": rows,
                "output_rows": report.output_rows,
                "rejected_rows": rejected,
                "rejected_fraction": rejected / rows,
                "reject_every": reject_every,
                "action": "reject_row" if reject_row else "abort",
                "input_bytes": input_size,
                "output_bytes": output_bytes,
                "error_bytes": error_bytes,
                "input_sha256": digest(source),
                "output_sha256": digest(output),
                "error_sha256": digest(errors) if errors is not None else None,
                "staging_peak_bytes_sampled": max(staging.total_bytes, output_bytes + error_bytes),
                "extra_staging_peak_bytes_sampled": staging.extra_bytes,
                "exit_status": 0,
            }
        )
    )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    for command in ("generate", "measure"):
        sub = commands.add_parser(command)
        sub.add_argument("format", type=Format, choices=tuple(Format))
        sub.add_argument("source", type=Path)
        if command == "measure":
            sub.add_argument("output", type=Path)
            sub.add_argument(
                "--reject-row", action="store_true", help="use reject mode on clean data"
            )
        sub.add_argument("--rows", type=positive, required=True)
        sub.add_argument("--reject-every", type=positive, default=0)
    args = parser.parse_args()
    if args.command == "generate":
        generate(args.format, args.source, args.rows, args.reject_every)
    else:
        measure(
            args.format,
            args.source,
            args.output,
            args.rows,
            args.reject_every,
            reject_row=args.reject_row or bool(args.reject_every),
        )


if __name__ == "__main__":
    main()
