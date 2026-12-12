"""Summarize paired text benchmark runs and flag stable regressions."""

from __future__ import annotations

import argparse
import json
import sys
from dataclasses import asdict, dataclass
from pathlib import Path
from statistics import median, pstdev, quantiles
from typing import Annotated, Final, Literal

from pydantic import BaseModel, ConfigDict, Field

MIN_REPEATS: Final = 10
TIME_LIMIT: Final = 0.05
RSS_LIMIT: Final = 0.10

type Positive = Annotated[float, Field(gt=0, allow_inf_nan=False)]
type Digest = Annotated[str, Field(pattern=r"^[a-f0-9]{64}$")]


class Workload(BaseModel):
    model_config = ConfigDict(strict=True, frozen=True)

    format: Literal["csv", "ndjson"]
    action: Literal["abort", "reject_row"] | None = None
    input_rows: int
    reject_every: int
    output_rows: int
    rejected_rows: int
    input_sha256: Digest
    output_sha256: Digest
    error_sha256: Digest | None
    python: str
    pydantic: str | None = None
    polars: str
    platform: str
    cpu_model: str | None
    index: str
    threads: int
    cpu_max: str | None
    memory_max: str | None
    swap_max: str | None


class Sample(Workload):
    revision: Annotated[str, Field(min_length=1)]
    seconds: Positive
    process_peak_bytes: Annotated[int, Field(gt=0)]
    device_read_bytes: Annotated[int, Field(ge=0)] | None = None
    device_written_bytes: Annotated[int, Field(ge=0)] | None = None
    extra_staging_peak_bytes_sampled: Annotated[int, Field(ge=0)]
    exit_status: Literal[0]
    oom_kills: Literal[0] | None


@dataclass(frozen=True, slots=True)
class Distribution:
    median: float
    stddev: float
    p10: float
    p90: float

    @classmethod
    def of(cls, values: list[float]) -> Distribution:
        deciles = quantiles(values, n=10, method="inclusive")
        return cls(median(values), pstdev(values), deciles[0], deciles[-1])


@dataclass(frozen=True, slots=True)
class Comparison:
    baseline: Distribution
    candidate: Distribution
    median_change: float
    stable_regression: bool

    @classmethod
    def of(cls, baseline: list[float], candidate: list[float], tolerance: float) -> Comparison:
        before, after = Distribution.of(baseline), Distribution.of(candidate)
        return cls(
            before,
            after,
            after.median / before.median - 1,
            after.p10 > before.p90 * (1 + tolerance),
        )


def load(path: Path) -> list[Sample]:
    with path.open(encoding="utf-8") as file:
        samples = [Sample.model_validate_json(line) for line in file]
    if len(samples) <= MIN_REPEATS:
        raise ValueError(f"{path} requires a warm-up and at least {MIN_REPEATS} measured runs")
    if len({sample.revision for sample in samples}) != 1:
        raise ValueError(f"{path} contains multiple revisions")
    return samples


def compare(baseline: list[Sample], candidate: list[Sample]) -> tuple[Comparison, Comparison]:
    identity = set(Workload.model_fields)
    workload = baseline[0].model_dump(include=identity)
    if len(baseline) != len(candidate) or any(
        sample.model_dump(include=identity) != workload for sample in (*baseline, *candidate)
    ):
        raise ValueError("the two runs must use identical inputs, results, runtimes and limits")
    before, after = baseline[1:], candidate[1:]
    timing = Comparison.of(
        [sample.seconds for sample in before], [sample.seconds for sample in after], TIME_LIMIT
    )
    memory = Comparison.of(
        [float(sample.process_peak_bytes) for sample in before],
        [float(sample.process_peak_bytes) for sample in after],
        RSS_LIMIT,
    )
    return timing, memory


def median_or_none(values: list[int | None]) -> float | None:
    if any(value is None for value in values):
        return None
    return median(value for value in values if value is not None)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("baseline", type=Path)
    parser.add_argument("candidate", type=Path)
    parser.add_argument("--check", action="store_true", help="fail on a stable regression")
    args = parser.parse_args()
    try:
        baseline = load(args.baseline)
        candidate = load(args.candidate)
        timing, memory = compare(baseline, candidate)
    except (OSError, ValueError) as error:
        parser.error(str(error))
    sys.stdout.write(
        json.dumps(
            {
                "baseline_revision": baseline[0].revision,
                "candidate_revision": candidate[0].revision,
                "repeats": len(baseline) - 1,
                "seconds": asdict(timing),
                "baseline_rows_s": baseline[0].input_rows / timing.baseline.median,
                "candidate_rows_s": candidate[0].input_rows / timing.candidate.median,
                "process_peak_bytes": asdict(memory),
                "baseline_median_device_read_bytes": median_or_none(
                    [sample.device_read_bytes for sample in baseline[1:]]
                ),
                "candidate_median_device_read_bytes": median_or_none(
                    [sample.device_read_bytes for sample in candidate[1:]]
                ),
                "baseline_median_device_written_bytes": median_or_none(
                    [sample.device_written_bytes for sample in baseline[1:]]
                ),
                "candidate_median_device_written_bytes": median_or_none(
                    [sample.device_written_bytes for sample in candidate[1:]]
                ),
                "baseline_median_scratch_bytes": median(
                    sample.extra_staging_peak_bytes_sampled for sample in baseline[1:]
                ),
                "candidate_median_scratch_bytes": median(
                    sample.extra_staging_peak_bytes_sampled for sample in candidate[1:]
                ),
            },
            indent=2,
        )
        + "\n"
    )
    if args.check and (timing.stable_regression or memory.stable_regression):
        sys.exit(1)


if __name__ == "__main__":
    main()
