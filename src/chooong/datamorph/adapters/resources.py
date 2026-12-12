"""Check actual host resource controls and private run artifacts."""

from __future__ import annotations

import platform
from dataclasses import dataclass
from pathlib import Path
from time import monotonic

import polars as pl

from chooong.datamorph.core.errors import ResourceLimitError
from chooong.datamorph.core.resources import ResourceBudget, limit


def require_bounded(label: str, bounds: list[int], limit: int | None) -> None:
    if limit is not None and (not bounds or min(bounds) > limit):
        raise ResourceLimitError(f"the dedicated Linux cgroup must enforce {label} <= {limit}")


def cgroup_ancestors() -> tuple[Path, ...]:
    if platform.system() != "Linux":
        raise ResourceLimitError("hard RAM, CPU and task budgets require Linux cgroup v2")
    membership = Path("/proc/self/cgroup").read_text(encoding="ascii").splitlines()
    current = Path(next(line[3:] for line in membership if line.startswith("0::")))
    if not current.is_absolute() or ".." in current.parts:
        raise ValueError("invalid cgroup path")
    root = Path("/sys/fs/cgroup")
    return tuple(root / group.relative_to("/") for group in (current, *current.parents))


def cgroup_limits(groups: tuple[Path, ...], file: str) -> list[int]:
    limits = []
    for group in groups:
        path = group / file
        if not path.is_file():
            continue
        value, _, period = path.read_text(encoding="ascii").strip().partition(" ")
        if value != "max":
            number = int(value)
            if period:
                interval = int(period)
                number = (number * 1000 + interval - 1) // interval
            limits.append(number)
    return limits


def verify_cgroup(budget: ResourceBudget) -> None:
    requirements = (
        ("memory.max", budget.memory_bytes),
        ("cpu.max", budget.cpu_millicores),
        ("pids.max", budget.max_tasks),
    )
    if all(maximum is None for _, maximum in requirements):
        return
    try:
        groups = cgroup_ancestors()
        for file, maximum in requirements:
            if maximum is not None:
                require_bounded(file, cgroup_limits(groups, file), maximum)
    except ResourceLimitError:
        raise
    except (OSError, ValueError, StopIteration, ZeroDivisionError) as cause:
        raise ResourceLimitError("could not verify Linux cgroup v2 limits") from cause
    if budget.max_tasks is not None and pl.thread_pool_size() >= budget.max_tasks:
        raise ResourceLimitError("POLARS_MAX_THREADS must leave room for the main task")


@dataclass(frozen=True, slots=True)
class RunBudget:
    limits: ResourceBudget
    started: float

    @classmethod
    def start(cls, limits: ResourceBudget) -> RunBudget:
        verify_cgroup(limits)
        return cls(limits, monotonic())

    def deadline(self) -> None:
        cap = self.limits.wall_seconds
        if cap is not None and monotonic() - self.started >= cap:
            raise ResourceLimitError(f"pipeline exceeded its {cap}-second deadline")

    def scratch(self, path: Path) -> None:
        self.deadline()
        if self.limits.max_scratch_bytes is not None:
            size = sum(file.stat().st_size for file in path.glob("*.parquet") if file.is_file())
            limit("checkpoint and fragment bytes", size, self.limits.max_scratch_bytes)

    def errors(self, count: int) -> None:
        limit("diagnostic event count", count, self.limits.max_errors)

    def outputs(self, *paths: Path) -> None:
        self.deadline()
        if self.limits.max_output_bytes is not None:
            size = sum(path.stat().st_size for path in paths)
            limit("serialized output bytes", size, self.limits.max_output_bytes)
