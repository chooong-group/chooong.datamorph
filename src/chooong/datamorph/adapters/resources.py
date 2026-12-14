"""Check actual host resource controls and private run artifacts."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from time import monotonic

import polars as pl

from chooong.datamorph.core.errors import ResourceLimitError
from chooong.datamorph.core.resources import ResourceBudget, limit
from chooong.datamorph.rust import CgroupV2


def verify_cgroup(budget: ResourceBudget) -> None:
    if budget.memory_bytes is None and budget.cpu_millicores is None and budget.max_tasks is None:
        return
    try:
        group = CgroupV2()
        requirements = (
            (group.memory_bytes, budget.memory_bytes),
            (group.cpu_millicores, budget.cpu_millicores),
            (group.max_tasks, budget.max_tasks),
        )
        for read_limit, maximum in requirements:
            if maximum is not None:
                label, effective = read_limit()
                if effective is None or effective > maximum:
                    raise ResourceLimitError(
                        f"the dedicated Linux cgroup must enforce {label} <= {maximum}"
                    )
    except NotImplementedError as cause:
        raise ResourceLimitError(str(cause)) from None
    except ResourceLimitError:
        raise
    except (OSError, ValueError) as cause:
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
