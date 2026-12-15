"""Check actual host resource controls and private run artifacts."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

import polars as pl

from chooong.datamorph.core.errors import ResourceLimitError
from chooong.datamorph.core.resources import ResourceBudget
from chooong.datamorph.rust import CgroupV2
from chooong.datamorph.rust import RunBudget as NativeRunBudget


def native_maximum(value: int | None) -> int | None:
    # Native counts fit in u128 even when the configuration supplies a larger integer.
    return min(value, (1 << 128) - 1) if value is not None else None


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
    native: NativeRunBudget
    tracks_scratch: bool

    @classmethod
    def start(cls, limits: ResourceBudget) -> RunBudget:
        verify_cgroup(limits)
        return cls(
            NativeRunBudget(
                native_maximum(limits.wall_seconds),
                native_maximum(limits.max_scratch_bytes),
                native_maximum(limits.max_output_bytes),
                native_maximum(limits.max_errors),
            ),
            limits.max_scratch_bytes is not None,
        )

    def deadline(self) -> None:
        self.native.deadline()

    def scratch(self, path: Path) -> None:
        self.deadline()
        if self.tracks_scratch:
            self.native.scratch([file for file in path.glob("*.parquet") if file.is_file()])

    def errors(self, count: int) -> None:
        self.native.errors(count)

    def outputs(self, *paths: Path) -> None:
        self.native.outputs(*paths)
