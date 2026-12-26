"""Check actual host resource controls and private run artifacts."""

from __future__ import annotations

import polars as pl

from chooong.datamorph.core.errors import ResourceLimitError
from chooong.datamorph.core.resources import ResourceBudget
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
