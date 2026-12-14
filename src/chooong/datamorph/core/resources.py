"""Admission checks and per-run budgets for streaming pipelines."""

from __future__ import annotations

from typing import Annotated

from pydantic import BaseModel, ConfigDict, Field

from chooong.datamorph.core.errors import ResourceLimitError
from chooong.datamorph.rust import MAX_CONFIG_BYTES as MAX_CONFIG_BYTES
from chooong.datamorph.rust import MAX_JSON_DEPTH as MAX_JSON_DEPTH
from chooong.datamorph.rust import MAX_JSON_NODES as MAX_JSON_NODES
from chooong.datamorph.rust import MAX_TEXT_BATCH_BYTES as MAX_TEXT_BATCH_BYTES
from chooong.datamorph.rust import MAX_TEXT_RECORD_BYTES as MAX_TEXT_RECORD_BYTES

type Positive = Annotated[int, Field(gt=0)]


class ResourceBudget(BaseModel):
    """Limits checked on the actual pipeline, including its private staging files."""

    model_config = ConfigDict(extra="forbid", strict=True, frozen=True, hide_input_in_errors=True)

    memory_bytes: Positive | None = None
    cpu_millicores: Positive | None = None
    max_tasks: Positive | None = None
    wall_seconds: Positive | None = None
    max_steps: Positive | None = None
    max_config_bytes: Positive | None = None
    max_parameter_items: Positive | None = None
    max_batch_rows: Positive | None = None
    max_batch_bytes: Positive | None = None
    max_record_bytes: Positive | None = None
    max_json_depth: Positive | None = None
    max_json_nodes: Positive | None = None
    max_scratch_bytes: Positive | None = None
    max_output_bytes: Positive | None = None
    max_errors: Annotated[int, Field(ge=0)] | None = None


def limit(label: str, observed: int, maximum: int | None) -> None:
    if maximum is not None and observed > maximum:
        raise ResourceLimitError(f"{label} exceeds the budget of {maximum}")
