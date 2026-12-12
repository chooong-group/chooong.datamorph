"""Host-approved isolated plugins using JSON batch protocol version 1."""

import json
from collections.abc import Callable
from dataclasses import dataclass
from typing import Annotated, Final, Literal

import polars as pl
from polars.exceptions import PolarsError
from pydantic import BaseModel, ConfigDict, Field, JsonValue

from chooong.datamorph.adapters.linux_sandbox import IsolationLimits, LinuxSandbox
from chooong.datamorph.adapters.text_io import encoded, invalid_constant, json_object
from chooong.datamorph.core.errors import ResourceLimitError
from chooong.datamorph.core.plugin_api import (
    BatchInput,
    BatchIssue,
    BatchResult,
    PluginExecutionError,
    PluginManifest,
    PythonBatchPlugin,
)
from chooong.datamorph.core.schema import decode, storage

BATCH_IPC_VERSION: Final = 1

__all__ = ["BATCH_IPC_VERSION", "IsolationLimits", "LinuxSandbox", "isolated_plugin"]


class RequestHeader(BaseModel):
    version: Literal[1] = BATCH_IPC_VERSION
    plugin: str
    params: dict[str, JsonValue]
    rows: int


class Response(BaseModel):
    model_config = ConfigDict(strict=True, extra="forbid")

    version: Annotated[int, Field(ge=BATCH_IPC_VERSION, le=BATCH_IPC_VERSION)]
    row_ids: list[int]
    values: list[JsonValue]
    masks: list[list[bool]]


@dataclass(frozen=True, slots=True)
class IsolatedCallback[Model: BaseModel]:
    execute: Callable[[bytes], bytes]
    plugin: str
    dtype: pl.DataType
    mask_count: int
    message_bytes: int

    def __call__(self, batch: BatchInput, params: Model) -> BatchResult:
        rows = batch.frame.height
        if batch.frame.estimated_size() > self.message_bytes:
            raise ResourceLimitError("sandbox batch exceeds the message limit")
        header = RequestHeader(plugin=self.plugin, params=params.model_dump(mode="json"), rows=rows)
        records = encoded(batch.frame, batch.frame.schema, csv=False).write_ndjson()
        request = (header.model_dump_json() + "\n" + records).encode()
        if len(request) > self.message_bytes:
            raise ResourceLimitError("sandbox request exceeds the message limit")
        payload = self.execute(request)
        if not isinstance(payload, bytes) or len(payload) > self.message_bytes:
            raise ResourceLimitError("sandbox response exceeds the message limit")
        return self.result(payload, rows)

    def result(self, payload: bytes, rows: int) -> BatchResult:
        try:
            obj: object = json.loads(
                payload.decode("utf-8"),
                object_pairs_hook=json_object,
                parse_constant=invalid_constant,
            )
            result = Response.model_validate(obj)
            if (
                len(result.row_ids) != rows
                or len(result.values) != rows
                or len(result.masks) != self.mask_count
                or any(row_id != index for index, row_id in enumerate(result.row_ids))
                or any(len(mask) != rows for mask in result.masks)
            ):
                raise ValueError("invalid batch shape or row IDs")
            values = [
                decode(value, self.dtype, csv=False, missing_error=True, unknown_error=True)
                for value in result.values
            ]
            return BatchResult(
                pl.Series(result.row_ids, dtype=pl.UInt64),
                pl.Series(values, dtype=storage(self.dtype)).cast(self.dtype),
                tuple(pl.Series(mask, dtype=pl.Boolean) for mask in result.masks),
            )
        except (ValueError, RecursionError, ArithmeticError, PolarsError):
            raise PluginExecutionError("isolated plugin returned an invalid batch") from None


def isolated_plugin[Model: BaseModel](
    manifest: PluginManifest[Model],
    output_dtype: pl.DataType,
    *,
    execute: Callable[[bytes], bytes],
    message_bytes: int = 8 * 1024 * 1024,
    issues: tuple[BatchIssue, ...] = (),
) -> PythonBatchPlugin[Model]:
    """Bind the host-declared contract to a host-provided sandbox transport."""
    if message_bytes <= 0:
        raise ValueError("message_bytes must be positive")
    callback = IsolatedCallback[Model](
        execute, manifest.name, output_dtype, len(issues), message_bytes
    )
    return PythonBatchPlugin(manifest, output_dtype, callback, issues)
