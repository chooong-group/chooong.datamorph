"""Write byte-sized Parquet row groups from a streaming Polars plan."""

from __future__ import annotations

from collections.abc import Callable, Iterator
from io import BytesIO
from pathlib import Path
from typing import Final

import polars as pl

from chooong.datamorph.rust import _ParquetParts

ROW_GROUP_SIZE: Final = 8192
_ROW_GROUP_BYTES: Final = 16 * 1024 * 1024


def _sized_batches(batch: pl.DataFrame) -> Iterator[pl.DataFrame]:
    if batch.height > 1 and batch.estimated_size() > _ROW_GROUP_BYTES:
        middle = batch.height // 2
        yield from _sized_batches(batch.slice(0, middle))
        yield from _sized_batches(batch.slice(middle))
    else:
        yield batch


class _ParquetGroups:
    def __init__(self, path: Path) -> None:
        self.writer = _ParquetParts(path)
        self._pending: list[pl.DataFrame] = []
        self._rows = 0
        self._size = 0
        self._has_rows = False

    def _append(self, batch: pl.DataFrame) -> None:
        # Keep Polars' physical encodings and Arrow schema, including the 128-bit types.
        with BytesIO() as fragment:
            batch.write_parquet(fragment, row_group_size=max(batch.height, 1))
            self.writer.append(fragment.getvalue())

    def _flush(self) -> None:
        self._append(pl.concat(self._pending))
        self._pending.clear()
        self._rows = self._size = 0
        self._has_rows = True

    def write(self, batch: pl.DataFrame) -> None:
        if batch.is_empty():
            return
        for chunk in batch.iter_slices(ROW_GROUP_SIZE):
            for part in _sized_batches(chunk):
                part_size = int(part.estimated_size())
                if self._pending and (
                    self._rows + part.height > ROW_GROUP_SIZE
                    or self._size + part_size > _ROW_GROUP_BYTES
                ):
                    self._flush()
                self._pending.append(part)
                self._rows += part.height
                self._size += part_size
                if self._rows == ROW_GROUP_SIZE or self._size >= _ROW_GROUP_BYTES:
                    self._flush()

    def finish(
        self, frame: pl.LazyFrame, validate: Callable[[pl.DataFrame], pl.DataFrame] | None
    ) -> int:
        if self._pending:
            self._flush()
        if not self._has_rows:
            empty = pl.DataFrame(schema=frame.collect_schema())
            self._append(validate(empty) if validate is not None else empty)
        return self.writer.finish()


def _write_adaptive_parquet(
    frame: pl.LazyFrame,
    path: Path,
    *,
    validate: Callable[[pl.DataFrame], pl.DataFrame] | None = None,
) -> int:
    groups = _ParquetGroups(path)

    def write(batch: pl.DataFrame) -> None:
        groups.write(validate(batch) if validate is not None else batch)

    try:
        frame.sink_batches(write, engine="streaming", lazy=False)
        return groups.finish(frame, validate)
    finally:
        groups.writer.close()
