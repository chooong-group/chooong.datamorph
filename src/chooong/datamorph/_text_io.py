"""Strict, ordered text readers and writers for the streaming engine."""

from __future__ import annotations

import json
import re
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import Final, NoReturn

import polars as pl
import polars.selectors as cs
from polars.io.plugins import register_io_source

from chooong.datamorph._config import CsvSink, CsvSource, _TextSinkConfig, _TextSourceConfig
from chooong.datamorph._reject import ROW_GROUP_SIZE
from chooong.datamorph._schema import (
    _FIRST_SECOND,
    _LAST_SECOND,
    _TICKS_PER_SECOND,
    _UNIT_DIGITS,
    _Column,
    _Scalar,
    _valid_name,
)

_QUOTED_CONTENT: Final = re.compile(r'(?:[^"]++|"")*+')
_MAX_U32_ROWS: Final = 2**32 - 1


@dataclass(frozen=True, slots=True)
class _QuotedField:
    value: str
    line: str
    end: int


def _csv_quoted(line: str, offset: int, lines: Iterator[str]) -> _QuotedField:
    parts: list[str] = []
    while True:
        match = _QUOTED_CONTENT.match(line, offset)
        assert match is not None
        end = match.end()
        if end < len(line):
            parts.append(line[offset:end])
            return _QuotedField("".join(parts).replace('""', '"'), line, end + 1)
        parts.append(line[offset:])
        line = next(lines, "")
        if not line:
            raise ValueError("unterminated quoted field")
        offset = 0


def _csv_record(
    line: str, lines: Iterator[str], delimiter: str, bare: re.Pattern[str]
) -> list[str]:
    if '"' not in line:
        return line.removesuffix("\n").removesuffix("\r").split(delimiter)
    fields: list[str] = []
    offset = 0
    while True:
        if line.startswith('"', offset):
            field = _csv_quoted(line, offset + 1, lines)
            fields.append(field.value)
            line, end = field.line, field.end
        else:
            match = bare.match(line, offset)
            assert match is not None
            fields.append(match[0])
            end = match.end()
        boundary = line[end : end + 1]
        if boundary in ("", "\r", "\n"):
            return fields
        if boundary != delimiter:
            raise ValueError("unexpected quote or text next to a quoted field")
        offset = end + 1


def _read_csv(path: Path, source: CsvSource) -> Iterator[list[object]]:
    bare = re.compile(rf'[^"\r\n{re.escape(source.delimiter)}]*')
    record = 0
    try:
        with path.open(encoding="utf-8", newline="") as file:
            header = next(file, None)
            if header is None:
                return
            names = [column.name for column in source.columns]
            if _csv_record(header, file, source.delimiter, bare) != names:
                raise ValueError("header must match the declared column names and order")
            for record, line in enumerate(file, start=1):
                fields = _csv_record(line, file, source.delimiter, bare)
                if len(fields) != len(names):
                    raise ValueError(f"expected {len(names)} fields, found {len(fields)}")
                yield [None if value == source.null_marker else value for value in fields]
    except UnicodeDecodeError:
        raise ValueError(f"CSV source {path}: invalid UTF-8") from None
    except ValueError as exc:
        location = f"record {record}" if record else "header"
        raise ValueError(f"CSV {location}: {exc}") from None


def _json_object(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in result:
            raise ValueError(f"duplicate key {key!r}")
        result[key] = value
    return result


def _invalid_constant(value: str) -> NoReturn:
    raise ValueError(f"{value} is not valid JSON")


def _read_ndjson(path: Path, columns: tuple[_Column, ...]) -> Iterator[list[object]]:
    names = {column.name for column in columns}
    with path.open("rb") as file:
        for record, line in enumerate(file, start=1):
            try:
                value: object = json.loads(
                    line.decode("utf-8"),
                    object_pairs_hook=_json_object,
                    parse_constant=_invalid_constant,
                )
                if not isinstance(value, dict):
                    raise ValueError("expected one JSON object per line")
                if unknown := value.keys() - names:
                    raise ValueError(f"unknown key {min(unknown)!r}")
                yield [value.get(column.name) for column in columns]
            except UnicodeDecodeError:
                raise ValueError(f"NDJSON record {record}: invalid UTF-8") from None
            except (ValueError, RecursionError) as exc:
                raise ValueError(f"NDJSON record {record}: {exc}") from None


@dataclass(frozen=True, slots=True)
class _TextReader:
    path: Path
    source: _TextSourceConfig
    columns: tuple[_Column, ...]

    def scan(self) -> pl.LazyFrame:
        schema = {column.name: column.dtype for column in self.columns}
        return register_io_source(self.batches, schema=schema, validate_schema=True)

    def batches(
        self,
        with_columns: list[str] | None,
        predicate: pl.Expr | None,
        n_rows: int | None,
        batch_size: int | None,
    ) -> Iterator[pl.DataFrame]:
        # Even with projection or predicate pushdown, validate every field first.
        if n_rows is not None:
            raise RuntimeError("a DataMorph source scan must read all records")
        source = self.source
        is_csv = isinstance(source, CsvSource)
        records = (
            _read_csv(self.path, source)
            if isinstance(source, CsvSource)
            else _read_ndjson(self.path, self.columns)
        )
        small_index = pl.get_index_type() == pl.UInt32
        size = min(batch_size or ROW_GROUP_SIZE, ROW_GROUP_SIZE)
        storage = {column.name: column.storage_dtype for column in self.columns}
        timestamps = [
            cs.by_name(column.name).cast(column.dtype)
            for column in self.columns
            if isinstance(column.dtype, pl.Datetime)
        ]
        rows: list[list[_Scalar]] = []

        def frame() -> pl.DataFrame:
            batch = pl.DataFrame(rows, schema=storage, orient="row").with_columns(timestamps)
            if predicate is not None:
                batch = batch.filter(predicate)
            return batch if with_columns is None else batch.select(cs.by_name(*with_columns))

        for index, record in enumerate(records, start=1):
            if small_index and index > _MAX_U32_ROWS:
                raise ValueError(
                    "input exceeds the Polars index range; install the big-index extra"
                )
            row: list[_Scalar] = []
            for column, value in zip(self.columns, record, strict=True):
                try:
                    row.append(column.parse(value, csv=is_csv))
                except ValueError as exc:
                    raise ValueError(
                        f"{self.source.format.label} record {index}, column {column.name!r} "
                        f"({column.dtype}): {exc}"
                    ) from None
            rows.append(row)
            if len(rows) == size:
                yield frame()
                rows.clear()
        if rows:
            yield frame()


def _scan_text(path: Path, source: _TextSourceConfig) -> pl.LazyFrame:
    return _TextReader(path, source, tuple(_Column.from_config(c) for c in source.columns)).scan()


def _check_text_schema(schema: pl.Schema, sink: _TextSinkConfig) -> None:
    for name, dtype in schema.items():
        _valid_name(name)
        if (
            dtype.is_integer()
            or dtype in (pl.String, pl.Boolean, pl.Null, pl.Decimal)
            or (isinstance(dtype, pl.Datetime) and dtype.time_zone is not None)
        ):
            continue
        raise ValueError(f"{sink.format.label} output column {name!r}: unsupported type {dtype}")


def _check_timestamp_range(batch: pl.DataFrame, schema: pl.Schema) -> None:
    for name, dtype in schema.items():
        if isinstance(dtype, pl.Datetime) and dtype.time_unit != "ns":
            ticks_per_second = _TICKS_PER_SECOND[dtype.time_unit]
            column = cs.by_name(name).cast(pl.Int64)
            if batch.select(
                (
                    ~column.is_between(
                        _FIRST_SECOND * ticks_per_second, (_LAST_SECOND + 1) * ticks_per_second - 1
                    )
                ).any()
            ).item():
                raise ValueError(
                    f"output column {name!r} ({dtype}): timestamp is outside UTC years 0001–9999"
                )


def _encoded(batch: pl.DataFrame, schema: pl.Schema, *, csv: bool) -> pl.DataFrame:
    _check_timestamp_range(batch, schema)
    expressions: list[pl.Expr] = []
    for name, dtype in schema.items():
        column = cs.by_name(name).as_expr()
        if isinstance(dtype, pl.Datetime):
            fraction = _UNIT_DIGITS[dtype.time_unit]
            column = column.dt.convert_time_zone("UTC").dt.to_string(
                f"%Y-%m-%dT%H:%M:%S%.{fraction}fZ"
            )
        elif csv or isinstance(dtype, pl.Decimal):
            column = column.cast(pl.String)
        expressions.append(column)
    return batch.select(expressions)


def _write_text(
    frame: pl.LazyFrame,
    path: Path,
    schema: pl.Schema,
    sink: _TextSinkConfig,
    *,
    validate: Callable[[pl.DataFrame], pl.DataFrame] | None = None,
) -> int:
    rows = 0
    with path.open("wb") as file:
        if isinstance(sink, CsvSink):
            pl.DataFrame(schema=dict.fromkeys(schema, pl.String)).write_csv(
                file, separator=sink.delimiter, line_terminator="\r\n", quote_style="always"
            )

        def write(batch: pl.DataFrame) -> None:
            nonlocal rows
            if validate is not None:
                batch = validate(batch)
            values = _encoded(batch, schema, csv=isinstance(sink, CsvSink))
            if isinstance(sink, CsvSink):
                collisions = values.select((pl.all() == sink.null_marker).any()).row(0)
                for name, hit in zip(schema, collisions, strict=True):
                    if hit:
                        raise ValueError(
                            f"CSV output column {name!r} ({schema[name]}): "
                            "value collides with the configured null marker"
                        )
                values.write_csv(
                    file,
                    include_header=False,
                    separator=sink.delimiter,
                    null_value=sink.null_marker,
                    line_terminator="\r\n",
                    quote_style="always",
                )
            else:
                values.write_ndjson(file)
            rows += batch.height

        frame.sink_batches(write, chunk_size=ROW_GROUP_SIZE, engine="streaming", lazy=False)
    return rows
