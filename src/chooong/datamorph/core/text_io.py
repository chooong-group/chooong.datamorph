"""Strict, ordered text readers and writers for the streaming engine."""

from __future__ import annotations

import json
import re
from collections.abc import Buffer, Callable, Iterator
from dataclasses import dataclass
from io import BufferedIOBase, StringIO
from itertools import count
from pathlib import Path
from typing import BinaryIO, Final, NoReturn, cast

import polars as pl
import polars.selectors as cs
from polars.io.plugins import register_io_source

from chooong.datamorph.core.config import CsvSink, CsvSource, _TextSinkConfig, _TextSourceConfig
from chooong.datamorph.core.diagnostics import _DiagnosticPolicy
from chooong.datamorph.core.errors import (
    DataMorphError,
    ErrorOperation,
    OutputLimitError,
    ResourceLimitError,
    SchemaError,
    SourceErrorCode,
    SourceLimitError,
    SourceRecordError,
    _file_errors,
)
from chooong.datamorph.core.parquet import ROW_GROUP_SIZE
from chooong.datamorph.core.plugin_api import IssueRule
from chooong.datamorph.core.reject import _BoundIssue, _CompiledSource
from chooong.datamorph.core.schema import (
    _FIRST_SECOND,
    _LAST_SECOND,
    _TICKS_PER_SECOND,
    _UNIT_DIGITS,
    _Column,
    _Scalar,
    _valid_name,
)
from chooong.datamorph.core.spreadsheet import _escape_label, _escape_text

_QUOTED_CONTENT: Final = re.compile(r'(?:[^"]++|"")*+')
_CSV_READ_BYTES: Final = 64 * 1024
_MAX_TEXT_RECORD_BYTES: Final = 8 * 1024 * 1024
_MAX_TEXT_BATCH_BYTES: Final = 2 * _MAX_TEXT_RECORD_BYTES
_MAX_U32_ROWS: Final = 2**32 - 1


def _remaining_bytes(size: int, remaining: int) -> int:
    if size > remaining:
        raise ResourceLimitError(f"size exceeds the limit of {_MAX_TEXT_RECORD_BYTES} bytes")
    return remaining - size


def _csv_segments(file: BinaryIO) -> Iterator[bytes]:
    cr = b""
    while chunk := file.read(_CSV_READ_BYTES):
        chunk = cr + chunk
        # Keep CRLF together when its two bytes straddle adjacent buffers.
        cr = b"\r" if chunk.endswith(b"\r") else b""
        yield from (chunk[:-1] if cr else chunk).splitlines(keepends=True)
    if cr:
        yield cr


class _CsvInput:
    """Read physical lines with a byte budget shared by the logical record."""

    def __init__(self, file: BinaryIO) -> None:
        self._segments = _csv_segments(file)
        self._remaining = 0

    @property
    def record_bytes(self) -> int:
        return _MAX_TEXT_RECORD_BYTES - self._remaining

    def start_record(self) -> str:
        self._remaining = _MAX_TEXT_RECORD_BYTES
        return self.readline()

    def readline(self) -> str:
        first = next(self._segments, b"")
        self._remaining = _remaining_bytes(len(first), self._remaining)
        if not first or first.endswith((b"\r", b"\n")):
            return first.decode("utf-8")
        chunks = [first]
        for segment in self._segments:
            self._remaining = _remaining_bytes(len(segment), self._remaining)
            chunks.append(segment)
            if segment.endswith((b"\r", b"\n")):
                break
        return b"".join(chunks).decode("utf-8")


@dataclass(frozen=True, slots=True)
class _QuotedField:
    value: str
    line: str
    end: int


@dataclass(frozen=True, slots=True)
class _TextRecord:
    values: list[object]
    size: int


def _csv_quoted(line: str, offset: int, lines: _CsvInput) -> _QuotedField:
    content: StringIO | None = None
    while True:
        match = _QUOTED_CONTENT.match(line, offset)
        assert match is not None
        end = match.end()
        if end < len(line):
            tail = line[offset:end]
            if content is not None:
                content.write(tail)
                tail = content.getvalue()
            return _QuotedField(tail.replace('""', '"'), line, end + 1)
        if content is None:
            content = StringIO()
        content.write(line[offset:])
        line = lines.readline()
        if not line:
            raise ValueError("unterminated quoted field")
        offset = 0


def _csv_record(line: str, lines: _CsvInput, delimiter: str, bare: re.Pattern[str]) -> list[str]:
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


def _read_csv(path: Path, source: CsvSource) -> Iterator[_TextRecord]:
    bare = re.compile(rf'[^"\r\n{re.escape(source.delimiter)}]*')
    record = 0
    try:
        with path.open("rb") as file:
            lines = _CsvInput(file)
            header = lines.start_record()
            if not header:
                return
            names = [column.name for column in source.columns]
            if _csv_record(header, lines, source.delimiter, bare) != names:
                raise ValueError("header must match the declared column names and order")
            for record in count(1):
                line = lines.start_record()
                if not line:
                    return
                fields = _csv_record(line, lines, source.delimiter, bare)
                if len(fields) != len(names):
                    raise ValueError(f"expected {len(names)} fields, found {len(fields)}")
                yield _TextRecord(
                    [None if value == source.null_marker else value for value in fields],
                    lines.record_bytes,
                )
    except UnicodeDecodeError:
        raise SourceRecordError(
            SourceErrorCode.STRUCTURE_INVALID,
            f"CSV source {path}: invalid UTF-8",
            record - 1 if record else None,
        ) from None
    except ValueError as exc:
        location = f"record {record}" if record else "header"
        raise _structural_error(
            f"CSV {location}: {exc}", record - 1 if record else None, exc
        ) from None


def _structural_error(
    message: str, record_index: int | None, cause: Exception
) -> SourceRecordError:
    if isinstance(cause, (ResourceLimitError, RecursionError)):
        return SourceLimitError(SourceErrorCode.RESOURCE_LIMIT, message, record_index)
    return SourceRecordError(SourceErrorCode.STRUCTURE_INVALID, message, record_index)


def _json_object(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate key")
        result[key] = value
    return result


def _invalid_constant(value: str) -> NoReturn:
    raise ValueError(f"{value} is not valid JSON")


def _raw_field(value: object) -> str | None:
    if not isinstance(value, (str, int, float)):
        return None
    return str(value)


def _read_ndjson(path: Path, columns: tuple[_Column, ...]) -> Iterator[_TextRecord]:
    names = {column.name for column in columns}
    with path.open("rb") as file:
        for record in count(1):
            line = file.readline(_MAX_TEXT_RECORD_BYTES + 1)
            if not line:
                return
            try:
                _remaining_bytes(len(line), _MAX_TEXT_RECORD_BYTES)
                value: object = json.loads(
                    line.decode("utf-8"),
                    object_pairs_hook=_json_object,
                    parse_constant=_invalid_constant,
                )
                if not isinstance(value, dict):
                    raise ValueError("expected one JSON object per line")
                if value.keys() - names:
                    raise ValueError("unknown key")
                yield _TextRecord([value.get(column.name) for column in columns], len(line))
            except UnicodeDecodeError:
                raise SourceRecordError(
                    SourceErrorCode.STRUCTURE_INVALID,
                    f"NDJSON record {record}: invalid UTF-8",
                    record - 1,
                ) from None
            except (ValueError, RecursionError) as exc:
                raise _structural_error(f"NDJSON record {record}: {exc}", record - 1, exc) from None


@dataclass(frozen=True, slots=True)
class _TextReader:
    path: Path
    source: _TextSourceConfig
    columns: tuple[_Column, ...]
    issues: tuple[_BoundIssue, ...] = ()

    def scan(self, report_error: Callable[[DataMorphError], None] | None = None) -> pl.LazyFrame:
        schema = {column.name: column.dtype for column in self.columns}
        schema.update(self._issue_schema())
        if report_error is None:
            return register_io_source(self.batches, schema=schema, validate_schema=True)

        def guarded_batches(
            with_columns: list[str] | None,
            predicate: pl.Expr | None,
            n_rows: int | None,
            batch_size: int | None,
        ) -> Iterator[pl.DataFrame]:
            try:
                with _file_errors(ErrorOperation.READ_SOURCE, self.path):
                    yield from self.batches(with_columns, predicate, n_rows, batch_size)
            except DataMorphError as exc:
                report_error(exc)
                raise

        return register_io_source(guarded_batches, schema=schema, validate_schema=True)

    def _issue_schema(self) -> dict[str, type[pl.DataType]]:
        return {
            name: dtype
            for issue in self.issues
            for name, dtype in ((issue.alias, pl.Boolean), (issue.raw_alias, pl.String))
            if name is not None
        }

    def bind_rejections(self, names: Iterator[str], policy: _DiagnosticPolicy) -> _CompiledSource:
        issues: list[_BoundIssue] = []
        for column in self.columns:
            flag = next(names)
            value = policy.value(column.name)
            issues.append(
                _BoundIssue(
                    flag,
                    "source",
                    f"source.{self.source.format}",
                    IssueRule(
                        pl.col(flag),
                        SourceErrorCode.VALUE_INVALID,
                        f"value does not match the declared {column.dtype} type",
                        column.name,
                    ),
                    next(names) if value is not None else None,
                    value,
                )
            )
        return _CompiledSource(tuple(issues))

    def _parse_record(self, record: _TextRecord, index: int, *, csv: bool) -> list[_Scalar]:
        row: list[_Scalar] = []
        for column, value in zip(self.columns, record.values, strict=True):
            try:
                row.append(column.parse(value, csv=csv))
            except ValueError as exc:
                raise SourceRecordError(
                    SourceErrorCode.VALUE_INVALID,
                    f"{self.source.format.label} record {index}, column {column.name!r} "
                    f"({column.dtype}): {exc}",
                    index - 1,
                    column.name,
                ) from None
        return row

    def _parse_rejectable(self, record: _TextRecord, *, csv: bool) -> list[_Scalar]:
        row: list[_Scalar] = []
        flags: list[_Scalar] = []
        for column, value, issue in zip(self.columns, record.values, self.issues, strict=True):
            try:
                row.append(column.parse(value, csv=csv))
            except ValueError:
                row.append(None)
                invalid = True
            else:
                invalid = False
            flags.append(invalid)
            if issue.diagnostic_value is not None:
                flags.append(issue.diagnostic_value.text(_raw_field(value)) if invalid else None)
        row.extend(flags)
        return row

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
        storage.update(self._issue_schema())
        timestamps = [
            cs.by_name(column.name).cast(column.dtype)
            for column in self.columns
            if isinstance(column.dtype, pl.Datetime)
        ]
        rows: list[list[_Scalar]] = []
        batch_bytes = 0

        def frame() -> pl.DataFrame:
            nonlocal batch_bytes
            batch = pl.DataFrame(rows, schema=storage, orient="row").with_columns(timestamps)
            rows.clear()
            batch_bytes = 0
            if predicate is not None:
                batch = batch.filter(predicate)
            return batch if with_columns is None else batch.select(cs.by_name(*with_columns))

        for index, record in enumerate(records, start=1):
            if small_index and index > _MAX_U32_ROWS:
                raise SourceLimitError(
                    SourceErrorCode.RESOURCE_LIMIT,
                    "input exceeds the Polars index range; install the big-index extra",
                    index - 1,
                )
            if rows and batch_bytes + record.size > _MAX_TEXT_BATCH_BYTES:
                yield frame()
            row = (
                self._parse_rejectable(record, csv=is_csv)
                if self.issues
                else self._parse_record(record, index, csv=is_csv)
            )
            rows.append(row)
            batch_bytes += record.size
            if len(rows) == size:
                yield frame()
        if rows:
            yield frame()


def _text_reader(path: Path, source: _TextSourceConfig) -> _TextReader:
    return _TextReader(path, source, tuple(_Column.from_config(c) for c in source.columns))


def _check_text_schema(schema: pl.Schema, sink: _TextSinkConfig) -> None:
    for name, dtype in schema.items():
        _valid_name(name)
        if (
            dtype.is_integer()
            or dtype in (pl.String, pl.Boolean, pl.Null, pl.Decimal)
            or (isinstance(dtype, pl.Datetime) and dtype.time_zone is not None)
        ):
            continue
        raise SchemaError(f"{sink.format.label} output column {name!r}: unsupported type {dtype}")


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


def _csv_payload_bytes(field: str) -> int:
    return len(field.encode("utf-8")) + field.count('"')


def _csv_record_overhead(width: int) -> int:
    # Two quotes per field, separators between fields and the CRLF terminator.
    return 3 * width + 1


def _check_csv_output_size(size: int, record_index: int | None = None) -> None:
    if size > _MAX_TEXT_RECORD_BYTES:
        location = f"record {record_index + 1}" if record_index is not None else "header"
        raise OutputLimitError(
            f"CSV output {location}: serialized size {size} exceeds the limit of "
            f"{_MAX_TEXT_RECORD_BYTES} bytes",
            record_index,
        )


def _check_csv_record_sizes(values: pl.DataFrame, null_payload: int, rows_written: int) -> None:
    # quote_style="always" also applies to the null marker. Each quote in
    # the UTF-8 payload is doubled by the writer.
    column = pl.all()
    payload = column.str.len_bytes().cast(pl.UInt64) + column.str.count_matches(
        '"', literal=True
    ).cast(pl.UInt64)
    sizes = values.select(
        pl.sum_horizontal(payload.fill_null(null_payload)) + _csv_record_overhead(values.width)
    ).to_series()
    over_limit = sizes > _MAX_TEXT_RECORD_BYTES
    if over_limit.any():
        offset = over_limit.arg_max()
        assert offset is not None
        _check_csv_output_size(sizes[offset], rows_written + offset)


def _write_csv_header(file: BinaryIO, schema: pl.Schema, sink: CsvSink) -> int:
    names = [_escape_label(name) if sink.spreadsheet_safe else name for name in schema]
    if len(set(names)) != len(names):
        raise SchemaError("spreadsheet-safe CSV header contains duplicate names after escaping")
    header_bytes = sum(_csv_payload_bytes(name) for name in names) + _csv_record_overhead(
        len(names)
    )
    _check_csv_output_size(header_bytes)
    pl.DataFrame(schema=dict.fromkeys(names, pl.String)).write_csv(
        file, separator=sink.delimiter, line_terminator="\r\n", quote_style="always"
    )
    return _csv_payload_bytes(sink.null_marker)


class _NdjsonOutput(BufferedIOBase):
    """Check the encoder's actual UTF-8 bytes before forwarding them to staging."""

    def __init__(self, file: BinaryIO) -> None:
        self._file = file
        self._size = 0
        self._record = 1
        self._failure: OutputLimitError | None = None

    def writable(self) -> bool:
        return True

    def write(self, b: Buffer, /) -> int:
        data = bytes(b)
        start = 0
        while (end := data.find(b"\n", start)) != -1:
            self._add(end + 1 - start)
            self._record += 1
            self._size = 0
            start = end + 1
        self._add(len(data) - start)
        return self._file.write(data)

    def _add(self, size: int) -> None:
        self._size += size
        if self._size > _MAX_TEXT_RECORD_BYTES:
            self._failure = OutputLimitError(
                f"NDJSON output record {self._record}: serialized size exceeds the limit of "
                f"{_MAX_TEXT_RECORD_BYTES} bytes",
                self._record - 1,
            )
            raise self._failure

    def write_batch(self, values: pl.DataFrame) -> None:
        try:
            values.write_ndjson(cast(BinaryIO, self))
        except OSError as cause:
            if self._failure is not None and self._failure is not cause:
                raise self._failure from cause
            raise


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
        ndjson = None if isinstance(sink, CsvSink) else _NdjsonOutput(file)
        null_payload = _write_csv_header(file, schema, sink) if isinstance(sink, CsvSink) else 0
        escaping = (
            tuple(
                _escape_text(cs.by_name(name).as_expr()).alias(name)
                for name, dtype in schema.items()
                if dtype == pl.String
            )
            if isinstance(sink, CsvSink) and sink.spreadsheet_safe
            else ()
        )

        def write(batch: pl.DataFrame) -> None:
            nonlocal rows
            if validate is not None:
                batch = validate(batch)
            values = _encoded(batch, schema, csv=isinstance(sink, CsvSink))
            if isinstance(sink, CsvSink):
                if escaping:
                    values = values.with_columns(escaping)
                collisions = values.select((pl.all() == sink.null_marker).any()).row(0)
                for name, hit in zip(schema, collisions, strict=True):
                    if hit:
                        raise ValueError(
                            f"CSV output column {name!r} ({schema[name]}): "
                            "value collides with the configured null marker"
                        )
                _check_csv_record_sizes(values, null_payload, rows)
                values.write_csv(
                    file,
                    include_header=False,
                    separator=sink.delimiter,
                    null_value=sink.null_marker,
                    line_terminator="\r\n",
                    quote_style="always",
                )
            elif ndjson is not None:
                ndjson.write_batch(values)
            rows += batch.height

        # Consume streaming morsels without gathering them into fixed row-count batches.
        frame.sink_batches(write, engine="streaming", lazy=False)
    return rows
