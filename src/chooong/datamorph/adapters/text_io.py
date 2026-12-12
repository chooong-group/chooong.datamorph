"""Strict, ordered text readers and writers for the streaming engine."""

from __future__ import annotations

import codecs
import json
import re
from collections.abc import Buffer, Callable, Iterator
from dataclasses import dataclass
from decimal import Decimal
from io import BufferedIOBase, StringIO
from itertools import count
from pathlib import Path
from typing import BinaryIO, Final, NoReturn, cast

import polars as pl
import polars.selectors as cs
from polars.datatypes import DataTypeClass
from polars.io.plugins import register_io_source

from chooong.datamorph.adapters.parquet import ROW_GROUP_SIZE
from chooong.datamorph.core.config import (
    CsvEncoding,
    CsvNested,
    CsvSink,
    CsvSource,
    MissingFields,
    NdjsonSource,
    TextSinkConfig,
    TextSourceConfig,
    UnknownFields,
)
from chooong.datamorph.core.diagnostics import DiagnosticPolicy
from chooong.datamorph.core.errors import (
    DataMorphError,
    ErrorOperation,
    OutputLimitError,
    ResourceLimitError,
    SchemaError,
    SourceErrorCode,
    SourceLimitError,
    SourceRecordError,
    file_errors,
)
from chooong.datamorph.core.plugin_api import IssueRule
from chooong.datamorph.core.reject import BoundIssue, CompiledSource
from chooong.datamorph.core.resources import (
    MAX_JSON_DEPTH,
    MAX_JSON_NODES,
    MAX_TEXT_BATCH_BYTES,
    MAX_TEXT_RECORD_BYTES,
    ResourceBudget,
)
from chooong.datamorph.core.schema import (
    FIRST_SECOND,
    LAST_SECOND,
    TICKS_PER_SECOND,
    Cell,
    Column,
    check_json_structure,
    encode_scalar,
    valid_name,
)
from chooong.datamorph.core.spreadsheet import escape_label, escape_text
from chooong.datamorph.rust import FlatTextReader

QUOTED_CONTENT: Final = re.compile(r'(?:[^"]++|"")*+')
CSV_READ_BYTES: Final = 64 * 1024
MISSING = object()
MAX_U32_ROWS: Final = 2**32 - 1
FLAT_NATIVE_TYPES: Final = frozenset((pl.String(), pl.Int64(), pl.UInt64()))
PLAIN_JSON_KEY: Final = re.compile(r'[^"\\\x00-\x1f]+')


def remaining_bytes(size: int, remaining: int, limit: int) -> int:
    if size > remaining:
        raise ResourceLimitError(f"size exceeds the limit of {limit} bytes")
    return remaining - size


def csv_segments(file: BinaryIO) -> Iterator[bytes]:
    cr = b""
    while chunk := file.read(CSV_READ_BYTES):
        chunk = cr + chunk
        # Keep CRLF together when its two bytes straddle adjacent buffers.
        cr = b"\r" if chunk.endswith(b"\r") else b""
        yield from (chunk[:-1] if cr else chunk).splitlines(keepends=True)
    if cr:
        yield cr


class CsvInput:
    """Read physical lines with a byte budget shared by the logical record."""

    def __init__(self, file: BinaryIO, encoding: CsvEncoding, limit: int) -> None:
        self.encoding = encoding
        self.limit = limit
        self.read_segments = csv_segments(file)
        self.remaining = 0

    @property
    def record_bytes(self) -> int:
        return self.limit - self.remaining

    def start_record(self) -> str:
        self.remaining = self.limit
        return self.readline()

    def readline(self) -> str:
        first = next(self.read_segments, b"")
        self.remaining = remaining_bytes(len(first), self.remaining, self.limit)
        if not first or first.endswith((b"\r", b"\n")):
            return first.decode(self.encoding)
        chunks = [first]
        for segment in self.read_segments:
            self.remaining = remaining_bytes(len(segment), self.remaining, self.limit)
            chunks.append(segment)
            if segment.endswith((b"\r", b"\n")):
                break
        return b"".join(chunks).decode(self.encoding)


@dataclass(frozen=True, slots=True)
class QuotedField:
    value: str
    line: str
    end: int


@dataclass(frozen=True, slots=True)
class TextRecord:
    values: list[object]
    size: int


def csv_quoted(line: str, offset: int, lines: CsvInput) -> QuotedField:
    content: StringIO | None = None
    while True:
        match = QUOTED_CONTENT.match(line, offset)
        assert match is not None
        end = match.end()
        if end < len(line):
            tail = line[offset:end]
            if content is not None:
                content.write(tail)
                tail = content.getvalue()
            return QuotedField(tail.replace('""', '"'), line, end + 1)
        if content is None:
            content = StringIO()
        content.write(line[offset:])
        line = lines.readline()
        if not line:
            raise ValueError("unterminated quoted field")
        offset = 0


def csv_record(line: str, lines: CsvInput, delimiter: str, bare: re.Pattern[str]) -> list[str]:
    if '"' not in line:
        return line.removesuffix("\n").removesuffix("\r").split(delimiter)
    fields: list[str] = []
    offset = 0
    while True:
        if line.startswith('"', offset):
            field = csv_quoted(line, offset + 1, lines)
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


def read_csv(
    path: Path, source: CsvSource, limit: int, *, offset: int = 0, index: int = 0
) -> Iterator[TextRecord]:
    bare = re.compile(rf'[^"\r\n{re.escape(source.delimiter)}]*')
    record = 0
    try:
        with path.open("rb") as file:
            file.seek(offset)
            lines = CsvInput(file, source.encoding, limit)
            names = [column.name for column in source.columns]
            if not offset:
                header = lines.start_record()
                if source.encoding is CsvEncoding.UTF8:
                    header = header.removeprefix("\ufeff")
                if not header:
                    return
                if csv_record(header, lines, source.delimiter, bare) != names:
                    raise ValueError("header must match the declared column names and order")
            for record in count(index + 1):
                line = lines.start_record()
                if not line:
                    return
                fields = csv_record(line, lines, source.delimiter, bare)
                if len(fields) != len(names):
                    raise ValueError(f"expected {len(names)} fields, found {len(fields)}")
                yield TextRecord(
                    [None if value == source.null_marker else value for value in fields],
                    lines.record_bytes,
                )
    except UnicodeDecodeError:
        raise SourceRecordError(
            SourceErrorCode.STRUCTURE_INVALID,
            f"CSV source {path}: invalid {source.encoding.upper()}",
            record - 1 if record else None,
        ) from None
    except ValueError as exc:
        location = f"record {record}" if record else "header"
        raise structural_error(
            f"CSV {location}: {exc}", record - 1 if record else None, exc
        ) from None


def structural_error(message: str, record_index: int | None, cause: Exception) -> SourceRecordError:
    if isinstance(cause, (ResourceLimitError, RecursionError)):
        return SourceLimitError(SourceErrorCode.RESOURCE_LIMIT, message, record_index)
    return SourceRecordError(SourceErrorCode.STRUCTURE_INVALID, message, record_index)


def json_object(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate key")
        result[key] = value
    return result


def invalid_constant(value: str) -> NoReturn:
    raise ValueError(f"{value} is not valid JSON")


def raw_field(value: object) -> str | None:
    if not isinstance(value, (str, int, float, Decimal)):
        return None
    return str(value)


@dataclass(frozen=True, slots=True)
class JsonRecords:
    decoder: json.JSONDecoder
    depth: int
    nodes: int

    @classmethod
    def for_budget(cls, budget: ResourceBudget) -> JsonRecords:
        return cls(
            json.JSONDecoder(
                object_pairs_hook=json_object, parse_constant=invalid_constant, parse_float=Decimal
            ),
            budget.max_json_depth or MAX_JSON_DEPTH,
            budget.max_json_nodes or MAX_JSON_NODES,
        )

    def decode(self, data: str) -> object:
        value: object = self.decoder.decode(data)
        # A flat object has one root node and one scalar node per key.
        if (
            isinstance(value, dict)
            and len(value) < self.nodes
            and not any(type(item) in (dict, list) for item in value.values())
        ):
            return value
        check_json_structure(value, self.depth, self.nodes)
        return value


def read_ndjson(
    path: Path,
    source: NdjsonSource,
    decoder: JsonRecords,
    limit: int,
    *,
    offset: int = 0,
    index: int = 0,
) -> Iterator[TextRecord]:
    names = tuple(column.name for column in source.columns)
    known = frozenset(names)
    check_unknown = source.unknown_fields is UnknownFields.ERROR
    with path.open("rb") as file:
        file.seek(offset)
        for record in count(index + 1):
            line = file.readline(limit + 1)
            if not line or (record == 1 and line == codecs.BOM_UTF8):
                return
            try:
                size = len(line)
                remaining_bytes(size, limit, limit)
                data = line.removeprefix(codecs.BOM_UTF8) if record == 1 else line
                value = decoder.decode(data.decode())
                if not isinstance(value, dict):
                    raise ValueError("expected one JSON object per line")
                if check_unknown and not known.issuperset(value):
                    raise ValueError("unknown key")
                yield TextRecord([value.get(name, MISSING) for name in names], size)
            except UnicodeDecodeError:
                raise SourceRecordError(
                    SourceErrorCode.STRUCTURE_INVALID,
                    f"NDJSON record {record}: invalid UTF-8",
                    record - 1,
                ) from None
            except (ValueError, RecursionError) as exc:
                raise structural_error(f"NDJSON record {record}: {exc}", record - 1, exc) from None
            except ArithmeticError:
                raise SourceRecordError(
                    SourceErrorCode.STRUCTURE_INVALID,
                    f"NDJSON record {record}: invalid number",
                    record - 1,
                ) from None


@dataclass(frozen=True, slots=True)
class TextReader:
    path: Path
    source: TextSourceConfig
    columns: tuple[Column, ...]
    budget: ResourceBudget = ResourceBudget()
    issues: tuple[BoundIssue, ...] = ()

    def scan(self, report_error: Callable[[DataMorphError], None] | None = None) -> pl.LazyFrame:
        schema = {column.name: column.dtype for column in self.columns}
        schema.update(self.issue_schema())
        if report_error is None:
            return register_io_source(self.batches, schema=schema, validate_schema=True)

        def guarded_batches(
            with_columns: list[str] | None,
            predicate: pl.Expr | None,
            n_rows: int | None,
            batch_size: int | None,
        ) -> Iterator[pl.DataFrame]:
            try:
                with file_errors(ErrorOperation.READ_SOURCE, self.path):
                    yield from self.batches(with_columns, predicate, n_rows, batch_size)
            except DataMorphError as exc:
                report_error(exc)
                raise

        return register_io_source(guarded_batches, schema=schema, validate_schema=True)

    def issue_schema(self) -> dict[str, pl.DataType]:
        return {
            name: dtype
            for issue in self.issues
            for name, dtype in ((issue.alias, pl.Boolean()), (issue.raw_alias, pl.String()))
            if name is not None
        }

    def bind_rejections(self, names: Iterator[str], policy: DiagnosticPolicy) -> CompiledSource:
        issues: list[BoundIssue] = []
        for column in self.columns:
            flag = next(names)
            value = policy.value(column.name)
            issues.append(
                BoundIssue(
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
        return CompiledSource(tuple(issues))

    def cell(self, column: Column, value: object, decoder: JsonRecords) -> Cell:
        source = self.source
        if isinstance(source, NdjsonSource):
            missing_error = source.missing_fields is MissingFields.ERROR
            if value is MISSING:
                if missing_error:
                    raise ValueError("missing field")
                return None
            return column.parse(
                value,
                csv=False,
                missing_error=missing_error,
                unknown_error=source.unknown_fields is UnknownFields.ERROR,
            )
        if isinstance(value, str) and column.dtype.is_nested():
            try:
                value = decoder.decode(value)
            except ResourceLimitError:
                raise
            except (ValueError, RecursionError, ArithmeticError):
                raise ValueError("invalid JSON cell") from None
            return column.parse(value, csv=False)
        return column.parse(value, csv=True)

    def parse_record(self, record: TextRecord, index: int, decoder: JsonRecords) -> list[Cell]:
        row: list[Cell] = []
        for column, value in zip(self.columns, record.values, strict=True):
            try:
                row.append(self.cell(column, value, decoder))
            except ResourceLimitError as exc:
                raise SourceLimitError(
                    SourceErrorCode.RESOURCE_LIMIT, str(exc), index - 1, column.name
                ) from None
            except ValueError as exc:
                raise SourceRecordError(
                    SourceErrorCode.VALUE_INVALID,
                    f"{self.source.format.label} record {index}, column {column.name!r} "
                    f"({column.dtype}): {exc}",
                    index - 1,
                    column.name,
                ) from None
        return row

    def parse_rejectable(self, record: TextRecord, index: int, decoder: JsonRecords) -> list[Cell]:
        row: list[Cell] = []
        flags: list[Cell] = []
        for column, value, issue in zip(self.columns, record.values, self.issues, strict=True):
            try:
                row.append(self.cell(column, value, decoder))
            except ResourceLimitError as exc:
                raise SourceLimitError(
                    SourceErrorCode.RESOURCE_LIMIT, str(exc), index - 1, column.name
                ) from None
            except ValueError:
                row.append(None)
                invalid = True
            else:
                invalid = False
            flags.append(invalid)
            if issue.diagnostic_value is not None:
                flags.append(issue.diagnostic_value.text(raw_field(value)) if invalid else None)
        row.extend(flags)
        return row

    def native_reader(self, limit: int, decoder: JsonRecords) -> FlatTextReader | None:
        if any(column.dtype not in FLAT_NATIVE_TYPES for column in self.columns):
            return None
        if isinstance(self.source, CsvSource):
            if self.source.encoding is not CsvEncoding.UTF8:
                return None
            dialect = (self.source.delimiter, self.source.null_marker)
        else:
            if len(self.columns) >= decoder.nodes or any(
                PLAIN_JSON_KEY.fullmatch(column.name) is None for column in self.columns
            ):
                return None
            dialect = None
        return FlatTextReader(
            self.path, [(column.name, str(column.dtype)) for column in self.columns], limit, dialect
        )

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
        for batch in self.decoded_batches(batch_size):
            if predicate is not None:
                batch = batch.filter(predicate)
            yield batch if with_columns is None else batch.select(cs.by_name(*with_columns))

    def decoded_batches(self, batch_size: int | None) -> Iterator[pl.DataFrame]:
        max_bytes = min(MAX_TEXT_BATCH_BYTES, self.budget.max_batch_bytes or MAX_TEXT_BATCH_BYTES)
        limit = min(
            MAX_TEXT_RECORD_BYTES,
            self.budget.max_record_bytes or MAX_TEXT_RECORD_BYTES,
            max_bytes,
        )
        decoder = JsonRecords.for_budget(self.budget)
        size = min(
            batch_size or ROW_GROUP_SIZE,
            self.budget.max_batch_rows or ROW_GROUP_SIZE,
            ROW_GROUP_SIZE,
        )
        index, offset = 0, 0
        native = self.native_reader(limit, decoder)
        if native is not None:
            flags = [
                pl.lit(False if dtype == pl.Boolean else None, dtype=dtype).alias(name)
                for name, dtype in self.issue_schema().items()
            ]
            while (arrow := native.read(size, max_bytes)) is not None:
                batch = pl.DataFrame(arrow)
                index += batch.height
                self.check_row_index(index)
                yield batch.with_columns(flags) if flags else batch
            resume = native.resume_offset
            if resume is None:
                return
            offset = resume
            del native
        yield from self.generic_batches(size, max_bytes, decoder, limit, offset=offset, index=index)

    def generic_batches(
        self,
        size: int,
        max_bytes: int,
        decoder: JsonRecords,
        limit: int,
        *,
        offset: int,
        index: int,
    ) -> Iterator[pl.DataFrame]:
        source = self.source
        records = (
            read_csv(self.path, source, limit, offset=offset, index=index)
            if isinstance(source, CsvSource)
            else read_ndjson(self.path, source, decoder, limit, offset=offset, index=index)
        )
        storage = {column.name: column.storage_dtype for column in self.columns}
        storage.update(self.issue_schema())
        logical = [
            cs.by_name(column.name).cast(column.dtype)
            for column in self.columns
            if column.dtype != column.storage_dtype
        ]
        rows: list[list[Cell]] = []
        batch_bytes = 0
        parse = self.parse_rejectable if self.issues else self.parse_record

        def frame() -> pl.DataFrame:
            nonlocal batch_bytes
            batch = pl.DataFrame(rows, schema=storage, orient="row").with_columns(logical)
            rows.clear()
            batch_bytes = 0
            return batch

        for position, record in enumerate(records, start=index + 1):
            self.check_row_index(position)
            if rows and batch_bytes + record.size > max_bytes:
                yield frame()
            rows.append(parse(record, position, decoder))
            batch_bytes += record.size
            if len(rows) == size:
                yield frame()
        if rows:
            yield frame()

    def check_row_index(self, index: int) -> None:
        maximum = self.source.max_rows
        if maximum is not None and index > maximum and maximum <= MAX_U32_ROWS:
            raise SourceLimitError(
                SourceErrorCode.RESOURCE_LIMIT, "source exceeds max_rows", maximum
            )
        if index > MAX_U32_ROWS and pl.get_index_type() == pl.UInt32:
            raise SourceLimitError(
                SourceErrorCode.RESOURCE_LIMIT,
                "input exceeds the Polars index range; install the big-index extra",
                MAX_U32_ROWS,
            )
        if maximum is not None and index > maximum:
            raise SourceLimitError(
                SourceErrorCode.RESOURCE_LIMIT, "source exceeds max_rows", maximum
            )


def text_reader(
    path: Path, source: TextSourceConfig, budget: ResourceBudget = ResourceBudget()
) -> TextReader:
    columns = tuple(Column.from_config(c) for c in source.columns)
    if (
        isinstance(source, CsvSource)
        and source.nested is CsvNested.REJECT
        and any(column.dtype.is_nested() for column in columns)
    ):
        raise SchemaError("nested CSV source types require nested='json'")
    return TextReader(path, source, columns, budget)


def check_text_type(name: str, dtype: pl.DataType | DataTypeClass) -> None:
    if isinstance(dtype, (pl.List, pl.Array)):
        check_text_type(f"{name}[]", dtype.inner)
    elif isinstance(dtype, pl.Struct):
        for field in dtype.fields:
            valid_name(field.name)
            check_text_type(f"{name}.{field.name}", field.dtype)
    elif not (
        dtype.is_numeric()
        or dtype.is_temporal()
        or dtype in (pl.String, pl.Boolean, pl.Binary, pl.Null)
    ):
        raise SchemaError(f"text output column {name!r}: unsupported type {dtype}")


def check_text_schema(schema: pl.Schema, sink: TextSinkConfig) -> None:
    for name, dtype in schema.items():
        valid_name(name)
        if isinstance(sink, CsvSink) and sink.nested is CsvNested.REJECT and dtype.is_nested():
            raise SchemaError(
                f"CSV output column {name!r}: unsupported type {dtype} without nested='json'"
            )
        check_text_type(name, dtype)


def text_container(expr: pl.Expr, dtype: pl.Struct) -> pl.Expr:
    return pl.when(expr.is_not_null()).then(
        pl.struct(
            text_value(expr.struct.field(field.name), field.dtype).alias(field.name)
            for field in dtype.fields
        )
    )


def text_value(expr: pl.Expr, dtype: pl.DataType | DataTypeClass) -> pl.Expr:
    if isinstance(dtype, (pl.List, pl.Array)):
        values = expr.arr.to_list() if isinstance(dtype, pl.Array) else expr
        return values.list.eval(text_value(pl.element(), dtype.inner))
    if isinstance(dtype, pl.Struct):
        return text_container(expr, dtype)
    return encode_scalar(expr, dtype)


def unrepresentable(expr: pl.Expr, dtype: pl.DataType | DataTypeClass) -> pl.Expr:
    if isinstance(dtype, (pl.List, pl.Array)):
        values = expr.arr.to_list() if isinstance(dtype, pl.Array) else expr
        return values.list.eval(unrepresentable(pl.element(), dtype.inner)).list.any()
    if isinstance(dtype, pl.Struct):
        return expr.is_not_null() & pl.any_horizontal(
            unrepresentable(expr.struct.field(field.name), field.dtype) for field in dtype.fields
        )
    if isinstance(dtype, pl.Datetime) and dtype.time_unit != "ns":
        scale = TICKS_PER_SECOND[dtype.time_unit]
        return ~expr.to_physical().is_between(FIRST_SECOND * scale, (LAST_SECOND + 1) * scale - 1)
    if dtype.is_float():
        return ~expr.is_finite()
    if dtype == pl.Date:
        return ~expr.to_physical().is_between(FIRST_SECOND // 86_400, LAST_SECOND // 86_400)
    return expr.is_null() & pl.lit(False)


def csv_value(expr: pl.Expr, dtype: pl.DataType | DataTypeClass) -> pl.Expr:
    if dtype.is_nested():
        # The single-field wrapper lets Polars encode either a list or an object.
        encoded = pl.struct(expr.alias("v")).struct.json_encode()
        return pl.when(expr.is_not_null()).then(encoded.str.slice(5).str.strip_suffix("}"))
    return expr.cast(pl.String)


def encoded(batch: pl.DataFrame, schema: pl.Schema, *, csv: bool) -> pl.DataFrame:
    expressions: list[pl.Expr] = []
    invalid: list[pl.Expr] = []
    for name, dtype in schema.items():
        column = cs.by_name(name).as_expr()
        if dtype.is_nested() or dtype.is_temporal() or dtype.is_float():
            invalid.append(unrepresentable(column, dtype).any().alias(name))
        encoded = text_value(column, dtype)
        expressions.append((csv_value(encoded, dtype) if csv else encoded).alias(name))
    if invalid:
        for name, hit in batch.select(invalid).row(0, named=True).items():
            if hit:
                raise ValueError(
                    f"output column {name!r} ({schema[name]}): "
                    "timestamp is outside UTC years 0001–9999, "
                    "date is out of range, or float is non-finite"
                )
    return batch.select(expressions)


def csv_payload_bytes(field: str, encoding: CsvEncoding) -> int:
    return len(field.encode(encoding)) + field.count('"')


def csv_record_overhead(width: int) -> int:
    # Two quotes per field, separators between fields and the CRLF terminator.
    return 3 * width + 1


def check_csv_output_size(size: int, limit: int, record_index: int | None = None) -> None:
    if size > limit:
        location = f"record {record_index + 1}" if record_index is not None else "header"
        raise OutputLimitError(
            f"CSV output {location}: serialized size {size} exceeds the limit of {limit} bytes",
            record_index,
        )


def check_csv_record_sizes(
    values: pl.DataFrame, null_payload: int, rows_written: int, sink: CsvSink, limit: int
) -> None:
    column = pl.all()
    if sink.encoding is CsvEncoding.UTF8:
        payload = column.str.len_bytes().cast(pl.UInt64) + column.str.count_matches(
            '"', literal=True
        ).cast(pl.UInt64)
    else:

        def payload_bytes(field: str) -> int:
            return csv_payload_bytes(field, sink.encoding)

        payload = column.map_elements(payload_bytes, return_dtype=pl.UInt64)
    sizes = values.select(
        pl.sum_horizontal(payload.fill_null(null_payload)) + csv_record_overhead(values.width)
    ).to_series()
    over_limit = sizes > limit
    if over_limit.any():
        offset = over_limit.arg_max()
        assert offset is not None
        check_csv_output_size(sizes[offset], limit, rows_written + offset)


def write_csv_header(file: BinaryIO, schema: pl.Schema, sink: CsvSink, limit: int) -> int:
    names = [escape_label(name) if sink.spreadsheet_safe else name for name in schema]
    if len(set(names)) != len(names):
        raise SchemaError("spreadsheet-safe CSV header contains duplicate names after escaping")
    header_bytes = sum(
        csv_payload_bytes(name, sink.encoding) for name in names
    ) + csv_record_overhead(len(names))
    check_csv_output_size(header_bytes + (len(codecs.BOM_UTF8) if sink.bom else 0), limit)
    if sink.bom:
        file.write(codecs.BOM_UTF8)
    pl.DataFrame(schema=dict.fromkeys(names, pl.String)).write_csv(
        file, separator=sink.delimiter, line_terminator="\r\n", quote_style="always"
    )
    return csv_payload_bytes(sink.null_marker, sink.encoding)


class CsvEncodedOutput(BufferedIOBase):
    def __init__(self, file: BinaryIO, encoding: CsvEncoding) -> None:
        self.file = file
        self.encoding = encoding
        self.utf8 = codecs.getincrementaldecoder("utf-8")()

    def writable(self) -> bool:
        return True

    def write(self, b: Buffer, /) -> int:
        data = bytes(b)
        self.file.write(self.utf8.decode(data).encode(self.encoding))
        return len(data)

    def finish(self) -> None:
        self.file.write(self.utf8.decode(b"", final=True).encode(self.encoding))


class NdjsonOutput(BufferedIOBase):
    """Check the encoder's actual UTF-8 bytes before forwarding them to staging."""

    def __init__(self, file: BinaryIO, limit: int) -> None:
        self.file = file
        self.limit = limit
        self.size = 0
        self.record = 1
        self.failure: OutputLimitError | None = None

    def writable(self) -> bool:
        return True

    def write(self, b: Buffer, /) -> int:
        data = bytes(b)
        if self.size + len(data) <= self.limit:
            # Every complete record fits when the entire chunk and carried bytes fit.
            end = data.rfind(b"\n")
            self.record += data.count(b"\n")
            self.size = len(data) - end - 1 if end >= 0 else self.size + len(data)
            return self.file.write(data)
        start = 0
        while (end := data.find(b"\n", start)) != -1:
            self.add(end + 1 - start)
            self.record += 1
            self.size = 0
            start = end + 1
        self.add(len(data) - start)
        return self.file.write(data)

    def add(self, size: int) -> None:
        self.size += size
        if self.size > self.limit:
            self.failure = OutputLimitError(
                f"NDJSON output record {self.record}: serialized size exceeds the limit of "
                f"{self.limit} bytes",
                self.record - 1,
            )
            raise self.failure

    def write_batch(self, values: pl.DataFrame) -> None:
        try:
            values.write_ndjson(cast(BinaryIO, self))
        except OSError as cause:
            if self.failure is not None and self.failure is not cause:
                raise self.failure from cause
            raise


def write_text(
    frame: pl.LazyFrame,
    path: Path,
    schema: pl.Schema,
    sink: TextSinkConfig,
    *,
    validate: Callable[[pl.DataFrame], pl.DataFrame] | None = None,
    budget: ResourceBudget = ResourceBudget(),
) -> int:
    rows = 0
    limit = min(budget.max_record_bytes or MAX_TEXT_RECORD_BYTES, MAX_TEXT_RECORD_BYTES)
    with path.open("wb") as file:
        transcoder = (
            CsvEncodedOutput(file, sink.encoding)
            if isinstance(sink, CsvSink) and sink.encoding is not CsvEncoding.UTF8
            else None
        )
        output = file if transcoder is None else cast(BinaryIO, transcoder)
        ndjson = None if isinstance(sink, CsvSink) else NdjsonOutput(file, limit)
        null_payload = (
            write_csv_header(output, schema, sink, limit) if isinstance(sink, CsvSink) else 0
        )
        escaping = (
            tuple(
                escape_text(cs.by_name(name).as_expr()).alias(name)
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
            values = encoded(batch, schema, csv=isinstance(sink, CsvSink))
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
                check_csv_record_sizes(values, null_payload, rows, sink, limit)
                values.write_csv(
                    output,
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
        if transcoder is not None:
            transcoder.finish()
    return rows
