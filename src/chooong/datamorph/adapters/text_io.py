"""Strict, ordered text readers and writers for the streaming engine."""

from __future__ import annotations

import json
from collections.abc import Callable, Iterator, Sequence
from contextlib import ExitStack, contextmanager
from dataclasses import dataclass
from decimal import Decimal
from itertools import count
from pathlib import Path
from sys import maxsize
from typing import Final, NoReturn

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
from chooong.datamorph.core.diagnostics import DiagnosticAction, DiagnosticPolicy
from chooong.datamorph.core.errors import (
    DataMorphError,
    ErrorOperation,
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
from chooong.datamorph.rust import (
    CsvOutputWriter,
    CsvRecordReader,
    FlatTextReader,
    NdjsonOutputWriter,
    NdjsonRecordReader,
    RejectingTextReader,
    TextInvalidEncoding,
    TextRecordLimit,
    encode_text_batch,
    try_decode_json_record,
)

MISSING = object()
MAX_U32_ROWS: Final = 2**32 - 1


@dataclass(frozen=True, slots=True)
class TextRecord:
    values: Sequence[object]
    size: int


def read_csv(
    path: Path, source: CsvSource, limit: int, *, offset: int = 0, index: int = 0
) -> Iterator[TextRecord]:
    reader = CsvRecordReader(
        path,
        [column.name for column in source.columns],
        (source.delimiter, source.null_marker),
        source.encoding,
        limit,
        offset,
    )
    record = 0
    try:
        if not offset and not reader.read_header():
            return
        for record in count(index + 1):
            batch = reader.read()
            if batch is None:
                return
            values, size = batch
            yield TextRecord(values, size)
    except TextInvalidEncoding:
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
    finally:
        reader.close()


def structural_error(message: str, record_index: int | None, cause: Exception) -> SourceRecordError:
    if isinstance(cause, (ResourceLimitError, TextRecordLimit, RecursionError)):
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
            min(budget.max_json_depth or MAX_JSON_DEPTH, maxsize),
            min(budget.max_json_nodes or MAX_JSON_NODES, maxsize),
        )

    def decode(self, data: str) -> object:
        native = try_decode_json_record(data, self.depth, self.nodes, Decimal)
        if native is not None:
            return native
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
    reader = NdjsonRecordReader(path, first=index == 0, limit=limit, offset=offset)
    try:
        for record in count(index + 1):
            try:
                batch = reader.read()
                if batch is None:
                    return
                data, size = batch
                value = decoder.decode(data)
                if not isinstance(value, dict):
                    raise ValueError("expected one JSON object per line")
                if check_unknown and not known.issuperset(value):
                    raise ValueError("unknown key")
                yield TextRecord([value.get(name, MISSING) for name in names], size)
            except TextInvalidEncoding:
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
    finally:
        reader.close()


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

    def native_reader(
        self, schema: list[tuple[str, str]], limit: int, decoder: JsonRecords
    ) -> FlatTextReader | None:
        source = self.source
        if isinstance(source, CsvSource):
            if source.encoding is not CsvEncoding.UTF8:
                return None
            return FlatTextReader.for_schema(
                self.path, schema, limit, (source.delimiter, source.null_marker)
            )
        return FlatTextReader.for_ndjson_records(
            self.path,
            schema,
            limit,
            decoder.depth,
            decoder.nodes,
            source.missing_fields is MissingFields.ERROR,
            source.unknown_fields is UnknownFields.IGNORE,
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
        source = self.source
        schema = [(column.name, column.dtype) for column in source.columns]
        native = self.native_reader(schema, limit, decoder)
        csv_records = isinstance(source, CsvSource)
        flags = [
            pl.lit(False if dtype == pl.Boolean else None, dtype=dtype).alias(name)
            for name, dtype in self.issue_schema().items()
        ]
        while native is not None or csv_records:
            if native is None:
                assert isinstance(source, CsvSource)
                csv_records = False
                native = FlatTextReader.for_csv_records(
                    self.path,
                    schema,
                    limit,
                    (source.delimiter, source.null_marker),
                    source.encoding,
                    offset,
                    (decoder.depth, decoder.nodes) if source.nested is CsvNested.JSON else None,
                )
                if native is None:
                    break
            while (arrow := native.read(size, max_bytes)) is not None:
                batch = pl.DataFrame(arrow)
                index += batch.height
                self.check_row_index(index)
                yield batch.with_columns(flags) if flags else batch
            resume = native.resume_offset
            if resume is None:
                return
            offset = resume
            native = None
        if self.issues:
            checked = self.rejection_reader(limit, decoder, (offset, index))
            if checked is not None:
                while (arrow := checked.read(size, max_bytes)) is not None:
                    batch = pl.DataFrame(arrow).select(
                        cs.by_name(*(column.name for column in self.columns), *self.issue_schema())
                    )
                    index += batch.height
                    self.check_row_index(index)
                    yield batch
                if checked.resume_position is None:
                    return
                offset, index = checked.resume_position
        yield from self.generic_batches(size, max_bytes, decoder, limit, offset=offset, index=index)

    def rejection_reader(
        self, limit: int, decoder: JsonRecords, position: tuple[int, int]
    ) -> RejectingTextReader | None:
        source = self.source
        columns = [
            (column.name, column.dtype, issue.alias)
            for column, issue in zip(source.columns, self.issues, strict=True)
        ]
        limits = (decoder.depth, decoder.nodes)
        if isinstance(source, CsvSource):
            reader = RejectingTextReader.csv(
                self.path,
                columns,
                limit,
                position,
                (source.delimiter, source.null_marker),
                source.encoding,
                limits if source.nested is CsvNested.JSON else None,
            )
        else:
            reader = RejectingTextReader.ndjson(
                self.path,
                columns,
                limit,
                position,
                limits,
                (
                    source.missing_fields is MissingFields.ERROR,
                    source.unknown_fields is UnknownFields.IGNORE,
                ),
            )
        if reader is not None and any(issue.raw_alias is not None for issue in self.issues):
            reader.bind_raw(
                [
                    (
                        issue.raw_alias,
                        value.action is DiagnosticAction.MASK,
                        value.prefix,
                        value.key,
                    )
                    if issue.raw_alias is not None and (value := issue.diagnostic_value) is not None
                    else None
                    for issue in self.issues
                ]
            )
        return reader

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


def output_value_error(name: str, dtype: pl.DataType) -> ValueError:
    return ValueError(
        f"output column {name!r} ({dtype}): "
        "timestamp is outside UTC years 0001–9999, "
        "date is out of range, or float is non-finite"
    )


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
                raise output_value_error(name, schema[name])
    return batch.select(expressions)


def open_csv_output(path: Path, schema: pl.Schema, sink: CsvSink, limit: int) -> CsvOutputWriter:
    return CsvOutputWriter(
        path,
        [(name, dtype == pl.String) for name, dtype in schema.items()],
        (sink.delimiter, sink.null_marker),
        sink.encoding,
        (sink.bom, sink.spreadsheet_safe),
        limit,
    )


@contextmanager
def open_ndjson_output(path: Path, limit: int | None) -> Iterator[NdjsonOutputWriter]:
    writer = NdjsonOutputWriter(path, limit)
    try:
        yield writer
        writer.finish()
    finally:
        writer.close()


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
    with ExitStack() as stack:
        csv_output, ndjson = None, None
        if isinstance(sink, CsvSink):
            csv_output = open_csv_output(path, schema, sink, limit)
            stack.callback(csv_output.close)
        else:
            ndjson = stack.enter_context(open_ndjson_output(path, limit))
        columns = tuple(schema.items())

        def write(batch: pl.DataFrame) -> None:
            nonlocal rows
            if validate is not None:
                batch = validate(batch)
            csv = csv_output is not None
            visible = batch.select(cs.by_name(*schema)).rechunk()
            values, invalid = encode_text_batch(visible.__arrow_c_stream__(), csv)
            if invalid is not None:
                name, dtype = columns[invalid]
                raise output_value_error(name, dtype)
            stream = (
                values.__arrow_c_stream__()
                if values is not None
                else encoded(batch, schema, csv=csv).rechunk().__arrow_c_stream__()
            )
            if csv_output is not None:
                # Preserve the morsel's error priority across all its columns.
                collision = csv_output.write(stream)
                if collision is not None:
                    name, dtype = columns[collision]
                    raise ValueError(
                        f"CSV output column {name!r} ({dtype}): "
                        "value collides with the configured null marker"
                    )
            elif ndjson is not None:
                ndjson.write(stream)
            rows += batch.height

        # Consume streaming morsels without gathering them into fixed row-count batches.
        frame.sink_batches(write, engine="streaming", lazy=False)
        if csv_output is not None:
            csv_output.finish()
    return rows
