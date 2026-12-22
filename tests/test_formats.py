"""Public format contracts and cross-format streaming regression tests."""

from __future__ import annotations

import csv
import hashlib
import hmac
import json
import math
from datetime import date
from decimal import Decimal
from pathlib import Path
from typing import Final

import polars as pl
import pytest
from polars.exceptions import ComputeError
from pydantic import ValidationError

from chooong.datamorph import (
    ExecutionPlan,
    ExecutionReport,
    Pipeline,
    PipelineAbort,
    PipelineConfig,
    ResourceLimitError,
    SchemaError,
    SourceError,
    SourceErrorCode,
    SourceRecordError,
)
from chooong.datamorph.adapters import parquet, text_io
from chooong.datamorph.adapters.text_io import TextReader
from chooong.datamorph.core.config import CsvSource, NdjsonSource
from chooong.datamorph.core.schema import Column

FORMATS: Final = ("csv", "ndjson", "parquet")
TEXT: Final = ("csv", "ndjson")
NULL: Final = r"\N"
NAMES: Final = ("text", "id", "active", "amount", "when", "empty")
DTYPES: Final = (
    "String",
    "UInt128",
    "Boolean",
    "Decimal(38,4)",
    "Datetime(ns, Europe/Berlin)",
    "Null",
)
MAX_UINT: Final = 2**128 - 1
AMOUNT: Final = "9999999999999999999999999999999999.1234"
CELLS: Final = ('München; "quoted"\r\nnext\nline\rend', "", None)
UTC_VALUES: Final = (
    "2024-07-01T10:00:00.123456789Z",
    "1969-12-31T23:59:59.999999999Z",
    None,
)
OFFSET_VALUE: Final = "2024-07-01T12:00:00.123456789+02:00"
NS_VALUES: Final = (1_719_828_000_123_456_789, -1, None)
CAST: Final = {
    "id": "parse",
    "plugin": "core.cast",
    "inputs": {"value": "value"},
    "output": "value",
    "params": {"dtype": "Int64"},
}
FIXTURES: Final = Path(__file__).parent / "fixtures" / "formats"


@pytest.mark.parametrize(
    ("delimiter", "enabled"),
    [(",", False), (",", True), ("\t", True), (":", True)],
)
def test_spreadsheet_csv_export(tmp_path: Path, delimiter: str, enabled: bool) -> None:
    source = tmp_path / "source.parquet"
    output = tmp_path / "result.csv"
    dangerous = [
        "=1+1",
        '  +A"\n1',
        "-7",
        "@A1",
        " \tstart",
        "\rstart",
        "\nstart",
        "　＝1",
        "\x7ftext",
    ]
    values = [*dangerous, "plain", None]
    pl.DataFrame({"@label": values, "number": [-7] * len(values)}).write_parquet(source)
    Pipeline(
        make_config(
            {"format": "parquet", "path": source},
            {
                "format": "csv",
                "path": output,
                "delimiter": delimiter,
                "spreadsheet_safe": enabled,
            },
        )
    ).compile().run()
    with output.open(encoding="utf-8", newline="") as file:
        rows = list(csv.reader(file, delimiter=delimiter, strict=True))
    expected = [f"text: {value}" if enabled else value for value in dangerous]
    assert rows[0] == ["text: @label" if enabled else "@label", "number"]
    assert rows[1:] == [[value, "-7"] for value in (*expected, "plain", r"\N")]


def test_spreadsheet_csv_checks_collisions_after_escaping(tmp_path: Path) -> None:
    source, output = tmp_path / "input.parquet", tmp_path / "output.csv"
    output.write_bytes(b"previous result")
    sink = {"format": "csv", "path": output, "spreadsheet_safe": True, "overwrite": True}
    pl.DataFrame({"=title": ["a"], "text: =title": ["b"]}).write_parquet(source)
    with pytest.raises(SchemaError, match="duplicate names after escaping"):
        Pipeline(make_config({"format": "parquet", "path": source}, sink)).compile().run()
    assert output.read_bytes() == b"previous result"

    pl.DataFrame({"value": ["=1"]}).write_parquet(source)
    sink["null_marker"] = "text: =1"
    with pytest.raises(ValueError, match="'value' \\(String\\): value collides"):
        Pipeline(make_config({"format": "parquet", "path": source}, sink)).compile().run()
    assert output.read_bytes() == b"previous result"


def output_schema(names: tuple[str, ...], dtypes: tuple[str, ...]) -> list[dict[str, str]]:
    return [{"name": name, "dtype": dtype} for name, dtype in zip(names, dtypes, strict=True)]


def make_config(
    source: dict[str, object],
    sink: dict[str, object],
    *,
    cast: bool = False,
    error: Path | None = None,
    include_raw_value: bool = True,
    max_record_bytes: int | None = None,
) -> PipelineConfig:
    raw: dict[str, object] = {
        "schema_version": 1,
        "source": source,
        "steps": [CAST] if cast else [],
        "sink": sink,
    }
    if error is not None:
        raw["error_handling"] = {
            "action": "reject_row",
            "include_raw_value": include_raw_value,
            "sink": {"format": "ndjson", "path": error, "overwrite": True},
        }
    if max_record_bytes is not None:
        raw["execution"] = {"budgets": {"max_record_bytes": max_record_bytes}}
    config = PipelineConfig.model_validate(raw)
    assert config == PipelineConfig.model_validate_json(config.model_dump_json())
    return config


def csv_values() -> list[list[str]]:
    return [
        [CELLS[0], str(MAX_UINT), "false", AMOUNT, OFFSET_VALUE, NULL],
        ["", "17", "true", "-1.2500", UTC_VALUES[1], NULL],
        [NULL, "0", NULL, NULL, NULL, NULL],
    ]


def json_values() -> list[dict[str, object]]:
    return [
        dict(zip(NAMES, (CELLS[0], MAX_UINT, False, AMOUNT, OFFSET_VALUE, None), strict=True)),
        dict(zip(NAMES, ("", 17, True, "-1.2500", UTC_VALUES[1], None), strict=True)),
        {"id": 0, "active": None},
    ]


def parquet_values() -> pl.DataFrame:
    return pl.DataFrame(
        {
            "text": pl.Series(CELLS, dtype=pl.String),
            "id": pl.Series([MAX_UINT, 17, 0], dtype=pl.UInt128),
            "active": pl.Series([False, True, None], dtype=pl.Boolean),
            "amount": pl.Series(
                [Decimal(AMOUNT), Decimal("-1.2500"), None], dtype=pl.Decimal(38, 4)
            ),
            "when": pl.Series(NS_VALUES, dtype=pl.Int64).cast(pl.Datetime("ns", "Europe/Berlin")),
            "empty": pl.Series([None, None, None], dtype=pl.Null),
        }
    )


def write_source(path: Path, format: str) -> dict[str, object]:
    source: dict[str, object] = {"format": format, "path": path}
    if format == "parquet":
        parquet_values().write_parquet(path)
    else:
        source["schema"] = output_schema(NAMES, DTYPES)
        if format == "csv":
            source["delimiter"] = ";"
            with path.open("w", newline="", encoding="utf-8") as file:
                writer = csv.writer(file, delimiter=";")
                writer.writerow(NAMES)
                writer.writerows(csv_values())
        else:
            with path.open("w", encoding="utf-8") as file:
                for record in json_values():
                    file.write(json.dumps(dict(reversed(record.items())), ensure_ascii=False))
                    file.write("\n")
    return source


def read_csv(path: Path, delimiter: str = ",") -> list[list[str]]:
    with path.open(newline="", encoding="utf-8") as file:
        return list(csv.reader(file, delimiter=delimiter, strict=True))


def read_json(path: Path) -> list[dict[str, object]]:
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()]


@pytest.mark.parametrize("format", TEXT)
def test_compile_preserves_public_plan_for_native_text_copy(
    tmp_path: Path, format: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    source, output = tmp_path / "source", tmp_path / "result"
    source.write_bytes(b"value\r\n123\r\n" if format == "csv" else b'{"value":123}\n')
    config = make_config(
        {"format": format, "path": source, "schema": output_schema(("value",), ("Int64",))},
        {"format": format, "path": output},
    )

    def unexpected_scan(reader: TextReader) -> pl.LazyFrame:
        pytest.fail("a native text copy must not build a Polars source")

    monkeypatch.setattr(TextReader, "scan", unexpected_scan)
    plan = Pipeline(config).compile()
    assert isinstance(plan, ExecutionPlan)
    assert plan.output_schema == pl.Schema({"value": pl.Int64})
    assert "Mode: native Rust" in plan.explain()
    assert set(tmp_path.iterdir()) == {source}
    assert plan.run() == ExecutionReport(1, 1, 0, 0, {}, output.resolve(), None)
    if format == "csv":
        assert read_csv(output) == [["value"], ["123"]]
    else:
        assert read_json(output) == [{"value": 123}]


@pytest.mark.parametrize("source_format", FORMATS)
@pytest.mark.parametrize("sink_format", FORMATS)
def test_format_matrix(tmp_path: Path, source_format: str, sink_format: str) -> None:
    source, output = tmp_path / "source.data", tmp_path / "result.data"
    source_options = write_source(source, source_format)
    sink: dict[str, object] = {"format": sink_format, "path": output}
    if sink_format == "csv":
        sink["delimiter"] = "\t"
        sink["null_marker"] = "<null>"
    if sink_format == "parquet":
        with pytest.raises(ValueError, match="128-bit"):
            Pipeline(make_config(source_options, sink)).compile()
        sink["wide_integers"] = "string"
    plan = Pipeline(make_config(source_options, sink)).compile()
    assert f"{'Parquet' if source_format == 'parquet' else source_format.upper()} scan:" in (
        plan.explain()
    )
    assert f"{'Parquet' if sink_format == 'parquet' else sink_format.upper()} sink:" in (
        plan.explain()
    )
    assert not output.exists()
    assert plan.run() == ExecutionReport(3, 3, 0, 0, {}, output.resolve(), None)

    if sink_format == "parquet":
        actual = pl.read_parquet(output)
        expected = parquet_values().with_columns(pl.col("id").cast(pl.String))
        assert actual.schema == expected.schema
        # Compare ticks, since Python datetime cannot represent nanoseconds.
        assert actual.with_columns(pl.col("when").cast(pl.Int64)).equals(
            expected.with_columns(pl.col("when").cast(pl.Int64))
        )
    elif sink_format == "csv":
        expected_csv = csv_values()
        expected_csv[0][4] = "2024-07-01T10:00:00.123456789Z"
        assert read_csv(output, "\t") == [
            list(NAMES),
            *[["<null>" if value == NULL else value for value in row] for row in expected_csv],
        ]
    else:
        records = read_json(output)
        expected_json = json_values()
        expected_json[0]["when"] = UTC_VALUES[0]
        expected_json[2] = dict.fromkeys(NAMES)
        expected_json[2]["id"] = 0
        assert records == expected_json
        assert all(tuple(record) == NAMES for record in records)
        assert [type(records[0][name]) for name in NAMES] == [str, int, bool, str, str, type(None)]


def test_csv_null_and_empty_roundtrip_with_configured_marker(tmp_path: Path) -> None:
    source, middle, output = (
        tmp_path / name for name in ("input.csv", "middle.csv", "out.parquet")
    )
    source.write_bytes(b'value\r\n""\r\n"#NULL"\r\n\\N\r\n')
    options: dict[str, object] = {
        "format": "csv",
        "path": source,
        "null_marker": "#NULL",
        "schema": output_schema(("value",), ("String",)),
    }
    first = make_config(options, {"format": "csv", "path": middle, "null_marker": "#NULL"})
    assert Pipeline(first).compile().run().output_rows == 3
    assert read_csv(middle) == [["value"], [""], ["#NULL"], [NULL]]

    options["path"] = middle
    second = make_config(options, {"format": "parquet", "path": output})
    assert Pipeline(second).compile().run().output_rows == 3
    assert pl.read_parquet(output)["value"].to_list() == ["", None, NULL]


@pytest.mark.parametrize("source_format", TEXT)
def test_source_callback_validates_before_projection_and_filter(
    tmp_path: Path, source_format: str
) -> None:
    source = tmp_path / "input"
    options = write_source(source, source_format)
    if source_format == "csv":
        with source.open("a", encoding="utf-8", newline="") as file:
            csv.writer(file, delimiter=";").writerow(["last", 0, "INVALID", NULL, NULL, NULL])
    else:
        with source.open("a", encoding="utf-8") as file:
            file.write('{"id":0,"active":"INVALID"}\n')
    config = make_config(options, {"format": "parquet", "path": tmp_path / "out.parquet"})
    assert isinstance(config.source, (CsvSource, NdjsonSource))
    reader = TextReader(
        source, config.source, tuple(Column.from_config(c) for c in config.source.columns)
    )
    # Polars may request a projection and a predicate together. The final row
    # must still be checked even though neither its column nor its ID matches.
    batches = reader.batches(["text", "when"], pl.col("id") > 0, None, 1)
    first, second, filtered = (next(batches) for _ in range(3))
    assert first.columns == ["text", "when"]
    assert first["text"].item() == CELLS[0]
    assert second["text"].item() == ""
    assert filtered.is_empty()
    with pytest.raises(ValueError, match=r"record 4, column 'active' \(Boolean\)"):
        next(batches)


@pytest.mark.parametrize("source_format", TEXT)
def test_source_batches_respect_encoded_byte_budget(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, source_format: str
) -> None:
    source = tmp_path / "input"
    value = "雪" * 16 + '\r\n"quoted"'
    if source_format == "csv":
        record = ('"' + value.replace('"', '""') + '"\r\n').encode()
        source.write_bytes(b"value\r\n" + record * 5)
    else:
        record = (json.dumps({"value": value}, ensure_ascii=False) + "\n").encode()
        source.write_bytes(record * 5)
    monkeypatch.setattr(text_io, "MAX_TEXT_BATCH_BYTES", len(record) * 2)
    config = make_config(
        {"format": source_format, "path": source, "schema": output_schema(("value",), ("String",))},
        {"format": "parquet", "path": tmp_path / "unused.parquet"},
    )
    assert isinstance(config.source, (CsvSource, NdjsonSource))
    reader = TextReader(source, config.source, (Column.from_config(config.source.columns[0]),))
    batches = list(reader.batches(None, None, None, 8192))
    assert [batch.height for batch in batches] == [2, 2, 1]
    assert [cell for batch in batches for cell in batch["value"]] == [value] * 5


@pytest.mark.parametrize(("dtype", "value"), [("String", '"MISSING"'), ("Int64", "42")])
@pytest.mark.parametrize("native", [False, True])
def test_csv_null_marker_collision_aborts_publication(
    tmp_path: Path, dtype: str, value: str, native: bool
) -> None:
    source, output, error = (tmp_path / name for name in ("in.ndjson", "out.csv", "errors.ndjson"))
    source.write_text(f'{{"value":{value}}}\n', encoding="utf-8")
    output.write_bytes(b"old result")
    error.write_bytes(b"old diagnostics")
    config = make_config(
        {"format": "ndjson", "path": source, "schema": output_schema(("value",), (dtype,))},
        {"format": "csv", "path": output, "overwrite": True, "null_marker": value.strip('"')},
        error=error,
    )
    pipeline = Pipeline(config)
    with pytest.raises(ValueError, match=rf"'value' \({dtype}\).*collides"):
        (pipeline.compile_native() if native else pipeline.compile()).run()
    assert output.read_bytes() == b"old result"
    assert error.read_bytes() == b"old diagnostics"
    assert set(tmp_path.iterdir()) == {source, output, error}


@pytest.mark.parametrize("native", [False, True])
def test_csv_output_reports_header_and_row_encoding_errors(tmp_path: Path, native: bool) -> None:
    source, output = tmp_path / "input.ndjson", tmp_path / "output.csv"
    output.write_bytes(b"previous result")
    sink = {"format": "csv", "path": output, "encoding": "windows-1252", "overwrite": True}
    source.write_text('{"雪":"ok"}\n', encoding="utf-8")
    source_config: dict[str, object] = {
        "format": "ndjson",
        "path": source,
        "schema": output_schema(("雪",), ("String",)),
    }
    pipeline = Pipeline(make_config(source_config, sink))
    plan = pipeline.compile_native() if native else pipeline.compile()
    with pytest.raises(UnicodeEncodeError) as header:
        plan.run()
    assert (header.value.start, header.value.end) == (0, 1)
    assert output.read_bytes() == b"previous result"

    source.write_text('{"value":"a雪😀b"}\n', encoding="utf-8")
    source_config["schema"] = output_schema(("value",), ("String",))
    pipeline = Pipeline(make_config(source_config, sink))
    plan = pipeline.compile_native() if native else pipeline.compile()
    with pytest.raises(UnicodeEncodeError) as row:
        plan.run()
    assert (row.value.start, row.value.end) == (1, 3)
    assert row.value.object == "???"
    assert output.read_bytes() == b"previous result"
    assert set(tmp_path.iterdir()) == {source, output}


@pytest.mark.parametrize(
    ("source_format", "data", "sink_format"),
    [
        ("csv", b"", "parquet"),
        ("csv", b"value\n", "ndjson"),
        ("ndjson", b"", "csv"),
        ("ndjson", b"", "parquet"),
    ],
)
def test_empty_text_with_schema(
    tmp_path: Path, source_format: str, data: bytes, sink_format: str
) -> None:
    source, output = tmp_path / "empty", tmp_path / f"out.{sink_format}"
    source.write_bytes(data)
    config = make_config(
        {"format": source_format, "path": source, "schema": output_schema(("value",), ("String",))},
        {"format": sink_format, "path": output},
        cast=True,
    )
    assert Pipeline(config).compile().run() == ExecutionReport(
        0, 0, 0, 0, {}, output.resolve(), None
    )
    if sink_format == "parquet":
        assert pl.read_parquet(output).schema == pl.Schema({"value": pl.Int64})
        assert pl.read_parquet(output).is_empty()
    elif sink_format == "csv":
        assert read_csv(output) == [["value"]]
    else:
        assert output.read_bytes() == b""


@pytest.mark.parametrize("source_format", TEXT)
def test_reject_uses_logical_source_record_index(tmp_path: Path, source_format: str) -> None:
    source, output, error = (tmp_path / name for name in ("input", "output", "errors.ndjson"))
    if source_format == "csv":
        source.write_bytes(b'label,value\r\n"first\r\nline",13\r\nbad,12x\r\nlast,-4\r\n')
    else:
        source.write_bytes(
            b'{"value":"13","label":"first\\r\\nline"}\n'
            b'{"value":"12x","label":"bad"}\n{"value":"-4","label":"last"}\n'
        )
    config = make_config(
        {
            "format": source_format,
            "path": source,
            "schema": output_schema(("label", "value"), ("String", "String")),
        },
        {"format": "ndjson", "path": output},
        cast=True,
        error=error,
    )
    assert Pipeline(config).compile().run() == ExecutionReport(
        3, 2, 1, 1, {"CAST_INVALID": 1}, output.resolve(), error.resolve()
    )
    assert read_json(output) == [
        {"label": "first\r\nline", "value": 13},
        {"label": "last", "value": -4},
    ]
    (event,) = read_json(error)
    assert (event["record_index"], event["code"], event["raw_value"]) == (1, "CAST_INVALID", "12x")


@pytest.mark.parametrize("source_format", TEXT)
@pytest.mark.parametrize("include_raw", [False, True])
def test_source_rejects_bad_fields_before_pipeline_steps(
    tmp_path: Path, source_format: str, include_raw: bool
) -> None:
    source, output, error = (tmp_path / name for name in ("input", "output", "errors.ndjson"))
    if source_format == "csv":
        source.write_bytes(
            b'id,active,value\r\n"1",true,11\r\nprivate,maybe,xx\r\n3,false,xx\r\n4,true,13\r\n'
        )
    else:
        source.write_bytes(
            b'{"id":1,"active":true,"value":"11"}\n'
            b'{"id":"private","active":"maybe","value":"xx"}\n'
            b'{"id":3,"active":false,"value":"xx"}\n{"id":4,"active":true,"value":"13"}\n'
        )
    config = make_config(
        {
            "format": source_format,
            "path": source,
            "schema": output_schema(("id", "active", "value"), ("Int64", "Boolean", "String")),
        },
        {"format": "ndjson", "path": output},
        cast=True,
        error=error,
    )
    handling = config.error_handling.model_copy(update={"include_raw_value": include_raw})
    report = Pipeline(config.model_copy(update={"error_handling": handling})).compile().run()
    assert (report.input_rows, report.output_rows, report.rejected_rows, report.error_count) == (
        4,
        2,
        2,
        3,
    )
    assert report.error_counts_by_code == {"SOURCE_VALUE_INVALID": 2, "CAST_INVALID": 1}
    assert [row["id"] for row in read_json(output)] == [1, 4]
    events = read_json(error)
    assert [(event["record_index"], event["field"], event["code"]) for event in events] == [
        (1, "id", "SOURCE_VALUE_INVALID"),
        (1, "active", "SOURCE_VALUE_INVALID"),
        (2, "value", "CAST_INVALID"),
    ]
    assert [event["raw_value"] for event in events] == (
        ["private", "maybe", "xx"] if include_raw else [None] * 3
    )


@pytest.mark.parametrize("source_format", TEXT)
def test_typed_text_prefix_and_bad_record_keep_the_same_row_order(
    tmp_path: Path, source_format: str
) -> None:
    source = tmp_path / "input"
    output = tmp_path / "output.parquet"
    error = tmp_path / "errors.ndjson"
    if source_format == "csv":
        source.write_bytes(
            b"active,day,blob\r\ntrue,1969-12-31,YQ==\r\n"
            b"false,1900-02-29,YR==\r\nfalse,2000-02-29,\r\n"
        )
    else:
        source.write_bytes(
            b'{"active":true,"day":"1969-12-31","blob":"YQ=="}\n'
            b'{"active":false,"day":"1900-02-29","blob":"YR=="}\n'
            b'{"blob":"","day":"2000-02-29","active":false}\n'
        )
    config = make_config(
        {
            "format": source_format,
            "path": source,
            "schema": output_schema(("active", "day", "blob"), ("Boolean", "Date", "Binary")),
        },
        {"format": "parquet", "path": output},
        error=error,
    )
    report = Pipeline(config).compile().run()
    assert (report.input_rows, report.output_rows, report.rejected_rows) == (3, 2, 1)
    rows = pl.read_parquet(output)
    assert tuple(rows.schema.dtypes()) == (pl.Boolean(), pl.Date(), pl.Binary())
    assert rows.rows() == [(True, date(1969, 12, 31), b"a"), (False, date(2000, 2, 29), b"")]
    events = read_json(error)
    assert [(event["record_index"], event["field"], event["code"]) for event in events] == [
        (1, "day", "SOURCE_VALUE_INVALID"),
        (1, "blob", "SOURCE_VALUE_INVALID"),
    ]


@pytest.mark.parametrize("source_format", TEXT)
def test_text_temporal_and_decimal_columns_keep_exact_storage(
    tmp_path: Path, source_format: str
) -> None:
    source, output = tmp_path / "input", tmp_path / "output.parquet"
    schema = output_schema(
        ("clock", "elapsed", "timestamp", "amount", "empty"),
        ("Time", "Duration(ns)", "Datetime(ns, Europe/Berlin)", "Decimal(38,4)", "Null"),
    )
    if source_format == "csv":
        data = (
            "clock,elapsed,timestamp,amount,empty\n"
            f"23:59:59.999999999,-1,{OFFSET_VALUE},{AMOUNT},\\N\n"
        )
    else:
        data = (
            '{"clock":"23:59:59.999999999","elapsed":-1,'
            f'"timestamp":"{OFFSET_VALUE}","amount":"{AMOUNT}","empty":null}}\n'
        )
    source.write_text(data, encoding="utf-8")
    config = make_config(
        {"format": source_format, "path": source, "schema": schema},
        {"format": "parquet", "path": output},
    )
    assert Pipeline(config).compile().run().output_rows == 1
    result = pl.read_parquet(output)
    assert tuple(result.schema.dtypes()) == (
        pl.Time(),
        pl.Duration("ns"),
        pl.Datetime("ns", "Europe/Berlin"),
        pl.Decimal(38, 4),
        pl.Null(),
    )
    assert result.select(pl.col("clock", "elapsed", "timestamp").to_physical()).row(0) == (
        86_399_999_999_999,
        -1,
        NS_VALUES[0],
    )
    assert result.select("amount", "empty").row(0) == (Decimal(AMOUNT), None)


@pytest.mark.parametrize("source_format", TEXT)
def test_text_integer_widths_preserve_bounds_through_ndjson_output(
    tmp_path: Path, source_format: str
) -> None:
    source, output, error = (
        tmp_path / name for name in ("input", "output.ndjson", "errors.ndjson")
    )
    widths = (8, 16, 32, 64, 128)
    dtypes = tuple(f"{family}{bits}" for family in ("Int", "UInt") for bits in widths)
    names = tuple(dtype.lower() for dtype in dtypes)
    zero = "-00" if source_format == "csv" else "-0"
    minimum = tuple(str(-(1 << (bits - 1))) for bits in widths) + (zero,) * len(widths)
    maximum = tuple(str((1 << (bits - 1)) - 1) for bits in widths) + tuple(
        str((1 << bits) - 1) for bits in widths
    )
    outside = ("128", *maximum[1:-1], str(1 << 128))
    records = (minimum, maximum, outside)
    if source_format == "csv":
        source.write_text("\n".join(",".join(row) for row in (names, *records)), encoding="utf-8")
    else:
        source.write_text(
            "".join(
                "{"
                + ",".join(f'"{name}":{cell}' for name, cell in zip(names, row, strict=True))
                + "}\n"
                for row in records
            ),
            encoding="utf-8",
        )
    config = make_config(
        {"format": source_format, "path": source, "schema": output_schema(names, dtypes)},
        {"format": "ndjson", "path": output},
        error=error,
    )
    report = Pipeline(config).compile().run()
    assert (report.input_rows, report.output_rows, report.rejected_rows) == (3, 2, 1)
    assert read_json(output) == [
        dict(zip(names, map(int, row), strict=True)) for row in (minimum, maximum)
    ]
    events = read_json(error)
    assert [(event["record_index"], event["field"], event["code"]) for event in events] == [
        (2, "int8", "SOURCE_VALUE_INVALID"),
        (2, "uint128", "SOURCE_VALUE_INVALID"),
    ]


@pytest.mark.parametrize("source_format", TEXT)
def test_text_floats_preserve_subnormal_values_and_reject_underflow(
    tmp_path: Path, source_format: str
) -> None:
    source, output, error = (tmp_path / name for name in ("input", "result.parquet", "error"))
    if source_format == "csv":
        data = "narrow,wide\r\n-0,-0.0\r\n8e-46,5e-324\r\n7e-46,1e-500\r\n1,2\r\n"
    else:
        data = (
            '{"narrow":-0,"wide":-0.0}\n{"narrow":8e-46,"wide":5e-324}\n'
            '{"narrow":7e-46,"wide":1e-500}\n{"narrow":1,"wide":2}\n'
        )
    source.write_bytes(data.encode())
    config = make_config(
        {
            "format": source_format,
            "path": source,
            "schema": output_schema(("narrow", "wide"), ("Float32", "Float64")),
        },
        {"format": "parquet", "path": output},
        error=error,
    )
    report = Pipeline(config).compile().run()
    assert (report.input_rows, report.output_rows, report.rejected_rows) == (4, 3, 1)
    table = pl.read_parquet(output)
    assert tuple(table.schema.dtypes()) == (pl.Float32(), pl.Float64())
    assert table.rows() == [
        (0.0, 0.0),
        (float.fromhex("0x1p-149"), float.fromhex("0x1p-1074")),
        (1.0, 2.0),
    ]
    narrow, wide = table.row(0)
    assert math.copysign(1, narrow) == (-1 if source_format == "csv" else 1)
    assert math.copysign(1, wide) == -1
    events = read_json(error)
    assert [(event["record_index"], event["field"], event["code"]) for event in events] == [
        (2, "narrow", "SOURCE_VALUE_INVALID"),
        (2, "wide", "SOURCE_VALUE_INVALID"),
    ]


def test_diagnostic_value_policies_cover_source_and_plugin_rejects(tmp_path: Path) -> None:
    source, output, error = (tmp_path / name for name in ("input", "output", "errors.ndjson"))
    source.write_bytes(
        b'{"masked":"private","value":"bad"}\n'
        b'{"masked":7,"value":true,"excluded":"private literal"}\n'
        b'{"masked":"ok","value":"4"}\n'
    )
    config = PipelineConfig.model_validate(
        {
            "schema_version": 1,
            "source": {
                "format": "ndjson",
                "path": source,
                "schema": output_schema(
                    ("masked", "value", "excluded"), ("String", "String", "Int64")
                ),
            },
            "steps": [CAST],
            "sink": {"format": "parquet", "path": output},
            "error_handling": {
                "action": "reject_row",
                "include_raw_value": True,
                "sink": {"format": "ndjson", "path": error},
                "raw_value_rules": [
                    {"field": "masked", "action": "mask"},
                    {"field": "value", "action": "pseudonymize", "domain": "review"},
                    {"field": "excluded", "action": "exclude"},
                ],
            },
        }
    )
    with pytest.raises(ValueError, match="runtime key"):
        Pipeline(config).compile()
    key = bytes(32)
    Pipeline(config, diagnostic_key=key).compile().run()
    events = read_json(error)
    prefix = b"chooong.datamorph/diagnostics/v1\0review\0value\0"
    assert [event["raw_value"] for event in events] == [
        "***",
        hmac.digest(key, prefix + b"True", "sha256").hex(),
        None,
        hmac.digest(key, prefix + b"bad", "sha256").hex(),
    ]
    assert b"private literal" not in error.read_bytes()


def test_source_rejects_are_counted_separately_from_duplicate_removal(tmp_path: Path) -> None:
    source, output = tmp_path / "input.csv", tmp_path / "output.ndjson"
    source.write_text("key,value\nA,1\nB,bad\nA,3\nC,4\n", encoding="utf-8")
    config = PipelineConfig.model_validate(
        {
            "schema_version": 1,
            "source": {
                "format": "csv",
                "path": source,
                "max_rows": 4,
                "schema": output_schema(("key", "value"), ("String", "Int64")),
            },
            "steps": [
                {
                    "id": "keep_latest",
                    "plugin": "records.deduplicate",
                    "params": {"columns": ["key"], "keep": "last"},
                }
            ],
            "sink": {"format": "ndjson", "path": output},
            "error_handling": {"action": "reject_row"},
        }
    )
    report = Pipeline(config).compile().run()
    assert report == ExecutionReport(4, 2, 1, 1, {"SOURCE_VALUE_INVALID": 1}, output, None, 1)
    assert read_json(output) == [{"key": "A", "value": 3}, {"key": "C", "value": 4}]


@pytest.mark.parametrize(
    ("source_format", "late", "message", "code"),
    [
        (
            "csv",
            b'"unclosed',
            "CSV record 8201: unterminated quoted field",
            SourceErrorCode.STRUCTURE_INVALID,
        ),
        (
            "csv",
            b"42,extra\n",
            "CSV record 8201: expected 1 fields, found 2",
            SourceErrorCode.STRUCTURE_INVALID,
        ),
        ("csv", b"\xff\n", "CSV source .* invalid UTF-8", SourceErrorCode.STRUCTURE_INVALID),
        (
            "csv",
            b'"\n' + b"rest\n" * 32,
            "CSV record 8201:.*48 bytes",
            SourceErrorCode.RESOURCE_LIMIT,
        ),
        (
            "ndjson",
            b'{"value":',
            "NDJSON record 8201: Expecting value",
            SourceErrorCode.STRUCTURE_INVALID,
        ),
        (
            "ndjson",
            b'{"value":"\xff"}\n',
            "NDJSON record 8201: invalid UTF-8",
            SourceErrorCode.STRUCTURE_INVALID,
        ),
        (
            "ndjson",
            b'{"value":"' + b"x" * 80 + b'"}',
            "NDJSON record 8201:.*48 bytes",
            SourceErrorCode.RESOURCE_LIMIT,
        ),
    ],
)
@pytest.mark.parametrize("native", [False, True])
@pytest.mark.parametrize("reject", [False, True])
def test_late_text_failure_keeps_both_targets(
    tmp_path: Path,
    source_format: str,
    late: bytes,
    message: str,
    code: SourceErrorCode,
    native: bool,
    reject: bool,
) -> None:
    source, output, error = (tmp_path / name for name in ("input", "result", "errors.ndjson"))
    if source_format == "csv":
        source.write_bytes(b"value\n" + b"41\n" * 8_200 + late)
    else:
        source.write_bytes(b'{"value":"41"}\n' * 8_200 + late)
    output.write_bytes(b"old result")
    error.write_bytes(b"old diagnostics")
    config = make_config(
        {
            "format": source_format,
            "path": source,
            "schema": output_schema(("value",), ("String",)),
        },
        {"format": "csv", "path": output, "overwrite": True},
        cast=True,
        error=error if reject else None,
        max_record_bytes=48,
    )
    pipeline = Pipeline(config)
    plan = pipeline.compile_native() if native else pipeline.compile()
    with pytest.raises(SourceRecordError, match=message) as failure:
        plan.run()
    assert isinstance(failure.value, ComputeError)
    assert failure.value.code is code
    assert failure.value.record_index == 8200
    assert failure.value.field is None
    assert output.read_bytes() == b"old result"
    assert error.read_bytes() == b"old diagnostics"
    assert set(tmp_path.iterdir()) == {source, output, error}


@pytest.mark.parametrize("extra_byte", [0, 1])
@pytest.mark.parametrize("native", [False, True])
def test_csv_multiline_record_byte_boundary(tmp_path: Path, extra_byte: int, native: bool) -> None:
    source, output = tmp_path / "input.csv", tmp_path / "output.parquet"
    header = "\ufeffvalue\r\n".encode()
    prefix = "München"
    # Put the first CRLF inside a quoted field across the source's 64 KiB read boundary.
    padding = "x" * (64 * 1024 - len(header) - len(f'"{prefix}\r'.encode()))
    value = f'{prefix}{padding}\r\n"quoted"\n雪\rlast'
    escaped = value.replace('"', '""')
    row = f'"{escaped}"\r\n'.encode()
    limit = len(row) - extra_byte
    source.write_bytes(header + row + b"next\r")
    config = make_config(
        {"format": "csv", "path": source, "schema": output_schema(("value",), ("String",))},
        {"format": "parquet", "path": output},
        max_record_bytes=limit,
    )
    pipeline = Pipeline(config)
    plan = pipeline.compile_native() if native else pipeline.compile()
    if extra_byte:
        with pytest.raises(ComputeError, match=rf"CSV record 1:.*{limit} bytes"):
            plan.run()
        return
    assert plan.run().output_rows == 2
    assert pl.read_parquet(output)["value"].to_list() == [value, "next"]


@pytest.mark.parametrize("expand", [False, True])
@pytest.mark.parametrize("native", [False, True])
def test_csv_output_record_byte_limit(tmp_path: Path, expand: bool, native: bool) -> None:
    source, output, error = (tmp_path / name for name in ("in.csv", "out.csv", "errors.ndjson"))
    value = '雪"quoted"\r\n' + "x" * 24
    encoded = ('"' + value.replace('"', '""') + '"\r\n').encode()
    limit = len(encoded)
    data = b"x" * (limit - 1) + b"\n" if expand else encoded
    source.write_bytes(b"value\nfirst\n" + data)
    output.write_bytes(b"old result")
    error.write_bytes(b"old diagnostics")
    options: dict[str, object] = {
        "format": "csv",
        "path": source,
        "schema": output_schema(("value",), ("String",)),
    }
    config = make_config(
        options,
        {"format": "csv", "path": output, "overwrite": True},
        error=error,
        max_record_bytes=limit,
    )
    pipeline = Pipeline(config)
    plan = pipeline.compile_native() if native else pipeline.compile()
    if expand:
        with pytest.raises(ValueError, match=rf"CSV output record 2:.*{limit} bytes"):
            plan.run()
        assert output.read_bytes() == b"old result"
        assert error.read_bytes() == b"old diagnostics"
        assert set(tmp_path.iterdir()) == {source, output, error}
        return
    assert plan.run().output_rows == 2
    assert output.read_bytes() == b'"value"\r\n"first"\r\n' + encoded
    options["path"] = output
    result = tmp_path / "roundtrip.parquet"
    roundtrip = Pipeline(make_config(options, {"format": "parquet", "path": result})).compile()
    assert roundtrip.run().output_rows == 2
    assert pl.read_parquet(result)["value"].to_list() == ["first", value]


@pytest.mark.parametrize("expand", [False, True])
@pytest.mark.parametrize("native", [False, True])
def test_ndjson_output_record_byte_limit(tmp_path: Path, expand: bool, native: bool) -> None:
    source, output, error = (tmp_path / name for name in ("in.csv", "out.ndjson", "errors.ndjson"))
    value = '雪"quoted"\r\n' + "\t" * (16 + expand)
    encoded = (
        json.dumps({"value": value}, ensure_ascii=False, separators=(",", ":")) + "\n"
    ).encode()
    limit = len(encoded) - 2 * expand
    data = ('"' + value.replace('"', '""') + '"\r\n').encode()
    assert len(data) <= limit
    source.write_bytes(b"value\nfirst\n" + data)
    output.write_bytes(b"old result")
    error.write_bytes(b"old diagnostics")
    options: dict[str, object] = {
        "format": "csv",
        "path": source,
        "schema": output_schema(("value",), ("String",)),
    }
    config = make_config(
        options,
        {"format": "ndjson", "path": output, "overwrite": True},
        error=error,
        max_record_bytes=limit,
    )
    pipeline = Pipeline(config)
    plan = pipeline.compile_native() if native else pipeline.compile()
    if expand:
        with pytest.raises(OSError, match=rf"NDJSON output record 2:.*{limit} bytes"):
            plan.run()
        assert output.read_bytes() == b"old result"
        assert error.read_bytes() == b"old diagnostics"
        assert set(tmp_path.iterdir()) == {source, output, error}
        return
    assert plan.run().output_rows == 2
    assert output.read_bytes() == b'{"value":"first"}\n' + encoded
    options.update(format="ndjson", path=output)
    result = tmp_path / "roundtrip.parquet"
    roundtrip = Pipeline(make_config(options, {"format": "parquet", "path": result})).compile()
    assert roundtrip.run().output_rows == 2
    assert pl.read_parquet(result)["value"].to_list() == ["first", value]


def test_ndjson_sink_preserves_float16_spelling_from_parquet(tmp_path: Path) -> None:
    source, output = tmp_path / "input.parquet", tmp_path / "output.ndjson"
    pl.DataFrame({"half": pl.Series([1.25, -0.0, None], dtype=pl.Float16)}).write_parquet(source)
    config = make_config(
        {"format": "parquet", "path": source}, {"format": "ndjson", "path": output}
    )
    assert Pipeline(config).compile().run().output_rows == 3
    assert output.read_bytes() == b'{"half":1.25}\n{"half":-0.0}\n{"half":null}\n'


@pytest.mark.parametrize("reject", [False, True])
def test_text_to_parquet_across_different_row_group_widths(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, reject: bool
) -> None:
    source, output = tmp_path / "input.ndjson", tmp_path / "result.parquet"
    payloads = ["first", "wide" * 24, None, "tail" * 11, "last"]
    options: dict[str, object] = {
        "format": "ndjson",
        "path": source,
        "schema": output_schema(("value", "payload"), ("String", "String")),
    }
    data = [{"value": str(i), "payload": value} for i, value in enumerate(payloads)]
    source.write_text("".join(json.dumps(record) + "\n" for record in data), encoding="utf-8")
    monkeypatch.setattr(parquet, "ROW_GROUP_BYTES", 48)
    error = tmp_path / "errors.ndjson" if reject else None
    plan = Pipeline(
        make_config(options, {"format": "parquet", "path": output}, cast=True, error=error)
    )
    assert plan.compile().run().output_rows == len(payloads)
    result = pl.scan_parquet(output)
    assert result.collect()["payload"].to_list() == payloads
    assert result.filter(pl.col("value") >= 3).collect()["payload"].to_list() == payloads[3:]


@pytest.mark.parametrize("sink_format", TEXT)
def test_text_abort_reports_plugin_issue(tmp_path: Path, sink_format: str) -> None:
    source, output = tmp_path / "input.ndjson", tmp_path / "result"
    source.write_bytes(b'{"value":"12"}\n{"value":"12x"}\n')
    config = make_config(
        {
            "format": "ndjson",
            "path": source,
            "schema": output_schema(("value",), ("String",)),
        },
        {"format": sink_format, "path": output},
        cast=True,
    )
    with pytest.raises(PipelineAbort) as error:
        Pipeline(config).compile().run()
    assert (error.value.code, error.value.step_id, error.value.field) == (
        "CAST_INVALID",
        "parse",
        "value",
    )
    assert set(tmp_path.iterdir()) == {source}


@pytest.mark.parametrize(
    ("source_format", "data", "message"),
    [
        ("csv", b'value\nun"quoted\n', "record 1: unexpected quote"),
        ("csv", b'value\n"quoted" text\n', "record 1: unexpected quote"),
        ("csv", b"other\n42\n", "header must match"),
        ("ndjson", b'{"value":null,"value":null}\n', "duplicate key"),
        ("ndjson", b'{"unknown":null}\n', "unknown key"),
        ("ndjson", b"[]\n", "expected one JSON object"),
        ("ndjson", b'{"value":NaN}\n', "NaN is not valid JSON"),
        ("ndjson", b'{"value":"\\ud800"}\n', "'value' \\(String\\): expected a string"),
    ],
)
@pytest.mark.parametrize("native", [False, True])
def test_text_reader_rejects_ambiguous_or_invalid_input(
    tmp_path: Path, source_format: str, data: bytes, message: str, native: bool
) -> None:
    source, output = tmp_path / "input", tmp_path / "out.parquet"
    source.write_bytes(data)
    config = make_config(
        {"format": source_format, "path": source, "schema": output_schema(("value",), ("String",))},
        {"format": "parquet", "path": output},
    )
    pipeline = Pipeline(config)
    with pytest.raises(ComputeError, match=message):
        (pipeline.compile_native() if native else pipeline.compile()).run()
    assert not output.exists()


@pytest.mark.parametrize(
    ("dtype", "value"),
    [
        ("Decimal(5,2)", '"1.234"'),
        ("Decimal(5,2)", '"1000.00"'),
        ("Decimal(5,2)", "1.25"),
        ("Int8", "128"),
        ("Int8", "true"),
        ("Boolean", '"false"'),
        ("Null", "0"),
        ("Datetime(ms, UTC)", '"2024-07-01T10:00:00.123001Z"'),
        ("Datetime(ns, UTC)", '"9999-12-31T23:59:59.123456789Z"'),
    ],
)
@pytest.mark.parametrize("native", [False, True])
def test_typed_text_input_rejects_lossy_conversion(
    tmp_path: Path, dtype: str, value: str, native: bool
) -> None:
    source, output = tmp_path / "input.ndjson", tmp_path / "out.parquet"
    source.write_text(f'{{"value":{value}}}\n', encoding="utf-8")
    config = make_config(
        {"format": "ndjson", "path": source, "schema": output_schema(("value",), (dtype,))},
        {"format": "parquet", "path": output},
    )
    pipeline = Pipeline(config)
    with pytest.raises(SourceRecordError, match=r"record 1, column 'value' \(") as failure:
        (pipeline.compile_native() if native else pipeline.compile()).run()
    assert failure.value.code is SourceErrorCode.VALUE_INVALID
    assert failure.value.record_index == 0
    assert failure.value.field == "value"
    assert isinstance(failure.value.__cause__, ComputeError)
    assert not output.exists()


@pytest.mark.parametrize("dtype", ["Decimal(76,28)", "Float16", "Datetime(us, Not/AZone)"])
@pytest.mark.parametrize("native", [False, True])
def test_unsupported_text_schema_fails_at_compile(tmp_path: Path, dtype: str, native: bool) -> None:
    source = tmp_path / "input.ndjson"
    source.touch()
    config = make_config(
        {"format": "ndjson", "path": source, "schema": output_schema(("value",), (dtype,))},
        {"format": "parquet", "path": tmp_path / "out.parquet"},
    )
    pipeline = Pipeline(config)
    with pytest.raises(ValueError, match="column 'value': unsupported text type"):
        pipeline.compile_native() if native else pipeline.compile()


@pytest.mark.parametrize("options", [{"delimiter": '"'}, {"null_marker": ","}, {"null_marker": ""}])
def test_invalid_csv_dialect(tmp_path: Path, options: dict[str, str]) -> None:
    with pytest.raises(ValidationError, match="delimiter|null_marker|null marker"):
        make_config(
            {"format": "parquet", "path": tmp_path / "in.parquet"},
            {"format": "csv", "path": tmp_path / "out.csv", **options},
        )


def test_parquet_and_ndjson_preserve_nested_values_with_explicit_csv_mode(tmp_path: Path) -> None:
    source, output = tmp_path / "input.parquet", tmp_path / "output"
    dtype = pl.List(pl.Struct({"reference": pl.String, "amount": pl.Decimal(38, 4)}))
    table = pl.Series(
        "values", [[{"reference": "order", "amount": Decimal(AMOUNT)}], None], dtype=dtype
    ).to_frame()
    table.write_parquet(source)
    config = make_config(
        {"format": "parquet", "path": source}, {"format": "parquet", "path": output}
    )
    assert Pipeline(config).compile().run().output_rows == 2
    actual = pl.read_parquet(output)
    assert actual.schema == table.schema
    assert actual.equals(table)

    for target_format in TEXT:
        sink_options: dict[str, object] = {
            "format": target_format,
            "path": tmp_path / target_format,
        }
        if target_format == "csv":
            with pytest.raises(ValueError, match=r"output column 'values': unsupported type List"):
                Pipeline(make_config({"format": "parquet", "path": source}, sink_options)).compile()
            sink_options["nested"] = "json"
        text_report = (
            Pipeline(make_config({"format": "parquet", "path": source}, sink_options))
            .compile()
            .run()
        )
        text_source: dict[str, object] = {
            "format": target_format,
            "path": text_report.output_file,
            "schema": output_schema(
                ("values",), ('List(Struct({"reference":"String","amount":"Decimal(38,4)"}))',)
            ),
        }
        if target_format == "csv":
            text_source["nested"] = "json"
        roundtrip = (
            Pipeline(
                make_config(
                    text_source,
                    {"format": "parquet", "path": tmp_path / f"{target_format}.parquet"},
                )
            )
            .compile()
            .run()
        )
        actual = pl.read_parquet(roundtrip.output_file)
        assert actual.schema == table.schema
        assert actual.equals(table)


@pytest.mark.parametrize("source_format", TEXT)
def test_nested_json_preserves_numbers_and_escaped_keys(tmp_path: Path, source_format: str) -> None:
    source, output = tmp_path / "input", tmp_path / "output.parquet"
    maximum = 2**128 - 1
    value = rf'{{"ratio":5e-324,"\u0069d":{maximum},"flag":true}}'
    if source_format == "csv":
        with source.open("w", encoding="utf-8", newline="") as stream:
            csv.writer(stream).writerows([["value"], [value]])
    else:
        source.write_text(f'{{"value":{value}}}\n', encoding="utf-8")
    config = make_config(
        {
            "format": source_format,
            "path": source,
            "schema": output_schema(
                ("value",), ('Struct({"id":"UInt128","ratio":"Float64","flag":"Boolean"})',)
            ),
            **({"nested": "json"} if source_format == "csv" else {}),
        },
        {"format": "parquet", "path": output, "wide_integers": "string"},
    )
    assert Pipeline(config).compile().run().output_rows == 1
    assert pl.read_parquet(output).rows() == [
        ({"id": str(maximum), "ratio": float.fromhex("0x1p-1074"), "flag": True},)
    ]


@pytest.mark.parametrize("source_format", TEXT)
def test_nested_json_preserves_null_array_and_diagnostic_position(
    tmp_path: Path, source_format: str
) -> None:
    source, output, errors = tmp_path / "input", tmp_path / "output", tmp_path / "errors"
    payloads = [
        '{"counts":[0,null],"labels":[]}',
        "null",
        '{"counts":[1],"labels":["wrong width"]}',
        '{"counts":null,"labels":[null,""]}',
    ]
    options: dict[str, object]
    if source_format == "csv":
        with source.open("w", encoding="utf-8-sig", newline="") as stream:
            csv.writer(stream).writerows([["value"], *([payload] for payload in payloads)])
        options = {"nested": "json"}
    else:
        source.write_text(
            "".join(f'{{"value":{payload}}}\n' for payload in payloads), encoding="utf-8-sig"
        )
        options = {"missing_fields": "error"}

    config = make_config(
        {
            "format": source_format,
            "path": source,
            "schema": output_schema(
                ("value",), ('Struct({"counts":"Array(Int8,2)","labels":"List(String)"})',)
            ),
            **options,
        },
        {"format": "ndjson", "path": output},
        error=errors,
        include_raw_value=False,
    )
    report = Pipeline(config).compile().run()
    assert (report.input_rows, report.output_rows, report.rejected_rows) == (4, 3, 1)
    assert read_json(output) == [
        {"value": {"counts": [0, None], "labels": []}},
        {"value": None},
        {"value": {"counts": None, "labels": [None, ""]}},
    ]
    [event] = read_json(errors)
    assert event["raw_value"] is None
    assert (event["record_index"], event["field"], event["code"]) == (
        2,
        "value",
        SourceErrorCode.VALUE_INVALID,
    )


@pytest.mark.parametrize(
    ("native", "zone", "canonical"),
    [(False, "UTC", "UTC"), (True, "UTC", "UTC"), (True, "+01:00", "Etc/GMT-1")],
)
def test_ndjson_preserves_nanosecond_timestamp_range(
    tmp_path: Path, native: bool, zone: str, canonical: str
) -> None:
    source = tmp_path / "input.ndjson"
    source.write_text(
        '{"value":"1677-09-21T00:12:43.145224192Z"}\n{"value":"2262-04-11T23:47:16.854775807Z"}\n',
        encoding="utf-8",
    )
    config = make_config(
        {
            "format": "ndjson",
            "path": source,
            "schema": output_schema(("value",), (f"Datetime(ns,{zone})",)),
        },
        {"format": "parquet", "path": tmp_path / "out.parquet"},
    )
    pipeline = Pipeline(config)
    report = (pipeline.compile_native() if native else pipeline.compile()).run()
    result = pl.read_parquet(report.output_file)
    assert result.schema["value"] == pl.Datetime("ns", canonical)
    assert result["value"].cast(pl.Int64).to_list() == [-(2**63), 2**63 - 1]


@pytest.mark.parametrize("native", [False, True])
def test_text_timestamp_outside_iso_year_range(tmp_path: Path, native: bool) -> None:
    source, output = tmp_path / "input.parquet", tmp_path / "output.ndjson"
    dtype = pl.Datetime("us", "UTC")
    pl.Series("when", [2**63 - 1], dtype=pl.Int64).cast(dtype).to_frame().write_parquet(source)
    config = make_config(
        {"format": "parquet", "path": source}, {"format": "ndjson", "path": output}
    )
    pipeline = Pipeline(config)
    with pytest.raises(ValueError, match=r"'when'.*timestamp is outside UTC years"):
        (pipeline.compile_native() if native else pipeline.compile()).run()
    assert not output.exists()


def test_datasift_flat_ndjson(tmp_path: Path) -> None:
    source, output = FIXTURES / "datasift-flat.ndjson", tmp_path / "out.parquet"
    config = make_config(
        {
            "format": "ndjson",
            "path": source,
            "schema": output_schema(("ID", "Amount", "Country"), ("String", "String", "String")),
        },
        {"format": "parquet", "path": output},
    )
    assert Pipeline(config).compile().run().output_rows == 2
    assert pl.read_parquet(output).to_dicts() == [
        {"ID": "1", "Amount": "1234,56", "Country": "DE"},
        {"ID": "2", "Amount": "12,00", "Country": "FR"},
    ]


def test_datasift_decimal256_envelope_fails_at_compile(tmp_path: Path) -> None:
    source, output = FIXTURES / "datasift-envelope.parquet", tmp_path / "out.parquet"
    config = make_config(
        {"format": "parquet", "path": source}, {"format": "parquet", "path": output}
    )
    with pytest.raises(
        ValueError, match=r"'values\[\]\.decimal': unsupported Parquet type Decimal\(.*76.*28"
    ):
        Pipeline(config).compile()
    assert not output.exists()


@pytest.mark.parametrize("native", [False, True])
def test_ndjson_bom_missing_field_and_source_expectations(tmp_path: Path, native: bool) -> None:
    source = tmp_path / "input.ndjson"
    source.write_bytes(b'\xef\xbb\xbf{"value":null}\n{}\n{"value":"2024-02-29","extra":true}\n')
    output, errors = tmp_path / "output.parquet", tmp_path / "errors.ndjson"
    digest = hashlib.sha256(source.read_bytes()).hexdigest()
    options: dict[str, object] = {
        "format": "ndjson",
        "path": source,
        "schema": output_schema(("value",), ("Date",)),
        "missing_fields": "error",
        "unknown_fields": "ignore",
        "min_rows": 3,
        "max_rows": 3,
        "sha256": digest,
    }
    sink: dict[str, object] = {"format": "parquet", "path": output, "overwrite": True}
    config = make_config(options, sink, error=errors)
    pipeline = Pipeline(config)
    report = (pipeline.compile_native() if native else pipeline.compile()).run()
    assert (report.input_rows, report.output_rows, report.rejected_rows) == (3, 2, 1)
    assert pl.read_parquet(output)["value"].to_list() == [None, date(2024, 2, 29)]
    assert read_json(errors)[0]["record_index"] == 1
    old = output.read_bytes()
    options["sha256"] = "0" * 64
    pipeline = Pipeline(make_config(options, sink))
    plan = pipeline.compile_native() if native else pipeline.compile()
    with pytest.raises(SourceError, match="sha256"):
        plan.run()
    assert output.read_bytes() == old


@pytest.mark.parametrize(
    ("bounds", "failure", "message"),
    [
        ({"min_rows": 2}, SourceError, "source has 1 rows, below min_rows=2"),
        ({"max_rows": 0}, ResourceLimitError, "source rows exceeds the budget of 0"),
    ],
)
def test_parquet_row_bounds_fail_at_run_before_publishing(
    tmp_path: Path, bounds: dict[str, int], failure: type[Exception], message: str
) -> None:
    source, output = tmp_path / "input.parquet", tmp_path / "output.ndjson"
    pl.DataFrame({"value": [1]}).write_parquet(source)
    output.write_bytes(b'{"value":42}\n')
    config = make_config(
        {"format": "parquet", "path": source, **bounds},
        {"format": "ndjson", "path": output, "overwrite": True},
    )
    plan = Pipeline(config).compile()
    with pytest.raises(failure, match=message):
        plan.run()
    assert output.read_bytes() == b'{"value":42}\n'


def test_csv_windows1252_roundtrip_and_utf8_bom(tmp_path: Path) -> None:
    source = tmp_path / "legacy.csv"
    source.write_bytes(b'value;ratio\r"R\xe9gion \x80";1.25\r')
    middle, output = tmp_path / "utf8.csv", tmp_path / "typed.parquet"
    text_schema = output_schema(("value", "ratio"), ("String", "Float32"))
    config = make_config(
        {
            "format": "csv",
            "path": source,
            "schema": text_schema,
            "encoding": "windows-1252",
            "delimiter": ";",
        },
        {"format": "csv", "path": middle, "bom": True},
    )
    Pipeline(config).compile().run()
    assert middle.read_bytes().startswith(b"\xef\xbb\xbf")
    back = make_config(
        {"format": "csv", "path": middle, "schema": text_schema},
        {"format": "parquet", "path": output},
    )
    Pipeline(back).compile().run()
    assert pl.read_parquet(output).row(0) == ("Région €", 1.25)

    encoded = tmp_path / "windows-1252.csv"
    legacy = make_config(
        {"format": "parquet", "path": output},
        {"format": "csv", "path": encoded, "encoding": "windows-1252", "delimiter": ";"},
    )
    Pipeline(legacy).compile().run()
    assert encoded.read_bytes() == b'"value";"ratio"\r\n"R\xe9gion \x80";"1.25"\r\n'


def test_output_budget_leaves_previous_result_in_place(tmp_path: Path) -> None:
    source, output = tmp_path / "input.ndjson", tmp_path / "result.ndjson"
    source.write_text('{"value":"abcdef"}\n', encoding="utf-8")
    output.write_bytes(b"prior result")
    cfg = PipelineConfig.model_validate(
        {
            "schema_version": 1,
            "source": {
                "format": "ndjson",
                "path": source,
                "schema": output_schema(("value",), ("String",)),
            },
            "sink": {"format": "ndjson", "path": output, "overwrite": True},
            "steps": [],
            "execution": {"budgets": {"max_output_bytes": 4}},
        }
    )
    with pytest.raises(ResourceLimitError, match="serialized output bytes"):
        Pipeline(cfg).compile().run()
    assert output.read_bytes() == b"prior result"
    assert not list(tmp_path.glob(".datamorph-run-*"))


@pytest.mark.parametrize(
    ("budget", "maximum", "message"),
    [
        ("max_scratch_bytes", 1, "checkpoint and fragment bytes"),
        ("max_errors", 0, "diagnostic event count"),
        ("max_output_bytes", 14, "serialized output bytes"),
    ],
)
def test_reject_budgets_leave_data_and_diagnostics_in_place(
    tmp_path: Path, budget: str, maximum: int, message: str
) -> None:
    source, output, error = (tmp_path / name for name in ("input", "output", "errors.ndjson"))
    source.write_text('{"id":1}\n{"id":"bad"}\n', encoding="utf-8")
    output.write_bytes(b"previous result")
    error.write_bytes(b"previous diagnostics")
    config = PipelineConfig.model_validate(
        {
            "schema_version": 1,
            "source": {
                "format": "ndjson",
                "path": source,
                "schema": output_schema(("id",), ("UInt64",)),
            },
            "sink": {"format": "ndjson", "path": output, "overwrite": True},
            "steps": [],
            "execution": {"budgets": {budget: maximum, "max_record_bytes": 16}},
            "error_handling": {
                "action": "reject_row",
                "sink": {"format": "ndjson", "path": error, "overwrite": True},
            },
        }
    )
    pipeline = Pipeline(config)
    plan = pipeline.build_plan() if budget == "max_scratch_bytes" else pipeline.compile()
    with pytest.raises(ResourceLimitError, match=f"{message} exceeds the budget of {maximum}"):
        plan.run()
    assert output.read_bytes() == b"previous result"
    assert error.read_bytes() == b"previous diagnostics"
    assert set(tmp_path.iterdir()) == {source, output, error}


@pytest.mark.parametrize(("native", "scratch_limit"), [(False, 4096), (True, 1)])
def test_text_reject_streams_result_with_small_scratch_budget(
    tmp_path: Path, native: bool, scratch_limit: int
) -> None:
    source, output, error = (tmp_path / name for name in ("input", "output", "errors.ndjson"))
    payloads = [hashlib.shake_256(str(i).encode()).hexdigest(256) for i in range(128)]
    with source.open("w", encoding="utf-8") as file:
        for i, payload in enumerate(payloads):
            file.write(json.dumps({"id": "invalid" if i == 64 else i, "value": payload}) + "\n")
    config = PipelineConfig.model_validate(
        {
            "schema_version": 1,
            "source": {
                "format": "ndjson",
                "path": source,
                "schema": output_schema(("id", "value"), ("UInt64", "String")),
            },
            "sink": {"format": "ndjson", "path": output},
            "steps": [],
            "execution": {"budgets": {"max_scratch_bytes": scratch_limit, "max_batch_rows": 32}},
            "error_handling": {
                "action": "reject_row",
                "sink": {"format": "ndjson", "path": error},
            },
        }
    )
    pipeline = Pipeline(config)
    plan = pipeline.compile() if native else pipeline.build_plan()
    assert ("Mode: native Rust" in plan.explain()) == native
    report = plan.run()
    assert report.output_file.samefile(output)
    assert report.error_file is not None
    assert report.error_file.samefile(error)
    assert report == ExecutionReport(
        128, 127, 1, 1, {"SOURCE_VALUE_INVALID": 1}, report.output_file, report.error_file
    )
    assert read_json(output) == [
        {"id": i, "value": payload} for i, payload in enumerate(payloads) if i != 64
    ]
    assert [(event["record_index"], event["field"]) for event in read_json(error)] == [(64, "id")]


@pytest.mark.parametrize(
    ("unused", "budget", "limit"), [("0", "max_json_nodes", 3), ("[]", "max_json_depth", 1)]
)
@pytest.mark.parametrize("native", [False, True])
def test_ndjson_structure_budget_applies_before_ignoring_unknown_fields(
    tmp_path: Path, unused: str, budget: str, limit: int, native: bool
) -> None:
    source, output = tmp_path / "input.ndjson", tmp_path / "output.ndjson"
    source.write_text(
        '{"value":"ok","unused":' + unused + '}\n{"value":"ok","unused":[0]}\n', encoding="utf-8"
    )
    config = PipelineConfig.model_validate(
        {
            "schema_version": 1,
            "source": {
                "format": "ndjson",
                "path": source,
                "schema": output_schema(("value",), ("String",)),
                "unknown_fields": "ignore",
            },
            "sink": {"format": "ndjson", "path": output},
            "steps": [],
            "execution": {"budgets": {budget: limit}},
        }
    )
    pipeline = Pipeline(config)
    with pytest.raises(SourceRecordError, match="depth or node budget") as error:
        (pipeline.compile_native() if native else pipeline.compile()).run()
    assert error.value.code is SourceErrorCode.RESOURCE_LIMIT
    assert error.value.record_index == 1
    assert not output.exists()


@pytest.mark.parametrize("native", [False, True])
def test_plugin_parameter_budget_counts_root_and_parameter_values(
    tmp_path: Path, native: bool
) -> None:
    source, output = tmp_path / "input", tmp_path / "output"
    source.write_text('{"value":"7"}\n', encoding="utf-8")
    raw: dict[str, object] = {
        "schema_version": 1,
        "source": {
            "format": "ndjson",
            "path": source,
            "schema": output_schema(("value",), ("String",)),
        },
        "sink": {"format": "ndjson", "path": output},
        "steps": [CAST],
        "execution": {"budgets": {"max_parameter_items": 2}},
    }
    pipeline = Pipeline(PipelineConfig.model_validate(raw))
    with pytest.raises(ResourceLimitError, match="plugin parameters exceed"):
        pipeline.compile_native() if native else pipeline.compile()
    assert not output.exists()

    raw["execution"] = {"budgets": {"max_parameter_items": 3, "max_json_depth": 10**30}}
    pipeline = Pipeline(PipelineConfig.model_validate(raw))
    (pipeline.compile_native() if native else pipeline.compile()).run()
    assert read_json(output) == [{"value": 7}]


@pytest.mark.parametrize("native", [False, True])
def test_ndjson_decodes_escaped_keys_before_checking_duplicates(
    tmp_path: Path, native: bool
) -> None:
    source, output = tmp_path / "input.ndjson", tmp_path / "result.ndjson"
    output.write_bytes(b"previous result")
    header = '{"count\\u0022":7,"v\\u0061lue":"one\\n\\ud83d\\ude00"}\n'
    source.write_text(header + '{"value":"first","valu\\u0065":"duplicate"}\n', encoding="utf-8")
    config = make_config(
        {
            "format": "ndjson",
            "path": source,
            "schema": output_schema(("value", 'count"'), ("String", "UInt64")),
        },
        {"format": "ndjson", "path": output, "overwrite": True},
    )
    pipeline = Pipeline(config)
    with pytest.raises(SourceRecordError, match="duplicate key") as error:
        (pipeline.compile_native() if native else pipeline.compile()).run()
    assert error.value.code is SourceErrorCode.STRUCTURE_INVALID
    assert error.value.record_index == 1
    assert output.read_bytes() == b"previous result"

    source.write_text(header, encoding="utf-8")
    assert Pipeline(config).compile().run().output_rows == 1
    assert read_json(output) == [{"value": "one\n😀", 'count"': 7}]


@pytest.mark.parametrize(
    ("format", "content"),
    [
        ("csv", 'id,value\r\n1,plain\r\n2,"line\r\n""two"""\r\n3,\r\n'),
        (
            "ndjson",
            '{"id":1,"value":"plain"}\n{"value":"line\\r\\n\\"two\\"","id":2}\n'
            '{"id":3,"value":""}\n',
        ),
    ],
)
def test_text_reader_preserves_rows_across_parser_handoff(
    tmp_path: Path, format: str, content: str
) -> None:
    source, output = tmp_path / "input", tmp_path / "output.ndjson"
    source.write_bytes(content.encode())
    config = make_config(
        {
            "format": format,
            "path": source,
            "schema": output_schema(("id", "value"), ("UInt64", "String")),
            "max_rows": 3,
        },
        {"format": "ndjson", "path": output},
    )
    report = Pipeline(config).compile().run()
    assert report.input_rows == report.output_rows == 3
    assert read_json(output) == [
        {"id": 1, "value": "plain"},
        {"id": 2, "value": 'line\r\n"two"'},
        {"id": 3, "value": ""},
    ]
