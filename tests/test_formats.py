"""Public format contracts and cross-format streaming regression tests."""

from __future__ import annotations

import csv
import hmac
import json
from decimal import Decimal
from pathlib import Path
from typing import Final

import polars as pl
import pytest
from polars.exceptions import ComputeError
from pydantic import ValidationError

from chooong.datamorph import (
    ExecutionReport,
    Pipeline,
    PipelineAbort,
    PipelineConfig,
    SourceErrorCode,
    SourceRecordError,
)
from chooong.datamorph.core import parquet, text_io
from chooong.datamorph.core.config import CsvSource, NdjsonSource
from chooong.datamorph.core.schema import _Column
from chooong.datamorph.core.text_io import _TextReader

_FORMATS: Final = ("csv", "ndjson", "parquet")
_TEXT: Final = ("csv", "ndjson")
_NULL: Final = r"\N"
_NAMES: Final = ("text", "id", "active", "amount", "when", "empty")
_DTYPES: Final = (
    "String",
    "UInt128",
    "Boolean",
    "Decimal(38,4)",
    "Datetime(ns, Europe/Berlin)",
    "Null",
)
_MAX_UINT: Final = 2**128 - 1
_AMOUNT: Final = "9999999999999999999999999999999999.1234"
_CELLS: Final = ('München; "quoted"\r\nnext\nline\rend', "", None)
_UTC_VALUES: Final = (
    "2024-07-01T10:00:00.123456789Z",
    "1969-12-31T23:59:59.999999999Z",
    None,
)
_OFFSET_VALUE: Final = "2024-07-01T12:00:00.123456789+02:00"
_NS_VALUES: Final = (1_719_828_000_123_456_789, -1, None)
_CAST: Final = {
    "id": "parse",
    "plugin": "core.cast",
    "inputs": {"value": "value"},
    "output": "value",
    "params": {"dtype": "Int64"},
}
_FIXTURES: Final = Path(__file__).parent / "fixtures" / "formats"


@pytest.mark.parametrize(
    ("delimiter", "enabled"),
    [
        (",", False),
        *((char, True) for char in "\t" + "".join(map(chr, range(32, 127))) if char != '"'),
    ],
)
def test_spreadsheet_csv_export(tmp_path: Path, delimiter: str, enabled: bool) -> None:
    source = tmp_path / "source.parquet"
    output = tmp_path / "result.csv"
    dangerous = ["=1+1", '  +A"\n1', "-7", "@A1", "\tstart", "\rstart", "\nstart", "　＝1"]
    values = [*dangerous, "plain", None]
    null_marker = "y" if delimiter == "x" else "x"
    pl.DataFrame({"@label": values, "number": [-7] * len(values)}).write_parquet(source)
    Pipeline(
        _config(
            {"format": "parquet", "path": source},
            {
                "format": "csv",
                "path": output,
                "delimiter": delimiter,
                "spreadsheet_safe": enabled,
                "null_marker": null_marker,
            },
        )
    ).compile().run()
    with output.open(encoding="utf-8", newline="") as file:
        rows = list(csv.reader(file, delimiter=delimiter, strict=True))
    expected = [f"text: {value}" if enabled else value for value in dangerous]
    assert rows[0] == ["text: @label" if enabled else "@label", "number"]
    assert rows[1:] == [[value, "-7"] for value in (*expected, "plain", null_marker)]


def _schema(names: tuple[str, ...], dtypes: tuple[str, ...]) -> list[dict[str, str]]:
    return [{"name": name, "dtype": dtype} for name, dtype in zip(names, dtypes, strict=True)]


def _config(
    source: dict[str, object],
    sink: dict[str, object],
    *,
    cast: bool = False,
    error: Path | None = None,
) -> PipelineConfig:
    raw: dict[str, object] = {
        "schema_version": 1,
        "source": source,
        "steps": [_CAST] if cast else [],
        "sink": sink,
    }
    if error is not None:
        raw["error_handling"] = {
            "action": "reject_row",
            "include_raw_value": True,
            "sink": {"format": "ndjson", "path": error, "overwrite": True},
        }
    config = PipelineConfig.model_validate(raw)
    assert config == PipelineConfig.model_validate_json(config.model_dump_json())
    return config


def _csv_values() -> list[list[str]]:
    return [
        [_CELLS[0], str(_MAX_UINT), "false", _AMOUNT, _OFFSET_VALUE, _NULL],
        ["", "17", "true", "-1.2500", _UTC_VALUES[1], _NULL],
        [_NULL, "0", _NULL, _NULL, _NULL, _NULL],
    ]


def _json_values() -> list[dict[str, object]]:
    return [
        dict(zip(_NAMES, (_CELLS[0], _MAX_UINT, False, _AMOUNT, _OFFSET_VALUE, None), strict=True)),
        dict(zip(_NAMES, ("", 17, True, "-1.2500", _UTC_VALUES[1], None), strict=True)),
        {"id": 0, "active": None},
    ]


def _parquet_values() -> pl.DataFrame:
    return pl.DataFrame(
        {
            "text": pl.Series(_CELLS, dtype=pl.String),
            "id": pl.Series([_MAX_UINT, 17, 0], dtype=pl.UInt128),
            "active": pl.Series([False, True, None], dtype=pl.Boolean),
            "amount": pl.Series(
                [Decimal(_AMOUNT), Decimal("-1.2500"), None], dtype=pl.Decimal(38, 4)
            ),
            "when": pl.Series(_NS_VALUES, dtype=pl.Int64).cast(pl.Datetime("ns", "Europe/Berlin")),
            "empty": pl.Series([None, None, None], dtype=pl.Null),
        }
    )


def _write_source(path: Path, format: str) -> dict[str, object]:
    source: dict[str, object] = {"format": format, "path": path}
    if format == "parquet":
        _parquet_values().write_parquet(path)
    else:
        source["schema"] = _schema(_NAMES, _DTYPES)
        if format == "csv":
            source["delimiter"] = ";"
            with path.open("w", newline="", encoding="utf-8") as file:
                writer = csv.writer(file, delimiter=";")
                writer.writerow(_NAMES)
                writer.writerows(_csv_values())
        else:
            with path.open("w", encoding="utf-8") as file:
                for record in _json_values():
                    file.write(json.dumps(dict(reversed(record.items())), ensure_ascii=False))
                    file.write("\n")
    return source


def _read_csv(path: Path, delimiter: str = ",") -> list[list[str]]:
    with path.open(newline="", encoding="utf-8") as file:
        return list(csv.reader(file, delimiter=delimiter, strict=True))


def _read_json(path: Path) -> list[dict[str, object]]:
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()]


@pytest.mark.parametrize("source_format", _FORMATS)
@pytest.mark.parametrize("sink_format", _FORMATS)
def test_format_matrix(tmp_path: Path, source_format: str, sink_format: str) -> None:
    source, output = tmp_path / "source.data", tmp_path / "result.data"
    source_options = _write_source(source, source_format)
    sink: dict[str, object] = {"format": sink_format, "path": output}
    if sink_format == "csv":
        sink["delimiter"] = "\t"
        sink["null_marker"] = "<null>"
    plan = Pipeline(_config(source_options, sink)).compile()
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
        expected = _parquet_values()
        assert actual.schema == expected.schema
        # Compare ticks, since Python datetime cannot represent nanoseconds.
        assert actual.with_columns(pl.col("when").cast(pl.Int64)).equals(
            expected.with_columns(pl.col("when").cast(pl.Int64))
        )
    elif sink_format == "csv":
        expected_csv = _csv_values()
        expected_csv[0][4] = "2024-07-01T10:00:00.123456789Z"
        assert _read_csv(output, "\t") == [
            list(_NAMES),
            *[["<null>" if value == _NULL else value for value in row] for row in expected_csv],
        ]
    else:
        records = _read_json(output)
        expected_json = _json_values()
        expected_json[0]["when"] = _UTC_VALUES[0]
        expected_json[2] = dict.fromkeys(_NAMES)
        expected_json[2]["id"] = 0
        assert records == expected_json
        assert all(tuple(record) == _NAMES for record in records)
        assert [type(records[0][name]) for name in _NAMES] == [str, int, bool, str, str, type(None)]


def test_csv_null_and_empty_roundtrip_with_configured_marker(tmp_path: Path) -> None:
    source, middle, output = (
        tmp_path / name for name in ("input.csv", "middle.csv", "out.parquet")
    )
    source.write_bytes(b'value\r\n""\r\n"#NULL"\r\n\\N\r\n')
    options: dict[str, object] = {
        "format": "csv",
        "path": source,
        "null_marker": "#NULL",
        "schema": _schema(("value",), ("String",)),
    }
    first = _config(options, {"format": "csv", "path": middle, "null_marker": "#NULL"})
    assert Pipeline(first).compile().run().output_rows == 3
    assert _read_csv(middle) == [["value"], [""], ["#NULL"], [_NULL]]

    options["path"] = middle
    second = _config(options, {"format": "parquet", "path": output})
    assert Pipeline(second).compile().run().output_rows == 3
    assert pl.read_parquet(output)["value"].to_list() == ["", None, _NULL]


@pytest.mark.parametrize("source_format", _TEXT)
def test_source_callback_validates_before_projection_and_filter(
    tmp_path: Path, source_format: str
) -> None:
    source = tmp_path / "input"
    options = _write_source(source, source_format)
    if source_format == "csv":
        with source.open("a", encoding="utf-8", newline="") as file:
            csv.writer(file, delimiter=";").writerow(["last", 0, "INVALID", _NULL, _NULL, _NULL])
    else:
        with source.open("a", encoding="utf-8") as file:
            file.write('{"id":0,"active":"INVALID"}\n')
    config = _config(options, {"format": "parquet", "path": tmp_path / "out.parquet"})
    assert isinstance(config.source, (CsvSource, NdjsonSource))
    reader = _TextReader(
        source, config.source, tuple(_Column.from_config(c) for c in config.source.columns)
    )
    # Polars may request a projection and a predicate together. The final row
    # must still be checked even though neither its column nor its ID matches.
    batches = reader.batches(["text", "when"], pl.col("id") > 0, None, 1)
    first, second, filtered = (next(batches) for _ in range(3))
    assert first.columns == ["text", "when"]
    assert first.row(0)[0] == _CELLS[0]
    assert second.row(0)[0] == ""
    assert filtered.is_empty()
    with pytest.raises(ValueError, match=r"record 4, column 'active' \(Boolean\)"):
        next(batches)


@pytest.mark.parametrize("source_format", _TEXT)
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
    monkeypatch.setattr(text_io, "_MAX_TEXT_BATCH_BYTES", len(record) * 2)
    config = _config(
        {"format": source_format, "path": source, "schema": _schema(("value",), ("String",))},
        {"format": "parquet", "path": tmp_path / "unused.parquet"},
    )
    assert isinstance(config.source, (CsvSource, NdjsonSource))
    reader = _TextReader(source, config.source, (_Column.from_config(config.source.columns[0]),))
    batches = list(reader.batches(None, None, None, 8192))
    assert [batch.height for batch in batches] == [2, 2, 1]
    assert [cell for batch in batches for cell in batch["value"]] == [value] * 5


@pytest.mark.parametrize(("dtype", "value"), [("String", '"MISSING"'), ("Int64", "42")])
def test_csv_null_marker_collision_aborts_publication(
    tmp_path: Path, dtype: str, value: str
) -> None:
    source, output, error = (tmp_path / name for name in ("in.ndjson", "out.csv", "errors.ndjson"))
    source.write_text(f'{{"value":{value}}}\n', encoding="utf-8")
    output.write_bytes(b"old result")
    error.write_bytes(b"old diagnostics")
    config = _config(
        {"format": "ndjson", "path": source, "schema": _schema(("value",), (dtype,))},
        {"format": "csv", "path": output, "overwrite": True, "null_marker": value.strip('"')},
        error=error,
    )
    with pytest.raises(ValueError, match=rf"'value' \({dtype}\).*collides"):
        Pipeline(config).compile().run()
    assert output.read_bytes() == b"old result"
    assert error.read_bytes() == b"old diagnostics"
    assert set(tmp_path.iterdir()) == {source, output, error}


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
    config = _config(
        {"format": source_format, "path": source, "schema": _schema(("value",), ("String",))},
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
        assert _read_csv(output) == [["value"]]
    else:
        assert output.read_bytes() == b""


@pytest.mark.parametrize("source_format", _TEXT)
def test_reject_uses_logical_source_record_index(tmp_path: Path, source_format: str) -> None:
    source, output, error = (tmp_path / name for name in ("input", "output", "errors.ndjson"))
    if source_format == "csv":
        source.write_bytes(b'label,value\r\n"first\r\nline",13\r\nbad,12x\r\nlast,-4\r\n')
    else:
        source.write_bytes(
            b'{"value":"13","label":"first\\r\\nline"}\n'
            b'{"value":"12x","label":"bad"}\n{"value":"-4","label":"last"}\n'
        )
    config = _config(
        {
            "format": source_format,
            "path": source,
            "schema": _schema(("label", "value"), ("String", "String")),
        },
        {"format": "ndjson", "path": output},
        cast=True,
        error=error,
    )
    assert Pipeline(config).compile().run() == ExecutionReport(
        3, 2, 1, 1, {"CAST_INVALID": 1}, output.resolve(), error.resolve()
    )
    assert _read_json(output) == [
        {"label": "first\r\nline", "value": 13},
        {"label": "last", "value": -4},
    ]
    (event,) = _read_json(error)
    assert (event["record_index"], event["code"], event["raw_value"]) == (1, "CAST_INVALID", "12x")


@pytest.mark.parametrize("source_format", _TEXT)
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
    config = _config(
        {
            "format": source_format,
            "path": source,
            "schema": _schema(("id", "active", "value"), ("Int64", "Boolean", "String")),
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
    assert [row["id"] for row in _read_json(output)] == [1, 4]
    events = _read_json(error)
    assert [(event["record_index"], event["field"], event["code"]) for event in events] == [
        (1, "id", "SOURCE_VALUE_INVALID"),
        (1, "active", "SOURCE_VALUE_INVALID"),
        (2, "value", "CAST_INVALID"),
    ]
    assert [event["raw_value"] for event in events] == (
        ["private", "maybe", "xx"] if include_raw else [None] * 3
    )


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
                "schema": _schema(("masked", "value", "excluded"), ("String", "String", "Int64")),
            },
            "steps": [_CAST],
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
    events = _read_json(error)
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
                "schema": _schema(("key", "value"), ("String", "Int64")),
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
    assert _read_json(output) == [{"key": "A", "value": 3}, {"key": "C", "value": 4}]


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
def test_late_text_failure_keeps_both_targets(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    source_format: str,
    late: bytes,
    message: str,
    code: SourceErrorCode,
) -> None:
    monkeypatch.setattr(text_io, "_MAX_TEXT_RECORD_BYTES", 48)
    source, output, error = (tmp_path / name for name in ("input", "result", "errors.ndjson"))
    if source_format == "csv":
        source.write_bytes(b"value\n" + b"41\n" * 8_200 + late)
    else:
        source.write_bytes(b'{"value":"41"}\n' * 8_200 + late)
    output.write_bytes(b"old result")
    error.write_bytes(b"old diagnostics")
    config = _config(
        {
            "format": source_format,
            "path": source,
            "schema": _schema(("value",), ("String",)),
        },
        {"format": "csv", "path": output, "overwrite": True},
        cast=True,
        error=error,
    )
    plan = Pipeline(config).compile()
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
def test_csv_multiline_record_byte_boundary(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, extra_byte: int
) -> None:
    source, output = tmp_path / "input.csv", tmp_path / "output.parquet"
    value = 'München\r\n"quoted"\n雪\rlast'
    escaped = value.replace('"', '""')
    row = f'"{escaped}"\r\n'.encode()
    limit = len(row) - extra_byte
    monkeypatch.setattr(text_io, "_MAX_TEXT_RECORD_BYTES", limit)
    # The header CRLF straddles the buffer boundary.
    monkeypatch.setattr(text_io, "_CSV_READ_BYTES", len(b"value\r"))
    source.write_bytes(b"value\r\n" + row + b"next\r")
    config = _config(
        {"format": "csv", "path": source, "schema": _schema(("value",), ("String",))},
        {"format": "parquet", "path": output},
    )
    plan = Pipeline(config).compile()
    if extra_byte:
        with pytest.raises(ComputeError, match=rf"CSV record 1:.*{limit} bytes"):
            plan.run()
        return
    assert plan.run().output_rows == 2
    assert pl.read_parquet(output)["value"].to_list() == [value, "next"]


@pytest.mark.parametrize("expand", [False, True])
def test_csv_output_record_byte_limit(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, expand: bool
) -> None:
    source, output, error = (tmp_path / name for name in ("in.csv", "out.csv", "errors.ndjson"))
    value = '雪"quoted"\r\n' + "x" * 24
    encoded = ('"' + value.replace('"', '""') + '"\r\n').encode()
    limit = len(encoded)
    data = b"x" * (limit - 1) + b"\n" if expand else encoded
    monkeypatch.setattr(text_io, "_MAX_TEXT_RECORD_BYTES", limit)
    source.write_bytes(b"value\nfirst\n" + data)
    output.write_bytes(b"old result")
    error.write_bytes(b"old diagnostics")
    options: dict[str, object] = {
        "format": "csv",
        "path": source,
        "schema": _schema(("value",), ("String",)),
    }
    config = _config(options, {"format": "csv", "path": output, "overwrite": True}, error=error)
    plan = Pipeline(config).compile()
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
    roundtrip = Pipeline(_config(options, {"format": "parquet", "path": result})).compile()
    assert roundtrip.run().output_rows == 2
    assert pl.read_parquet(result)["value"].to_list() == ["first", value]


@pytest.mark.parametrize("expand", [False, True])
def test_ndjson_output_record_byte_limit(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, expand: bool
) -> None:
    source, output, error = (tmp_path / name for name in ("in.csv", "out.ndjson", "errors.ndjson"))
    value = '雪"quoted"\r\n' + "\t" * (16 + expand)
    encoded = (
        json.dumps({"value": value}, ensure_ascii=False, separators=(",", ":")) + "\n"
    ).encode()
    limit = len(encoded) - 2 * expand
    data = ('"' + value.replace('"', '""') + '"\r\n').encode()
    assert len(data) <= limit
    monkeypatch.setattr(text_io, "_MAX_TEXT_RECORD_BYTES", limit)
    source.write_bytes(b"value\nfirst\n" + data)
    output.write_bytes(b"old result")
    error.write_bytes(b"old diagnostics")
    options: dict[str, object] = {
        "format": "csv",
        "path": source,
        "schema": _schema(("value",), ("String",)),
    }
    config = _config(options, {"format": "ndjson", "path": output, "overwrite": True}, error=error)
    plan = Pipeline(config).compile()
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
    roundtrip = Pipeline(_config(options, {"format": "parquet", "path": result})).compile()
    assert roundtrip.run().output_rows == 2
    assert pl.read_parquet(result)["value"].to_list() == ["first", value]


@pytest.mark.parametrize("reject", [False, True])
def test_text_to_parquet_across_different_row_group_widths(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, reject: bool
) -> None:
    source, output = tmp_path / "input.ndjson", tmp_path / "result.parquet"
    payloads = ["first", "wide" * 24, None, "tail" * 11, "last"]
    options: dict[str, object] = {
        "format": "ndjson",
        "path": source,
        "schema": _schema(("value", "payload"), ("String", "String")),
    }
    data = [{"value": str(i), "payload": value} for i, value in enumerate(payloads)]
    source.write_text("".join(json.dumps(record) + "\n" for record in data), encoding="utf-8")
    monkeypatch.setattr(parquet, "_ROW_GROUP_BYTES", 48)
    error = tmp_path / "errors.ndjson" if reject else None
    plan = Pipeline(_config(options, {"format": "parquet", "path": output}, cast=True, error=error))
    assert plan.compile().run().output_rows == len(payloads)
    result = pl.scan_parquet(output)
    assert result.collect()["payload"].to_list() == payloads
    assert result.filter(pl.col("value") >= 3).collect()["payload"].to_list() == payloads[3:]


@pytest.mark.parametrize("sink_format", _TEXT)
def test_text_abort_reports_plugin_issue(tmp_path: Path, sink_format: str) -> None:
    source, output = tmp_path / "input.ndjson", tmp_path / "result"
    source.write_bytes(b'{"value":"12"}\n{"value":"12x"}\n')
    config = _config(
        {
            "format": "ndjson",
            "path": source,
            "schema": _schema(("value",), ("String",)),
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
def test_text_reader_rejects_ambiguous_or_invalid_input(
    tmp_path: Path, source_format: str, data: bytes, message: str
) -> None:
    source, output = tmp_path / "input", tmp_path / "out.parquet"
    source.write_bytes(data)
    config = _config(
        {"format": source_format, "path": source, "schema": _schema(("value",), ("String",))},
        {"format": "parquet", "path": output},
    )
    with pytest.raises(ComputeError, match=message):
        Pipeline(config).compile().run()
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
def test_typed_text_input_rejects_lossy_conversion(tmp_path: Path, dtype: str, value: str) -> None:
    source, output = tmp_path / "input.ndjson", tmp_path / "out.parquet"
    source.write_text(f'{{"value":{value}}}\n', encoding="utf-8")
    config = _config(
        {"format": "ndjson", "path": source, "schema": _schema(("value",), (dtype,))},
        {"format": "parquet", "path": output},
    )
    with pytest.raises(SourceRecordError, match=r"record 1, column 'value' \(") as failure:
        Pipeline(config).compile().run()
    assert failure.value.code is SourceErrorCode.VALUE_INVALID
    assert failure.value.record_index == 0
    assert failure.value.field == "value"
    assert isinstance(failure.value.__cause__, ComputeError)
    assert not output.exists()


@pytest.mark.parametrize("dtype", ["Decimal(76,28)", "Float64", "Datetime(us, Not/AZone)"])
def test_unsupported_text_schema_fails_at_compile(tmp_path: Path, dtype: str) -> None:
    source = tmp_path / "input.ndjson"
    source.touch()
    config = _config(
        {"format": "ndjson", "path": source, "schema": _schema(("value",), (dtype,))},
        {"format": "parquet", "path": tmp_path / "out.parquet"},
    )
    with pytest.raises(ValueError, match="column 'value': unsupported text type"):
        Pipeline(config).compile()


@pytest.mark.parametrize("options", [{"delimiter": '"'}, {"null_marker": ","}, {"null_marker": ""}])
def test_invalid_csv_dialect(tmp_path: Path, options: dict[str, str]) -> None:
    with pytest.raises(ValidationError, match="delimiter|null_marker|null marker"):
        _config(
            {"format": "parquet", "path": tmp_path / "in.parquet"},
            {"format": "csv", "path": tmp_path / "out.csv", **options},
        )


def test_parquet_preserves_nested_type_and_text_targets_reject_it(tmp_path: Path) -> None:
    source, output = tmp_path / "input.parquet", tmp_path / "output"
    dtype = pl.List(pl.Struct({"amount": pl.Decimal(38, 4)}))
    table = pl.Series("values", [[{"amount": Decimal(_AMOUNT)}], None], dtype=dtype).to_frame()
    table.write_parquet(source)
    config = _config({"format": "parquet", "path": source}, {"format": "parquet", "path": output})
    assert Pipeline(config).compile().run().output_rows == 2
    actual = pl.read_parquet(output)
    assert actual.schema == table.schema
    assert actual.equals(table)

    for target_format in _TEXT:
        config = _config(
            {"format": "parquet", "path": source},
            {"format": target_format, "path": tmp_path / target_format},
        )
        with pytest.raises(ValueError, match=r"output column 'values': unsupported type List"):
            Pipeline(config).compile()


def test_text_timestamp_outside_iso_year_range(tmp_path: Path) -> None:
    source, output = tmp_path / "input.parquet", tmp_path / "output.ndjson"
    dtype = pl.Datetime("us", "UTC")
    pl.Series("when", [2**63 - 1], dtype=pl.Int64).cast(dtype).to_frame().write_parquet(source)
    config = _config({"format": "parquet", "path": source}, {"format": "ndjson", "path": output})
    with pytest.raises(ValueError, match=r"'when'.*timestamp is outside UTC years"):
        Pipeline(config).compile().run()
    assert not output.exists()


def test_datasift_flat_ndjson(tmp_path: Path) -> None:
    source, output = _FIXTURES / "datasift-flat.ndjson", tmp_path / "out.parquet"
    config = _config(
        {
            "format": "ndjson",
            "path": source,
            "schema": _schema(("ID", "Amount", "Country"), ("String", "String", "String")),
        },
        {"format": "parquet", "path": output},
    )
    assert Pipeline(config).compile().run().output_rows == 2
    assert pl.read_parquet(output).to_dicts() == [
        {"ID": "1", "Amount": "1234,56", "Country": "DE"},
        {"ID": "2", "Amount": "12,00", "Country": "FR"},
    ]


def test_datasift_decimal256_envelope_fails_at_compile(tmp_path: Path) -> None:
    source, output = _FIXTURES / "datasift-envelope.parquet", tmp_path / "out.parquet"
    config = _config({"format": "parquet", "path": source}, {"format": "parquet", "path": output})
    with pytest.raises(
        ValueError, match=r"'values\[\]\.decimal': unsupported Parquet type Decimal\(.*76.*28"
    ):
        Pipeline(config).compile()
    assert not output.exists()
