"""Repeatable format mutations with independent output oracles."""

import csv
import json
from os import environ
from pathlib import Path
from random import Random
from xml.etree import ElementTree

import polars as pl
import pytest

from chooong.datamorph import (
    Pipeline,
    PipelineConfig,
    SchemaError,
    SourceErrorCode,
    SourceRecordError,
)
from chooong.datamorph_specialized.edifact import (
    EdifactError,
    Message,
    read_interchanges,
    serialize_interchange,
)
from chooong.datamorph_specialized.xml import XmlError, parse_xml, serialize_xml

MUTATION_SEED = int(environ.get("DATAMORPH_MUTATION_SEED", "0"))


@pytest.mark.parametrize("kind", ["csv", "ndjson"])
def test_text_readers_keep_quoted_text_and_reject_only_invalid_amounts(
    tmp_path: Path, kind: str
) -> None:
    random = Random(1977 ^ MUTATION_SEED)
    rows = [
        {"reference": random.choice(["Réf", "β", "北"]) + suffix, "units": 12}
        for suffix in ["", ",between", '"quoted"', "\nnew line", "\r\nnew line", "\\escape"]
    ]
    rows.insert(3, {"reference": "bad amount", "units": "twelve"})
    for _ in range(32):
        labels = ["Réf", "β", "北", ",", '"', "\\", "\n", "\r\n"]
        rows.append({"reference": "Line " + "".join(random.choices(labels, k=5)), "units": 12})
    source = tmp_path / f"orders.{kind}"
    if kind == "csv":
        with source.open("w", encoding="utf-8", newline="") as stream:
            writer = csv.DictWriter(stream, fieldnames=["reference", "units"])
            writer.writeheader()
            writer.writerows(rows)
    else:
        source.write_text(
            "".join(json.dumps(row, ensure_ascii=False) + "\n" for row in rows), encoding="utf-8"
        )
    config = PipelineConfig.model_validate(
        {
            "schema_version": 1,
            "source": {
                "format": kind,
                "path": source,
                "schema": [
                    {"name": "reference", "dtype": "String"},
                    {"name": "units", "dtype": "Int64"},
                ],
            },
            "steps": [],
            "sink": {"format": "ndjson", "path": tmp_path / "converted.ndjson"},
            "error_handling": {
                "action": "reject_row",
                "sink": {"format": "ndjson", "path": tmp_path / "errors.ndjson"},
            },
        }
    )
    report = Pipeline(config).compile().run()
    expected = [row for row in rows if isinstance(row["units"], int)]
    assert [
        json.loads(line) for line in report.output_file.read_text(encoding="utf-8").splitlines()
    ] == expected
    assert report.rejected_rows == 1
    assert report.error_file is not None
    error = json.loads(report.error_file.read_text(encoding="utf-8"))
    assert (error["record_index"], error["field"], error["code"]) == (
        3,
        "units",
        "SOURCE_VALUE_INVALID",
    )


@pytest.mark.parametrize(
    ("kind", "schema", "prefix", "broken"),
    [
        ("csv", [{"name": "ref", "dtype": "String"}], b"ref\r\nA12\r\n", b'"unclosed\r\n'),
        ("ndjson", [{"name": "ref", "dtype": "String"}], b'{"ref":"A12"}\n', b'{"ref":'),
    ],
)
def test_truncated_text_record_cannot_publish_partial_output(
    tmp_path: Path, kind: str, schema: list[dict[str, str]], prefix: bytes, broken: bytes
) -> None:
    source = tmp_path / kind
    source.write_bytes(prefix + broken)
    result = tmp_path / "result.ndjson"
    config = PipelineConfig.model_validate(
        {
            "schema_version": 1,
            "source": {"format": kind, "path": source, "schema": schema},
            "steps": [],
            "sink": {"format": "ndjson", "path": result},
            "error_handling": {"action": "reject_row"},
        }
    )
    with pytest.raises(SourceRecordError) as error:
        Pipeline(config).compile().run()
    assert error.value.code == SourceErrorCode.STRUCTURE_INVALID
    assert not result.exists()


@pytest.mark.parametrize("footer", ["truncated", "wrong_magic"])
@pytest.mark.parametrize("native", [False, True])
def test_invalid_parquet_footer_preserves_an_existing_result(
    tmp_path: Path, footer: str, native: bool
) -> None:
    source = tmp_path / "source.parquet"
    pl.DataFrame({"sku": ["D-081", None, "A-377"], "units": [2, 4, 17]}).write_parquet(source)
    valid = source.read_bytes()
    source.write_bytes(valid[:-12] if footer == "truncated" else valid[:-4] + b"NOT!")
    output = tmp_path / "result.parquet"
    pl.DataFrame({"sku": ["existing"], "units": [1]}).write_parquet(output)
    config = PipelineConfig.model_validate(
        {
            "schema_version": 1,
            "source": {"format": "parquet", "path": source},
            "steps": [],
            "sink": {"format": "parquet", "path": output, "overwrite": True},
        }
    )
    pipeline = Pipeline(config)
    with pytest.raises(SchemaError, match="source schema"):
        (pipeline.compile_native if native else pipeline.compile)()
    assert pl.read_parquet(output).rows() == [("existing", 1)]


def test_xml_escaping_agrees_with_a_separate_parser() -> None:
    expected = ("Drive assembly & motor", 'Flange <55 mm> "DIN"', "Δ-13")
    root = ElementTree.Element("{urn:orders}order")
    for label in expected:
        ElementTree.SubElement(root, "{urn:orders}item").text = label
    xml = ElementTree.tostring(root, encoding="utf-8")
    restored = ElementTree.fromstring(serialize_xml(parse_xml(xml)))
    assert tuple(item.text for item in restored) == expected
    for malformed in (xml[:-1], xml.replace(b"&lt;", b"<", 1)):
        with pytest.raises(XmlError, match="XML_SYNTAX_INVALID"):
            parse_xml(malformed)


@pytest.mark.parametrize("seed", [12, 118, 901])
def test_edifact_round_trip_across_arbitrary_chunk_boundaries(seed: int) -> None:
    random = Random(seed ^ MUTATION_SEED)
    text = "FOOT PAD + 20:30? A'B " + "".join(random.choices("AßÉ+:'?Z", k=16))
    escaped = text.translate({ord(char): f"?{char}" for char in "+:'?"})
    interchange = (
        "UNB+UNOC:3+SUPPLIER+BUYER+261213:1200+I1'UNH+42+ORDERS:D:96A:UN'"
        f"FTX+AAI+++{escaped}'UNT+3+42'UNZ+1+I1'"
    )
    cuts = sorted(random.sample(range(1, len(interchange)), 23))
    ranges = list(zip([0, *cuts], [*cuts, len(interchange)], strict=True))
    (document,) = read_interchanges(interchange[start:end] for start, end in ranges)
    (message,) = document.entries
    assert isinstance(message, Message)
    assert message.body[0].simple(3) == text
    assert "".join(serialize_interchange(document)) == interchange
    invalid = interchange.replace("UNT+3+42", "UNT+2+42")
    with pytest.raises(EdifactError, match="EDI_SYNTAX_INVALID"):
        tuple(read_interchanges(invalid[start:end] for start, end in ranges))
