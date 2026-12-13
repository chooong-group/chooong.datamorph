"""Differential checks for the original D.96A archive and the public message reader."""

import re
from collections.abc import Iterator
from hashlib import sha256
from io import BytesIO
from os import environ
from pathlib import Path
from zipfile import ZipFile

import pytest

from chooong.datamorph_specialized.edifact import Message, read_interchanges
from chooong.datamorph_specialized.edifact_directory import (
    DirectoryCode,
    DirectoryError,
    EdifactDirectory,
    Field,
    RepresentationKind,
    load_d96a,
)


def test_d96a_requires_original_local_archive(tmp_path: Path) -> None:
    candidate = tmp_path / "d96a.zip"
    with pytest.raises(DirectoryError, match=DirectoryCode.CATALOG):
        load_d96a(candidate)
    candidate.write_bytes(b"not an original directory")
    with pytest.raises(DirectoryError, match=DirectoryCode.CATALOG):
        load_d96a(candidate)


@pytest.fixture
def catalog() -> EdifactDirectory:
    path = environ.get("DATAMORPH_EDIFACT_TEST_D96A")
    if path is None:
        pytest.skip("local original UNECE D.96A archive was not provisioned")
    return load_d96a(Path(path))


def _wire_tags(table: str, *, include_optional: bool) -> Iterator[str]:
    # Read the official diagram's columns directly. A vertical line in an
    # omitted group's column identifies rows that must also be omitted.
    rows = iter(table.splitlines())
    assert any(line.split() == ["Pos", "Tag", "Name", "S", "R"] for line in rows)
    omitted: set[int] = set()
    for row in rows:
        if not row[:4].isdigit():
            continue
        statuses = re.findall(r"\s([MC])\s+[0-9]+(?=[\s─┘┴│┐]|$)", row)
        assert statuses, row
        mandatory = statuses[-1] == "M"
        if "Segment group" in row:
            if not mandatory and not include_optional:
                omitted.add(row.index("┐"))
            continue
        fields = row.split()
        tag = fields[2] if fields[1] in "+*#|X-" else fields[1]
        if not omitted and (mandatory or include_optional):
            yield tag
        omitted.difference_update(index for index, value in enumerate(row) if value in "┴┘")
        if tag == "UNT":
            break


def _value(field: Field, catalog: EdifactDirectory) -> str:
    format = field.representation or catalog.representations[field.identifier]
    codes = catalog.code_lists.get(field.identifier)
    if codes:
        return next(code for code in sorted(codes) if format.accepts(code, "."))
    example = "1" if format.kind is RepresentationKind.NUMERIC else "A"
    return example if format.variable else example * format.maximum


def _segment(tag: str, catalog: EdifactDirectory) -> str:
    if tag == "UNS":
        return "UNS+S'"
    fields = []
    for field in catalog.segments[tag]:
        if not field.required:
            fields.append("")
            continue
        components = catalog.composites.get(field.identifier)
        if components is None:
            fields.append(_value(field, catalog))
        else:
            value = ":".join(_value(c, catalog) if c.required else "" for c in components)
            fields.append(value.rstrip(":") or _value(components[0], catalog))
    data = "+".join((tag, *fields)).rstrip("+")
    return f"{data}'"


def _interchange(message: str, payload: str, segments: int) -> str:
    return (
        "UNB+UNOC:3+SENDER+RECEIVER+261213:1200+I1'"
        f"UNH+1+{message}:D:96A:UN'{payload}UNT+{segments + 2}+1'UNZ+1+I1'"
    )


def test_d96a_all_official_messages_have_positive_and_negative_samples(
    catalog: EdifactDirectory,
) -> None:
    with ZipFile(environ["DATAMORPH_EDIFACT_TEST_D96A"]) as archive:
        payload = archive.read("TRMD.ZIP")
    with ZipFile(BytesIO(payload)) as directory:
        index = directory.read("TRMDI1.96A").decode("cp437")
        published = {
            line[3:9]
            for line in index.splitlines()
            if line[3:9].isalpha() and line[3:9].isupper() and line[9:10] == " "
        }
        assert catalog.messages.keys() == published
        for name in sorted(published):
            standard = directory.read(f"{name}_D.96A").decode("cp437")
            for include_optional in (False, True):
                body = tuple(_wire_tags(standard, include_optional=include_optional))[1:-1]
                text = "".join(_segment(tag, catalog) for tag in body)
                (valid,) = read_interchanges((_interchange(name, text, len(body)),))
                catalog.validate(valid)
            (invalid,) = read_interchanges((_interchange(name, text + "ZZZ+1'", len(body) + 1),))
            with pytest.raises(DirectoryError, match=DirectoryCode.STRUCTURE):
                catalog.validate(invalid)


def test_d96a_orders_checks_codes_lengths_and_release(catalog: EdifactDirectory) -> None:
    body = (
        "BGM+220+PO-42+9'DTM+137:20261213:102'LIN+1++ITEM:SA'IMD+F++35::9'QTY+21:2.125:PCE'UNS+S'"
    )
    valid = _interchange("ORDERS", body, 6)
    (interchange,) = read_interchanges((valid,))
    catalog.validate(interchange)
    assert isinstance(interchange.entries[0], Message)

    for wire, code in (
        (valid.replace(":96A:", ":99Z:"), DirectoryCode.VERSION),
        (valid.replace("ORDERS:D", "XXXXXX:D"), DirectoryCode.MESSAGE),
        (valid.replace("220+PO-42", "ZZ1+PO-42"), DirectoryCode.CODE),
        (valid.replace("PO-42", "X" * 36), DirectoryCode.FIELD),
        (valid.replace("35::9", "::::::::"), DirectoryCode.FIELD),
        (valid.replace("21:2.125", "21:QTY"), DirectoryCode.FIELD),
    ):
        (document,) = read_interchanges((wire,))
        with pytest.raises(DirectoryError, match=code):
            catalog.validate(document)


@pytest.mark.parametrize(
    ("name", "document", "when", "count", "issue"),
    [
        ("ORDERS", "220", "20240229:102", "1", None),
        ("ORDERS", "220", "20260230:102", "1", "EDI_DIRECTORY_DATE_INVALID"),
        ("ORDERS", "220", "20260228:102", "9", "EDI_DIRECTORY_TOTAL_MISMATCH"),
        ("ORDERS", "220", "202602282460:203", "1", "EDI_DIRECTORY_DATE_INVALID"),
        ("ORDERS", "220", "2026123120260101:711", "1", "EDI_DIRECTORY_DATE_INVALID"),
        ("INVOIC", "380", "20261231:102", "1", None),
        ("INVOIC", "380", "20261231:102", "9", "EDI_DIRECTORY_TOTAL_MISMATCH"),
    ],
)
def test_d96a_date_and_control_total(
    catalog: EdifactDirectory,
    name: str,
    document: str,
    when: str,
    count: str,
    issue: str | None,
) -> None:
    wire = f"BGM+{document}+PO-42+9'DTM+137:{when}'LIN+1++ITEM:SA'UNS+S'CNT+2:{count}'"
    if name == "INVOIC":
        wire += "MOA+39:25.50'"
    (interchange,) = read_interchanges((_interchange(name, wire, wire.count("'")),))
    if issue is None:
        catalog.validate(interchange)
    else:
        with pytest.raises(DirectoryError, match=issue):
            catalog.validate(interchange)


def test_d96a_refuses_iso_2022_switches_in_numeric_data(catalog: EdifactDirectory) -> None:
    from chooong.datamorph_specialized.edifact_bytes import read_encoded_interchange

    text = (
        b"UNB+UNOW:4+SUPPLIER+BUYER+20261213:1200+I1'"
        b"UNH+42+ORDERS:D:96A:UN'BGM+220+PO-42+9'DTM+137:20261213:102'"
        b"LIN+1++SKU-722:SA'QTY+21:2:PCE'UNS+S'UNT+7+42'UNZ+1+I1'"
    )
    catalog.validate(read_encoded_interchange(text))
    changed = text.replace(b"QTY+21:2:", b"QTY+21:\x1b%G2\x1b%@:")
    with pytest.raises(DirectoryError, match=DirectoryCode.FIELD) as error:
        catalog.validate(read_encoded_interchange(changed))
    assert error.value.element == "6060"


def test_d96a_partner_profile_binds_codes_and_checks_required_reference(
    catalog: EdifactDirectory, tmp_path: Path
) -> None:
    from chooong.datamorph_specialized.edifact_profiles import load_code_list, load_profile

    codes = tmp_path / "buyer-skus.json"
    codes.write_text(
        '{"id":"buyer-skus","version":"2026-12","codes":["GASKET-EPDM","VALVE-DN25"]}',
        encoding="utf-8",
    )
    spec = tmp_path / "buyer-order.json"
    spec.write_text(
        """
        {"id":"buyer-order","version":"2.1","directory":"96A","message":"ORDERS",
         "source":"Receiver procurement agreement, revision 2.1",
         "receiver":"RECEIVER",
         "rules":[
           {"kind":"codes","field":{"segment":"LIN","element":3},
            "code_list":{"id":"buyer-skus","version":"2026-12"}},
           {"kind":"occurrences","field":{"segment":"RFF","equals":"CT"},"minimum":1,
            "maximum":1},
           {"kind":"unique","field":{"segment":"LIN"}},
           {"kind":"sum","field":{"segment":"CNT","component":2,"qualifier":"23"},
            "items":{"segment":"QTY","component":2,"qualifier":"21"}},
           {"kind":"required_with","field":{"segment":"CNT","equals":"23"},
            "when":{"segment":"QTY","equals":"21"}}
         ]}
        """,
        encoding="utf-8",
    )
    code_list = load_code_list(codes, sha256=sha256(codes.read_bytes()).hexdigest())
    profile = load_profile(spec, code_lists=(code_list,))
    order = (
        "BGM+220+PO-42+9'DTM+137:20261231:102'RFF+CT:AGREEMENT-184'"
        "LIN+1++VALVE-DN25:BP'QTY+21:1.75:PCE'"
        "LIN+2++GASKET-EPDM:BP'QTY+21:2.4:PCE'UNS+S'CNT+23:4.15'"
    )
    for body, issue, segment in (
        (order, None, None),
        (order.replace("VALVE-DN25", "VALVE-DN32"), DirectoryCode.CODE, "LIN"),
        (order.replace("CT:AGREEMENT-184", "ON:PO-42"), DirectoryCode.RULE, "RFF"),
        (order.replace("LIN+2", "LIN+1"), DirectoryCode.RULE, "LIN"),
        (order.replace("23:4.15", "23:4.16"), DirectoryCode.RULE, "CNT"),
        (order.replace("CNT+23:4.15'", ""), DirectoryCode.RULE, "CNT"),
    ):
        (document,) = read_interchanges((_interchange("ORDERS", body, body.count("'")),))
        if issue is None:
            catalog.validate(document, profile=profile)
        else:
            with pytest.raises(DirectoryError, match=issue) as err:
                catalog.validate(document, profile=profile)
            assert err.value.segment == segment

    codes.write_bytes(codes.read_bytes().replace(b"2026-12", b"2027-01"))
    with pytest.raises(ValueError, match="integrity"):
        load_code_list(codes, sha256="0" * 64)
    newer = load_code_list(codes, sha256=sha256(codes.read_bytes()).hexdigest())
    with pytest.raises(ValueError, match="buyer-skus"):
        load_profile(spec, code_lists=(newer,))


def test_contrl_service_messages_validate_control_field_dependencies() -> None:
    from chooong.datamorph_specialized.edifact_contrl import validate_contrl

    receipt = "UCI+I0+SENDER+RECEIVER+8'"
    report = "UCI+I0+SENDER+RECEIVER+7'UCM+17+ORDERS:D:96A:UN+4'UCS+2'UCD+12+3:1'"
    group = "UCI+I0+SENDER+RECEIVER+7'UCF+G2+++7'UCM+17+INVOIC:D:96A:UN+4'"

    def message(body: str) -> Message:
        count = body.count("'") + 2
        (interchange,) = read_interchanges(
            (
                "UNB+UNOC:4+SENDER+RECEIVER+20261213:1200+I2'"
                f"UNH+1+CONTRL:4:1:UN'{body}UNT+{count}+1'UNZ+1+I2'",
            )
        )
        (entry,) = interchange.entries
        assert isinstance(entry, Message)
        return entry

    for valid in (receipt, report, group):
        validate_contrl(message(valid))
    for invalid, code in (
        (receipt + "UCM+17+ORDERS:D:96A:UN+7'", DirectoryCode.STRUCTURE),
        (report + "UCF+G2+++7'", DirectoryCode.STRUCTURE),
        (report.replace("UCD+12", "UCD+2"), DirectoryCode.CODE),
        (report.replace("UCD+12+3:1", "UCD+12+3:1:1"), DirectoryCode.FIELD),
        (report.replace("ORDERS:D:96A:UN+4", "+4"), DirectoryCode.FIELD),
    ):
        with pytest.raises(DirectoryError, match=code):
            validate_contrl(message(invalid))
