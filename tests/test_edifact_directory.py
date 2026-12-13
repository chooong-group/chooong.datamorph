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


def _wire_tags(
    table: str, *, include_optional: bool, required_positions: frozenset[str]
) -> Iterator[str]:
    # Read the official diagram's columns directly. A vertical line in an
    # omitted group's column identifies rows that must also be omitted.
    rows = iter(table.splitlines())
    assert any(line.split() == ["Pos", "Tag", "Name", "S", "R"] for line in rows)
    omitted: set[int] = set()
    detail = False
    for row in rows:
        if row.strip() in {"DETAIL SECTION", "SUMMARY SECTION"}:
            detail = row.strip() == "DETAIL SECTION"
        if not row[:4].isdigit():
            continue
        statuses = re.findall(r"\s([MC])\s+[0-9]+(?=[\s─┘┴│┐]|$)", row)
        assert statuses, row
        mandatory = statuses[-1] == "M" or row[:4] in required_positions
        if "Segment group" in row:
            if not mandatory and not include_optional:
                omitted.add(row.index("┐"))
            continue
        fields = row.split()
        tag = fields[2] if fields[1] in "+*#|X-" else fields[1]
        if not omitted and (mandatory or include_optional):
            yield ("UNS+D" if detail else "UNS+S") if tag == "UNS" else tag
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
    if tag.startswith("UNS+"):
        return tag + "'"
    if tag == "DTM":
        return "DTM+137:20261213:102'"
    if tag == "BGM":
        return "BGM++DOC-42'"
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
            required_in_prose = {
                "DESADV": frozenset({"0030"}),
                "ORDRSP": frozenset({"0140"}),
                "PRICAT": frozenset({"0090"}),
                "SAFHAZ": frozenset({"0040"}),
            }
            header_parties = {
                "ORDRSP": "NAD+BY+BUYER::92'NAD+SE+SELLER::91'",
                "PRICAT": "NAD+MR+CATALOG-USER::92'NAD+MS+CATALOG-ISSUER::91'",
            }
            for include_optional in (False, True):
                body = tuple(
                    _wire_tags(
                        standard,
                        include_optional=include_optional,
                        required_positions=required_in_prose.get(name, frozenset()),
                    )
                )[1:-1]
                segments = [_segment(tag, catalog) for tag in body]
                count = len(body)
                if name in header_parties:
                    segments[body.index("NAD")] = header_parties[name]
                    count += 1
                text = "".join(segments)
                (valid,) = read_interchanges((_interchange(name, text, count),))
                catalog.validate(valid)
            (invalid,) = read_interchanges((_interchange(name, text + "ZZZ+1'", count + 1),))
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


def test_d96a_despatch_uses_the_published_despatch_date_qualifier(
    catalog: EdifactDirectory,
) -> None:
    # D.96A UNCL 2005 has both name and definition change markers on 11.
    body = (
        "BGM+351+ASN-42+9'DTM+137:202612131000:203'"
        "DTM+11:202612130945:203'DTM+132:202612131430:203'"
        "CPS+1'LIN+1++ITEM:SA'QTY+12:20:PCE'"
    )
    (document,) = read_interchanges((_interchange("DESADV", body, body.count("'")),))
    catalog.validate(document)


@pytest.mark.parametrize(
    ("body", "error", "element"),
    [
        ("BGM+220+PO-42+9'DTM+137:20261213:102'LIN+1++ITEM:SA'UNS+S'", None, None),
        ("BGM+220+PO-42+9'DTM+137:20261213:102'LIN+1++ITEM:SA'UNS+D'", DirectoryCode.FIELD, "0081"),
        (
            "BGM+220+PO-42+9'DTM+2:20261213:102'LIN+1++ITEM:SA'DTM+137:20261213:102'UNS+S'",
            "EDI_DIRECTORY_MESSAGE_RULE_FAILED",
            "2005",
        ),
    ],
)
def test_d96a_orders_requires_its_document_date_and_summary_boundary(
    catalog: EdifactDirectory, body: str, error: str | None, element: str | None
) -> None:
    (document,) = read_interchanges((_interchange("ORDERS", body, body.count("'")),))
    if error is None:
        catalog.validate(document)
    else:
        with pytest.raises(DirectoryError, match=error) as exc:
            catalog.validate(document)
        assert exc.value.element == element


@pytest.mark.parametrize("declared", ["1", "2"])
def test_d96a_dangerous_goods_notification_counts_equipment(
    catalog: EdifactDirectory, declared: str
) -> None:
    body = (
        f"BGM+833+DG-42+9'CNT+16:{declared}'TDT+20'LOC+9+DEHAM::6'EQD+CN+TLLU1234567'"
        "CNI+1'GID+1'FTX+AAA+++PAINT'DGS+IMD+3+1263'SGP+TLLU1234567'"
    )
    (document,) = read_interchanges((_interchange("IFTIAG", body, body.count("'")),))
    if declared == "1":
        catalog.validate(document)
    else:
        with pytest.raises(DirectoryError, match=DirectoryCode.TOTAL):
            catalog.validate(document)


@pytest.mark.parametrize(
    ("header", "address", "accepted"),
    [
        ("BGM+833+DG-42+4'CNT+16:1'RFF+ACW:DG-41'", "", True),
        ("BGM+833+DG-42+5'CNT+16:1'", "RFF+ACW:DG-41'", False),
        ("BGM+833+DG-42+9'CNT+16:1'", "", True),
    ],
)
def test_d96a_dangerous_goods_update_references_the_previous_document_in_the_header(
    catalog: EdifactDirectory, header: str, address: str, accepted: bool
) -> None:
    body = (
        header
        + "TDT+20'LOC+9+DEHAM::6'"
        + address
        + "EQD+CN+TLLU1234567'CNI+1'GID+1'FTX+AAA+++PAINT'DGS+IMD+3+1263'SGP+TLLU1234567'"
    )
    (document,) = read_interchanges((_interchange("IFTIAG", body, body.count("'")),))
    if accepted:
        catalog.validate(document)
    else:
        with pytest.raises(DirectoryError, match="EDI_DIRECTORY_MESSAGE_RULE_FAILED") as err:
            catalog.validate(document)
        assert err.value.element == "1154"


def test_d96a_inventory_report_limits_package_counts_to_line_detail(
    catalog: EdifactDirectory,
) -> None:
    # INVRPT positions 0220 and 0590 both use PAC. Only 0220 forbids DE 7224.
    body = (
        "BGM+35+INV-42+9'DTM+137:20261213:102'"
        "CPS+1'PAC+++CT'LIN+1++SKU-42:SA'QTY+145:12:PCE'CPS+2+1'PAC+6++CT'"
    )
    (document,) = read_interchanges((_interchange("INVRPT", body, body.count("'")),))
    catalog.validate(document)
    invalid = body.replace("PAC+++CT", "PAC+6++CT")
    (changed,) = read_interchanges((_interchange("INVRPT", invalid, invalid.count("'")),))
    with pytest.raises(DirectoryError, match="EDI_DIRECTORY_MESSAGE_RULE_FAILED") as err:
        catalog.validate(changed)
    assert err.value.element == "7224"


@pytest.mark.parametrize(
    ("name", "header", "detail"),
    [
        ("ORDRSP", "BGM+231+ACK-42+29'DTM+137:20261213:102'", "LIN+1++SKU-42:SA'UNS+S'"),
        ("PRICAT", "BGM+9+CAT-42+9'DTM+137:20261213:102'", "PGI+3'LIN+1++SKU-42:SA'"),
    ],
)
def test_d96a_identifies_both_message_parties_in_the_header(
    catalog: EdifactDirectory, name: str, header: str, detail: str
) -> None:
    recipient, issuer, issuer_id = (
        ("NAD+BY+BUYER::92'", "NAD+SE", "SELLER")
        if name == "ORDRSP"
        else ("NAD+MR+CATALOG-USER::92'", "NAD+MS", "CATALOG-ISSUER")
    )
    valid = f"{header}{recipient}{issuer}+{issuer_id}::91'{detail}"
    (document,) = read_interchanges((_interchange(name, valid, valid.count("'")),))
    catalog.validate(document)
    for incomplete, element in (
        (recipient, "3035"),
        (f"{recipient}{issuer}'", "3039"),
    ):
        wire = header + incomplete + detail
        (document,) = read_interchanges((_interchange(name, wire, wire.count("'")),))
        with pytest.raises(DirectoryError, match=DirectoryCode.MESSAGE_RULE) as err:
            catalog.validate(document)
        assert err.value.segment == "NAD"
        assert err.value.element == element


def test_d96a_remittance_summary_has_one_currency(catalog: EdifactDirectory) -> None:
    body = (
        "BGM+481+REM-42+9'DTM+137:20261213:102'"
        "CUX+2:EUR:11'DOC+380+INV-42'MOA+12:110:USD'"
        "UNS+S'MOA+9:100:EUR'MOA+52:5:EUR'"
    )
    (valid,) = read_interchanges((_interchange("REMADV", body, body.count("'")),))
    catalog.validate(valid)
    for contradicts in (
        body.replace("52:5:EUR", "52:5:USD"),
        body.replace("9:100:EUR", "9:100:USD").replace("52:5:EUR", "52:5:USD"),
    ):
        (invalid,) = read_interchanges((_interchange("REMADV", contradicts, body.count("'")),))
        with pytest.raises(DirectoryError, match=DirectoryCode.MESSAGE_RULE) as err:
            catalog.validate(invalid)
        assert err.value.element == "6345"


@pytest.mark.parametrize(
    ("document_type", "settlement", "valid"),
    [
        ("481", "DTM+205:20261214:102'DTM+205:202612140930:203'", True),
        ("481", "DTM+205:20261214:102'DTM+205:202612150930:203'", False),
        ("67", "DTM+205:20261214:102'DTM+205:20261215:102'", True),
    ],
)
def test_d96a_remittance_relates_to_one_settlement_date_except_disputes(
    catalog: EdifactDirectory, document_type: str, settlement: str, valid: bool
) -> None:
    body = f"BGM+{document_type}+REM-42+9'DTM+137:20261213:102'{settlement}UNS+S'MOA+9:100:EUR'"
    (document,) = read_interchanges((_interchange("REMADV", body, body.count("'")),))
    if valid:
        catalog.validate(document)
    else:
        with pytest.raises(DirectoryError, match=DirectoryCode.MESSAGE_RULE) as err:
            catalog.validate(document)
        assert err.value.element == "2380"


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
