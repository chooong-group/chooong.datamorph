"""Contracts for the EDIFACT wire format and the offline XML utilities."""

from collections.abc import Iterator
from dataclasses import replace
from io import BytesIO

import pytest
from lxml import etree

from chooong.datamorph_specialized.edifact import (
    Charset,
    EdifactCode,
    EdifactError,
    EdifactLimits,
    FunctionalGroup,
    Message,
    read_interchanges,
    serialize_interchange,
)
from chooong.datamorph_specialized.ubl import ubl_document_types, ubl_schema
from chooong.datamorph_specialized.xml import (
    XmlError,
    XmlErrorCode,
    XmlLimits,
    compile_schematron,
    compile_xsd,
    iter_xml_children,
    parse_xml,
    select_xml,
    serialize_xml,
)

GROUPED = (
    "UNB+UNOB:3+Sender+Receiver+260101:1200+I1'"
    "UNG+INVOIC+Sender+Receiver+260101:1200+G1+UN+D:96A'"
    "UNH+17+INVOIC:D:96A:UN'FTX+AAI+++Order?+1??'UNT+3+17'"
    "UNH+18+INVOIC:D:96A:UN'FTX+AAI+++Order?:2'UNT+3+18'"
    "UNE+2+G1'UNZ+1+I1'"
)
REPEATED = (
    "UNA;|,!*~UNB|UNOC;4|Sender|Receiver|20260101;1200|I2~"
    "UNH|2|ORDERS;D;96A;UN~PIA|1|réf!*A;SA*refB;BP~UNT|3|2~UNZ|1|I2~"
)


def test_edifact_round_trip_with_multiple_envelopes_and_repetitions() -> None:
    text = GROUPED + "\r\n" + REPEATED
    first, second = read_interchanges(text[index : index + 7] for index in range(0, len(text), 7))
    assert first.charset is Charset.UNOB
    group = first.entries[0]
    assert isinstance(group, FunctionalGroup)
    assert [message.identifier.name for message in group.messages] == ["INVOIC", "INVOIC"]
    assert group.messages[0].body[0].elements[3] == (("Order+1?",),)
    assert group.messages[1].body[0].elements[3] == (("Order:2",),)
    assert second.charset is Charset.UNOC
    message = second.entries[0]
    assert isinstance(message, Message)
    assert message.body[0].elements[1] == (("réf*A", "SA"), ("refB", "BP"))
    assert "".join(serialize_interchange(first)) == GROUPED
    assert "".join(serialize_interchange(second)) == REPEATED


def test_edifact_extended_repertoires_in_decoded_text() -> None:
    for syntax, text in (("UNOI", "مرحبا"), ("UNOL", "€"), ("UNOY", "東京")):
        wire = REPEATED.replace("UNOC;4", f"{syntax};4").replace("réf", text)
        (interchange,) = read_interchanges((wire,))
        assert "".join(serialize_interchange(interchange)) == wire
        message = interchange.entries[0]
        assert isinstance(message, Message)
        assert message.body[0].elements[1][0][0] == text + "*A"


@pytest.mark.parametrize(
    ("syntax", "wire_value", "expected"),
    [
        ("UNOW", b"Livrer \x1b%G\xe6\x9d\xb1\xe4\xba\xac\x1b%@", "Livrer 東京"),
        ("UNOX", b"Dispatch \x1b$BF|K\\\x1b(B", "Dispatch 日本"),
        ("UNOX", b"\x1b-F\xc1\xc8\xc7\xcd\xc1", "ΑΘΗΝΑ"),
        ("UNOX", b"\x1b-F\x0eAHGMA\x0f", "ΑΘΗΝΑ"),
    ],
)
def test_edifact_wire_code_extensions(syntax: str, wire_value: bytes, expected: str) -> None:
    from chooong.datamorph_specialized.edifact_bytes import (
        read_encoded_interchange,
        serialize_encoded_interchange,
    )

    raw = (
        f"UNB+{syntax}:4+SUPPLIER+BUYER+20261213:1200+I1'".encode()
        + b"UNH+42+ORDERS:D:96A:UN'FTX+AAI+++"
        + wire_value
        + b"'UNT+3+42'UNZ+1+I1'"
    )
    document = read_encoded_interchange(raw, preserve_layout=True)
    (message,) = document.entries
    assert isinstance(message, Message)
    assert message.body[0].simple(3) == expected
    assert serialize_encoded_interchange(document) == raw
    note = replace(message.body[0], elements=((("AAI",),), (("",),), (("",),), (("München",),)))
    changed = replace(document, entries=(replace(message, body=(note,)),))
    encoded = serialize_encoded_interchange(changed)
    assert encoded == raw.replace(wire_value, b"M\x1b%G\xc3\xbc\x1b%@nchen")
    (updated,) = read_encoded_interchange(encoded).entries
    assert isinstance(updated, Message)
    assert updated.body[0].simple(3) == "München"


@pytest.mark.parametrize(
    ("syntax", "value", "code"),
    [
        ("UNOW", b"\x1b%G\xed\xa0\x80\x1b%@", EdifactCode.SYNTAX),
        ("UNOW", b"\x1b%G\xe6\x9d\xb1", EdifactCode.SYNTAX),
        ("UNOW", b"\x1b%Gabc+123\x1b%@", EdifactCode.SYNTAX),
        ("UNOX", b"\x1b$BF\x1b(B", EdifactCode.SYNTAX),
        ("UNOX", b"\xc1", EdifactCode.SYNTAX),
        ("UNOX", b"\x1b(Zsample", EdifactCode.PROFILE),
    ],
)
def test_edifact_invalid_wire_code_extensions(syntax: str, value: bytes, code: EdifactCode) -> None:
    from chooong.datamorph_specialized.edifact_bytes import read_encoded_interchange

    raw = (
        f"UNB+{syntax}:4+SUPPLIER+BUYER+20261213:1200+I1'".encode()
        + b"UNH+42+ORDERS:D:96A:UN'FTX+AAI+++"
        + value
        + b"'UNT+3+42'UNZ+1+I1'"
    )
    with pytest.raises(EdifactError, match=code):
        read_encoded_interchange(raw)


@pytest.mark.parametrize(
    ("text", "code"),
    [
        (GROUPED.replace("UNT+3+17'", "UNT+2+17'"), EdifactCode.SYNTAX),
        (GROUPED.replace("INVOIC:D:96A:UN'FTX", "ORDERS:D:96A:UN'FTX", 1), EdifactCode.SYNTAX),
        (GROUPED.replace("UNOB:3+Sender", "UNOB:3+"), EdifactCode.SYNTAX),
        (GROUPED.replace("260101:1200", "261301:1200", 1), EdifactCode.SYNTAX),
        (
            GROUPED.replace("UNH+18+", "UNH+17+").replace("UNT+3+18'", "UNT+3+17'"),
            EdifactCode.SYNTAX,
        ),
        (GROUPED.replace("UNE+2+G1'", "UNE+2+G2'"), EdifactCode.SYNTAX),
        (GROUPED.replace("UNZ+1+I1'", "UNZ+2+I1'"), EdifactCode.SYNTAX),
        (GROUPED.replace("UNOB:3", "UNOX:3"), EdifactCode.PROFILE),
        (REPEATED.replace("réf!*", "réf!z"), EdifactCode.SYNTAX),
        (REPEATED.replace("réf", "€"), EdifactCode.SYNTAX),
    ],
)
def test_edifact_rejects_bad_envelopes_and_syntax(text: str, code: EdifactCode) -> None:
    with pytest.raises(EdifactError, match=code):
        list(read_interchanges((text,)))


def test_edifact_yields_before_reading_other_interchanges_and_bounds_input() -> None:
    def chunks() -> Iterator[str]:
        yield GROUPED
        pytest.fail("the next interchange was read before the first was returned")

    stream = read_interchanges(chunks())
    assert next(stream).header.simple(4) == "I1"
    with pytest.raises(EdifactError, match=EdifactCode.LIMIT):
        list(
            read_interchanges(
                (GROUPED,), limits=EdifactLimits(max_segment_chars=64, max_interchange_chars=180)
            )
        )


def test_every_ubl_document_schema_compiles_offline() -> None:
    catalog = ubl_document_types()
    assert len(catalog) == 65
    for document in catalog:
        schema = ubl_schema(document.root)
        assert schema is not None
        assert not schema.validate(etree.Element(document.root))


def test_xml_xpath_catalog_and_serialization() -> None:
    root = parse_xml(
        '<?xml version="1.0" encoding="ISO-8859-1"?><n:root xmlns:n="urn:items">'
        '<n:item id="001">réf</n:item><n:item id="002"/></n:root>'.encode("latin-1")
    )
    ns = {"n": "urn:items"}
    assert select_xml(root, "./n:item/@id", namespaces=ns) == ("001", "002")
    assert select_xml(root, ".//n:item/text()", namespaces=ns) == ("réf",)
    with pytest.raises(XmlError, match=XmlErrorCode.XPATH):
        select_xml(root, ".//n:item[true()]", namespaces=ns)
    assert select_xml(parse_xml(serialize_xml(root)), "./n:item/@id", namespaces=ns) == (
        "001",
        "002",
    )

    library = b"""<xs:schema xmlns:xs="http://www.w3.org/2001/XMLSchema">
      <xs:element name="root" type="xs:positiveInteger"/>
    </xs:schema>"""
    main = b"""<xs:schema xmlns:xs="http://www.w3.org/2001/XMLSchema">
      <xs:include schemaLocation="lib.xsd"/>
    </xs:schema>"""
    schema = compile_xsd("main.xsd", {"main.xsd": main, "lib.xsd": library})
    assert schema.validate(parse_xml(b"<root>3</root>"))
    assert not schema.validate(parse_xml(b"<root>0</root>"))
    remote = main.replace(b"lib.xsd", b"https://example.invalid/lib.xsd")
    with pytest.raises(XmlError, match=XmlErrorCode.SCHEMA):
        compile_xsd("main.xsd", {"main.xsd": remote, "lib.xsd": library})


def test_xml_stream_records_and_rejects_doctype_or_resource_exhaustion() -> None:
    content = b"<root xmlns='urn:items'>" + b"<item>value</item>" * 300 + b"</root>"
    stream = BytesIO(content)
    children = iter_xml_children(stream, limits=XmlLimits(max_bytes=160))
    first = next(children)
    assert first.tag == "{urn:items}item"
    assert stream.tell() < len(content)
    assert sum(item.text == "value" for item in children) == 299
    assert first.text == "value"
    with pytest.raises(XmlError, match=XmlErrorCode.LIMIT):
        list(
            iter_xml_children(
                BytesIO(b"<root><item>" + b"X" * 300 + b"</item></root>"),
                limits=XmlLimits(max_bytes=160),
            )
        )
    with pytest.raises(XmlError, match=XmlErrorCode.SYNTAX):
        next(iter_xml_children(BytesIO(b"<!DOCTYPE root><root><item/></root>")))


def test_local_schematron_checks_business_rules_and_cannot_read_resources() -> None:
    data = b"""<schema xmlns="http://purl.oclc.org/dsdl/schematron">
      <phase id="order"><active pattern="order-rules"/></phase>
      <pattern id="order-rules">
        <rule context="order">
          <assert test="quantity &gt; 0">Quantity must be positive.</assert>
        </rule>
      </pattern>
    </schema>"""
    rules = compile_schematron(data, phase="order")
    assert rules.validate(parse_xml(b"<order><quantity>1</quantity></order>"))
    assert not rules.validate(parse_xml(b"<order><quantity>0</quantity></order>"))
    with pytest.raises(XmlError, match=XmlErrorCode.RULES):
        compile_schematron(data, phase="missing")
    external = data.replace(b"quantity &gt; 0", b"document('file:///untrusted.xml')/*")
    with pytest.raises(XmlError, match=XmlErrorCode.RULES):
        compile_schematron(external).validate(parse_xml(b"<order/>"))


def test_edifact_round_trip_can_preserve_line_endings_and_advice_layout() -> None:
    with_advice = REPEATED.replace("~UNB", "~\r\nUNB").replace("~UNT", "~\nUNT")
    wire = "\r\n" + GROUPED.replace("'UNG", "'\nUNG") + "\n\r\n" + with_advice + "\r\n\n"
    chunks = (wire[index : index + 3] for index in range(0, len(wire), 3))
    restored = "".join(
        part
        for item in read_interchanges(chunks, preserve_layout=True)
        for part in serialize_interchange(item)
    )
    assert restored == wire
