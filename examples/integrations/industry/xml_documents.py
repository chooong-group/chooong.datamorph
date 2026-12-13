"""Read repeated namespaced XML records, select values and serialize a child."""

# ruff: noqa: T201

from io import BytesIO

from chooong.datamorph_specialized.xml import iter_xml_children, select_xml, serialize_xml

XML = b"""<orders xmlns="urn:example:orders">
  <order><id scheme="purchase">00042</id><line>SKU-01</line><line>SKU-02</line></order>
  <order><id scheme="purchase">00043</id><line>SKU-05</line></order>
</orders>"""


def main() -> None:
    namespaces = {"o": "urn:example:orders"}
    with BytesIO(XML) as stream:
        for order in iter_xml_children(stream):
            print(select_xml(order, "./o:id/text()", namespaces=namespaces))
            print(select_xml(order, "./o:line/text()", namespaces=namespaces))
            print(serialize_xml(order).decode("utf-8"))


if __name__ == "__main__":
    main()
