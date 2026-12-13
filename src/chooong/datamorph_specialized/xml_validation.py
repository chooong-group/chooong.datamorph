"""XML parsing with a closed external-resource resolver."""

from lxml import etree


class DenyExternal(etree.Resolver):
    def resolve(self, system_url: str | None, public_id: str | None, context: object, /) -> None:
        raise OSError("External XML resource access is forbidden")


def xml_parser(
    *, resolver: etree.Resolver | None = None, encoding: str | None = "UTF-8"
) -> etree.XMLParser[etree._Element]:
    parser = etree.XMLParser(
        encoding=encoding,
        no_network=True,
        load_dtd=False,
        resolve_entities=False,
        huge_tree=False,
        recover=False,
        remove_comments=True,
        remove_pis=True,
        collect_ids=False,
    )
    parser.resolvers.add(DenyExternal() if resolver is None else resolver)
    return parser


def parse_document(data: bytes) -> etree._Element:
    root = etree.fromstring(data, parser=xml_parser())
    if root.getroottree().docinfo.doctype:
        raise ValueError("DOCTYPE is forbidden")
    return root
