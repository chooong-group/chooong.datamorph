"""Read and reserialize an EDIFACT interchange with two messages."""

# ruff: noqa: T201

from io import StringIO

from chooong.datamorph_specialized.edifact import Message, read_interchanges, serialize_interchange

EDI = (
    "UNB+UNOB:3+Supplier+Buyer+261211:1200+I1'"
    "UNH+1+ORDERS:D:96A:UN'BGM+220+PO1+9'UNT+3+1'"
    "UNH+2+ORDRSP:D:96A:UN'BGM+231+ACK1+9'UNT+3+2'"
    "UNZ+2+I1'"
)


def main() -> None:
    with StringIO(EDI) as stream:
        for interchange in read_interchanges(iter(lambda: stream.read(64), "")):
            for entry in interchange.entries:
                if isinstance(entry, Message):
                    print(entry.identifier.name, entry.body[0].simple(1))
            print("".join(serialize_interchange(interchange)))


if __name__ == "__main__":
    main()
