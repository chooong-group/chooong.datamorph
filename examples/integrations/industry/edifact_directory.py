"""Validate EDIFACT interchanges using an original local D.96A ZIP."""

# ruff: noqa: T201

from argparse import ArgumentParser
from pathlib import Path

from chooong.datamorph_specialized.edifact import FunctionalGroup, read_interchanges
from chooong.datamorph_specialized.edifact_directory import load_d96a

ORDERS = (
    "UNB+UNOC:3+SUPPLIER+BUYER+261213:1200+I1'"
    "UNH+1+ORDERS:D:96A:UN'BGM+220+PO-42+9'DTM+137:20261213:102'"
    "LIN+1++ITEM:SA'QTY+21:2.125:PCE'UNS+S'UNT+7+1'UNZ+1+I1'"
)


def main() -> None:
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("archive", type=Path, help="Local original d96a.zip")
    args = parser.parse_args()
    directory = load_d96a(args.archive)
    print(f"D.{directory.version} includes {len(directory.messages)} documented messages")
    for interchange in read_interchanges((ORDERS,)):
        directory.validate(interchange)
        for entry in interchange.entries:
            messages = entry.messages if isinstance(entry, FunctionalGroup) else (entry,)
            for message in messages:
                print(message.identifier.name, "accepted")


if __name__ == "__main__":
    main()
