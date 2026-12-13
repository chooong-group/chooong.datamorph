"""Validate one invoice using a local release of the chosen profile's rules."""

# ruff: noqa: T201

from argparse import ArgumentParser
from pathlib import Path
from shutil import which

from chooong.datamorph_specialized.invoice import (
    InvoiceFormat,
    InvoiceProfile,
    InvoiceStatus,
    InvoiceValidator,
    InvoiceValidatorError,
)


def main() -> None:
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("profile", type=InvoiceProfile, choices=tuple(InvoiceProfile))
    parser.add_argument("source", type=Path)
    parser.add_argument("--assets", required=True, type=Path)
    parser.add_argument("--java", default=which("java"), type=Path)
    args = parser.parse_args()
    if args.java is None:
        parser.error("Java 17 is required. Pass --java with its executable path.")
    suffix = args.source.suffix.casefold()
    if suffix not in (".pdf", ".xml"):
        parser.error("Expected an XML or PDF file.")
    format = InvoiceFormat(suffix[1:])
    runner = InvoiceValidator(java=args.java, assets=args.assets)
    try:
        with args.source.open("rb") as stream:
            data = stream.read(16 * 1024 * 1024 + 1)
        result = runner.validate(data, profile=args.profile, format=format)
    except InvoiceValidatorError as exc:
        parser.exit(2, f"{exc.code}\n")
    print(result.status, result.pack_version, *result.rule_ids)
    if result.status is InvoiceStatus.REJECTED:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
