"""Bundle the unmodified normative XSDs from the OASIS UBL 2.1 release."""

import argparse
from hashlib import file_digest
from pathlib import Path, PurePosixPath
from typing import Final
from zipfile import ZIP_DEFLATED, ZipFile, ZipInfo

RELEASE_SHA256: Final = "60b80d76394a8a2add90723ecb8e0e2e9d826775de9749df37a72d60703f86ed"
SCHEMA_COUNT: Final = 79
PACKAGE: Final = Path(__file__).resolve().parents[1] / "src/chooong/datamorph_specialized"


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("release", type=Path, help="OASIS os-UBL-2.1 release ZIP")
    args = parser.parse_args()
    with args.release.open("rb") as source:
        if file_digest(source, "sha256").hexdigest() != RELEASE_SHA256:
            parser.error("unexpected SHA-256 for the UBL 2.1 release")
        source.seek(0)
        with ZipFile(source) as original:
            xsd = [
                name
                for name in original.namelist()
                if PurePosixPath(name).match("xsd/common/*.xsd")
                or PurePosixPath(name).match("xsd/maindoc/*.xsd")
            ]
            if len(xsd) != SCHEMA_COUNT:
                parser.error("unexpected number of normative UBL 2.1 schemas")
            with ZipFile(PACKAGE / "ubl_2_1.zip", "w") as archive:
                for name in sorted(xsd):
                    archive.writestr(ZipInfo(name), original.read(name), compress_type=ZIP_DEFLATED)


if __name__ == "__main__":
    main()
