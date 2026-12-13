"""Verify an original UNECE directory and emit its reproducible release inventory."""

# ruff: noqa: T201

import argparse
import json
from dataclasses import asdict
from pathlib import Path
from tempfile import TemporaryDirectory

from chooong.datamorph_specialized.edifact_directory import (
    DirectoryError,
    DirectoryRelease,
    EdifactDirectory,
    directory_releases,
    load_directory,
)


def install_archive(source: Path, destination: Path, release: DirectoryRelease) -> EdifactDirectory:
    directory = destination / release.version
    directory.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=directory) as work:
        staged = Path(work) / "original.zip"
        with source.open("rb") as stream:
            staged.write_bytes(stream.read(release.size + 1))
        catalog = load_directory(staged, version=release.version)
        staged.replace(directory / "original.zip")
    return catalog


def main() -> None:
    releases = {release.version: release for release in directory_releases()}
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("version", choices=tuple(releases))
    parser.add_argument("archive", type=Path, help="Local original UNECE release archive")
    parser.add_argument("--install-to", type=Path, help="Atomically provision VERSION/original.zip")
    args = parser.parse_args()
    try:
        if args.install_to is None:
            directory = load_directory(args.archive, version=args.version)
        else:
            directory = install_archive(args.archive, args.install_to, releases[args.version])
    except DirectoryError as exc:
        parser.exit(1, f"{exc.code}\n")
    except OSError:
        parser.exit(1, "Could not read or provision the EDIFACT archive\n")
    print(
        json.dumps(
            {
                **asdict(releases[directory.version]),
                "agency": "UN",
                "message_version": "D",
                "license": "https://service.unece.org/trade/untdid/license.htm",
                "messages": sorted(directory.messages),
            },
            indent=2,
            sort_keys=True,
        )
    )


if __name__ == "__main__":
    main()
