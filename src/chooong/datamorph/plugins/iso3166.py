"""Assigned ISO 3166-1 entries from wooorm/iso-3166 3.0.0 (MIT)."""

from dataclasses import dataclass
from typing import Final

from chooong.datamorph.rust import _iso3166_table


@dataclass(frozen=True, slots=True)
class Country:
    alpha2: str
    alpha3: str
    numeric: str
    name: str


def _country(line: str) -> Country:
    alpha2, alpha3, numeric, name = line.split("\t")
    return Country(alpha2, alpha3, numeric, name)


COUNTRIES: Final = tuple(_country(line) for line in _iso3166_table().splitlines())
