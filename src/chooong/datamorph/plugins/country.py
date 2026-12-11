"""Normalize assigned ISO 3166-1 codes and country names."""

import unicodedata
from collections.abc import Mapping
from enum import StrEnum
from typing import Annotated, Final

import polars as pl
from pydantic import Field

from chooong.datamorph.core.plugin_api import (
    ExpressionPlugin,
    ExpressionResult,
    _PluginBindingError,
)
from chooong.datamorph.plugins._iso3166 import _COUNTRIES, _Country
from chooong.datamorph.plugins.common import _STRING_INPUT, _VALUE, _checked, _manifest, _Params

_BY_ALPHA2: Final = {country.alpha2: country for country in _COUNTRIES}
ISO_ALPHA2_CODES: Final = frozenset(_BY_ALPHA2)
"""Assigned alpha-2 country codes in the bundled ISO 3166-1 snapshot."""


class _CodeFormat(StrEnum):
    ALPHA2 = "alpha2"
    ALPHA3 = "alpha3"
    NUMERIC = "numeric"


class _IssueCode(StrEnum):
    UNKNOWN = "COUNTRY_UNKNOWN"


class _Alias(_Params):
    name: Annotated[str, Field(min_length=1, max_length=128)]
    alpha2: Annotated[str, Field(pattern=r"\A[A-Z]{2}\z")]


class _CountryParams(_Params):
    output_code: Annotated[_CodeFormat, Field(strict=False)] = _CodeFormat.ALPHA2
    aliases: Annotated[list[_Alias], Field(max_length=1000)] = Field(default_factory=list)


def _key(text: str) -> str:
    return unicodedata.normalize("NFC", text).strip().lower()


def _code(country: _Country, format: _CodeFormat) -> str:
    match format:
        case _CodeFormat.ALPHA2:
            return country.alpha2
        case _CodeFormat.ALPHA3:
            return country.alpha3
        case _CodeFormat.NUMERIC:
            return country.numeric


def _normalize(inputs: Mapping[str, pl.Expr], params: _CountryParams) -> ExpressionResult:
    aliases = {
        _key(name): _code(country, params.output_code)
        for country in _COUNTRIES
        for name in (country.alpha2, country.alpha3, country.numeric, country.name)
    }
    for alias in params.aliases:
        key = _key(alias.name)
        country = _BY_ALPHA2.get(alias.alpha2)
        if not key or key in aliases or country is None:
            raise _PluginBindingError(
                "params.aliases requires unique nonempty names and assigned alpha-2 targets"
            )
        aliases[key] = _code(country, params.output_code)
    source = inputs[_VALUE]
    text = source.str.normalize("NFC").str.strip_chars().str.to_lowercase()
    value = text.replace_strict(aliases, default=None, return_dtype=pl.String)
    return _checked(
        source,
        value,
        source.is_not_null() & value.is_null(),
        _IssueCode.UNKNOWN,
        "Expected an assigned country code, country name or configured alias",
    )


PLUGINS = (
    ExpressionPlugin(
        _manifest(
            "country.normalize", _CountryParams, input_dtypes=_STRING_INPUT, emits_issues=True
        ),
        _normalize,
    ),
)
