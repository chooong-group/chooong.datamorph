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
    PluginBindingError,
)
from chooong.datamorph.plugins.common import (
    STRING_INPUT,
    VALUE,
    Params,
    checked,
    expression_manifest,
)
from chooong.datamorph.plugins.iso3166 import COUNTRIES, Country

BY_ALPHA2: Final = {country.alpha2: country for country in COUNTRIES}
ISO_ALPHA2_CODES: Final = frozenset(BY_ALPHA2)
"""Assigned alpha-2 country codes in the bundled ISO 3166-1 snapshot."""


class CodeFormat(StrEnum):
    ALPHA2 = "alpha2"
    ALPHA3 = "alpha3"
    NUMERIC = "numeric"


class IssueCode(StrEnum):
    UNKNOWN = "COUNTRY_UNKNOWN"


class Alias(Params):
    name: Annotated[str, Field(min_length=1, max_length=128)]
    alpha2: Annotated[str, Field(pattern=r"\A[A-Z]{2}\z")]


class CountryParams(Params):
    output_code: Annotated[CodeFormat, Field(strict=False)] = CodeFormat.ALPHA2
    aliases: Annotated[list[Alias], Field(max_length=1000)] = Field(default_factory=list)


def normalize_key(text: str) -> str:
    return unicodedata.normalize("NFC", text).strip().lower()


def code(country: Country, format: CodeFormat) -> str:
    match format:
        case CodeFormat.ALPHA2:
            return country.alpha2
        case CodeFormat.ALPHA3:
            return country.alpha3
        case CodeFormat.NUMERIC:
            return country.numeric


def normalize(inputs: Mapping[str, pl.Expr], params: CountryParams) -> ExpressionResult:
    aliases = {
        normalize_key(name): code(country, params.output_code)
        for country in COUNTRIES
        for name in (country.alpha2, country.alpha3, country.numeric, country.name)
    }
    for alias in params.aliases:
        key = normalize_key(alias.name)
        country = BY_ALPHA2.get(alias.alpha2)
        if not key or key in aliases or country is None:
            raise PluginBindingError(
                "params.aliases requires unique nonempty names and assigned alpha-2 targets"
            )
        aliases[key] = code(country, params.output_code)
    source = inputs[VALUE]
    text = source.str.normalize("NFC").str.strip_chars().str.to_lowercase()
    value = text.replace_strict(aliases, default=None, return_dtype=pl.String)
    return checked(
        source,
        value,
        source.is_not_null() & value.is_null(),
        IssueCode.UNKNOWN,
        "Expected an assigned country code, country name or configured alias",
    )


PLUGINS = (
    ExpressionPlugin(
        expression_manifest(
            "country.normalize", CountryParams, input_dtypes=STRING_INPUT, emits_issues=True
        ),
        normalize,
    ),
)
