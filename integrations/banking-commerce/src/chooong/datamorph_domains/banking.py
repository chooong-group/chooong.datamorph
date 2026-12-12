"""Offline IBAN and BIC operations using national formats provided by the host."""

import re
from collections.abc import Mapping
from enum import StrEnum
from string import ascii_uppercase
from typing import Annotated, Final, Self

import polars as pl
from chooong.datamorph_domains.common import VALUE, NoParams, Params, manifest
from pydantic import Field, model_validator

from chooong.datamorph.plugins import ExpressionPlugin, ExpressionResult, IssueRule
from chooong.datamorph.plugins.country import ISO_ALPHA2_CODES

_IBAN_FORM: Final = r"\A[A-Z]{2}[0-9]{2}[A-Z0-9]{1,30}\z"
_BIC_FORM: Final = r"\A[A-Z0-9]{4}[A-Z]{2}[A-Z0-9]{2}(?:[A-Z0-9]{3})?\z"
_BBAN_PART: Final = re.compile(r"([1-9][0-9]?)!([anc])")
_BBAN_CLASS: Final = {"a": "[A-Z]", "n": "[0-9]", "c": "[A-Z0-9]"}
_MAX_BBAN_LENGTH: Final = 30
_MODULUS: Final = 97
_CHUNK_DIGITS: Final = 11
# At most 30 BBAN letters (60 digits), two country letters (4), and two check digits.
_MAX_MOD97_DIGITS: Final = 66


class _IssueCode(StrEnum):
    IBAN_FORMAT_INVALID = "IBAN_FORMAT_INVALID"
    IBAN_COUNTRY_UNSUPPORTED = "IBAN_COUNTRY_UNSUPPORTED"
    IBAN_CHECKSUM_INVALID = "IBAN_CHECKSUM_INVALID"
    BIC_FORMAT_INVALID = "BIC_FORMAT_INVALID"
    BIC_COUNTRY_UNSUPPORTED = "BIC_COUNTRY_UNSUPPORTED"


class _Spacing(StrEnum):
    ASCII = "ascii"
    COMMON = "common"


class _NormalizeParams(Params):
    spaces: Annotated[_Spacing, Field(strict=False)] = _Spacing.COMMON


class _CountryFormat(Params):
    country: Annotated[str, Field(pattern=r"\A[A-Z]{2}\z")]
    bban: Annotated[str, Field(pattern=r"\A(?:[1-9][0-9]?![anc])+\z", max_length=90)]

    @model_validator(mode="after")
    def _check_length(self) -> Self:
        length = sum(int(part[0]) for part in _BBAN_PART.findall(self.bban))
        if length > _MAX_BBAN_LENGTH:
            raise ValueError("the BBAN format must describe at most 30 characters")
        return self

    def national_pattern(self) -> str:
        bban = "".join(
            f"{_BBAN_CLASS[kind]}{{{length}}}" for length, kind in _BBAN_PART.findall(self.bban)
        )
        return f"{self.country}[0-9]{{2}}{bban}"


class _ValidateParams(Params):
    registry_version: Annotated[str, Field(min_length=1, max_length=128, pattern=r"\S")]
    formats: Annotated[list[_CountryFormat], Field(min_length=1, max_length=676)]

    @model_validator(mode="after")
    def _unique_countries(self) -> Self:
        if len({item.country for item in self.formats}) != len(self.formats):
            raise ValueError("the IBAN registry contains duplicate countries")
        return self


def _rule(source: pl.Expr, failed: pl.Expr, code: _IssueCode, message: str) -> IssueRule:
    return IssueRule(failed.fill_null(False), code, message, source.meta.output_name())


def _normalize_iban(inputs: Mapping[str, pl.Expr], params: _NormalizeParams) -> ExpressionResult:
    source = inputs[VALUE]
    spaces = " " if params.spaces is _Spacing.ASCII else "[ \u00a0\u202f]"
    stripped = source.str.replace_all(spaces, "")
    allowed = stripped.str.contains(r"\A[A-Za-z0-9]+\z")
    return ExpressionResult(
        pl.when(allowed).then(stripped.str.to_uppercase()),
        (
            _rule(
                source,
                ~allowed,
                _IssueCode.IBAN_FORMAT_INVALID,
                "IBAN must contain ASCII letters and digits after removing spaces",
            ),
        ),
    )


def _iban_remainder(source: pl.Expr) -> pl.Expr:
    rearranged = pl.concat_str(source.str.slice(4), source.str.slice(0, 4))
    digits = rearranged.str.replace_many(
        list(ascii_uppercase), [str(number) for number in range(10, 36)]
    ).str.pad_start(_MAX_MOD97_DIGITS, "0")
    remainder = pl.lit(0, dtype=pl.Int64)
    for offset in range(0, _MAX_MOD97_DIGITS, _CHUNK_DIGITS):
        chunk = digits.str.slice(offset, _CHUNK_DIGITS).cast(pl.Int64, strict=False)
        remainder = (remainder * (10**_CHUNK_DIGITS) + chunk) % _MODULUS
    return remainder


def _validate_iban(inputs: Mapping[str, pl.Expr], params: _ValidateParams) -> ExpressionResult:
    source = inputs[VALUE]
    shape = source.str.contains(_IBAN_FORM)
    known = source.str.slice(0, 2).is_in([item.country for item in params.formats])
    pattern = r"\A(?:" + "|".join(item.national_pattern() for item in params.formats) + r")\z"
    national = source.str.contains(pattern)
    eligible = shape & known & national
    check_digits = source.str.slice(2, 2).cast(pl.UInt8, strict=False)
    checksum = check_digits.is_between(2, 98) & (
        _iban_remainder(pl.when(eligible).then(source)) == 1
    )
    return ExpressionResult(
        source,
        (
            _rule(
                source,
                ~shape | (known & ~national),
                _IssueCode.IBAN_FORMAT_INVALID,
                "IBAN has an invalid canonical or national format",
            ),
            _rule(
                source,
                shape & ~known,
                _IssueCode.IBAN_COUNTRY_UNSUPPORTED,
                "IBAN country is absent from the configured registry",
            ),
            _rule(
                source,
                eligible & ~checksum,
                _IssueCode.IBAN_CHECKSUM_INVALID,
                "IBAN check digits do not match",
            ),
        ),
    )


def _validate_bic(inputs: Mapping[str, pl.Expr], params: NoParams) -> ExpressionResult:
    source = inputs[VALUE]
    shape = source.str.contains(_BIC_FORM)
    known = source.str.slice(4, 2).is_in(sorted(ISO_ALPHA2_CODES))
    return ExpressionResult(
        source,
        (
            _rule(
                source, ~shape, _IssueCode.BIC_FORMAT_INVALID, "Expected an 8- or 11-character BIC"
            ),
            _rule(
                source,
                shape & ~known,
                _IssueCode.BIC_COUNTRY_UNSUPPORTED,
                "BIC country is not an assigned ISO 3166-1 alpha-2 code",
            ),
        ),
    )


IBAN_NORMALIZE = ExpressionPlugin(
    manifest("banking.iban.normalize", _NormalizeParams), _normalize_iban
)
IBAN_VALIDATE = ExpressionPlugin(manifest("banking.iban.validate", _ValidateParams), _validate_iban)
BIC_VALIDATE = ExpressionPlugin(manifest("banking.bic.validate", NoParams), _validate_bic)
