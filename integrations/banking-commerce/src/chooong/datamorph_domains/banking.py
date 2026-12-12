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

IBAN_FORM: Final = r"\A[A-Z]{2}[0-9]{2}[A-Z0-9]{1,30}\z"
BIC_FORM: Final = r"\A[A-Z0-9]{4}[A-Z]{2}[A-Z0-9]{2}(?:[A-Z0-9]{3})?\z"
BBAN_PART: Final = re.compile(r"([1-9][0-9]?)!([anc])")
BBAN_CLASS: Final = {"a": "[A-Z]", "n": "[0-9]", "c": "[A-Z0-9]"}
MAX_BBAN_LENGTH: Final = 30
MODULUS: Final = 97
CHUNK_DIGITS: Final = 11
# At most 30 BBAN letters (60 digits), two country letters (4), and two check digits.
MAX_MOD97_DIGITS: Final = 66


class IssueCode(StrEnum):
    IBAN_FORMAT_INVALID = "IBAN_FORMAT_INVALID"
    IBAN_COUNTRY_UNSUPPORTED = "IBAN_COUNTRY_UNSUPPORTED"
    IBAN_CHECKSUM_INVALID = "IBAN_CHECKSUM_INVALID"
    BIC_FORMAT_INVALID = "BIC_FORMAT_INVALID"
    BIC_COUNTRY_UNSUPPORTED = "BIC_COUNTRY_UNSUPPORTED"


class Spacing(StrEnum):
    ASCII = "ascii"
    COMMON = "common"


class NormalizeParams(Params):
    spaces: Annotated[Spacing, Field(strict=False)] = Spacing.COMMON


class CountryFormat(Params):
    country: Annotated[str, Field(pattern=r"\A[A-Z]{2}\z")]
    bban: Annotated[str, Field(pattern=r"\A(?:[1-9][0-9]?![anc])+\z", max_length=90)]

    @model_validator(mode="after")
    def check_length(self) -> Self:
        length = sum(int(part[0]) for part in BBAN_PART.findall(self.bban))
        if length > MAX_BBAN_LENGTH:
            raise ValueError("the BBAN format must describe at most 30 characters")
        return self

    def national_pattern(self) -> str:
        bban = "".join(
            f"{BBAN_CLASS[kind]}{{{length}}}" for length, kind in BBAN_PART.findall(self.bban)
        )
        return f"{self.country}[0-9]{{2}}{bban}"


class ValidateParams(Params):
    registry_version: Annotated[str, Field(min_length=1, max_length=128, pattern=r"\S")]
    formats: Annotated[list[CountryFormat], Field(min_length=1, max_length=676)]

    @model_validator(mode="after")
    def unique_countries(self) -> Self:
        if len({item.country for item in self.formats}) != len(self.formats):
            raise ValueError("the IBAN registry contains duplicate countries")
        return self


def rule(source: pl.Expr, failed: pl.Expr, code: IssueCode, message: str) -> IssueRule:
    return IssueRule(failed.fill_null(False), code, message, source.meta.output_name())


def normalize_iban(inputs: Mapping[str, pl.Expr], params: NormalizeParams) -> ExpressionResult:
    source = inputs[VALUE]
    spaces = " " if params.spaces is Spacing.ASCII else "[ \u00a0\u202f]"
    stripped = source.str.replace_all(spaces, "")
    allowed = stripped.str.contains(r"\A[A-Za-z0-9]+\z")
    return ExpressionResult(
        pl.when(allowed).then(stripped.str.to_uppercase()),
        (
            rule(
                source,
                ~allowed,
                IssueCode.IBAN_FORMAT_INVALID,
                "IBAN must contain ASCII letters and digits after removing spaces",
            ),
        ),
    )


def iban_remainder(source: pl.Expr) -> pl.Expr:
    rearranged = pl.concat_str(source.str.slice(4), source.str.slice(0, 4))
    digits = rearranged.str.replace_many(
        list(ascii_uppercase), [str(number) for number in range(10, 36)]
    ).str.pad_start(MAX_MOD97_DIGITS, "0")
    remainder = pl.lit(0, dtype=pl.Int64)
    for offset in range(0, MAX_MOD97_DIGITS, CHUNK_DIGITS):
        chunk = digits.str.slice(offset, CHUNK_DIGITS).cast(pl.Int64, strict=False)
        remainder = (remainder * (10**CHUNK_DIGITS) + chunk) % MODULUS
    return remainder


def validate_iban(inputs: Mapping[str, pl.Expr], params: ValidateParams) -> ExpressionResult:
    source = inputs[VALUE]
    shape = source.str.contains(IBAN_FORM)
    known = source.str.slice(0, 2).is_in([item.country for item in params.formats])
    pattern = r"\A(?:" + "|".join(item.national_pattern() for item in params.formats) + r")\z"
    national = source.str.contains(pattern)
    eligible = shape & known & national
    check_digits = source.str.slice(2, 2).cast(pl.UInt8, strict=False)
    checksum = check_digits.is_between(2, 98) & (
        iban_remainder(pl.when(eligible).then(source)) == 1
    )
    return ExpressionResult(
        source,
        (
            rule(
                source,
                ~shape | (known & ~national),
                IssueCode.IBAN_FORMAT_INVALID,
                "IBAN has an invalid canonical or national format",
            ),
            rule(
                source,
                shape & ~known,
                IssueCode.IBAN_COUNTRY_UNSUPPORTED,
                "IBAN country is absent from the configured registry",
            ),
            rule(
                source,
                eligible & ~checksum,
                IssueCode.IBAN_CHECKSUM_INVALID,
                "IBAN check digits do not match",
            ),
        ),
    )


def validate_bic(inputs: Mapping[str, pl.Expr], params: NoParams) -> ExpressionResult:
    source = inputs[VALUE]
    shape = source.str.contains(BIC_FORM)
    known = source.str.slice(4, 2).is_in(sorted(ISO_ALPHA2_CODES))
    return ExpressionResult(
        source,
        (
            rule(
                source, ~shape, IssueCode.BIC_FORMAT_INVALID, "Expected an 8- or 11-character BIC"
            ),
            rule(
                source,
                shape & ~known,
                IssueCode.BIC_COUNTRY_UNSUPPORTED,
                "BIC country is not an assigned ISO 3166-1 alpha-2 code",
            ),
        ),
    )


IBAN_NORMALIZE = ExpressionPlugin(
    manifest("banking.iban.normalize", NormalizeParams), normalize_iban
)
IBAN_VALIDATE = ExpressionPlugin(manifest("banking.iban.validate", ValidateParams), validate_iban)
BIC_VALIDATE = ExpressionPlugin(manifest("banking.bic.validate", NoParams), validate_bic)
