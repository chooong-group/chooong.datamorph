"""Manufacturer part numbers, catalog keys, package aliases and declaration metadata."""

from collections.abc import Mapping, Sequence
from enum import StrEnum
from typing import Annotated, Final, Self

import polars as pl
from pydantic import Field, field_validator, model_validator

from chooong.datamorph.plugins import (
    ExpressionPlugin,
    ExpressionResult,
    InputDType,
    IssueRule,
    PluginBindingError,
)
from chooong.datamorph.plugins.authoring import Params, check_pattern, expression_manifest

MANUFACTURER: Final = "manufacturer_id"
MPN: Final = "mpn"
PACKAGE: Final = "package_label"
DATE: Final = "issued_on"
MAX_CATALOG: Final = 16_384
MAX_MANUFACTURERS: Final = 32
TEXT = Annotated[str, Field(max_length=128, pattern=r"\S")]
LABEL = Annotated[str, Field(pattern=r"\A[\x21-\x7e](?:[\x20-\x7e]{0,126}[\x21-\x7e])?\z")]


class CurrencyCode(StrEnum):
    MPN_INVALID = "MPN_FORMAT_INVALID"
    MPN_UNKNOWN = "MPN_PROFILE_UNKNOWN"
    PART_UNKNOWN = "ELECTRONICS_PART_UNKNOWN"
    PACKAGE_UNKNOWN = "PACKAGE_CODE_UNKNOWN"
    PACKAGE_AMBIGUOUS = "PACKAGE_CODE_AMBIGUOUS"
    METADATA_REQUIRED = "DECLARATION_METADATA_REQUIRED"


class Versioned(Params):
    source: TEXT
    version: LABEL


class Manufacturer(Params):
    manufacturer_id: LABEL
    pattern: Annotated[str, Field(min_length=1, max_length=128)]
    trim: bool = False
    uppercase: bool = False

    @field_validator("pattern")
    @classmethod
    def check_pattern(cls, pattern: str) -> str:
        full = rf"\A(?:{pattern})\z"
        try:
            check_pattern(full)
        except PluginBindingError:
            raise ValueError("An MPN profile contains an invalid regex") from None
        return full


class MpnParams(Versioned):
    profiles: Annotated[list[Manufacturer], Field(min_length=1, max_length=MAX_MANUFACTURERS)]

    @model_validator(mode="after")
    def check_keys(self) -> Self:
        if len({profile.manufacturer_id for profile in self.profiles}) != len(self.profiles):
            raise ValueError("The MPN snapshot contains duplicate manufacturer profiles")
        return self


def normalize_mpn(inputs: Mapping[str, pl.Expr], params: MpnParams) -> ExpressionResult:
    manufacturer, mpn = inputs[MANUFACTURER], inputs[MPN]
    present = manufacturer.is_not_null() & mpn.is_not_null()
    known = manufacturer.is_in([profile.manufacturer_id for profile in params.profiles]).fill_null(
        False
    )
    results: list[pl.Expr] = []
    for profile in params.profiles:
        text = mpn.str.strip_chars(" \t\r\n") if profile.trim else mpn
        ascii_ok = text.str.contains(r"\A[\x21-\x7e](?:[\x20-\x7e]{0,126}[\x21-\x7e])?\z")
        normalized = text.str.to_uppercase() if profile.uppercase else text
        valid = ascii_ok & normalized.str.contains(profile.pattern)
        results.append(pl.when((manufacturer == profile.manufacturer_id) & valid).then(normalized))
    value = pl.coalesce(results)
    return ExpressionResult(
        value,
        (
            IssueRule(
                present & ~known,
                CurrencyCode.MPN_UNKNOWN,
                "No MPN profile for this manufacturer",
                manufacturer.meta.output_name(),
            ),
            IssueRule(
                present & known & value.is_null(),
                CurrencyCode.MPN_INVALID,
                "Part number does not match the manufacturer profile",
                mpn.meta.output_name(),
            ),
        ),
    )


class Part(Params):
    manufacturer_id: LABEL
    mpn: LABEL
    product_id: LABEL
    package_code: LABEL

    def key(self) -> str:
        return f"{len(self.manufacturer_id)}:{self.manufacturer_id}{self.mpn}"


class BomParams(Versioned):
    entries: Annotated[list[Part], Field(max_length=MAX_CATALOG)]

    @model_validator(mode="after")
    def check_keys(self) -> Self:
        if len({entry.key() for entry in self.entries}) != len(self.entries):
            raise ValueError("The BOM contains duplicate manufacturer and MPN pairs")
        return self


def build_index(key: pl.Expr, keys: Sequence[str]) -> pl.Expr:
    return key.cast(pl.Enum(list(keys)), strict=False).to_physical()


def text_at(index: pl.Expr, values: list[str]) -> pl.Expr:
    return pl.lit(values, dtype=pl.List(pl.String())).list.get(index, null_on_oob=True)


def bom(inputs: Mapping[str, pl.Expr], params: BomParams) -> ExpressionResult:
    manufacturer, mpn = inputs[MANUFACTURER], inputs[MPN]
    # Catalog manufacturer IDs are ASCII. Length-prefix encoding avoids delimiter collisions.
    key = pl.concat_str(manufacturer.str.len_bytes(), pl.lit(":"), manufacturer, mpn)
    index = build_index(key, [entry.key() for entry in params.entries])
    value = pl.struct(
        text_at(index, [entry.product_id for entry in params.entries]).alias("product_id"),
        text_at(index, [entry.package_code for entry in params.entries]).alias("package_code"),
        pl.lit(params.version).alias("snapshot_version"),
    )
    return ExpressionResult(
        pl.when(index.is_not_null()).then(value),
        (
            IssueRule(
                key.is_not_null() & index.is_null(),
                CurrencyCode.PART_UNKNOWN,
                "Manufacturer and MPN are absent from the BOM snapshot",
                mpn.meta.output_name(),
            ),
        ),
    )


class System(StrEnum):
    METRIC = "metric"
    IMPERIAL = "imperial"


class Alias(Params):
    label: LABEL
    package_code: LABEL
    measurement_system: Annotated[System, Field(strict=False)] | None = None


class PackageParams(Versioned):
    measurement_system: Annotated[System, Field(strict=False)] | None = None
    entries: Annotated[list[Alias], Field(min_length=1, max_length=MAX_CATALOG)]

    @model_validator(mode="after")
    def check_aliases(self) -> Self:
        keys: set[tuple[str, System | None]] = set()
        general: set[str] = set()
        specific: set[str] = set()
        for entry in self.entries:
            key = (entry.label, entry.measurement_system)
            if key in keys:
                raise ValueError("The package snapshot contains duplicate aliases")
            keys.add(key)
            (general if entry.measurement_system is None else specific).add(entry.label)
        if general & specific:
            raise ValueError("An alias cannot be both unit-independent and unit-specific")
        return self


def package(inputs: Mapping[str, pl.Expr], params: PackageParams) -> ExpressionResult:
    source = inputs[PACKAGE]
    labels = {
        entry.label: entry.package_code
        for entry in params.entries
        if entry.measurement_system is None or entry.measurement_system is params.measurement_system
    }
    value = text_at(build_index(source, list(labels)), list(labels.values()))
    needs_system = (
        source.is_in(
            sorted(
                {entry.label for entry in params.entries if entry.measurement_system is not None}
            )
        ).fill_null(False)
        if params.measurement_system is None
        else pl.lit(False)
    )
    field = source.meta.output_name()
    return ExpressionResult(
        value,
        (
            IssueRule(
                needs_system,
                CurrencyCode.PACKAGE_AMBIGUOUS,
                "This package label requires a measurement system",
                field,
            ),
            IssueRule(
                source.is_not_null() & value.is_null() & ~needs_system,
                CurrencyCode.PACKAGE_UNKNOWN,
                "Package label is absent from the configured profile",
                field,
            ),
        ),
    )


METADATA_TEXT: Final = ("issuer", "reference", "document_version", MANUFACTURER, MPN)
METADATA_ROLES: Final = (*METADATA_TEXT, DATE)


def declaration(inputs: Mapping[str, pl.Expr], params: Versioned) -> ExpressionResult:
    missing = tuple(
        ~inputs[role].str.contains(r"\S").fill_null(False)
        if role != DATE
        else inputs[role].is_null()
        for role in METADATA_ROLES
    )
    rules = tuple(
        IssueRule(
            mask,
            CurrencyCode.METADATA_REQUIRED,
            "Required declaration metadata is missing",
            inputs[role].meta.output_name(),
        )
        for role, mask in zip(METADATA_ROLES, missing, strict=True)
    )
    value = pl.struct(
        *(inputs[role].alias(role) for role in METADATA_ROLES),
        pl.lit(params.version).alias("profile_version"),
        pl.lit(True).alias("metadata_complete"),
    )
    return ExpressionResult(pl.when(~pl.any_horizontal(missing)).then(value), rules)


PART_ROLES: Final = (MANUFACTURER, MPN)
PART_INPUTS: Final = tuple(InputDType(role, pl.String()) for role in PART_ROLES)
NORMALIZE_MPN = ExpressionPlugin(
    expression_manifest(
        "electronics.mpn.normalize",
        MpnParams,
        input_roles=PART_ROLES,
        input_dtypes=PART_INPUTS,
        emits_issues=True,
    ),
    normalize_mpn,
)
LOOKUP_BOM = ExpressionPlugin(
    expression_manifest(
        "electronics.bom.lookup",
        BomParams,
        input_roles=PART_ROLES,
        input_dtypes=PART_INPUTS,
        emits_issues=True,
    ),
    bom,
)
NORMALIZE_PACKAGE = ExpressionPlugin(
    expression_manifest(
        "electronics.package.normalize",
        PackageParams,
        input_roles=(PACKAGE,),
        input_dtypes=(InputDType(PACKAGE, pl.String()),),
        emits_issues=True,
    ),
    package,
)
VALIDATE_DECLARATION_METADATA = ExpressionPlugin(
    expression_manifest(
        "electronics.declaration.validate_metadata",
        Versioned,
        input_roles=METADATA_ROLES,
        input_dtypes=(
            *tuple(InputDType(role, pl.String()) for role in METADATA_TEXT),
            InputDType(DATE, pl.Date()),
        ),
        emits_issues=True,
    ),
    declaration,
)
