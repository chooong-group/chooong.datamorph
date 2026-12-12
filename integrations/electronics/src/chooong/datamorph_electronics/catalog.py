"""Manufacturer part numbers, catalog keys, package aliases and declaration metadata."""

from collections.abc import Mapping, Sequence
from enum import StrEnum
from typing import Annotated, Final, Self

import polars as pl
from pydantic import Field, field_validator, model_validator

from chooong.datamorph.core.plugin_api import _PluginBindingError
from chooong.datamorph.plugins import ExpressionPlugin, ExpressionResult, InputDType, IssueRule
from chooong.datamorph.plugins.common import _check_pattern, _manifest, _Params

_MANUFACTURER: Final = "manufacturer_id"
_MPN: Final = "mpn"
_PACKAGE: Final = "package_label"
_DATE: Final = "issued_on"
_MAX_CATALOG: Final = 16_384
_MAX_MANUFACTURERS: Final = 32
_TEXT = Annotated[str, Field(max_length=128, pattern=r"\S")]
_LABEL = Annotated[str, Field(pattern=r"\A[\x21-\x7e](?:[\x20-\x7e]{0,126}[\x21-\x7e])?\z")]


class _Code(StrEnum):
    MPN_INVALID = "MPN_FORMAT_INVALID"
    MPN_UNKNOWN = "MPN_PROFILE_UNKNOWN"
    PART_UNKNOWN = "ELECTRONICS_PART_UNKNOWN"
    PACKAGE_UNKNOWN = "PACKAGE_CODE_UNKNOWN"
    PACKAGE_AMBIGUOUS = "PACKAGE_CODE_AMBIGUOUS"
    METADATA_REQUIRED = "DECLARATION_METADATA_REQUIRED"


class _Versioned(_Params):
    source: _TEXT
    version: _LABEL


class _Manufacturer(_Params):
    manufacturer_id: _LABEL
    pattern: Annotated[str, Field(min_length=1, max_length=128)]
    trim: bool = False
    uppercase: bool = False

    @field_validator("pattern")
    @classmethod
    def check_pattern(cls, pattern: str) -> str:
        full = rf"\A(?:{pattern})\z"
        try:
            _check_pattern(full)
        except _PluginBindingError:
            raise ValueError("An MPN profile contains an invalid regex") from None
        return full


class _MpnParams(_Versioned):
    profiles: Annotated[list[_Manufacturer], Field(min_length=1, max_length=_MAX_MANUFACTURERS)]

    @model_validator(mode="after")
    def check_keys(self) -> Self:
        if len({profile.manufacturer_id for profile in self.profiles}) != len(self.profiles):
            raise ValueError("The MPN snapshot contains duplicate manufacturer profiles")
        return self


def _normalize_mpn(inputs: Mapping[str, pl.Expr], params: _MpnParams) -> ExpressionResult:
    manufacturer, mpn = inputs[_MANUFACTURER], inputs[_MPN]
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
                _Code.MPN_UNKNOWN,
                "No MPN profile for this manufacturer",
                manufacturer.meta.output_name(),
            ),
            IssueRule(
                present & known & value.is_null(),
                _Code.MPN_INVALID,
                "Part number does not match the manufacturer profile",
                mpn.meta.output_name(),
            ),
        ),
    )


class _Part(_Params):
    manufacturer_id: _LABEL
    mpn: _LABEL
    product_id: _LABEL
    package_code: _LABEL

    def key(self) -> str:
        return f"{len(self.manufacturer_id)}:{self.manufacturer_id}{self.mpn}"


class _BomParams(_Versioned):
    entries: Annotated[list[_Part], Field(max_length=_MAX_CATALOG)]

    @model_validator(mode="after")
    def check_keys(self) -> Self:
        if len({entry.key() for entry in self.entries}) != len(self.entries):
            raise ValueError("The BOM contains duplicate manufacturer and MPN pairs")
        return self


def _index(key: pl.Expr, keys: Sequence[str]) -> pl.Expr:
    return key.cast(pl.Enum(list(keys)), strict=False).to_physical()


def _text_at(index: pl.Expr, values: list[str]) -> pl.Expr:
    return pl.lit(values, dtype=pl.List(pl.String())).list.get(index, null_on_oob=True)


def _bom(inputs: Mapping[str, pl.Expr], params: _BomParams) -> ExpressionResult:
    manufacturer, mpn = inputs[_MANUFACTURER], inputs[_MPN]
    # Catalog manufacturer IDs are ASCII. Length-prefix encoding avoids delimiter collisions.
    key = pl.concat_str(manufacturer.str.len_bytes(), pl.lit(":"), manufacturer, mpn)
    index = _index(key, [entry.key() for entry in params.entries])
    value = pl.struct(
        _text_at(index, [entry.product_id for entry in params.entries]).alias("product_id"),
        _text_at(index, [entry.package_code for entry in params.entries]).alias("package_code"),
        pl.lit(params.version).alias("snapshot_version"),
    )
    return ExpressionResult(
        pl.when(index.is_not_null()).then(value),
        (
            IssueRule(
                key.is_not_null() & index.is_null(),
                _Code.PART_UNKNOWN,
                "Manufacturer and MPN are absent from the BOM snapshot",
                mpn.meta.output_name(),
            ),
        ),
    )


class _System(StrEnum):
    METRIC = "metric"
    IMPERIAL = "imperial"


class _Alias(_Params):
    label: _LABEL
    package_code: _LABEL
    measurement_system: Annotated[_System, Field(strict=False)] | None = None


class _PackageParams(_Versioned):
    measurement_system: Annotated[_System, Field(strict=False)] | None = None
    entries: Annotated[list[_Alias], Field(min_length=1, max_length=_MAX_CATALOG)]

    @model_validator(mode="after")
    def check_aliases(self) -> Self:
        keys: set[tuple[str, _System | None]] = set()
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


def _package(inputs: Mapping[str, pl.Expr], params: _PackageParams) -> ExpressionResult:
    source = inputs[_PACKAGE]
    labels = {
        entry.label: entry.package_code
        for entry in params.entries
        if entry.measurement_system is None or entry.measurement_system is params.measurement_system
    }
    value = _text_at(_index(source, list(labels)), list(labels.values()))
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
                _Code.PACKAGE_AMBIGUOUS,
                "This package label requires a measurement system",
                field,
            ),
            IssueRule(
                source.is_not_null() & value.is_null() & ~needs_system,
                _Code.PACKAGE_UNKNOWN,
                "Package label is absent from the configured profile",
                field,
            ),
        ),
    )


_METADATA_TEXT: Final = ("issuer", "reference", "document_version", _MANUFACTURER, _MPN)
_METADATA_ROLES: Final = (*_METADATA_TEXT, _DATE)


def _declaration(inputs: Mapping[str, pl.Expr], params: _Versioned) -> ExpressionResult:
    missing = tuple(
        ~inputs[role].str.contains(r"\S").fill_null(False)
        if role != _DATE
        else inputs[role].is_null()
        for role in _METADATA_ROLES
    )
    rules = tuple(
        IssueRule(
            mask,
            _Code.METADATA_REQUIRED,
            "Required declaration metadata is missing",
            inputs[role].meta.output_name(),
        )
        for role, mask in zip(_METADATA_ROLES, missing, strict=True)
    )
    value = pl.struct(
        *(inputs[role].alias(role) for role in _METADATA_ROLES),
        pl.lit(params.version).alias("profile_version"),
        pl.lit(True).alias("metadata_complete"),
    )
    return ExpressionResult(pl.when(~pl.any_horizontal(missing)).then(value), rules)


_PART_ROLES: Final = (_MANUFACTURER, _MPN)
_PART_INPUTS: Final = tuple(InputDType(role, pl.String()) for role in _PART_ROLES)
NORMALIZE_MPN = ExpressionPlugin(
    _manifest(
        "electronics.mpn.normalize",
        _MpnParams,
        input_roles=_PART_ROLES,
        input_dtypes=_PART_INPUTS,
        emits_issues=True,
    ),
    _normalize_mpn,
)
LOOKUP_BOM = ExpressionPlugin(
    _manifest(
        "electronics.bom.lookup",
        _BomParams,
        input_roles=_PART_ROLES,
        input_dtypes=_PART_INPUTS,
        emits_issues=True,
    ),
    _bom,
)
NORMALIZE_PACKAGE = ExpressionPlugin(
    _manifest(
        "electronics.package.normalize",
        _PackageParams,
        input_roles=(_PACKAGE,),
        input_dtypes=(InputDType(_PACKAGE, pl.String()),),
        emits_issues=True,
    ),
    _package,
)
VALIDATE_DECLARATION_METADATA = ExpressionPlugin(
    _manifest(
        "electronics.declaration.validate_metadata",
        _Versioned,
        input_roles=_METADATA_ROLES,
        input_dtypes=(
            *tuple(InputDType(role, pl.String()) for role in _METADATA_TEXT),
            InputDType(_DATE, pl.Date()),
        ),
        emits_issues=True,
    ),
    _declaration,
)
