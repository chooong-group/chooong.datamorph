"""Versioned, declarative business rules and partner code lists for EDIFACT."""

import re
from collections.abc import Iterator, Mapping
from dataclasses import dataclass
from decimal import Decimal
from fractions import Fraction
from hashlib import sha256 as digest
from pathlib import Path
from types import MappingProxyType
from typing import Annotated, Final, Literal, Self

from pydantic import Field, model_validator

from chooong.datamorph_specialized.common import Params
from chooong.datamorph_specialized.edifact import Composite, Message

_MAX_ASSET_BYTES: Final = 8 * 1024 * 1024
_NUMBER: Final = re.compile(r"-?[0-9]+(?:[.,][0-9]+)?")
type AssetId = Annotated[str, Field(pattern=r"^[a-zA-Z0-9][a-zA-Z0-9_.-]{0,63}$")]
type Code = Annotated[str, Field(min_length=1, max_length=512)]
type Position = Annotated[int, Field(ge=1, le=99)]


class CodeListRef(Params):
    id: AssetId
    version: AssetId


class CodeList(CodeListRef):
    codes: Annotated[frozenset[Code], Field(strict=False, min_length=1, max_length=100_000)]


class FieldRef(Params):
    segment: Annotated[str, Field(pattern=r"^[A-Z]{3}$")]
    element: Position = 1
    component: Position = 1
    equals: Code | None = None
    qualifier: Code | None = None
    qualifier_component: Position = 1

    def select(self, components: Composite) -> str | None:
        if self.qualifier is not None and (
            self.qualifier_component > len(components)
            or components[self.qualifier_component - 1] != self.qualifier
        ):
            return None
        if self.component <= len(components):
            value = components[self.component - 1]
            if value and (self.equals is None or value == self.equals):
                return value
        return None

    def values(self, message: Message) -> Iterator[str]:
        for segment in message.body:
            if segment.tag != self.segment or self.element > len(segment.elements):
                continue
            for components in segment.elements[self.element - 1]:
                if (value := self.select(components)) is not None:
                    yield value


class Occurrences(Params):
    kind: Literal["occurrences"]
    field: FieldRef
    minimum: Annotated[int, Field(ge=0)]
    maximum: Annotated[int, Field(ge=0)] | None = None

    @model_validator(mode="after")
    def ordered_bounds(self) -> Self:
        if self.maximum is not None and self.maximum < self.minimum:
            raise ValueError("Occurrence maximum is smaller than the minimum")
        return self


class Unique(Params):
    kind: Literal["unique"]
    field: FieldRef


class Codes(Params):
    kind: Literal["codes"]
    field: FieldRef
    code_list: CodeListRef


class RequiredWith(Params):
    kind: Literal["required_with"]
    field: FieldRef
    when: FieldRef


class Total(Params):
    kind: Literal["count", "sum"]
    field: FieldRef
    items: FieldRef


type Rule = Annotated[
    Occurrences | Unique | Codes | RequiredWith | Total, Field(discriminator="kind")
]
type Rules = Annotated[tuple[Rule, ...], Field(strict=False, min_length=1, max_length=128)]


class ProfileSpec(CodeListRef):
    directory: AssetId
    message: Annotated[str, Field(pattern=r"^[A-Z]{1,6}$")]
    association: AssetId | None = None
    sender: Code | None = None
    receiver: Code | None = None
    source: Annotated[str, Field(min_length=1, max_length=2048)]
    rules: Rules


@dataclass(frozen=True, slots=True)
class EdifactProfile:
    spec: ProfileSpec
    code_lists: Mapping[tuple[str, str], CodeList]

    def failed_rule(self, message: Message) -> Rule | None:
        for rule in self.spec.rules:
            if not self._accepts(rule, message):
                return rule
        return None

    def _accepts(self, rule: Rule, message: Message) -> bool:
        values = tuple(rule.field.values(message))
        match rule:
            case Occurrences():
                return len(values) >= rule.minimum and (
                    rule.maximum is None or len(values) <= rule.maximum
                )
            case Unique():
                return len(values) == len(set(values))
            case RequiredWith():
                return bool(values) or next(rule.when.values(message), None) is None
            case Codes():
                codes = self.code_lists[rule.code_list.id, rule.code_list.version].codes
                return codes.issuperset(values)
            case Total():
                return _accepts_total(rule, values, message)


def _quantity(value: str) -> Fraction:
    return Fraction(Decimal(value.replace(",", ".")))


def _accepts_total(rule: Total, values: tuple[str, ...], message: Message) -> bool:
    if not values:
        return True
    items = tuple(rule.items.values(message))
    expected: Fraction | int
    if rule.kind == "sum":
        if any(not _NUMBER.fullmatch(item) for item in items):
            return False
        expected = sum(_quantity(item) for item in items)
    else:
        expected = len(items)
    return all(_NUMBER.fullmatch(value) and _quantity(value) == expected for value in values)


def _read(path: Path) -> bytes:
    with path.open("rb") as stream:
        data = stream.read(_MAX_ASSET_BYTES + 1)
    if len(data) > _MAX_ASSET_BYTES:
        raise ValueError("EDIFACT rule asset exceeds its size limit")
    return data


def load_code_list(path: Path, *, sha256: str) -> CodeList:
    """Load a single local, integrity-pinned JSON code list."""
    data = _read(path)
    if digest(data).hexdigest() != sha256:
        raise ValueError("EDIFACT code list integrity check failed")
    return CodeList.model_validate_json(data)


def load_profile(path: Path, *, code_lists: tuple[CodeList, ...] = ()) -> EdifactProfile:
    """Bind all code lists by exact identifier and version before using a profile."""
    spec = ProfileSpec.model_validate_json(_read(path))
    available = {(codes.id, codes.version): codes for codes in code_lists}
    if len(available) != len(code_lists):
        raise ValueError("Duplicate EDIFACT code list identifier and version")
    for rule in spec.rules:
        if isinstance(rule, Codes) and (rule.code_list.id, rule.code_list.version) not in available:
            raise ValueError(
                f"Missing EDIFACT code list {rule.code_list.id}:{rule.code_list.version}"
            )
    return EdifactProfile(spec, MappingProxyType(available))
