"""Parse profiled resistance and capacitance values as exact SI decimals."""

import re
from dataclasses import asdict, dataclass, replace
from decimal import Context, Decimal, localcontext
from enum import StrEnum
from typing import Annotated, Final

import polars as pl
from pydantic import Field

from chooong.datamorph.plugins import (
    BatchInput,
    BatchIssue,
    BatchResult,
    InputDType,
    PluginBackend,
    PythonBatchPlugin,
)
from chooong.datamorph.plugins.authoring import Params, expression_manifest

VALUE: Final = "value"
MAX_BYTES: Final = 128
MAX_AMOUNT: Final = Decimal("9" * 20 + "." + "9" * 18)
QUANTUM: Final = Decimal("1e-18")
PREFIX: Final = {
    "": 0,
    "p": -12,
    "n": -9,
    "u": -6,
    "µ": -6,
    "μ": -6,
    "m": -3,
    "k": 3,
    "M": 6,
    "G": 9,
    "T": 12,
}
INLINE: Final = re.compile(r"([0-9]+)([RmkMGT])([0-9]+)")
SUFFIX: Final = re.compile(r"([0-9]+(?:\.[0-9]+)?)(?: ?([^0-9\s.]+))?")


class Family(StrEnum):
    RESISTANCE = "resistance"
    CAPACITANCE = "capacitance"


class CurrencyCode(StrEnum):
    INVALID = "COMPONENT_VALUE_INVALID"
    UNIT = "COMPONENT_UNIT_UNSUPPORTED"
    OVERFLOW = "COMPONENT_VALUE_OVERFLOW"


class ComponentParams(Params):
    family: Annotated[Family, Field(strict=False)]
    allow_embedded_marker: bool = False
    allow_implicit_unit: bool = False


@dataclass(frozen=True, slots=True)
class Component:
    amount: Decimal
    unit: str


DTYPE: Final = pl.Struct({"amount": pl.Decimal(38, 18), "unit": pl.String()})
ISSUES: Final = (
    BatchIssue(CurrencyCode.INVALID, "Component value does not match the configured notation"),
    BatchIssue(
        CurrencyCode.UNIT, "Component unit is absent or unsupported by the configured family"
    ),
    BatchIssue(
        CurrencyCode.OVERFLOW, "Component value cannot be represented exactly as Decimal(38,18)"
    ),
)


def suffix_exponent(suffix: str, resistance: bool) -> int | None:
    for allowed in ("Ω", "Ohm", "ohm") if resistance else ("F",):
        if suffix.endswith(allowed):
            return PREFIX.get(suffix.removesuffix(allowed))
    return None


def parse(text: str, params: ComponentParams) -> Component | CurrencyCode:
    resistance = params.family is Family.RESISTANCE
    inline = INLINE.fullmatch(text)
    exponent: int | None
    if inline is not None:
        if not resistance or not params.allow_embedded_marker:
            return CurrencyCode.INVALID
        left, marker, right = inline.groups()
        number = left + "." + right
        exponent = 0 if marker == "R" else PREFIX[marker]
    else:
        suffix = SUFFIX.fullmatch(text)
        if suffix is None:
            return CurrencyCode.INVALID
        number, raw_unit = suffix.groups()
        exponent = (
            (0 if params.allow_implicit_unit else None)
            if raw_unit is None
            else suffix_exponent(raw_unit, resistance)
        )
        if exponent is None:
            return CurrencyCode.UNIT
    value = Decimal(number).scaleb(exponent)
    if value > MAX_AMOUNT or (exact := value.quantize(QUANTUM)) != value:
        return CurrencyCode.OVERFLOW
    return Component(exact, "Ω" if resistance else "F")


def apply_bound(batch: BatchInput, params: ComponentParams) -> BatchResult:
    values = batch.frame[VALUE]
    too_long = (values.str.len_bytes() > MAX_BYTES).fill_null(False)
    rows: list[dict[str, object] | None] = []
    failures: list[CurrencyCode | None] = []
    # Inputs are at most 128 bytes and the largest multiplier is 10^12.
    with localcontext(Context(prec=160)):
        for text, long in zip(values.set(too_long, None), too_long, strict=True):
            result = (
                (CurrencyCode.INVALID if long else None) if text is None else parse(text, params)
            )
            failures.append(result if isinstance(result, CurrencyCode) else None)
            rows.append(asdict(result) if isinstance(result, Component) else None)
    masks = tuple(
        pl.Series([code == issue.code for code in failures], dtype=pl.Boolean()) for issue in ISSUES
    )
    return BatchResult(batch.row_ids, pl.Series(rows, dtype=DTYPE), masks)


PARSE_VALUE = PythonBatchPlugin(
    replace(
        expression_manifest(
            "electronics.component_value.parse",
            ComponentParams,
            input_dtypes=(InputDType(VALUE, pl.String()),),
            emits_issues=True,
        ),
        backend=PluginBackend.PYTHON_BATCH,
    ),
    DTYPE,
    apply_bound,
    ISSUES,
)
