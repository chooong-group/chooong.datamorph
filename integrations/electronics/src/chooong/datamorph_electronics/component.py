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
from chooong.datamorph.plugins.common import _manifest, _Params

_VALUE: Final = "value"
_MAX_BYTES: Final = 128
_MAX_AMOUNT: Final = Decimal("9" * 20 + "." + "9" * 18)
_QUANTUM: Final = Decimal("1e-18")
_PREFIX: Final = {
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
_INLINE: Final = re.compile(r"([0-9]+)([RmkMGT])([0-9]+)")
_SUFFIX: Final = re.compile(r"([0-9]+(?:\.[0-9]+)?)(?: ?([^0-9\s.]+))?")


class _Family(StrEnum):
    RESISTANCE = "resistance"
    CAPACITANCE = "capacitance"


class _Code(StrEnum):
    INVALID = "COMPONENT_VALUE_INVALID"
    UNIT = "COMPONENT_UNIT_UNSUPPORTED"
    OVERFLOW = "COMPONENT_VALUE_OVERFLOW"


class _ComponentParams(_Params):
    family: Annotated[_Family, Field(strict=False)]
    allow_embedded_marker: bool = False
    allow_implicit_unit: bool = False


@dataclass(frozen=True, slots=True)
class _Component:
    amount: Decimal
    unit: str


_DTYPE: Final = pl.Struct({"amount": pl.Decimal(38, 18), "unit": pl.String()})
_ISSUES: Final = (
    BatchIssue(_Code.INVALID, "Component value does not match the configured notation"),
    BatchIssue(_Code.UNIT, "Component unit is absent or unsupported by the configured family"),
    BatchIssue(_Code.OVERFLOW, "Component value cannot be represented exactly as Decimal(38,18)"),
)


def _suffix_exponent(suffix: str, resistance: bool) -> int | None:
    for allowed in ("Ω", "Ohm", "ohm") if resistance else ("F",):
        if suffix.endswith(allowed):
            return _PREFIX.get(suffix.removesuffix(allowed))
    return None


def _parse(text: str, params: _ComponentParams) -> _Component | _Code:
    resistance = params.family is _Family.RESISTANCE
    inline = _INLINE.fullmatch(text)
    exponent: int | None
    if inline is not None:
        if not resistance or not params.allow_embedded_marker:
            return _Code.INVALID
        left, marker, right = inline.groups()
        number = left + "." + right
        exponent = 0 if marker == "R" else _PREFIX[marker]
    else:
        suffix = _SUFFIX.fullmatch(text)
        if suffix is None:
            return _Code.INVALID
        number, raw_unit = suffix.groups()
        exponent = (
            (0 if params.allow_implicit_unit else None)
            if raw_unit is None
            else _suffix_exponent(raw_unit, resistance)
        )
        if exponent is None:
            return _Code.UNIT
    value = Decimal(number).scaleb(exponent)
    if value > _MAX_AMOUNT or (exact := value.quantize(_QUANTUM)) != value:
        return _Code.OVERFLOW
    return _Component(exact, "Ω" if resistance else "F")


def _apply(batch: BatchInput, params: _ComponentParams) -> BatchResult:
    values = batch.frame[_VALUE]
    too_long = (values.str.len_bytes() > _MAX_BYTES).fill_null(False)
    rows: list[dict[str, object] | None] = []
    failures: list[_Code | None] = []
    # Inputs are at most 128 bytes and the largest multiplier is 10^12.
    with localcontext(Context(prec=160)):
        for text, long in zip(values.set(too_long, None), too_long, strict=True):
            result = (_Code.INVALID if long else None) if text is None else _parse(text, params)
            failures.append(result if isinstance(result, _Code) else None)
            rows.append(asdict(result) if isinstance(result, _Component) else None)
    masks = tuple(
        pl.Series([code == issue.code for code in failures], dtype=pl.Boolean())
        for issue in _ISSUES
    )
    return BatchResult(batch.row_ids, pl.Series(rows, dtype=_DTYPE), masks)


PARSE_VALUE = PythonBatchPlugin(
    replace(
        _manifest(
            "electronics.component_value.parse",
            _ComponentParams,
            input_dtypes=(InputDType(_VALUE, pl.String()),),
            emits_issues=True,
        ),
        backend=PluginBackend.PYTHON_BATCH,
    ),
    _DTYPE,
    _apply,
    _ISSUES,
)
