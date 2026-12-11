"""Finite Float64 arithmetic over two columns."""

from collections.abc import Callable, Mapping
from enum import StrEnum
from operator import add, mod, mul, pow, sub, truediv
from typing import Annotated, Final

import polars as pl
from pydantic import Field

from chooong.datamorph.core.plugin_api import (
    ExpressionPlugin,
    ExpressionResult,
    InputDType,
    IssueRule,
)
from chooong.datamorph.plugins.common import _manifest, _Params


class _Operation(StrEnum):
    ADD = "add"
    SUBTRACT = "subtract"
    MULTIPLY = "multiply"
    DIVIDE = "divide"
    MODULO = "modulo"
    POWER = "power"


class _IssueCode(StrEnum):
    NON_FINITE_INPUT = "MATH_NON_FINITE_INPUT"
    ZERO_DIVISOR = "MATH_ZERO_DIVISOR"
    NON_FINITE_RESULT = "MATH_NON_FINITE_RESULT"


_OPERATIONS: Final[Mapping[_Operation, Callable[[pl.Expr, pl.Expr], pl.Expr]]] = {
    _Operation.ADD: add,
    _Operation.SUBTRACT: sub,
    _Operation.MULTIPLY: mul,
    _Operation.DIVIDE: truediv,
    _Operation.MODULO: mod,
    _Operation.POWER: pow,
}


class _CalculateParams(_Params):
    operation: Annotated[_Operation, Field(strict=False)]


def _calculate(inputs: Mapping[str, pl.Expr], params: _CalculateParams) -> ExpressionResult:
    left, right = inputs["left"], inputs["right"]
    present = left.is_not_null() & right.is_not_null()
    finite = (left.is_finite() & right.is_finite()).fill_null(False)
    zero_divisor = (
        (right == 0).fill_null(False)
        if params.operation in (_Operation.DIVIDE, _Operation.MODULO)
        else pl.lit(False)
    )
    result = _OPERATIONS[params.operation](left, right)
    valid = finite & ~zero_divisor
    finite_result = result.is_finite().fill_null(False)
    return ExpressionResult(
        pl.when(valid & finite_result).then(result),
        (
            IssueRule(present & ~finite, _IssueCode.NON_FINITE_INPUT, "Operands must be finite"),
            IssueRule(
                finite & zero_divisor,
                _IssueCode.ZERO_DIVISOR,
                "Divisor must be nonzero",
                right.meta.output_name(),
            ),
            IssueRule(
                valid & ~finite_result, _IssueCode.NON_FINITE_RESULT, "Result must be finite"
            ),
        ),
    )


PLUGINS = (
    ExpressionPlugin(
        _manifest(
            "math.calculate",
            _CalculateParams,
            input_roles=("left", "right"),
            input_dtypes=(InputDType("left", pl.Float64()), InputDType("right", pl.Float64())),
            emits_issues=True,
        ),
        _calculate,
    ),
)
