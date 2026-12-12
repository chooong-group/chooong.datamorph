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
from chooong.datamorph.plugins.common import Params, expression_manifest


class Operation(StrEnum):
    ADD = "add"
    SUBTRACT = "subtract"
    MULTIPLY = "multiply"
    DIVIDE = "divide"
    MODULO = "modulo"
    POWER = "power"


class IssueCode(StrEnum):
    NON_FINITE_INPUT = "MATH_NON_FINITE_INPUT"
    ZERO_DIVISOR = "MATH_ZERO_DIVISOR"
    NON_FINITE_RESULT = "MATH_NON_FINITE_RESULT"


OPERATIONS: Final[Mapping[Operation, Callable[[pl.Expr, pl.Expr], pl.Expr]]] = {
    Operation.ADD: add,
    Operation.SUBTRACT: sub,
    Operation.MULTIPLY: mul,
    Operation.DIVIDE: truediv,
    Operation.MODULO: mod,
    Operation.POWER: pow,
}


class CalculateParams(Params):
    operation: Annotated[Operation, Field(strict=False)]


def calculate(inputs: Mapping[str, pl.Expr], params: CalculateParams) -> ExpressionResult:
    left, right = inputs["left"], inputs["right"]
    present = left.is_not_null() & right.is_not_null()
    finite = (left.is_finite() & right.is_finite()).fill_null(False)
    zero_divisor = (
        (right == 0).fill_null(False)
        if params.operation in (Operation.DIVIDE, Operation.MODULO)
        else pl.lit(False)
    )
    result = OPERATIONS[params.operation](left, right)
    valid = finite & ~zero_divisor
    finite_result = result.is_finite().fill_null(False)
    return ExpressionResult(
        pl.when(valid & finite_result).then(result),
        (
            IssueRule(present & ~finite, IssueCode.NON_FINITE_INPUT, "Operands must be finite"),
            IssueRule(
                finite & zero_divisor,
                IssueCode.ZERO_DIVISOR,
                "Divisor must be nonzero",
                right.meta.output_name(),
            ),
            IssueRule(valid & ~finite_result, IssueCode.NON_FINITE_RESULT, "Result must be finite"),
        ),
    )


PLUGINS = (
    ExpressionPlugin(
        expression_manifest(
            "math.calculate",
            CalculateParams,
            input_roles=("left", "right"),
            input_dtypes=(InputDType("left", pl.Float64()), InputDType("right", pl.Float64())),
            emits_issues=True,
        ),
        calculate,
    ),
)
