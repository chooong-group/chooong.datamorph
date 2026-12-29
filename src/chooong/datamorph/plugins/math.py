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
from chooong.datamorph.rust import (
    MATH_CALCULATE_ID,
    MATH_NON_FINITE_INPUT,
    MATH_NON_FINITE_RESULT,
    MATH_ZERO_DIVISOR,
)


class Operation(StrEnum):
    ADD = "add"
    SUBTRACT = "subtract"
    MULTIPLY = "multiply"
    DIVIDE = "divide"
    MODULO = "modulo"
    POWER = "power"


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
            IssueRule(present & ~finite, *MATH_NON_FINITE_INPUT),
            IssueRule(
                finite & zero_divisor,
                *MATH_ZERO_DIVISOR,
                field=right.meta.output_name(),
            ),
            IssueRule(valid & ~finite_result, *MATH_NON_FINITE_RESULT),
        ),
    )


PLUGINS = (
    ExpressionPlugin(
        expression_manifest(
            MATH_CALCULATE_ID,
            CalculateParams,
            input_roles=("left", "right"),
            input_dtypes=(InputDType("left", pl.Float64()), InputDType("right", pl.Float64())),
            emits_issues=True,
        ),
        calculate,
    ),
)
