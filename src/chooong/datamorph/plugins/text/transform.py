"""String cleanup, normalization, replacement and concatenation."""

from collections.abc import Mapping
from enum import StrEnum
from typing import Annotated, Literal

import polars as pl
import polars.selectors as cs
from pydantic import Field

from chooong.datamorph.core.plugin_api import (
    ExpressionPlugin,
    ExpressionResult,
    PluginBindingError,
    SchemaExpressionPlugin,
)
from chooong.datamorph.core.schema import string
from chooong.datamorph.plugins.common import (
    STRING_INPUT,
    VALUE,
    ColumnsParams,
    NoParams,
    Params,
    PatternParams,
    check_pattern,
    expression_manifest,
)
from chooong.datamorph.rust import (
    TEXT_CONCAT_ID,
    TEXT_LOWER_ID,
    TEXT_NORMALIZE_ID,
    TEXT_REPLACE_ID,
    TEXT_STRIP_ID,
    TEXT_UPPER_ID,
    validate_concat_columns,
)


class ConcatParams(ColumnsParams):
    separator: str = ""


def strip(inputs: Mapping[str, pl.Expr], params: NoParams) -> ExpressionResult:
    return ExpressionResult(inputs[VALUE].str.strip_chars())


def upper(inputs: Mapping[str, pl.Expr], params: NoParams) -> ExpressionResult:
    return ExpressionResult(inputs[VALUE].str.to_uppercase())


def concat(
    inputs: Mapping[str, pl.Expr], params: ConcatParams, schema: pl.Schema
) -> ExpressionResult:
    try:
        validate_concat_columns(
            [(name, None if dtype == pl.String else str(dtype)) for name, dtype in schema.items()],
            params.columns,
        )
    except ValueError as exc:
        raise PluginBindingError(str(exc)) from None
    try:
        separator = string(params.separator)
    except ValueError as exc:
        raise PluginBindingError(f"params.separator: {exc}") from exc
    values = [cs.by_name(name).as_expr() for name in params.columns]
    return ExpressionResult(pl.concat_str(values, separator=separator))


class UnicodeForm(StrEnum):
    NFC = "NFC"
    NFD = "NFD"
    NFKC = "NFKC"
    NFKD = "NFKD"


class NormalizeParams(Params):
    form: Annotated[UnicodeForm, Field(strict=False)] = UnicodeForm.NFC


class ReplaceParams(PatternParams):
    replacement: str
    regex: bool = False


def lower(inputs: Mapping[str, pl.Expr], params: NoParams) -> ExpressionResult:
    return ExpressionResult(inputs[VALUE].str.to_lowercase())


def normalize(inputs: Mapping[str, pl.Expr], params: NormalizeParams) -> ExpressionResult:
    form: Literal["NFC", "NFD", "NFKC", "NFKD"] = params.form.value
    return ExpressionResult(inputs[VALUE].str.normalize(form))


def replace(inputs: Mapping[str, pl.Expr], params: ReplaceParams) -> ExpressionResult:
    if params.regex:
        check_pattern(params.pattern)
    return ExpressionResult(
        inputs[VALUE].str.replace_all(
            string(params.pattern), string(params.replacement), literal=not params.regex
        )
    )


PLUGINS = (
    ExpressionPlugin(
        expression_manifest(TEXT_STRIP_ID, NoParams, input_dtypes=STRING_INPUT), strip
    ),
    ExpressionPlugin(
        expression_manifest(TEXT_UPPER_ID, NoParams, input_dtypes=STRING_INPUT), upper
    ),
    SchemaExpressionPlugin(
        expression_manifest(TEXT_CONCAT_ID, ConcatParams, input_roles=()), concat
    ),
    ExpressionPlugin(
        expression_manifest(TEXT_LOWER_ID, NoParams, input_dtypes=STRING_INPUT), lower
    ),
    ExpressionPlugin(
        expression_manifest(TEXT_NORMALIZE_ID, NormalizeParams, input_dtypes=STRING_INPUT),
        normalize,
    ),
    ExpressionPlugin(
        expression_manifest(TEXT_REPLACE_ID, ReplaceParams, input_dtypes=STRING_INPUT), replace
    ),
)
