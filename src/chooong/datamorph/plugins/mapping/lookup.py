"""Exact replacement and versioned reference lookup."""

from collections.abc import Mapping
from enum import StrEnum
from typing import Annotated

import polars as pl
from pydantic import Field

from chooong.datamorph.core.plugin_api import (
    ExpressionPlugin,
    ExpressionResult,
    Identifier,
)
from chooong.datamorph.core.schema import string
from chooong.datamorph.plugins.common import (
    STRING_INPUT,
    VALUE,
    Params,
    checked,
    expression_manifest,
)


class MappingParams(Params):
    mapping: Annotated[dict[str, str], Field(min_length=1)]


class LookupParams(MappingParams):
    version: Identifier


def reference_value(source: pl.Expr, mapping: Mapping[str, str], default: pl.Expr) -> pl.Expr:
    keys = pl.Series([string(key) for key in mapping], dtype=pl.String)
    values = pl.Series([string(value) for value in mapping.values()], dtype=pl.String)
    return source.replace_strict(keys, values, default=default, return_dtype=pl.String)


def replace_mapping(inputs: Mapping[str, pl.Expr], params: MappingParams) -> ExpressionResult:
    source = inputs[VALUE]
    return ExpressionResult(reference_value(source, params.mapping, source))


def lookup(inputs: Mapping[str, pl.Expr], params: LookupParams) -> ExpressionResult:
    source = inputs[VALUE]
    value = reference_value(source, params.mapping, pl.lit(None, dtype=pl.String))
    return checked(
        source,
        value,
        source.is_not_null() & value.is_null(),
        IssueCode.LOOKUP_KEY_UNKNOWN,
        "Key is absent from the configured reference data",
    )


class IssueCode(StrEnum):
    LOOKUP_KEY_UNKNOWN = "LOOKUP_KEY_UNKNOWN"


PLUGINS = (
    ExpressionPlugin(
        expression_manifest("core.mapping.replace", MappingParams, input_dtypes=STRING_INPUT),
        replace_mapping,
    ),
    ExpressionPlugin(
        expression_manifest(
            "core.lookup", LookupParams, input_dtypes=STRING_INPUT, emits_issues=True
        ),
        lookup,
    ),
)
