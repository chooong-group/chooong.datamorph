"""Text, reference data and cross-field Core operations."""

from collections.abc import Mapping
from enum import StrEnum
from typing import Annotated, Literal, Self

import polars as pl
from pydantic import Field, model_validator

from chooong.datamorph._core import (
    _STRING_INPUT,
    _VALUE,
    _check_pattern,
    _checked,
    _manifest,
    _NoParams,
    _Params,
)
from chooong.datamorph._schema import _string
from chooong.datamorph.plugins import (
    ExpressionPlugin,
    ExpressionResult,
    InputDType,
    _Identifier,
    _PluginBindingError,
    _SchemaExpressionPlugin,
)


class _UnicodeForm(StrEnum):
    NFC = "NFC"
    NFD = "NFD"
    NFKC = "NFKC"
    NFKD = "NFKD"


class _NormalizeParams(_Params):
    form: Annotated[_UnicodeForm, Field(strict=False)] = _UnicodeForm.NFC


class _PatternParams(_Params):
    pattern: Annotated[str, Field(min_length=1)]


class _ReplaceParams(_PatternParams):
    replacement: str
    regex: bool = False


class _NullParams(_Params):
    values: Annotated[list[str], Field(min_length=1)]


class _MappingParams(_Params):
    mapping: Annotated[dict[str, str], Field(min_length=1)]


class _LookupParams(_MappingParams):
    version: _Identifier


class _Comparison(StrEnum):
    EQ = "eq"
    NE = "ne"
    LT = "lt"
    LE = "le"
    GT = "gt"
    GE = "ge"

    def matches(self, left: pl.Expr, right: pl.Expr) -> pl.Expr:
        match self:
            case self.EQ:
                return left.eq(right)
            case self.NE:
                return left.ne(right)
            case self.LT:
                return left.lt(right)
            case self.LE:
                return left.le(right)
            case self.GT:
                return left.gt(right)
            case self.GE:
                return left.ge(right)


class _CompareParams(_Params):
    operator: Annotated[_Comparison, Field(strict=False)]


class _SplitParams(_Params):
    separator: Annotated[str, Field(min_length=1)]
    fields: Annotated[list[_Identifier], Field(min_length=2, max_length=256)]

    @model_validator(mode="after")
    def _unique_fields(self) -> Self:
        if len(set(self.fields)) != len(self.fields):
            raise ValueError("fields must be unique")
        return self


class _FieldParams(_Params):
    field: _Identifier


class _IssueCode(StrEnum):
    LOOKUP_KEY_UNKNOWN = "LOOKUP_KEY_UNKNOWN"
    REGEX_MISMATCH = "REGEX_MISMATCH"
    COMPARISON_FAILED = "COMPARISON_FAILED"


def _lower(inputs: Mapping[str, pl.Expr], params: _NoParams) -> ExpressionResult:
    return ExpressionResult(inputs[_VALUE].str.to_lowercase())


def _normalize(inputs: Mapping[str, pl.Expr], params: _NormalizeParams) -> ExpressionResult:
    form: Literal["NFC", "NFD", "NFKC", "NFKD"] = params.form.value
    return ExpressionResult(inputs[_VALUE].str.normalize(form))


def _replace(inputs: Mapping[str, pl.Expr], params: _ReplaceParams) -> ExpressionResult:
    if params.regex:
        _check_pattern(params.pattern)
    return ExpressionResult(
        inputs[_VALUE].str.replace_all(
            _string(params.pattern), _string(params.replacement), literal=not params.regex
        )
    )


def _normalize_null(inputs: Mapping[str, pl.Expr], params: _NullParams) -> ExpressionResult:
    source = inputs[_VALUE]
    markers = pl.Series([_string(value) for value in params.values], dtype=pl.String)
    return ExpressionResult(pl.when(source.is_in(markers.implode())).then(None).otherwise(source))


def _reference_value(source: pl.Expr, mapping: Mapping[str, str], default: pl.Expr) -> pl.Expr:
    keys = pl.Series([_string(key) for key in mapping], dtype=pl.String)
    values = pl.Series([_string(value) for value in mapping.values()], dtype=pl.String)
    return source.replace_strict(keys, values, default=default, return_dtype=pl.String)


def _replace_mapping(inputs: Mapping[str, pl.Expr], params: _MappingParams) -> ExpressionResult:
    source = inputs[_VALUE]
    return ExpressionResult(_reference_value(source, params.mapping, source))


def _lookup(inputs: Mapping[str, pl.Expr], params: _LookupParams) -> ExpressionResult:
    source = inputs[_VALUE]
    value = _reference_value(source, params.mapping, pl.lit(None, dtype=pl.String))
    return _checked(
        source,
        value,
        source.is_not_null() & value.is_null(),
        _IssueCode.LOOKUP_KEY_UNKNOWN,
        "Key is absent from the configured reference data",
    )


def _when(inputs: Mapping[str, pl.Expr], params: _NoParams, schema: pl.Schema) -> ExpressionResult:
    then = inputs["then"]
    otherwise = inputs["otherwise"]
    if schema[then.meta.output_name()] != schema[otherwise.meta.output_name()]:
        raise _PluginBindingError("then and otherwise must have the same dtype")
    return ExpressionResult(pl.when(inputs["condition"]).then(then).otherwise(otherwise))


def _validate_regex(inputs: Mapping[str, pl.Expr], params: _PatternParams) -> ExpressionResult:
    _check_pattern(params.pattern)
    source = inputs[_VALUE]
    return _checked(
        source,
        source,
        ~source.str.contains(params.pattern).fill_null(True),
        _IssueCode.REGEX_MISMATCH,
        "Value does not match the configured pattern",
    )


def _compare(
    inputs: Mapping[str, pl.Expr], params: _CompareParams, schema: pl.Schema
) -> ExpressionResult:
    source = inputs[_VALUE]
    other = inputs["other"]
    dtype = schema[source.meta.output_name()]
    if dtype != schema[other.meta.output_name()]:
        raise _PluginBindingError("value and other must have the same dtype")
    if not (dtype.is_numeric() or dtype.is_temporal() or dtype in (pl.String, pl.Boolean)):
        raise _PluginBindingError("comparison requires numeric, temporal, String or Boolean inputs")
    invalid = ~params.operator.matches(source, other)
    if dtype.is_float():
        invalid |= source.is_nan() | other.is_nan()
    return _checked(
        source,
        source,
        (source.is_not_null() & other.is_not_null() & invalid).fill_null(False),
        _IssueCode.COMPARISON_FAILED,
        "Values fail the configured comparison",
    )


def _split(inputs: Mapping[str, pl.Expr], params: _SplitParams) -> ExpressionResult:
    source = inputs[_VALUE]
    result = source.str.splitn(_string(params.separator), len(params.fields))
    return ExpressionResult(
        pl.when(source.is_not_null()).then(result.struct.rename_fields(params.fields))
    )


def _struct_field(
    inputs: Mapping[str, pl.Expr], params: _FieldParams, schema: pl.Schema
) -> ExpressionResult:
    source = inputs[_VALUE]
    dtype = schema[source.meta.output_name()]
    if not isinstance(dtype, pl.Struct) or params.field not in dtype.to_schema():
        raise _PluginBindingError(f"input must be a Struct with field {params.field!r}")
    if params.field == "*" or (params.field.startswith("^") and params.field.endswith("$")):
        # Polars expands wildcard fields even after resolving an index.
        names = {field.name: f"field_{index}" for index, field in enumerate(dtype.fields)}
        return ExpressionResult(
            source.struct.rename_fields(list(names.values())).struct.field(names[params.field])
        )
    return ExpressionResult(source.struct.field(params.field))


_VALUE_PLUGINS = (
    ExpressionPlugin(_manifest("core.text.lower", _NoParams, input_dtypes=_STRING_INPUT), _lower),
    ExpressionPlugin(
        _manifest("core.text.normalize", _NormalizeParams, input_dtypes=_STRING_INPUT), _normalize
    ),
    ExpressionPlugin(
        _manifest("core.text.replace", _ReplaceParams, input_dtypes=_STRING_INPUT), _replace
    ),
    ExpressionPlugin(
        _manifest("core.null.normalize", _NullParams, input_dtypes=_STRING_INPUT), _normalize_null
    ),
    ExpressionPlugin(
        _manifest("core.mapping.replace", _MappingParams, input_dtypes=_STRING_INPUT),
        _replace_mapping,
    ),
    ExpressionPlugin(
        _manifest("core.lookup", _LookupParams, input_dtypes=_STRING_INPUT, emits_issues=True),
        _lookup,
    ),
    _SchemaExpressionPlugin(
        _manifest(
            "core.conditional.when",
            _NoParams,
            input_roles=("condition", "then", "otherwise"),
            input_dtypes=(InputDType("condition", pl.Boolean()),),
        ),
        _when,
    ),
    ExpressionPlugin(
        _manifest(
            "core.validate.regex", _PatternParams, input_dtypes=_STRING_INPUT, emits_issues=True
        ),
        _validate_regex,
    ),
    _SchemaExpressionPlugin(
        _manifest(
            "core.validate.compare",
            _CompareParams,
            input_roles=(_VALUE, "other"),
            emits_issues=True,
        ),
        _compare,
    ),
    ExpressionPlugin(
        _manifest("core.columns.split", _SplitParams, input_dtypes=_STRING_INPUT), _split
    ),
    _SchemaExpressionPlugin(_manifest("core.struct.field", _FieldParams), _struct_field),
)
