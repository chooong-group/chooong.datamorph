"""Suppress, mask or pseudonymize values without emitting raw diagnostics."""

import hmac
from collections.abc import Mapping
from typing import Annotated, Final

import polars as pl
from pydantic import Field

from chooong.datamorph.core.plugin_api import (
    PLUGIN_API_VERSION,
    BatchInput,
    BatchResult,
    ExpressionPlugin,
    ExpressionResult,
    PluginBackend,
    PluginKind,
    PluginManifest,
    PluginRegistrationError,
    PythonBatchPlugin,
)
from chooong.datamorph.plugins.common import _STRING_INPUT, _VALUE, _manifest, _NoParams, _Params

_MIN_KEY_BYTES: Final = 32
_DOMAIN: Final = b"chooong.datamorph/privacy.pseudonymize/v1\x00"


class _MaskParams(_Params):
    keep_last: Annotated[int, Field(ge=0, le=128)] = 0


class _PseudonymizeParams(_Params):
    scope: Annotated[str, Field(pattern=r"\A[A-Za-z0-9][A-Za-z0-9._:/-]{0,127}\z")]


def _mask(inputs: Mapping[str, pl.Expr], params: _MaskParams) -> ExpressionResult:
    source = inputs[_VALUE]
    masked = source.str.replace_all(r"(?s).", "*")
    if params.keep_last == 0:
        return ExpressionResult(masked)
    length = source.str.len_chars().cast(pl.Int64)
    prefix = masked.str.slice(0, (length - params.keep_last).clip(lower_bound=0))
    suffix = source.str.slice(-params.keep_last)
    return ExpressionResult(
        pl.when(length > params.keep_last).then(pl.concat_str(prefix, suffix)).otherwise(masked)
    )


def _anonymize(inputs: Mapping[str, pl.Expr], params: _NoParams) -> ExpressionResult:
    return ExpressionResult(pl.lit(None, dtype=pl.String))


def _pseudonymize_plugin(key: bytes) -> PythonBatchPlugin[_PseudonymizeParams]:
    if not isinstance(key, bytes) or len(key) < _MIN_KEY_BYTES:
        raise PluginRegistrationError("pseudonymization_key requires at least 32 bytes")

    def apply(batch: BatchInput, params: _PseudonymizeParams) -> BatchResult:
        prefix = _DOMAIN + params.scope.encode("ascii") + b"\x00"
        base = hmac.new(key, prefix, "sha256")
        inputs: list[str | None] = batch.frame[_VALUE].to_list()
        values: list[str | None] = []
        for value in inputs:
            if value is None:
                values.append(None)
            else:
                digest = base.copy()
                digest.update(value.encode("utf-8"))
                values.append(digest.hexdigest())
        return BatchResult(batch.row_ids, pl.Series(values, dtype=pl.String))

    return PythonBatchPlugin(
        PluginManifest(
            name="privacy.pseudonymize",
            api_version=PLUGIN_API_VERSION,
            kind=PluginKind.EXPRESSION,
            backend=PluginBackend.PYTHON_BATCH,
            params_model=_PseudonymizeParams,
            input_roles=(_VALUE,),
            streamable=True,
            deterministic=True,
            row_preserving=True,
            emits_issues=False,
            input_dtypes=_STRING_INPUT,
        ),
        pl.String(),
        apply,
    )


PLUGINS = (
    ExpressionPlugin(
        _manifest("privacy.mask", _MaskParams, input_dtypes=_STRING_INPUT),
        _mask,
    ),
    ExpressionPlugin(
        _manifest("privacy.anonymize", _NoParams, input_dtypes=_STRING_INPUT),
        _anonymize,
    ),
)
