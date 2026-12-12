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
from chooong.datamorph.plugins.common import (
    STRING_INPUT,
    VALUE,
    NoParams,
    Params,
    expression_manifest,
)

MIN_KEY_BYTES: Final = 32
DOMAIN: Final = b"chooong.datamorph/privacy.pseudonymize/v1\x00"


class MaskParams(Params):
    keep_last: Annotated[int, Field(ge=0, le=128)] = 0


class PseudonymizeParams(Params):
    scope: Annotated[str, Field(pattern=r"\A[A-Za-z0-9][A-Za-z0-9._:/-]{0,127}\z")]


def mask(inputs: Mapping[str, pl.Expr], params: MaskParams) -> ExpressionResult:
    source = inputs[VALUE]
    masked = source.str.replace_all(r"(?s).", "*")
    if params.keep_last == 0:
        return ExpressionResult(masked)
    length = source.str.len_chars().cast(pl.Int64)
    prefix = masked.str.slice(0, (length - params.keep_last).clip(lower_bound=0))
    suffix = source.str.slice(-params.keep_last)
    return ExpressionResult(
        pl.when(length > params.keep_last).then(pl.concat_str(prefix, suffix)).otherwise(masked)
    )


def anonymize(inputs: Mapping[str, pl.Expr], params: NoParams) -> ExpressionResult:
    return ExpressionResult(pl.lit(None, dtype=pl.String))


def pseudonymize_plugin(key: bytes) -> PythonBatchPlugin[PseudonymizeParams]:
    if not isinstance(key, bytes) or len(key) < MIN_KEY_BYTES:
        raise PluginRegistrationError("pseudonymization_key requires at least 32 bytes")

    def apply(batch: BatchInput, params: PseudonymizeParams) -> BatchResult:
        prefix = DOMAIN + params.scope.encode("ascii") + b"\x00"
        base = hmac.new(key, prefix, "sha256")
        inputs: list[str | None] = batch.frame[VALUE].to_list()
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
            params_model=PseudonymizeParams,
            input_roles=(VALUE,),
            streamable=True,
            deterministic=True,
            row_preserving=True,
            emits_issues=False,
            input_dtypes=STRING_INPUT,
        ),
        pl.String(),
        apply,
    )


PLUGINS = (
    ExpressionPlugin(
        expression_manifest("privacy.mask", MaskParams, input_dtypes=STRING_INPUT),
        mask,
    ),
    ExpressionPlugin(
        expression_manifest("privacy.anonymize", NoParams, input_dtypes=STRING_INPUT),
        anonymize,
    ),
)
