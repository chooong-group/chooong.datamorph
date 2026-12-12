"""Shared manifests for specialized DataMorph plugins."""

import polars as pl
from pydantic import BaseModel, ConfigDict

from chooong.datamorph.plugins import (
    PLUGIN_API_VERSION,
    InputDType,
    PluginBackend,
    PluginKind,
    PluginManifest,
)


class Params(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True, frozen=True, hide_input_in_errors=True)


class NoParams(Params):
    pass


def manifest[Model: Params](
    name: str,
    params: type[Model],
    roles: tuple[str, ...],
    dtype: pl.DataType,
    *,
    backend: PluginBackend = PluginBackend.POLARS,
) -> PluginManifest[Model]:
    return PluginManifest(
        name=name,
        api_version=PLUGIN_API_VERSION,
        kind=PluginKind.EXPRESSION,
        backend=backend,
        params_model=params,
        input_roles=roles,
        streamable=True,
        deterministic=True,
        row_preserving=True,
        emits_issues=True,
        input_dtypes=tuple(InputDType(role, dtype) for role in roles),
    )
