"""Shared input and parameter contracts for banking and commerce."""

from typing import Final

import polars as pl
from pydantic import BaseModel, ConfigDict

from chooong.datamorph.plugins import PLUGIN_API_VERSION, InputDType, PluginBackend, PluginKind
from chooong.datamorph.plugins import PluginManifest as Manifest

VALUE: Final = "value"


class Params(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True, frozen=True, hide_input_in_errors=True)


class NoParams(Params):
    pass


def manifest[Model: Params](
    name: str, params: type[Model], roles: tuple[str, ...] = (VALUE,)
) -> Manifest[Model]:
    return Manifest(
        name=name,
        api_version=PLUGIN_API_VERSION,
        kind=PluginKind.EXPRESSION,
        backend=PluginBackend.POLARS,
        params_model=params,
        input_roles=roles,
        streamable=True,
        deterministic=True,
        row_preserving=True,
        emits_issues=True,
        input_dtypes=tuple(InputDType(role, pl.String()) for role in roles),
    )
