"""Field policies for diagnostic values."""

import hmac
from dataclasses import dataclass, field
from enum import StrEnum
from typing import Annotated, Final, Self

import polars as pl
from pydantic import BaseModel, ConfigDict, Field, model_validator

from chooong.datamorph.core.errors import ConfigurationError

_RAW_VALUE_CHARS: Final = 256
_MIN_KEY_BYTES: Final = 32


class DiagnosticAction(StrEnum):
    """Representation of a rejected field in the diagnostic output."""

    EXCLUDE = "exclude"
    MASK = "mask"
    PSEUDONYMIZE = "pseudonymize"


class DiagnosticRule(BaseModel):
    """Select a diagnostic value policy by the field named by the issue."""

    model_config = ConfigDict(frozen=True, strict=True, extra="forbid", hide_input_in_errors=True)
    field: Annotated[str, Field(min_length=1, pattern=r"^[^\x00]+$")]
    action: Annotated[DiagnosticAction, Field(strict=False)]
    domain: Annotated[str, Field(pattern=r"^[A-Za-z0-9][A-Za-z0-9._:/-]{0,127}$")] | None = None

    @model_validator(mode="after")
    def _domain(self) -> Self:
        if (self.action is DiagnosticAction.PSEUDONYMIZE) != (self.domain is not None):
            raise ValueError("a domain is required exclusively for diagnostic pseudonymization")
        return self


@dataclass(frozen=True, slots=True)
class _DiagnosticValue:
    action: DiagnosticAction | None = None
    prefix: bytes = b""
    key: bytes | None = field(default=None, repr=False)

    def text(self, value: str | None) -> str | None:
        if value is None:
            return None
        if self.action is DiagnosticAction.MASK:
            return "***"
        if self.key is not None:
            encoded = value.encode("utf-8", errors="surrogatepass")
            return hmac.digest(self.key, self.prefix + encoded, "sha256").hex()
        return value[:_RAW_VALUE_CHARS].encode("utf-8", errors="replace").decode("utf-8")

    def expression(self, value: pl.Expr) -> pl.Expr:
        value = value.cast(pl.String)
        if self.action is DiagnosticAction.MASK:
            return pl.when(value.is_not_null()).then(pl.lit("***")).otherwise(None)
        if self.key is not None:
            return value.map_batches(self._series, return_dtype=pl.String, is_elementwise=True)
        return value.str.slice(0, _RAW_VALUE_CHARS)

    def _series(self, values: pl.Series) -> pl.Series:
        return pl.Series(values.name, [self.text(value) for value in values], dtype=pl.String)


@dataclass(frozen=True, slots=True)
class _DiagnosticPolicy:
    raw: bool
    rules: tuple[DiagnosticRule, ...]
    key: bytes | None = field(repr=False)

    def __post_init__(self) -> None:
        if any(rule.action is DiagnosticAction.PSEUDONYMIZE for rule in self.rules) and (
            not isinstance(self.key, bytes) or len(self.key) < _MIN_KEY_BYTES
        ):
            raise ConfigurationError(
                "diagnostic pseudonymization requires a runtime key of at least 32 bytes"
            )

    def value(self, field_name: str | None) -> _DiagnosticValue | None:
        for rule in self.rules:
            if rule.field != field_name:
                continue
            if rule.action is DiagnosticAction.EXCLUDE:
                return None
            if rule.action is DiagnosticAction.MASK:
                return _DiagnosticValue(action=rule.action)
            prefix = f"chooong.datamorph/diagnostics/v1\0{rule.domain}\0{rule.field}\0"
            return _DiagnosticValue(action=rule.action, prefix=prefix.encode("utf-8"), key=self.key)
        return _DiagnosticValue() if self.raw else None
