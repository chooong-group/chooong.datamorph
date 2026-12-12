"""Neutralize formula-leading text in optional human-facing CSV exports."""

import re
from typing import Final

import polars as pl

_FORMULA_PREFIX: Final = r"^\s*[-=+@＝＋－＠\x00-\x1f\x7f]"
_TEXT_PREFIX: Final = "text: "
_LEADING_TEXT: Final = re.compile(_FORMULA_PREFIX)


def _escape_label(value: str) -> str:
    return _TEXT_PREFIX + value if _LEADING_TEXT.match(value) else value


def _escape_text(value: pl.Expr) -> pl.Expr:
    return (
        pl.when(value.str.contains(_FORMULA_PREFIX))
        .then(pl.lit(_TEXT_PREFIX) + value)
        .otherwise(value)
    )
