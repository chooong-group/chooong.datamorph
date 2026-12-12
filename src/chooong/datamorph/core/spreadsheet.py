"""Neutralize formula-leading text in optional human-facing CSV exports."""

import re
from typing import Final

import polars as pl

FORMULA_PREFIX: Final = r"^\s*[-=+@＝＋－＠\x00-\x1f\x7f]"
TEXT_PREFIX: Final = "text: "
LEADING_TEXT: Final = re.compile(FORMULA_PREFIX)


def escape_label(value: str) -> str:
    return TEXT_PREFIX + value if LEADING_TEXT.match(value) else value


def escape_text(value: pl.Expr) -> pl.Expr:
    return (
        pl.when(value.str.contains(FORMULA_PREFIX))
        .then(pl.lit(TEXT_PREFIX) + value)
        .otherwise(value)
    )
