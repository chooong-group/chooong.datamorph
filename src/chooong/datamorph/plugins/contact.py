"""Offline normalization of international phone numbers and plain mailboxes."""

from collections.abc import Mapping
from enum import StrEnum
from typing import Final

import polars as pl

from chooong.datamorph.core.plugin_api import ExpressionPlugin, ExpressionResult, IssueRule
from chooong.datamorph.plugins.common import _STRING_INPUT, _VALUE, _manifest, _NoParams


class _IssueCode(StrEnum):
    PHONE_FORMAT_INVALID = "PHONE_FORMAT_INVALID"
    EMAIL_FORMAT_INVALID = "EMAIL_FORMAT_INVALID"


_PHONE_SEPARATOR: Final = r"[ .\-\x{00A0}\x{202F}]"
_PHONE_GROUP: Final = r"(?:[0-9]+|\([0-9]+\))"
_PHONE_INPUT: Final = rf"\A(?:\+|00)[1-9][0-9]*(?:{_PHONE_SEPARATOR}*{_PHONE_GROUP})*\z"
_PHONE_CANONICAL: Final = r"\A\+[1-9][0-9]{1,14}\z"

_LOCAL_LIMIT: Final = 64
_MAILBOX_LIMIT: Final = 254

_ATOM: Final = r"[A-Za-z0-9!#$%&'*+/=?^_`{|}~-]+"
_LABEL: Final = r"[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?"
_EMAIL: Final = rf"\A{_ATOM}(?:\.{_ATOM})*@{_LABEL}(?:\.{_LABEL})+\z"


def _phone(inputs: Mapping[str, pl.Expr], params: _NoParams) -> ExpressionResult:
    source = inputs[_VALUE]
    text = source.str.strip_chars(" \u00a0\u202f")
    value = text.str.replace(r"\A00", "+").str.replace_all(r"[^+0-9]", "")
    valid = (
        text.str.contains(_PHONE_INPUT)
        & ~text.str.contains(r"\(0\)")
        & value.str.contains(_PHONE_CANONICAL)
    )
    return _contact_result(
        source, value, valid, _IssueCode.PHONE_FORMAT_INVALID, "Expected an international number"
    )


def _email(inputs: Mapping[str, pl.Expr], params: _NoParams) -> ExpressionResult:
    source = inputs[_VALUE]
    text = source.str.strip_chars(" ")
    parts = text.str.split_exact("@", 1)
    local, domain = parts.struct.field("field_0"), parts.struct.field("field_1")
    valid = (
        text.str.contains(_EMAIL)
        & (local.str.len_bytes() <= _LOCAL_LIMIT)
        & (text.str.len_bytes() <= _MAILBOX_LIMIT)
    )
    value = pl.concat_str(local, domain.str.to_lowercase(), separator="@")
    return _contact_result(
        source, value, valid, _IssueCode.EMAIL_FORMAT_INVALID, "Expected a plain ASCII mailbox"
    )


def _contact_result(
    source: pl.Expr, value: pl.Expr, valid: pl.Expr, code: _IssueCode, message: str
) -> ExpressionResult:
    valid = valid.fill_null(False)
    return ExpressionResult(
        pl.when(valid).then(value),
        (IssueRule(source.is_not_null() & ~valid, code, message, source.meta.output_name()),),
    )


PLUGINS = (
    ExpressionPlugin(
        _manifest(
            "contact.phone.normalize", _NoParams, input_dtypes=_STRING_INPUT, emits_issues=True
        ),
        _phone,
    ),
    ExpressionPlugin(
        _manifest(
            "contact.email.normalize", _NoParams, input_dtypes=_STRING_INPUT, emits_issues=True
        ),
        _email,
    ),
)
