"""Offline normalization of international phone numbers and plain mailboxes."""

from collections.abc import Mapping
from enum import StrEnum
from typing import Final

import polars as pl

from chooong.datamorph.core.plugin_api import ExpressionPlugin, ExpressionResult, IssueRule
from chooong.datamorph.plugins.common import STRING_INPUT, VALUE, NoParams, expression_manifest


class IssueCode(StrEnum):
    PHONE_FORMAT_INVALID = "PHONE_FORMAT_INVALID"
    EMAIL_FORMAT_INVALID = "EMAIL_FORMAT_INVALID"


PHONE_SEPARATOR: Final = r"[ .\-\x{00A0}\x{202F}]"
PHONE_GROUP: Final = r"(?:[0-9]+|\([0-9]+\))"
PHONE_INPUT: Final = rf"\A(?:\+|00)[1-9][0-9]*(?:{PHONE_SEPARATOR}*{PHONE_GROUP})*\z"
PHONE_CANONICAL: Final = r"\A\+[1-9][0-9]{1,14}\z"

LOCAL_LIMIT: Final = 64
MAILBOX_LIMIT: Final = 254

ATOM: Final = r"[A-Za-z0-9!#$%&'*+/=?^_`{|}~-]+"
LABEL: Final = r"[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?"
EMAIL: Final = rf"\A{ATOM}(?:\.{ATOM})*@{LABEL}(?:\.{LABEL})+\z"


def phone(inputs: Mapping[str, pl.Expr], params: NoParams) -> ExpressionResult:
    source = inputs[VALUE]
    text = source.str.strip_chars(" \u00a0\u202f")
    value = text.str.replace(r"\A00", "+").str.replace_all(r"[^+0-9]", "")
    valid = (
        text.str.contains(PHONE_INPUT)
        & ~text.str.contains(r"\(0\)")
        & value.str.contains(PHONE_CANONICAL)
    )
    return contact_result(
        source, value, valid, IssueCode.PHONE_FORMAT_INVALID, "Expected an international number"
    )


def email(inputs: Mapping[str, pl.Expr], params: NoParams) -> ExpressionResult:
    source = inputs[VALUE]
    text = source.str.strip_chars(" ")
    parts = text.str.split_exact("@", 1)
    local, domain = parts.struct.field("field_0"), parts.struct.field("field_1")
    valid = (
        text.str.contains(EMAIL)
        & (local.str.len_bytes() <= LOCAL_LIMIT)
        & (text.str.len_bytes() <= MAILBOX_LIMIT)
    )
    value = pl.concat_str(local, domain.str.to_lowercase(), separator="@")
    return contact_result(
        source, value, valid, IssueCode.EMAIL_FORMAT_INVALID, "Expected a plain ASCII mailbox"
    )


def contact_result(
    source: pl.Expr, value: pl.Expr, valid: pl.Expr, code: IssueCode, message: str
) -> ExpressionResult:
    valid = valid.fill_null(False)
    return ExpressionResult(
        pl.when(valid).then(value),
        (IssueRule(source.is_not_null() & ~valid, code, message, source.meta.output_name()),),
    )


PLUGINS = (
    ExpressionPlugin(
        expression_manifest(
            "contact.phone.normalize", NoParams, input_dtypes=STRING_INPUT, emits_issues=True
        ),
        phone,
    ),
    ExpressionPlugin(
        expression_manifest(
            "contact.email.normalize", NoParams, input_dtypes=STRING_INPUT, emits_issues=True
        ),
        email,
    ),
)
