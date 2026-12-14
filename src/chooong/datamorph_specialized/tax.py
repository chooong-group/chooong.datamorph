"""Offline national checks for canonical EU and Northern Ireland VAT IDs."""

from enum import StrEnum
from typing import Final

import polars as pl
from stdnum.eu import vat
from stdnum.exceptions import InvalidChecksum, ValidationError

from chooong.datamorph.plugins import (
    BatchInput,
    BatchIssue,
    BatchResult,
    PluginBackend,
    PythonBatchPlugin,
)
from chooong.datamorph_specialized.common import NoParams, manifest

VALUE: Final = "value"
COUNTRIES: Final = frozenset(
    [
        "AT",
        "BE",
        "BG",
        "CY",
        "CZ",
        "DE",
        "DK",
        "EE",
        "EL",
        "ES",
        "FI",
        "FR",
        "HR",
        "HU",
        "IE",
        "IT",
        "LT",
        "LU",
        "LV",
        "MT",
        "NL",
        "PL",
        "PT",
        "RO",
        "SE",
        "SI",
        "SK",
        "XI",
    ]
)
CANONICAL: Final = r"\A[A-Z]{2}[A-Z0-9]{2,13}\z"


class IssueCode(StrEnum):
    FORMAT = "VAT_FORMAT_INVALID"
    COUNTRY = "VAT_COUNTRY_UNSUPPORTED"
    CHECKSUM = "VAT_CHECKSUM_INVALID"


ISSUES: Final = (
    BatchIssue(IssueCode.FORMAT, "Expected a canonical VAT ID for its country"),
    BatchIssue(IssueCode.COUNTRY, "VAT country is outside the supported EU and XI prefixes"),
    BatchIssue(IssueCode.CHECKSUM, "VAT check digit does not match"),
)


def validate_contract(value: str | None) -> IssueCode | None:
    if value is None:
        return None
    # A zero-filled NIP passes the arithmetic checksum but has no tax-office code.
    if value == "PL0000000000":
        return IssueCode.FORMAT
    if value[:2] not in COUNTRIES:
        return IssueCode.COUNTRY
    try:
        # Validate national checks and require the complete canonical form.
        compact: str = vat.validate(value)
    except InvalidChecksum:
        return IssueCode.CHECKSUM
    except ValidationError:
        return IssueCode.FORMAT
    return None if compact == value else IssueCode.FORMAT


def validate(batch: BatchInput, params: NoParams) -> BatchResult:
    values = batch.frame[VALUE]
    malformed = (~values.str.contains(CANONICAL)).fill_null(False)
    failures = [validate_contract(value) for value in values.set(malformed, None)]
    format_mask, country_mask, checksum_mask = (
        pl.Series([failure == issue.code for failure in failures], dtype=pl.Boolean())
        for issue in ISSUES
    )
    return BatchResult(
        batch.row_ids, values, (malformed | format_mask, country_mask, checksum_mask)
    )


VAT_VALIDATE = PythonBatchPlugin(
    manifest(
        "tax.vat.validate", NoParams, (VALUE,), pl.String(), backend=PluginBackend.PYTHON_BATCH
    ),
    pl.String(),
    validate,
    ISSUES,
)
