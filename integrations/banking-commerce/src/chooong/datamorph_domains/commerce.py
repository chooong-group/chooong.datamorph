"""GS1 check digits and exact supplier SKU lookup."""

from collections.abc import Mapping
from enum import StrEnum
from typing import Annotated, Final, Self

import polars as pl
from chooong.datamorph_domains.common import VALUE, NoParams, Params, manifest
from pydantic import Field, model_validator

from chooong.datamorph.plugins import ExpressionPlugin, ExpressionResult, IssueRule

SUPPLIER: Final = "supplier"
SKU: Final = "sku"
GTIN_LENGTH: Final = 14
GTIN: Final = r"\A(?:[0-9]{8}|[0-9]{12,14})\z"
CatalogValue = Annotated[str, Field(min_length=1, max_length=1024, pattern=r"\A[^\x00]+\z")]


class IssueCode(StrEnum):
    GTIN_FORMAT_INVALID = "GTIN_FORMAT_INVALID"
    GTIN_CHECKSUM_INVALID = "GTIN_CHECKSUM_INVALID"
    SKU_UNKNOWN = "SKU_UNKNOWN"


class CatalogEntry(Params):
    supplier: CatalogValue
    sku: CatalogValue
    product: CatalogValue


class LookupParams(Params):
    catalog_version: Annotated[str, Field(min_length=1, max_length=128, pattern=r"\S")]
    entries: Annotated[list[CatalogEntry], Field(min_length=1, max_length=10_000)]

    @model_validator(mode="after")
    def unique_keys(self) -> Self:
        keys = {(item.supplier, item.sku) for item in self.entries}
        if len(keys) != len(self.entries):
            raise ValueError("the supplier catalog contains duplicate keys")
        return self


def gtin_result(source: pl.Expr, *, normalize: bool) -> ExpressionResult:
    shape = source.str.contains(GTIN)
    padded = pl.when(shape).then(source).str.pad_start(GTIN_LENGTH, "0")
    weighted = pl.sum_horizontal(
        (
            padded.str.slice(index, 1).cast(pl.UInt16, strict=False) * (3 if index % 2 == 0 else 1)
            for index in range(GTIN_LENGTH)
        ),
        ignore_nulls=False,
    )
    field = source.meta.output_name()
    return ExpressionResult(
        padded if normalize else source,
        (
            IssueRule(
                (~shape).fill_null(False),
                IssueCode.GTIN_FORMAT_INVALID,
                "Expected 8, 12, 13 or 14 ASCII digits",
                field,
            ),
            IssueRule(
                ((weighted % 10) != 0).fill_null(False),
                IssueCode.GTIN_CHECKSUM_INVALID,
                "GTIN check digit does not match",
                field,
            ),
        ),
    )


def validate_gtin(inputs: Mapping[str, pl.Expr], params: NoParams) -> ExpressionResult:
    return gtin_result(inputs[VALUE], normalize=False)


def normalize_gtin(inputs: Mapping[str, pl.Expr], params: NoParams) -> ExpressionResult:
    return gtin_result(inputs[VALUE], normalize=True)


def lookup_sku(inputs: Mapping[str, pl.Expr], params: LookupParams) -> ExpressionResult:
    supplier, sku = inputs[SUPPLIER], inputs[SKU]
    # A byte-length prefix distinguishes pairs even when their components contain colons.
    keys = {
        f"{len(entry.supplier.encode('utf-8'))}:{entry.supplier}{entry.sku}": entry.product
        for entry in params.entries
    }
    key = pl.concat_str(supplier.str.len_bytes(), pl.lit(":"), supplier, sku)
    value = key.replace_strict(keys, default=None, return_dtype=pl.String)
    return ExpressionResult(
        value,
        (
            IssueRule(
                key.is_not_null() & value.is_null(),
                IssueCode.SKU_UNKNOWN,
                "Supplier and SKU are absent from the configured catalog",
                sku.meta.output_name(),
            ),
        ),
    )


GTIN_VALIDATE = ExpressionPlugin(manifest("commerce.gtin.validate", NoParams), validate_gtin)
GTIN_NORMALIZE = ExpressionPlugin(manifest("commerce.gtin.normalize", NoParams), normalize_gtin)
SKU_LOOKUP = ExpressionPlugin(
    manifest("commerce.sku.lookup", LookupParams, (SUPPLIER, SKU)), lookup_sku
)
