"""Public contracts for offline invoice validation with provisioned vendor packs."""

from dataclasses import dataclass
from os import environ
from pathlib import Path
from shutil import which

import pytest

from chooong.datamorph_specialized.invoice import (
    InvoiceCode,
    InvoiceFormat,
    InvoiceProfile,
    InvoiceStatus,
    InvoiceValidator,
    InvoiceValidatorError,
)

UBL_INVOICE = b'<Invoice xmlns="urn:oasis:names:specification:ubl:schema:xsd:Invoice-2"/>'


def test_invoice_rejects_doctype_wrong_format_and_missing_or_wrong_asset(tmp_path: Path) -> None:
    runner = InvoiceValidator(java=tmp_path / "java", assets=tmp_path)
    for data, format in (
        (b"<!DOCTYPE Invoice>" + UBL_INVOICE, InvoiceFormat.XML),
        (b"%PDF-1.7", InvoiceFormat.PDF),
    ):
        result = runner.validate(data, profile=InvoiceProfile.PEPPOL_BIS_BILLING, format=format)
        assert result.status is InvoiceStatus.REJECTED
        assert result.code is InvoiceCode.INPUT_FORMAT

    with pytest.raises(InvoiceValidatorError, match=InvoiceCode.ASSET):
        runner.validate(UBL_INVOICE, profile=InvoiceProfile.XRECHNUNG)

    # A same-size altered asset must fail before attempting to execute Java.
    (tmp_path / "validator-1.6.3-standalone.jar").write_bytes(b"\0" * 10_648_594)
    with pytest.raises(InvoiceValidatorError, match=InvoiceCode.ASSET):
        runner.validate(UBL_INVOICE, profile=InvoiceProfile.XRECHNUNG)


@dataclass(frozen=True, slots=True)
class OfflineFixture:
    runner: InvoiceValidator
    documents: Path


@pytest.fixture
def offline_validator() -> OfflineFixture:
    rules = environ.get("DATAMORPH_INVOICE_TEST_RULES")
    references = environ.get("DATAMORPH_INVOICE_TEST_REFERENCES")
    if rules is None or references is None:
        pytest.skip("local invoice rule packs and vendor references were not provisioned")
    java = which("java")
    if java is None:
        pytest.fail("the provisioned invoice validation integration needs Java")
    return OfflineFixture(InvoiceValidator(java=Path(java), assets=Path(rules)), Path(references))


def test_invoice_validator_uses_real_offline_rule_packs(
    offline_validator: OfflineFixture,
) -> None:
    runner = offline_validator.runner
    documents = offline_validator.documents
    for filename, profile, format in (
        ("xrechnung-ubl.xml", InvoiceProfile.XRECHNUNG, InvoiceFormat.XML),
        ("xrechnung-cii.xml", InvoiceProfile.XRECHNUNG, InvoiceFormat.XML),
        ("peppol.xml", InvoiceProfile.PEPPOL_BIS_BILLING, InvoiceFormat.XML),
        ("factur-x.pdf", InvoiceProfile.FACTUR_X_ZUGFERD, InvoiceFormat.PDF),
    ):
        result = runner.validate(
            (documents / filename).read_bytes(), profile=profile, format=format
        )
        assert result.status is InvoiceStatus.ACCEPTED, filename
        assert result.code is None

    for filename, profile in (
        ("xrechnung-cii-bad.xml", InvoiceProfile.XRECHNUNG),
        ("peppol-bad.xml", InvoiceProfile.PEPPOL_BIS_BILLING),
    ):
        result = runner.validate((documents / filename).read_bytes(), profile=profile)
        assert result.status is InvoiceStatus.REJECTED, filename
        assert result.code is InvoiceCode.PROFILE_RULES
        assert "BR-CO-16" in result.rule_ids

    cross_profile = runner.validate(
        (documents / "xrechnung-cii.xml").read_bytes(),
        profile=InvoiceProfile.FACTUR_X_ZUGFERD,
    )
    assert cross_profile.status is InvoiceStatus.REJECTED
    assert cross_profile.code is InvoiceCode.PROFILE_RULES

    pdf = (documents / "factur-x.pdf").read_bytes()
    malformed_pdf = runner.validate(
        pdf[: len(pdf) // 4], profile=InvoiceProfile.FACTUR_X_ZUGFERD, format=InvoiceFormat.PDF
    )
    assert malformed_pdf.status is InvoiceStatus.REJECTED
    assert malformed_pdf.code is InvoiceCode.INPUT_FORMAT

    without_attachment = runner.validate(
        (documents / "factur-x-no-xml.pdf").read_bytes(),
        profile=InvoiceProfile.FACTUR_X_ZUGFERD,
        format=InvoiceFormat.PDF,
    )
    assert without_attachment.status is InvoiceStatus.REJECTED
    assert without_attachment.code is InvoiceCode.PROFILE_RULES

    pdfa_rejected = runner.validate(
        (documents / "factur-profiles/basic.pdf").read_bytes(),
        profile=InvoiceProfile.FACTUR_X_ZUGFERD,
        format=InvoiceFormat.PDF,
    )
    # Mustang 2.27.0 reports this fixture's XML as valid and its PDF/A as invalid.
    assert pdfa_rejected.status is InvoiceStatus.REJECTED
    assert pdfa_rejected.code is InvoiceCode.PROFILE_RULES
