"""Offline profile validation with pinned KoSIT and Mustang releases."""

from __future__ import annotations

import math
import re
import subprocess
from dataclasses import dataclass
from enum import StrEnum
from hashlib import sha256
from os import environ
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Final
from zipfile import BadZipFile, ZipFile

from lxml import etree

from chooong.datamorph_specialized.xml import XmlError, XmlErrorCode, XmlLimits, parse_xml

_VARL: Final = "{http://www.xoev.de/de/validator/varl/1}"
_CII: Final = "{urn:un:unece:uncefact:data:standard:CrossIndustryInvoice:100}CrossIndustryInvoice"
_UBL_INVOICE: Final = "{urn:oasis:names:specification:ubl:schema:xsd:Invoice-2}Invoice"
_UBL_CREDIT_NOTE: Final = "{urn:oasis:names:specification:ubl:schema:xsd:CreditNote-2}CreditNote"
_UBL_ROOTS: Final = frozenset({_UBL_INVOICE, _UBL_CREDIT_NOTE})
_MAX_XML_BYTES: Final = 8 * 1024 * 1024
_MAX_PDF_BYTES: Final = 16 * 1024 * 1024
_MAX_REPORT_BYTES: Final = 16 * 1024 * 1024
_MAX_TIMEOUT: Final = 120
_RULE_ID: Final = re.compile(r"[A-Za-z0-9._-]{1,80}")
_FACTUR_X_GUIDELINES: Final = frozenset(
    {
        "urn:factur-x.eu:1p0:minimum",
        "urn:factur-x.eu:1p0:basicwl",
        "urn:cen.eu:en16931:2017#compliant#urn:factur-x.eu:1p0:basic",
        "urn:cen.eu:en16931:2017",
        "urn:cen.eu:en16931:2017#conformant#urn:factur-x.eu:1p0:extended",
        "urn:cen.eu:en16931:2017#conformant#urn.cpro.gouv.fr:1p0:extended-ctc-fr",
    }
)


class InvoiceProfile(StrEnum):
    XRECHNUNG = "xrechnung"
    PEPPOL_BIS_BILLING = "peppol_bis_billing"
    FACTUR_X_ZUGFERD = "factur_x_zugferd"


class InvoiceFormat(StrEnum):
    XML = "xml"
    PDF = "pdf"


class InvoiceStatus(StrEnum):
    ACCEPTED = "accepted"
    REJECTED = "rejected"


class InvoiceCode(StrEnum):
    INPUT_FORMAT = "INVOICE_FORMAT_MISMATCH"
    INPUT_LIMIT = "INVOICE_INPUT_LIMIT"
    PROFILE_RULES = "INVOICE_PROFILE_RULES"
    ASSET = "INVOICE_RULE_PACK_UNAVAILABLE"
    EXECUTION = "INVOICE_VALIDATOR_FAILED"
    TIMEOUT = "INVOICE_VALIDATOR_TIMEOUT"
    REPORT = "INVOICE_VALIDATOR_REPORT_INVALID"


class InvoiceValidatorError(RuntimeError):
    """A rule pack or validator failed before returning a conformance verdict."""

    def __init__(self, code: InvoiceCode) -> None:
        super().__init__(code)
        self.code = code


@dataclass(frozen=True, slots=True)
class RuleAsset:
    filename: str
    sha256: str

    size: int

    def stage(self, directory: Path, workspace: Path) -> Path:
        source = directory / self.filename
        staged = workspace / self.filename
        digest = sha256()
        size = 0
        try:
            if not source.is_file() or source.stat().st_size != self.size:
                raise InvoiceValidatorError(InvoiceCode.ASSET)
            with source.open("rb") as stream, staged.open("xb") as target:
                while chunk := stream.read(1024 * 1024):
                    size += len(chunk)
                    if size > self.size:
                        raise InvoiceValidatorError(InvoiceCode.ASSET)
                    digest.update(chunk)
                    target.write(chunk)
        except OSError:
            raise InvoiceValidatorError(InvoiceCode.ASSET) from None
        if size != self.size or digest.hexdigest() != self.sha256:
            raise InvoiceValidatorError(InvoiceCode.ASSET)
        return staged


@dataclass(frozen=True, slots=True)
class RulePack:
    profile: InvoiceProfile
    version: str
    validator: RuleAsset
    rules: RuleAsset | None
    xml_roots: frozenset[str]
    accepts_pdf: bool = False


_KOSIT: Final = RuleAsset(
    "validator-1.6.3-standalone.jar",
    "799e64befca97d4080e03608c80b85dd5a5ecc5f4ae4f35d1116ec2855b9a7c9",
    10_648_594,
)
_XRECHNUNG: Final = RulePack(
    InvoiceProfile.XRECHNUNG,
    "3.0.2-2026-08-31",
    _KOSIT,
    RuleAsset(
        "xrechnung-3.0.2-validator-configuration-2026-08-31.zip",
        "2530cd107c414511c5d0462ec10f886910395abfca820db82e83d70bf01221a8",
        499_607,
    ),
    _UBL_ROOTS | {_CII},
)
_PEPPOL: Final = RulePack(
    InvoiceProfile.PEPPOL_BIS_BILLING,
    "3.0.21",
    _KOSIT,
    RuleAsset(
        "validation-configuration-bis-3.0.21.zip",
        "399395de5f6240a76ccc5751e4ee9dd329e37f5f7cfe4ee5c93188294ce8cd68",
        156_711,
    ),
    _UBL_ROOTS,
)
_FACTUR_X: Final = RulePack(
    InvoiceProfile.FACTUR_X_ZUGFERD,
    "mustang-2.27.0",
    RuleAsset(
        "Mustang-CLI-2.27.0.jar",
        "731ec37f62048202ca28b0d05c4e66ec96363acd547ae0c39fec1d979a83bb70",
        59_419_500,
    ),
    None,
    frozenset({_CII}),
    accepts_pdf=True,
)
_RULE_PACKS: Final = {pack.profile: pack for pack in (_XRECHNUNG, _PEPPOL, _FACTUR_X)}


def invoice_rule_packs() -> tuple[RulePack, ...]:
    """List supported rule packs and the exact local release files to provision."""
    return tuple(_RULE_PACKS.values())


@dataclass(frozen=True, slots=True)
class InvoiceValidation:
    profile: InvoiceProfile
    pack_version: str
    status: InvoiceStatus
    code: InvoiceCode | None = None
    rule_ids: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True)
class _Assessment:
    accepted: bool
    rule_ids: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True)
class _ProcessRun:
    output: Path
    exit_code: int

    def check_verdict(self, assessment: _Assessment, invalid_exit: int) -> _Assessment:
        expected = 0 if assessment.accepted else invalid_exit
        if self.exit_code != expected:
            raise InvoiceValidatorError(InvoiceCode.REPORT)
        return assessment


def _check_input(data: bytes, format: InvoiceFormat, pack: RulePack) -> InvoiceCode | None:
    if format is InvoiceFormat.PDF:
        if len(data) > _MAX_PDF_BYTES:
            return InvoiceCode.INPUT_LIMIT
        if (
            not pack.accepts_pdf
            or not data.startswith(b"%PDF-")
            or not data.rstrip(b"\x00\t\n\f\r ").endswith(b"%%EOF")
        ):
            return InvoiceCode.INPUT_FORMAT
        return None
    try:
        root = parse_xml(data, limits=XmlLimits(max_bytes=_MAX_XML_BYTES))
    except XmlError as exc:
        return (
            InvoiceCode.INPUT_LIMIT if exc.code is XmlErrorCode.LIMIT else InvoiceCode.INPUT_FORMAT
        )
    if root.tag not in pack.xml_roots:
        return InvoiceCode.INPUT_FORMAT
    return None


def _read_report(path: Path) -> etree._Element:
    try:
        with path.open("rb") as stream:
            return parse_xml(
                stream.read(_MAX_REPORT_BYTES + 1), limits=XmlLimits(max_bytes=_MAX_REPORT_BYTES)
            )
    except (OSError, XmlError):
        raise InvoiceValidatorError(InvoiceCode.REPORT) from None


def _kosit_report(root: etree._Element) -> _Assessment:
    if root.tag != _VARL + "report":
        raise InvoiceValidatorError(InvoiceCode.REPORT)
    assessment = root.find(_VARL + "assessment")
    if assessment is None:
        raise InvoiceValidatorError(InvoiceCode.REPORT)
    accept = assessment.find(_VARL + "accept") is not None
    reject = assessment.find(_VARL + "reject") is not None
    if accept == reject:
        raise InvoiceValidatorError(InvoiceCode.REPORT)
    failures = root.iter(_VARL + "message")
    codes = tuple(
        dict.fromkeys(
            rule_id
            for node in failures
            if node.get("level") in {"error", "fatal"}
            and (rule_id := node.get("code")) is not None
            and _RULE_ID.fullmatch(rule_id)
        )
    )
    return _Assessment(accept, codes)


def _mustang_report(root: etree._Element, format: InvoiceFormat) -> _Assessment:
    if root.tag != "validation":
        raise InvoiceValidatorError(InvoiceCode.REPORT)
    summary = root.find("summary")
    if summary is None or summary.get("status") not in {"valid", "invalid"}:
        raise InvoiceValidatorError(InvoiceCode.REPORT)
    if summary.get("status") == "invalid":
        return _Assessment(False)
    expected_parts = ("pdf", "xml") if format is InvoiceFormat.PDF else ("xml",)
    for part in expected_parts:
        component = root.find(f"{part}/summary")
        if component is None or component.get("status") not in {"valid", "invalid"}:
            raise InvoiceValidatorError(InvoiceCode.REPORT)
        if component.get("status") == "invalid":
            return _Assessment(False)
    version = root.findtext("xml/info/version")
    guideline = root.findtext("xml/info/profile")
    return _Assessment(version == "2" and guideline in _FACTUR_X_GUIDELINES)


class InvoiceValidator:
    """Run explicit invoice checks using locally provisioned Java and release files."""

    def __init__(self, *, java: Path, assets: Path, timeout: float = 30.0) -> None:
        if not math.isfinite(timeout) or not 0 < timeout <= _MAX_TIMEOUT:
            raise ValueError("Invoice validator timeout must be greater than zero and at most 120")
        self._java = java.resolve()
        self._assets = assets.resolve()
        self._timeout = timeout

    def validate(
        self, data: bytes, *, profile: InvoiceProfile, format: InvoiceFormat = InvoiceFormat.XML
    ) -> InvoiceValidation:
        """Check conformance to a selected rule pack. Missing assets are technical errors."""
        if not isinstance(profile, InvoiceProfile) or not isinstance(format, InvoiceFormat):
            raise ValueError("Supply an explicit InvoiceProfile and InvoiceFormat")
        pack = _RULE_PACKS[profile]
        code = _check_input(data, format, pack)
        if code is not None:
            return InvoiceValidation(profile, pack.version, InvoiceStatus.REJECTED, code)
        with TemporaryDirectory(prefix="datamorph-invoice-") as directory:
            workspace = Path(directory)
            jar = pack.validator.stage(self._assets, workspace)
            source = workspace / f"invoice.{format.value}"
            source.write_bytes(data)
            if pack.rules is None:
                result = self._mustang(workspace, source, jar, format)
            else:
                result = self._kosit(workspace, source, jar, pack.rules)
        status = InvoiceStatus.ACCEPTED if result.accepted else InvoiceStatus.REJECTED
        code = None if result.accepted else InvoiceCode.PROFILE_RULES
        return InvoiceValidation(profile, pack.version, status, code, result.rule_ids)

    def _kosit(self, workspace: Path, source: Path, jar: Path, rules: RuleAsset) -> _Assessment:
        repository = workspace / "rules"
        try:
            with ZipFile(rules.stage(self._assets, workspace)) as archive:
                archive.extractall(repository)
        except (OSError, BadZipFile):
            raise InvoiceValidatorError(InvoiceCode.ASSET) from None
        scenarios = repository / "scenarios.xml"
        arguments = ("-s", str(scenarios), "-r", str(repository), "-o", str(workspace), str(source))
        run = self._run(workspace, jar, arguments)
        if run.exit_code not in (0, 1):
            raise InvoiceValidatorError(InvoiceCode.EXECUTION)
        return run.check_verdict(_kosit_report(_read_report(workspace / "invoice-report.xml")), 1)

    def _mustang(
        self, workspace: Path, source: Path, jar: Path, format: InvoiceFormat
    ) -> _Assessment:
        arguments = (
            "--disable-file-logging",
            "--no-notices",
            "--action",
            "validate",
            "--source",
            str(source),
        )
        run = self._run(workspace, jar, arguments)
        # Mustang reports invalid documents via System.exit(-1).
        if run.exit_code not in (0, 255, -1, 0xFFFFFFFF):
            raise InvoiceValidatorError(InvoiceCode.EXECUTION)
        report = _read_report(run.output)
        assessment = _mustang_report(report, format)
        summary = report.find("summary")
        if summary is None or (summary.get("status") == "valid") != (run.exit_code == 0):
            raise InvoiceValidatorError(InvoiceCode.REPORT)
        return assessment

    def _run(self, workspace: Path, jar: Path, arguments: tuple[str, ...]) -> _ProcessRun:
        command = (
            str(self._java),
            "-Xmx256m",
            "-Dfile.encoding=UTF-8",
            f"-Djava.io.tmpdir={workspace}",
            "-Djavax.xml.accessExternalDTD=",
            "-Djavax.xml.accessExternalSchema=file,jar",
            "-Djavax.xml.accessExternalStylesheet=file,jar",
            "-jar",
            str(jar),
            *arguments,
        )
        output = workspace / "output.xml"
        environment = {key: environ[key] for key in ("SYSTEMROOT", "WINDIR") if key in environ}
        try:
            with output.open("wb") as stream:
                process = subprocess.run(
                    command,
                    cwd=workspace,
                    env=environment,
                    stdin=subprocess.DEVNULL,
                    stdout=stream,
                    stderr=subprocess.DEVNULL,
                    timeout=self._timeout,
                    check=False,
                )
        except subprocess.TimeoutExpired:
            raise InvoiceValidatorError(InvoiceCode.TIMEOUT) from None
        except OSError:
            raise InvoiceValidatorError(InvoiceCode.EXECUTION) from None
        return _ProcessRun(output, process.returncode)
