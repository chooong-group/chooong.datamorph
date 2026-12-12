"""Explicit VIES client and deterministic replay of saved VIES results."""

from __future__ import annotations

import math
import re
import ssl
from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import date
from enum import StrEnum
from http import HTTPStatus
from http.client import HTTPException, HTTPSConnection
from os import environ
from typing import Annotated, Final, Self

import certifi
import polars as pl
from chooong.datamorph_specialized.common import Params, manifest
from chooong.datamorph_specialized.tax import COUNTRIES
from chooong.datamorph_specialized.xml_validation import parse_document
from lxml import etree
from pydantic import Field, field_validator, model_validator

from chooong.datamorph.plugins import ExpressionPlugin, ExpressionResult, IssueRule

VALUE: Final = "value"
HOST: Final = "ec.europa.eu"
SERVICE_PATH: Final = "/taxation_customs/vies/services/checkVatService"
TEST_PATH: Final = "/taxation_customs/vies/test-services/checkVatTestService"
SOAP: Final = "{http://schemas.xmlsoap.org/soap/envelope/}"
VIES: Final = "{urn:ec.europa.eu:taxud:vies:services:checkVat:types}"
MAX_RESPONSE_BYTES: Final = 64 * 1024
MAX_RESULTS: Final = 16_384
MAX_TIMEOUT: Final = 30
MAX_ID_LENGTH: Final = 15
VAT_ID: Final = re.compile(r"[A-Z]{2}[A-Z0-9]{2,13}")
WIRE_DATE: Final = re.compile(
    r"[0-9]{4}-[0-9]{2}-[0-9]{2}(?:Z|[+-](?:(?:0[0-9]|1[0-3]):[0-5][0-9]|14:00))?"
)
TEST_NUMBERS: Final = frozenset(
    {"100", "200", "201", "202", "300", "301", "302", "400", "401", "500", "501", "600", "601"}
)


class ViesEnvironment(StrEnum):
    PRODUCTION = "production"
    TEST = "test"


class ViesStatus(StrEnum):
    VALID = "valid"
    INVALID = "invalid"
    UNAVAILABLE = "unavailable"


class ViesFailure(StrEnum):
    TRANSPORT = "TRANSPORT_ERROR"
    TIMEOUT = "TIMEOUT"
    HTTP = "HTTP_ERROR"
    RESPONSE = "INVALID_RESPONSE"
    INVALID_INPUT = "INVALID_INPUT"
    INVALID_REQUESTER = "INVALID_REQUESTER_INFO"
    SERVICE = "SERVICE_UNAVAILABLE"
    MEMBER_STATE = "MS_UNAVAILABLE"
    VAT_BLOCKED = "VAT_BLOCKED"
    IP_BLOCKED = "IP_BLOCKED"
    GLOBAL_LIMIT = "GLOBAL_MAX_CONCURRENT_REQ"
    GLOBAL_TIME_LIMIT = "GLOBAL_MAX_CONCURRENT_REQ_TIME"
    MEMBER_STATE_LIMIT = "MS_MAX_CONCURRENT_REQ"
    MEMBER_STATE_TIME_LIMIT = "MS_MAX_CONCURRENT_REQ_TIME"
    UNKNOWN_FAULT = "UNKNOWN_SERVICE_FAULT"


SERVICE_FAULTS: Final = frozenset(ViesFailure) - {
    ViesFailure.TRANSPORT,
    ViesFailure.HTTP,
    ViesFailure.RESPONSE,
    ViesFailure.UNKNOWN_FAULT,
}


@dataclass(frozen=True, slots=True)
class ViesCheck:
    """Result of one explicit request. Trader names and addresses are discarded."""

    value: str = field(repr=False)
    environment: ViesEnvironment
    status: ViesStatus
    request_date: date | None
    failure: ViesFailure | None = None

    def to_snapshot_entry(self) -> ViesSnapshotEntry:
        return ViesSnapshotEntry(self.value, self.status, self.request_date)


@dataclass(frozen=True, slots=True)
class ViesSnapshotEntry:
    """The fields needed for offline replay in the source environment."""

    value: str = field(repr=False)
    status: ViesStatus
    request_date: date | None


@dataclass(frozen=True, slots=True)
class Request:
    value: str = field(repr=False)
    environment: ViesEnvironment

    def unavailable(self, reason: ViesFailure) -> ViesCheck:
        return ViesCheck(self.value, self.environment, ViesStatus.UNAVAILABLE, None, reason)

    def body(self) -> bytes:
        envelope = etree.Element(SOAP + "Envelope")
        body = etree.SubElement(envelope, SOAP + "Body")
        check = etree.SubElement(body, VIES + "checkVat")
        etree.SubElement(check, VIES + "countryCode").text = self.value[:2]
        etree.SubElement(check, VIES + "vatNumber").text = self.value[2:]
        return etree.tostring(envelope, encoding="utf-8", xml_declaration=True)

    def path(self) -> str:
        return TEST_PATH if self.environment is ViesEnvironment.TEST else SERVICE_PATH


def check_input(value: str, environment: ViesEnvironment) -> None:
    if len(value) > MAX_ID_LENGTH or VAT_ID.fullmatch(value) is None or value[:2] not in COUNTRIES:
        raise ValueError("Expected an uppercase VAT ID with a supported VIES country prefix")
    is_test_number = value[2:] in TEST_NUMBERS
    if is_test_number != (environment is ViesEnvironment.TEST):
        raise ValueError("Use documented synthetic VIES numbers only with the test service")


def single(parent: etree._Element, tag: str) -> etree._Element:
    matches = parent.findall(tag)
    if len(matches) != 1:
        raise ValueError("Missing or repeated VIES response element")
    return matches[0]


def scalar(parent: etree._Element, tag: str) -> str:
    node = single(parent, tag)
    if len(node) or node.text is None:
        raise ValueError("VIES response field is not a scalar")
    return node.text.strip()


def fault(body: etree._Element) -> ViesFailure:
    token = scalar(body, "faultstring")
    if token in SERVICE_FAULTS:
        return ViesFailure(token)
    return ViesFailure.UNKNOWN_FAULT


def result(request: Request, status: int, data: bytes) -> ViesCheck:
    try:
        envelope = parse_document(data)
        if envelope.tag != SOAP + "Envelope":
            raise ValueError("Expected a SOAP envelope")
        body = single(envelope, SOAP + "Body")
        if len(body) != 1:
            raise ValueError("Expected one SOAP response")
        message = body[0]
        if message.tag == SOAP + "Fault":
            return request.unavailable(fault(message))
        if status != HTTPStatus.OK:
            return request.unavailable(ViesFailure.HTTP)
        if message.tag != VIES + "checkVatResponse":
            raise ValueError("Expected a VIES checkVatResponse")
        country = scalar(message, VIES + "countryCode")
        number = scalar(message, VIES + "vatNumber")
        received_date = scalar(message, VIES + "requestDate")
        valid = scalar(message, VIES + "valid")
        if (
            country != request.value[:2]
            or number != request.value[2:]
            or WIRE_DATE.fullmatch(received_date) is None
            or valid not in ("true", "false", "1", "0")
        ):
            raise ValueError("Invalid VIES response fields")
        result = ViesStatus.VALID if valid in ("true", "1") else ViesStatus.INVALID
        return ViesCheck(
            request.value, request.environment, result, date.fromisoformat(received_date[:10])
        )
    except (ValueError, OSError, etree.LxmlError):
        reason = ViesFailure.RESPONSE if status == HTTPStatus.OK else ViesFailure.HTTP
        return request.unavailable(reason)


def tls_context() -> ssl.SSLContext:
    if "SSL_CERT_FILE" in environ or "SSL_CERT_DIR" in environ:
        return ssl.create_default_context()
    return ssl.create_default_context(cafile=certifi.where())


def check_vat(
    value: str,
    *,
    environment: ViesEnvironment = ViesEnvironment.PRODUCTION,
    timeout: float = 10.0,
) -> ViesCheck:
    """Send one VAT ID to the fixed European Commission HTTPS endpoint."""
    if not isinstance(environment, ViesEnvironment):
        raise ValueError("Expected an explicit ViesEnvironment")
    if not math.isfinite(timeout) or not 0 < timeout <= MAX_TIMEOUT:
        raise ValueError("VIES socket timeout must be greater than zero and at most 30 seconds")
    check_input(value, environment)
    request = Request(value, environment)
    try:
        return send(request, timeout)
    except TimeoutError:
        return request.unavailable(ViesFailure.TIMEOUT)
    except (OSError, HTTPException):
        return request.unavailable(ViesFailure.TRANSPORT)


def send(request: Request, timeout: float) -> ViesCheck:
    connection = HTTPSConnection(HOST, timeout=timeout, context=tls_context())
    try:
        connection.request(
            "POST",
            request.path(),
            request.body(),
            headers={"Content-Type": "text/xml; charset=utf-8", "SOAPAction": '""'},
        )
        with connection.getresponse() as response:
            if HTTPStatus.MULTIPLE_CHOICES <= response.status < HTTPStatus.BAD_REQUEST:
                return request.unavailable(ViesFailure.HTTP)
            expected_length = response.length
            if expected_length is not None and expected_length > MAX_RESPONSE_BYTES:
                return request.unavailable(ViesFailure.RESPONSE)
            data = response.read(MAX_RESPONSE_BYTES + 1)
            if len(data) > MAX_RESPONSE_BYTES or (
                expected_length is not None and len(data) != expected_length
            ):
                return request.unavailable(ViesFailure.RESPONSE)
            return result(request, response.status, data)
    finally:
        connection.close()


class Entry(Params):
    value: Annotated[str, Field(min_length=4, max_length=MAX_ID_LENGTH)] = Field(repr=False)
    status: Annotated[ViesStatus, Field(strict=False)]
    request_date: date | None = None

    @field_validator("request_date", mode="before")
    @classmethod
    def parse_date(cls, value: object) -> object:
        if isinstance(value, str) and re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}", value):
            return date.fromisoformat(value)
        return value

    @model_validator(mode="after")
    def check_request_date(self) -> Self:
        if (self.request_date is None) != (self.status is ViesStatus.UNAVAILABLE):
            raise ValueError("A VIES request date is required for a definitive response only")
        return self


class Snapshot(Params):
    version: Annotated[str, Field(pattern=r"^[A-Za-z0-9][A-Za-z0-9._-]{0,79}$")]
    environment: Annotated[ViesEnvironment, Field(strict=False)]
    entries: Annotated[list[Entry], Field(max_length=MAX_RESULTS)]

    @model_validator(mode="after")
    def check_entries(self) -> Self:
        seen: set[str] = set()
        for entry in self.entries:
            check_input(entry.value, self.environment)
            if entry.value in seen:
                raise ValueError("Duplicate VAT ID in VIES snapshot")
            seen.add(entry.value)
        return self


class ReplayParams(Params):
    snapshot: Snapshot


class IssueCode(StrEnum):
    NOT_CHECKED = "VIES_NOT_CHECKED"
    UNAVAILABLE = "VIES_UNAVAILABLE"
    INVALID = "VIES_INVALID"


def replay(inputs: Mapping[str, pl.Expr], params: ReplayParams) -> ExpressionResult:
    value = inputs[VALUE]
    snapshot = params.snapshot
    values = [entry.value for entry in snapshot.entries]
    index = value.cast(pl.Enum(values), strict=False).to_physical()
    statuses = pl.lit(
        [entry.status.value for entry in snapshot.entries], dtype=pl.List(pl.String())
    )
    dates = pl.lit([entry.request_date for entry in snapshot.entries], dtype=pl.List(pl.Date()))
    status = statuses.list.get(index, null_on_oob=True)
    request_date = dates.list.get(index, null_on_oob=True)
    field = value.meta.output_name()
    result = pl.struct(
        value.alias("vat_id"),
        request_date.alias("request_date"),
        pl.lit(snapshot.version).alias("snapshot_version"),
        pl.lit(snapshot.environment.value).alias("environment"),
    )
    return ExpressionResult(
        pl.when(status == ViesStatus.VALID.value).then(result),
        (
            IssueRule(
                value.is_not_null() & index.is_null(),
                IssueCode.NOT_CHECKED,
                "VAT ID is absent from the VIES snapshot",
                field,
            ),
            IssueRule(
                (status == ViesStatus.UNAVAILABLE.value).fill_null(False),
                IssueCode.UNAVAILABLE,
                "The VIES lookup produced no definitive response",
                field,
            ),
            IssueRule(
                (status == ViesStatus.INVALID.value).fill_null(False),
                IssueCode.INVALID,
                "VIES reported the VAT ID as invalid",
                field,
            ),
        ),
    )


VAT_VIES_VALIDATE = ExpressionPlugin(
    manifest("tax.vat.vies.validate", ReplayParams, (VALUE,), pl.String()), replay
)
