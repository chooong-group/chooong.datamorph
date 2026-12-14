"""Explicit VIES client and deterministic replay of saved VIES results."""

from __future__ import annotations

import math
import re
import ssl
from collections.abc import Iterable, Mapping
from concurrent.futures import Future
from contextlib import suppress
from dataclasses import dataclass, field, replace
from datetime import date
from enum import StrEnum
from http import HTTPStatus
from http.client import HTTPException, HTTPSConnection
from itertools import islice
from os import environ
from random import uniform
from socket import SHUT_RDWR, socket
from threading import Event, Lock, Thread
from time import monotonic
from typing import Annotated, Final, Self

import certifi
import polars as pl
from lxml import etree
from pydantic import Field, field_validator, model_validator

from chooong.datamorph.plugins import ExpressionPlugin, ExpressionResult, IssueRule
from chooong.datamorph_specialized.common import Params, manifest
from chooong.datamorph_specialized.tax import COUNTRIES
from chooong.datamorph_specialized.xml_validation import parse_document

VALUE: Final = "value"
HOST: Final = "ec.europa.eu"
SERVICE_PATH: Final = "/taxation_customs/vies/services/checkVatService"
TEST_PATH: Final = "/taxation_customs/vies/test-services/checkVatTestService"
SOAP: Final = "{http://schemas.xmlsoap.org/soap/envelope/}"
VIES: Final = "{urn:ec.europa.eu:taxud:vies:services:checkVat:types}"
MAX_RESPONSE_BYTES: Final = 64 * 1024
MAX_RESULTS: Final = 16_384
MAX_TIMEOUT: Final = 30
MAX_ATTEMPTS: Final = 4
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
    TLS = "TLS_ERROR"
    TIMEOUT = "TIMEOUT"
    CONNECT_TIMEOUT = "CONNECT_TIMEOUT"
    READ_TIMEOUT = "READ_TIMEOUT"
    DEADLINE = "DEADLINE_EXCEEDED"
    RATE_LIMITED = "RATE_LIMITED"
    CIRCUIT_OPEN = "CIRCUIT_OPEN"
    UPSTREAM_LIMIT = "HTTP_RATE_LIMITED"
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


SERVICE_FAULTS: Final = frozenset(
    {
        ViesFailure.TIMEOUT,
        ViesFailure.INVALID_INPUT,
        ViesFailure.INVALID_REQUESTER,
        ViesFailure.SERVICE,
        ViesFailure.MEMBER_STATE,
        ViesFailure.VAT_BLOCKED,
        ViesFailure.IP_BLOCKED,
        ViesFailure.GLOBAL_LIMIT,
        ViesFailure.GLOBAL_TIME_LIMIT,
        ViesFailure.MEMBER_STATE_LIMIT,
        ViesFailure.MEMBER_STATE_TIME_LIMIT,
    }
)
_RETRYABLE_FAILURES: Final = frozenset(
    {
        ViesFailure.TRANSPORT,
        ViesFailure.CONNECT_TIMEOUT,
        ViesFailure.READ_TIMEOUT,
        ViesFailure.TIMEOUT,
        ViesFailure.SERVICE,
        ViesFailure.MEMBER_STATE,
        ViesFailure.GLOBAL_LIMIT,
        ViesFailure.GLOBAL_TIME_LIMIT,
        ViesFailure.MEMBER_STATE_LIMIT,
        ViesFailure.MEMBER_STATE_TIME_LIMIT,
    }
)
_SERVICE_HEALTH_FAILURES: Final = _RETRYABLE_FAILURES | {
    ViesFailure.TLS,
    ViesFailure.UPSTREAM_LIMIT,
    ViesFailure.DEADLINE,
    ViesFailure.RESPONSE,
    ViesFailure.HTTP,
    ViesFailure.UNKNOWN_FAULT,
    ViesFailure.IP_BLOCKED,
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


@dataclass(frozen=True, slots=True)
class ViesPolicy:
    connect_timeout: float = 5.0
    read_timeout: float = 5.0
    total_timeout: float = 10.0
    max_attempts: int = 2
    min_interval: float = 1.0
    circuit_failures: int = 3
    circuit_cooldown: float = 30.0

    def __post_init__(self) -> None:
        timeouts = (self.connect_timeout, self.read_timeout, self.total_timeout)
        if any(not math.isfinite(value) or not 0 < value <= MAX_TIMEOUT for value in timeouts):
            raise ValueError("VIES timeouts must be greater than zero and at most 30 seconds")
        if not 1 <= self.max_attempts <= MAX_ATTEMPTS or self.circuit_failures < 1:
            raise ValueError("Invalid VIES attempt or circuit failure limit")
        intervals = (self.min_interval, self.circuit_cooldown)
        if any(not math.isfinite(value) or value <= 0 for value in intervals):
            raise ValueError("VIES rate and circuit intervals must be finite and positive")


class _ActiveRequest:
    """Cancel an active HTTPS exchange without sharing its HTTPConnection across threads."""

    def __init__(self) -> None:
        self.cancelled = Event()
        self.lock = Lock()
        self.socket: socket | None = None

    def bind(self, connection_socket: socket) -> None:
        with self.lock:
            if self.cancelled.is_set():
                raise TimeoutError
            self.socket = connection_socket

    def cancel(self) -> None:
        self.cancelled.set()
        with self.lock:
            if self.socket is not None:
                with suppress(OSError):
                    self.socket.shutdown(SHUT_RDWR)

    def unbind(self) -> None:
        with self.lock:
            self.socket = None


class ViesClient:
    """Explicit, rate-limited SOAP lookups in one VIES environment."""

    def __init__(
        self,
        *,
        environment: ViesEnvironment = ViesEnvironment.PRODUCTION,
        policy: ViesPolicy = ViesPolicy(),
    ) -> None:
        if not isinstance(environment, ViesEnvironment):
            raise ValueError("Expected an explicit ViesEnvironment")
        self._environment = environment
        self._policy = policy
        self._gate = Lock()
        self._next_request = 0.0
        self._blocked_until = 0.0
        self._failures = 0

    def check_vat(self, value: str, *, timeout: float | None = None) -> ViesCheck:
        """Check one VAT ID within the total time budget, including connection setup and retries."""
        if timeout is not None and (not math.isfinite(timeout) or not 0 < timeout <= MAX_TIMEOUT):
            raise ValueError("VIES timeout must be greater than zero and at most 30 seconds")
        check_input(value, self._environment)
        request = Request(value, self._environment)
        if not self._gate.acquire(blocking=False):
            return request.unavailable(ViesFailure.RATE_LIMITED)
        now = monotonic()
        if now < self._blocked_until:
            self._gate.release()
            return request.unavailable(ViesFailure.CIRCUIT_OPEN)
        if now < self._next_request:
            self._gate.release()
            return request.unavailable(ViesFailure.RATE_LIMITED)
        policy = self._policy
        if timeout is not None:
            policy = replace(
                policy, connect_timeout=timeout, read_timeout=timeout, total_timeout=timeout
            )
        active = _ActiveRequest()
        deadline = now + policy.total_timeout
        future: Future[ViesCheck] = Future()
        worker = Thread(
            target=self._run, args=(request, policy, deadline, active, future), daemon=True
        )
        try:
            worker.start()
        except RuntimeError:
            self._gate.release()
            raise
        try:
            return future.result(timeout=max(0.0, deadline - monotonic()))
        except TimeoutError:
            active.cancel()
            return request.unavailable(ViesFailure.DEADLINE)

    def _run(
        self,
        request: Request,
        policy: ViesPolicy,
        deadline: float,
        active: _ActiveRequest,
        future: Future[ViesCheck],
    ) -> None:
        try:
            try:
                check = self._attempts(request, policy, deadline, active)
                self._record_health(check, policy)
            finally:
                self._gate.release()
        except Exception as exc:
            # Relay unexpected errors to the caller. Normal service errors are result values.
            future.set_exception(exc)
        else:
            future.set_result(check)

    def _record_health(self, check: ViesCheck, policy: ViesPolicy) -> None:
        if check.status is not ViesStatus.UNAVAILABLE:
            self._failures = 0
        elif check.failure in _SERVICE_HEALTH_FAILURES:
            self._failures += 1
            if self._failures >= policy.circuit_failures:
                self._blocked_until = monotonic() + policy.circuit_cooldown

    def _attempts(
        self, request: Request, policy: ViesPolicy, deadline: float, active: _ActiveRequest
    ) -> ViesCheck:
        for index in range(policy.max_attempts):
            now = monotonic()
            if now >= deadline or active.cancelled.is_set():
                return request.unavailable(ViesFailure.DEADLINE)
            self._next_request = now + policy.min_interval
            check = _attempt(request, policy, deadline, active)
            if active.cancelled.is_set() or monotonic() >= deadline:
                return request.unavailable(ViesFailure.DEADLINE)
            if check.failure not in _RETRYABLE_FAILURES or index == policy.max_attempts - 1:
                return check
            now = monotonic()
            delay = max(self._next_request - now, uniform(0.25, 0.5) * 2**index)
            if now + delay >= deadline:
                return check
            active.cancelled.wait(delay)
        raise AssertionError("VIES policy requires at least one attempt")


_DEFAULT_CLIENTS = {
    environment: ViesClient(environment=environment, policy=ViesPolicy(max_attempts=1))
    for environment in ViesEnvironment
}


def check_vat(
    value: str,
    *,
    environment: ViesEnvironment = ViesEnvironment.PRODUCTION,
    timeout: float = 10.0,
) -> ViesCheck:
    """Make one rate-limited attempt at the fixed European Commission HTTPS endpoint."""
    if not isinstance(environment, ViesEnvironment):
        raise ValueError("Expected an explicit ViesEnvironment")
    return _DEFAULT_CLIENTS[environment].check_vat(value, timeout=timeout)


def _attempt(
    request: Request, policy: ViesPolicy, deadline: float, active: _ActiveRequest
) -> ViesCheck:
    phase = ViesFailure.CONNECT_TIMEOUT
    try:
        remaining = deadline - monotonic()
        if remaining <= 0:
            return request.unavailable(ViesFailure.DEADLINE)
        connection = HTTPSConnection(
            HOST, timeout=min(remaining, policy.connect_timeout), context=tls_context()
        )
        try:
            connection.connect()
            connection_socket = connection.sock
            if connection_socket is None:
                raise OSError("VIES connection did not establish a socket")
            active.bind(connection_socket)
            phase = ViesFailure.READ_TIMEOUT
            remaining = deadline - monotonic()
            if remaining <= 0:
                return request.unavailable(ViesFailure.DEADLINE)
            connection_socket.settimeout(min(remaining, policy.read_timeout))
            return _exchange(connection, request)
        finally:
            active.unbind()
            connection.close()
    except TimeoutError:
        reason = ViesFailure.DEADLINE if monotonic() >= deadline else phase
        return request.unavailable(reason)
    except ssl.SSLError:
        return request.unavailable(ViesFailure.TLS)
    except (OSError, HTTPException):
        return request.unavailable(ViesFailure.TRANSPORT)


def _exchange(connection: HTTPSConnection, request: Request) -> ViesCheck:
    connection.request(
        "POST",
        request.path(),
        request.body(),
        headers={"Content-Type": "text/xml; charset=utf-8", "SOAPAction": '""'},
    )
    with connection.getresponse() as response:
        if HTTPStatus.MULTIPLE_CHOICES <= response.status < HTTPStatus.BAD_REQUEST:
            return request.unavailable(ViesFailure.HTTP)
        if response.status == HTTPStatus.TOO_MANY_REQUESTS:
            return request.unavailable(ViesFailure.UPSTREAM_LIMIT)
        expected_length = response.length
        if expected_length is not None and expected_length > MAX_RESPONSE_BYTES:
            return request.unavailable(ViesFailure.RESPONSE)
        data = response.read(MAX_RESPONSE_BYTES + 1)
        if len(data) > MAX_RESPONSE_BYTES or (
            expected_length is not None and len(data) != expected_length
        ):
            return request.unavailable(ViesFailure.RESPONSE)
        check = result(request, response.status, data)
        if response.status == HTTPStatus.SERVICE_UNAVAILABLE and check.failure is ViesFailure.HTTP:
            return request.unavailable(ViesFailure.SERVICE)
        return check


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


class ViesSnapshotSource(StrEnum):
    EUROPEAN_COMMISSION_VIES = "european_commission_vies"
    SYNTHETIC = "synthetic"


class ViesSnapshot(Params):
    version: Annotated[str, Field(pattern=r"^[A-Za-z0-9][A-Za-z0-9._-]{0,79}$")]
    environment: Annotated[ViesEnvironment, Field(strict=False)]
    entries: Annotated[tuple[Entry, ...], Field(max_length=MAX_RESULTS, strict=False)]
    source: Annotated[ViesSnapshotSource, Field(strict=False)] | None = None
    captured_on: date | None = None

    @classmethod
    def from_checks(
        cls,
        checks: Iterable[ViesCheck],
        *,
        version: str,
        environment: ViesEnvironment,
        captured_on: date,
        source: ViesSnapshotSource = ViesSnapshotSource.EUROPEAN_COMMISSION_VIES,
    ) -> Self:
        """Create a versioned offline snapshot from explicit lookups of one environment."""
        entries: list[Entry] = []
        for check in islice(checks, MAX_RESULTS + 1):
            if check.environment is not environment:
                raise ValueError("VIES snapshot checks must all use its source environment")
            entries.append(
                Entry(value=check.value, status=check.status, request_date=check.request_date)
            )
        return cls(
            version=version,
            environment=environment,
            entries=tuple(entries),
            source=source,
            captured_on=captured_on,
        )

    @field_validator("captured_on", mode="before")
    @classmethod
    def parse_capture_date(cls, value: object) -> object:
        return Entry.parse_date(value)

    @model_validator(mode="after")
    def check_entries(self) -> Self:
        if (self.source is None) != (self.captured_on is None):
            raise ValueError("VIES snapshot source and capture date must appear together")
        if (
            self.source is ViesSnapshotSource.SYNTHETIC
            and self.environment is not ViesEnvironment.TEST
        ):
            raise ValueError("Synthetic VIES evidence requires the test environment")
        seen: set[str] = set()
        for entry in self.entries:
            check_input(entry.value, self.environment)
            if entry.value in seen:
                raise ValueError("Duplicate VAT ID in VIES snapshot")
            if (
                self.captured_on is not None
                and entry.request_date is not None
                and entry.request_date > self.captured_on
            ):
                raise ValueError("VIES request date is after snapshot capture date")
            seen.add(entry.value)
        return self


class ReplayParams(Params):
    snapshot: ViesSnapshot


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
    evidence = [
        value.alias("vat_id"),
        request_date.alias("request_date"),
        pl.lit(snapshot.version).alias("snapshot_version"),
        pl.lit(snapshot.environment.value).alias("environment"),
    ]
    if snapshot.source is not None:
        evidence.extend(
            (
                pl.lit(snapshot.source.value).alias("source"),
                pl.lit(snapshot.captured_on, dtype=pl.Date()).alias("captured_on"),
            )
        )
    return ExpressionResult(
        pl.when(status == ViesStatus.VALID.value).then(pl.struct(evidence)),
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
