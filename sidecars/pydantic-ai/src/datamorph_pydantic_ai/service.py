"""ASGI routing, authorization, deadlines and bounded batch admission."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import replace
from hmac import compare_digest
from http import HTTPStatus

from jsonschema.exceptions import SchemaError
from opentelemetry.trace import SpanKind, Tracer, get_tracer
from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator
from pydantic_ai.exceptions import UserError
from pydantic_ai.models import Model
from starlette.applications import Starlette
from starlette.requests import ClientDisconnect, Request
from starlette.responses import Response
from starlette.routing import Route

from .adapter import Adapter, Limits, OutputValidator
from .wire import (
    OPERATIONS,
    UINT32_MAX,
    VERSION,
    BadWire,
    Invocation,
    JsonObject,
    Record,
    WireSize,
    encode,
    response,
    validate_schema,
)

DEFAULT_LIMITS = Limits()
TRACE_CONTEXT = TraceContextTextMapPropagator()
CLIENT_CLOSED = 499


def _positive_header(request: Request, name: str) -> int:
    values = request.headers.getlist(name)
    if (
        len(values) != 1
        or len(values[0]) > 10
        or not values[0].isascii()
        or not values[0].isdigit()
    ):
        raise BadWire("Invalid request limit")
    value = int(values[0])
    if not 1 <= value <= UINT32_MAX:
        raise BadWire("Invalid request limit")
    return value


async def _body(request: Request, maximum: int) -> bytes:
    declared = request.headers.getlist("content-length")
    if declared and _positive_header(request, "content-length") > maximum:
        raise WireSize
    data = bytearray()
    async for chunk in request.stream():
        if len(chunk) > maximum - len(data):
            raise WireSize
        data.extend(chunk)
    return bytes(data)


async def _wait_for_disconnect(request: Request) -> None:
    while (await request.receive())["type"] != "http.disconnect":
        pass


def create_app(
    *,
    model: Model,
    operation: str,
    instructions: str,
    limits: Limits = DEFAULT_LIMITS,
    bearer: str | None = None,
    input_fields: frozenset[str] | None = None,
    output_schema: JsonObject | None = None,
    validators: tuple[OutputValidator, ...] = (),
    tracer: Tracer | None = None,
) -> Starlette:
    if (
        operation not in OPERATIONS
        or bearer is not None
        and (
            not bearer
            or len(bearer) > 8192
            or not bearer.isascii()
            or not all(33 <= ord(character) <= 126 for character in bearer)
        )
    ):
        raise ValueError("Invalid host configuration")
    if bearer is not None and (input_fields is None or output_schema is None):
        raise ValueError(
            "Network providers require an input allowlist and an approved schema"
        )
    if input_fields is not None and (
        len(input_fields) > 256
        or any(not name.strip() or len(name.encode()) > 512 for name in input_fields)
    ):
        raise ValueError("Invalid input field allowlist")
    approved_schema = None
    if output_schema is not None:
        approved_schema = encode(
            output_schema, limits.max_request_bytes, sort_keys=True
        )
        validate_schema(output_schema)
    authorized = f"Bearer {bearer}".encode("ascii") if bearer is not None else None
    traces = tracer or get_tracer("datamorph.sidecar")
    adapter = Adapter(model, instructions, limits, traces, validators)
    batches = asyncio.Semaphore(limits.active_batches)
    ready = False

    @asynccontextmanager
    async def lifespan(_: Starlette) -> AsyncIterator[None]:
        nonlocal ready
        ready = True
        try:
            yield
        finally:
            ready = False

    async def health(_: Request) -> Response:
        return Response(status_code=HTTPStatus.NO_CONTENT)

    async def readiness(_: Request) -> Response:
        return Response(
            status_code=HTTPStatus.NO_CONTENT
            if ready
            else HTTPStatus.SERVICE_UNAVAILABLE
        )

    async def invoke(request: Request) -> Response:
        supplied = request.headers.getlist("authorization")
        if authorized is not None and (
            len(supplied) != 1
            or not compare_digest(supplied[0].encode("latin-1"), authorized)
        ):
            return Response(status_code=HTTPStatus.UNAUTHORIZED)
        if not ready or batches.locked():
            return Response(status_code=HTTPStatus.SERVICE_UNAVAILABLE)
        if (
            request.headers.get("content-type", "").split(";", 1)[0].strip().lower()
            != "application/json"
            or request.headers.get("content-encoding", "identity").lower() != "identity"
        ):
            return Response(status_code=HTTPStatus.BAD_REQUEST)
        try:
            deadline = min(
                limits.deadline_ms, _positive_header(request, "datamorph-timeout-ms")
            )
            maximum = min(
                limits.max_response_bytes,
                _positive_header(request, "datamorph-max-response-bytes"),
            )
        except BadWire:
            return Response(status_code=HTTPStatus.BAD_REQUEST)

        async with batches:
            with traces.start_as_current_span(
                "datamorph.sidecar.invoke",
                context=TRACE_CONTEXT.extract(request.headers),
                kind=SpanKind.SERVER,
                record_exception=False,
                set_status_on_exception=False,
            ) as span:
                try:
                    async with asyncio.timeout(deadline / 1000):
                        invocation = Invocation.load(
                            await _body(request, limits.max_request_bytes)
                        )
                        if (
                            invocation.operation != operation
                            or len(invocation.records) > limits.records
                        ):
                            return Response(status_code=HTTPStatus.UNPROCESSABLE_ENTITY)
                        if (
                            approved_schema is not None
                            and encode(
                                invocation.schema,
                                limits.max_request_bytes,
                                sort_keys=True,
                            )
                            != approved_schema
                        ):
                            return Response(status_code=HTTPStatus.FORBIDDEN)
                        if input_fields is not None:
                            invocation = replace(
                                invocation,
                                records=tuple(
                                    Record(
                                        record.id,
                                        {
                                            name: value
                                            for name, value in record.input.items()
                                            if name in input_fields
                                        },
                                    )
                                    for record in invocation.records
                                ),
                            )
                        span.set_attribute("datamorph.protocol", VERSION)
                        span.set_attribute("datamorph.records", len(invocation.records))
                        work = asyncio.create_task(adapter.invoke(invocation, maximum))
                        disconnect = asyncio.create_task(_wait_for_disconnect(request))
                        try:
                            done, _ = await asyncio.wait(
                                (work, disconnect), return_when=asyncio.FIRST_COMPLETED
                            )
                            if disconnect in done:
                                return Response(status_code=CLIENT_CLOSED)
                            outcomes = work.result()
                        finally:
                            work.cancel()
                            disconnect.cancel()
                            await asyncio.gather(
                                work, disconnect, return_exceptions=True
                            )
                        body = encode(response(invocation, outcomes), maximum)
                        return Response(body, media_type="application/json")
                except TimeoutError:
                    return Response(status_code=HTTPStatus.GATEWAY_TIMEOUT)
                except WireSize:
                    return Response(status_code=HTTPStatus.REQUEST_ENTITY_TOO_LARGE)
                except ClientDisconnect:
                    return Response(status_code=CLIENT_CLOSED)
                except (SchemaError, UserError):
                    return Response(status_code=HTTPStatus.UNPROCESSABLE_ENTITY)
                except (BadWire, RecursionError):
                    return Response(status_code=HTTPStatus.BAD_REQUEST)
                except Exception:  # noqa: BLE001 - prevent SDK exceptions reaching ASGI logs
                    # An unexpected error after dispatch can have an upstream effect. Keep payloads
                    # and provider exception details out of the transport, logs and trace.
                    return Response(status_code=HTTPStatus.BAD_GATEWAY)

    return Starlette(
        lifespan=lifespan,
        routes=[
            Route("/healthz", health, methods=["GET"]),
            Route("/readyz", readiness, methods=["GET"]),
            Route("/v1/invoke", invoke, methods=["POST"]),
        ],
    )
