from __future__ import annotations

import asyncio
import threading
from collections.abc import Sequence

from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from pydantic_ai.messages import ModelMessage, ModelResponse, TextPart
from pydantic_ai.models.function import AgentInfo, FunctionModel
from pydantic_ai.profiles import ModelProfile
from pydantic_ai.usage import RequestUsage
from pytest import MonkeyPatch
from starlette.testclient import TestClient
from starlette.types import Message, Scope

from datamorph_pydantic_ai.adapter import Limits
from datamorph_pydantic_ai.service import create_app
from datamorph_pydantic_ai.wire import Invocation

HEADERS = {
    "content-type": "application/json",
    "datamorph-timeout-ms": "3000",
    "datamorph-max-response-bytes": "4096",
}
REQUEST = b"""{"version":"1","operation":"extract","batch_id":4,"output_schema":{"type":"object","properties":{"total":{"type":"number"}},"required":["total"],"additionalProperties":false},"records":[{"id":11,"input":{"source":"synthetic"}},{"id":22,"input":{"source":"synthetic"}}]}"""
PROFILE = ModelProfile(supports_json_schema_output=True)


def test_service_retries_host_validation_preserves_decimals_and_redacts_traces(
    monkeypatch: MonkeyPatch,
) -> None:
    monkeypatch.setenv("OTEL_SDK_DISABLED", "false")
    seen: list[bool] = []
    barrier = asyncio.Event()
    entered = 0

    async def model(messages: Sequence[ModelMessage], info: AgentInfo) -> ModelResponse:
        nonlocal entered
        assert info.model_request_parameters.output_object is not None
        assert "synthetic-private-note" not in str(messages)
        retry = any("configured business rules" in str(message) for message in messages)
        seen.append(retry)
        if not retry:
            entered += 1
            if entered == 2:
                barrier.set()
            await asyncio.wait_for(barrier.wait(), 1)
        payload = '{"total":9007199254740993.00000000001}' if retry else '{"total":-1}'
        return ModelResponse(
            parts=[TextPart(payload)],
            usage=RequestUsage(input_tokens=7, output_tokens=2),
        )

    trace_provider = TracerProvider()
    exporter = InMemorySpanExporter()
    trace_provider.add_span_processor(SimpleSpanProcessor(exporter))
    app = create_app(
        model=FunctionModel(model, profile=PROFILE),
        operation="extract",
        instructions="Use the approved synthetic fields.",
        limits=Limits(validation_retries=1, active_records=2),
        bearer="synthetic-bearer",
        input_fields=frozenset({"source"}),
        output_schema=Invocation.load(REQUEST).schema,
        validators=(lambda output: output["total"] != -1,),
        tracer=trace_provider.get_tracer("test"),
    )
    with TestClient(app) as client:
        assert client.get("/healthz").status_code == 204
        assert client.get("/readyz").status_code == 204
        assert (
            client.post("/v1/invoke", content=REQUEST, headers=HEADERS).status_code
            == 401
        )
        headers = HEADERS | {
            "authorization": "Bearer synthetic-bearer",
            "traceparent": "00-12345678901234567890123456789012-abcdef1234567890-01",
            "baggage": "synthetic-baggage=ignored",
        }
        for invalid in (
            REQUEST.replace(b'"version":"1"', b'"version":"2"'),
            REQUEST.replace(b'"id":22', b'"id":11'),
            REQUEST.replace(b'"batch_id":4', b'"batch_id":4,"batch_id":5'),
        ):
            assert (
                client.post("/v1/invoke", content=invalid, headers=headers).status_code
                == 400
            )
        assert not seen
        altered = REQUEST.replace(b'"type":"number"', b'"type":"string"')
        assert (
            client.post("/v1/invoke", content=altered, headers=headers).status_code
            == 403
        )
        extra = REQUEST.replace(
            b'"source":"synthetic"',
            b'"source":"synthetic","private":"synthetic-private-note"',
        )
        response = client.post("/v1/invoke", content=extra, headers=headers)
        assert response.status_code == 200, response.text
        assert response.content.count(b"9007199254740993.00000000001") == 2
        assert response.json()["usage"] == {"input_tokens": 28, "output_tokens": 8}
        assert [row["success"]["id"] for row in response.json()["outcomes"]] == [11, 22]
        assert seen.count(True) == seen.count(False) == 2
    spans = exporter.get_finished_spans()
    assert {span.name for span in spans} == {
        "datamorph.sidecar.invoke",
        "datamorph.sidecar.record",
    }
    assert "synthetic" not in str([span.attributes for span in spans])
    trace_id = int("12345678901234567890123456789012", 16)
    assert all(
        span.context is not None and span.context.trace_id == trace_id for span in spans
    )
    records = [span for span in spans if span.name == "datamorph.sidecar.record"]
    assert all(
        span.attributes and span.attributes["datamorph.validation_retries"] == 1
        for span in records
    )
    trace_provider.shutdown()


def test_deadline_cancels_pending_records_and_restores_admission() -> None:
    entered = threading.Event()
    cancelled = threading.Event()

    async def model(
        _messages: Sequence[ModelMessage], _info: AgentInfo
    ) -> ModelResponse:
        entered.set()
        try:
            await asyncio.Event().wait()
        finally:
            cancelled.set()
        raise AssertionError("Expected cancellation")

    app = create_app(
        model=FunctionModel(model, profile=PROFILE),
        operation="extract",
        instructions="Extract.",
        limits=Limits(active_batches=1, deadline_ms=1000),
    )
    with TestClient(app) as client:
        reply = client.post(
            "/v1/invoke",
            content=REQUEST,
            headers=HEADERS | {"datamorph-timeout-ms": "200"},
        )
        assert entered.is_set() and cancelled.is_set()
        assert reply.status_code == 504
        oversized = REQUEST + b" " * (256 * 1024)
        assert (
            client.post("/v1/invoke", content=oversized, headers=HEADERS).status_code
            == 413
        )


def test_http_disconnect_cancels_the_model_future() -> None:
    async def run() -> None:
        started = asyncio.Event()
        cancelled = asyncio.Event()

        async def model(
            _messages: Sequence[ModelMessage], _info: AgentInfo
        ) -> ModelResponse:
            started.set()
            try:
                await asyncio.Event().wait()
            finally:
                cancelled.set()
            raise AssertionError("Expected cancellation")

        app = create_app(
            model=FunctionModel(model, profile=PROFILE),
            operation="extract",
            instructions="Extract.",
        )
        scope: Scope = {
            "type": "http",
            "method": "POST",
            "path": "/v1/invoke",
            "headers": [
                (name.encode(), value.encode()) for name, value in HEADERS.items()
            ],
        }
        messages: list[Message] = []
        request_data: Message = {
            "type": "http.request",
            "body": REQUEST,
            "more_body": False,
        }
        requests = iter((request_data,))

        async def receive() -> Message:
            first = next(requests, None)
            if first is not None:
                return first
            await started.wait()
            return {"type": "http.disconnect"}

        async def send(message: Message) -> None:
            messages.append(message)

        async with app.router.lifespan_context(app):
            await asyncio.wait_for(app(scope, receive, send), 1)
        assert cancelled.is_set()
        assert messages[0]["status"] == 499
        assert not messages[-1].get("body")

    asyncio.run(run())
