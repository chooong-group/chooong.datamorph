"""Shared model transport with a byte ceiling before the SDK buffers a response."""

from __future__ import annotations

from collections.abc import AsyncIterator

import httpx2
from openai import AsyncOpenAI
from pydantic_ai.models.openai import OpenAIChatModel
from pydantic_ai.profiles.openai import OpenAIModelProfile
from pydantic_ai.providers.openai import OpenAIProvider


class _BoundedStream(httpx2.AsyncByteStream):
    def __init__(
        self, stream: httpx2.AsyncByteStream, request: httpx2.Request, maximum: int
    ) -> None:
        self._stream = stream
        self._request = request
        self._remaining = maximum

    async def __aiter__(self) -> AsyncIterator[bytes]:
        async for part in self._stream:
            if len(part) > self._remaining:
                await self.aclose()
                raise httpx2.ReadError(
                    "Model response body exceeds its limit.", request=self._request
                )
            self._remaining -= len(part)
            yield part

    async def aclose(self) -> None:
        await self._stream.aclose()


class _BoundedTransport(httpx2.AsyncHTTPTransport):
    def __init__(self, maximum: int) -> None:
        super().__init__(trust_env=False, retries=0)
        self._maximum = maximum

    async def handle_async_request(self, request: httpx2.Request) -> httpx2.Response:
        request.headers["accept-encoding"] = "identity"
        response = await super().handle_async_request(request)
        encodings = response.headers.get_list("content-encoding", split_commas=True)
        if any(value.lower() != "identity" for value in encodings):
            await response.aclose()
            raise httpx2.ReadError(
                "Unexpected model response encoding.", request=request
            )
        if not isinstance(response.stream, httpx2.AsyncByteStream):
            await response.aclose()
            raise httpx2.ReadError("Expected a model response stream.", request=request)
        response.stream = _BoundedStream(response.stream, request, self._maximum)
        return response


def openai_model(
    model: str, origin: str, api_key: str, maximum: int
) -> OpenAIChatModel:
    client = AsyncOpenAI(
        base_url=origin,
        api_key=api_key,
        max_retries=0,
        http_client=httpx2.AsyncClient(
            trust_env=False,
            follow_redirects=False,
            transport=_BoundedTransport(maximum),
        ),
    )
    return OpenAIChatModel(
        model,
        provider=OpenAIProvider(openai_client=client),
        profile=OpenAIModelProfile(supports_json_schema_output=True),
    )
