"""Shared model transport with a byte ceiling before the SDK buffers a response."""

from __future__ import annotations

import asyncio
import ipaddress
import socket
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
            if len(part) > min(self._remaining, 256 * 1024):
                await self.aclose()
                raise httpx2.ReadError(
                    "Model response body exceeds its limit.", request=self._request
                )
            self._remaining -= len(part)
            yield part

    async def aclose(self) -> None:
        await self._stream.aclose()


class _BoundedTransport(httpx2.AsyncHTTPTransport):
    def __init__(self, origin: str, maximum: int, maximum_request: int) -> None:
        super().__init__(trust_env=False, retries=0)
        self._origin = httpx2.URL(origin)
        self._maximum = maximum
        self._maximum_request = maximum_request

    async def handle_async_request(self, request: httpx2.Request) -> httpx2.Response:
        if len(request.content) > self._maximum_request:
            raise httpx2.RequestError(
                "Model request body exceeds its limit.", request=request
            )
        url = request.url
        if (
            url.scheme != self._origin.scheme
            or url.host != self._origin.host
            or url.port != self._origin.port
            or url.userinfo
        ):
            raise httpx2.ConnectError("Model origin is not approved.", request=request)
        peer = await _approved_peer(request)
        # Bind the actual connection to the checked address, keeping the original
        # HTTP authority and TLS hostname for certificate verification.
        request.headers["accept-encoding"] = "identity"
        request.extensions["sni_hostname"] = url.host
        request.url = url.copy_with(host=str(peer))
        try:
            response = await super().handle_async_request(request)
        finally:
            request.url = url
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


def _public_ip(address: ipaddress.IPv4Address | ipaddress.IPv6Address) -> bool:
    if isinstance(address, ipaddress.IPv6Address):
        if address.ipv4_mapped is not None:
            return _public_ip(address.ipv4_mapped)
        if address not in ipaddress.IPv6Network("2000::/3") or address.sixtofour:
            return False
    return (
        address.is_global
        and not address.is_multicast
        and str(address) != "168.63.129.16"
    )


async def _approved_peer(
    request: httpx2.Request,
) -> ipaddress.IPv4Address | ipaddress.IPv6Address:
    url = request.url
    try:
        literal = ipaddress.ip_address(url.host)
    except ValueError:
        literal = None
    if literal is not None and literal.is_loopback and url.scheme == "http":
        return literal
    if url.scheme != "https":
        raise httpx2.ConnectError(
            "TLS is required for a model endpoint.", request=request
        )
    addresses: tuple[ipaddress.IPv4Address | ipaddress.IPv6Address, ...]
    if literal is not None:
        addresses = (literal,)
    else:
        results = await asyncio.get_running_loop().getaddrinfo(
            url.host, url.port or 443, type=socket.SOCK_STREAM
        )
        addresses = tuple(
            dict.fromkeys(ipaddress.ip_address(info[4][0]) for info in results)
        )
    if not addresses or len(addresses) > 32 or not all(map(_public_ip, addresses)):
        raise httpx2.ConnectError("Model address is not approved.", request=request)
    return addresses[0]


def openai_model(
    model: str, origin: str, api_key: str, maximum: int, maximum_request: int
) -> OpenAIChatModel:
    client = AsyncOpenAI(
        base_url=origin,
        api_key=api_key,
        max_retries=0,
        http_client=httpx2.AsyncClient(
            trust_env=False,
            follow_redirects=False,
            transport=_BoundedTransport(origin, maximum, maximum_request),
        ),
    )
    return OpenAIChatModel(
        model,
        provider=OpenAIProvider(openai_client=client),
        profile=OpenAIModelProfile(supports_json_schema_output=True),
    )
