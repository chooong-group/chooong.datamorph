"""Standalone host configuration and process entry point."""

from __future__ import annotations

import argparse
import ipaddress
import ssl
from pathlib import Path
from urllib.parse import urlsplit

import uvicorn
from jsonschema.exceptions import SchemaError
from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor

from .adapter import Limits
from .service import create_app
from .upstream import openai_model
from .wire import OPERATIONS, BadWire, WireSize, decode, object_value


def is_loopback(host: str) -> bool:
    try:
        return ipaddress.ip_address(host).is_loopback
    except ValueError:
        return False


def validate_upstream(base_url: str, api_key_path: Path | None) -> None:
    target = urlsplit(base_url)
    if (
        target.hostname is None
        or target.username is not None
        or target.password is not None
        or target.query
        or target.fragment
        or (
            target.scheme != "https"
            and not (
                target.scheme == "http"
                and is_loopback(target.hostname)
                and api_key_path is None
            )
        )
        or (target.scheme == "https" and api_key_path is None)
    ):
        raise ValueError("Invalid model endpoint or credential configuration")


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Run the independent DataMorph Pydantic AI sidecar."
    )
    parser.add_argument("--model", required=True)
    parser.add_argument("--model-url", required=True)
    parser.add_argument("--model-key-file", type=Path)
    parser.add_argument("--operation", choices=sorted(OPERATIONS), required=True)
    parser.add_argument("--instructions-file", type=Path, required=True)
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8080)
    parser.add_argument("--bearer-file", type=Path)
    parser.add_argument("--tls-cert", type=Path)
    parser.add_argument("--tls-key", type=Path)
    parser.add_argument("--tls-client-ca", type=Path)
    parser.add_argument("--input-field", action="append", default=None)
    parser.add_argument("--output-schema-file", type=Path)
    parser.add_argument("--otlp-traces-url")
    defaults = Limits()
    for name, default in (
        ("records", defaults.records),
        ("active-batches", defaults.active_batches),
        ("active-records", defaults.active_records),
        ("max-request-bytes", defaults.max_request_bytes),
        ("max-response-bytes", defaults.max_response_bytes),
        ("max-output-tokens", defaults.max_output_tokens),
        ("deadline-ms", defaults.deadline_ms),
        ("validation-retries", defaults.validation_retries),
    ):
        parser.add_argument("--" + name, type=int, default=default)
    return parser


def _text_file(path: Path, maximum: int) -> str:
    with path.open("rb") as source:
        data = source.read(maximum + 1)
    if len(data) > maximum:
        raise ValueError("Configuration file exceeds its limit")
    return data.decode("utf-8").strip()


def main() -> None:
    parser = _parser()
    args = parser.parse_args()
    traces = TracerProvider(
        resource=Resource.create({"service.name": "datamorph-pydantic-ai"})
    )
    try:
        limits = Limits(
            records=args.records,
            active_batches=args.active_batches,
            active_records=args.active_records,
            max_request_bytes=args.max_request_bytes,
            max_response_bytes=args.max_response_bytes,
            max_output_tokens=args.max_output_tokens,
            deadline_ms=args.deadline_ms,
            validation_retries=args.validation_retries,
        )
        with_tls = args.tls_cert is not None and args.tls_key is not None
        if (
            (args.tls_cert is None) != (args.tls_key is None)
            or (not is_loopback(args.host) and not with_tls)
            or ((not is_loopback(args.host) or with_tls) and args.bearer_file is None)
            or (args.bearer_file is not None and not with_tls)
            or (args.tls_client_ca is not None and not with_tls)
        ):
            raise ValueError("Network listeners and bearer credentials require TLS")
        validate_upstream(args.model_url, args.model_key_file)
        bearer = (
            _text_file(args.bearer_file, 8192) if args.bearer_file is not None else None
        )
        api_key = (
            _text_file(args.model_key_file, 8192)
            if args.model_key_file is not None
            else "local-no-key"
        )
        if (
            not api_key
            or not api_key.isascii()
            or not all(33 <= ord(char) <= 126 for char in api_key)
        ):
            raise ValueError("Invalid model credential")
        if args.otlp_traces_url:
            traces.add_span_processor(
                BatchSpanProcessor(OTLPSpanExporter(endpoint=args.otlp_traces_url))
            )
        model = openai_model(
            args.model,
            args.model_url,
            api_key,
            limits.max_response_bytes,
            limits.max_request_bytes,
        )
        app = create_app(
            model=model,
            operation=args.operation,
            instructions=_text_file(args.instructions_file, limits.max_request_bytes),
            limits=limits,
            bearer=bearer,
            input_fields=frozenset(args.input_field)
            if args.input_field is not None
            else None,
            output_schema=object_value(
                decode(_text_file(args.output_schema_file, limits.max_request_bytes))
            )
            if args.output_schema_file is not None
            else None,
            tracer=traces.get_tracer("datamorph.sidecar"),
        )
        uvicorn.run(
            app,
            host=args.host,
            port=args.port,
            limit_concurrency=limits.active_batches + 8,
            ssl_certfile=args.tls_cert,
            ssl_keyfile=args.tls_key,
            ssl_ca_certs=args.tls_client_ca,
            ssl_cert_reqs=ssl.CERT_REQUIRED
            if args.tls_client_ca is not None
            else ssl.CERT_NONE,
            proxy_headers=False,
            access_log=False,
            server_header=False,
        )
    except (OSError, ValueError, BadWire, WireSize, SchemaError):
        parser.exit(2, "Invalid sidecar configuration or inaccessible file.\n")
    finally:
        traces.shutdown()


if __name__ == "__main__":
    main()
