"""Repeatable Rust/sidecar comparison on the same isolated OpenAI wire fixture."""

from __future__ import annotations

import argparse
import json
import re
import socket
import subprocess
import sys
import tempfile
import threading
from pathlib import Path
from queue import Queue

import uvicorn
from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import JSONResponse, Response
from starlette.routing import Route

MODEL = "gpt-4.1-mini"
INSTRUCTIONS = "Extract the exact total from the invoice. Do not round it."
TOKEN_LIMIT = 128


async def completion(request: Request) -> Response:
    body = await request.json()
    messages = body["messages"]
    assert body["model"] == MODEL
    assert body["response_format"]["type"] == "json_schema"
    assert body["max_completion_tokens"] == TOKEN_LIMIT
    assert any(
        INSTRUCTIONS in row["content"] for row in messages if row["role"] in {"system", "developer"}
    )
    payload = json.loads(messages[-1]["content"])
    assert messages[-1]["role"] == "user"
    amount = payload["amount"]
    assert amount in {"12.25", "0.37", "1088.125", "9007199254740993.00000000001"}
    return JSONResponse(
        {
            "id": "chatcmpl-fixture",
            "object": "chat.completion",
            "created": 0,
            "model": MODEL,
            "choices": [
                {
                    "index": 0,
                    "finish_reason": "stop",
                    "message": {"role": "assistant", "content": f'{{"total":{amount}}}'},
                }
            ],
            "usage": {"prompt_tokens": 88, "completion_tokens": 9, "total_tokens": 97},
        }
    )


def _wait_for_port(process: subprocess.Popen[str]) -> int:
    result: Queue[int | None] = Queue()

    def inspect_output() -> None:
        assert process.stderr is not None
        for line in process.stderr:
            match = re.search(r"Uvicorn running on http://127\.0\.0\.1:(\d+)", line)
            if match:
                result.put(int(match[1]))
                break
        else:
            result.put(None)
        for _ in process.stderr:
            pass

    threading.Thread(target=inspect_output, daemon=True).start()
    port = result.get(timeout=15)
    if port is None:
        raise RuntimeError("The sidecar process failed to start.")
    return port


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("--pairs", type=int, default=20)
    options = parser.parse_args()
    fixture = Starlette(routes=[Route("/v1/chat/completions", completion, methods=["POST"])])
    server = uvicorn.Server(uvicorn.Config(fixture, log_level="warning", access_log=False))
    with socket.socket() as listener, tempfile.TemporaryDirectory() as temporary:
        listener.bind(("127.0.0.1", 0))
        listener.listen()
        model_origin = f"http://127.0.0.1:{listener.getsockname()[1]}"
        upstream = threading.Thread(target=server.run, kwargs={"sockets": [listener]}, daemon=True)
        upstream.start()
        instructions = Path(temporary) / "instructions.txt"
        instructions.write_text(INSTRUCTIONS, encoding="utf-8")
        try:
            with subprocess.Popen(
                [
                    sys.executable,
                    "-m",
                    "datamorph_pydantic_ai",
                    "--model",
                    MODEL,
                    "--model-url",
                    f"{model_origin}/v1",
                    "--operation",
                    "extract",
                    "--instructions-file",
                    str(instructions),
                    "--max-output-tokens",
                    "128",
                    "--port",
                    "0",
                ],
                stderr=subprocess.PIPE,
                text=True,
            ) as sidecar:
                try:
                    port = _wait_for_port(sidecar)
                    subprocess.run(
                        [
                            str(options.binary.resolve()),
                            model_origin,
                            f"http://127.0.0.1:{port}",
                            MODEL,
                            str(options.pairs),
                            "--fixture",
                        ],
                        check=True,
                        timeout=180,
                    )
                finally:
                    sidecar.terminate()
                    sidecar.wait(timeout=10)
        finally:
            server.should_exit = True
            upstream.join(timeout=10)


if __name__ == "__main__":
    main()
