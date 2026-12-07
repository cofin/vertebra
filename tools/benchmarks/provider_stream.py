"""Per-token loop-thread cost of model provider adapters against a loopback streaming server.

Run ``python -m tools.benchmarks.provider_stream --tokens 20000 --mode blast --seam provider --dialect openai_chat``.
The server runs in a subprocess so its work does not count against the measured loop thread.
``blast`` writes 64 frames per chunk with no delay; ``paced`` writes one frame per chunk and drains
after each. ``provider`` consumes the adapter's batches directly; ``turn`` runs ``AgentRuntime.stream_turn``.
"""

from __future__ import annotations

import argparse
import asyncio
import struct
import subprocess
import sys
import time
import zlib
from collections.abc import Callable
from typing import Any, Literal

import msgspec

from vertebra.utils.serializers import encode_json, encode_json_bytes

__all__ = ("ProviderStreamResult", "benchmark_provider_stream", "main")

type Mode = Literal["blast", "paced"]
type Seam = Literal["provider", "turn"]
type Dialect = Literal[
    "openai_chat", "responses", "anthropic", "ollama_ndjson", "bedrock_eventstream", "gemini_generate_content"
]

DIALECTS: tuple[str, ...] = (
    "openai_chat",
    "responses",
    "anthropic",
    "ollama_ndjson",
    "bedrock_eventstream",
    "gemini_generate_content",
)
_BLAST_FRAMES_PER_CHUNK = 64


class ProviderStreamResult(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Loop-thread CPU and wall time per token for one run."""

    dialect: str
    mode: str
    seam: str
    tokens: int
    cpu_us_per_token: float
    wall_us_per_token: float


def _sse(payload: Any, event: str | None = None) -> bytes:
    prefix = f"event: {event}\n" if event else ""
    return f"{prefix}data: {encode_json(payload)}\n\n".encode()


def _event_stream(event_type: str, payload: Any) -> bytes:
    headers = b"".join(
        bytes([len(name)]) + name.encode() + b"\x07" + struct.pack(">H", len(value)) + value.encode()
        for name, value in ((":message-type", "event"), (":event-type", event_type))
    )
    body = encode_json_bytes(payload)
    total = 12 + len(headers) + len(body) + 4
    prelude = struct.pack(">II", total, len(headers))
    prelude += struct.pack(">I", zlib.crc32(prelude))
    message = prelude + headers + body
    return message + struct.pack(">I", zlib.crc32(message))


def _frames(dialect: str, tokens: int) -> tuple[str, list[bytes]]:
    """Return the content type and the encoded frames for ``tokens`` text deltas plus the terminal."""
    text = "tok "
    if dialect == "openai_chat":
        body = [_sse({"choices": [{"index": 0, "delta": {"content": text}}]}) for _ in range(tokens)]
        body.append(_sse({"choices": [{"index": 0, "delta": {}, "finish_reason": "stop"}]}))
        body.append(b"data: [DONE]\n\n")
        return "text/event-stream", body
    if dialect == "responses":
        body = [_sse({"type": "response.output_text.delta", "delta": text}) for _ in range(tokens)]
        output = [{"type": "message", "content": [{"type": "output_text", "text": text * tokens}]}]
        body.append(_sse({"type": "response.completed", "response": {"status": "completed", "output": output}}))
        return "text/event-stream", body
    if dialect == "anthropic":
        body = [
            _sse({"type": "message_start", "message": {"model": "bench"}}),
            _sse({"type": "content_block_start", "index": 0, "content_block": {"type": "text", "text": ""}}),
        ]
        delta = {"type": "content_block_delta", "index": 0, "delta": {"type": "text_delta", "text": text}}
        body.extend(_sse(delta) for _ in range(tokens))
        body.append(_sse({"type": "content_block_stop", "index": 0}))
        body.append(_sse({"type": "message_delta", "delta": {"stop_reason": "end_turn"}}))
        body.append(_sse({"type": "message_stop"}))
        return "text/event-stream", body
    if dialect == "ollama_ndjson":
        body = [(encode_json({"message": {"content": text}}) + "\n").encode() for _ in range(tokens)]
        body.append((encode_json({"done": True, "done_reason": "stop"}) + "\n").encode())
        return "application/x-ndjson", body
    if dialect == "bedrock_eventstream":
        body = [
            _event_stream("contentBlockDelta", {"contentBlockIndex": 0, "delta": {"text": text}}) for _ in range(tokens)
        ]
        body.append(_event_stream("contentBlockStop", {"contentBlockIndex": 0}))
        body.append(_event_stream("messageStop", {"stopReason": "end_turn"}))
        body.append(_event_stream("metadata", {"usage": {"inputTokens": 1, "outputTokens": tokens}}))
        return "application/vnd.amazon.eventstream", body
    body = [_sse({"candidates": [{"content": {"parts": [{"text": text}]}}]}) for _ in range(tokens)]
    body.append(_sse({"candidates": [{"content": {"parts": [{"text": ""}]}, "finishReason": "STOP"}]}))
    return "text/event-stream", body


async def _serve(dialect: str, tokens: int, mode: str) -> None:
    content_type, frames = _frames(dialect, tokens)
    group = _BLAST_FRAMES_PER_CHUNK if mode == "blast" else 1
    chunks = [b"".join(frames[offset : offset + group]) for offset in range(0, len(frames), group)]

    async def handle(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        while True:
            try:
                head = await reader.readuntil(b"\r\n\r\n")
            except (asyncio.IncompleteReadError, ConnectionError):
                return
            length = next(
                (
                    int(line.split(b":", 1)[1])
                    for line in head.split(b"\r\n")
                    if line.lower().startswith(b"content-length:")
                ),
                0,
            )
            await reader.readexactly(length)
            writer.write(
                f"HTTP/1.1 200 OK\r\ncontent-type: {content_type}\r\ntransfer-encoding: chunked\r\n\r\n".encode()
            )
            for chunk in chunks:
                writer.write(b"%x\r\n%s\r\n" % (len(chunk), chunk))
                if mode == "paced":
                    await writer.drain()
            writer.write(b"0\r\n\r\n")
            await writer.drain()

    server = await asyncio.start_server(handle, "127.0.0.1", 0)
    print(server.sockets[0].getsockname()[1], flush=True)
    async with server:
        await server.serve_forever()


def _provider(dialect: str, url: str) -> Any:
    from vertebra._vertebra import AsyncHttpClient
    from vertebra.agent.providers.anthropic import AnthropicProvider
    from vertebra.agent.providers.bedrock import BedrockProvider
    from vertebra.agent.providers.chat import OpenAICompatibleProvider
    from vertebra.agent.providers.google import GoogleGenAIProvider
    from vertebra.agent.providers.ollama import OllamaProvider
    from vertebra.agent.providers.responses import OpenAIProvider

    client = AsyncHttpClient(trust_env=False)
    factories: dict[str, Callable[[], Any]] = {
        "openai_chat": lambda: OpenAICompatibleProvider("bench", profile="vllm", base_url=url, client=client),
        "responses": lambda: OpenAIProvider("bench", api_key="bench", base_url=url, client=client),
        "anthropic": lambda: AnthropicProvider("bench", api_key="bench", base_url=url, client=client),
        "ollama_ndjson": lambda: OllamaProvider("bench", base_url=url, client=client),
        "bedrock_eventstream": lambda: BedrockProvider(
            "bench",
            region="us-east-1",
            endpoint_url=url,
            access_key_id="AKIDBENCH",
            secret_access_key="secret",
            client=client,
        ),
        "gemini_generate_content": lambda: GoogleGenAIProvider("bench", api_key="bench", base_url=url, client=client),
    }
    return factories[dialect]()


async def _consume(dialect: str, url: str, seam: str) -> None:
    from vertebra.agent import Agent, AgentRuntime, TurnRequest
    from vertebra.agent.agents import AgentMessage

    provider = _provider(dialect, url)
    if seam == "turn":
        async for _ in AgentRuntime(Agent(name="bench"), model_provider=provider).stream_turn(TurnRequest(prompt="go")):
            pass
    else:
        async for _ in provider.stream_chat_batches((AgentMessage(role="user", content="go"),), (), ""):
            pass
    await provider.aclose()


def benchmark_provider_stream(
    *, tokens: int = 20000, mode: Mode = "blast", seam: Seam = "provider", dialect: Dialect = "openai_chat"
) -> ProviderStreamResult:
    """Start the loopback server, warm up once, and measure one full stream."""
    server = subprocess.Popen(
        [sys.executable, "-m", "tools.benchmarks.provider_stream", "--serve", dialect, str(tokens), mode],
        stdout=subprocess.PIPE,
        text=True,
    )
    try:
        port = int((server.stdout.readline() if server.stdout is not None else "").strip())
        url = f"http://127.0.0.1:{port}"

        async def run() -> tuple[float, float]:
            await _consume(dialect, url, seam)
            cpu, wall = time.thread_time(), time.perf_counter()
            await _consume(dialect, url, seam)
            return time.thread_time() - cpu, time.perf_counter() - wall

        cpu, wall = asyncio.run(run())
    finally:
        server.terminate()
        server.wait(timeout=5)
    return ProviderStreamResult(
        dialect=dialect,
        mode=mode,
        seam=seam,
        tokens=tokens,
        cpu_us_per_token=cpu / tokens * 1e6,
        wall_us_per_token=wall / tokens * 1e6,
    )


def main(argv: list[str] | None = None) -> int:
    """Command-line entry point."""
    args = list(sys.argv[1:] if argv is None else argv)
    if args[:1] == ["--serve"]:
        asyncio.run(_serve(args[1], int(args[2]), args[3]))
        return 0
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--tokens", type=int, default=20000)
    parser.add_argument("--mode", choices=("blast", "paced"), default="blast")
    parser.add_argument("--seam", choices=("provider", "turn"), default="provider")
    parser.add_argument("--dialect", choices=DIALECTS, default="openai_chat")
    options = parser.parse_args(args)
    result = benchmark_provider_stream(
        tokens=options.tokens, mode=options.mode, seam=options.seam, dialect=options.dialect
    )
    print(
        f"{result.dialect} {result.seam} {result.mode}: "
        f"{result.cpu_us_per_token:.2f} us/token loop CPU, {result.wall_us_per_token:.2f} us/token wall"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
