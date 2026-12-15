"""Measure LiveState room fan-out on the ASGI path against the Vertebra ingress path.

Run with ``uv run --no-sync python -m tools.benchmarks.realtime_fanout``. The script prints one
table: the worker time per 5 KB publication on the ASGI path for 1, 100, and 1,000 subscribers,
the worker time of one ``LiveStateTicketMount.publish`` call on a running embedded server, the
delivery rate and median latency for 200 ingress sockets, and the ticket POST round trip.
"""

import asyncio
import contextlib
import os
import signal
import socket
import statistics
import subprocess
import sys
import tempfile
import textwrap
import time
import urllib.error
import urllib.request
from collections.abc import AsyncIterator, Generator
from pathlib import Path
from typing import Any

from websockets.asyncio.client import connect

from vertebra.framework.realtime.auth import LiveStateTicketMount, RealtimeSession, WebViewOriginPolicy
from vertebra.framework.realtime.live import LiveState, LiveStateRoom
from vertebra.framework.security import SecurityContext
from vertebra.supervisor import EmbeddedPythonRuntime, find_server_binary
from vertebra.utils.serializers import decode_json, encode_json_bytes

__all__ = ("main",)

FRAME_BYTES = 5 * 1024
ASGI_PUBLICATIONS = 2_000
SUBSCRIBER_COUNTS = (1, 100, 1_000)
SOCKETS = 200
INGRESS_PUBLICATIONS = 1_000
TICKET_REQUESTS = 2_000
ORIGIN = "http://localhost:5173"

_SERVER_APP = textwrap.dedent(
    """\
    import time
    from collections.abc import Mapping

    from vertebra.framework.app import Vertebra
    from vertebra.framework.realtime.live import LiveState, LiveStateRoom
    from vertebra.framework.realtime.auth import LiveStateTicketMount, RealtimeSession, WebViewOriginPolicy
    from vertebra.framework.security import Principal, SecurityContext


    class Document(LiveState):
        title: str = "Draft"


    async def authenticate(headers: Mapping[str, str]) -> RealtimeSession | None:
        if headers.get("authorization") != "Bearer bench":
            return None
        return RealtimeSession(Principal(subject="bench"), time.time() + 3600)


    async def resolve_room(_context: SecurityContext, topic: str) -> LiveStateRoom | None:
        return room if topic == "doc" else None


    live = LiveStateTicketMount(
        audience="bench",
        origins=WebViewOriginPolicy(dev_origins=("http://localhost:5173",)),
        authenticate=authenticate,
        socket_authenticate=authenticate,
        resolve_room=resolve_room,
        recheck_seconds=3600,
        allow_insecure_loopback=True,
        max_pending=8192,
    )
    room = LiveStateRoom("doc", Document(), publish_fn=live.publish)
    app = Vertebra()
    app.mount("/live", live)


    @app.get("/health")
    def health() -> bytes:
        return b"ok"


    @app.post("/burst")
    async def burst(count: int = 1000) -> bytes:
        padding = b"\\x00" * (5 * 1024 - 8)
        started = time.perf_counter_ns()
        for _ in range(count):
            await live.publish("doc", time.time_ns().to_bytes(8, "little") + padding)
        return str((time.perf_counter_ns() - started) // count).encode()
    """
)


class _Document(LiveState):
    title: str = "Draft"


async def _no_session(_headers: Any) -> RealtimeSession | None:
    return None


def _asgi_publication_ns(subscribers: int) -> float:
    """Return worker nanoseconds per publication on the ASGI path with ``subscribers`` sockets."""
    frame = b"\x95" + b"\x00" * (FRAME_BYTES - 1)

    async def updates(_room: LiveStateRoom) -> AsyncIterator[bytes]:
        for _ in range(ASGI_PUBLICATIONS):
            yield frame

    async def resolve(_context: SecurityContext, _topic: str) -> LiveStateRoom | None:
        return None

    mount = LiveStateTicketMount(
        audience="bench",
        origins=WebViewOriginPolicy(dev_origins=(ORIGIN,)),
        authenticate=_no_session,
        resolve_room=resolve,
        subscribe=updates,
    )
    room = LiveStateRoom("doc", _Document())
    sent: list[Any] = []

    async def send(message: Any) -> None:
        sent.append(message)

    async def run() -> int:
        started = time.perf_counter_ns()
        await asyncio.gather(*(mount._forward_publications(room, send) for _ in range(subscribers)))
        return time.perf_counter_ns() - started

    elapsed = asyncio.run(run())
    return elapsed / ASGI_PUBLICATIONS


def _free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def _http(url: str, *, body: bytes = b"", headers: dict[str, str] | None = None) -> bytes:
    request = urllib.request.Request(url, data=body, headers=headers or {}, method="POST")
    with urllib.request.urlopen(request, timeout=30) as response:
        return bytes(response.read())


@contextlib.contextmanager
def _embedded_server() -> Generator[int]:
    with tempfile.TemporaryDirectory() as app_dir:
        (Path(app_dir) / "vtb_realtime_bench.py").write_text(_SERVER_APP, encoding="utf-8")
        port = _free_port()
        env = dict(os.environ)
        env["VERTEBRA_SERVER_BINARY"] = find_server_binary()
        EmbeddedPythonRuntime.detect().apply(env)
        env.pop("VERTEBRA_OFFLOAD_CONFIG", None)
        env["PYTHONPATH"] = os.pathsep.join([app_dir, *(p for p in sys.path if p)])
        command = [sys.executable, "-c", "from vertebra.cli import cli; cli()", "run", "--host", "127.0.0.1"]
        command += ["--port", str(port), "--workers", "1", "--topology", "embedded", "--no-banner"]
        proc = subprocess.Popen(
            [*command, "vtb_realtime_bench:app"],
            env=env,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            start_new_session=True,
        )
        try:
            deadline = time.monotonic() + 30
            while True:
                try:
                    with urllib.request.urlopen(f"http://127.0.0.1:{port}/health", timeout=1):
                        break
                except (urllib.error.URLError, ConnectionError):
                    if time.monotonic() > deadline or proc.poll() is not None:
                        raise RuntimeError("vertebra-server did not start") from None
                    time.sleep(0.1)
            yield port
        finally:
            with contextlib.suppress(ProcessLookupError):
                os.killpg(proc.pid, signal.SIGTERM)
            proc.wait(timeout=10)


async def _ingress_fanout(port: int) -> tuple[float, float, float]:
    """Return publish nanoseconds, deliveries per second, and median latency in milliseconds."""
    latencies: list[int] = []
    sockets = [
        await connect(
            f"ws://127.0.0.1:{port}/live/doc",
            additional_headers={"Authorization": "Bearer bench"},
            max_size=None,
        )
        for _ in range(SOCKETS)
    ]

    async def read(client: Any) -> None:
        for _ in range(INGRESS_PUBLICATIONS):
            message = await client.recv()
            latencies.append(time.time_ns() - int.from_bytes(message[:8], "little"))

    readers = [asyncio.create_task(read(client)) for client in sockets]
    started = time.perf_counter()
    publish_ns = float(await asyncio.to_thread(_http, f"http://127.0.0.1:{port}/burst?count={INGRESS_PUBLICATIONS}"))
    await asyncio.gather(*readers)
    elapsed = time.perf_counter() - started
    for client in sockets:
        await client.close()
    return publish_ns, len(latencies) / elapsed, statistics.median(latencies) / 1e6


def _ticket_round_trip_ms(port: int) -> float:
    headers = {"Origin": ORIGIN, "Authorization": "Bearer bench", "Content-Type": "application/json"}
    body = encode_json_bytes({"topic": "doc"})
    samples = []
    for _ in range(TICKET_REQUESTS):
        started = time.perf_counter_ns()
        decode_json(_http(f"http://127.0.0.1:{port}/live/ticket", body=body, headers=headers))
        samples.append(time.perf_counter_ns() - started)
    return statistics.median(samples) / 1e6


def main() -> None:
    """Run every measurement and print the table."""
    rows = [
        (f"ASGI worker time per 5 KB publication, {count} subscribers", f"{_asgi_publication_ns(count):,.0f} ns")
        for count in SUBSCRIBER_COUNTS
    ]
    with _embedded_server() as port:
        publish_ns, rate, latency_ms = asyncio.run(_ingress_fanout(port))
        rows.append(("Ingress worker time per LiveStateTicketMount.publish", f"{publish_ns:,.0f} ns"))
        rows.append((f"Ingress deliveries per second, {SOCKETS} sockets", f"{rate:,.0f}"))
        rows.append((f"Ingress median delivery latency, {SOCKETS} sockets", f"{latency_ms:,.2f} ms"))
        rows.append(("Ticket POST median round trip", f"{_ticket_round_trip_ms(port):,.2f} ms"))
    width = max(len(label) for label, _ in rows)
    print(f"| {'Measurement'.ljust(width)} | Value |")
    print(f"| {'-' * width} | ----- |")
    for label, value in rows:
        print(f"| {label.ljust(width)} | {value} |")


if __name__ == "__main__":
    main()
