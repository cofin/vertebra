"""Compare A2A gRPC on ``grpc.aio.Server`` with ``grpc_ingress`` on vertebra-server.

Run with ``uv run --no-sync python -m tools.benchmarks.a2a_grpc [--topology embedded|shm]``.
The script serves the same task service twice: in process through ``register_a2a_grpc``,
and on a vertebra-server subprocess over h2c with ``A2ABindingsConfig(grpc_ingress=True)``.
It prints one JSON object with unary ``SendMessage`` latency percentiles and the per-event
cost of ``SendStreamingMessage`` for each binding.
"""

import argparse
import asyncio
import contextlib
import os
import platform
import socket
import statistics
import subprocess
import sys
import sysconfig
import tempfile
import textwrap
import time
import urllib.request
from collections.abc import Callable, Generator
from pathlib import Path
from typing import Any

import grpc
from a2a.types import a2a_pb2 as proto
from a2a.types.a2a_pb2_grpc import A2AServiceStub

from vertebra.agent.a2a.grpc import register_a2a_grpc
from vertebra.agent.a2a.models import Artifact, Message, TaskStatus, TextPart
from vertebra.agent.a2a.sdk import A2ARequestHandler
from vertebra.agent.a2a.service import A2AService
from vertebra.utils.serializers import encode_json

__all__ = ("main",)

_UNARY_WARMUP = 200
_UNARY_CALLS = 2000
_BURST_EVENTS = 500
_STREAM_RUNS = 20
_METADATA = (("a2a-version", "1.0"),)

_INGRESS_APP = textwrap.dedent(
    """\
    from vertebra.agent.a2a import A2ABindingsConfig, A2AConfig, AgentCard
    from vertebra.agent.plugin import AgentPlugin, AgentPluginConfig
    from vertebra.framework._app import Vertebra
    from tools.benchmarks.a2a_grpc import execute

    plugin = AgentPlugin(
        AgentPluginConfig(
            mcp=None,
            a2a=A2AConfig(agent_card=AgentCard(name="a2a-grpc-bench")),
            a2a_bindings=A2ABindingsConfig(grpc_ingress=True),
        )
    )
    plugin.a2a_service.executor = execute
    app = Vertebra()


    @app.get("/health")
    def health() -> bytes:
        return b"ok"


    plugin.mount_native(app)
    """
)


async def execute(message: Message, context_id: str | None, task_id: str) -> tuple[TaskStatus, tuple[Artifact, ...]]:
    """Complete at once; ``burst-N`` message ids produce ``N`` artifact updates."""
    if message.message_id.startswith("burst-"):
        count = int(message.message_id.split("-")[1])
        return TaskStatus(state="completed"), tuple(
            Artifact(artifact_id=f"{task_id}-{index}", parts=(TextPart(text="x"),)) for index in range(count)
        )
    return TaskStatus(state="completed"), ()


def _send(message_id: str) -> proto.SendMessageRequest:
    return proto.SendMessageRequest(
        message=proto.Message(message_id=message_id, role=proto.ROLE_USER, parts=[proto.Part(text="hi")])
    )


async def _measure(target: str) -> dict[str, float]:
    async with grpc.aio.insecure_channel(target) as channel:
        create_stub: Callable[[grpc.aio.Channel], Any] = A2AServiceStub
        stub = create_stub(channel)
        for index in range(_UNARY_WARMUP):
            await stub.SendMessage(_send(f"warm-{index}"), metadata=_METADATA, timeout=10)
        samples: list[float] = []
        for index in range(_UNARY_CALLS):
            started = time.perf_counter()
            await stub.SendMessage(_send(f"unary-{index}"), metadata=_METADATA, timeout=10)
            samples.append(time.perf_counter() - started)
        samples.sort()
        p50 = samples[len(samples) // 2]
        p99 = samples[int(len(samples) * 0.99)]
        walls: list[float] = []
        for index in range(_STREAM_RUNS):
            started = time.perf_counter()
            stream = stub.SendStreamingMessage(_send(f"burst-{_BURST_EVENTS}-{index}"), metadata=_METADATA, timeout=30)
            events = [event async for event in stream]
            walls.append(time.perf_counter() - started)
            if len(events) < _BURST_EVENTS:
                msg = f"stream returned {len(events)} events, expected at least {_BURST_EVENTS}"
                raise RuntimeError(msg)
        return {
            "send_message_p50_us": round(p50 * 1e6, 1),
            "send_message_p99_us": round(p99 * 1e6, 1),
            "stream_event_us": round((statistics.median(walls) - p50) / _BURST_EVENTS * 1e6, 2),
        }


async def _grpcio_binding() -> dict[str, float]:
    async with contextlib.aclosing(A2AService(executor=execute)) as service:
        server = grpc.aio.server()
        register_a2a_grpc(server, A2ARequestHandler(service))
        port = server.add_insecure_port("127.0.0.1:0")
        await server.start()
        try:
            return await _measure(f"127.0.0.1:{port}")
        finally:
            await server.stop(grace=0)


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


@contextlib.contextmanager
def _ingress_server(topology: str) -> Generator[str]:
    repo_root = Path(__file__).resolve().parents[2]
    port = _free_port()
    with tempfile.TemporaryDirectory(prefix="a2a_grpc_bench_") as app_dir:
        (Path(app_dir) / "a2a_grpc_bench_app.py").write_text(_INGRESS_APP, encoding="utf-8")
        env = dict(os.environ)
        env["VERTEBRA_H2C"] = "1"
        env["PYTHONPATH"] = os.pathsep.join([app_dir, str(repo_root), str(repo_root / "src" / "py"), *sys.path])
        command = [
            sys.executable,
            "-c",
            "from vertebra.cli import cli; cli()",
            "run",
            "--host",
            "127.0.0.1",
            "--port",
            str(port),
            "--workers",
            "1",
            "--topology",
            topology,
            "--no-banner",
            "a2a_grpc_bench_app:app",
        ]
        process = subprocess.Popen(
            command, cwd=str(repo_root), env=env, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True
        )
        try:
            deadline = time.monotonic() + 30
            while True:
                if process.poll() is not None:
                    msg = f"vertebra-server exited: {process.stderr.read() if process.stderr else ''}"
                    raise RuntimeError(msg)
                with (
                    contextlib.suppress(OSError),
                    urllib.request.urlopen(f"http://127.0.0.1:{port}/health", timeout=1) as response,
                ):
                    if response.status == 200:
                        break
                if time.monotonic() > deadline:
                    msg = "vertebra-server did not become healthy"
                    raise TimeoutError(msg)
                time.sleep(0.1)
            yield f"127.0.0.1:{port}"
        finally:
            process.terminate()
            try:
                process.wait(timeout=10)
            except subprocess.TimeoutExpired:
                process.kill()


async def _ingress_binding(topology: str) -> dict[str, float]:
    with _ingress_server(topology) as target:
        return await _measure(target)


async def _run(topology: str, bindings: tuple[str, ...]) -> dict[str, Any]:
    return {
        "grpcio": await _grpcio_binding() if "grpcio" in bindings else None,
        "ingress": await _ingress_binding(topology) if "ingress" in bindings else None,
        "topology": topology,
        "python": platform.python_version() + ("t" if sysconfig.get_config_var("Py_GIL_DISABLED") else ""),
        "build": os.environ.get("VERTEBRA_SERVER_BINARY", "auto"),
    }


def main(argv: list[str] | None = None) -> None:
    """Run both bindings and print the JSON result."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--topology", choices=("embedded", "shm"), default="embedded")
    parser.add_argument("--binding", choices=("grpcio", "ingress"), action="append", dest="bindings")
    args = parser.parse_args(argv)
    result = asyncio.run(_run(args.topology, tuple(args.bindings or ("grpcio", "ingress"))))
    sys.stdout.write(encode_json(result) + "\n")


if __name__ == "__main__":
    main()
