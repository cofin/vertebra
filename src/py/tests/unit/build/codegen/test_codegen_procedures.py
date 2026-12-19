"""Unit tests for @procedure contract versioning and createProcedureClient codegen (t17)."""

import inspect
import shutil
import subprocess
import textwrap
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Annotated

import msgspec
import pytest

from vertebra.build.codegen.procedures import (
    HeaderParameter,
    ProcedureClientGenerator,
    ProcedureRegistry,
    QueryParameter,
    procedure,
)


class RecursiveNode(msgspec.Struct, frozen=True):
    """Recursive return structure."""

    id: int
    children: "list[RecursiveNode]" = msgspec.field(default_factory=list)


class StreamChunk(msgspec.Struct, frozen=True, gc=False):
    """Streamed chunk."""

    seq: int
    text: str


def _find_tsc_bin() -> Path | None:
    repo_root = Path(__file__).resolve().parents[6]
    tsc_bin = repo_root / "src" / "ts" / "vertebra-client" / "node_modules" / ".bin" / "tsc"
    return tsc_bin if tsc_bin.exists() else None


def test_procedure_version_digest_sensitivity_and_order_invariance() -> None:
    """ProcedureRegistry.get_version() changes on any contract delta and is invariant to registration/hint ordering."""
    registry = ProcedureRegistry()
    registry.clear()

    def _register_pair(
        *,
        reverse: bool = False,
        hints_reverse: bool = False,
        default_limit: int = 10,
        min_limit: int = 1,
        location_header: bool = False,
        mcp_enabled: bool = True,
        mcp_description: str = "List items",
        grpc_enabled: bool = False,
        stream: bool = False,
    ) -> str:
        registry.clear()
        hints = (
            {"readOnlyHint": True, "idempotentHint": True}
            if not hints_reverse
            else {"idempotentHint": True, "readOnlyHint": True}
        )

        def _reg_header() -> None:
            @procedure(
                name="items.list",
                mcp=mcp_enabled,
                mcp_description=mcp_description,
                mcp_hints=hints,
                grpc=grpc_enabled,
            )
            async def list_items(
                limit: Annotated[int, HeaderParameter(name="X-Limit", ge=min_limit)] = default_limit,
            ) -> RecursiveNode:
                return RecursiveNode(id=limit)

        def _reg_stream() -> None:
            @procedure(
                name="items.list",
                mcp=mcp_enabled,
                mcp_description=mcp_description,
                mcp_hints=hints,
                grpc=grpc_enabled,
            )
            async def list_items(
                limit: Annotated[int, QueryParameter(name="limit", ge=min_limit)] = default_limit,
            ) -> AsyncIterator[RecursiveNode]:
                yield RecursiveNode(id=limit)

        def _reg_query() -> None:
            @procedure(
                name="items.list",
                mcp=mcp_enabled,
                mcp_description=mcp_description,
                mcp_hints=hints,
                grpc=grpc_enabled,
            )
            async def list_items(
                limit: Annotated[int, QueryParameter(name="limit", ge=min_limit)] = default_limit,
            ) -> RecursiveNode:
                return RecursiveNode(id=limit)

        def reg_first() -> None:
            if location_header:
                _reg_header()
            elif stream:
                _reg_stream()
            else:
                _reg_query()

        def reg_second() -> None:
            @procedure(name="health.ping")
            def ping() -> str:
                return "pong"

        if reverse:
            reg_second()
            reg_first()
        else:
            reg_first()
            reg_second()

        digest = registry.get_version()
        assert len(digest) == 16
        assert all(ch in "0123456789abcdef" for ch in digest)
        return digest

    base = _register_pair()
    assert _register_pair(reverse=True, hints_reverse=True) == base
    assert _register_pair(default_limit=20) != base
    assert _register_pair(min_limit=2) != base
    assert _register_pair(location_header=True) != base
    assert _register_pair(mcp_enabled=False) != base
    assert _register_pair(mcp_description="Updated description") != base
    assert _register_pair(grpc_enabled=True) != base
    assert _register_pair(stream=True) != base
    registry.clear()


def test_procedure_async_gen_detection_and_ts_client_execution(tmp_path: Path) -> None:
    """@procedure detects async generators and emits ProcedureRpcClient + createProcedureClient that compiles and executes."""
    registry = ProcedureRegistry()
    registry.clear()

    try:

        @procedure(name="math.add")
        def add(a: int, b: int = 1) -> int:
            return a + b

        @procedure(name="events.tail")
        async def tail(topic: str, limit: int | None = None) -> AsyncIterator[StreamChunk]:
            yield StreamChunk(seq=1, text=f"{topic}:{limit}")

        assert inspect.isasyncgenfunction(tail)
        tail_info = registry.get("events.tail")
        assert tail_info is not None
        assert tail_info.is_async is True
        assert tail_info.is_stream is True

        ts_code = ProcedureClientGenerator(registry).generate_typescript_client()
        assert "export interface ProcedureRpcClient" in ts_code
        assert "export function createProcedureClient(" in ts_code
        assert (
            '"events.tail": (params: { topic: string; limit?: number | null }) => AsyncIterable<StreamChunk>;'
            in ts_code
        )
        assert '"math.add": (params: { a: number; b?: number }) => Promise<number>;' in ts_code

        client_file = tmp_path / "procedures.client.ts"
        client_file.write_text(ts_code, encoding="utf-8")

        tsc_bin = _find_tsc_bin()
        if tsc_bin is None:
            pytest.skip("Requires local tsc in src/ts/vertebra-client/node_modules")
        consumer = tmp_path / "consumer.ts"
        consumer.write_text(
            textwrap.dedent(
                """
                import { createProcedureClient, type StreamChunk } from "./procedures.client";

                async function check(): Promise<void> {
                  const client = createProcedureClient(async (name, args) => ({ name, args }));
                  const sum: number = await client["math.add"]({ a: 2 });
                  const stream: AsyncIterable<StreamChunk> = client["events.tail"]({ topic: "news" });
                  void [sum, stream];
                }
                void check;
                """
            ),
            encoding="utf-8",
        )
        proc = subprocess.run(
            [
                str(tsc_bin),
                "--noEmit",
                "--strict",
                "--target",
                "ES2022",
                "--module",
                "ESNext",
                str(client_file),
                str(consumer),
            ],
            capture_output=True,
            text=True,
            check=False,
        )
        assert proc.returncode == 0, f"tsc failed:\n{proc.stdout}\n{proc.stderr}"

        bun_bin = shutil.which("bun")
        if bun_bin is None:
            pytest.skip("Requires bun executable")
        runtime = tmp_path / "runtime.ts"
        runtime.write_text(
            textwrap.dedent(
                """
                import { createProcedureClient } from "./procedures.client";

                const calls: Array<{ name: string; args: Record<string, unknown> }> = [];
                const client = createProcedureClient((name, args) => {
                  calls.push({ name, args });
                  if (name === "events.tail") {
                    async function* gen() {
                      yield { seq: 1, text: String(args.topic) };
                    }
                    return gen();
                  }
                  return Promise.resolve(Number(args.a) + Number(args.b ?? 1));
                });

                const result = await client["math.add"]({ a: 5, b: undefined });
                if (result !== 6) throw new Error(`Expected 6, got ${result}`);
                if ("b" in calls[0].args) throw new Error("Expected undefined b to be omitted");

                const chunks: Array<{ seq: number; text: string }> = [];
                for await (const chunk of client["events.tail"]({ topic: "builds", limit: undefined })) {
                  chunks.push(chunk);
                }
                if (chunks.length !== 1 || chunks[0].text !== "builds") {
                  throw new Error(`Unexpected chunks: ${JSON.stringify(chunks)}`);
                }
                if ("limit" in calls[1].args) throw new Error("Expected undefined limit to be omitted");
                """
            ),
            encoding="utf-8",
        )
        proc = subprocess.run([bun_bin, "run", str(runtime)], capture_output=True, text=True, check=False)
        assert proc.returncode == 0, f"bun failed:\n{proc.stdout}\n{proc.stderr}"
    finally:
        registry.clear()
