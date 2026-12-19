"""Unit tests for explicit CodegenPlugin procedure binding to app-owned MCP and gRPC registries (t22)."""

from __future__ import annotations

import asyncio
import threading
from collections.abc import AsyncIterator
from pathlib import Path

import msgspec
import pytest

from vertebra.agent.mcp.registry import ToolRegistry
from vertebra.build.codegen.plugin import CodegenConfig, CodegenPlugin
from vertebra.build.codegen.procedures import ProcedureRegistry, procedure
from vertebra.extensions.grpc.registry import GrpcServiceRegistry
from vertebra.extensions.grpc.status import GrpcMethodKind
from vertebra.framework.app import Vertebra


class EchoRequest(msgspec.Struct, frozen=True, gc=False):
    """Typed gRPC request."""

    text: str


class EchoReply(msgspec.Struct, frozen=True, gc=False):
    """Typed gRPC response."""

    echoed: str
    worker_thread: int = 0


def test_codegen_plugin_binds_only_supplied_procedures_per_app(tmp_path: Path) -> None:
    """Two apps bind only their explicitly supplied procedures into their own registries; global procedures are never auto-exposed."""
    registry = ProcedureRegistry()
    registry.clear()

    @procedure(
        name="echo_sync",
        mcp=True,
        mcp_description="Echo synchronously",
        mcp_hints={"readOnlyHint": True},
        grpc=True,
    )
    def echo_sync(req: EchoRequest) -> EchoReply:
        return EchoReply(echoed=req.text.upper(), worker_thread=threading.get_ident())

    @procedure(name="echo_stream", mcp=False, grpc=True)
    async def echo_stream(req: EchoRequest) -> AsyncIterator[EchoReply]:
        yield EchoReply(echoed=f"{req.text}:1")
        yield EchoReply(echoed=f"{req.text}:2")

    @procedure(name="global_only_secret", mcp=True, grpc=True)
    async def global_only_secret(req: EchoRequest) -> EchoReply:
        return EchoReply(echoed=req.text)

    mcp_a = ToolRegistry()
    grpc_a = GrpcServiceRegistry()
    plugin_a = CodegenPlugin(
        CodegenConfig(
            output_dir=tmp_path / "a",
            enable_procedures=False,
            protobuf_package="acme.v1",
            protobuf_service="AlphaService",
        ),
        procedures=(echo_sync, echo_stream),
        mcp_registry=mcp_a,
        grpc_registry=grpc_a,
    )
    Vertebra(plugins=[plugin_a])

    mcp_b = ToolRegistry()
    grpc_b = GrpcServiceRegistry()
    plugin_b = CodegenPlugin(
        CodegenConfig(
            output_dir=tmp_path / "b",
            enable_procedures=True,
            protobuf_package="acme.v1",
            protobuf_service="BetaService",
        ),
        procedures=(echo_sync,),
        mcp_registry=mcp_b,
        grpc_registry=None,
    )
    Vertebra(plugins=[plugin_b])

    assert [t.name for t in mcp_a.list_tools()] == ["echo_sync"]
    assert "global_only_secret" not in [t.name for t in mcp_a.list_tools()]
    assert sorted(grpc_a.methods) == [
        "/acme.v1.AlphaService/echo_stream",
        "/acme.v1.AlphaService/echo_sync",
    ]
    assert grpc_a.methods["/acme.v1.AlphaService/echo_sync"].kind is GrpcMethodKind.UNARY
    assert grpc_a.methods["/acme.v1.AlphaService/echo_stream"].kind is GrpcMethodKind.SERVER_STREAMING

    assert [t.name for t in mcp_b.list_tools()] == ["echo_sync"]
    assert grpc_b.methods == {}

    async def _invoke() -> None:
        loop_thread = threading.get_ident()
        unary_spec = grpc_a.methods["/acme.v1.AlphaService/echo_sync"]
        reply = await unary_spec.handler(EchoRequest(text="hello"))
        assert reply.echoed == "HELLO"
        assert reply.worker_thread != loop_thread

        stream_spec = grpc_a.methods["/acme.v1.AlphaService/echo_stream"]
        items = [item async for item in stream_spec.handler(EchoRequest(text="hi"))]
        assert [i.echoed for i in items] == ["hi:1", "hi:2"]

        tool = mcp_a.get_tool("echo_sync")
        assert tool is not None
        assert tool.spec.description == "Echo synchronously"
        assert tool.spec.annotations is not None
        assert tool.spec.annotations.read_only is True

    asyncio.run(_invoke())

    mcp_stub = ToolRegistry()
    grpc_stub = GrpcServiceRegistry()
    stub_plugin = CodegenPlugin(
        CodegenConfig(output_dir=tmp_path / "stubs", enable_procedures=True),
        procedures=(echo_sync,),
        mcp_registry=mcp_stub,
        grpc_registry=grpc_stub,
    )
    written = stub_plugin.emit_all([], output_dir=tmp_path / "stubs")
    assert "procedures" in written
    assert mcp_stub.list_tools() == []
    assert grpc_stub.methods == {}
    registry.clear()


def test_codegen_plugin_prevalidates_duplicates_and_signatures_atomically() -> None:
    """Duplicate procedure names and unsupported gRPC signatures fail before mutating either registry."""
    registry = ProcedureRegistry()
    registry.clear()

    @procedure(name="valid_proc", mcp=True, grpc=True)
    async def valid_proc(req: EchoRequest) -> EchoReply:
        return EchoReply(echoed=req.text)

    @procedure(name="bad_grpc_sig", mcp=True, grpc=True)
    async def bad_grpc_sig(a: str, b: int) -> str:
        return f"{a}:{b}"

    mcp_reg = ToolRegistry()
    grpc_reg = GrpcServiceRegistry()
    with pytest.raises(ValueError, match="Duplicate procedure name"):
        Vertebra(
            plugins=[
                CodegenPlugin(
                    procedures=(valid_proc, valid_proc),
                    mcp_registry=mcp_reg,
                    grpc_registry=grpc_reg,
                )
            ]
        )
    assert mcp_reg.list_tools() == []
    assert grpc_reg.methods == {}

    with pytest.raises(ValueError, match="exactly one typed msgspec.Struct"):
        Vertebra(
            plugins=[
                CodegenPlugin(
                    procedures=(valid_proc, bad_grpc_sig),
                    mcp_registry=mcp_reg,
                    grpc_registry=grpc_reg,
                )
            ]
        )
    assert mcp_reg.list_tools() == []
    assert grpc_reg.methods == {}

    def undecorated(req: EchoRequest) -> EchoReply:
        return EchoReply(echoed=req.text)

    with pytest.raises(ValueError, match="not decorated with @procedure"):
        Vertebra(
            plugins=[
                CodegenPlugin(
                    procedures=(undecorated,),
                    mcp_registry=mcp_reg,
                    grpc_registry=grpc_reg,
                )
            ]
        )
    assert mcp_reg.list_tools() == []
    assert grpc_reg.methods == {}
    registry.clear()


def test_codegen_plugin_rejects_non_async_generator_coroutine_for_grpc_streaming() -> None:
    """Coroutine functions annotated as AsyncIterator are rejected atomically for gRPC streaming."""
    registry = ProcedureRegistry()
    registry.clear()

    @procedure(name="valid_unary", mcp=True, grpc=True)
    async def valid_unary(req: EchoRequest) -> EchoReply:
        return EchoReply(echoed=req.text)

    @procedure(name="coro_stream_invalid", mcp=True, grpc=True)
    async def coro_stream_invalid(req: EchoRequest) -> AsyncIterator[EchoReply]:
        async def _inner() -> AsyncIterator[EchoReply]:
            yield EchoReply(echoed=req.text)

        return _inner()

    mcp_reg = ToolRegistry()
    grpc_reg = GrpcServiceRegistry()
    try:
        with pytest.raises(ValueError, match="must be an async generator function"):
            Vertebra(
                plugins=[
                    CodegenPlugin(
                        procedures=(valid_unary, coro_stream_invalid),
                        mcp_registry=mcp_reg,
                        grpc_registry=grpc_reg,
                    )
                ]
            )
        assert mcp_reg.list_tools() == []
        assert grpc_reg.methods == {}
    finally:
        registry.clear()
