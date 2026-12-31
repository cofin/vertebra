"""Unit tests for standalone MCPServer facade, prompt signature inference, sync_to_thread, and icons metadata."""

import asyncio
import io
import threading
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Annotated, Any, cast

import pytest

from tests._support.http import init_mcp_session, stateless_mcp_request
from vertebra.agent.core.context import AgentContext
from vertebra.agent.core.schema import IconDescriptor, Tool, ToolTaskSupport
from vertebra.agent.mcp import (
    AsgiMCPApp,
    MCPConfig,
    MCPContext,
    MCPHttpRequest,
    MCPIcon,
    MCPServer,
    PromptArgument,
    PromptController,
    mcp_prompt,
    mcp_tool,
    prompt,
)
from vertebra.agent.mcp import server as mcp_server_mod
from vertebra.agent.mcp.registry import ToolRegistry
from vertebra.agent.mcp.registry.core import register_route_handler_into
from vertebra.agent.plugin import AgentPlugin, AgentPluginConfig
from vertebra.framework import Vertebra
from vertebra.utils.serializers import decode_json, encode_json_bytes


async def test_mcp_server_decorators_return_original_callables_and_dispatch() -> None:
    """@mcp.tool, @mcp.resource, @mcp.prompt, and @mcp.completion preserve callables for direct unit calls."""
    mcp = MCPServer("inventory-mcp", version="1.3.0", instructions="Manage inventory.")

    def raw_add(a: int, b: int) -> int:
        """Add two integers."""
        return a + b

    decorated_add = mcp.tool(raw_add)
    assert decorated_add is raw_add
    assert decorated_add(3, 4) == 7

    @mcp.tool(name="multiply", title="Multiply Pair")
    def raw_multiply(x: int, y: int) -> int:
        """Multiply two integers."""
        return x * y

    assert raw_multiply(5, 6) == 30

    def raw_catalog() -> str:
        """Static catalog summary."""
        return "widgets=42"

    assert mcp.resource("catalog://summary")(raw_catalog) is raw_catalog
    assert raw_catalog() == "widgets=42"

    def raw_item(item_id: str) -> str:
        """Dynamic item resource."""
        return f"item:{item_id}"

    assert mcp.resource("catalog://items/{item_id}")(raw_item) is raw_item
    assert raw_item("sku-9") == "item:sku-9"

    def raw_prompt(topic: str, tone: str = "concise") -> str:
        """Draft a summary prompt."""
        return f"Summarize {topic} in a {tone} tone."

    assert mcp.prompt(raw_prompt) is raw_prompt
    assert raw_prompt("mcp") == "Summarize mcp in a concise tone."

    def raw_complete(arg_name: str, value: str) -> list[str]:
        return [choice for choice in ("concise", "detailed", "executive") if choice.startswith(value)]

    assert mcp.completion("raw_prompt")(raw_complete) is raw_complete

    call_headers, call_body = stateless_mcp_request(
        "tools/call", params={"name": "raw_add", "arguments": {"a": 10, "b": 5}}
    )
    call_resp = await mcp.core.handle(MCPHttpRequest(method="POST", path="/mcp", headers=call_headers, body=call_body))
    assert call_resp.status == 200
    assert decode_json(call_resp.body)["result"]["content"][0]["text"] == "15"

    res_headers, res_body = stateless_mcp_request("resources/read", params={"uri": "catalog://items/sku-7"})
    res_resp = await mcp.core.handle(MCPHttpRequest(method="POST", path="/mcp", headers=res_headers, body=res_body))
    assert res_resp.status == 200
    assert decode_json(res_resp.body)["result"]["contents"][0]["text"] == "item:sku-7"

    prompt_headers, prompt_body = stateless_mcp_request(
        "prompts/get",
        params={"name": "raw_prompt", "arguments": {"topic": "routers"}},
    )
    prompt_resp = await mcp.core.handle(
        MCPHttpRequest(method="POST", path="/mcp", headers=prompt_headers, body=prompt_body)
    )
    assert prompt_resp.status == 200
    prompt_payload = decode_json(prompt_resp.body)["result"]
    assert prompt_payload["messages"] == [
        {"role": "user", "content": {"type": "text", "text": "Summarize routers in a concise tone."}}
    ]

    comp_headers, comp_body = stateless_mcp_request(
        "completion/complete",
        params={"ref": {"type": "ref/prompt", "name": "raw_prompt"}, "argument": {"name": "tone", "value": "de"}},
    )
    comp_resp = await mcp.core.handle(MCPHttpRequest(method="POST", path="/mcp", headers=comp_headers, body=comp_body))
    assert comp_resp.status == 200
    assert decode_json(comp_resp.body)["result"]["completion"]["values"] == ["detailed"]


async def test_prompt_signature_inference_excludes_contexts_and_coerces_strings() -> None:
    """@prompt, @mcp_prompt, and @mcp.prompt infer PromptArguments without injected contexts and coerce strings."""
    mcp = MCPServer("prompt-demo")

    @mcp.prompt(title="Code Reviewer")
    async def review_code(
        language: Annotated[str, "Programming language"],
        ctx: MCPContext,
        strict: bool = False,
        agent_ctx: AgentContext | None = None,
    ) -> str:
        """Review code with optional strictness."""
        return f"Review {language} strict={strict} authed={ctx.identity.is_authenticated} agent={agent_ctx is None}"

    @prompt
    def bare_prompt(subject: str, context: AgentContext) -> str:
        """Bare decorator prompt."""
        return f"Topic: {subject}"

    @mcp_prompt(name="aliased_prompt", title="Aliased")
    def aliased_prompt(query: str, limit: int = 5, ctx: MCPContext | None = None) -> str:
        """Aliased prompt."""
        return f"Search {query} ({limit})"

    class _StringPromptController(PromptController):
        prefix = "ops"
        instructions = "Be direct."

        @prompt(name="brief")
        def brief(self, service: str, ctx: MCPContext) -> str:
            return f"Status for {service}"

    mcp.registry.register_controller(_StringPromptController())

    bare_meta = cast("Any", bare_prompt)._mcp_prompt
    assert bare_meta["name"] == "bare_prompt"
    assert bare_meta["arguments"] == (PromptArgument(name="subject", description="", required=True),)

    aliased_meta = cast("Any", aliased_prompt)._mcp_prompt
    assert aliased_meta["title"] == "Aliased"
    assert aliased_meta["arguments"] == (
        PromptArgument(name="query", description="", required=True),
        PromptArgument(name="limit", description="", required=False),
    )

    review_entry = mcp.registry.get_prompt("review_code")
    assert review_entry is not None
    assert review_entry.arguments == (
        PromptArgument(name="language", description="Programming language", required=True),
        PromptArgument(name="strict", description="", required=False),
    )

    ops_entry = mcp.registry.get_prompt("ops_brief")
    assert ops_entry is not None
    assert ops_entry.arguments == (PromptArgument(name="service", description="", required=True),)

    get_headers, get_body = stateless_mcp_request(
        "prompts/get",
        params={"name": "review_code", "arguments": {"language": "python", "strict": True}},
    )
    get_resp = await mcp.core.handle(MCPHttpRequest(method="POST", path="/mcp", headers=get_headers, body=get_body))
    assert get_resp.status == 200
    assert (
        decode_json(get_resp.body)["result"]["messages"][0]["content"]["text"]
        == "Review python strict=True authed=False agent=True"
    )

    ops_headers, ops_body = stateless_mcp_request(
        "prompts/get",
        params={"name": "ops_brief", "arguments": {"service": "edge"}},
    )
    ops_resp = await mcp.core.handle(MCPHttpRequest(method="POST", path="/mcp", headers=ops_headers, body=ops_body))
    assert ops_resp.status == 200
    ops_text = decode_json(ops_resp.body)["result"]["messages"][0]["content"]["text"]
    assert "Be direct." in ops_text
    assert "Status for edge" in ops_text


@pytest.mark.parametrize("protocol", ["2026-07-28", "2025-11-25"])
async def test_tool_icons_and_prompt_metadata_serialize_in_list_responses(protocol: str) -> None:
    """ToolSpec.icons and PromptEntry title/icons/meta serialize cleanly in tools/list and prompts/list."""
    mcp = MCPServer("icons-demo")
    tool_icon = IconDescriptor(src="https://cdn.example.test/calc.svg", mimeType="image/svg+xml", sizes=("32x32",))
    prompt_icon = MCPIcon(src="https://cdn.example.test/prompt.png", mimeType="image/png", sizes=("64x64",))

    @mcp.tool(name="calc", title="Calculator", icons=[tool_icon])
    def calc(x: int) -> int:
        return x

    @mcp_tool(name="route_calc", icons=[{"src": "https://cdn.example.test/route.png", "sizes": ("16x16",)}])
    def route_calc(x: int) -> int:
        return x

    mcp.registry.register_tool(Tool(route_calc))

    @mcp.prompt(
        name="daily_summary",
        title="Daily Summary",
        icons=[prompt_icon],
        meta={"category": "ops"},
    )
    def daily_summary(day: str) -> str:
        return f"Summary for {day}"

    assert isinstance(prompt_icon, IconDescriptor)
    calc_spec = mcp.registry.get_spec("calc")
    assert calc_spec is not None
    assert calc_spec.icons == (tool_icon,)

    if protocol == "2026-07-28":
        tl_hdrs, tl_body = stateless_mcp_request("tools/list")
        pl_hdrs, pl_body = stateless_mcp_request("prompts/list")
    else:
        sid = await init_mcp_session(mcp.core)
        tl_hdrs = {"MCP-Protocol-Version": "2025-11-25", "Mcp-Session-Id": sid}
        tl_body = encode_json_bytes({"jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {}})
        pl_hdrs = dict(tl_hdrs)
        pl_body = encode_json_bytes({"jsonrpc": "2.0", "id": 2, "method": "prompts/list", "params": {}})

    tools_resp = await mcp.core.handle(MCPHttpRequest(method="POST", path="/mcp", headers=tl_hdrs, body=tl_body))
    assert tools_resp.status == 200
    tools_by_name = {item["name"]: item for item in decode_json(tools_resp.body)["result"]["tools"]}
    assert tools_by_name["calc"]["icons"] == [
        {"src": "https://cdn.example.test/calc.svg", "mimeType": "image/svg+xml", "sizes": ["32x32"]}
    ]
    assert tools_by_name["route_calc"]["icons"] == [{"src": "https://cdn.example.test/route.png", "sizes": ["16x16"]}]

    prompts_resp = await mcp.core.handle(MCPHttpRequest(method="POST", path="/mcp", headers=pl_hdrs, body=pl_body))
    assert prompts_resp.status == 200
    prompts_by_name = {item["name"]: item for item in decode_json(prompts_resp.body)["result"]["prompts"]}
    assert prompts_by_name["daily_summary"]["title"] == "Daily Summary"
    assert prompts_by_name["daily_summary"]["icons"] == [
        {"src": "https://cdn.example.test/prompt.png", "mimeType": "image/png", "sizes": ["64x64"]}
    ]
    assert prompts_by_name["daily_summary"]["_meta"] == {"category": "ops"}


@pytest.mark.parametrize("sync_to_thread", [True, False])
async def test_mcp_server_sync_to_thread_offloads_sync_handlers(sync_to_thread: bool) -> None:
    """MCPServer(sync_to_thread=True) offloads sync tool/resource/prompt handlers to worker threads."""
    mcp = MCPServer("thread-demo", sync_to_thread=sync_to_thread)
    loop_tid = threading.get_ident()

    @mcp.tool
    def sync_tool() -> int:
        return threading.get_ident()

    @mcp.tool(sync_to_thread=False)
    def inline_tool() -> int:
        return threading.get_ident()

    @mcp.tool
    async def async_tool() -> int:
        return threading.get_ident()

    @mcp.resource("thread://current")
    def sync_resource() -> str:
        return str(threading.get_ident())

    @mcp.prompt
    def sync_prompt() -> str:
        return str(threading.get_ident())

    tool_hdrs, tool_body = stateless_mcp_request("tools/call", params={"name": "sync_tool", "arguments": {}})
    tool_resp = await mcp.core.handle(MCPHttpRequest(method="POST", path="/mcp", headers=tool_hdrs, body=tool_body))
    tool_tid = int(decode_json(tool_resp.body)["result"]["content"][0]["text"])
    assert (tool_tid != loop_tid) is sync_to_thread

    inline_hdrs, inline_body = stateless_mcp_request("tools/call", params={"name": "inline_tool", "arguments": {}})
    inline_resp = await mcp.core.handle(
        MCPHttpRequest(method="POST", path="/mcp", headers=inline_hdrs, body=inline_body)
    )
    assert int(decode_json(inline_resp.body)["result"]["content"][0]["text"]) == loop_tid

    async_hdrs, async_body = stateless_mcp_request("tools/call", params={"name": "async_tool", "arguments": {}})
    async_resp = await mcp.core.handle(MCPHttpRequest(method="POST", path="/mcp", headers=async_hdrs, body=async_body))
    assert int(decode_json(async_resp.body)["result"]["content"][0]["text"]) == loop_tid

    res_hdrs, res_body = stateless_mcp_request("resources/read", params={"uri": "thread://current"})
    res_resp = await mcp.core.handle(MCPHttpRequest(method="POST", path="/mcp", headers=res_hdrs, body=res_body))
    res_tid = int(decode_json(res_resp.body)["result"]["contents"][0]["text"])
    assert (res_tid != loop_tid) is sync_to_thread

    pr_hdrs, pr_body = stateless_mcp_request("prompts/get", params={"name": "sync_prompt", "arguments": {}})
    pr_resp = await mcp.core.handle(MCPHttpRequest(method="POST", path="/mcp", headers=pr_hdrs, body=pr_body))
    pr_tid = int(decode_json(pr_resp.body)["result"]["messages"][0]["content"]["text"])
    assert (pr_tid != loop_tid) is sync_to_thread


async def test_mcp_server_lifespan_stdio_asgi_and_native_app() -> None:
    """MCPServer supports async lifespan context, stdio run_async, standalone ASGI app, and AgentPlugin mount."""
    lifecycle_events: list[str] = []

    @asynccontextmanager
    async def server_lifespan(server: MCPServer) -> AsyncIterator[dict[str, str]]:
        lifecycle_events.append(f"start:{server.name}")
        try:
            yield {"dsn": "postgres://internal"}
        finally:
            lifecycle_events.append(f"stop:{server.name}")

    mcp = MCPServer("facade-srv", version="3.0.0", lifespan=server_lifespan, config=MCPConfig(path="/custom-mcp"))
    assert mcp.name == "facade-srv"
    assert mcp.version == "3.0.0"
    assert mcp.config.path == "/custom-mcp"

    @mcp.tool
    async def current_dsn(ctx: MCPContext) -> str:
        return str(ctx.lifespan["dsn"])

    async def _stdin_lines() -> AsyncIterator[bytes]:
        yield encode_json_bytes({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {}}) + b"\n"
        yield (
            encode_json_bytes(
                {"jsonrpc": "2.0", "id": 2, "method": "tools/call", "params": {"name": "current_dsn", "arguments": {}}}
            )
            + b"\n"
        )

    outputs: list[dict[str, Any]] = []

    async def _stdout_writer(data: bytes) -> None:
        outputs.append(decode_json(data))

    exit_code = await mcp.run_async("stdio", stdin=_stdin_lines(), stdout=_stdout_writer)
    assert exit_code == 0
    assert lifecycle_events == ["start:facade-srv", "stop:facade-srv"]
    assert mcp.lifespan_state is None
    by_id = {frame["id"]: frame for frame in outputs}
    assert by_id[1]["result"]["serverInfo"] == {"name": "facade-srv", "version": "3.0.0"}
    assert by_id[2]["result"]["content"][0]["text"] == "postgres://internal"

    asgi_app = mcp.as_asgi()
    assert isinstance(asgi_app, AsgiMCPApp)
    assert asgi_app.handler is mcp.http_handler
    lifespan_msgs: list[dict[str, Any]] = []
    lifespan_inbox = iter([{"type": "lifespan.startup"}, {"type": "lifespan.shutdown"}])

    async def _lifespan_receive() -> dict[str, Any]:
        return next(lifespan_inbox)

    async def _lifespan_send(msg: dict[str, Any]) -> None:
        lifespan_msgs.append(msg)

    await asgi_app({"type": "lifespan"}, _lifespan_receive, _lifespan_send)
    assert [m["type"] for m in lifespan_msgs] == ["lifespan.startup.complete", "lifespan.shutdown.complete"]
    assert lifecycle_events == ["start:facade-srv", "stop:facade-srv", "start:facade-srv", "stop:facade-srv"]

    wk_sent: list[dict[str, Any]] = []

    async def _empty_recv() -> dict[str, Any]:
        return {"type": "http.request", "body": b"", "more_body": False}

    async def _wk_send(msg: dict[str, Any]) -> None:
        wk_sent.append(msg)

    await asgi_app(
        {"type": "http", "method": "GET", "path": "/.well-known/mcp.json", "headers": []}, _empty_recv, _wk_send
    )
    assert wk_sent[0]["status"] == 200
    assert decode_json(wk_sent[-1]["body"])["tools"] == ["current_dsn"]

    native_app = mcp.as_app()
    assert isinstance(native_app, Vertebra)
    assert any(r.path == "/custom-mcp" for r in native_app.routes)

    plugin = AgentPlugin(AgentPluginConfig(mcp=mcp))
    assert plugin.mcp_server is mcp

    with pytest.raises(ValueError, match="Unsupported MCP transport"):
        await mcp.run_async(cast("Any", "grpc"))


@pytest.mark.parametrize("task_support", ["forbidden", "optional", "required", None])
def test_mcp_server_tool_forwards_task_support(task_support: ToolTaskSupport | None) -> None:
    """MCPServer.tool forwards task_support onto the registered ToolSpec."""
    mcp = MCPServer("task-srv")

    @mcp.tool(task_support=task_support)
    def run_job(job_id: str) -> str:
        """Execute a job."""
        return job_id

    spec = mcp.registry.get_spec("run_job")
    assert spec is not None
    assert spec.task_support == task_support


def test_mcp_server_bare_tool_defaults_task_support_to_none() -> None:
    """Bare @mcp.tool registration preserves task_support=None."""
    mcp = MCPServer("task-bare-srv")

    @mcp.tool
    def ping() -> str:
        """Health check."""
        return "ok"

    spec = mcp.registry.get_spec("ping")
    assert spec is not None
    assert spec.task_support is None


@pytest.mark.parametrize(
    ("opt", "decorator_task_support", "expected_name", "expected_task_support"),
    [
        ({"mcp_tool": True, "mcp_task_support": "required"}, None, "route_job", "required"),
        ({"mcp_tool": {"name": "job", "task_support": "optional"}}, None, "job", "optional"),
        ({}, "forbidden", "route_job", "forbidden"),
        (
            {"mcp_tool": {"name": "job", "task_support": "optional"}, "mcp_task_support": "required"},
            "forbidden",
            "job",
            "required",
        ),
        (
            {"mcp_tool": {"name": "job", "task_support": "optional"}, "mcp_task_support": None},
            "forbidden",
            "job",
            "optional",
        ),
        ({"mcp_tool": True, "mcp_task_support": None}, "forbidden", "route_job", "forbidden"),
    ],
)
def test_register_route_handler_into_task_support_precedence(
    opt: dict[str, Any],
    decorator_task_support: ToolTaskSupport | None,
    expected_name: str,
    expected_task_support: ToolTaskSupport | None,
) -> None:
    """Route discovery resolves task_support across mcp_task_support, mcp_tool dict, and @mcp_tool."""
    registry = ToolRegistry()

    def route_job(job_id: str) -> str:
        """Run a routed job."""
        return job_id

    handler = (
        mcp_tool(task_support=decorator_task_support)(route_job) if decorator_task_support is not None else route_job
    )
    register_route_handler_into(registry, handler, opt=opt)

    spec = registry.get_spec(expected_name)
    assert spec is not None
    assert spec.task_support == expected_task_support


@pytest.mark.parametrize("bad_value", ["invalid", ""])
def test_task_support_rejects_invalid_values(bad_value: str) -> None:
    """Invalid task_support values fail loudly during MCPServer.tool and route discovery registration."""
    mcp = MCPServer("task-bad-srv")

    with pytest.raises(ValueError, match="Invalid ToolSpec.task_support"):

        @mcp.tool(task_support=cast("Any", bad_value))
        def bad_tool() -> str:
            return "nope"

    def route_bad() -> str:
        return "nope"

    with pytest.raises(ValueError, match="Invalid ToolSpec.task_support"):
        register_route_handler_into(ToolRegistry(), route_bad, opt={"mcp_tool": True, "mcp_task_support": bad_value})

    with pytest.raises(ValueError, match="Invalid ToolSpec.task_support"):
        register_route_handler_into(
            ToolRegistry(), route_bad, opt={"mcp_tool": {"name": "bad_dict", "task_support": bad_value}}
        )


async def test_mcp_server_run_async_http_enforces_loopback_hosts_without_mutating_shared_config(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Concurrent HTTP run_async calls enforce per-bind allowed_hosts without mutating MCPServer or MCPCore config."""
    mcp = MCPServer("loopback-guard-srv")

    @mcp.tool
    def ping() -> str:
        """Return pong."""
        return "pong"

    captured_apps: dict[str, Any] = {}
    observed_config_hosts: list[tuple[str, tuple[str, ...], tuple[str, ...]]] = []
    both_started = threading.Barrier(2)

    class _FakeHttpd:
        def __init__(self, bind_host: str, wsgi_app: Any) -> None:
            self._bind_host = bind_host
            self._wsgi_app = wsgi_app

        def __enter__(self) -> "_FakeHttpd":
            return self

        def __exit__(self, *_exc: object) -> None:
            return None

        def serve_forever(self) -> None:
            captured_apps[self._bind_host] = self._wsgi_app
            observed_config_hosts.append((self._bind_host, mcp.config.allowed_hosts, mcp.core.config.allowed_hosts))
            both_started.wait(timeout=5.0)

    def _fake_make_server(bind_host: str, _port: int, wsgi_app: Any) -> _FakeHttpd:
        return _FakeHttpd(bind_host, wsgi_app)

    monkeypatch.setattr(mcp_server_mod, "make_server", _fake_make_server)

    results = await asyncio.gather(
        mcp.run_async("http", host="127.0.0.1", port=0),
        mcp.run_async("http", host="0.0.0.0", port=0),
    )
    assert list(results) == [0, 0]
    assert mcp.config.allowed_hosts == ()
    assert mcp.core.config.allowed_hosts == ()
    assert observed_config_hosts
    assert all(srv_hosts == () and core_hosts == () for _, srv_hosts, core_hosts in observed_config_hosts)

    req_headers, req_body = stateless_mcp_request("tools/list")

    def _invoke(wsgi_app: Any, http_host: str | None) -> tuple[str, bytes]:
        captured_status: list[str] = []

        def _start_response(status: str, _headers: list[tuple[str, str]]) -> None:
            captured_status.append(status)

        environ: dict[str, Any] = {
            "REQUEST_METHOD": "POST",
            "PATH_INFO": "/mcp",
            "CONTENT_TYPE": "application/json",
            "CONTENT_LENGTH": str(len(req_body)),
            "wsgi.input": io.BytesIO(req_body),
        }
        for key, value in req_headers.items():
            environ[f"HTTP_{key.upper().replace('-', '_')}"] = value
        if http_host is not None:
            environ["HTTP_HOST"] = http_host
        chunks = list(wsgi_app(environ, _start_response))
        return captured_status[0], b"".join(chunks)

    loopback_app = captured_apps["127.0.0.1"]
    wildcard_bind_app = captured_apps["0.0.0.0"]

    evil_status, evil_body = _invoke(loopback_app, "evil.example.com")
    assert evil_status.startswith("403")
    assert evil_body == b"Host not allowed"

    missing_status, missing_body = _invoke(loopback_app, None)
    assert missing_status.startswith("403")
    assert missing_body == b"Host not allowed"

    local_status, local_body = _invoke(loopback_app, "127.0.0.1:8000")
    assert local_status.startswith("200")
    assert decode_json(local_body)["result"]["tools"][0]["name"] == "ping"

    external_status, external_body = _invoke(wildcard_bind_app, "example.com")
    assert external_status.startswith("200")
    assert decode_json(external_body)["result"]["tools"][0]["name"] == "ping"
