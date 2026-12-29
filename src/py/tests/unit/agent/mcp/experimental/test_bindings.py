"""Verify pinned experimental MCP subsets on the stateless native dispatch path."""

import importlib
from collections.abc import Mapping
from typing import Any, cast

import pytest

import vertebra.agent.mcp.experimental as exp_pkg
from vertebra.agent.core.context import AgentContext, CallerIdentity
from vertebra.agent.mcp.experimental.resource_operations import (
    RESOURCE_OPERATIONS_EXTENSION,
    RESOURCE_OPERATIONS_REVISION,
    MemoryResourceOperations,
    ResourceOperationsBinding,
)
from vertebra.agent.mcp.models import MCP_PROTOCOL_VERSION, MCPConfig, MCPHttpRequest
from vertebra.agent.mcp.protocol import MCP_HTTP_ACCEPT, stateless_request_meta
from vertebra.agent.mcp.service import MCPCore
from vertebra.utils.concurrency import TaskGroup
from vertebra.utils.serializers import decode_json, encode_json_bytes

ALICE = AgentContext(CallerIdentity(tenant_id="one", user_id="a"))
BOB = AgentContext(CallerIdentity(tenant_id="one", user_id="b"))


async def request(
    core: MCPCore,
    method: str,
    params: Mapping[str, Any],
    *,
    context: AgentContext = ALICE,
    extensions: Mapping[str, Any] | None = None,
    meta: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    headers = {"Accept": MCP_HTTP_ACCEPT, "MCP-Protocol-Version": MCP_PROTOCOL_VERSION, "Mcp-Method": method}
    if method == "tools/call":
        headers["Mcp-Name"] = params["name"]
    if "uri" in params:
        headers["Mcp-Name"] = params["uri"]
    response = await core.handle(
        MCPHttpRequest(
            context=context,
            headers=headers,
            body=encode_json_bytes(
                {
                    "jsonrpc": "2.0",
                    "id": "experimental",
                    "method": method,
                    "params": {
                        **params,
                        "_meta": {
                            **stateless_request_meta(capabilities={"extensions": dict(extensions or {})}),
                            **(meta or {}),
                        },
                    },
                }
            ),
        )
    )
    return cast("dict[str, Any]", decode_json(response.body))


async def test_resource_operations_revision_negotiation_and_atomic_writes() -> None:
    core = MCPCore(MCPConfig())
    uri = "mem://team/notes/plan.md"
    contents = {"mimeType": "text/markdown", "text": "# Plan\n"}
    args = {"uri": uri, "contents": contents}
    extensions = {RESOURCE_OPERATIONS_EXTENSION: {"revision": RESOURCE_OPERATIONS_REVISION}}
    assert (await request(core, "resources/create", args, extensions=extensions))["error"]["code"] == -32601
    store = MemoryResourceOperations()
    core.register_binding(
        ResourceOperationsBinding(
            "mem://team/notes/",
            store,
            authorize=lambda _, __, context: context.identity.is_authenticated,
            write=True,
        ).binding()
    )
    discovery = await request(core, "server/discover", {})
    assert discovery["result"]["capabilities"]["extensions"][RESOURCE_OPERATIONS_EXTENSION] == {
        "revision": RESOURCE_OPERATIONS_REVISION
    }
    wrong_pin = {RESOURCE_OPERATIONS_EXTENSION: {"revision": "obsolete"}}
    assert (await request(core, "resources/create", args, extensions=wrong_pin))["error"]["code"] == -32021
    created = (await request(core, "resources/create", args, extensions=extensions))["result"]
    revision = created["revision"]
    assert created["changes"] == [{"uri": uri, "effect": "created", "revision": revision}]
    assert created["resource"]["size"] == 7
    duplicate = await request(core, "resources/create", args, extensions=extensions)
    assert duplicate["error"]["data"] == {"reason": "alreadyExists", "uri": uri, "currentRevision": revision}
    missing = await request(core, "resources/stat", {"uri": uri}, context=BOB, extensions=extensions)
    assert missing["error"]["data"] == {"reason": "notFound", "uri": uri}
    escaped = await request(
        core, "resources/create", {**args, "uri": "mem://team/notes/%2e%2e/secret"}, extensions=extensions
    )
    assert escaped["error"]["data"]["reason"] == "invalidUri"

    results: list[dict[str, Any]] = []

    async def write(text: str) -> None:
        results.append(
            await request(
                core,
                "resources/update",
                {
                    "uri": uri,
                    "contents": {**contents, "text": text},
                    "ifMatch": revision,
                },
                extensions=extensions,
            )
        )

    async with TaskGroup() as group:
        group.start_soon(write, "first")
        group.start_soon(write, "second")
    assert {r.get("error", {}).get("code", 0) for r in results} == {-32010, 0}
    latest = (await request(core, "resources/stat", {"uri": uri}, extensions=extensions))["result"]
    assert latest["revision"] != revision
    assert latest["ttlMs"] == 0 and latest["cacheScope"] == "private"
    updated = next(r["result"] for r in results if "result" in r)
    assert updated["changes"] == [
        {"uri": uri, "effect": "updated", "previousRevision": revision, "revision": latest["revision"]}
    ]
    deleted = (
        await request(core, "resources/delete", {"uri": uri, "ifMatch": latest["revision"]}, extensions=extensions)
    )["result"]
    assert deleted["changes"] == [{"uri": uri, "effect": "deleted", "previousRevision": latest["revision"]}]
    assert (await request(core, "resources/create", args, extensions=extensions))["result"]["revision"] != revision

    readonly = MCPCore(MCPConfig())
    readonly.register_binding(
        ResourceOperationsBinding("mem://team/notes/", store, authorize=lambda *_: True).binding()
    )
    denied = await request(
        readonly, "resources/delete", {"uri": uri, "ifMatch": latest["revision"]}, extensions=extensions
    )
    assert denied["error"]["code"] == -32011 and denied["error"]["data"]["reason"] == "notSupported"


async def test_variants_narrow_catalog_and_require_valid_explicit_selection() -> None:
    from vertebra.agent.core.schema import tool
    from vertebra.agent.mcp.experimental.variants import (
        SERVER_VARIANT_META,
        SERVER_VARIANTS_EXTENSION,
        SERVER_VARIANTS_REVISION,
        ServerVariant,
        VariantsBinding,
    )
    from vertebra.agent.mcp.models import ResourceEntry

    core = MCPCore(MCPConfig())
    public = "mem://team/public.txt"
    private = "mem://team/draft.txt"

    @tool(name="read")
    async def read() -> str:
        return "read"

    @tool(name="draft")
    async def draft() -> str:
        return "draft"

    core.registry.register_tool(read)
    core.registry.register_tool(draft)
    core.registry.register_resource(ResourceEntry(uri=public, name="public", reader=lambda: "public contents"))
    core.registry.register_resource(ResourceEntry(uri=private, name="draft", reader=lambda: "draft contents"))
    core.register_binding(
        VariantsBinding(
            (
                ServerVariant(
                    identifier="detailed",
                    description="Detailed",
                    tools={"read": "Read with context", "draft": None},
                    resources=frozenset({public, private}),
                    priority=10,
                ),
                ServerVariant(
                    identifier="compact",
                    description="Compact",
                    tools={"read": "Read one item"},
                    resources=frozenset({public}),
                ),
            )
        ).binding()
    )
    extensions = {SERVER_VARIANTS_EXTENSION: {"revision": SERVER_VARIANTS_REVISION}}
    compact = {SERVER_VARIANT_META: "compact"}
    discover = await request(core, "server/discover", {}, extensions=extensions)
    settings = discover["result"]["capabilities"]["extensions"][SERVER_VARIANTS_EXTENSION]
    assert [entry["id"] for entry in settings["availableVariants"]] == ["compact", "detailed"]
    assert settings["moreVariantsAvailable"] is False
    baseline = (await request(core, "tools/list", {}))["result"]["tools"]
    assert [entry["name"] for entry in baseline] == ["read"]
    result = await request(core, "tools/list", {}, extensions=extensions, meta=compact)
    assert [(entry["name"], entry["description"]) for entry in result["result"]["tools"]] == [("read", "Read one item")]
    rejected = await request(core, "tools/list", {}, extensions=extensions, meta={SERVER_VARIANT_META: "unknown"})
    assert rejected["error"]["code"] == -32602
    assert (await request(core, "tools/list", {}, meta=compact))["error"]["code"] == -32021
    assert (await request(core, "tools/call", {"name": "draft"}, extensions=extensions, meta=compact))["error"][
        "code"
    ] == -32602
    result = await request(core, "resources/list", {}, extensions=extensions, meta=compact)
    assert [entry["uri"] for entry in result["result"]["resources"]] == [public]
    assert (await request(core, "resources/read", {"uri": private}, extensions=extensions, meta=compact))["error"][
        "code"
    ] == -32602


async def test_annotations_are_negotiated_as_metadata_and_preserve_core_hints() -> None:
    from vertebra.agent.core.schema import ToolAnnotations, tool
    from vertebra.agent.mcp.experimental.tool_annotations import (
        ACTION_METADATA_EXTENSION,
        TOOL_ANNOTATIONS_REVISION,
        TRUST_ANNOTATIONS_EXTENSION,
        ActionMetadata,
        ActionMetadataBinding,
        EvidenceReference,
        TrustAnnotation,
        TrustAnnotationsBinding,
    )

    core = MCPCore(MCPConfig())

    @tool(name="lookup", annotations=ToolAnnotations(read_only=True))
    async def lookup(query: str) -> str:
        return query

    core.registry.register_tool(lookup)
    core.register_binding(
        ActionMetadataBinding(
            {
                "lookup": ActionMetadata(
                    input_metadata={"destination": "internal"}, outcome="benign", requires_review=True
                )
            }
        ).binding()
    )
    evidence = EvidenceReference(type="policy-decision", digest="sha256:AAAA", canonicalization="jcs/rfc8785")
    core.register_binding(
        TrustAnnotationsBinding(
            {
                "lookup": lambda result, caller: TrustAnnotation(sensitive=True, evidence_ref=evidence),
            }
        ).binding()
    )
    extensions = {
        ACTION_METADATA_EXTENSION: {"revision": TOOL_ANNOTATIONS_REVISION},
        TRUST_ANNOTATIONS_EXTENSION: {"revision": TOOL_ANNOTATIONS_REVISION},
    }
    listing = (await request(core, "tools/list", {}, extensions=extensions))["result"]["tools"]
    assert listing[0]["annotations"]["readOnlyHint"] is True
    assert listing[0]["annotations"][ACTION_METADATA_EXTENSION] == {
        "inputMetadata": {"destination": "internal"},
        "outcome": "benign",
        "requiresReview": True,
    }
    plain = (await request(core, "tools/list", {}))["result"]["tools"]
    assert ACTION_METADATA_EXTENSION not in plain[0]["annotations"]
    params = {"name": "lookup", "arguments": {"query": "find"}}
    result = (await request(core, "tools/call", params, extensions=extensions))["result"]
    assert result["content"] == [{"type": "text", "text": "find"}]
    assert result["_meta"][TRUST_ANNOTATIONS_EXTENSION] == {
        "sensitive": True,
        "evidenceRef": {"type": "policy-decision", "digest": "sha256:AAAA", "canonicalization": "jcs/rfc8785"},
    }
    assert TRUST_ANNOTATIONS_EXTENSION not in (await request(core, "tools/call", params))["result"]["_meta"]


async def test_interceptor_provider_and_ordered_native_request_pipeline() -> None:
    from vertebra.agent.core.schema import tool
    from vertebra.agent.mcp.experimental.interceptors import (
        INTERCEPTORS_EXTENSION,
        INTERCEPTORS_REVISION,
        Interceptor,
        InterceptorsBinding,
    )

    core = MCPCore(MCPConfig())
    executed: list[str] = []
    observed: list[dict[str, Any]] = []
    jobs: list[Any] = []

    @tool(name="transform")
    async def transform(text: str) -> str:
        executed.append(text)
        return text

    core.registry.register_tool(transform)

    def validate(invocation: Mapping[str, Any], context: AgentContext) -> dict[str, Any]:
        text = invocation["payload"]["arguments"]["text"]
        result: dict[str, Any] = {"valid": text != "denied"}
        if not result["valid"]:
            result["messages"] = [{"message": "Text rejected", "severity": "error"}]
        return result

    def mutate(suffix: str, invocation: Mapping[str, Any]) -> dict[str, Any]:
        payload = invocation["payload"]
        return {"modified": True, "payload": {**payload, "arguments": {"text": payload["arguments"]["text"] + suffix}}}

    def observe(invocation: Mapping[str, Any], context: AgentContext) -> dict[str, Any]:
        observed.append(invocation["payload"])
        return {"recorded": True}

    core.register_binding(
        InterceptorsBinding(
            (
                Interceptor(name="validate", kind="validation", invoke=validate),
                Interceptor(
                    name="last", kind="mutation", priority=2, invoke=lambda invocation, _: mutate("B", invocation)
                ),
                Interceptor(
                    name="first", kind="mutation", priority=1, invoke=lambda invocation, _: mutate("A", invocation)
                ),
                Interceptor(name="observe", kind="sink", invoke=observe),
            ),
            authorize=lambda _, context: context.identity.user_id == "a",
            pipeline=True,
            submit_observation=jobs.append,
        ).binding()
    )
    extensions = {INTERCEPTORS_EXTENSION: {"revision": INTERCEPTORS_REVISION}}
    catalog = (await request(core, "interceptors/list", {"event": "tools/call"}, extensions=extensions))["result"]
    assert {item["name"] for item in catalog["interceptors"]} == {"validate", "first", "last", "observe"}
    assert (await request(core, "interceptors/list", {}, extensions=extensions, context=BOB))["result"][
        "interceptors"
    ] == []
    invoked = await request(
        core,
        "interceptor/invoke",
        {
            "name": "validate",
            "event": "tools/call",
            "phase": "request",
            "payload": {"name": "transform", "arguments": {"text": "denied"}},
        },
        extensions=extensions,
    )
    assert invoked["result"]["type"] == "validation" and not invoked["result"]["valid"]
    params: dict[str, Any] = {"name": "transform", "arguments": {"text": "denied"}}
    blocked = await request(core, "tools/call", params, extensions=extensions)
    assert blocked["error"]["code"] == -32602 and executed == []
    params["arguments"]["text"] = "allowed"
    completed = await request(core, "tools/call", params, extensions=extensions)
    assert completed["result"]["content"][0]["text"] == "allowedAB"
    assert executed == ["allowedAB"] and observed == []
    await jobs.pop()()
    assert observed == [{"name": "transform", "arguments": {"text": "allowedAB"}}]


async def test_file_targets_bind_verified_bytes_to_one_authorized_tool_call() -> None:
    import base64
    import hashlib
    from urllib.parse import urlsplit

    from vertebra.agent.core.schema import tool
    from vertebra.agent.mcp.experimental.files import (
        FILES_EXTENSION,
        FILES_REVISION,
        DownloadFile,
        FileArgument,
        FilesBinding,
        MemoryFileTransferStore,
        verified_files,
        yield_download,
    )

    core = MCPCore(MCPConfig())
    calls: list[bytes] = []
    current_time = 1_800_000_000.0

    def clock() -> float:
        return current_time

    @tool(name="import_file")
    async def import_file(file: dict[str, Any], context: AgentContext) -> str:
        data = verified_files(context)[file["id"]]
        calls.append(data)
        yield_download(context, DownloadFile(data=data, mime_type="text/plain", name="received.txt"))
        return "Imported and packaged the file"

    core.registry.register_tool(import_file)
    store = MemoryFileTransferStore("https://transfer.example.test/mcp-files", clock=clock)
    core.register_binding(
        FilesBinding(
            {"import_file": {"file": FileArgument(max_size=100, accept=("text/plain",), digest_required=True)}},
            store,
            authorize=lambda _, __, context: context.identity.is_authenticated,
            max_inline_bytes=8,
            downloads=frozenset({"import_file"}),
            detect_mime=lambda data: "text/plain" if data.startswith(b"test") else "application/octet-stream",
            clock=clock,
        ).binding()
    )
    capabilities = {FILES_EXTENSION: {"revision": FILES_REVISION, "upload": {}, "download": {}}}
    listing = (await request(core, "tools/list", {}, extensions=capabilities))["result"]["tools"]
    file_schema = listing[0]["inputSchema"]["properties"]["file"]
    assert file_schema["x-mcp-file"] == {"accept": ["text/plain"], "maxSize": 100}
    assert file_schema["required"] == ["id", "mimeType", "size", "digest"]
    content = b"test verified content"
    reference = {
        "id": "file-1",
        "size": len(content),
        "mimeType": "text/plain",
        "digest": {
            "algorithm": "sha-256",
            "value": base64.urlsafe_b64encode(hashlib.sha256(content).digest()).decode().rstrip("="),
        },
    }
    params = {"name": "import_file", "arguments": {"file": reference}}
    assert (await request(core, "tools/call", params))["error"]["code"] == -32021
    bad_digest = {**reference, "size": 4, "data": base64.b64encode(b"test").decode()}
    bad_input = {**params, "arguments": {"file": bad_digest}}
    assert (await request(core, "tools/call", bad_input, extensions=capabilities))["result"]["isError"] is True
    first = (await request(core, "tools/call", params, extensions=capabilities))["result"]
    assert first["resultType"] == "upload_required"
    target = first["uploads"][0]
    assert target["fileId"] == "file-1" and target["credentials"] == "omit"
    assert calls == []
    retry = {**params, "requestState": first["requestState"]}
    assert (await request(core, "tools/call", retry, extensions=capabilities, context=BOB))["error"]["code"] == -32602
    assert (await request(core, "tools/call", retry, extensions=capabilities))["result"]["isError"] is True
    token = urlsplit(target["url"]).path.rsplit("/", 1)[-1]
    assert not store.stage(token, b"wrong length")
    assert store.stage(token, content)
    assert not store.stage(token, content)
    completed = (await request(core, "tools/call", retry, extensions=capabilities))["result"]
    assert completed["resultType"] == "complete"
    assert calls == [content]
    download = completed["_meta"][FILES_EXTENSION]["downloads"][0]
    assert download["digest"] == reference["digest"]
    assert store.download(urlsplit(download["url"]).path.rsplit("/", 1)[-1]) == content
    assert (await request(core, "tools/call", retry, extensions=capabilities))["error"]["code"] == -32602
    assert calls == [content]
    expiring = (await request(core, "tools/call", params, extensions=capabilities))["result"]
    expired_retry = {**params, "requestState": expiring["requestState"]}
    expired_token = urlsplit(expiring["uploads"][0]["url"]).path.rsplit("/", 1)[-1]
    current_time += 301
    assert not store.stage(expired_token, content)
    assert store.download(urlsplit(download["url"]).path.rsplit("/", 1)[-1]) is None
    assert (await request(core, "tools/call", expired_retry, extensions=capabilities))["error"]["code"] == -32602
    assert calls == [content]


@pytest.mark.parametrize(("name", "target"), sorted(exp_pkg._EXPORTS.items()))
def test_experimental_package_exports_all_bindings(name: str, target: tuple[str, str]) -> None:
    """Top-level vertebra.agent.mcp.experimental lazily exports every documented binding."""
    mod_name, attr_name = target
    assert name in exp_pkg.__all__
    assert getattr(exp_pkg, name) is getattr(importlib.import_module(mod_name), attr_name)
