"""Pinned MCP Skills beta projections and resource integrity."""

import asyncio
import base64
import hashlib
from pathlib import Path
from typing import Any, cast

import pytest

from tests.unit.agent._sse import python_stream
from vertebra.agent.core.context import AgentContext, CallerIdentity
from vertebra.agent.core.jsonrpc import INVALID_PARAMS, JSONRPCException
from vertebra.agent.mcp.models import MCP_PROTOCOL_VERSION, SKILLS_EXTENSION, MCPConfig, MCPHttpRequest
from vertebra.agent.mcp.protocol import MCP_HTTP_ACCEPT, stateless_request_meta
from vertebra.agent.mcp.service import MCPCore
from vertebra.agent.mcp.skills import (
    FilesystemSkillSource,
    MCPSkillsConfig,
    Skill,
    SkillAccessError,
    SkillCatalog,
    parse_skill_frontmatter,
)
from vertebra.agent.mcp.skills_binding import SkillsBinding
from vertebra.utils.serializers import decode_json, encode_json_bytes


def _manifest_entry(uri: str, content: bytes) -> dict[str, Any]:
    return {"uri": uri, "digest": f"sha256:{hashlib.sha256(content).hexdigest()}", "size": len(content)}


async def test_pinned_pdf_fixture_lists_identical_entry_and_reads_raw_resources(tmp_path: Path) -> None:
    package = tmp_path / "pdf-processing"
    (package / "templates").mkdir(parents=True)
    markdown = (
        b"---\nname: pdf-processing\ndescription: Extract, fill, and assemble PDF documents\n---\n\n"
        b"# PDF processing\n\nChoose the matching template from `templates/`.\n"
    )
    invoice = b"# Invoice\n\nCustomer:\nAmount:\n"
    purchase_order = b"# Purchase order\n\nSupplier:\nItems:\n"
    (package / "SKILL.md").write_bytes(markdown)
    (package / "templates" / "invoice.md").write_bytes(invoice)
    (package / "templates" / "purchase-order.md").write_bytes(purchase_order)
    binding = SkillsBinding(SkillCatalog(sources=(FilesystemSkillSource((tmp_path,)),)))
    context = AgentContext()
    root = "skill://pdf-processing/SKILL.md"
    entry = {
        "uri": root,
        "frontmatter": {"name": "pdf-processing", "description": "Extract, fill, and assemble PDF documents"},
        "resources": [
            {
                "uri": root,
                "digest": "sha256:99b737495721155ece826d57521e2d66141ebdc1344a400487481ea2642ab19e",
                "size": 151,
            },
            {
                "uri": "skill://pdf-processing/templates/invoice.md",
                "digest": "sha256:61f4ea6d2c75fde1b4977219e7e3107d491c3c26aefb6686e84d6281c088d9ee",
                "size": 29,
            },
            {
                "uri": "skill://pdf-processing/templates/purchase-order.md",
                "digest": "sha256:f2ff774b1737ff3dec81c47946f9976f18a1a9f69dda0a81f22eabd95173c158",
                "size": 35,
            },
        ],
    }
    envelope = {"resultType": "complete", "ttlMs": 0, "cacheScope": "private"}
    assert await binding.list_skills({}, context) == {**envelope, "skills": [entry]}
    descriptor = binding.binding()
    assert descriptor.revision == "ba23984ab9859c88663d1ce1d93fa81942cae5a2"
    assert tuple(descriptor.methods) == ("skills/list", "skills/get", "resources/directory/read")
    assert await binding.get_skill({"uri": root}, context) == {**envelope, "skill": entry}
    response = await binding.read_resource({"uri": root}, context)
    assert response == {**envelope, "contents": [{"uri": root, "mimeType": "text/markdown", "text": markdown.decode()}]}
    with pytest.raises(JSONRPCException) as missing:
        await binding.get_skill({"name": "pdf-processing"}, context)
    assert missing.value.error.code == INVALID_PARAMS


async def test_nested_skills_keep_uri_identity_raw_binary_and_verbatim_yaml(tmp_path: Path) -> None:
    team = tmp_path / "acme"
    outer = team / "diagnose"
    inner = outer / "nested" / "diagnose"
    inner.mkdir(parents=True)
    (outer / "empty").mkdir()
    markdown = (
        "---\r\nname: diagnose\r\ndescription: Inspect café\r\nmetadata:\r\n"
        "  'io.modelcontextprotocol/unknown': [true, false, null]\r\n  details: |-\r\n"
        "    keep me\r\n    ---\r\n  on: 2026-07-28\r\n---\r\n\r\nbody  \r\n"
    ).encode()
    (outer / "SKILL.md").write_bytes(markdown)
    nested = b"---\nname: diagnose\ndescription: Nested entry\n---\n\nContent\n"
    (inner / "SKILL.md").write_bytes(nested)
    binary = b"\xff\x00"
    (inner / "asset #é.bin").write_bytes(binary)
    binding = SkillsBinding(SkillCatalog(sources=(FilesystemSkillSource((tmp_path,)),)))
    context = AgentContext()
    directory = "skill://acme/diagnose"
    root = f"{directory}/SKILL.md"
    nested_root = f"{directory}/nested/diagnose/SKILL.md"
    blob = f"{directory}/nested/diagnose/asset%20%23%C3%A9.bin"
    catalog = await binding.list_skills({}, context)
    parent, child = catalog["skills"]
    assert (parent["uri"], child["uri"]) == (root, nested_root)
    assert parent["frontmatter"]["metadata"] == {
        "io.modelcontextprotocol/unknown": [True, False, None],
        "details": "keep me\n---",
        "on": "2026-07-28",
    }
    assert parent["resources"] == [
        _manifest_entry(root, markdown),
        _manifest_entry(nested_root, nested),
        _manifest_entry(blob, binary),
    ]
    assert child["resources"] == parent["resources"][1:]
    read_markdown = await binding.read_resource({"uri": root}, context)
    assert read_markdown["contents"][0]["text"].encode() == markdown
    read_blob = await binding.read_resource({"uri": blob}, context)
    assert read_blob["contents"][0]["blob"] == base64.b64encode(binary).decode()
    listing = await binding.read_directory({"uri": directory}, context)
    assert listing["resources"] == [
        {
            "uri": root,
            "name": "diagnose",
            "description": "Inspect café",
            "mimeType": "text/markdown",
            "size": len(markdown),
        },
        {"uri": f"{directory}/empty", "name": "empty", "mimeType": "inode/directory"},
        {"uri": f"{directory}/nested", "name": "nested", "mimeType": "inode/directory"},
    ]
    assert (await binding.read_directory({"uri": f"{directory}/empty"}, context))["resources"] == []


async def test_scope_and_path_checks_cover_listing_manifest_and_file_reads(tmp_path: Path) -> None:
    directory = tmp_path / "inspect"
    directory.mkdir()
    target = directory / "SKILL.md"
    content = b"---\nname: inspect\ndescription: Review notes\n---\n\nOriginal\n"
    target.write_bytes(content)
    notes = directory / "notes.md"
    notes.write_text("local", encoding="utf-8")
    outside = tmp_path / "outside.md"
    outside.write_text("private", encoding="utf-8")
    (directory / "outside.md").symlink_to(outside)
    (tmp_path / "symlink").symlink_to(directory, target_is_directory=True)
    source = FilesystemSkillSource((tmp_path,))

    async def authorize(context: AgentContext, uri: str) -> bool:
        return context.identity.user_id == "alice" or not uri.endswith("/notes.md")

    binding = SkillsBinding(SkillCatalog(sources=(source,)), authorize=authorize)
    granted = AgentContext(identity=CallerIdentity(user_id="alice"))
    denied = AgentContext(identity=CallerIdentity(user_id="bob"))
    root = "skill://inspect/SKILL.md"
    assert [entry["uri"] for entry in (await binding.list_skills({}, granted))["skills"]] == [root]
    assert (await binding.list_skills({}, denied))["skills"] == []
    assert await binding.resource_entries(denied) == []
    assert await binding.can_read_resource(root, granted)
    assert not await binding.can_read_resource(root, denied)
    assert await binding.can_read_slug_resource(root, granted)
    assert not await binding.can_read_slug_resource(root, denied)
    for operation, params, caller in (
        (binding.get_skill, {"uri": root}, denied),
        (binding.read_resource, {"uri": root}, denied),
        (binding.read_directory, {"uri": "skill://inspect"}, denied),
        (binding.read_resource, {"uri": "skill://inspect/outside.md"}, granted),
        (binding.read_resource, {"uri": "skill://inspect/%2e%2e/outside.md"}, granted),
        (binding.read_resource, {"uri": "skill://inspect/%2fnotes.md"}, granted),
        (binding.read_directory, {"uri": root}, granted),
    ):
        with pytest.raises(JSONRPCException) as error:
            await operation(params, caller)
        assert error.value.error.code == INVALID_PARAMS

    target.write_bytes(content.replace(b"Original", b"Modified"))
    with pytest.raises(JSONRPCException, match="integrity"):
        await binding.read_resource({"uri": root}, granted)
    target.unlink()
    outside.write_bytes(content)
    target.symlink_to(outside)
    with pytest.raises(JSONRPCException):
        await binding.read_resource({"uri": root}, granted)


async def test_paginated_registered_skills_and_explicit_dynamic_resources() -> None:
    bulk = Skill.build(
        "bulk", "Carry examples", body="instructions", files={f"file-{i:02}.md": "item" for i in range(52)}
    )
    dynamic = Skill.build("dynamic", "Creates content per request", body="instructions", dynamic_resources=True)
    registered = [Skill.build(f"skill-{i:02}", "Registered", body="instructions") for i in range(51)]
    context = AgentContext()
    binding = SkillsBinding(
        SkillCatalog(
            (
                bulk,
                dynamic,
                *registered,
            )
        )
    )
    first = await binding.list_skills({}, context)
    second = await binding.list_skills({"cursor": first["nextCursor"]}, context)
    assert len(first["skills"]) == 50
    assert len(first["skills"][0]["resources"]) == 53
    assert first["skills"][1]["resources"] == "dynamic"
    assert len(second["skills"]) == 3
    assert "nextCursor" not in second
    directory = "skill://bulk"
    page = await binding.read_directory({"uri": directory}, context)
    tail = await binding.read_directory({"uri": directory, "cursor": page["nextCursor"]}, context)
    assert len(page["resources"]) == 50
    assert len(tail["resources"]) == 3
    disabled = SkillsBinding(SkillCatalog((bulk,), directory_read=False))
    assert disabled.capability_settings == {}
    with pytest.raises(JSONRPCException):
        await disabled.read_directory({"uri": directory}, context)
    assert (await disabled.get_skill({"uri": f"{directory}/SKILL.md"}, context))["skill"]["resources"]


async def test_registered_nested_files_contribute_to_enclosing_manifest() -> None:
    parent = Skill.build("outer", "Enclosing skill", body="instructions")
    child = Skill.build(
        "inner",
        "Nested skill",
        body="instructions",
        resource_path="outer/examples/inner",
        files={"data.txt": "payload"},
        meta={"io.modelcontextprotocol.skills/display": "fixture", "internalDebug": "not a wire field"},
    )
    binding = SkillsBinding(SkillCatalog((parent, child)))
    context = AgentContext()
    first, second = (await binding.list_skills({}, context))["skills"]
    assert first["resources"][1:] == second["resources"]
    assert second["_meta"] == {"io.modelcontextprotocol.skills/display": "fixture"}
    assert (await binding.read_resource({"uri": "skill://outer/examples/inner/data.txt"}, context))["contents"][0][
        "text"
    ] == "payload"


async def test_invalid_yaml_and_incomplete_filesystem_packages_are_omitted(tmp_path: Path) -> None:
    invalid = tmp_path / "invalid"
    invalid.mkdir()
    (invalid / "SKILL.md").write_text(
        "---\nname: invalid\ndescription: Cycle\nmetadata: &loop {key: *loop}\n---\n", encoding="utf-8"
    )
    incomplete = tmp_path / "incomplete"
    incomplete.mkdir()
    (incomplete / "SKILL.md").write_text("---\nname: incomplete\ndescription: Limit\n---\n", encoding="utf-8")
    (incomplete / "more.txt").write_text("Beyond file budget", encoding="utf-8")
    catalog = SkillCatalog(sources=(FilesystemSkillSource((tmp_path,), max_files_per_skill=1),))
    assert catalog.get_skill("incomplete") is not None
    assert (await SkillsBinding(catalog).list_skills({}, AgentContext()))["skills"] == []


async def test_native_dispatch_gates_pinned_skills_and_preserves_slug_shape() -> None:
    def authorize(context: AgentContext, _uri: str) -> bool:
        return context.identity.user_id == "alice"

    catalog = SkillCatalog(
        (Skill.build("inspect", "Review notes", body="Internal instructions", files={"review.txt": "notes"}),),
        config=MCPSkillsConfig(paths=(), authorize=authorize),
    )
    core = MCPCore(skill_catalog=catalog)
    caller = AgentContext(identity=CallerIdentity(user_id="alice"))
    denied = AgentContext(identity=CallerIdentity(user_id="bob"))
    uri = "skill://inspect/SKILL.md"

    async def post(
        service: MCPCore, method: str, params: dict[str, Any], identity: AgentContext = caller
    ) -> dict[str, Any]:
        headers = {"Mcp-Protocol-Version": MCP_PROTOCOL_VERSION, "Mcp-Method": method, "Accept": MCP_HTTP_ACCEPT}
        if method == "resources/read":
            headers["Mcp-Name"] = uri
        response = await service.handle(
            MCPHttpRequest(
                method="POST",
                path="/mcp",
                context=identity,
                headers=headers,
                body=encode_json_bytes(
                    {
                        "jsonrpc": "2.0",
                        "id": 1,
                        "method": method,
                        "params": {
                            **params,
                            "_meta": stateless_request_meta(client_info={"name": "fixture", "version": "1"}),
                        },
                    }
                ),
            )
        )
        return cast("dict[str, Any]", decode_json(response.body))

    discover = await post(core, "server/discover", {})
    caps = discover["result"]["capabilities"]
    assert caps["extensions"][SKILLS_EXTENSION] == {"directoryRead": True}
    listed = (await post(core, "skills/list", {}))["result"]
    assert listed["resultType"] == "complete"
    assert listed["skills"][0]["uri"] == uri
    markdown = (await post(core, "resources/read", {"uri": uri}))["result"]["contents"][0]["text"]
    assert markdown.startswith("---\n") and markdown.endswith("Internal instructions")
    assert (await post(core, "resources/list", {}, denied))["result"]["resources"] == []
    assert (await post(core, "resources/read", {"uri": uri}, denied))["error"]["code"] == INVALID_PARAMS
    disabled = MCPCore(config=MCPConfig(resources_enabled=False), skill_catalog=catalog)
    assert SKILLS_EXTENSION not in (await post(disabled, "server/discover", {}))["result"]["capabilities"].get(
        "extensions", {}
    )
    assert (await post(disabled, "skills/list", {}))["error"]["code"] == -32601

    async def session_post(
        identity: AgentContext, method: str, params: dict[str, Any], service: MCPCore = core
    ) -> dict[str, Any]:
        response = await service.handle(
            MCPHttpRequest(
                method="POST",
                path="/mcp",
                headers={"Mcp-Protocol-Version": "2025-11-25"},
                context=identity,
                body=encode_json_bytes({"jsonrpc": "2.0", "id": 2, "method": method, "params": params}),
            )
        )
        return cast("dict[str, Any]", decode_json(response.body))

    slug_skill = (await session_post(caller, "skills/get", {"name": "inspect"}))["result"]["skill"]
    assert slug_skill["name"] == "inspect" and slug_skill["body"] == "Internal instructions"
    assert (await session_post(denied, "skills/get", {"name": "inspect"}))["error"]["code"] == INVALID_PARAMS
    assert (await session_post(denied, "skills/get", {"name": "inspect"}, disabled))["error"]["code"] == INVALID_PARAMS
    assert (await session_post(caller, "resources/directory/read", {"uri": "skill://inspect"}))["result"]["files"] == [
        "review.txt"
    ]


async def test_native_skill_notifications_recheck_visibility_at_delivery() -> None:
    allowed_users = {"alice"}

    def authorize(context: AgentContext, _uri: str) -> bool:
        return context.identity.user_id in allowed_users

    catalog = SkillCatalog(
        (Skill.build("inspect", "Review notes", body="Skill", resource_path="team/inspect"),),
        config=MCPSkillsConfig(paths=(), authorize=authorize),
    )
    core = MCPCore(skill_catalog=catalog)
    uri = "skill://team/inspect/SKILL.md"
    opened = []
    try:
        for name, available in (("alice", [uri]), ("bob", [])):
            response = await core.handle(
                MCPHttpRequest(
                    method="POST",
                    path="/mcp",
                    context=AgentContext(identity=CallerIdentity(user_id=name)),
                    headers={
                        "Mcp-Protocol-Version": MCP_PROTOCOL_VERSION,
                        "Mcp-Method": "subscriptions/listen",
                        "Accept": MCP_HTTP_ACCEPT,
                    },
                    body=encode_json_bytes(
                        {
                            "jsonrpc": "2.0",
                            "id": 1,
                            "method": "subscriptions/listen",
                            "params": {
                                "notifications": {"resourceSubscriptions": [uri]},
                                "_meta": stateless_request_meta(client_info={"name": "fixture", "version": "1"}),
                            },
                        }
                    ),
                )
            )
            assert response.stream is not None
            stream = python_stream(response.stream)
            opened.append(stream)
            async with asyncio.timeout(1):
                acknowledgment = await anext(stream)
            data = decode_json(next(line[6:] for line in acknowledgment.splitlines() if line.startswith(b"data: ")))
            assert data["params"]["notifications"].get("resourceSubscriptions", []) == available

        assert await core.notify_resource_updated(uri) == 1
        async with asyncio.timeout(1):
            update = await anext(opened[0])
        assert uri.encode() in update
        allowed_users.clear()
        assert await core.notify_resource_updated(uri) == 0
    finally:
        for stream in opened:
            assert hasattr(stream, "aclose")
            await stream.aclose()


def _write_skill(base: Path, name: str, description: str) -> None:
    package = base / name
    package.mkdir(parents=True, exist_ok=True)
    (package / "SKILL.md").write_text(f"---\nname: {name}\ndescription: {description}\n---\n\nBody\n", encoding="utf-8")
    (package / "notes.md").write_text(f"notes for {name}", encoding="utf-8")


class _RecordingSource:
    """Skill source whose SKILL.md bytes travel with each descriptor and whose loads are counted."""

    def __init__(self) -> None:
        self.loads = 0
        self.notes = "first notes"

    def load_skills(self) -> list[Skill]:
        self.loads += 1
        document = "---\nname: alpha\ndescription: First\n---\n\nBody\n"
        return [Skill.build("alpha", "First", body="Body", files={"SKILL.md": document, "notes.md": self.notes})]


async def test_skill_index_parses_frontmatter_once_per_catalog_change(monkeypatch: pytest.MonkeyPatch) -> None:
    """Warm skills/list and skill:// reads reuse the index; a catalog change rebuilds it."""
    import vertebra.agent.mcp.skills_binding as binding_mod

    parsed: list[str] = []
    original = parse_skill_frontmatter

    def counting(text: str) -> Any:
        parsed.append(text)
        return original(text)

    monkeypatch.setattr(binding_mod, "parse_skill_frontmatter", counting)
    source = _RecordingSource()
    catalog = SkillCatalog(sources=(source,))
    binding = SkillsBinding(catalog)
    context = AgentContext()
    first = await binding.list_skills({}, context)
    second = await binding.list_skills({}, context)
    await binding.read_resource({"uri": "skill://alpha/notes.md"}, context)
    assert first == second
    assert (source.loads, len(parsed)) == (1, 1)
    catalog.register_skill(Skill.build("beta", "Registered", body="instructions"))
    names = [entry["frontmatter"]["name"] for entry in (await binding.list_skills({}, context))["skills"]]
    assert names == ["alpha", "beta"]
    assert len(parsed) == 2
    catalog.unregister_skill("beta")
    names = [entry["frontmatter"]["name"] for entry in (await binding.list_skills({}, context))["skills"]]
    assert names == ["alpha"]
    source.notes = "changed notes"
    assert catalog.refresh() is True
    resources = (await binding.list_skills({}, context))["skills"][0]["resources"]
    assert _manifest_entry("skill://alpha/notes.md", b"changed notes") in resources


async def test_skill_index_copies_entries_returned_to_callers() -> None:
    """Mutating a returned manifest entry does not change the cached index."""
    binding = SkillsBinding(SkillCatalog((Skill.build("alpha", "First", body="instructions"),)))
    context = AgentContext()
    listed = (await binding.list_skills({}, context))["skills"][0]
    listed["uri"] = "changed"
    fetched = (await binding.get_skill({"uri": "skill://alpha/SKILL.md"}, context))["skill"]
    assert fetched["uri"] == "skill://alpha/SKILL.md"


def test_skill_catalog_generation_and_listener_shapes(tmp_path: Path) -> None:
    """Generation counts real changes, and listeners with or without a parameter both run."""
    _write_skill(tmp_path, "alpha", "First")
    catalog = SkillCatalog(sources=(FilesystemSkillSource((tmp_path,)),))
    calls: list[object] = []

    def bare() -> None:
        calls.append("bare")

    def with_kind(kind: str) -> None:
        calls.append(kind)

    catalog.add_listener(bare)
    catalog.add_listener(with_kind)
    assert catalog.generation == 0
    catalog.register_skill(Skill.build("beta", "Registered", body="instructions"))
    assert catalog.generation == 1
    catalog.unregister_skill("beta")
    assert catalog.generation == 2
    assert catalog.refresh() is False
    assert catalog.generation == 2
    _write_skill(tmp_path, "gamma", "Third")
    assert catalog.refresh() is True
    assert catalog.generation == 3
    assert calls == ["bare", "skills"] * 3


async def test_skills_binding_read_resource_uses_rooted_file_after_noop_refresh_and_rejects_symlink_root(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """SkillsBinding.read_resource routes static filesystem reads via _read_rooted_file and rejects symlinked roots."""
    skills_root = tmp_path / "skills"
    skill_dir = skills_root / "alpha"
    skill_dir.mkdir(parents=True)
    (skill_dir / "SKILL.md").write_text("---\nname: alpha\ndescription: First\n---\n\nBody\n", encoding="utf-8")
    (skill_dir / "notes.md").write_text("alpha notes", encoding="utf-8")

    source = FilesystemSkillSource((skills_root,))
    catalog = SkillCatalog(sources=(source,))
    binding = SkillsBinding(catalog)
    context = AgentContext()
    calls: list[str] = []
    orig_read_rooted = source._read_rooted_file

    def _spy_read_rooted(real_path: str, size_bytes: int) -> bytes:
        calls.append(real_path)
        return orig_read_rooted(real_path, size_bytes)

    monkeypatch.setattr(source, "_read_rooted_file", _spy_read_rooted)
    first = await binding.read_resource({"uri": "skill://alpha/notes.md"}, context)
    assert first["contents"][0]["text"] == "alpha notes"
    assert len(calls) == 1

    assert catalog.refresh() is False
    second = await binding.read_resource({"uri": "skill://alpha/notes.md"}, context)
    assert second["contents"][0]["text"] == "alpha notes"
    assert len(calls) == 2

    moved_root = tmp_path / "moved_skills"
    skills_root.rename(moved_root)
    skills_root.symlink_to(moved_root, target_is_directory=True)

    with pytest.raises(JSONRPCException, match="Skill resource is unavailable") as exc_info:
        await binding.read_resource({"uri": "skill://alpha/notes.md"}, context)
    assert exc_info.value.error.code == INVALID_PARAMS
    assert isinstance(exc_info.value.__cause__, SkillAccessError)
