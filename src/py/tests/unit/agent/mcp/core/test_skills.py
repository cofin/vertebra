"""Unit tests for MCPCore skills catalog, integrity verification, and skills/read_file."""

import pytest

from tests.unit.agent.mcp._doubles import (
    _rpc_payload,
)
from vertebra.agent.core.context import (
    AgentContext,
)
from vertebra.agent.core.jsonrpc import (
    INVALID_PARAMS,
)
from vertebra.agent.mcp import (
    MCPConfig,
    MCPCore,
    MCPHttpRequest,
    Skill,
    SkillCatalog,
    SkillIntegrityError,
)
from vertebra.agent.mcp.client import MCPStreamableHttpClient


@pytest.mark.anyio
async def test_mcp_skills_catalog_and_integrity_error() -> None:
    """Verify progressive skill disclosure, directory reading, and SHA-256 integrity verification."""
    skill = Skill.build(
        name="oracle-expert",
        description="Oracle DB skills",
        body="# Oracle Expert Skill\nInstructions here.",
        files={
            "SKILL.md": "# Oracle Expert Skill\nInstructions here.",
            "references/cheatsheet.txt": "SQL*Plus commands",
        },
        frontmatter={"name": "oracle-expert", "tags": ["oracle", "db"]},
    )
    catalog = SkillCatalog(skills=[skill])
    service = MCPCore(skill_catalog=catalog)

    ctx = AgentContext()
    skills_list = (await _rpc_payload(service, "skills/list", context=ctx))["result"]
    assert len(skills_list["skills"]) == 1
    assert skills_list["skills"][0]["name"] == "oracle-expert"

    skill_get = (await _rpc_payload(service, "skills/get", {"name": "oracle-expert"}, context=ctx))["result"]
    assert skill_get["skill"]["name"] == "oracle-expert"
    assert "references/cheatsheet.txt" in skill_get["skill"]["files"]

    dir_read = (await _rpc_payload(service, "resources/directory/read", {"uri": "skill://oracle-expert"}, context=ctx))[
        "result"
    ]
    assert "SKILL.md" in dir_read["files"]

    file_read = (
        await _rpc_payload(
            service, "resources/read", {"uri": "skill://oracle-expert/references/cheatsheet.txt"}, context=ctx
        )
    )["result"]
    assert file_read["contents"][0]["text"] == "SQL*Plus commands"

    tampered_file = skill.files["references/cheatsheet.txt"]
    bad_file = type(tampered_file)(
        path=tampered_file.path,
        digest="sha256:0000000000000000000000000000000000000000000000000000000000000000",
        size_bytes=tampered_file.size_bytes,
        mime_type=tampered_file.mime_type,
        content_bytes=b"tampered content",
    )
    tampered_skill = Skill(
        name=skill.name,
        description=skill.description,
        body=skill.body,
        files={"references/cheatsheet.txt": bad_file},
    )
    bad_catalog = SkillCatalog(skills=[tampered_skill])
    with pytest.raises(SkillIntegrityError):
        await bad_catalog.read_file("skill://oracle-expert/references/cheatsheet.txt")


@pytest.mark.anyio
async def test_mcp_skills_read_file_and_client_methods() -> None:
    """MCPCore exposes SEP-2640 skills/read_file and MCPStreamableHttpClient supports read_skill_file and set_logging_level."""
    skill = Skill.build(
        "deploy",
        "Deployment playbook",
        body="# Deploy\nRun checks.",
        files={"SKILL.md": "# Deploy\nRun checks.", "notes/check.txt": "all good"},
    )
    catalog = SkillCatalog([skill])
    core = MCPCore(config=MCPConfig(skills_enabled=True, logging=True), skill_catalog=catalog)

    async def in_memory_transport(_url: str, headers: dict[str, str], body: bytes) -> tuple[int, dict[str, str], bytes]:
        resp = await core.handle(MCPHttpRequest(method="POST", path="/mcp", headers=headers, body=body))
        return resp.status, resp.headers, resp.body

    ctx = AgentContext()
    res_by_name = (
        await _rpc_payload(core, "skills/read_file", {"name": "deploy", "path": "notes/check.txt"}, context=ctx)
    )["result"]
    assert res_by_name["contents"][0]["text"] == "all good"
    res_by_uri = (await _rpc_payload(core, "skills/read_file", {"uri": "skill://deploy/SKILL.md"}, context=ctx))[
        "result"
    ]
    assert "Run checks." in res_by_uri["contents"][0]["text"]

    trav_res = await _rpc_payload(core, "skills/read_file", {"name": "deploy", "path": "../secret.txt"}, context=ctx)
    assert trav_res["error"]["code"] == INVALID_PARAMS

    client = MCPStreamableHttpClient("https://mcp.example.com/mcp", mode="session", transport=in_memory_transport)
    read_res = await client.read_skill_file("deploy", "notes/check.txt")
    assert read_res["contents"][0]["text"] == "all good"
    log_res = await client.set_logging_level("warning")
    assert isinstance(log_res, dict)
    with pytest.raises(ValueError, match="Invalid MCP log level"):
        await client.set_logging_level("verbose")

    await core.aclose()
