"""Verify continuation validation, isolation, and atomic one-time redemption."""

from concurrent.futures import ThreadPoolExecutor
from typing import Any

import pytest

from vertebra.agent.core.context import AgentContext, CallerIdentity
from vertebra.agent.core.jsonrpc import JSONRPCException
from vertebra.agent.mcp.mrtr import MCPInputRequest, MCPInputRequired, MCPStepContinuation, MRTRManager

_METHOD = "tools/call"
_PARAMS = {"name": "stock", "arguments": {"item": "A", "quantity": 2}}
_CAPABILITIES: dict[str, Any] = {"elicitation": {"form": {}}, "roots": {}, "sampling": {}}
_ACCOUNT = MCPInputRequest(
    method="elicitation/create",
    params={
        "message": "Choose a region",
        "requestedSchema": {
            "type": "object",
            "properties": {"region": {"type": "string", "enum": ["EU", "US"]}},
            "required": ["region"],
        },
    },
)
_ROOTS = MCPInputRequest(method="roots/list")


def _caller(principal: str, tenant: str = "main") -> AgentContext:
    return AgentContext(CallerIdentity(user_id=principal, tenant_id=tenant, auth_scheme="connection"))


def test_mrtr_collects_missing_answers_and_preserves_valid_responses() -> None:
    """A retry with partial answers gets a distinct challenge for the rest."""
    manager = MRTRManager()
    caller = _caller("alice")
    required = MCPInputRequired(input_requests={"account": _ACCOUNT, "roots": _ROOTS}, state={"phase": 1})
    issued = manager.issue(_METHOD, _PARAMS, caller, _CAPABILITIES, required)
    assert issued["resultType"] == "input_required"
    assert issued["inputRequests"]["account"]["method"] == "elicitation/create"
    retry = {
        **_PARAMS,
        "requestState": issued["requestState"],
        "inputResponses": {"account": {"action": "accept", "content": {"region": "EU"}}},
    }

    missing = manager.consume(_METHOD, retry, caller, _CAPABILITIES)
    assert isinstance(missing, MCPInputRequired)
    next_round = manager.issue(_METHOD, retry, caller, _CAPABILITIES, missing)
    assert list(next_round["inputRequests"]) == ["roots"]
    assert next_round["requestState"] != issued["requestState"]
    complete = manager.consume(
        _METHOD,
        {
            **_PARAMS,
            "requestState": next_round["requestState"],
            "inputResponses": {"roots": {"roots": [{"uri": "file:///workspace"}]}, "ignored": {}},
        },
        caller,
        _CAPABILITIES,
    )
    assert isinstance(complete, MCPStepContinuation)
    assert complete.state == {"phase": 1}
    assert complete.input_responses["account"]["content"]["region"] == "EU"
    assert complete.input_responses["roots"]["roots"] == [{"uri": "file:///workspace"}]
    assert "ignored" not in complete.input_responses


def test_mrtr_rejects_tampering_other_callers_and_invalid_answers() -> None:
    """Bind a continuation to caller, original input, and the requested schema."""
    manager = MRTRManager()
    caller = _caller("research:alice", "org")
    other = _caller("alice", "org:research")
    issued = manager.issue(
        _METHOD, _PARAMS, caller, _CAPABILITIES, MCPInputRequired(input_requests={"account": _ACCOUNT})
    )
    token = issued["requestState"]
    retry = {
        **_PARAMS,
        "requestState": token,
        "inputResponses": {"account": {"action": "accept", "content": {"region": "invalid"}}},
    }
    with pytest.raises(JSONRPCException, match="invalid, expired, or already used"):
        manager.consume(_METHOD, retry, other, _CAPABILITIES)
    with pytest.raises(JSONRPCException, match="invalid, expired, or already used"):
        manager.consume(_METHOD, {**retry, "arguments": {"item": "B"}}, caller, _CAPABILITIES)
    with pytest.raises(JSONRPCException, match="invalid, expired, or already used"):
        manager.consume(_METHOD, {**retry, "requestState": token + "A"}, caller, _CAPABILITIES)
    with pytest.raises(JSONRPCException, match="invalid elicitation response"):
        manager.consume(_METHOD, retry, caller, _CAPABILITIES)
    with pytest.raises(JSONRPCException, match="did not declare"):
        manager.consume(_METHOD, retry, caller, {})

    retry["inputResponses"] = {"account": {"action": "decline"}}
    continuation = manager.consume(_METHOD, retry, caller, _CAPABILITIES)
    assert isinstance(continuation, MCPStepContinuation)
    assert continuation.input_responses["account"] == {"action": "decline"}
    with pytest.raises(JSONRPCException, match="invalid, expired, or already used"):
        manager.consume(_METHOD, retry, caller, _CAPABILITIES)


def test_mrtr_one_use_under_concurrency_and_expiration() -> None:
    """Concurrent retry starts can redeem a signed state exactly once."""
    now = 100.0
    manager = MRTRManager(clock=lambda: now, ttl_seconds=5)
    caller = _caller("alice")
    request = MCPInputRequired(state={"round": 1})
    issued = manager.issue(_METHOD, _PARAMS, caller, _CAPABILITIES, request)
    retry = {**_PARAMS, "requestState": issued["requestState"]}

    def redeem() -> bool:
        try:
            return isinstance(manager.consume(_METHOD, retry, caller, _CAPABILITIES), MCPStepContinuation)
        except JSONRPCException:
            return False

    with ThreadPoolExecutor(max_workers=8) as workers:
        assert sum(workers.map(lambda _: redeem(), range(8))) == 1

    expired = manager.issue(_METHOD, _PARAMS, caller, _CAPABILITIES, request)
    now = 105.0
    with pytest.raises(JSONRPCException, match="invalid, expired, or already used"):
        manager.consume(_METHOD, {**_PARAMS, "requestState": expired["requestState"]}, caller, _CAPABILITIES)
    assert manager.consume(_METHOD, _PARAMS, caller, _CAPABILITIES) is None


def test_mrtr_only_issues_supported_request_types_and_capabilities() -> None:
    """The response cannot solicit an input the client did not advertise."""
    manager = MRTRManager()
    caller = _caller("alice")
    request = MCPInputRequired(input_requests={"roots": _ROOTS})
    with pytest.raises(JSONRPCException, match="did not declare"):
        manager.issue(_METHOD, _PARAMS, caller, {}, request)
    with pytest.raises(JSONRPCException, match="cannot request additional input"):
        manager.issue("server/discover", {}, caller, _CAPABILITIES, request)
    with pytest.raises(JSONRPCException, match="requestState"):
        manager.consume(_METHOD, {**_PARAMS, "inputResponses": {}}, caller, _CAPABILITIES)
