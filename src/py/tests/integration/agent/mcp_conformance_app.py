"""Native listener fixture for the official MCP Streamable HTTP conformance suite."""

import asyncio
import base64
import os
from itertools import count

from vertebra.agent.core.context import AgentContext, current_agent_context
from vertebra.agent.core.schema import Tool, tool
from vertebra.agent.mcp import (
    BlobContent,
    EmbeddedResourceContent,
    MCPConfig,
    PromptArgument,
    PromptEntry,
    PromptMessage,
    ResourceEntry,
    ResourceTemplateEntry,
    TextContent,
    ToolCallOutput,
)
from vertebra.agent.mcp.mrtr import (
    CONTINUATION_CONTEXT_KEY,
    MCPInputRequest,
    MCPInputRequired,
    MCPStepContinuation,
    MRTRManager,
)
from vertebra.agent.plugin import AgentPlugin, AgentPluginConfig
from vertebra.framework import Vertebra

app = Vertebra()
_AUTHORITY = os.environ.get("VERTEBRA_MCP_TEST_AUTHORITY", "127.0.0.1:29728")
plugin = AgentPlugin(
    AgentPluginConfig(
        mcp=MCPConfig(
            allowed_hosts=(_AUTHORITY,),
            continuation=MRTRManager(),
        )
    )
)
registry = plugin.mcp_registry
_changes = count(1)

_PNG = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+aXioAAAAASUVORK5CYII="
_WAV = "UklGRiQAAABXQVZFZm10IBAAAAABAAEAQB8AAEAfAAABAAgAZGF0YQAAAAA="

_IMAGE = BlobContent(type="image", data=_PNG, mimeType="image/png")
_EMBEDDED = EmbeddedResourceContent(uri="test://embedded-resource", mime_type="text/plain", text="Embedded resource.")


@tool()
def test_simple_text() -> str:
    """Return a basic text block."""
    return "This is a simple text response for testing."


@tool()
def test_image_content() -> BlobContent:
    """Return an image."""
    return _IMAGE


@tool()
def test_audio_content() -> BlobContent:
    """Return base64 PCM audio in a WAV envelope."""
    return BlobContent(type="audio", data=_WAV, mimeType="audio/wav")


@tool()
def test_embedded_resource() -> EmbeddedResourceContent:
    """Return text in an embedded resource block."""
    return _EMBEDDED


@tool()
def test_multiple_content_types() -> ToolCallOutput:
    """Return text, image, and embedded JSON resource blocks."""
    return ToolCallOutput(
        content=(
            TextContent(text="Multiple content types test"),
            _IMAGE,
            EmbeddedResourceContent(
                uri="test://mixed-content-resource", mime_type="application/json", text='{"test":"data","value":123}'
            ),
        )
    )


@tool()
def test_error_handling() -> ToolCallOutput:
    """Return an application-level tool error."""
    return ToolCallOutput(
        isError=True, content=(TextContent(text="This tool intentionally returns an error for testing"),)
    )


@tool()
async def test_tool_with_progress(context: AgentContext) -> str:
    """Emit progress within the original HTTP request stream."""
    for step in range(1, 6):
        await context.progress_reporter.report(step, total=5, message=f"Step {step}")
        await asyncio.sleep(0.01)
    return "Progress complete"


def _continuation() -> MCPStepContinuation | None:
    caller = current_agent_context()
    resume = caller.metadata.get(CONTINUATION_CONTEXT_KEY) if caller is not None else None
    return resume if isinstance(resume, MCPStepContinuation) else None


def _question(key: str, prompt: str, kind: str = "string") -> MCPInputRequest:
    return MCPInputRequest(
        method="elicitation/create",
        params={
            "mode": "form",
            "message": prompt,
            "requestedSchema": {"type": "object", "properties": {key: {"type": kind}}, "required": [key]},
        },
    )


def _sample(prompt: str) -> MCPInputRequest:
    return MCPInputRequest(
        method="sampling/createMessage",
        params={"messages": [{"role": "user", "content": {"type": "text", "text": prompt}}], "maxTokens": 100},
    )


def _roots() -> MCPInputRequest:
    return MCPInputRequest(method="roots/list", params={})


@tool()
def test_input_required_result_elicitation() -> str | MCPInputRequired:
    """Require a user name, then return the greeting."""
    if (resume := _continuation()) is None:
        return MCPInputRequired(input_requests={"user_name": _question("name", "What is your name?")})
    name = resume.input_responses["user_name"].get("content", {}).get("name", "guest")
    return f"Hello, {name}!"


@tool()
def test_input_required_result_capabilities() -> str | MCPInputRequired:
    """Request only the input capabilities advertised by the caller."""
    caller = current_agent_context()
    capabilities = caller.metadata.get("mcp_client_capabilities", {}) if caller else {}
    if _continuation() is not None:
        return "Input accepted"
    inputs: dict[str, MCPInputRequest] = {}
    if "sampling" in capabilities:
        inputs["sample"] = _sample("Provide a short answer")
    if "elicitation" in capabilities:
        inputs["user_name"] = _question("name", "What is your name?")
    return MCPInputRequired(input_requests=inputs) if inputs else "No input capabilities"


@tool()
def test_missing_capability() -> MCPInputRequired:
    """Require sampling for the operation."""
    return MCPInputRequired(input_requests={"sample": _sample("Provide a short answer")})


@tool()
def test_streaming_elicitation() -> MCPInputRequired:
    """Ask for input within the result envelope."""
    return MCPInputRequired(input_requests={"user_name": _question("name", "Enter your name")})


@tool()
async def test_logging_tool() -> str:
    """Attempt to emit a log and return a normal result."""
    if plugin.mcp_service is not None:
        await plugin.mcp_service.log("warning", "Fixture diagnostic")
    return "Logging fixture completed"


@tool()
def test_trigger_tool_change() -> str:
    """Register a new tool so listeners can observe the change."""
    registry.register_tool(
        Tool(lambda: "available", name=f"temporary_tool_{next(_changes)}", description="A temporary fixture tool")
    )
    return "Tool registered"


@tool()
def test_trigger_prompt_change() -> str:
    """Register a new prompt so listeners can observe the change."""
    registry.register_prompt(
        PromptEntry(name=f"temporary_prompt_{next(_changes)}", description="A temporary fixture prompt")
    )
    return "Prompt registered"


@tool()
def test_input_required_result_sampling() -> str | MCPInputRequired:
    """Collect one sampling result within the tool operation."""
    if (resume := _continuation()) is None:
        return MCPInputRequired(input_requests={"capital_question": _sample("What is the capital of France?")})
    return str(resume.input_responses["capital_question"].get("content", {}).get("text", ""))


@tool()
def test_input_required_result_list_roots() -> str | MCPInputRequired:
    """Collect the roots declared by the client."""
    if (resume := _continuation()) is None:
        return MCPInputRequired(input_requests={"client_roots": _roots()})
    return ", ".join(str(root["uri"]) for root in resume.input_responses["client_roots"]["roots"])


@tool()
def test_input_required_result_request_state() -> str | MCPInputRequired:
    """Require one confirmation and an intact signed continuation."""
    if _continuation() is None:
        return MCPInputRequired(input_requests={"confirm": _question("ok", "Confirm", "boolean")}, state={"step": 1})
    return "Confirmed that request state was restored"


@tool()
def test_input_required_result_tampered_state() -> str | MCPInputRequired:
    """Verify the signature before trusting resumed state."""
    if _continuation() is None:
        return MCPInputRequired(input_requests={"confirm": _question("ok", "Confirm", "boolean")}, state={"step": 1})
    return "State verified"


@tool()
def test_input_required_result_multiple_inputs() -> str | MCPInputRequired:
    """Ask for a name, sampling output, and roots in one result."""
    if _continuation() is None:
        return MCPInputRequired(
            input_requests={
                "user_name": _question("name", "What is your name?"),
                "greeting": _sample("Generate a greeting"),
                "client_roots": _roots(),
            },
            state={"step": 1},
        )
    return "All inputs received"


@tool()
def test_input_required_result_multi_round() -> str | MCPInputRequired:
    """Resume two interaction rounds with independently signed state."""
    resume = _continuation()
    if resume is None:
        return MCPInputRequired(input_requests={"step1": _question("name", "What is your name?")}, state={"step": 1})
    if "step1" in resume.input_responses:
        name = resume.input_responses["step1"].get("content", {}).get("name", "guest")
        return MCPInputRequired(
            input_requests={"step2": _question("color", "What is your favorite color?")}, state={"name": name}
        )
    name = (resume.state or {}).get("name", "guest")
    color = resume.input_responses["step2"].get("content", {}).get("color", "")
    return f"{name} prefers {color}"


def _prompt_input() -> tuple[PromptMessage, ...] | MCPInputRequired:
    if (resume := _continuation()) is None:
        return MCPInputRequired(input_requests={"user_context": _question("context", "What context should we use?")})
    text = resume.input_responses["user_context"].get("content", {}).get("context", "")
    return (PromptMessage(content=TextContent(text=f"Context: {text}")),)


def _prompt_arguments(arg1: str, arg2: str = "") -> tuple[PromptMessage, ...]:
    return (PromptMessage(content=TextContent(text=f"Prompt with arguments: arg1={arg1!r}, arg2={arg2!r}")),)


def _prompt_resource(resourceUri: str) -> tuple[PromptMessage, ...]:
    return (
        PromptMessage(
            content=EmbeddedResourceContent(
                uri=resourceUri, mime_type="text/plain", text="Embedded resource content for testing."
            )
        ),
        PromptMessage(content=TextContent(text="Please process the embedded resource above.")),
    )


for registered in (
    test_simple_text,
    test_image_content,
    test_audio_content,
    test_embedded_resource,
    test_multiple_content_types,
    test_error_handling,
    test_tool_with_progress,
    test_missing_capability,
    test_streaming_elicitation,
    test_logging_tool,
    test_trigger_tool_change,
    test_trigger_prompt_change,
    test_input_required_result_capabilities,
    test_input_required_result_elicitation,
    test_input_required_result_sampling,
    test_input_required_result_list_roots,
    test_input_required_result_request_state,
    test_input_required_result_tampered_state,
    test_input_required_result_multiple_inputs,
    test_input_required_result_multi_round,
):
    registry.register_tool(registered)

registry.register_resource(
    ResourceEntry(
        uri="test://static-text", name="Static text", reader=lambda: "This is the content of the static text resource."
    )
)
registry.register_resource(
    ResourceEntry(
        uri="test://static-binary", name="Static PNG", mimeType="image/png", reader=lambda: base64.b64decode(_PNG)
    )
)
registry.register_resource_template(
    ResourceTemplateEntry(
        uriTemplate="test://template/{id}/data",
        name="Test data",
        mimeType="application/json",
        reader=lambda id: {"id": id, "templateTest": True, "data": f"Data for ID: {id}"},
    )
)
registry.register_prompt(
    PromptEntry(
        name="test_simple_prompt",
        description="A plain text prompt",
        getter=lambda: (PromptMessage(content=TextContent(text="This is a simple prompt for testing.")),),
    )
)
registry.register_prompt(
    PromptEntry(
        name="test_prompt_with_arguments",
        description="An argument interpolation prompt",
        arguments=(PromptArgument(name="arg1", required=True), PromptArgument(name="arg2")),
        getter=_prompt_arguments,
    )
)
registry.register_prompt(
    PromptEntry(
        name="test_prompt_with_embedded_resource",
        description="Embed the selected resource",
        arguments=(PromptArgument(name="resourceUri", required=True),),
        getter=_prompt_resource,
    )
)
registry.register_prompt(
    PromptEntry(
        name="test_prompt_with_image", description="Display a PNG", getter=lambda: (PromptMessage(content=_IMAGE),)
    )
)
registry.register_prompt(
    PromptEntry(name="test_input_required_result_prompt", description="Ask for follow-up context", getter=_prompt_input)
)
registry.register_completion("test_prompt_with_arguments", lambda _arg, partial: [f"{partial} completed"])
plugin.mount_native(app)
