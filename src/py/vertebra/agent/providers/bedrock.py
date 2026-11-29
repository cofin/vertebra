"""Amazon Bedrock ConverseStream model adapter."""

import secrets
import threading
from base64 import b64decode, b64encode
from collections.abc import AsyncIterator, Callable, Iterator, Sequence
from functools import partial
from typing import Any

import anyio
import msgspec

from vertebra.agent.agents import AgentMessage
from vertebra.agent.core.context import AgentContext
from vertebra.agent.core.schema import Tool
from vertebra.agent.providers._history import WireHistoryMemo
from vertebra.agent.providers._http import ProviderHTTPError
from vertebra.agent.runtime import ModelDelta
from vertebra.telemetry.genai import GenAiUsage
from vertebra.utils.module_loader import ensure_module
from vertebra.utils.serializers import decode_json

__all__ = ("BedrockProvider",)

_EVENT_ERROR_CODES = {
    "internalserverexception": 500,
    "modelstreamerrorexception": 502,
    "serviceunavailableexception": 503,
    "throttlingexception": 429,
    "validationexception": 400,
}


def _sdk_call[T](operation: Callable[[], T]) -> T:
    """Translate SDK transport and service failures to runtime retry errors."""
    try:
        return operation()
    except Exception as error:
        error_type = type(error).__name__
        if error_type in {"ConnectTimeoutError", "ReadTimeoutError"}:
            raise TimeoutError("Bedrock request timed out") from None
        if error_type in {"EndpointConnectionError", "ConnectionClosedError", "HTTPClientError"}:
            raise ConnectionError("Bedrock connection failed") from None
        response = getattr(error, "response", None)
        if isinstance(response, dict):
            detail = response.get("Error", {})
            code = detail.get("Code") if isinstance(detail, dict) else None
            if isinstance(code, str) and (status := _EVENT_ERROR_CODES.get(code.lower())) is not None:
                raise ProviderHTTPError(status) from None
            metadata = response.get("ResponseMetadata")
            if isinstance(metadata, dict) and isinstance(status := metadata.get("HTTPStatusCode"), int):
                raise ProviderHTTPError(status) from None
        raise


def _next_event(iterator: Iterator[dict[str, Any]]) -> dict[str, Any] | None:
    return _sdk_call(lambda: next(iterator, None))


class _Block(msgspec.Struct, gc=False):
    """Collect one AWS content block without exposing reasoning chunks."""

    text: list[str] = msgspec.field(default_factory=list)
    arguments: list[str] = msgspec.field(default_factory=list)
    reasoning: list[str] = msgspec.field(default_factory=list)
    redacted: list[bytes] = msgspec.field(default_factory=list)
    signature: str | None = None
    tool: dict[str, Any] | None = None
    finished: bool = False

    def append(self, delta: dict[str, Any]) -> str | None:
        if isinstance(text := delta.get("text"), str):
            self.text.append(text)
            return text
        if "toolUse" in delta:
            self.arguments.append(delta["toolUse"]["input"])
        if "reasoningContent" in delta:
            reasoning = delta["reasoningContent"]
            if "text" in reasoning:
                self.reasoning.append(reasoning["text"])
            if "signature" in reasoning:
                self.signature = reasoning["signature"]
            if "redactedContent" in reasoning:
                self.redacted.append(reasoning["redactedContent"])
        return None

    def build(self) -> dict[str, Any]:
        if self.tool is not None:
            arguments = decode_json("".join(self.arguments))
            if not isinstance(arguments, dict) or not self.tool.get("toolUseId") or not self.tool.get("name"):
                raise ValueError("Bedrock returned an invalid tool call")
            return {"toolUse": {**self.tool, "input": arguments}}
        if self.redacted:
            return {"reasoningContent": {"redactedContent": b64encode(b"".join(self.redacted)).decode("ascii")}}
        if self.reasoning or self.signature is not None:
            if not self.signature:
                raise ValueError("Bedrock returned an unsigned reasoning block")
            return {
                "reasoningContent": {"reasoningText": {"text": "".join(self.reasoning), "signature": self.signature}}
            }
        return {"text": "".join(self.text)}


class BedrockProvider:
    """Stream Bedrock models using the AWS SDK credential chain or an injected SDK client."""

    provider_name = "aws.bedrock"

    def __init__(
        self,
        model: str,
        *,
        region: str | None = None,
        endpoint_url: str | None = None,
        max_tokens: int | None = None,
        client: Any | None = None,
        replay_scope: str | None = None,
    ) -> None:
        self.model = model
        self.region = region
        self.endpoint_url = endpoint_url
        self.max_tokens = max_tokens
        scope = replay_scope if replay_scope is not None else (secrets.token_hex(8) if client is not None else "")
        self.replay_key = f"{self.provider_name}:{region or ''}:{endpoint_url or ''}:{scope}"
        self._client = client
        self._owns_client = client is None
        self._client_lock = threading.Lock()
        self._history_memo = WireHistoryMemo()

    async def stream_chat(
        self,
        messages: Sequence[AgentMessage],
        tools: Sequence[Tool],
        system_instruction: str,
        *,
        context: AgentContext | None = None,
    ) -> AsyncIterator[ModelDelta]:
        """Stream text and retain exact signed assistant blocks for subsequent turns."""
        payload: dict[str, Any] = {"modelId": self.model, "messages": self._transcript(messages)}
        system = [system_instruction, *(item.content for item in messages if item.role == "system")]
        if instructions := [{"text": text} for text in system if text]:
            payload["system"] = instructions
        if tools:
            payload["toolConfig"] = {
                "tools": [
                    {
                        "toolSpec": {
                            "name": tool.name,
                            "description": tool.description,
                            "inputSchema": {"json": tool.input_schema},
                        }
                    }
                    for tool in tools
                ]
            }
        if self.max_tokens is not None:
            payload["inferenceConfig"] = {"maxTokens": self.max_tokens}

        stream = await self._open_stream(payload)
        blocks: dict[int, _Block] = {}
        usage = None
        stop_reason = None
        try:
            iterator = iter(stream)
            first = True
            while (event := await anyio.to_thread.run_sync(_next_event, iterator, abandon_on_cancel=True)) is not None:
                if first:
                    first = False
                    yield ModelDelta(event_type="usage", raw_started=True)
                name, value = next(iter(event.items()))
                if (status := _EVENT_ERROR_CODES.get(name.lower())) is not None:
                    raise ProviderHTTPError(status)
                if stop_reason is not None and name != "metadata":
                    raise ValueError("Bedrock sent a generation event after the terminal stop")
                if name.startswith("contentBlock"):
                    block = blocks.setdefault(value["contentBlockIndex"], _Block())
                    if block.finished:
                        raise ValueError("Bedrock sent a content event after closing the block")
                    if name == "contentBlockStart":
                        block.tool = value["start"].get("toolUse")
                    elif name == "contentBlockDelta":
                        if text := block.append(value["delta"]):
                            yield ModelDelta(event_type="delta", text=text)
                    elif name == "contentBlockStop":
                        block.finished = True
                elif name == "messageStop":
                    stop_reason = value["stopReason"]
                elif name == "metadata":
                    usage = self._usage(value.get("usage", {}))
        finally:
            with anyio.move_on_after(2, shield=True):
                await anyio.to_thread.run_sync(stream.close, abandon_on_cancel=True)

        if stop_reason not in ("end_turn", "stop_sequence", "tool_use") or not all(b.finished for b in blocks.values()):
            yield ModelDelta(event_type="usage", usage=usage, finish_reason=stop_reason)
            raise ValueError("Bedrock did not complete generation successfully")
        content = [blocks[index].build() for index in sorted(blocks)]
        calls = [part["toolUse"] for part in content if "toolUse" in part]
        if (stop_reason == "tool_use") != bool(calls):
            raise ValueError("Bedrock tool calls did not match the terminal stop reason")
        yield ModelDelta(
            event_type="usage", usage=usage, finish_reason=stop_reason, provider_metadata={"content": content}
        )
        for call in calls:
            yield ModelDelta(
                event_type="tool_call", tool_name=call["name"], call_id=call["toolUseId"], arguments=call["input"]
            )

    async def aclose(self) -> None:
        """Release an internally owned SDK client."""
        if self._owns_client:
            await anyio.to_thread.run_sync(self._close_client, abandon_on_cancel=True)

    def _close_client(self) -> None:
        with self._client_lock:
            client, self._client = self._client, None
        if client is not None:
            client.close()

    async def _open_stream(self, payload: dict[str, Any]) -> Any:
        """Transfer stream ownership or close a response that arrives after cancellation."""
        lock = threading.Lock()
        abandoned = False
        opened: Any = None

        def request() -> Any:
            nonlocal opened
            stream = _sdk_call(partial(self._request, payload))["stream"]
            with lock:
                if not abandoned:
                    opened = stream
                    return stream
            stream.close()
            return None

        try:
            return await anyio.to_thread.run_sync(request, abandon_on_cancel=True)
        except anyio.get_cancelled_exc_class():
            with lock:
                abandoned = True
                stream = opened
            if stream is not None:
                with anyio.move_on_after(2, shield=True):
                    await anyio.to_thread.run_sync(stream.close, abandon_on_cancel=True)
            raise

    def _request(self, payload: dict[str, Any]) -> Any:
        with self._client_lock:
            if self._client is None:
                boto3 = ensure_module("boto3", package="boto3", extra="bedrock")
                config = ensure_module("botocore.config", package="boto3", extra="bedrock")
                self._client = boto3.client(
                    "bedrock-runtime",
                    region_name=self.region,
                    endpoint_url=self.endpoint_url,
                    config=config.Config(connect_timeout=10, read_timeout=120, retries={"total_max_attempts": 1}),
                )
            client = self._client
        return client.converse_stream(**payload)

    def _transcript(self, messages: Sequence[AgentMessage]) -> list[dict[str, Any]]:
        """Build the Converse message list, merging adjacent messages that share a wire role.

        Only an assistant message that replays this provider's content goes through the memo, because
        decoding its redacted reasoning is the one costly step. Every other message is a few small dicts
        that cost less to build than to look up.
        """
        transcript: list[dict[str, Any]] = []
        fragment, replay_blocks = self._history_memo.fragment, self._replay_blocks
        replay_key, model = self.replay_key, self.model
        merged_role: str | None = None
        merged: list[dict[str, Any]] = []
        content: list[dict[str, Any]]
        for message in messages:
            role = message.role
            if role == "system":
                continue
            replay = message.provider_replay
            if (
                role == "assistant"
                and replay is not None
                and replay.provider_key == replay_key
                and replay.model == model
            ):
                if not (cached := fragment(message, model, replay_blocks)):
                    continue
                if merged_role == "assistant":
                    merged.extend(cached)
                    continue
                content = list(cached)
            elif role == "tool" and message.tool_call_id is not None:
                role = "user"
                result = message.tool_result
                output = (
                    {"error": result.error}
                    if result is not None and result.is_error
                    else (result.output if result is not None else message.content)
                )
                content = [{"toolResult": {"toolUseId": message.tool_call_id, "content": [{"json": output}]}}]
            else:
                if role != "assistant":
                    role = "user"
                content = [{"text": message.content}] if message.content else []
                content.extend(
                    {"toolUse": {"toolUseId": call.id, "name": call.name, "input": call.arguments}}
                    for call in message.tool_calls
                )
                if not content:
                    continue
            if role == merged_role:
                merged.extend(content)
            else:
                merged_role, merged = role, content
                transcript.append({"role": role, "content": content})
        return transcript

    @staticmethod
    def _replay_blocks(message: AgentMessage) -> list[dict[str, Any]]:
        """Return the content blocks an assistant message replays, with redacted reasoning decoded.

        The memo shares the returned list between model steps, so the caller copies it before extending.
        """
        replay = message.provider_replay
        content: list[dict[str, Any]] = []
        if replay is None:
            return content
        for part in replay.state.get("content", []):
            reasoning = part.get("reasoningContent", {})
            if "redactedContent" in reasoning:
                part = {"reasoningContent": {"redactedContent": b64decode(reasoning["redactedContent"], validate=True)}}
            content.append(part)
        return content

    @staticmethod
    def _usage(value: dict[str, Any]) -> GenAiUsage | None:
        input_tokens, output_tokens = value.get("inputTokens"), value.get("outputTokens")
        if type(input_tokens) is not int or type(output_tokens) is not int:
            return None
        return GenAiUsage(
            input_tokens=input_tokens,
            output_tokens=output_tokens,
            cached_input_tokens=value.get("cacheReadInputTokens", 0),
            cache_write_input_tokens=value.get("cacheWriteInputTokens"),
        )
