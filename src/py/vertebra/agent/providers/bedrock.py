"""Amazon Bedrock ConverseStream model adapter over REST with SigV4 signing in Rust."""

import asyncio
import os
import secrets
from collections.abc import AsyncGenerator, Awaitable, Callable, Sequence
from contextlib import aclosing
from inspect import isawaitable
from typing import Any
from urllib.parse import quote

import msgspec

from vertebra._vertebra import AsyncHttpClient, AWSSigV4
from vertebra.agent.agents import AgentMessage
from vertebra.agent.core.context import AgentContext
from vertebra.agent.core.schema import Tool
from vertebra.agent.providers._history import WireHistoryMemo
from vertebra.agent.providers._http import ProviderTransport, stream_batches
from vertebra.agent.providers._stream import BatchStreamMixin
from vertebra.agent.runtime import GENERATION_OPTIONS_CONTEXT_KEY, GenerationOptions, ModelDelta
from vertebra.utils.module_loader import import_optional

__all__ = ("AWSCredentials", "BedrockProvider")


class AWSCredentials(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Static AWS credentials used to sign one Bedrock request."""

    access_key_id: str
    """AWS access key ID."""
    secret_access_key: str
    """AWS secret access key."""
    session_token: str | None = None
    """Temporary session token, when the credentials are temporary."""


type CredentialsProvider = Callable[[], AWSCredentials | Awaitable[AWSCredentials]]


class BedrockProvider(BatchStreamMixin):
    """Stream Bedrock ConverseStream with SigV4 or a Bedrock API key."""

    provider_name = "aws.bedrock"

    def __init__(
        self,
        model: str,
        *,
        region: str | None = None,
        endpoint_url: str | None = None,
        temperature: float | None = None,
        max_tokens: int | None = None,
        top_p: float | None = None,
        stop_sequences: Sequence[str] | None = None,
        access_key_id: str | None = None,
        secret_access_key: str | None = None,
        session_token: str | None = None,
        api_key: str | None = None,
        credentials_provider: CredentialsProvider | None = None,
        client: AsyncHttpClient | None = None,
        replay_scope: str | None = None,
    ) -> None:
        explicit_keys = access_key_id is not None or secret_access_key is not None
        if sum((explicit_keys, api_key is not None, credentials_provider is not None)) > 1:
            raise ValueError("Use one Bedrock credential source")
        if explicit_keys and (not access_key_id or not secret_access_key):
            raise ValueError("Bedrock access keys require both an access key ID and a secret access key")
        resolved_region = region or os.getenv("AWS_REGION") or os.getenv("AWS_DEFAULT_REGION")
        if not resolved_region:
            raise ValueError("Bedrock requires a region")
        self.model = model
        self.region: str = resolved_region
        self.endpoint_url = endpoint_url
        self.max_tokens = max_tokens
        self._generation_defaults = GenerationOptions(
            temperature=temperature,
            max_tokens=max_tokens,
            top_p=top_p,
            stop_sequences=tuple(stop_sequences) if stop_sequences is not None else None,
        )
        base = (endpoint_url or f"https://bedrock-runtime.{self.region}.amazonaws.com").rstrip("/")
        self.url = f"{base}/model/{quote(model, safe='')}/converse-stream"
        scope = replay_scope if replay_scope is not None else (secrets.token_hex(8) if client is not None else "")
        self.replay_key = f"{self.provider_name}:{self.region or ''}:{endpoint_url or ''}:{scope}"
        self._api_key = api_key
        self._credentials_provider = credentials_provider
        self._static = (
            AWSCredentials(
                access_key_id=access_key_id, secret_access_key=secret_access_key, session_token=session_token
            )
            if access_key_id and secret_access_key
            else None
        )
        self._botocore_session: Any = None
        self._transport = ProviderTransport(client)
        self._history_memo = WireHistoryMemo()

    async def stream_chat_batches(
        self,
        messages: Sequence[AgentMessage],
        tools: Sequence[Tool],
        system_instruction: str,
        *,
        context: AgentContext | None = None,
    ) -> AsyncGenerator[Sequence[ModelDelta]]:
        """Stream every ready delta per wake and retain exact signed assistant blocks for replay in subsequent turns."""
        payload: dict[str, Any] = {"messages": self._transcript(messages)}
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
        options = self._generation_options(context)
        inference_config: dict[str, Any] = {}
        if options.temperature is not None:
            inference_config["temperature"] = options.temperature
        if options.max_tokens is not None:
            inference_config["maxTokens"] = options.max_tokens
        if options.top_p is not None:
            inference_config["topP"] = options.top_p
        if options.stop_sequences:
            inference_config["stopSequences"] = list(options.stop_sequences)
        if inference_config:
            payload["inferenceConfig"] = inference_config
        headers, signer = await self._auth()
        stream = self._transport.open(
            self.url, headers=headers, payload=payload, dialect="bedrock_eventstream", aws_sigv4=signer
        )
        async with aclosing(
            stream_batches(stream, "Bedrock did not complete generation successfully", ModelDelta)
        ) as batches:
            async for batch in batches:
                yield batch

    def _generation_options(self, context: AgentContext | None) -> GenerationOptions:
        raw = context.metadata.get(GENERATION_OPTIONS_CONTEXT_KEY) if context is not None else None
        if not isinstance(raw, GenerationOptions):
            return self._generation_defaults
        defaults = self._generation_defaults
        return GenerationOptions(
            temperature=raw.temperature if raw.temperature is not None else defaults.temperature,
            max_tokens=raw.max_tokens if raw.max_tokens is not None else defaults.max_tokens,
            top_p=raw.top_p if raw.top_p is not None else defaults.top_p,
            stop_sequences=raw.stop_sequences if raw.stop_sequences is not None else defaults.stop_sequences,
        )

    async def aclose(self) -> None:
        """Release the internally owned HTTP client."""
        await self._transport.aclose()

    async def _auth(self) -> tuple[dict[str, str], AWSSigV4 | None]:
        """Resolve per-request auth: bearer key, provider callable, static keys, environment, botocore chain."""
        if not self.region:
            raise ValueError("Bedrock requires a region")
        bearer = self._api_key or (
            None
            if self._credentials_provider is not None or self._static is not None
            else os.getenv("AWS_BEARER_TOKEN_BEDROCK")
        )
        if bearer:
            return {"Authorization": f"Bearer {bearer}"}, None
        credentials = await self._credentials()
        if credentials is None:
            raise ValueError("Bedrock requires AWS credentials")
        return {}, AWSSigV4(
            "bedrock",
            self.region,
            credentials.access_key_id,
            credentials.secret_access_key,
            credentials.session_token,
        )

    async def _credentials(self) -> AWSCredentials | None:
        if self._credentials_provider is not None:
            supplied = self._credentials_provider()
            return await supplied if isawaitable(supplied) else supplied
        if self._static is not None:
            return self._static
        access_key, secret_key = os.getenv("AWS_ACCESS_KEY_ID"), os.getenv("AWS_SECRET_ACCESS_KEY")
        if access_key and secret_key:
            return AWSCredentials(
                access_key_id=access_key, secret_access_key=secret_key, session_token=os.getenv("AWS_SESSION_TOKEN")
            )
        if self._botocore_session is None:
            botocore_session = import_optional("botocore.session")
            if botocore_session is None:
                return None
            self._botocore_session = botocore_session.get_session()
        return await _default_chain_credentials(self._botocore_session)

    def _transcript(self, messages: Sequence[AgentMessage]) -> list[dict[str, Any]]:
        """Build the Converse message list, merging adjacent messages that share a wire role.

        Only an assistant message that replays this provider's content goes through the memo. Every
        other message is a few small dicts that cost less to build than to look up.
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
        """Return the content blocks an assistant message replays.

        The memo shares the returned list between model steps, so the caller copies it before extending.
        """
        replay = message.provider_replay
        if replay is None:
            return []
        content: list[dict[str, Any]] = list(replay.state.get("content", []))
        return content


async def _default_chain_credentials(session: Any) -> AWSCredentials | None:
    """Resolve credentials through the botocore chain off the event loop."""

    def resolve() -> AWSCredentials | None:
        credentials = session.get_credentials()
        if credentials is None:
            return None
        frozen = credentials.get_frozen_credentials()
        return AWSCredentials(
            access_key_id=frozen.access_key, secret_access_key=frozen.secret_key, session_token=frozen.token
        )

    return await asyncio.to_thread(resolve)
