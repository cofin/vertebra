"""Amazon Bedrock ConverseStream model adapter over REST with SigV4 signing in Rust."""

import asyncio
import base64
import os
import secrets
from collections.abc import AsyncGenerator, Awaitable, Callable, Sequence
from contextlib import aclosing
from inspect import isawaitable
from typing import Any
from urllib.parse import quote, urlsplit

import msgspec

from vertebra._vertebra import AsyncHttpClient, AWSSigV4
from vertebra.agent.agents import AgentMessage
from vertebra.agent.core.context import AgentContext
from vertebra.agent.core.schema import Tool
from vertebra.agent.providers._history import WireHistoryMemo
from vertebra.agent.providers._http import (
    DEFAULT_MAX_BUFFERED_BYTES,
    DEFAULT_MAX_FRAME_BYTES,
    DEFAULT_MAX_HOPS,
    ProviderTransport,
    require_tool_call_id,
    stream_batches,
)
from vertebra.agent.providers._stream import BatchStreamMixin
from vertebra.agent.providers.chat import resolve_generation_options
from vertebra.agent.providers.types import (
    BinaryPart,
    ContentPart,
    ModelCapabilities,
    ServiceTier,
    TextPart,
)
from vertebra.agent.runtime import GenerationOptions, ModelDelta
from vertebra.utils.module_loader import import_optional

__all__ = ("AWSCredentials", "BedrockProvider")

_BEDROCK_IMAGE_FORMATS: dict[str, str] = {
    "png": "png",
    "jpeg": "jpeg",
    "jpg": "jpeg",
    "gif": "gif",
    "webp": "webp",
}
_BEDROCK_IMAGE_EXTENSIONS: dict[str, str] = {
    ".png": "png",
    ".jpg": "jpeg",
    ".jpeg": "jpeg",
    ".gif": "gif",
    ".webp": "webp",
}
_BEDROCK_DOCUMENT_MIME_TYPES: dict[str, str] = {
    "application/pdf": "pdf",
    "text/csv": "csv",
    "application/msword": "doc",
    "application/vnd.openxmlformats-officedocument.wordprocessingml.document": "docx",
    "application/vnd.ms-excel": "xls",
    "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet": "xlsx",
    "text/html": "html",
    "text/plain": "txt",
    "text/markdown": "md",
}
_BEDROCK_DOCUMENT_EXTENSIONS: dict[str, str] = {
    ".pdf": "pdf",
    ".csv": "csv",
    ".doc": "doc",
    ".docx": "docx",
    ".xls": "xls",
    ".xlsx": "xlsx",
    ".html": "html",
    ".htm": "html",
    ".txt": "txt",
    ".md": "md",
    ".markdown": "md",
}
_BEDROCK_DOCUMENT_FORMATS: frozenset[str] = frozenset(_BEDROCK_DOCUMENT_MIME_TYPES.values())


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
        cache_system: bool = False,
        max_frame_bytes: int = DEFAULT_MAX_FRAME_BYTES,
        max_buffered_bytes: int = DEFAULT_MAX_BUFFERED_BYTES,
        timeout_s: float | None = None,
        max_hops: int = DEFAULT_MAX_HOPS,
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
        self.cache_system = cache_system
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
        self._transport = ProviderTransport(
            client,
            max_frame_bytes=max_frame_bytes,
            max_buffered_bytes=max_buffered_bytes,
            timeout_s=timeout_s,
            max_hops=max_hops,
        )
        self._history_memo = WireHistoryMemo()

    @property
    def capabilities(self) -> ModelCapabilities:
        """Return declared wire and runtime capabilities for this Bedrock provider."""
        return ModelCapabilities(
            supports_streaming=True,
            supports_tools=True,
            supports_multimodal=True,
            supports_structured_output=False,
            supports_thinking=True,
            supports_prompt_caching=True,
            supported_service_tiers=("standard",),
        )

    async def stream_chat_batches(
        self,
        messages: Sequence[AgentMessage],
        tools: Sequence[Tool],
        system_instruction: str,
        *,
        context: AgentContext | None = None,
        generation_options: GenerationOptions | None = None,
        service_tier: ServiceTier | None = None,
    ) -> AsyncGenerator[Sequence[ModelDelta]]:
        """Stream every ready delta per wake and retain exact signed assistant blocks for replay in subsequent turns."""
        options = self._generation_options(context, generation_options)
        effective_tier = service_tier if service_tier is not None else options.service_tier
        if effective_tier is not None and effective_tier != "standard":
            raise ValueError(f"Unsupported Bedrock service tier: {effective_tier!r}")
        payload: dict[str, Any] = {"messages": self._transcript(messages)}
        instructions = self._system_blocks(system_instruction, messages)
        if instructions:
            payload["system"] = instructions
        if tools and options.tool_choice != "none":
            tool_config: dict[str, Any] = {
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
            if options.tool_choice:
                if options.tool_choice == "auto":
                    tool_config["toolChoice"] = {"auto": {}}
                elif options.tool_choice == "required":
                    tool_config["toolChoice"] = {"any": {}}
                else:
                    tool_config["toolChoice"] = {"tool": {"name": options.tool_choice}}
            payload["toolConfig"] = tool_config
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
            stream_batches(
                stream,
                "Bedrock did not complete generation successfully",
                ModelDelta,
                max_hops=self._transport.max_hops,
            )
        ) as batches:
            async for batch in batches:
                yield batch

    async def aclose(self) -> None:
        """Release the internally owned HTTP client."""
        await self._transport.aclose()

    def _generation_options(
        self,
        context: AgentContext | None,
        generation_options: GenerationOptions | None = None,
    ) -> GenerationOptions:
        return resolve_generation_options(context, generation_options, self._generation_defaults)

    def _system_blocks(self, system_instruction: str, messages: Sequence[AgentMessage]) -> list[dict[str, Any]]:
        blocks: list[dict[str, Any]] = []
        if system_instruction:
            blocks.append({"text": system_instruction})
        for item in messages:
            if item.role != "system":
                continue
            if isinstance(item.content, str):
                if item.content:
                    blocks.append({"text": item.content})
            else:
                for part in item.content:
                    if isinstance(part, TextPart):
                        blocks.extend(_encode_bedrock_part(part))
        if self.cache_system and blocks and "cachePoint" not in blocks[-1]:
            blocks.append({"cachePoint": {"type": "default"}})
        return blocks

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
            elif role == "tool":
                call_id = require_tool_call_id(message.tool_call_id)
                role = "user"
                result = message.tool_result
                if result is not None and result.is_error:
                    tool_result_block: dict[str, Any] = {
                        "toolUseId": call_id,
                        "status": "error",
                        "content": [{"text": result.error or "Tool failed"}],
                    }
                else:
                    output = result.output if result is not None else message.text_content
                    result_content: list[dict[str, Any]] = (
                        [{"text": output}] if isinstance(output, str) else [{"json": output}]
                    )
                    tool_result_block = {"toolUseId": call_id, "content": result_content}
                content = [{"toolResult": tool_result_block}]
            else:
                if role != "assistant":
                    role = "user"
                if isinstance(message.content, str):
                    content = [{"text": message.content}] if message.content else []
                else:
                    content = [block for part in message.content for block in _encode_bedrock_part(part)]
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


def _uri_or_name_extension(value: str | None) -> str:
    if not value:
        return ""
    path = urlsplit(value).path if "://" in value else value
    _, dot, ext = path.rpartition(".")
    return f".{ext.lower()}" if dot and ext else ""


def _resolve_bedrock_document_format(mime_type: str, name_or_uri: str | None) -> str:
    if mime_type in _BEDROCK_DOCUMENT_MIME_TYPES:
        return _BEDROCK_DOCUMENT_MIME_TYPES[mime_type]
    ext = _uri_or_name_extension(name_or_uri)
    if ext in _BEDROCK_DOCUMENT_EXTENSIONS:
        return _BEDROCK_DOCUMENT_EXTENSIONS[ext]
    if not mime_type:
        return "txt"
    if mime_type.startswith("text/"):
        return "txt"
    subtype = mime_type.partition("/")[2]
    if subtype in _BEDROCK_DOCUMENT_FORMATS:
        return subtype
    raise ValueError(f"Unsupported Bedrock document MIME type: {mime_type!r}")


def _bedrock_document_name(filename: str | None) -> str:
    if filename and filename.strip():
        return filename.strip()
    return "document"


def _encode_bedrock_part(part: ContentPart) -> list[dict[str, Any]]:
    if isinstance(part, TextPart):
        blocks: list[dict[str, Any]] = []
        if part.text:
            blocks.append({"text": part.text})
            if part.cache_control == "ephemeral":
                blocks.append({"cachePoint": {"type": "default"}})
        return blocks
    if isinstance(part, BinaryPart):
        mime = part.mime_type.partition(";")[0].strip().lower()
        encoded = base64.b64encode(part.data).decode("ascii")
        if mime.startswith("image/"):
            fmt = _BEDROCK_IMAGE_FORMATS.get(mime.removeprefix("image/"))
            if fmt is None:
                raise ValueError(f"Unsupported Bedrock image MIME type: {part.mime_type!r}")
            return [{"image": {"format": fmt, "source": {"bytes": encoded}}}]
        doc_fmt = _resolve_bedrock_document_format(mime, part.filename)
        return [
            {
                "document": {
                    "format": doc_fmt,
                    "name": _bedrock_document_name(part.filename),
                    "source": {"bytes": encoded},
                }
            }
        ]
    if not part.uri.startswith("s3://"):
        raise ValueError("Bedrock FileUriPart requires an s3:// URI")
    mime = part.mime_type.partition(";")[0].strip().lower() if part.mime_type else ""
    if mime.startswith("image/"):
        fmt = _BEDROCK_IMAGE_FORMATS.get(mime.removeprefix("image/"))
        if fmt is None:
            raise ValueError(f"Unsupported Bedrock image MIME type: {part.mime_type!r}")
        return [{"image": {"format": fmt, "source": {"s3Location": {"uri": part.uri}}}}]
    if not mime:
        ext = _uri_or_name_extension(part.filename or part.uri)
        if ext in _BEDROCK_IMAGE_EXTENSIONS:
            return [{"image": {"format": _BEDROCK_IMAGE_EXTENSIONS[ext], "source": {"s3Location": {"uri": part.uri}}}}]
    doc_fmt = _resolve_bedrock_document_format(mime, part.filename or part.uri)
    return [
        {
            "document": {
                "format": doc_fmt,
                "name": _bedrock_document_name(part.filename),
                "source": {"s3Location": {"uri": part.uri}},
            }
        }
    ]
