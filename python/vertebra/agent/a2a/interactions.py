"""A2A 1.0 transport backed by the Gemini Interactions API."""

import os
import secrets
import urllib.parse
from collections.abc import AsyncIterator, Mapping, Sequence
from types import TracebackType
from typing import Any, Self

import msgspec

from vertebra._vertebra import AsyncGcpTokenCache, AsyncHttpClient, GcpTokenSnapshot, ProviderHttpError
from vertebra.agent.a2a.models import (
    TERMINAL_A2A_STATES,
    A2ATaskEvent,
    Artifact,
    DataPart,
    FileContent,
    FilePart,
    Message,
    Part,
    Task,
    TaskArtifactUpdateEvent,
    TaskState,
    TaskStatus,
    TaskStatusUpdateEvent,
    TextPart,
)
from vertebra.agent.a2a.policy import FileUriPolicy
from vertebra.agent.agents import DEFAULT_AGENT_MODEL
from vertebra.agent.core.validation import is_googleapis_https_url, validate_resource_segment
from vertebra.agent.providers.types import ServiceTier
from vertebra.utils.serializers import decode_json, encode_json, encode_json_bytes
from vertebra.utils.validation import contains_control_or_whitespace

__all__ = ("InteractionsAPITransport",)

_INTERACTION_STATUS_MAP: dict[str, TaskState] = {
    "completed": "completed",
    "in_progress": "working",
    "working": "working",
    "queued": "working",
    "pending": "working",
    "requires_action": "input-required",
    "requires_continuation": "input-required",
    "input_required": "input-required",
    "input-required": "input-required",
    "failed": "failed",
    "incomplete": "failed",
    "cancelled": "canceled",
    "canceled": "canceled",
}
_MEDIA_BLOCK_TYPES: frozenset[str] = frozenset({"image", "audio", "video", "document", "file"})


class InteractionsAPITransport:
    """Maps A2A 1.0 message and task operations onto the Gemini Interactions API."""

    def __init__(
        self,
        *,
        model: str = DEFAULT_AGENT_MODEL,
        api_key: str | None = None,
        vertexai: bool | None = None,
        project: str | None = None,
        location: str | None = None,
        base_url: str | None = None,
        client: AsyncHttpClient | None = None,
        token_cache: AsyncGcpTokenCache | None = None,
        file_uri_policy: FileUriPolicy | None = None,
        service_tier: ServiceTier | None = None,
    ) -> None:
        if not model or not model.strip():
            msg = "InteractionsAPITransport.model must be non-empty"
            raise ValueError(msg)
        if client is not None and client.follow_redirects:
            msg = "InteractionsAPITransport requires an AsyncHttpClient with follow_redirects=False"
            raise ValueError(msg)
        if vertexai is None:
            env_vertex = os.getenv("GOOGLE_GENAI_USE_ENTERPRISE", os.getenv("GOOGLE_GENAI_USE_VERTEXAI", ""))
            vertexai = bool(project or location or env_vertex.lower() in ("true", "1"))
        if vertexai:
            raw_project = project or os.getenv("GOOGLE_CLOUD_PROJECT")
            project = (
                validate_resource_segment(raw_project, "InteractionsAPITransport.project")
                if raw_project is not None and raw_project != ""
                else None
            )
            raw_location = location or os.getenv("GOOGLE_CLOUD_LOCATION") or "global"
            location = validate_resource_segment(raw_location, "InteractionsAPITransport.location")
        elif project is not None or location is not None:
            msg = "A Google Cloud project or location requires Vertex AI"
            raise ValueError(msg)

        cleaned_base = base_url.rstrip("/") if base_url else None
        self.model: str = model
        self.api_key: str | None = api_key
        self.vertexai: bool = vertexai
        self.project: str | None = project
        self.location: str | None = location
        self.base_url: str | None = cleaned_base
        self.url: str = _build_interactions_url(
            vertexai=vertexai,
            project=project,
            location=location,
            base_url=cleaned_base,
        )
        if (
            self.base_url is not None
            and token_cache is None
            and api_key is None
            and not is_googleapis_https_url(self.url)
        ):
            msg = "Ambient Google Cloud ADC or API key credentials cannot be sent outside https://*.googleapis.com"
            raise ValueError(msg)

        self._client: AsyncHttpClient | None = client if client is not None else AsyncHttpClient(follow_redirects=False)
        self._owns_client: bool = client is None
        self._token_cache: AsyncGcpTokenCache | None = token_cache
        self.file_uri_policy: FileUriPolicy = file_uri_policy if file_uri_policy is not None else FileUriPolicy()
        self.service_tier: ServiceTier | None = service_tier

    async def __aenter__(self) -> Self:
        """Enter the async context manager."""
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        """Exit the async context manager and close owned HTTP resources."""
        await self.aclose()

    async def aclose(self) -> None:
        """Close the owned ``AsyncHttpClient`` while leaving injected clients open."""
        if self._client is not None and self._owns_client:
            self._client.close()
            self._client = None

    async def send_message(
        self,
        message: Message,
        *,
        context_id: str | None = None,
        metadata: Mapping[str, Any] | None = None,
    ) -> Task:
        """Send an A2A message synchronously via Interactions and return a sanitized A2A ``Task``."""
        sanitized = self.file_uri_policy.sanitize_message(message)
        resolved_context = context_id or sanitized.context_id
        payload = self._build_payload(sanitized, context_id=resolved_context, metadata=metadata, stream=False)
        response_data = await self._request_json("POST", self.url, payload=payload)
        return self._decode_interaction_task(response_data, fallback_context_id=resolved_context)

    async def send_streaming_message(
        self,
        message: Message,
        *,
        context_id: str | None = None,
        metadata: Mapping[str, Any] | None = None,
    ) -> AsyncIterator[A2ATaskEvent]:
        """Stream A2A status and artifact updates from Gemini Interactions SSE events."""
        sanitized = self.file_uri_policy.sanitize_message(message)
        resolved_context = context_id or sanitized.context_id
        payload = self._build_payload(sanitized, context_id=resolved_context, metadata=metadata, stream=True)
        body = encode_json_bytes(payload)
        client = self._require_client()

        retried = False
        while True:
            auth_headers, snapshot = await self._auth_headers()
            headers = {
                "Content-Type": "application/json",
                "Accept": "text/event-stream",
                **auth_headers,
            }
            stream = await client.stream("POST", self.url, headers=headers, body=body)
            if stream.status == 401 and snapshot is not None and self._token_cache is not None and not retried:
                self._token_cache.invalidate(getattr(snapshot, "generation", 0))
                stream.close()
                retried = True
                continue
            if stream.status < 200 or stream.status >= 300:
                status = stream.status
                stream.close()
                raise ProviderHttpError(status)

            task_id = sanitized.task_id or f"task-{secrets.token_hex(8)}"
            active_context = resolved_context
            emitted_terminal = False
            async with stream:
                while (batch := await stream.next_events()) is not None:
                    for event_name, raw_data in batch:
                        stripped = raw_data.strip()
                        if not stripped or stripped == "[DONE]":
                            continue
                        try:
                            event_payload = decode_json(stripped)
                        except msgspec.DecodeError as exc:
                            msg = "Malformed JSON in Interactions API SSE frame"
                            raise ValueError(msg) from exc
                        if not isinstance(event_payload, Mapping):
                            continue
                        kind = str(event_payload.get("event_type") or event_name or "")
                        if kind in ("interaction.created", "interaction.start"):
                            interaction = event_payload.get("interaction")
                            if isinstance(interaction, Mapping):
                                task_id = str(interaction.get("id") or task_id)
                                raw_ctx = interaction.get("previous_interaction_id") or interaction.get("context_id")
                                if isinstance(raw_ctx, str) and raw_ctx:
                                    active_context = raw_ctx
                                raw_state = _map_interaction_state(interaction.get("status"))
                            else:
                                raw_state = "working"
                            yield TaskStatusUpdateEvent(
                                task_id=task_id,
                                context_id=active_context,
                                status=TaskStatus(state=raw_state),
                                final=raw_state in TERMINAL_A2A_STATES,
                            )
                        elif kind in ("step.start", "content.start"):
                            container = event_payload.get("step") or event_payload.get("content")
                            if isinstance(container, Mapping):
                                parts = _parts_from_interaction_items((container,))
                                if parts:
                                    artifact = self.file_uri_policy.sanitize_artifact(
                                        Artifact(artifact_id=f"art-{task_id}", parts=tuple(parts))
                                    )
                                    if artifact.parts:
                                        yield TaskArtifactUpdateEvent(
                                            task_id=task_id,
                                            context_id=active_context,
                                            artifact=artifact,
                                            append=True,
                                            last_chunk=False,
                                        )
                        elif kind in ("step.delta", "content.delta"):
                            delta = event_payload.get("delta")
                            if isinstance(delta, Mapping):
                                delta_parts = _parts_from_interaction_items((delta,))
                                if delta_parts:
                                    artifact = self.file_uri_policy.sanitize_artifact(
                                        Artifact(artifact_id=f"art-{task_id}", parts=tuple(delta_parts))
                                    )
                                    if artifact.parts:
                                        yield TaskArtifactUpdateEvent(
                                            task_id=task_id,
                                            context_id=active_context,
                                            artifact=artifact,
                                            append=True,
                                            last_chunk=False,
                                        )
                        elif kind == "interaction.status_update":
                            state = _map_interaction_state(event_payload.get("status"))
                            yield TaskStatusUpdateEvent(
                                task_id=task_id,
                                context_id=active_context,
                                status=TaskStatus(state=state),
                                final=state in TERMINAL_A2A_STATES,
                            )
                            if state in TERMINAL_A2A_STATES:
                                emitted_terminal = True
                        elif kind in ("interaction.completed", "interaction.complete"):
                            raw_interaction = event_payload.get("interaction")
                            interaction_obj = raw_interaction if isinstance(raw_interaction, Mapping) else event_payload
                            task = self._decode_interaction_task(
                                interaction_obj,
                                fallback_task_id=task_id,
                                fallback_context_id=active_context,
                            )
                            task_id = task.task_id
                            active_context = task.context_id
                            for artifact in task.artifacts:
                                if artifact.parts:
                                    yield TaskArtifactUpdateEvent(
                                        task_id=task_id,
                                        context_id=active_context,
                                        artifact=artifact,
                                        last_chunk=True,
                                    )
                            emitted_terminal = True
                            yield TaskStatusUpdateEvent(
                                task_id=task_id,
                                context_id=active_context,
                                status=task.status,
                                final=task.status.state in TERMINAL_A2A_STATES,
                            )
                        elif kind == "error":
                            err = event_payload.get("error")
                            err_msg = (
                                err.get("message") if isinstance(err, Mapping) else str(err or "Interaction error")
                            )
                            raise ValueError(str(err_msg))
            if not emitted_terminal:
                yield TaskStatusUpdateEvent(
                    task_id=task_id,
                    context_id=active_context,
                    status=TaskStatus(state="completed"),
                    final=True,
                )
            return

    async def get_task(self, task_id: str) -> Task:
        """Fetch an interaction by ID and return a sanitized A2A ``Task``."""
        _validate_task_id(task_id)
        response_data = await self._request_json("GET", f"{self.url}/{task_id}")
        return self._decode_interaction_task(response_data, fallback_task_id=task_id)

    def _require_client(self) -> AsyncHttpClient:
        if self._client is None:
            self._client = AsyncHttpClient(follow_redirects=False)
            self._owns_client = True
        return self._client

    def _build_payload(
        self,
        message: Message,
        *,
        context_id: str | None,
        metadata: Mapping[str, Any] | None,
        stream: bool,
    ) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "model": self.model,
            "input": [{"type": "user_input", "content": _parts_to_interaction_content(message.parts)}],
            "stream": stream,
            "store": True,
        }
        if context_id:
            payload["previous_interaction_id"] = context_id
        if self.service_tier is not None:
            payload["service_tier"] = self.service_tier
        effective_metadata: dict[str, Any] = {}
        if message.metadata:
            effective_metadata.update(message.metadata)
        if metadata:
            sanitized_extra = self.file_uri_policy.sanitize_value(dict(metadata))
            if isinstance(sanitized_extra, Mapping):
                effective_metadata.update(sanitized_extra)
        if effective_metadata:
            payload["metadata"] = effective_metadata
        return payload

    async def _auth_headers(self) -> tuple[dict[str, str], GcpTokenSnapshot | None]:
        api_key = self.api_key or (
            None
            if (self.vertexai or self.base_url is not None)
            else (os.getenv("GOOGLE_API_KEY") or os.getenv("GEMINI_API_KEY"))
        )
        if api_key:
            return {"x-goog-api-key": api_key}, None
        if not self.vertexai and self._token_cache is None:
            msg = "Gemini Interactions API requires an API key or GCP token cache"
            raise ValueError(msg)
        if self._token_cache is None:
            if not is_googleapis_https_url(self.url):
                msg = "Ambient Google Cloud ADC credentials cannot be sent outside https://*.googleapis.com"
                raise ValueError(msg)
            self._token_cache = AsyncGcpTokenCache()
        snapshot = await self._token_cache.get_token()
        headers: dict[str, str] = {"Authorization": f"Bearer {snapshot.access_token}"}
        quota_project = getattr(snapshot, "quota_project_id", None) or self.project
        if quota_project:
            headers["x-goog-user-project"] = quota_project
        if self.service_tier == "priority" and self.vertexai:
            headers["X-Vertex-AI-LLM-Shared-Request-Type"] = "priority"
        return headers, snapshot

    async def _request_json(
        self,
        method: str,
        url: str,
        *,
        payload: Mapping[str, Any] | None = None,
    ) -> dict[str, Any]:
        client = self._require_client()
        body = encode_json_bytes(payload) if payload is not None else None
        retried = False
        while True:
            auth_headers, snapshot = await self._auth_headers()
            headers = {"Content-Type": "application/json", **auth_headers} if body is not None else auth_headers
            response = await client.request(method, url, headers=headers, body=body)
            if response.status == 401 and snapshot is not None and self._token_cache is not None and not retried:
                self._token_cache.invalidate(getattr(snapshot, "generation", 0))
                retried = True
                continue
            if response.status < 200 or response.status >= 300:
                raise ProviderHttpError(response.status)
            decoded = decode_json(response.content)
            if not isinstance(decoded, dict):
                msg = "Interactions API response body must be a JSON object"
                raise ValueError(msg)
            return decoded

    def _decode_interaction_task(
        self,
        data: Mapping[str, Any],
        *,
        fallback_task_id: str | None = None,
        fallback_context_id: str | None = None,
    ) -> Task:
        task_id = str(data.get("id") or data.get("task_id") or fallback_task_id or f"task-{secrets.token_hex(8)}")
        raw_ctx = data.get("previous_interaction_id") or data.get("context_id") or fallback_context_id
        context_id = str(raw_ctx) if isinstance(raw_ctx, str) and raw_ctx else None
        state = _map_interaction_state(data.get("status"))

        raw_outputs = data.get("outputs")
        if not isinstance(raw_outputs, Sequence) or isinstance(raw_outputs, (str, bytes)):
            raw_outputs = data.get("steps")
        parts = (
            _parts_from_interaction_items(raw_outputs)
            if isinstance(raw_outputs, Sequence) and not isinstance(raw_outputs, (str, bytes))
            else []
        )

        agent_message: Message | None = None
        if parts:
            agent_message = Message(
                message_id=f"msg-{task_id}",
                role="agent",
                parts=tuple(parts),
                task_id=task_id,
                context_id=context_id,
            )

        artifacts: list[Artifact] = []
        raw_artifacts = data.get("artifacts")
        if isinstance(raw_artifacts, Sequence) and not isinstance(raw_artifacts, (str, bytes)):
            for idx, item in enumerate(raw_artifacts):
                if isinstance(item, Mapping):
                    art_parts = _parts_from_interaction_items(item.get("parts") or ())
                    if art_parts:
                        art_meta = item.get("metadata")
                        artifacts.append(
                            Artifact(
                                artifact_id=str(item.get("artifact_id") or item.get("artifactId") or f"art-{idx}"),
                                parts=tuple(art_parts),
                                name=item.get("name") if isinstance(item.get("name"), str) else None,
                                description=item.get("description")
                                if isinstance(item.get("description"), str)
                                else None,
                                metadata=dict(art_meta) if isinstance(art_meta, Mapping) else None,
                            )
                        )
        elif parts:
            artifacts.append(Artifact(artifact_id=f"art-{task_id}", parts=tuple(parts)))

        raw_timestamp = data.get("update_time") or data.get("create_time")
        timestamp = raw_timestamp if isinstance(raw_timestamp, str) and raw_timestamp else None
        raw_meta = data.get("metadata")
        metadata = dict(raw_meta) if isinstance(raw_meta, Mapping) else None
        task = Task(
            task_id=task_id,
            status=TaskStatus(state=state, message=agent_message, timestamp=timestamp),
            context_id=context_id,
            artifacts=tuple(artifacts),
            metadata=metadata,
            history=(agent_message,) if agent_message is not None else (),
        )
        return self.file_uri_policy.sanitize_task(task)


def _build_interactions_url(
    *,
    vertexai: bool,
    project: str | None,
    location: str | None,
    base_url: str | None,
) -> str:
    if not vertexai:
        base = base_url or "https://generativelanguage.googleapis.com"
        return f"{base}/v1beta/interactions"
    resolved_location = location or "global"
    if base_url:
        base = base_url
    elif resolved_location == "global":
        base = "https://aiplatform.googleapis.com"
    elif resolved_location in ("us", "eu"):
        base = f"https://aiplatform.{resolved_location}.rep.googleapis.com"
    else:
        base = f"https://{resolved_location}-aiplatform.googleapis.com"
    scope = f"/v1beta1/projects/{project}/locations/{resolved_location}" if project else "/v1beta1"
    return f"{base}{scope}/interactions"


def _validate_task_id(task_id: str) -> None:
    if not task_id:
        msg = "task_id must be a non-empty string"
        raise ValueError(msg)
    if contains_control_or_whitespace(task_id):
        msg = "task_id must not contain whitespace or control characters"
        raise ValueError(msg)
    for candidate in (task_id, urllib.parse.unquote(task_id)):
        if "/" in candidate or "\\" in candidate or ".." in candidate or "?" in candidate or "#" in candidate:
            msg = "Invalid task_id: path traversal characters are forbidden"
            raise ValueError(msg)


def _map_interaction_state(raw_status: Any) -> TaskState:
    if not isinstance(raw_status, str):
        return "working"
    return _INTERACTION_STATUS_MAP.get(raw_status.strip().lower(), "working")


def _parts_to_interaction_content(parts: tuple[Part, ...]) -> list[dict[str, Any]]:
    content: list[dict[str, Any]] = []
    for part in parts:
        if isinstance(part, TextPart):
            content.append({"type": "text", "text": part.text})
        elif isinstance(part, DataPart):
            content.append({"type": "text", "text": encode_json(part.data)})
        else:
            mime = part.file.mime_type or part.media_type or "application/octet-stream"
            block_type = _media_block_type(mime)
            block: dict[str, Any] = {"type": block_type, "mime_type": mime}
            if part.file.uri is not None:
                block["uri"] = part.file.uri
            elif part.file.data is not None:
                block["data"] = part.file.data
            else:
                continue
            content.append(block)
    return content


def _media_block_type(mime_type: str) -> str:
    lowered = mime_type.lower()
    if lowered.startswith("image/"):
        return "image"
    if lowered.startswith("audio/"):
        return "audio"
    if lowered.startswith("video/"):
        return "video"
    return "document"


def _parts_from_interaction_items(items: Sequence[Any]) -> list[Part]:
    parts: list[Part] = []
    for item in items:
        if not isinstance(item, Mapping):
            continue
        item_type = item.get("type")
        if item_type == "user_input":
            continue
        nested_content = item.get("content")
        if isinstance(nested_content, Sequence) and not isinstance(nested_content, (str, bytes)):
            parts.extend(_parts_from_interaction_items(nested_content))
            continue
        if item_type == "text" or (item_type is None and isinstance(item.get("text"), str)):
            text = item.get("text")
            if isinstance(text, str):
                parts.append(TextPart(text=text))
            continue
        if item_type in _MEDIA_BLOCK_TYPES or isinstance(item.get("file"), Mapping):
            raw_file = item.get("file")
            file_data: Mapping[str, Any] = raw_file if isinstance(raw_file, Mapping) else item
            uri = file_data.get("uri") or file_data.get("file_uri") or file_data.get("fileUri")
            raw_data = file_data.get("data")
            mime_type = (
                file_data.get("mime_type")
                or file_data.get("mimeType")
                or item.get("media_type")
                or item.get("mediaType")
            )
            filename = file_data.get("filename") or item.get("filename")
            parts.append(
                FilePart(
                    file=FileContent(
                        uri=uri if isinstance(uri, str) else None,
                        data=raw_data if isinstance(raw_data, str) else None,
                        mime_type=mime_type if isinstance(mime_type, str) else None,
                        filename=filename if isinstance(filename, str) else None,
                    ),
                    media_type=mime_type if isinstance(mime_type, str) else None,
                    filename=filename if isinstance(filename, str) else None,
                )
            )
            continue
        if item_type == "function_call":
            parts.append(DataPart(data=dict(item)))
            continue
        if "data" in item and isinstance(item.get("data"), Mapping):
            parts.append(DataPart(data=dict(item["data"])))
    return parts
