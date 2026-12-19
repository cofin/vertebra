"""Native Slack bot adapter with HMAC-SHA256 verification, Block Kit cards, and Socket Mode."""

import asyncio
import hashlib
import hmac
import inspect
import logging
import re
import time
from collections import OrderedDict
from collections.abc import Callable, Mapping
from typing import Any, Literal
from urllib.parse import parse_qs

import anyio
import msgspec

from vertebra.agent.bots._http import header_value, json_webhook_response
from vertebra.agent.bots.router import BotRouter
from vertebra.agent.bots.types import (
    BotError,
    BotInteraction,
    BotMessage,
    BotResponse,
    BotWebhookResponse,
    encode_hitl_action_id,
)
from vertebra.agent.core.awaitables import maybe_await
from vertebra.agent.core.validation import require_positive_finite, require_positive_int
from vertebra.utils.http_client import AsyncHttpClient, AsyncHttpRequester
from vertebra.utils.module_loader import ensure_module
from vertebra.utils.serializers import decode_json, encode_json, encode_json_bytes

__all__ = (
    "SlackBotAdapter",
    "SlackBotConfig",
    "build_slack_blocks",
)

logger = logging.getLogger(__name__)

_SLACK_MENTION_RE = re.compile(r"^(?:\s*<@[A-Za-z0-9_]+(?:\|[^>]+)?>\s*)+")
_MAX_SEEN_EVENT_IDS = 4096


class SlackBotConfig(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Configuration for the native Slack webhook and Socket Mode bot adapter."""

    signing_secret: str
    """Slack app signing secret used to verify inbound webhook signatures."""
    bot_token: str
    """Slack bot user OAuth token used for outbound Web API requests."""
    app_token: str | None = None
    """Optional Slack app-level token enabling local Socket Mode dev loops."""
    webhook_path: str = "/agent/bots/slack"
    """HTTP webhook mount path beginning with a forward slash."""
    api_base_url: str = "https://slack.com/api"
    """Base URL for Slack Web API endpoints."""
    timestamp_tolerance_s: float = 300.0
    """Maximum permitted request timestamp skew in seconds for replay protection."""
    request_timeout_s: float = 15.0
    """Outbound HTTP request timeout in seconds."""
    max_body_bytes: int = 1_048_576
    """Maximum permitted inbound webhook body size in bytes."""
    ignore_bot_messages: bool = True
    """Whether inbound Events API messages authored by bots are ignored."""
    dispatch_async: bool = False
    """Whether inbound Events API callbacks are dispatched on a background task after immediate HTTP 200 ack."""

    def __post_init__(self) -> None:
        """Validate required tokens, webhook path prefix, API base URL, and numeric bounds."""
        if not self.signing_secret.strip():
            raise ValueError("SlackBotConfig.signing_secret must not be blank")
        if not self.bot_token.strip():
            raise ValueError("SlackBotConfig.bot_token must not be blank")
        if not self.webhook_path.startswith("/"):
            raise ValueError("SlackBotConfig.webhook_path must start with '/'")
        if not self.api_base_url.strip():
            raise ValueError("SlackBotConfig.api_base_url must not be blank")
        require_positive_finite(self.timestamp_tolerance_s, "SlackBotConfig.timestamp_tolerance_s")
        require_positive_finite(self.request_timeout_s, "SlackBotConfig.request_timeout_s")
        require_positive_int(self.max_body_bytes, "SlackBotConfig.max_body_bytes")

    def __repr__(self) -> str:
        """Return a redacted representation omitting signing and OAuth secrets."""
        app_token = "'<redacted>'" if self.app_token is not None else "None"
        return (
            f"SlackBotConfig(signing_secret='<redacted>', bot_token='<redacted>', "
            f"app_token={app_token}, webhook_path={self.webhook_path!r}, "
            f"api_base_url={self.api_base_url!r}, timestamp_tolerance_s={self.timestamp_tolerance_s!r}, "
            f"request_timeout_s={self.request_timeout_s!r}, max_body_bytes={self.max_body_bytes!r}, "
            f"ignore_bot_messages={self.ignore_bot_messages!r})"
        )


def build_slack_blocks(response: BotResponse) -> list[dict[str, Any]]:
    """Build Slack Block Kit blocks for a ``BotResponse`` including HITL actions."""
    blocks: list[dict[str, Any]] = [
        {
            "type": "section",
            "text": {
                "type": "mrkdwn",
                "text": response.text or " ",
            },
        }
    ]
    if response.actions:
        elements: list[dict[str, Any]] = []
        for button in response.actions:
            element: dict[str, Any] = {
                "type": "button",
                "action_id": button.action_id,
                "text": {
                    "type": "plain_text",
                    "text": button.label,
                },
                "value": button.value,
            }
            if button.style in ("primary", "danger"):
                element["style"] = button.style
            elements.append(element)
        blocks.append({"type": "actions", "elements": elements})
    elif response.workflow_run_id and response.interrupt_id:
        action_id = encode_hitl_action_id("workflow_resume", response.workflow_run_id, response.interrupt_id)
        blocks.append(
            {
                "type": "context",
                "elements": [
                    {
                        "type": "mrkdwn",
                        "text": f"Workflow `{response.workflow_run_id}` awaiting input (`{response.interrupt_id}`).",
                    }
                ],
            }
        )
        blocks.append(
            {
                "type": "actions",
                "elements": [
                    {
                        "type": "button",
                        "action_id": action_id,
                        "text": {
                            "type": "plain_text",
                            "text": "Provide Input",
                        },
                        "value": response.interrupt_id,
                        "style": "primary",
                    }
                ],
            }
        )
    return blocks


class SlackBotAdapter:
    """Native Slack adapter supporting Events API, Slash Commands, Block Kit, and Socket Mode."""

    def __init__(
        self,
        config: SlackBotConfig,
        *,
        client: AsyncHttpClient | AsyncHttpRequester | None = None,
        clock: Callable[[], float] = time.time,
        ws_factory: Callable[[str], Any] | None = None,
    ) -> None:
        if client is not None and (
            (isinstance(client, AsyncHttpClient) and client.follow_redirects)
            or getattr(client, "follow_redirects", False) is True
        ):
            raise ValueError("SlackBotAdapter requires an HTTP client with follow_redirects=False")
        self.config: SlackBotConfig = config
        self._client: AsyncHttpClient | AsyncHttpRequester | None = client
        self._owns_client: bool = client is None
        self._clock: Callable[[], float] = clock
        self._ws_factory: Callable[[str], Any] | None = ws_factory
        self._signing_secret_bytes: bytes = config.signing_secret.encode("utf-8")
        self._api_base_url: str = config.api_base_url.rstrip("/")
        self._seen_events: OrderedDict[str, float] = OrderedDict()
        self._background_tasks: set[asyncio.Task[None]] = set()

    @property
    def platform(self) -> Literal["slack"]:
        """Return the ``'slack'`` platform identifier."""
        return "slack"

    @property
    def webhook_path(self) -> str:
        """Return the configured HTTP webhook route path."""
        return self.config.webhook_path

    @property
    def auth_mode(self) -> str:
        """Return the inbound request verification mechanism identifier."""
        return "hmac-sha256"

    @property
    def dev_loop_supported(self) -> bool:
        """Return True when a non-blank Socket Mode app token is configured."""
        return bool(self.config.app_token and self.config.app_token.strip())

    async def verify_request(self, headers: Mapping[str, str], body: bytes) -> bool:
        """Verify Slack ``X-Slack-Signature`` (``v0=...``) and replay timestamp window."""
        signature = header_value(headers, "x-slack-signature")
        timestamp_raw = header_value(headers, "x-slack-request-timestamp")
        if not signature or not timestamp_raw:
            return False
        if not timestamp_raw.isascii() or not timestamp_raw.isdigit() or not signature.isascii():
            return False
        try:
            timestamp_int = int(timestamp_raw)
        except ValueError:
            return False
        if abs(float(self._clock()) - timestamp_int) > self.config.timestamp_tolerance_s:
            return False
        basestring = b"v0:" + timestamp_raw.encode("ascii") + b":" + body
        digest = hmac.new(self._signing_secret_bytes, basestring, hashlib.sha256).hexdigest()
        expected = f"v0={digest}"
        return hmac.compare_digest(expected.encode("ascii"), signature.encode("ascii"))

    async def handle_webhook(
        self,
        headers: Mapping[str, str],
        body: bytes,
        router: BotRouter,
    ) -> BotWebhookResponse:
        """Verify and dispatch an inbound Slack webhook request through ``router``."""
        if len(body) > self.config.max_body_bytes:
            return json_webhook_response({"ok": False, "error": "payload_too_large"}, status_code=413)
        if not await self.verify_request(headers, body):
            return json_webhook_response({"ok": False, "error": "invalid_signature"}, status_code=401)

        retry_num = header_value(headers, "x-slack-retry-num")
        is_retry = bool(retry_num and retry_num.strip())
        raw_content_type = header_value(headers, "content-type") or "application/json"
        content_type = raw_content_type.split(";", 1)[0].strip().lower()
        if content_type == "application/x-www-form-urlencoded":
            return await self._handle_form_webhook(body, router)
        if content_type in ("application/json", "") or content_type.endswith("+json"):
            return await self._handle_json_webhook(body, router, is_retry=is_retry)
        return json_webhook_response({"ok": False, "error": "unsupported_content_type"}, status_code=400)

    async def send_response(
        self,
        channel_id: str,
        response: BotResponse,
        *,
        thread_id: str | None = None,
    ) -> dict[str, Any]:
        """Post a ``BotResponse`` to Slack ``chat.postMessage`` with Block Kit layout."""
        resolved_thread = thread_id if thread_id is not None else response.thread_id
        payload: dict[str, Any] = {
            "channel": channel_id,
            "text": response.text,
            "blocks": build_slack_blocks(response),
        }
        if resolved_thread:
            payload["thread_ts"] = resolved_thread
        return await self._post_api("chat.postMessage", payload, token=self.config.bot_token)

    async def update_message(
        self,
        channel_id: str,
        ts: str,
        response: BotResponse,
    ) -> dict[str, Any]:
        """Update an existing Slack message in place via ``chat.update``."""
        payload: dict[str, Any] = {
            "channel": channel_id,
            "ts": ts,
            "text": response.text,
            "blocks": build_slack_blocks(response),
        }
        return await self._post_api("chat.update", payload, token=self.config.bot_token)

    async def run_dev_loop(
        self,
        router: BotRouter,
        *,
        stop_event: anyio.Event | None = None,
    ) -> None:
        """Connect to Slack Socket Mode via ``apps.connections.open`` and dispatch frames."""
        app_token = self.config.app_token
        if app_token is None or not app_token.strip():
            raise ValueError("SlackBotAdapter.run_dev_loop requires a non-blank app_token")
        conn_data = await self._post_api("apps.connections.open", {}, token=app_token)
        ws_url = conn_data.get("url")
        if not isinstance(ws_url, str) or not ws_url.strip():
            raise BotError("Slack apps.connections.open did not return a WebSocket URL", platform="slack")

        if self._ws_factory is not None:
            raw_conn = self._ws_factory(ws_url)
        else:
            ws_mod = ensure_module("websockets", package="websockets")
            raw_conn = ws_mod.connect(ws_url)

        if hasattr(raw_conn, "__aenter__"):
            async with raw_conn as ws:
                await self._run_socket_session(ws, router, stop_event=stop_event)
            return

        ws = await raw_conn if inspect.isawaitable(raw_conn) else raw_conn
        try:
            await self._run_socket_session(ws, router, stop_event=stop_event)
        finally:
            close_fn = getattr(ws, "close", None)
            if callable(close_fn):
                await maybe_await(close_fn())

    async def drain_pending(self) -> None:
        """Await all currently scheduled background event dispatch tasks."""
        while self._background_tasks:
            pending = tuple(self._background_tasks)
            await asyncio.gather(*pending, return_exceptions=True)

    async def aclose(self) -> None:
        """Cancel tracked background event tasks and close owned HTTP resources."""
        with anyio.CancelScope(shield=True):
            tasks = tuple(self._background_tasks)
            for task in tasks:
                if not task.done():
                    task.cancel()
            if tasks:
                await asyncio.gather(*tasks, return_exceptions=True)
            self._background_tasks.clear()
            if self._client is not None and self._owns_client:
                client, self._client = self._client, None
                if isinstance(client, AsyncHttpClient):
                    client.close()
                else:
                    close_fn = getattr(client, "close", None)
                    if callable(close_fn):
                        close_fn()

    def _ensure_client(self) -> AsyncHttpClient | AsyncHttpRequester:
        if self._client is None:
            self._client = AsyncHttpClient(
                follow_redirects=False,
                timeout_s=self.config.request_timeout_s,
            )
            self._owns_client = True
        return self._client

    async def _post_api(
        self,
        method: str,
        payload: Mapping[str, Any],
        *,
        token: str,
    ) -> dict[str, Any]:
        client = self._ensure_client()
        url = f"{self._api_base_url}/{method.lstrip('/')}"
        headers = {
            "authorization": f"Bearer {token}",
            "content-type": "application/json; charset=utf-8",
        }
        resp = await client.request(
            "POST",
            url,
            headers=headers,
            body=encode_json_bytes(payload),
            timeout_s=self.config.request_timeout_s,
        )
        if resp.status >= 400:
            raise BotError(
                f"Slack API {method} failed with HTTP {resp.status}",
                status_code=resp.status,
                platform="slack",
            )
        try:
            data = decode_json(resp.content)
        except (msgspec.DecodeError, ValueError) as exc:
            raise BotError(
                f"Slack API {method} returned invalid JSON",
                status_code=resp.status,
                platform="slack",
            ) from exc
        if not isinstance(data, dict):
            raise BotError(
                f"Slack API {method} returned non-object JSON",
                status_code=resp.status,
                platform="slack",
            )
        if data.get("ok") is False:
            error_code = str(data.get("error") or "unknown_error")
            raise BotError(
                f"Slack API {method} error: {error_code}",
                status_code=resp.status,
                platform="slack",
            )
        return data

    async def _handle_form_webhook(self, body: bytes, router: BotRouter) -> BotWebhookResponse:
        try:
            form_text = body.decode("utf-8")
        except UnicodeDecodeError:
            return _json_response({"ok": False, "error": "invalid_encoding"}, status_code=400)
        form = parse_qs(form_text, keep_blank_values=True)
        if "payload" in form:
            raw_payload = form["payload"][0] if form["payload"] else ""
            try:
                payload = decode_json(raw_payload)
            except (msgspec.DecodeError, ValueError):
                return _json_response({"ok": False, "error": "invalid_payload_json"}, status_code=400)
            if not isinstance(payload, dict):
                return _json_response({"ok": False, "error": "invalid_payload"}, status_code=400)
            return await self._handle_interactive_payload(payload, router)

        fields = {key: values[0] if values else "" for key, values in form.items()}
        result = await self._dispatch_slash_command(fields, router)
        if result is None:
            return _json_response({"ok": False, "error": "missing_slash_command_fields"}, status_code=400)
        _, bot_response, _ = result
        return _json_response(
            {
                "response_type": "ephemeral" if bot_response.ephemeral else "in_channel",
                "text": bot_response.text,
                "blocks": build_slack_blocks(bot_response),
            },
            status_code=200,
        )

    async def _handle_json_webhook(
        self,
        body: bytes,
        router: BotRouter,
        *,
        is_retry: bool = False,
    ) -> BotWebhookResponse:
        try:
            payload = decode_json(body)
        except (msgspec.DecodeError, ValueError):
            return json_webhook_response({"ok": False, "error": "invalid_json"}, status_code=400)
        if not isinstance(payload, dict):
            return json_webhook_response({"ok": False, "error": "invalid_payload"}, status_code=400)
        envelope_type = payload.get("type")
        if envelope_type == "url_verification":
            return json_webhook_response({"challenge": payload.get("challenge", "")}, status_code=200)
        if envelope_type == "event_callback":
            return await self._handle_event_callback(payload, router, is_retry=is_retry)
        return json_webhook_response({"ok": False, "error": "unsupported_event_type"}, status_code=400)

    def _record_event_id(self, event_id: str) -> bool:
        now = float(self._clock())
        ttl = max(self.config.timestamp_tolerance_s, 300.0)
        expired_cutoff = now - ttl
        while self._seen_events:
            _, oldest_ts = next(iter(self._seen_events.items()))
            if oldest_ts < expired_cutoff:
                self._seen_events.popitem(last=False)
            else:
                break
        if event_id in self._seen_events:
            self._seen_events.move_to_end(event_id)
            return True
        if len(self._seen_events) >= _MAX_SEEN_EVENT_IDS:
            self._seen_events.popitem(last=False)
        self._seen_events[event_id] = now
        return False

    async def _handle_event_callback(
        self,
        payload: Mapping[str, Any],
        router: BotRouter,
        *,
        is_retry: bool = False,
    ) -> BotWebhookResponse:
        event = payload.get("event")
        if not isinstance(event, Mapping):
            return json_webhook_response({"ok": False, "error": "invalid_event"}, status_code=400)
        if self.config.ignore_bot_messages and (bool(event.get("bot_id")) or event.get("subtype") == "bot_message"):
            return json_webhook_response({"ok": True, "ignored": True}, status_code=200)

        event_type = event.get("type")
        if event_type not in ("app_mention", "message"):
            return json_webhook_response({"ok": True, "ignored": True}, status_code=200)

        event_id = str(payload.get("event_id") or "").strip()
        if is_retry:
            if event_id:
                self._record_event_id(event_id)
            return json_webhook_response({"ok": True, "ignored": True, "retry": True}, status_code=200)
        if event_id and self._record_event_id(event_id):
            return json_webhook_response({"ok": True, "duplicate": True}, status_code=200)

        channel_id = str(event.get("channel") or "")
        user_id = str(event.get("user") or "")
        if not channel_id or not user_id:
            if event.get("subtype"):
                return json_webhook_response({"ok": True, "ignored": True}, status_code=200)
            return json_webhook_response({"ok": False, "error": "missing_event_fields"}, status_code=400)

        workspace_id = str(payload.get("team_id") or event.get("team") or "")
        raw_text = str(event.get("text") or "")
        cleaned_text = _strip_leading_mentions(raw_text)
        ts = _optional_str(event.get("ts"))
        thread_id = _optional_str(event.get("thread_ts")) or ts

        bot_message = BotMessage(
            platform="slack",
            workspace_id=workspace_id,
            channel_id=channel_id,
            user_id=user_id,
            text=cleaned_text,
            thread_id=thread_id,
            message_id=ts,
            metadata={
                "slack_type": str(event_type),
                "event_id": event_id,
                "channel_type": str(event.get("channel_type") or ""),
            },
        )
        if self.config.dispatch_async:
            self._spawn_event_dispatch(channel_id, thread_id, bot_message, router)
            return json_webhook_response({"ok": True}, status_code=200)
        bot_response = await router.handle_message(bot_message)
        await self.send_response(channel_id, bot_response, thread_id=bot_response.thread_id or thread_id)
        return json_webhook_response({"ok": True}, status_code=200)

    def _spawn_event_dispatch(
        self,
        channel_id: str,
        thread_id: str | None,
        bot_message: BotMessage,
        router: BotRouter,
    ) -> None:
        async def _runner() -> None:
            try:
                bot_response = await router.handle_message(bot_message)
                await self.send_response(channel_id, bot_response, thread_id=bot_response.thread_id or thread_id)
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("Slack background event dispatch failed")

        task = asyncio.create_task(_runner())
        self._background_tasks.add(task)
        task.add_done_callback(self._background_tasks.discard)

    async def _handle_interactive_payload(
        self,
        payload: Mapping[str, Any],
        router: BotRouter,
    ) -> BotWebhookResponse:
        payload_type = payload.get("type")
        team = payload.get("team")
        user = payload.get("user")
        workspace_id = str(team.get("id") or "") if isinstance(team, Mapping) else ""
        user_id = str(user.get("id") or "") if isinstance(user, Mapping) else ""

        if payload_type == "block_actions":
            return await self._handle_block_actions(
                payload,
                router,
                workspace_id=workspace_id,
                user_id=user_id,
            )
        if payload_type == "view_submission":
            return await self._handle_view_submission(
                payload,
                router,
                workspace_id=workspace_id,
                user_id=user_id,
            )
        return _json_response({"ok": False, "error": "unsupported_interaction_type"}, status_code=400)

    async def _handle_block_actions(
        self,
        payload: Mapping[str, Any],
        router: BotRouter,
        *,
        workspace_id: str,
        user_id: str,
    ) -> BotWebhookResponse:
        channel = payload.get("channel")
        message = payload.get("message")
        container = payload.get("container")
        channel_id = (
            (_optional_str(channel.get("id")) if isinstance(channel, Mapping) else None)
            or (_optional_str(container.get("channel_id")) if isinstance(container, Mapping) else None)
            or ""
        )
        message_ts = (_optional_str(message.get("ts")) if isinstance(message, Mapping) else None) or (
            _optional_str(container.get("message_ts")) if isinstance(container, Mapping) else None
        )
        thread_ts = (
            (_optional_str(message.get("thread_ts")) if isinstance(message, Mapping) else None)
            or (_optional_str(container.get("thread_ts")) if isinstance(container, Mapping) else None)
            or message_ts
        )
        actions = payload.get("actions")
        if not isinstance(actions, list) or not actions or not isinstance(actions[0], Mapping):
            return _json_response({"ok": False, "error": "missing_action"}, status_code=400)
        first_action = actions[0]
        action_id = str(first_action.get("action_id") or "")
        value = str(first_action.get("value") or "")
        if not user_id or not action_id:
            return _json_response({"ok": False, "error": "missing_interaction_fields"}, status_code=400)

        interaction = BotInteraction(
            platform="slack",
            workspace_id=workspace_id,
            channel_id=channel_id or user_id,
            user_id=user_id,
            action_id=action_id,
            value=value,
            thread_id=thread_ts,
            message_id=message_ts,
            interaction_id=_optional_str(payload.get("trigger_id")),
            interaction_token=_optional_str(payload.get("response_url")),
            metadata={
                "slack_type": "block_actions",
                "action_ts": str(first_action.get("action_ts") or ""),
            },
        )
        bot_response = await router.handle_interaction(interaction)
        await self._deliver_interaction_response(
            channel_id or None,
            message_ts,
            thread_ts,
            bot_response,
        )
        return _json_response({"ok": True}, status_code=200)

    async def _handle_view_submission(
        self,
        payload: Mapping[str, Any],
        router: BotRouter,
        *,
        workspace_id: str,
        user_id: str,
    ) -> BotWebhookResponse:
        view = payload.get("view")
        if not isinstance(view, Mapping):
            return _json_response({"ok": False, "error": "missing_view"}, status_code=400)
        action_id = str(view.get("callback_id") or "")
        if not user_id or not action_id:
            return _json_response({"ok": False, "error": "missing_view_fields"}, status_code=400)
        state = view.get("state")
        state_values = state.get("values") if isinstance(state, Mapping) else None
        form_values = _flatten_view_state_values(state_values)
        private_meta = _decode_private_metadata(view.get("private_metadata"))
        channel_id = _optional_str(private_meta.get("channel_id"))
        thread_ts = _optional_str(private_meta.get("thread_ts")) or _optional_str(private_meta.get("thread_id"))
        message_ts = _optional_str(private_meta.get("message_ts"))

        interaction = BotInteraction(
            platform="slack",
            workspace_id=workspace_id,
            channel_id=channel_id or user_id,
            user_id=user_id,
            action_id=action_id,
            thread_id=thread_ts,
            message_id=message_ts,
            interaction_id=_optional_str(payload.get("trigger_id")),
            interaction_token=_optional_str(payload.get("response_url")),
            form_values=form_values,
            metadata={
                "slack_type": "view_submission",
                "view_id": str(view.get("id") or ""),
            },
        )
        bot_response = await router.handle_interaction(interaction)
        await self._deliver_interaction_response(
            channel_id,
            message_ts,
            thread_ts,
            bot_response,
        )
        return _json_response({"response_action": "clear"}, status_code=200)

    async def _deliver_interaction_response(
        self,
        channel_id: str | None,
        message_ts: str | None,
        thread_ts: str | None,
        bot_response: BotResponse,
    ) -> None:
        if not channel_id:
            return
        if bot_response.replace_original and message_ts:
            await self.update_message(channel_id, message_ts, bot_response)
            return
        await self.send_response(
            channel_id,
            bot_response,
            thread_id=bot_response.thread_id or thread_ts,
        )

    async def _dispatch_slash_command(
        self,
        fields: Mapping[str, str],
        router: BotRouter,
    ) -> tuple[str, BotResponse, str | None] | None:
        workspace_id = fields.get("team_id", "")
        channel_id = fields.get("channel_id", "")
        user_id = fields.get("user_id", "")
        if not channel_id or not user_id:
            return None
        raw_text = fields.get("text", "")
        command = fields.get("command", "")
        thread_id = _optional_str(fields.get("thread_ts"))
        text = raw_text.strip() or command.strip()
        bot_message = BotMessage(
            platform="slack",
            workspace_id=workspace_id,
            channel_id=channel_id,
            user_id=user_id,
            text=text,
            thread_id=thread_id,
            metadata={
                "slack_type": "slash_command",
                "command": command,
            },
        )
        bot_response = await router.handle_message(bot_message)
        return channel_id, bot_response, bot_response.thread_id or thread_id

    async def _run_socket_session(
        self,
        ws: Any,
        router: BotRouter,
        *,
        stop_event: anyio.Event | None = None,
    ) -> None:
        if stop_event is None:
            await self._drain_socket_frames(ws, router)
            return
        if stop_event.is_set():
            return
        with anyio.CancelScope() as scope:

            async def _watch_stop() -> None:
                await stop_event.wait()
                scope.cancel()

            async with anyio.create_task_group() as tg:
                tg.start_soon(_watch_stop)
                try:
                    await self._drain_socket_frames(ws, router, stop_event=stop_event)
                finally:
                    tg.cancel_scope.cancel()

    async def _drain_socket_frames(
        self,
        ws: Any,
        router: BotRouter,
        *,
        stop_event: anyio.Event | None = None,
    ) -> None:
        async for raw_frame in ws:
            if stop_event is not None and stop_event.is_set():
                break
            frame_bytes = raw_frame.encode("utf-8") if isinstance(raw_frame, str) else bytes(raw_frame)
            try:
                frame = decode_json(frame_bytes)
            except (msgspec.DecodeError, ValueError):
                continue
            if not isinstance(frame, dict):
                continue

            envelope_id = frame.get("envelope_id")
            if isinstance(envelope_id, str) and envelope_id:
                await ws.send(encode_json({"envelope_id": envelope_id}))

            frame_type = frame.get("type")
            if frame_type == "disconnect":
                break
            if frame_type == "hello":
                continue

            payload = frame.get("payload")
            if not isinstance(payload, dict):
                continue
            if frame_type == "events_api":
                if payload.get("type") == "event_callback":
                    await self._handle_event_callback(payload, router)
            elif frame_type == "slash_commands":
                fields = {str(key): str(val) for key, val in payload.items() if val is not None}
                result = await self._dispatch_slash_command(fields, router)
                if result is not None:
                    channel_id, bot_response, resolved_thread = result
                    await self.send_response(channel_id, bot_response, thread_id=resolved_thread)
            elif frame_type == "interactive":
                await self._handle_interactive_payload(payload, router)


def _optional_str(value: Any) -> str | None:
    if value is None:
        return None
    text = str(value).strip()
    return text or None


def _strip_leading_mentions(text: str) -> str:
    return _SLACK_MENTION_RE.sub("", text).strip()


def _flatten_view_state_values(values: Any) -> dict[str, Any]:
    if not isinstance(values, Mapping):
        return {}
    flattened: dict[str, Any] = {}
    for block_inputs in values.values():
        if not isinstance(block_inputs, Mapping):
            continue
        for input_id, input_state in block_inputs.items():
            key = str(input_id)
            if isinstance(input_state, Mapping):
                if "value" in input_state:
                    flattened[key] = input_state["value"]
                elif isinstance(input_state.get("selected_option"), Mapping):
                    flattened[key] = input_state["selected_option"].get("value")
                elif isinstance(input_state.get("selected_options"), list):
                    flattened[key] = [
                        opt.get("value") for opt in input_state["selected_options"] if isinstance(opt, Mapping)
                    ]
                elif "selected_date" in input_state:
                    flattened[key] = input_state["selected_date"]
                elif "selected_time" in input_state:
                    flattened[key] = input_state["selected_time"]
                elif "selected_user" in input_state:
                    flattened[key] = input_state["selected_user"]
                elif "selected_channel" in input_state:
                    flattened[key] = input_state["selected_channel"]
                elif "selected_conversation" in input_state:
                    flattened[key] = input_state["selected_conversation"]
                else:
                    flattened[key] = dict(input_state)
            else:
                flattened[key] = input_state
    return flattened


def _decode_private_metadata(raw_meta: Any) -> dict[str, Any]:
    if not isinstance(raw_meta, str) or not raw_meta.strip():
        return {}
    try:
        decoded = decode_json(raw_meta)
    except (msgspec.DecodeError, ValueError):
        return {}
    return decoded if isinstance(decoded, dict) else {}


def _json_response(payload: Mapping[str, Any], *, status_code: int) -> BotWebhookResponse:
    return json_webhook_response(payload, status_code=status_code)
