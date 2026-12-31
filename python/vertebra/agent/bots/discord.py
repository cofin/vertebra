"""Native Discord bot adapter using Ed25519 verification, REST follow-ups, modals, and Gateway."""

import asyncio
import inspect
import logging
import sys
import threading
import time
from collections import OrderedDict
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping, Sequence
from typing import Any, Literal
from urllib.parse import quote, unquote

import msgspec

from vertebra.agent.bots._http import (
    cancel_background_tasks,
    check_replay_timestamp,
    close_http_client,
    close_websocket,
    drain_background_tasks,
    header_value,
    json_webhook_response,
    validate_no_redirect_client,
)
from vertebra.agent.bots.router import BotRouter
from vertebra.agent.bots.types import (
    BotError,
    BotInteraction,
    BotMessage,
    BotResponse,
    BotWebhookResponse,
    encode_hitl_action_id,
)
from vertebra.agent.core.validation import require_positive_finite, require_positive_int
from vertebra.utils.concurrency import TaskGroup, shield_cleanup
from vertebra.utils.http_client import AsyncHttpClient, AsyncHttpRequester
from vertebra.utils.module_loader import MissingDependencyError, ensure_module, import_optional
from vertebra.utils.serializers import decode_json, encode_json, encode_json_bytes

__all__ = (
    "DiscordBotAdapter",
    "DiscordBotConfig",
    "build_discord_components",
    "build_discord_modal",
)

logger = logging.getLogger(__name__)

_DISCORD_BUTTON_STYLES: dict[str, int] = {
    "primary": 3,
    "danger": 4,
    "default": 2,
}
_DISCORD_THREAD_CHANNEL_TYPES: frozenset[int] = frozenset({10, 11, 12})
_MODAL_TRIGGER_PREFIX = "vtb:workflow:modal:"
_MAX_INTERRUPT_CACHE = 512
_MAX_SEEN_EVENT_IDS = 4096


class DiscordBotConfig(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Configuration for ``DiscordBotAdapter`` webhook verification, REST delivery, and Gateway."""

    application_id: str
    """Discord application identifier used for webhook follow-ups and bot mentions."""
    public_key: str
    """Hex-encoded 32-byte Ed25519 public key used to verify Discord interactions."""
    bot_token: str | None = None
    """Optional Discord bot token enabling Gateway dev loops and channel REST replies."""
    webhook_path: str = "/agent/bots/discord"
    """HTTP webhook mount path beginning with a forward slash."""
    api_base_url: str = "https://discord.com/api/v10"
    """Base URL for Discord REST API v10 endpoints."""
    gateway_intents: int = 37377
    """Discord Gateway intent bitmask subscribed during IDENTIFY."""
    timestamp_tolerance_s: float = 300.0
    """Maximum permitted request timestamp skew in seconds for replay protection."""
    request_timeout_s: float = 15.0
    """Outbound Discord REST request timeout in seconds."""
    max_body_bytes: int = 1_048_576
    """Maximum permitted inbound Discord webhook payload size in bytes."""
    defer_agent_turns: bool = True
    """Whether slash commands and interactions return deferred acknowledgments immediately."""

    def __post_init__(self) -> None:
        """Validate Discord application ID, Ed25519 public key, webhook path, and limits."""
        if not self.application_id.strip():
            raise ValueError("DiscordBotConfig.application_id must not be blank")
        cleaned_key = self.public_key.strip()
        try:
            key_bytes = bytes.fromhex(cleaned_key)
        except ValueError as exc:
            raise ValueError("DiscordBotConfig.public_key must be valid hexadecimal") from exc
        if len(key_bytes) != 32 or len(cleaned_key) != 64:
            raise ValueError("DiscordBotConfig.public_key must decode to exactly 32 bytes")
        if not self.webhook_path.startswith("/"):
            raise ValueError("DiscordBotConfig.webhook_path must start with '/'")
        if not self.api_base_url.strip():
            raise ValueError("DiscordBotConfig.api_base_url must not be blank")
        require_positive_finite(self.timestamp_tolerance_s, "DiscordBotConfig.timestamp_tolerance_s")
        require_positive_finite(self.request_timeout_s, "DiscordBotConfig.request_timeout_s")
        require_positive_int(self.max_body_bytes, "DiscordBotConfig.max_body_bytes")

    def __repr__(self) -> str:
        """Omit Discord bot token material from diagnostic representations."""
        redacted_token = "'<redacted>'" if self.bot_token else "None"
        return (
            f"DiscordBotConfig(application_id={self.application_id!r}, "
            f"public_key={self.public_key!r}, bot_token={redacted_token}, "
            f"webhook_path={self.webhook_path!r}, api_base_url={self.api_base_url!r}, "
            f"defer_agent_turns={self.defer_agent_turns!r})"
        )


def build_discord_components(response: BotResponse) -> list[dict[str, Any]]:
    """Build Discord ActionRow component payloads for HITL confirmation or workflow input."""
    if response.actions:
        rows: list[dict[str, Any]] = []
        for start in range(0, len(response.actions), 5):
            chunk = response.actions[start : start + 5]
            buttons: list[dict[str, Any]] = []
            for btn in chunk:
                _validate_discord_custom_id(btn.action_id)
                buttons.append(
                    {
                        "type": 2,
                        "style": _DISCORD_BUTTON_STYLES.get(btn.style, 2),
                        "label": btn.label[:80],
                        "custom_id": btn.action_id,
                    }
                )
            rows.append({"type": 1, "components": buttons})
        return rows[:5]

    if (
        response.workflow_run_id
        and response.workflow_run_id.strip()
        and response.interrupt_id
        and response.interrupt_id.strip()
        and response.interrupt_schema is not None
    ):
        custom_id = (
            f"{_MODAL_TRIGGER_PREFIX}{quote(response.workflow_run_id, safe='')}:{quote(response.interrupt_id, safe='')}"
        )
        _validate_discord_custom_id(custom_id)
        return [
            {
                "type": 1,
                "components": [
                    {
                        "type": 2,
                        "style": 1,
                        "label": "Provide Input",
                        "custom_id": custom_id,
                    }
                ],
            }
        ]

    return []


def build_discord_modal(
    run_id: str,
    interrupt_id: str,
    *,
    title: str,
    prompt: str,
    fields: Sequence[tuple[str, str, bool]] = (),
) -> dict[str, Any]:
    """Build a Discord ``type: 9`` modal payload targeting ``workflow_resume`` on submit."""
    custom_id = encode_hitl_action_id("workflow_resume", run_id, interrupt_id)
    _validate_discord_custom_id(custom_id)
    modal_title = (title.strip() or "Provide Input")[:45]
    effective_fields = tuple(fields[:5]) if fields else (("value", "Input", True),)
    prompt_placeholder = prompt.strip()[:100]

    rows: list[dict[str, Any]] = []
    for index, (field_id, label, required) in enumerate(effective_fields):
        text_input: dict[str, Any] = {
            "type": 4,
            "custom_id": str(field_id)[:100],
            "style": 1,
            "label": (str(label).strip() or str(field_id))[:45],
            "required": bool(required),
        }
        if index == 0 and prompt_placeholder:
            text_input["placeholder"] = prompt_placeholder
        rows.append({"type": 1, "components": [text_input]})

    return {
        "custom_id": custom_id,
        "title": modal_title,
        "components": rows,
    }


class DiscordBotAdapter:
    """Native Discord bot adapter implementing HTTP Interactions, REST follow-ups, and Gateway."""

    def __init__(
        self,
        config: DiscordBotConfig,
        *,
        client: AsyncHttpClient | AsyncHttpRequester | None = None,
        clock: Callable[[], float] = time.time,
        ws_factory: Callable[[str], Any] | None = None,
    ) -> None:
        validate_no_redirect_client(client, "DiscordBotAdapter")
        self.config = config
        self._base_url = config.api_base_url.rstrip("/")
        self._public_key_bytes = bytes.fromhex(config.public_key.strip())
        self._clock: Callable[[], float] = clock
        self._ws_factory = ws_factory
        self._background_tasks: set[asyncio.Task[None]] = set()
        self._interrupt_cache: dict[tuple[str, str], tuple[str, str, tuple[tuple[str, str, bool], ...]]] = {}
        self._interrupt_cache_lock = threading.Lock()
        self._seen_events: OrderedDict[str, float] = OrderedDict()
        self._seen_events_lock = threading.Lock()
        self._client_lock = threading.Lock()
        if client is None:
            owned = AsyncHttpClient(follow_redirects=False, timeout_s=config.request_timeout_s)
            self._owned_client: AsyncHttpClient | None = owned
            self._client: AsyncHttpClient | AsyncHttpRequester = owned
        else:
            self._owned_client = None
            self._client = client

    @property
    def platform(self) -> Literal["discord"]:
        """Return ``'discord'`` as the platform identifier."""
        return "discord"

    @property
    def webhook_path(self) -> str:
        """Return the configured HTTP webhook path."""
        return self.config.webhook_path

    @property
    def auth_mode(self) -> str:
        """Return the inbound cryptographic signature mode."""
        return "ed25519"

    @property
    def dev_loop_supported(self) -> bool:
        """Return True when ``bot_token`` is configured for the Gateway dev loop."""
        return bool(self.config.bot_token)

    async def verify_request(self, headers: Mapping[str, str], body: bytes) -> bool:
        """Verify Discord ``X-Signature-Ed25519`` and ``X-Signature-Timestamp`` headers."""
        ed25519_mod = import_optional("cryptography.hazmat.primitives.asymmetric.ed25519")
        if ed25519_mod is None:
            raise MissingDependencyError("cryptography", install_package="cryptography")
        exceptions_mod = import_optional("cryptography.exceptions")
        invalid_sig_exc = getattr(exceptions_mod, "InvalidSignature", Exception) if exceptions_mod else Exception

        sig_hex = header_value(headers, "x-signature-ed25519")
        timestamp = header_value(headers, "x-signature-timestamp")
        if not sig_hex or timestamp is None:
            return False
        if not check_replay_timestamp(
            timestamp,
            now=float(self._clock()),
            tolerance_s=self.config.timestamp_tolerance_s,
        ):
            return False
        cleaned_sig = sig_hex.strip()
        if len(cleaned_sig) != 128:
            return False
        try:
            sig_bytes = bytes.fromhex(cleaned_sig)
        except ValueError:
            return False
        if len(sig_bytes) != 64:
            return False

        try:
            public_key = ed25519_mod.Ed25519PublicKey.from_public_bytes(self._public_key_bytes)
            public_key.verify(sig_bytes, timestamp.encode("utf-8") + body)
        except (invalid_sig_exc, ValueError):
            return False
        return True

    async def handle_webhook(
        self,
        headers: Mapping[str, str],
        body: bytes,
        router: BotRouter,
    ) -> BotWebhookResponse:
        """Verify, parse, and dispatch an inbound Discord HTTP Interaction payload."""
        if len(body) > self.config.max_body_bytes:
            return json_webhook_response({"error": "Request body too large"}, status_code=413)
        if not await self.verify_request(headers, body):
            return json_webhook_response({"error": "Invalid request signature"}, status_code=401)

        try:
            payload = decode_json(body)
        except (msgspec.DecodeError, TypeError, ValueError):
            return json_webhook_response({"error": "Invalid JSON payload"}, status_code=400)
        if not isinstance(payload, Mapping):
            return json_webhook_response({"error": "Invalid interaction payload"}, status_code=400)

        interaction_type = payload.get("type")
        if interaction_type == 1:
            return json_webhook_response({"type": 1}, status_code=200)

        data = payload.get("data")
        if not isinstance(data, Mapping):
            return json_webhook_response({"error": "Missing interaction data"}, status_code=400)

        guild_id = str(payload.get("guild_id") or "dm")
        channel_id = str(payload.get("channel_id") or "").strip()
        user_id = _extract_discord_user_id(payload)
        if not channel_id or not user_id:
            return json_webhook_response({"error": "Missing Discord channel or user identifier"}, status_code=400)

        interaction_token = str(payload.get("token") or "")
        interaction_id = str(payload.get("id") or "") or None
        if interaction_id is not None and self._record_event_id(interaction_id):
            return json_webhook_response({"ok": True, "duplicate": True}, status_code=200)
        thread_id = _extract_interaction_thread_id(payload, channel_id)
        message_obj = payload.get("message")
        message_id = str(message_obj.get("id") or "") or None if isinstance(message_obj, Mapping) else None

        if interaction_type == 2:
            prompt_text = _extract_slash_command_text(data)
            msg = BotMessage(
                platform="discord",
                workspace_id=guild_id,
                channel_id=channel_id,
                user_id=user_id,
                text=prompt_text,
                thread_id=thread_id,
                message_id=message_id,
                metadata={
                    "interaction_id": interaction_id,
                    "command_name": str(data.get("name") or ""),
                },
            )
            if self.config.defer_agent_turns:
                self._spawn_interaction_followup(
                    interaction_token=interaction_token,
                    coro_factory=lambda: router.handle_message(msg),
                )
                return json_webhook_response({"type": 5}, status_code=200)
            bot_response = await router.handle_message(msg)
            return json_webhook_response(
                {"type": 4, "data": self._discord_message_payload(bot_response)},
                status_code=200,
            )

        if interaction_type == 3:
            custom_id = str(data.get("custom_id") or "")
            if not custom_id:
                return json_webhook_response({"error": "Missing component custom_id"}, status_code=400)
            if custom_id.startswith(_MODAL_TRIGGER_PREFIX):
                modal_data = self._build_modal_for_trigger(custom_id)
                if modal_data is None:
                    return json_webhook_response({"error": "Invalid workflow modal identifier"}, status_code=400)
                return json_webhook_response({"type": 9, "data": modal_data}, status_code=200)

            interaction = BotInteraction(
                platform="discord",
                workspace_id=guild_id,
                channel_id=channel_id,
                user_id=user_id,
                action_id=custom_id,
                value=_extract_component_value(data),
                thread_id=thread_id,
                message_id=message_id,
                interaction_id=interaction_id,
                interaction_token=interaction_token or None,
                metadata={"component_type": data.get("component_type")},
            )
            if self.config.defer_agent_turns:
                self._spawn_interaction_followup(
                    interaction_token=interaction_token,
                    coro_factory=lambda: router.handle_interaction(interaction),
                )
                return json_webhook_response({"type": 6}, status_code=200)
            bot_response = await router.handle_interaction(interaction)
            return json_webhook_response(
                {"type": 7, "data": self._discord_message_payload(bot_response)},
                status_code=200,
            )

        if interaction_type == 5:
            custom_id = str(data.get("custom_id") or "")
            if not custom_id:
                return json_webhook_response({"error": "Missing modal custom_id"}, status_code=400)
            form_values = _extract_modal_form_values(data)
            interaction = BotInteraction(
                platform="discord",
                workspace_id=guild_id,
                channel_id=channel_id,
                user_id=user_id,
                action_id=custom_id,
                thread_id=thread_id,
                message_id=message_id,
                interaction_id=interaction_id,
                interaction_token=interaction_token or None,
                form_values=form_values,
            )
            if self.config.defer_agent_turns:
                self._spawn_interaction_followup(
                    interaction_token=interaction_token,
                    coro_factory=lambda: router.handle_interaction(interaction),
                )
                return json_webhook_response({"type": 5}, status_code=200)
            bot_response = await router.handle_interaction(interaction)
            return json_webhook_response(
                {"type": 4, "data": self._discord_message_payload(bot_response)},
                status_code=200,
            )

        return json_webhook_response(
            {"error": f"Unsupported Discord interaction type: {interaction_type!r}"},
            status_code=400,
        )

    async def edit_interaction_response(self, interaction_token: str, response: BotResponse) -> dict[str, Any]:
        """Edit the deferred ``@original`` interaction response via Discord webhook ``PATCH``."""
        if not interaction_token.strip():
            raise ValueError("interaction_token must not be blank")
        url = (
            f"{self._base_url}/webhooks/"
            f"{quote(self.config.application_id, safe='')}/"
            f"{quote(interaction_token, safe='')}/messages/@original"
        )
        return await self._request_json(
            "PATCH",
            url,
            headers={"content-type": "application/json"},
            body=encode_json_bytes(self._discord_message_payload(response)),
        )

    async def send_followup(self, interaction_token: str, response: BotResponse) -> dict[str, Any]:
        """Post an additional follow-up message for an interaction token."""
        if not interaction_token.strip():
            raise ValueError("interaction_token must not be blank")
        url = (
            f"{self._base_url}/webhooks/"
            f"{quote(self.config.application_id, safe='')}/"
            f"{quote(interaction_token, safe='')}"
        )
        return await self._request_json(
            "POST",
            url,
            headers={"content-type": "application/json"},
            body=encode_json_bytes(self._discord_message_payload(response)),
        )

    async def send_response(
        self,
        channel_id: str,
        response: BotResponse,
        *,
        thread_id: str | None = None,
    ) -> dict[str, Any]:
        """Deliver an outbound message to a Discord channel or thread via REST API."""
        if not self.config.bot_token:
            raise ValueError("DiscordBotConfig.bot_token is required to send channel responses")
        target_channel = (thread_id or response.thread_id or channel_id).strip()
        if not target_channel:
            raise ValueError("channel_id must not be blank")
        url = f"{self._base_url}/channels/{quote(target_channel, safe='')}/messages"
        return await self._request_json(
            "POST",
            url,
            headers={
                "authorization": f"Bot {self.config.bot_token}",
                "content-type": "application/json",
            },
            body=encode_json_bytes(self._discord_message_payload(response)),
        )

    async def run_dev_loop(self, router: BotRouter, *, stop_event: asyncio.Event | None = None) -> None:
        """Connect to Discord Gateway over WebSocket, maintain heartbeats, and dispatch messages."""
        if not self.config.bot_token:
            raise ValueError("DiscordBotConfig.bot_token is required for Gateway dev loop")

        gateway_data = await self._request_json(
            "GET",
            f"{self._base_url}/gateway/bot",
            headers={"authorization": f"Bot {self.config.bot_token}"},
        )
        gateway_url = str(gateway_data.get("url") or "").strip()
        if not gateway_url:
            raise BotError("Discord /gateway/bot response did not include a gateway URL", platform="discord")

        ws = await self._open_gateway_websocket(gateway_url)
        send_lock = asyncio.Lock()
        last_seq: int | None = None
        heartbeat_started = False

        async def _send_ws(frame: dict[str, Any]) -> None:
            encoded = encode_json(frame)
            async with send_lock:
                await ws.send(encoded)

        async def _heartbeat_loop(interval_s: float) -> None:
            await _send_ws({"op": 1, "d": last_seq})
            while True:
                await asyncio.sleep(interval_s)
                await _send_ws({"op": 1, "d": last_seq})

        try:
            async with TaskGroup() as tg:
                if stop_event is not None:

                    async def _watch_stop() -> None:
                        await stop_event.wait()
                        tg.cancel()

                    tg.start_soon(_watch_stop)

                async for raw_frame in _iter_ws_frames(ws):
                    if stop_event is not None and stop_event.is_set():
                        break
                    decoded = _decode_gateway_frame(raw_frame)
                    if decoded is None:
                        continue
                    seq = decoded.get("s")
                    if isinstance(seq, int):
                        last_seq = seq
                    op = decoded.get("op")
                    if op == 10:
                        hello_data = decoded.get("d")
                        interval_ms = (
                            hello_data.get("heartbeat_interval", 41250) if isinstance(hello_data, Mapping) else 41250
                        )
                        interval_s = max(float(interval_ms) / 1000.0, 0.01)
                        await _send_ws(
                            {
                                "op": 2,
                                "d": {
                                    "token": self.config.bot_token,
                                    "intents": self.config.gateway_intents,
                                    "properties": {
                                        "os": sys.platform,
                                        "browser": "vertebra",
                                        "device": "vertebra",
                                    },
                                },
                            }
                        )
                        if not heartbeat_started:
                            heartbeat_started = True
                            tg.start_soon(_heartbeat_loop, interval_s)
                            await asyncio.sleep(0)
                    elif op == 1:
                        await _send_ws({"op": 1, "d": last_seq})
                    elif op == 11:
                        continue
                    elif op == 0 and decoded.get("t") == "MESSAGE_CREATE":
                        event = decoded.get("d")
                        if isinstance(event, Mapping):
                            await self._handle_gateway_message(event, router)
                tg.cancel()
        finally:
            await shield_cleanup(close_websocket(ws))

    async def drain_pending(self) -> None:
        """Await all currently scheduled deferred interaction follow-up tasks."""
        await drain_background_tasks(self._background_tasks)

    async def aclose(self) -> None:
        """Cancel tracked deferred follow-up tasks and close owned HTTP resources."""
        await cancel_background_tasks(self._background_tasks)
        with self._client_lock:
            owned, self._owned_client = self._owned_client, None
        close_http_client(owned)

    def _record_event_id(self, event_id: str) -> bool:
        now = float(self._clock())
        ttl = max(self.config.timestamp_tolerance_s, 300.0)
        expired_cutoff = now - ttl
        with self._seen_events_lock:
            while self._seen_events:
                _, oldest_ts = next(iter(self._seen_events.items()))
                if oldest_ts < expired_cutoff:
                    self._seen_events.popitem(last=False)
                else:
                    break
            if event_id in self._seen_events:
                return True
            if len(self._seen_events) >= _MAX_SEEN_EVENT_IDS:
                self._seen_events.popitem(last=False)
            self._seen_events[event_id] = now
            return False

    def _discord_message_payload(self, response: BotResponse) -> dict[str, Any]:
        self._cache_interrupt_metadata(response)
        payload: dict[str, Any] = {
            "content": response.text[:2000],
        }
        components = build_discord_components(response)
        if components:
            payload["components"] = components
        elif response.replace_original:
            payload["components"] = []
        if response.ephemeral:
            payload["flags"] = 64
        return payload

    def _cache_interrupt_metadata(self, response: BotResponse) -> None:
        if (
            response.workflow_run_id
            and response.workflow_run_id.strip()
            and response.interrupt_id
            and response.interrupt_id.strip()
            and response.interrupt_schema is not None
        ):
            title, fields = _extract_modal_schema_fields(response.interrupt_schema)
            key = (response.workflow_run_id, response.interrupt_id)
            with self._interrupt_cache_lock:
                if key not in self._interrupt_cache and len(self._interrupt_cache) >= _MAX_INTERRUPT_CACHE:
                    self._interrupt_cache.pop(next(iter(self._interrupt_cache)))
                self._interrupt_cache[key] = (title, response.text, fields)

    def _build_modal_for_trigger(self, custom_id: str) -> dict[str, Any] | None:
        parts = custom_id.split(":")
        if len(parts) != 5 or not parts[3] or not parts[4]:
            return None
        run_id = unquote(parts[3])
        interrupt_id = unquote(parts[4])
        if not run_id.strip() or not interrupt_id.strip():
            return None
        with self._interrupt_cache_lock:
            cached = self._interrupt_cache.get((run_id, interrupt_id))
        if cached is not None:
            title, prompt, fields = cached
        else:
            title = "Provide Input"
            prompt = "Provide workflow input."
            fields = (("value", "Input", True),)
        return build_discord_modal(run_id, interrupt_id, title=title, prompt=prompt, fields=fields)

    def _spawn_interaction_followup(
        self,
        *,
        interaction_token: str,
        coro_factory: Callable[[], Awaitable[BotResponse]],
    ) -> None:
        async def _runner() -> None:
            try:
                bot_response = await coro_factory()
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("Discord deferred interaction turn failed")
                if interaction_token:
                    try:
                        await self.edit_interaction_response(
                            interaction_token,
                            BotResponse(text="Request failed. Please try again.", ephemeral=True),
                        )
                    except Exception:
                        logger.exception("Discord deferred error follow-up failed")
                return
            if interaction_token:
                try:
                    await self.edit_interaction_response(interaction_token, bot_response)
                except Exception:
                    logger.exception("Discord deferred follow-up PATCH failed")

        task = asyncio.create_task(_runner())
        self._background_tasks.add(task)
        task.add_done_callback(self._background_tasks.discard)

    async def _handle_gateway_message(self, event: Mapping[str, Any], router: BotRouter) -> None:
        author = event.get("author")
        if not isinstance(author, Mapping):
            return
        if author.get("bot") is True:
            return
        author_id = str(author.get("id") or "").strip()
        if not author_id or author_id == self.config.application_id:
            return
        channel_id = str(event.get("channel_id") or "").strip()
        if not channel_id:
            return

        guild_id = event.get("guild_id")
        is_dm = guild_id is None or not str(guild_id).strip()
        workspace_id = str(guild_id or "dm")
        thread_id = _extract_gateway_thread_id(event, channel_id)
        is_thread = thread_id is not None

        raw_content = str(event.get("content") or "")
        mention_plain = f"<@{self.config.application_id}>"
        mention_nick = f"<@!{self.config.application_id}>"
        mentions = event.get("mentions")
        mentioned_in_list = isinstance(mentions, Sequence) and any(
            isinstance(entry, Mapping) and str(entry.get("id") or "") == self.config.application_id
            for entry in mentions
        )
        is_mentioned = mention_plain in raw_content or mention_nick in raw_content or mentioned_in_list

        if not (is_dm or is_thread or is_mentioned):
            return

        cleaned_text = raw_content.replace(mention_nick, "").replace(mention_plain, "").strip()
        if not cleaned_text:
            return

        msg = BotMessage(
            platform="discord",
            workspace_id=workspace_id,
            channel_id=channel_id,
            user_id=author_id,
            text=cleaned_text,
            thread_id=thread_id,
            message_id=str(event.get("id") or "") or None,
            metadata={"gateway_event": "MESSAGE_CREATE"},
        )
        bot_response = await router.handle_message(msg)
        await self.send_response(channel_id, bot_response, thread_id=thread_id)

    async def _open_gateway_websocket(self, gateway_url: str) -> Any:
        if self._ws_factory is not None:
            conn = self._ws_factory(gateway_url)
            if inspect.isawaitable(conn):
                conn = await conn
            return conn
        ws_mod = ensure_module("websockets", package="websockets")
        connect_url = gateway_url if "?" in gateway_url else f"{gateway_url.rstrip('/')}/?v=10&encoding=json"
        return await ws_mod.connect(connect_url)

    async def _request_json(
        self,
        method: str,
        url: str,
        *,
        headers: Mapping[str, str] | None = None,
        body: bytes | None = None,
    ) -> dict[str, Any]:
        resp = await self._client.request(
            method,
            url,
            headers=headers,
            body=body,
            timeout_s=self.config.request_timeout_s,
        )
        if resp.status >= 400:
            detail = resp.content.decode("utf-8", errors="replace").strip()
            msg = f"Discord API {method} {url} failed with status {resp.status}"
            if detail:
                msg = f"{msg}: {detail}"
            raise BotError(msg, status_code=resp.status, platform="discord")
        if not resp.content:
            return {}
        decoded = decode_json(resp.content)
        return dict(decoded) if isinstance(decoded, Mapping) else {"result": decoded}


def _validate_discord_custom_id(custom_id: str) -> str:
    if len(custom_id) > 100:
        msg = f"Discord component custom_id exceeds 100 characters ({len(custom_id)})"
        raise ValueError(msg)
    return custom_id


def _extract_discord_user_id(payload: Mapping[str, Any]) -> str:
    member = payload.get("member")
    if isinstance(member, Mapping):
        member_user = member.get("user")
        if isinstance(member_user, Mapping):
            member_user_id = str(member_user.get("id") or "").strip()
            if member_user_id:
                return member_user_id
    user = payload.get("user")
    if isinstance(user, Mapping):
        return str(user.get("id") or "").strip()
    return ""


def _extract_interaction_thread_id(payload: Mapping[str, Any], channel_id: str) -> str | None:
    channel = payload.get("channel")
    if isinstance(channel, Mapping) and channel.get("type") in _DISCORD_THREAD_CHANNEL_TYPES:
        return channel_id or None
    return None


def _extract_gateway_thread_id(event: Mapping[str, Any], channel_id: str) -> str | None:
    thread = event.get("thread")
    if isinstance(thread, Mapping):
        resolved = str(thread.get("id") or channel_id).strip()
        return resolved or None
    if event.get("channel_type") in _DISCORD_THREAD_CHANNEL_TYPES:
        return channel_id or None
    return None


def _extract_slash_command_text(data: Mapping[str, Any]) -> str:
    flat_options = _flatten_command_options(data.get("options"))
    for preferred_name in ("prompt", "message", "query"):
        for opt in flat_options:
            if str(opt.get("name") or "").lower() == preferred_name:
                val = opt.get("value")
                if val is not None and str(val).strip():
                    return str(val).strip()
    parts = [
        str(opt["value"]).strip() for opt in flat_options if opt.get("value") is not None and str(opt["value"]).strip()
    ]
    if parts:
        return " ".join(parts)
    return str(data.get("name") or "").strip()


def _flatten_command_options(raw_options: Any) -> list[Mapping[str, Any]]:
    if not isinstance(raw_options, Sequence) or isinstance(raw_options, (str, bytes)):
        return []
    collected: list[Mapping[str, Any]] = []
    for option in raw_options:
        if not isinstance(option, Mapping):
            continue
        nested = option.get("options")
        if isinstance(nested, Sequence) and not isinstance(nested, (str, bytes)):
            collected.extend(_flatten_command_options(nested))
        else:
            collected.append(option)
    return collected


def _extract_component_value(data: Mapping[str, Any]) -> str:
    values = data.get("values")
    if isinstance(values, Sequence) and not isinstance(values, (str, bytes)) and values:
        return ",".join(str(item) for item in values)
    return ""


def _extract_modal_form_values(data: Mapping[str, Any]) -> dict[str, Any]:
    form_values: dict[str, Any] = {}
    rows = data.get("components")
    if not isinstance(rows, Sequence) or isinstance(rows, (str, bytes)):
        return form_values
    for row in rows:
        if not isinstance(row, Mapping):
            continue
        nested = row.get("components")
        if isinstance(nested, Sequence) and not isinstance(nested, (str, bytes)):
            for comp in nested:
                if isinstance(comp, Mapping) and comp.get("type") == 4:
                    field_id = comp.get("custom_id")
                    if isinstance(field_id, str) and field_id:
                        form_values[field_id] = comp.get("value", "")
        elif row.get("type") == 4:
            field_id = row.get("custom_id")
            if isinstance(field_id, str) and field_id:
                form_values[field_id] = row.get("value", "")
    return form_values


def _extract_modal_schema_fields(
    schema: Mapping[str, Any],
) -> tuple[str, tuple[tuple[str, str, bool], ...]]:
    resolved: Mapping[str, Any] = schema
    visited: set[str] = set()
    for _ in range(5):
        ref = resolved.get("$ref")
        if not isinstance(ref, str) or ref in visited:
            break
        visited.add(ref)
        target: Any = None
        if ref.startswith("#/$defs/"):
            defs = schema.get("$defs")
            if isinstance(defs, Mapping):
                target = defs.get(ref.removeprefix("#/$defs/"))
        elif ref.startswith("#/definitions/"):
            defs = schema.get("definitions")
            if isinstance(defs, Mapping):
                target = defs.get(ref.removeprefix("#/definitions/"))
        if isinstance(target, Mapping):
            resolved = target
        else:
            break

    title = str(resolved.get("title") or schema.get("title") or "Provide Input")
    properties = resolved.get("properties")
    if not isinstance(properties, Mapping) or not properties:
        return title, (("value", "Input", True),)

    raw_required = resolved.get("required")
    required_set = (
        {str(item) for item in raw_required}
        if isinstance(raw_required, Sequence) and not isinstance(raw_required, (str, bytes))
        else set()
    )
    fields: list[tuple[str, str, bool]] = []
    for field_name, prop_schema in properties.items():
        if len(fields) >= 5:
            break
        prop_title = prop_schema.get("title") if isinstance(prop_schema, Mapping) else None
        label = str(prop_title or field_name)[:45]
        fields.append((str(field_name)[:100], label, str(field_name) in required_set))
    return title, tuple(fields) if fields else (("value", "Input", True),)


def _decode_gateway_frame(raw_frame: Any) -> Mapping[str, Any] | None:
    if isinstance(raw_frame, Mapping):
        return raw_frame
    if isinstance(raw_frame, (str, bytes, bytearray)):
        try:
            decoded = decode_json(raw_frame)
        except (msgspec.DecodeError, TypeError, ValueError):
            return None
        return decoded if isinstance(decoded, Mapping) else None
    return None


async def _iter_ws_frames(ws: Any) -> AsyncIterator[Any]:
    if hasattr(ws, "__aiter__"):
        async for frame in ws:
            yield frame
        return
    while True:
        frame = await ws.recv()
        if frame is None:
            break
        yield frame
