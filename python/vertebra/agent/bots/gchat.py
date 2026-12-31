"""Native Google Chat bot adapter with JWKS Bearer verification, Card v2 HITL, and ADC replies."""

import asyncio
import re
import threading
import time
from collections import OrderedDict
from collections.abc import Callable, Mapping, Sequence
from typing import Any, Final, Literal

import msgspec

from vertebra.agent.bots._http import (
    close_http_client,
    header_value,
    json_webhook_response,
    validate_no_redirect_client,
)
from vertebra.agent.bots.router import BotRouter
from vertebra.agent.bots.types import (
    BotActionButton,
    BotError,
    BotInteraction,
    BotMessage,
    BotResponse,
    BotWebhookResponse,
    encode_hitl_action_id,
)
from vertebra.agent.core.validation import is_googleapis_https_url, require_positive_finite, require_positive_int
from vertebra.framework.exceptions import NotAuthorizedException
from vertebra.framework.security import JWKSConfig, JWKSUnavailableError, JWKSVerifier
from vertebra.storage import AsyncGcpTokenCache
from vertebra.utils.http_client import AsyncHttpClient, AsyncHttpRequester
from vertebra.utils.serializers import decode_json, encode_json_bytes

__all__ = (
    "GOOGLE_CHAT_API_BASE_URL",
    "GOOGLE_CHAT_BOT_SCOPE",
    "GOOGLE_CHAT_ISSUER",
    "GOOGLE_CHAT_JWKS_URL",
    "GoogleChatBotAdapter",
    "GoogleChatBotConfig",
    "build_gchat_card_v2",
    "build_gchat_message",
)

GOOGLE_CHAT_JWKS_URL: Final[str] = "https://www.googleapis.com/service_accounts/v1/jwk/chat@system.gserviceaccount.com"
GOOGLE_CHAT_ISSUER: Final[str] = "chat@system.gserviceaccount.com"
GOOGLE_CHAT_API_BASE_URL: Final[str] = "https://chat.googleapis.com/v1"
GOOGLE_CHAT_BOT_SCOPE: Final[str] = "https://www.googleapis.com/auth/chat.bot"

_GCHAT_SPACE_PATH_RE: Final[re.Pattern[str]] = re.compile(r"spaces/[A-Za-z0-9_-]+")
_MAX_SEEN_EVENT_IDS: Final[int] = 4096
_REPLAY_DEDUP_TTL_S: Final[float] = 3600.0


class GoogleChatBotConfig(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Configuration for Google Chat webhook verification and API replies."""

    audience: str
    """Expected JWT audience matching the configured Chat app endpoint URL or project number."""
    webhook_path: str = "/agent/bots/gchat"
    """HTTP webhook mount path beginning with a forward slash."""
    jwks_url: str = GOOGLE_CHAT_JWKS_URL
    """Google Chat JWKS endpoint URL used to verify bearer JWTs."""
    issuer: str = GOOGLE_CHAT_ISSUER
    """Expected JWT issuer claim for Google Chat requests."""
    api_base_url: str = GOOGLE_CHAT_API_BASE_URL
    """Base URL for outbound Google Chat REST API requests."""
    scopes: tuple[str, ...] = (GOOGLE_CHAT_BOT_SCOPE,)
    """OAuth scopes requested when acquiring ambient Google Cloud credentials."""
    request_timeout_s: float = 15.0
    """Outbound HTTP request timeout in seconds."""
    max_body_bytes: int = 1_048_576
    """Maximum permitted inbound webhook payload size in bytes."""
    allow_loopback_http: bool = False
    """Permit plain HTTP loopback JWKS URLs during local testing."""
    welcome_message: str = "Hello, mention me or send a message to start."
    """Default greeting returned when the bot is added to a Google Chat space."""

    def __post_init__(self) -> None:
        """Validate audience, webhook path prefix, timeout, and payload limit."""
        if not self.audience.strip():
            raise ValueError("GoogleChatBotConfig.audience must not be blank")
        if not self.webhook_path.startswith("/"):
            raise ValueError("GoogleChatBotConfig.webhook_path must start with '/'")
        require_positive_finite(self.request_timeout_s, "GoogleChatBotConfig.request_timeout_s")
        require_positive_int(self.max_body_bytes, "GoogleChatBotConfig.max_body_bytes")


def build_gchat_card_v2(response: BotResponse) -> dict[str, Any]:
    """Build a Google Chat Card v2 payload with text, optional form inputs, and action buttons."""
    widgets: list[dict[str, Any]] = [{"textParagraph": {"text": response.text}}]
    has_form_inputs = False
    if response.workflow_run_id and response.interrupt_id and isinstance(response.interrupt_schema, Mapping):
        raw_properties = response.interrupt_schema.get("properties")
        if isinstance(raw_properties, Mapping):
            for prop_name, prop_schema in raw_properties.items():
                if _is_scalar_schema(prop_schema):
                    widgets.append(_build_text_input_widget(str(prop_name), prop_schema))
                    has_form_inputs = True

    buttons = [_build_button_widget(btn) for btn in response.actions]
    if not buttons and has_form_inputs and response.workflow_run_id and response.interrupt_id:
        submit_action_id = encode_hitl_action_id("workflow_resume", response.workflow_run_id, response.interrupt_id)
        buttons.append(
            _build_button_widget(
                BotActionButton(
                    action_id=submit_action_id,
                    label="Submit",
                    value="submit",
                    style="primary",
                    kind="workflow_resume",
                )
            )
        )
    if buttons:
        widgets.append({"buttonList": {"buttons": buttons}})

    if response.confirmation_token:
        card_id = f"vtb-confirm-{response.confirmation_token}"
        title = "Confirmation Required"
    elif response.workflow_run_id and response.interrupt_id:
        card_id = f"vtb-workflow-{response.workflow_run_id}-{response.interrupt_id}"
        title = "Input Required"
    else:
        card_id = "vtb-response-card"
        title = "Vertebra"

    header: dict[str, Any] = {"title": title}
    subtitle = response.metadata.get("tool_name") or response.workflow_run_id
    if isinstance(subtitle, str) and subtitle.strip():
        header["subtitle"] = subtitle.strip()

    return {
        "cardId": card_id,
        "card": {
            "header": header,
            "sections": [{"widgets": widgets}],
        },
    }


def build_gchat_message(response: BotResponse) -> dict[str, Any]:
    """Build a Google Chat message JSON payload from a ``BotResponse``."""
    payload: dict[str, Any] = {"text": response.text}
    if response.actions or response.interrupt_id:
        payload["cardsV2"] = [build_gchat_card_v2(response)]
    if response.thread_id:
        payload["thread"] = {"name": response.thread_id}
    return payload


class GoogleChatBotAdapter:
    """Native Google Chat webhook adapter with JWKS Bearer verification, Card v2 HITL, and ADC replies."""

    def __init__(
        self,
        config: GoogleChatBotConfig,
        *,
        verifier: JWKSVerifier | None = None,
        client: AsyncHttpClient | AsyncHttpRequester | None = None,
        token_cache: Any = None,
        clock: Callable[[], float] = time.time,
    ) -> None:
        validate_no_redirect_client(client, "GoogleChatBotAdapter")
        self._config = config
        self._verifier: JWKSVerifier | None = verifier
        self._owns_verifier: bool = verifier is None
        self._client: AsyncHttpClient | AsyncHttpRequester | None = client
        self._owns_client: bool = client is None
        self._token_cache: Any = token_cache
        self._ambient_token_cache: bool = token_cache is None
        self._clock: Callable[[], float] = clock
        self._seen_events: OrderedDict[str, float] = OrderedDict()
        self._seen_events_lock = threading.Lock()
        self._init_lock = threading.Lock()

    @property
    def config(self) -> GoogleChatBotConfig:
        """Return the adapter's Google Chat bot configuration."""
        return self._config

    @property
    def platform(self) -> Literal["gchat"]:
        """Return the Google Chat platform identifier."""
        return "gchat"

    @property
    def webhook_path(self) -> str:
        """Return the mounted HTTP webhook path."""
        return self._config.webhook_path

    @property
    def auth_mode(self) -> str:
        """Return the inbound request authentication mechanism name."""
        return "jwks-bearer"

    @property
    def dev_loop_supported(self) -> bool:
        """Return False because Google Chat delivers events exclusively via HTTP webhooks."""
        return False

    async def verify_request(self, headers: Mapping[str, str], body: bytes) -> bool:
        """Verify the inbound Google Chat Authorization Bearer JWT."""
        _ = body
        return await self._verify_principal(headers) is not None

    async def handle_webhook(self, headers: Mapping[str, str], body: bytes, router: BotRouter) -> BotWebhookResponse:
        """Verify, parse, and dispatch an inbound Google Chat event through ``router``."""
        if len(body) > self._config.max_body_bytes:
            return json_webhook_response({"error": "Payload too large"}, status_code=413)
        principal = await self._verify_principal(headers)
        if principal is None:
            return json_webhook_response({"error": "Unauthorized"}, status_code=401)
        try:
            payload = decode_json(body)
        except (msgspec.MsgspecError, ValueError, TypeError):
            return json_webhook_response({"error": "Invalid JSON payload"}, status_code=400)
        if not isinstance(payload, Mapping):
            return json_webhook_response({"error": "Webhook payload must be a JSON object"}, status_code=400)

        event_type = str(payload.get("type") or "")
        raw_message = payload.get("message")
        message_payload = raw_message if isinstance(raw_message, Mapping) else {}
        message_id = str(message_payload.get("name") or "") or None

        dedup_keys: list[str] = []
        claims = getattr(principal, "claims", None)
        if isinstance(claims, Mapping):
            raw_jti = claims.get("jti")
            if isinstance(raw_jti, str) and raw_jti.strip():
                dedup_keys.append(f"jti:{raw_jti.strip()}")
        raw_event_id = payload.get("eventId") or payload.get("event_id")
        if isinstance(raw_event_id, str) and raw_event_id.strip():
            dedup_keys.append(f"event:{raw_event_id.strip()}")
        if event_type in ("MESSAGE", "APP_COMMAND") and message_id:
            dedup_keys.append(f"msg:{message_id}")
        if dedup_keys and self._record_event_ids(dedup_keys):
            return json_webhook_response({"ok": True, "duplicate": True}, status_code=200)

        if event_type == "ADDED_TO_SPACE":
            return json_webhook_response({"text": self._config.welcome_message}, status_code=200)
        if event_type == "REMOVED_FROM_SPACE":
            return BotWebhookResponse(status_code=200, body=b"{}")

        raw_space = payload.get("space")
        space_payload = raw_space if isinstance(raw_space, Mapping) else {}
        space_name = str(space_payload.get("name") or "")

        raw_user = payload.get("user")
        user_payload = raw_user if isinstance(raw_user, Mapping) else {}
        user_name = str(user_payload.get("name") or "")

        raw_thread = message_payload.get("thread")
        thread_payload = raw_thread if isinstance(raw_thread, Mapping) else {}
        thread_name = str(thread_payload.get("name") or "") or None

        if event_type == "MESSAGE":
            if not space_name.strip() or not user_name.strip():
                return json_webhook_response({"error": "Missing Google Chat space or user"}, status_code=400)
            bot_message = BotMessage(
                platform="gchat",
                workspace_id=space_name,
                channel_id=space_name,
                user_id=user_name,
                text=_extract_message_text(message_payload),
                thread_id=thread_name,
                message_id=message_id,
            )
            bot_response = await router.handle_message(bot_message)
            return json_webhook_response(build_gchat_message(bot_response), status_code=200)

        if event_type == "APP_COMMAND":
            if not space_name.strip() or not user_name.strip():
                return json_webhook_response({"error": "Missing Google Chat space or user"}, status_code=400)
            raw_cmd_meta = payload.get("appCommandMetadata")
            cmd_meta = raw_cmd_meta if isinstance(raw_cmd_meta, Mapping) else {}
            command_id = cmd_meta.get("appCommandId")
            bot_message = BotMessage(
                platform="gchat",
                workspace_id=space_name,
                channel_id=space_name,
                user_id=user_name,
                text=_extract_message_text(message_payload),
                thread_id=thread_name,
                message_id=message_id,
                metadata={"app_command_id": command_id},
            )
            bot_response = await router.handle_message(bot_message)
            return json_webhook_response(build_gchat_message(bot_response), status_code=200)

        if event_type == "CARD_CLICKED":
            if not space_name.strip() or not user_name.strip():
                return json_webhook_response({"error": "Missing Google Chat space or user"}, status_code=400)
            raw_action = payload.get("action")
            action_payload = raw_action if isinstance(raw_action, Mapping) else {}
            action_id = str(action_payload.get("actionMethodName") or "")
            params = _extract_action_parameters(action_payload)
            form_values = _extract_form_inputs(payload)
            interaction = BotInteraction(
                platform="gchat",
                workspace_id=space_name,
                channel_id=space_name,
                user_id=user_name,
                action_id=action_id,
                value=params.get("value", ""),
                thread_id=thread_name,
                message_id=message_id,
                form_values=form_values,
                reason=params.get("reason"),
                metadata={"parameters": params} if params else {},
            )
            bot_response = await router.handle_interaction(interaction)
            reply_payload = build_gchat_message(bot_response)
            reply_payload["actionResponse"] = {
                "type": "UPDATE_MESSAGE" if bot_response.replace_original else "NEW_MESSAGE",
            }
            return json_webhook_response(reply_payload, status_code=200)

        return BotWebhookResponse(status_code=200, body=b"{}")

    async def send_response(
        self,
        channel_id: str,
        response: BotResponse,
        *,
        thread_id: str | None = None,
    ) -> dict[str, Any]:
        """Deliver an outbound message or Card v2 payload to a Google Chat space."""
        space = _normalize_space_path(channel_id)
        effective_thread_id = thread_id if thread_id is not None else response.thread_id
        url = f"{self._config.api_base_url.rstrip('/')}/{space}/messages"
        if effective_thread_id:
            url = f"{url}?messageReplyOption=REPLY_MESSAGE_FALLBACK_TO_NEW_THREAD"

        if self._ambient_token_cache and not is_googleapis_https_url(url):
            raise BotError(
                "Refusing to send ambient Google Cloud credentials to non-googleapis endpoint",
                platform="gchat",
            )

        token = await self._get_token_cache().get_token()
        headers: dict[str, str] = {
            "authorization": f"Bearer {token.access_token}",
            "content-type": "application/json",
        }
        quota_project_id = getattr(token, "quota_project_id", None)
        if quota_project_id:
            headers["x-goog-user-project"] = str(quota_project_id)

        outbound = (
            msgspec.structs.replace(response, thread_id=effective_thread_id)
            if effective_thread_id != response.thread_id
            else response
        )
        body_bytes = encode_json_bytes(build_gchat_message(outbound))
        http_response = await self._get_client().request(
            "POST",
            url,
            headers=headers,
            body=body_bytes,
            timeout_s=self._config.request_timeout_s,
        )
        if http_response.status < 200 or http_response.status >= 300:
            raise BotError(
                f"Google Chat API returned HTTP {http_response.status}",
                platform="gchat",
                status_code=http_response.status,
            )
        if not http_response.content:
            return {}
        decoded = decode_json(http_response.content)
        if isinstance(decoded, Mapping):
            return dict(decoded)
        return {"data": decoded}

    async def run_dev_loop(self, router: BotRouter, *, stop_event: asyncio.Event | None = None) -> None:
        """Raise ``NotImplementedError`` because Google Chat only supports HTTP webhooks."""
        _ = (router, stop_event)
        raise NotImplementedError(
            "Google Chat uses HTTP webhooks and does not provide a Socket Mode or Gateway dev loop"
        )

    async def aclose(self) -> None:
        """Close any internally owned JWKS verifier and HTTP client."""
        with self._init_lock:
            verifier = self._verifier if self._owns_verifier else None
            if verifier is not None:
                self._verifier = None
            client = self._client if self._owns_client else None
            if client is not None:
                self._client = None
        try:
            if verifier is not None:
                await verifier.aclose()
        finally:
            close_http_client(client)

    async def _verify_principal(self, headers: Mapping[str, str]) -> Any | None:
        auth_header = header_value(headers, "authorization")
        if auth_header is None:
            return None
        try:
            return await self._get_verifier().verify_header(auth_header)
        except (ValueError, JWKSUnavailableError, NotAuthorizedException):
            return None

    def _record_event_ids(self, event_ids: Sequence[str]) -> bool:
        now = float(self._clock())
        expired_cutoff = now - _REPLAY_DEDUP_TTL_S
        with self._seen_events_lock:
            while self._seen_events:
                _, oldest_ts = next(iter(self._seen_events.items()))
                if oldest_ts < expired_cutoff:
                    self._seen_events.popitem(last=False)
                else:
                    break
            if any(event_id in self._seen_events for event_id in event_ids):
                return True
            for event_id in event_ids:
                if len(self._seen_events) >= _MAX_SEEN_EVENT_IDS:
                    self._seen_events.popitem(last=False)
                self._seen_events[event_id] = now
            return False

    def _get_verifier(self) -> JWKSVerifier:
        verifier = self._verifier
        if verifier is not None:
            return verifier
        with self._init_lock:
            if self._verifier is None:
                jwks_config = JWKSConfig(
                    jwks_url=self._config.jwks_url,
                    issuer=self._config.issuer,
                    audience=self._config.audience,
                    algorithms=("RS256",),
                    request_timeout_seconds=self._config.request_timeout_s,
                    allow_loopback_http=self._config.allow_loopback_http,
                    max_lifetime_seconds=int(_REPLAY_DEDUP_TTL_S),
                    subject_required=False,
                )
                self._verifier = JWKSVerifier(jwks_config)
            return self._verifier

    def _get_client(self) -> AsyncHttpClient | AsyncHttpRequester:
        client = self._client
        if client is not None:
            return client
        with self._init_lock:
            if self._client is None:
                self._client = AsyncHttpClient(
                    follow_redirects=False,
                    timeout_s=self._config.request_timeout_s,
                )
            return self._client

    def _get_token_cache(self) -> Any:
        token_cache = self._token_cache
        if token_cache is not None:
            return token_cache
        with self._init_lock:
            if self._token_cache is None:
                self._token_cache = AsyncGcpTokenCache(None, self._config.scopes)
            return self._token_cache


def _is_scalar_schema(prop_schema: Any) -> bool:
    if not isinstance(prop_schema, Mapping):
        return False
    schema_type = prop_schema.get("type")
    if schema_type in ("object", "array"):
        return False
    if isinstance(schema_type, list):
        non_null = [entry for entry in schema_type if entry != "null"]
        return bool(non_null) and all(entry in ("string", "integer", "number", "boolean") for entry in non_null)
    return schema_type in (None, "string", "integer", "number", "boolean")


def _build_text_input_widget(field_name: str, prop_schema: Mapping[str, Any]) -> dict[str, Any]:
    text_input: dict[str, Any] = {
        "name": field_name,
        "label": str(prop_schema.get("title") or field_name),
        "type": "SINGLE_LINE",
    }
    description = prop_schema.get("description")
    if isinstance(description, str) and description.strip():
        text_input["hintText"] = description.strip()
    default_value = prop_schema.get("default")
    if isinstance(default_value, (str, int, float, bool)):
        text_input["value"] = str(default_value)
    return {"textInput": text_input}


def _build_button_widget(button: BotActionButton) -> dict[str, Any]:
    return {
        "text": button.label,
        "onClick": {
            "action": {
                "function": button.action_id,
                "parameters": [{"key": "value", "value": button.value}],
            }
        },
    }


def _extract_action_parameters(action: Mapping[str, Any]) -> dict[str, str]:
    raw_params = action.get("parameters")
    params: dict[str, str] = {}
    if not isinstance(raw_params, list):
        return params
    for entry in raw_params:
        if not isinstance(entry, Mapping):
            continue
        key = entry.get("key")
        if key is None:
            continue
        value = entry.get("value")
        params[str(key)] = "" if value is None else str(value)
    return params


def _extract_form_inputs(payload: Mapping[str, Any]) -> dict[str, Any]:
    common = payload.get("common")
    if not isinstance(common, Mapping):
        return {}
    raw_inputs = common.get("formInputs")
    if not isinstance(raw_inputs, Mapping):
        return {}
    form_values: dict[str, Any] = {}
    for field_name, widget_value in raw_inputs.items():
        if not isinstance(widget_value, Mapping):
            continue
        string_inputs = widget_value.get("stringInputs")
        if not isinstance(string_inputs, Mapping):
            continue
        raw_value = string_inputs.get("value")
        if isinstance(raw_value, list):
            if len(raw_value) == 1:
                form_values[str(field_name)] = raw_value[0]
            elif len(raw_value) > 1:
                form_values[str(field_name)] = list(raw_value)
        elif raw_value is not None:
            form_values[str(field_name)] = raw_value
    return form_values


def _extract_message_text(message_payload: Mapping[str, Any]) -> str:
    argument_text = message_payload.get("argumentText")
    raw_text = argument_text if argument_text not in (None, "") else message_payload.get("text")
    return str(raw_text or "").strip()


def _normalize_space_path(channel_id: str) -> str:
    normalized = channel_id.strip().lstrip("/")
    if not normalized:
        raise ValueError("Google Chat channel_id must not be blank")
    candidate = normalized if normalized.startswith("spaces/") else f"spaces/{normalized}"
    if _GCHAT_SPACE_PATH_RE.fullmatch(candidate) is None:
        msg = f"Invalid Google Chat space path: {channel_id!r}"
        raise ValueError(msg)
    return candidate
