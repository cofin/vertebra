"""Inertia v3 transient per-request state, session PRG persistence, and signed sessionless flash cookies."""

from __future__ import annotations

import base64
import hashlib
import hmac
import inspect
import logging
from collections.abc import Mapping, MutableMapping
from typing import Any, Final, Literal

import msgspec

from vertebra.framework.security._surface import _find_cookie
from vertebra.utils.serializers import decode_json, encode_json_bytes

__all__ = (
    "MAX_SESSION_FLASH_MESSAGES",
    "InertiaTransientState",
    "RedirectStatePersistence",
    "_pop_clear_flash_cookie",
    "_pop_staged_flash_cookie",
    "clear_history",
    "consume_inertia_state",
    "error",
    "flash",
    "persist_transient_state_for_redirect",
    "share",
)

MAX_SESSION_FLASH_MESSAGES: Final[int] = 20

logger = logging.getLogger("vertebra.inertia.state")


class InertiaTransientState(msgspec.Struct, gc=False):
    """Per-request Inertia state accumulated via ``share``, ``flash``, ``error``, and ``clear_history``."""

    shared: dict[str, Any] = msgspec.field(default_factory=dict)
    """Shared props queued for the current Inertia response or next PRG redirect."""
    flash: dict[str, list[str]] = msgspec.field(default_factory=dict)
    """Categorized flash messages queued for the current response or next PRG redirect."""
    errors: dict[str, str] = msgspec.field(default_factory=dict)
    """Validation error messages keyed by field name."""
    clear_history: bool = False
    """Whether the next rendered Inertia page should instruct the client to clear browser history."""


class RedirectStatePersistence(msgspec.Struct, frozen=True, gc=False):
    """Result summary produced when persisting transient Inertia state across a redirect."""

    persisted: bool = False
    """True when at least one piece of transient state was persisted into session or cookie storage."""
    mode: Literal["none", "session", "cookie"] = "none"
    """Storage backend used for redirect persistence (``session``, ``cookie``, or ``none``)."""
    dropped_keys: tuple[str, ...] = ()
    """Keys omitted during persistence because their values were async callables or exceeded cookie limits."""
    truncated_flash_count: int = 0
    """Number of oldest flash entries evicted to stay within the session or cookie size bound."""
    set_cookie_header: str | None = None
    """Formatted ``Set-Cookie`` header value staged for sessionless cookie PRG transport, if any."""


def share(request: Any, key: str, value: Any) -> bool:
    """Attach a shared prop to the current request's Inertia transient state."""
    transient = _get_or_create_transient_state(request)
    if transient is None:
        return False
    transient.shared[key] = value
    return True


def flash(request: Any, message: str, category: str = "info") -> bool:
    """Append a categorized flash message to the current request's Inertia transient state."""
    transient = _get_or_create_transient_state(request)
    if transient is None:
        return False
    if category == "error" and message in transient.flash.get("error", ()):
        return True
    bucket = transient.flash.setdefault(category, [])
    bucket.append(message)
    _trim_flash_dict_in_place(transient.flash, MAX_SESSION_FLASH_MESSAGES)
    return True


def error(request: Any, key: str, message: str) -> bool:
    """Record a field validation error on the current request's Inertia transient state."""
    transient = _get_or_create_transient_state(request)
    if transient is None:
        return False
    transient.errors[key] = message
    return True


def clear_history(request: Any) -> None:
    """Mark the current or next PRG Inertia response to clear client-side history state."""
    transient = _get_or_create_transient_state(request)
    if transient is not None:
        transient.clear_history = True


def persist_transient_state_for_redirect(request: Any, *, config: Any = None) -> RedirectStatePersistence:
    """Persist pending transient Inertia state to session storage or a signed sessionless PRG cookie."""
    req_state = _get_mutable_request_state(request)
    if req_state is None:
        return RedirectStatePersistence()

    cached = req_state.get(_PERSISTED_REDIRECT_KEY)
    if isinstance(cached, RedirectStatePersistence):
        return cached

    transient = req_state.get(_INERTIA_STATE_KEY)
    if not isinstance(transient, InertiaTransientState) or not _has_transient_content(transient):
        return RedirectStatePersistence()

    session = req_state.get("session")
    if isinstance(session, MutableMapping):
        result = _persist_to_session(session, transient)
        req_state.pop(_INERTIA_STATE_KEY, None)
        req_state[_PERSISTED_REDIRECT_KEY] = result
        return result

    if config is not None and getattr(config, "sessionless", False) and getattr(config, "flash_secret", None):
        result = _persist_to_signed_cookie(req_state, transient, config)
        req_state.pop(_INERTIA_STATE_KEY, None)
        req_state[_PERSISTED_REDIRECT_KEY] = result
        return result

    return RedirectStatePersistence()


def consume_inertia_state(
    request: Any,
    *,
    config: Any = None,
) -> tuple[dict[str, Any], dict[str, list[str]], dict[str, str], bool]:
    """Consume persisted PRG state and current-request transient state into ``(shared, flash, errors, clear_history)``."""
    shared: dict[str, Any] = {}
    flash_entries: list[tuple[str, str]] = []
    errors: dict[str, str] = {}
    should_clear_history = False

    req_state = _get_mutable_request_state(request)

    if req_state is not None:
        session = req_state.get("session")
        if isinstance(session, MutableMapping):
            raw_shared = session.pop(_SESSION_SHARED_KEY, None)
            if isinstance(raw_shared, Mapping):
                shared.update(raw_shared)

            raw_messages = session.pop(_SESSION_MESSAGES_KEY, None)
            flash_entries.extend(_unpack_flash_entries(raw_messages))

            raw_errors = session.pop(_SESSION_ERRORS_KEY, None)
            if isinstance(raw_errors, Mapping):
                for err_k, err_v in raw_errors.items():
                    errors[str(err_k)] = str(err_v)

            raw_clear = session.pop(_SESSION_CLEAR_HISTORY_KEY, None)
            if raw_clear:
                should_clear_history = True

    if config is not None and getattr(config, "sessionless", False) and getattr(config, "flash_secret", None):
        cookie_name = str(getattr(config, "flash_cookie_name", "inertia_flash"))
        raw_cookie = _extract_request_cookie(request, cookie_name)
        if raw_cookie is not None:
            if req_state is not None:
                req_state[_CLEAR_FLASH_COOKIE_KEY] = _build_clear_flash_cookie(config)
            decoded = _decode_and_verify_flash_cookie(raw_cookie, config.flash_secret)
            if decoded is not None:
                c_shared = decoded.get("shared")
                if isinstance(c_shared, Mapping):
                    shared.update(c_shared)
                flash_entries.extend(_unpack_flash_entries(decoded.get("flash")))
                c_errors = decoded.get("errors")
                if isinstance(c_errors, Mapping):
                    for err_k, err_v in c_errors.items():
                        errors[str(err_k)] = str(err_v)
                if decoded.get("clear_history"):
                    should_clear_history = True

    if req_state is not None:
        transient = req_state.pop(_INERTIA_STATE_KEY, None)
        if isinstance(transient, InertiaTransientState):
            if transient.shared:
                shared.update(transient.shared)
            for category, messages in transient.flash.items():
                flash_entries.extend((category, msg) for msg in messages)
            if transient.errors:
                errors.update(transient.errors)
            if transient.clear_history:
                should_clear_history = True

    deduped_entries, _ = _dedupe_and_cap_flash_entries(flash_entries, MAX_SESSION_FLASH_MESSAGES)
    flash_by_category: dict[str, list[str]] = {}
    for category, msg in deduped_entries:
        flash_by_category.setdefault(category, []).append(msg)

    return shared, flash_by_category, errors, should_clear_history


_INERTIA_STATE_KEY: Final[str] = "_inertia_state"
_PERSISTED_REDIRECT_KEY: Final[str] = "_inertia_persisted_redirect_state"
_STAGED_FLASH_COOKIE_KEY: Final[str] = "_inertia_staged_flash_cookie"
_CLEAR_FLASH_COOKIE_KEY: Final[str] = "_inertia_clear_flash_cookie"
_SESSION_SHARED_KEY: Final[str] = "_shared"
_SESSION_MESSAGES_KEY: Final[str] = "_messages"
_SESSION_ERRORS_KEY: Final[str] = "_errors"
_SESSION_CLEAR_HISTORY_KEY: Final[str] = "_inertia_clear_history"
_MAX_FLASH_COOKIE_BYTES: Final[int] = 3500
_EXPIRED_COOKIE_DATE: Final[str] = "Thu, 01 Jan 1970 00:00:00 GMT"


def _get_mutable_request_state(request: Any) -> MutableMapping[str, Any] | None:
    """Return ``request.state`` when it is a mutable mapping, otherwise None."""
    state = getattr(request, "state", None)
    if isinstance(state, MutableMapping):
        return state
    return None


def _get_or_create_transient_state(request: Any) -> InertiaTransientState | None:
    """Fetch or initialize ``InertiaTransientState`` on ``request.state``."""
    req_state = _get_mutable_request_state(request)
    if req_state is None:
        return None
    existing = req_state.get(_INERTIA_STATE_KEY)
    if isinstance(existing, InertiaTransientState):
        return existing
    created = InertiaTransientState()
    req_state[_INERTIA_STATE_KEY] = created
    return created


def _has_transient_content(state: InertiaTransientState) -> bool:
    """Return True when ``state`` carries any shared props, flash messages, errors, or clear_history flag."""
    return bool(state.shared or state.flash or state.errors or state.clear_history)


def _materialize_shared_for_redirect(shared: Mapping[str, Any]) -> tuple[dict[str, Any], list[str]]:
    """Evaluate sync callables and drop async callables/awaitables with a warning before redirect persistence."""
    materialized: dict[str, Any] = {}
    dropped_keys: list[str] = []
    for key, value in shared.items():
        if _is_async_value(value):
            logger.warning("Dropping async shared Inertia prop %r before redirect persistence", key)
            dropped_keys.append(key)
            continue
        if callable(value):
            evaluated = value()
            if inspect.isawaitable(evaluated):
                if inspect.iscoroutine(evaluated):
                    evaluated.close()
                logger.warning("Dropping awaitable shared Inertia prop %r before redirect persistence", key)
                dropped_keys.append(key)
                continue
            materialized[key] = evaluated
        else:
            materialized[key] = value
    return materialized, dropped_keys


def _is_async_value(value: Any) -> bool:
    """Return True when ``value`` is a coroutine function, async generator, awaitable, or async callable object."""
    if inspect.iscoroutinefunction(value) or inspect.isasyncgenfunction(value) or inspect.isawaitable(value):
        return True
    if callable(value) and not isinstance(value, type):
        call_method = type(value).__call__
        if inspect.iscoroutinefunction(call_method) or inspect.isasyncgenfunction(call_method):
            return True
    return False


def _persist_to_session(
    session: MutableMapping[str, Any],
    transient: InertiaTransientState,
) -> RedirectStatePersistence:
    """Write materialized transient Inertia state into the active server-side session mapping."""
    materialized_shared, dropped_keys = _materialize_shared_for_redirect(transient.shared)
    persisted_any = False

    if materialized_shared:
        existing_shared = session.get(_SESSION_SHARED_KEY)
        merged_shared: dict[str, Any] = dict(existing_shared) if isinstance(existing_shared, Mapping) else {}
        merged_shared.update(materialized_shared)
        session[_SESSION_SHARED_KEY] = merged_shared
        persisted_any = True

    truncated_count = 0
    if transient.flash:
        existing_entries = _unpack_flash_entries(session.get(_SESSION_MESSAGES_KEY))
        for category, messages in transient.flash.items():
            for msg in messages:
                existing_entries.append((category, msg))
        capped_entries, truncated_count = _dedupe_and_cap_flash_entries(existing_entries, MAX_SESSION_FLASH_MESSAGES)
        session[_SESSION_MESSAGES_KEY] = [{"category": cat, "message": msg} for cat, msg in capped_entries]
        persisted_any = True

    if transient.errors:
        existing_errors = session.get(_SESSION_ERRORS_KEY)
        merged_errors: dict[str, str] = (
            {str(k): str(v) for k, v in existing_errors.items()} if isinstance(existing_errors, Mapping) else {}
        )
        merged_errors.update(transient.errors)
        session[_SESSION_ERRORS_KEY] = merged_errors
        persisted_any = True

    if transient.clear_history:
        session[_SESSION_CLEAR_HISTORY_KEY] = True
        persisted_any = True

    return RedirectStatePersistence(
        persisted=persisted_any,
        mode="session" if persisted_any else "none",
        dropped_keys=tuple(dropped_keys),
        truncated_flash_count=truncated_count,
    )


def _persist_to_signed_cookie(
    req_state: MutableMapping[str, Any],
    transient: InertiaTransientState,
    config: Any,
) -> RedirectStatePersistence:
    """Encode, sign, size-bound, and stage transient Inertia state in an HMAC-SHA256 sessionless cookie."""
    materialized_shared, dropped_keys = _materialize_shared_for_redirect(transient.shared)

    raw_flash_entries: list[tuple[str, str]] = [
        (category, msg) for category, messages in transient.flash.items() for msg in messages
    ]
    flash_entries, truncated_count = _dedupe_and_cap_flash_entries(raw_flash_entries, MAX_SESSION_FLASH_MESSAGES)
    errors = dict(transient.errors)
    should_clear = transient.clear_history

    if not materialized_shared and not flash_entries and not errors and not should_clear:
        return RedirectStatePersistence(
            persisted=False,
            mode="none",
            dropped_keys=tuple(dropped_keys),
            truncated_flash_count=truncated_count,
        )

    secret_bytes = _secret_to_bytes(config.flash_secret)
    cookie_value = _encode_and_sign_flash_payload(
        shared=materialized_shared,
        flash_entries=flash_entries,
        errors=errors,
        clear_history_flag=should_clear,
        secret_bytes=secret_bytes,
    )

    while len(cookie_value.encode("utf-8")) > _MAX_FLASH_COOKIE_BYTES and flash_entries:
        flash_entries.pop(0)
        truncated_count += 1
        cookie_value = _encode_and_sign_flash_payload(
            shared=materialized_shared,
            flash_entries=flash_entries,
            errors=errors,
            clear_history_flag=should_clear,
            secret_bytes=secret_bytes,
        )

    while len(cookie_value.encode("utf-8")) > _MAX_FLASH_COOKIE_BYTES and materialized_shared:
        evicted_key = next(iter(materialized_shared))
        del materialized_shared[evicted_key]
        dropped_keys.append(evicted_key)
        logger.warning(
            "Dropping shared Inertia prop %r to keep sessionless flash cookie <= %d bytes",
            evicted_key,
            _MAX_FLASH_COOKIE_BYTES,
        )
        cookie_value = _encode_and_sign_flash_payload(
            shared=materialized_shared,
            flash_entries=flash_entries,
            errors=errors,
            clear_history_flag=should_clear,
            secret_bytes=secret_bytes,
        )

    if len(cookie_value.encode("utf-8")) > _MAX_FLASH_COOKIE_BYTES:
        logger.warning(
            "Sessionless Inertia flash cookie exceeded %d bytes even after truncation; skipping cookie",
            _MAX_FLASH_COOKIE_BYTES,
        )
        return RedirectStatePersistence(
            persisted=False,
            mode="cookie",
            dropped_keys=tuple(dropped_keys),
            truncated_flash_count=truncated_count,
        )

    set_cookie = _build_set_flash_cookie(config, cookie_value)
    req_state[_STAGED_FLASH_COOKIE_KEY] = set_cookie
    return RedirectStatePersistence(
        persisted=True,
        mode="cookie",
        dropped_keys=tuple(dropped_keys),
        truncated_flash_count=truncated_count,
        set_cookie_header=set_cookie,
    )


def _secret_to_bytes(secret: str | bytes) -> bytes:
    """Convert a string or bytes signing secret into UTF-8 bytes."""
    return secret.encode("utf-8") if isinstance(secret, str) else bytes(secret)


def _encode_and_sign_flash_payload(
    *,
    shared: dict[str, Any],
    flash_entries: list[tuple[str, str]],
    errors: dict[str, str],
    clear_history_flag: bool,
    secret_bytes: bytes,
) -> str:
    """Serialize flash state to URL-safe base64 JSON and append an HMAC-SHA256 signature."""
    payload: dict[str, Any] = {}
    if shared:
        payload["shared"] = shared
    if flash_entries:
        payload["flash"] = [[cat, msg] for cat, msg in flash_entries]
    if errors:
        payload["errors"] = errors
    if clear_history_flag:
        payload["clear_history"] = True
    raw_bytes = encode_json_bytes(payload)
    payload_b64 = base64.urlsafe_b64encode(raw_bytes).rstrip(b"=").decode("ascii")
    sig_digest = hmac.new(secret_bytes, payload_b64.encode("utf-8"), hashlib.sha256).digest()
    sig_b64 = base64.urlsafe_b64encode(sig_digest).rstrip(b"=").decode("ascii")
    return f"{payload_b64}.{sig_b64}"


def _decode_and_verify_flash_cookie(cookie_value: str, secret: str | bytes) -> dict[str, Any] | None:
    """Verify an HMAC-SHA256 flash cookie in constant time and decode its JSON payload."""
    payload_b64, sep, actual_sig = cookie_value.partition(".")
    if not sep or not payload_b64 or not actual_sig:
        return None
    secret_bytes = _secret_to_bytes(secret)
    expected_digest = hmac.new(secret_bytes, payload_b64.encode("utf-8"), hashlib.sha256).digest()
    expected_sig = base64.urlsafe_b64encode(expected_digest).rstrip(b"=").decode("ascii")
    if not hmac.compare_digest(expected_sig.encode("utf-8"), actual_sig.encode("utf-8")):
        return None
    padding = "=" * (-len(payload_b64) % 4)
    try:
        raw_bytes = base64.urlsafe_b64decode(f"{payload_b64}{padding}".encode("ascii"))
        decoded = decode_json(raw_bytes)
    except (ValueError, TypeError, msgspec.DecodeError):
        return None
    return decoded if isinstance(decoded, dict) else None


def _build_set_flash_cookie(config: Any, cookie_value: str) -> str:
    """Format the outbound ``Set-Cookie`` header for sessionless PRG flash transport."""
    cookie_name = str(getattr(config, "flash_cookie_name", "inertia_flash"))
    allow_insecure = bool(getattr(config, "allow_insecure_flash_cookie", False))
    parts = [f"{cookie_name}={cookie_value}", "Path=/", "HttpOnly", "SameSite=Lax"]
    if not allow_insecure:
        parts.append("Secure")
    return "; ".join(parts)


def _build_clear_flash_cookie(config: Any) -> str:
    """Format the ``Max-Age=0`` clearing ``Set-Cookie`` header emitted after consuming a flash cookie."""
    cookie_name = str(getattr(config, "flash_cookie_name", "inertia_flash"))
    allow_insecure = bool(getattr(config, "allow_insecure_flash_cookie", False))
    parts = [
        f"{cookie_name}=",
        "Path=/",
        "Max-Age=0",
        f"Expires={_EXPIRED_COOKIE_DATE}",
        "HttpOnly",
        "SameSite=Lax",
    ]
    if not allow_insecure:
        parts.append("Secure")
    return "; ".join(parts)


def _extract_request_cookie(request: Any, cookie_name: str) -> str | None:
    """Extract a named cookie value from native ``Headers`` or dictionary request headers."""
    headers = getattr(request, "headers", None)
    if headers is None:
        return None
    get_all = getattr(headers, "get_all", None)
    if callable(get_all):
        raw_lines = get_all("cookie")
        if isinstance(raw_lines, list) and raw_lines:
            return _find_cookie([str(line) for line in raw_lines], cookie_name)
    if hasattr(headers, "items"):
        lines = [str(v) for k, v in headers.items() if str(k).lower() == "cookie"]
        if lines:
            return _find_cookie(lines, cookie_name)
    return None


def _unpack_flash_entries(raw: Any) -> list[tuple[str, str]]:
    """Normalize session or cookie flash payloads into ``(category, message)`` pairs."""
    entries: list[tuple[str, str]] = []
    if isinstance(raw, list | tuple):
        for item in raw:
            if isinstance(item, Mapping):
                cat = str(item.get("category", "info"))
                msg = item.get("message")
                if msg is not None:
                    entries.append((cat, str(msg)))
            elif isinstance(item, list | tuple) and len(item) == 2:
                entries.append((str(item[0]), str(item[1])))
    elif isinstance(raw, Mapping):
        for cat, msgs in raw.items():
            if isinstance(msgs, list | tuple):
                entries.extend((str(cat), str(msg)) for msg in msgs)
            elif msgs is not None:
                entries.append((str(cat), str(msgs)))
    return entries


def _dedupe_and_cap_flash_entries(
    entries: list[tuple[str, str]],
    limit: int,
) -> tuple[list[tuple[str, str]], int]:
    """Deduplicate identical ``error`` flash messages and retain the most recent ``limit`` entries."""
    deduped: list[tuple[str, str]] = []
    seen_errors: set[str] = set()
    for category, message in entries:
        if category == "error":
            if message in seen_errors:
                continue
            seen_errors.add(message)
        deduped.append((category, message))
    if len(deduped) > limit:
        truncated = len(deduped) - limit
        return deduped[-limit:], truncated
    return deduped, 0


def _trim_flash_dict_in_place(flash_map: dict[str, list[str]], limit: int) -> None:
    """Keep the total message count across all categories in ``flash_map`` within ``limit``."""
    total = sum(len(msgs) for msgs in flash_map.values())
    overflow = total - limit
    if overflow <= 0:
        return
    empty_categories: list[str] = []
    for category, msgs in flash_map.items():
        if overflow <= 0:
            break
        if len(msgs) <= overflow:
            overflow -= len(msgs)
            msgs.clear()
            empty_categories.append(category)
        else:
            del msgs[:overflow]
            overflow = 0
    for category in empty_categories:
        flash_map.pop(category, None)


def _pop_staged_flash_cookie(request: Any) -> str | None:
    """Pop any staged sessionless PRG ``Set-Cookie`` header from ``request.state``."""
    req_state = _get_mutable_request_state(request)
    if req_state is None:
        return None
    cookie = req_state.pop(_STAGED_FLASH_COOKIE_KEY, None)
    return cookie if isinstance(cookie, str) else None


def _pop_clear_flash_cookie(request: Any) -> str | None:
    """Pop any pending sessionless flash clearing ``Set-Cookie`` header from ``request.state``."""
    req_state = _get_mutable_request_state(request)
    if req_state is None:
        return None
    cookie = req_state.pop(_CLEAR_FLASH_COOKIE_KEY, None)
    return cookie if isinstance(cookie, str) else None
