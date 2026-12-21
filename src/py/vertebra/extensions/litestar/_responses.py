"""Litestar ASGI response serialization, pathsend checks, SSE offload, and upload cleanup."""

import contextlib
import enum
import inspect
from collections.abc import AsyncGenerator, AsyncIterable, Generator, Iterable
from typing import Any

from vertebra.extensions.litestar.offload import (
    _is_default_local_filesystem,
    _is_empty_sentinel,
)
from vertebra.extensions.web.asgi_headers import set_content_length
from vertebra.typing import Empty
from vertebra.utils.serializers import encode_json_bytes

__all__ = (
    "can_pathsend_file_response",
    "close_scope_upload_files",
    "ensure_content_length_header",
    "has_scope_upload_files",
    "offload_sse_response",
    "serialize_litestar_response",
)


def ensure_content_length_header(
    headers: list[tuple[bytes, bytes]],
    length: int,
) -> list[tuple[bytes, bytes]]:
    """Set or replace the content-length header in an ASGI header list."""
    set_content_length(headers, length)
    return headers


def can_pathsend_file_response(asgi_response: Any, *, scope: Any, method: str) -> bool:
    """Return True when an ASGIFileResponse can be sent directly via http.response.pathsend."""
    if method == "HEAD" or bool(getattr(asgi_response, "is_head_response", False)):
        return False
    if getattr(asgi_response, "file_path", None) is None:
        return False
    if getattr(asgi_response, "etag", None) is not None or getattr(asgi_response, "background", None) is not None:
        return False
    if not _is_default_local_filesystem(getattr(asgi_response, "file_system", None)):
        return False
    adapter = getattr(asgi_response, "adapter", None)
    if adapter is not None and not _is_default_local_filesystem(adapter):
        return False
    raw_headers = scope.get("headers")
    if raw_headers:
        for raw_k, _ in raw_headers:
            key_lower = raw_k.lower() if isinstance(raw_k, bytes) else str(raw_k).lower().encode("latin-1")
            if key_lower in {b"range", b"if-none-match", b"if-modified-since"}:
                return False
    return True


def serialize_litestar_response(
    out: Any,
    *,
    default_status: int,
) -> tuple[int, list[tuple[bytes, bytes]], bytes] | None:
    """Serialize an exact ``litestar.Response`` instance directly for the ASGI fastpath."""
    out_type = type(out)
    if out_type.__name__ != "Response" or not out_type.__module__.startswith("litestar.response"):
        return None
    if not (hasattr(out, "content") and hasattr(out, "status_code")):
        return None
    if (
        getattr(out, "background", None) is not None
        or getattr(out, "cookies", None)
        or getattr(out, "etag", None) is not None
        or getattr(out, "cache_control", None) is not None
    ):
        return None
    raw_status = getattr(out, "status_code", None)
    status_code = default_status if raw_status is None else int(raw_status)
    encoding = str(getattr(out, "encoding", None) or "utf-8")
    raw_content = out.content
    if raw_content is None:
        body = b""
    elif isinstance(raw_content, bytes):
        body = raw_content
    elif isinstance(raw_content, bytearray | memoryview):
        body = bytes(raw_content)
    elif isinstance(raw_content, str):
        body = raw_content.encode(encoding)
    else:
        body = encode_json_bytes(raw_content)
    raw_headers = getattr(out, "headers", None)
    headers: list[tuple[bytes, bytes]] = []
    has_ct = False
    if raw_headers:
        for k, v in raw_headers.items():
            key_bytes = str(k).lower().encode("latin-1")
            if key_bytes == b"content-type":
                has_ct = True
            headers.append((key_bytes, str(v).encode("latin-1")))
    if not has_ct:
        media_type = getattr(out, "media_type", None) or "application/json"
        if isinstance(media_type, enum.Enum):
            media_type = media_type.value
        media_str = str(media_type)
        if media_str.startswith("text/") and "charset=" not in media_str.lower():
            media_str = f"{media_str}; charset={encoding}"
        headers.append((b"content-type", media_str.encode("latin-1")))
    return (status_code, headers, body)


def has_scope_upload_files(scope: Any) -> bool:
    """Synchronously check whether the Litestar connection state holds parsed form or upload data."""
    state_obj = scope.get("state")
    if state_obj is None or not hasattr(state_obj, "get"):
        return False
    conn_state = state_obj.get("_ls_connection_state")
    if conn_state is None:
        return False
    return not (
        _is_empty_sentinel(getattr(conn_state, "_form", Empty))
        and _is_empty_sentinel(getattr(conn_state, "form", Empty))
    )


async def close_scope_upload_files(scope: Any) -> None:
    """Close any parsed multipart upload files stored on the Litestar connection scope state."""
    state_obj = scope.get("state")
    if state_obj is None or not hasattr(state_obj, "get"):
        return
    conn_state = state_obj.get("_ls_connection_state")
    if conn_state is None:
        return

    seen_ids: set[int] = set()
    for form_attr in ("_form", "form"):
        form_data = getattr(conn_state, form_attr, Empty)
        if _is_empty_sentinel(form_data):
            continue
        values: Iterable[Any]
        if isinstance(form_data, dict):
            values = form_data.values()
        elif isinstance(form_data, list | tuple):
            values = form_data
        else:
            continue
        for entry in values:
            candidates = entry if isinstance(entry, list | tuple) else (entry,)
            for item in candidates:
                obj_id = id(item)
                if obj_id in seen_ids:
                    continue
                close_fn = getattr(item, "close", None)
                if callable(close_fn):
                    seen_ids.add(obj_id)
                    res = close_fn()
                    if inspect.isawaitable(res):
                        await res


async def offload_sse_response(asgi_response: Any, send: Any) -> None:
    """Stream an ASGI SSE response through Vertebra's http.response.sse offload messages."""
    ping_interval = getattr(asgi_response, "_ping_interval", None)
    raw_headers = asgi_response.encode_headers()
    headers: list[tuple[bytes, bytes]] = []
    for k, v in raw_headers:
        if k.lower() == b"x-vertebra-sse-ping-interval":
            if ping_interval is None:
                with contextlib.suppress(ValueError, TypeError):
                    ping_interval = int(v.decode("latin-1"))
            continue
        headers.append((k, v))
    status_code = int(getattr(asgi_response, "status_code", 200))
    await send(
        {
            "type": "http.response.start",
            "status": status_code,
            "headers": headers,
        }
    )
    if ping_interval is not None:
        await send(
            {
                "type": "http.response.sse",
                "ping_interval_s": ping_interval,
                "more_body": True,
            }
        )
    iterator = getattr(asgi_response, "iterator", None)
    try:
        if isinstance(iterator, AsyncIterable | AsyncGenerator):
            async for chunk in iterator:
                raw = chunk if isinstance(chunk, bytes) else str(chunk).encode("utf-8")
                await send({"type": "http.response.body", "body": raw, "more_body": True})
        elif isinstance(iterator, Iterable | Generator):
            for chunk in iterator:
                raw = chunk if isinstance(chunk, bytes) else str(chunk).encode("utf-8")
                await send({"type": "http.response.body", "body": raw, "more_body": True})
    finally:
        aclose: Any = getattr(iterator, "aclose", None)
        if callable(aclose):
            with contextlib.suppress(Exception):
                close_res: Any = aclose()
                await close_res
        else:
            close_fn = getattr(iterator, "close", None)
            if callable(close_fn):
                with contextlib.suppress(Exception):
                    close_fn()
    await send({"type": "http.response.body", "body": b"", "more_body": False})
    background = getattr(asgi_response, "background", None)
    if background is not None and callable(background):
        bg_res = background()
        if inspect.isawaitable(bg_res):
            await bg_res
