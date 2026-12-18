"""Self-contained raw ASGI 3.0 HttpArena engine entry using asyncpg."""

import asyncio
import gzip
import html
import mimetypes
import os
from collections.abc import Awaitable, Callable, Iterable
from pathlib import Path
from typing import Any, Final
from urllib.parse import parse_qs, parse_qsl

import anyio
import msgspec

from vertebra.utils.module_loader import import_optional
from vertebra.utils.serializers import decode_json, encode_json_bytes

__all__ = (
    "ASGIReceive",
    "ASGIScope",
    "ASGISend",
    "app",
    "create_app",
    "load_dataset",
    "transform_json_value",
)

ASGIScope = dict[str, Any]
ASGIReceive = Callable[[], Awaitable[dict[str, Any]]]
ASGISend = Callable[[dict[str, Any]], Awaitable[None]]

_MAX_POST_JSON_BYTES: Final[int] = 1_048_576
_DEFAULT_DATASET_PATH: Final[str] = "/data/dataset.json"
_DEFAULT_STATIC_DIR: Final[str] = "/data/static"
_RUNTIME_FORTUNE_MESSAGE: Final[str] = "Additional fortune added at request time."
_FORTUNES_HEAD: Final[str] = (
    "<!DOCTYPE html><html><head><title>Fortunes</title></head><body><table><tr><th>id</th><th>message</th></tr>"
)
_FORTUNES_TAIL: Final[str] = "</table></body></html>"

_SELECT_ITEMS_SQL: Final[str] = (
    "SELECT id, name, category, price, quantity, active, tags, rating_score, rating_count "
    "FROM items WHERE price BETWEEN $1 AND $2 ORDER BY id LIMIT $3"
)
_SELECT_FORTUNES_SQL: Final[str] = "SELECT id, message FROM fortune"

_CANONICAL_FORTUNES: Final[tuple[tuple[int, str], ...]] = (
    (1, "fortune: No such file or directory"),
    (2, "A computer scientist is someone who fixes things that aren't broken."),
    (3, "After enough decimal places, nobody gives a damn."),
    (4, "A bad random number generator: 1, 1, 1, 1, 1, 4.33e+67, 1, 1, 1"),
    (5, "A computer program does what you tell it to do, not what you want it to do."),
    (6, "Emacs is a nice operating system, but I prefer UNIX. — Tom Christaensen"),
    (7, "Any program that runs right is obsolete."),
    (8, "A list is only as strong as its weakest link. — Donald Knuth"),
    (9, "Feature: A bug with seniority."),
    (10, "Computers make very fast, very accurate mistakes."),
    (11, '<script>alert("This should not be displayed");</script>'),
    (12, "フレームワークのベンチマーク"),
)

_SYNTHETIC_FORTUNE_TEMPLATES: Final[tuple[str, ...]] = (
    'Keep "clean" & readable code — it\'s faster to debug under pressure than cleverness ({idx}).',
    'Benchmarks & profilers don\'t lie — "premature" guesses always cost latency ({idx}).',
    'Latency\'s tail hides in locks & queues — "small" stalls compound across workers ({idx}).',
    'Pools & leases keep connections bounded — don\'t let "unthrottled" tasks starve Postgres ({idx}).',
    "Escaping HTML entities like & and ' and \" — it's mandatory on every fortune row ({idx}).",
)

_CATEGORIES: Final[tuple[str, ...]] = ("electronics", "books", "home", "sports", "tools")
_TAG_POOL: Final[tuple[str, ...]] = ("featured", "sale", "popular", "new", "eco", "pro", "compact", "bundle")


def _build_offline_fortunes(count: int = 200) -> list[tuple[int, str]]:
    """Build deterministic fallback fortune rows matching the 200-row HttpArena seed."""
    rows: list[tuple[int, str]] = list(_CANONICAL_FORTUNES[:count])
    template_count = len(_SYNTHETIC_FORTUNE_TEMPLATES)
    for idx in range(len(_CANONICAL_FORTUNES) + 1, count + 1):
        template = _SYNTHETIC_FORTUNE_TEMPLATES[(idx - len(_CANONICAL_FORTUNES) - 1) % template_count]
        rows.append((idx, template.format(idx=idx)))
    return rows


def _build_offline_items(count: int = 100) -> list[dict[str, Any]]:
    """Build deterministic fallback catalog items matching the 9-column HttpArena schema."""
    items: list[dict[str, Any]] = []
    cat_count = len(_CATEGORIES)
    tag_count = len(_TAG_POOL)
    for idx in range(1, count + 1):
        category = _CATEGORIES[(idx - 1) % cat_count]
        items.append(
            {
                "id": idx,
                "name": f"Item {idx:03d}",
                "category": category,
                "price": ((idx * 7) % 120) + 1,
                "quantity": ((idx * 3) % 50) + 1,
                "active": idx % 5 != 0,
                "tags": [category, _TAG_POOL[(idx - 1) % tag_count], _TAG_POOL[(idx + 2) % tag_count]],
                "rating": {
                    "score": round(3.0 + ((idx % 20) * 0.1), 1),
                    "count": 10 + ((idx * 11) % 250),
                },
            }
        )
    return items


_OFFLINE_FORTUNES: Final[list[tuple[int, str]]] = _build_offline_fortunes(200)
_OFFLINE_ITEMS: Final[list[dict[str, Any]]] = _build_offline_items(100)


def load_dataset(path: str = _DEFAULT_DATASET_PATH) -> list[dict[str, Any]]:
    """Load the HttpArena JSON dataset from disk or synthesize a 50-item fallback."""
    target = Path(path)
    if target.is_file():
        decoded = decode_json(target.read_bytes())
        if isinstance(decoded, list):
            return [dict(item) for item in decoded if isinstance(item, dict)]
        if isinstance(decoded, dict) and isinstance(decoded.get("items"), list):
            return [dict(item) for item in decoded["items"] if isinstance(item, dict)]
    return _OFFLINE_ITEMS[:50]


def transform_json_value(value: Any, k: int) -> Any:
    """Recursively reverse and right-rotate every JSON array by ``k % len(arr)``."""
    if isinstance(value, list):
        transformed = [transform_json_value(item, k) for item in value]
        transformed.reverse()
        if transformed:
            shift = k % len(transformed)
            if shift:
                transformed = transformed[-shift:] + transformed[:-shift]
        return transformed
    if isinstance(value, dict):
        return {key: transform_json_value(val, k) for key, val in value.items()}
    return value


def _decode_query(raw_query: bytes | bytearray | str) -> dict[str, list[str]]:
    """Decode an ASGI query string into a parameter mapping."""
    qs = raw_query.decode("latin-1") if isinstance(raw_query, (bytes, bytearray)) else str(raw_query)
    return parse_qs(qs, keep_blank_values=True) if qs else {}


def _decode_query_pairs(raw_query: bytes | bytearray | str) -> list[tuple[str, str]]:
    """Decode an ASGI query string into non-blank ``(key, value)`` pairs."""
    qs = raw_query.decode("latin-1") if isinstance(raw_query, (bytes, bytearray)) else str(raw_query)
    return parse_qsl(qs, keep_blank_values=False) if qs else []


def _first_non_empty_param(params: dict[str, list[str]], *names: str) -> list[str] | None:
    """Return the first query parameter list whose leading value is non-blank."""
    for name in names:
        values = params.get(name)
        if values and values[0].strip():
            return values
    return None


def _parse_int_or_default(values: list[str] | None, default: int) -> int:
    """Parse an optional query integer parameter, raising ``ValueError`` on invalid text."""
    if not values:
        return default
    raw = values[0].strip()
    if raw == "":
        return default
    return int(raw)


def _parse_number_or_default(values: list[str] | None, default: int) -> int | float:
    """Parse an integer or float query multiplier parameter."""
    if not values:
        return default
    raw = values[0].strip()
    if raw == "":
        return default
    try:
        return int(raw)
    except ValueError:
        return float(raw)


def _parse_qvalue(params: list[str]) -> float:
    """Parse an HTTP ``q`` parameter weight, defaulting to ``1.0`` when omitted."""
    for param in params:
        key, sep, val = param.partition("=")
        if sep and key.strip().lower() == "q":
            try:
                return float(val.strip())
            except ValueError:
                return 0.0
    return 1.0


def _accepted_encodings(headers: Iterable[tuple[bytes, bytes]]) -> set[str]:
    """Extract accepted lowercase encoding tokens from ``Accept-Encoding`` headers."""
    weights: dict[str, float] = {}
    for name, value in headers:
        if name.lower() == b"accept-encoding":
            for part in value.decode("latin-1").split(","):
                segments = part.split(";")
                token = segments[0].strip().lower()
                if not token:
                    continue
                weights[token] = _parse_qvalue(segments[1:])
    return {token for token, qvalue in weights.items() if qvalue > 0.0}


def _brotli_compressor() -> Callable[[bytes], bytes] | None:
    """Return an optional Brotli ``compress`` callable if installed."""
    for mod_name in ("brotli", "brotlicffi"):
        mod = import_optional(mod_name)
        if mod is not None and callable(getattr(mod, "compress", None)):
            compress_fn: Callable[[bytes], bytes] = mod.compress
            return compress_fn
    return None


async def _receive_body(receive: ASGIReceive, *, max_bytes: int | None = None) -> bytes:
    """Drain the full ASGI request body, optionally enforcing a byte ceiling."""
    chunks = bytearray()
    while True:
        message = await receive()
        if message.get("type") == "http.disconnect":
            break
        chunk = message.get("body", b"")
        if chunk:
            if max_bytes is not None and len(chunks) + len(chunk) > max_bytes:
                raise PayloadTooLargeError
            chunks.extend(chunk)
        if not message.get("more_body", False):
            break
    return bytes(chunks)


class PayloadTooLargeError(Exception):
    """Raised when an incoming request payload exceeds the configured ceiling."""


async def _send_response(
    send: ASGISend,
    status: int,
    content_type: bytes,
    body: bytes,
    *,
    extra_headers: list[tuple[bytes, bytes]] | None = None,
    head_only: bool = False,
) -> None:
    """Send a complete ASGI HTTP response start and body event pair."""
    headers: list[tuple[bytes, bytes]] = [
        (b"content-type", content_type),
        (b"content-length", str(len(body)).encode("ascii")),
    ]
    if extra_headers:
        headers.extend(extra_headers)
    await send({"type": "http.response.start", "status": status, "headers": headers})
    await send({"type": "http.response.body", "body": b"" if head_only else body, "more_body": False})


def _render_fortunes_html(rows: list[tuple[int, str]]) -> bytes:
    """Append the runtime fortune, sort ordinally by message, escape HTML, and encode UTF-8."""
    all_rows = [*rows, (0, _RUNTIME_FORTUNE_MESSAGE)]
    all_rows.sort(key=lambda row: row[1])
    rendered = "".join(
        f"<tr><td>{row_id}</td><td>{html.escape(message, quote=True)}</td></tr>" for row_id, message in all_rows
    )
    return f"{_FORTUNES_HEAD}{rendered}{_FORTUNES_TAIL}".encode()


def _record_to_item(rec: Any) -> dict[str, Any]:
    """Convert an ``asyncpg.Record`` row from ``items`` into the HttpArena JSON shape."""
    raw_tags = rec["tags"]
    if isinstance(raw_tags, (bytes, bytearray, str)):
        decoded_tags = decode_json(raw_tags)
        tags = [str(tag) for tag in decoded_tags] if isinstance(decoded_tags, list) else []
    elif isinstance(raw_tags, (list, tuple)):
        tags = [str(tag) for tag in raw_tags]
    else:
        tags = []
    return {
        "id": int(rec["id"]),
        "name": str(rec["name"]),
        "category": str(rec["category"]),
        "price": int(rec["price"]),
        "quantity": int(rec["quantity"]),
        "active": bool(rec["active"]),
        "tags": tags,
        "rating": {
            "score": float(rec["rating_score"]),
            "count": int(rec["rating_count"]),
        },
    }


def _resolve_pool_size() -> int:
    """Compute per-worker asyncpg pool capacity from ``DATABASE_MAX_CONN``."""
    raw_max = os.environ.get("DATABASE_MAX_CONN", "256").strip()
    raw_workers = os.environ.get("WORKERS", "").strip() or os.environ.get("VERTEBRA_WORKERS", "").strip()
    default_workers = max(1, os.cpu_count() or 1)
    try:
        total = max(1, int(raw_max))
    except ValueError:
        total = 256
    if raw_workers:
        try:
            workers = max(1, int(raw_workers))
        except ValueError:
            workers = default_workers
    else:
        workers = default_workers
    return max(1, total // workers)


async def _serve_static(
    resolved_static_dir: Path,
    send: ASGISend,
    rel_path: str,
    encodings: set[str],
    *,
    head_only: bool,
) -> None:
    """Serve a static asset or precompressed sidecar from ``resolved_static_dir``."""
    if not rel_path or "\x00" in rel_path:
        await _send_response(send, 404, b"text/plain", b"Not Found")
        return
    candidate = (resolved_static_dir / rel_path).resolve()
    if not candidate.is_relative_to(resolved_static_dir) or not candidate.is_file():
        await _send_response(send, 404, b"text/plain", b"Not Found")
        return

    mime, _ = mimetypes.guess_type(candidate.name)
    content_type = (mime or "application/octet-stream").encode("ascii")
    extra_headers: list[tuple[bytes, bytes]] = []

    br_sidecar = Path(f"{candidate}.br")
    gz_sidecar = Path(f"{candidate}.gz")
    target_file = candidate
    if "br" in encodings and br_sidecar.is_file():
        target_file = br_sidecar
        extra_headers.extend([(b"content-encoding", b"br"), (b"vary", b"Accept-Encoding")])
    elif "gzip" in encodings and gz_sidecar.is_file():
        target_file = gz_sidecar
        extra_headers.extend([(b"content-encoding", b"gzip"), (b"vary", b"Accept-Encoding")])

    payload = await anyio.to_thread.run_sync(target_file.read_bytes)

    await _send_response(
        send,
        200,
        content_type,
        payload,
        extra_headers=extra_headers,
        head_only=head_only,
    )


def create_app(
    *,
    dataset_path: str | None = None,
    static_dir: str | None = None,
    database_url: str | None = None,
) -> Callable[[ASGIScope, ASGIReceive, ASGISend], Awaitable[None]]:
    """Create the self-contained raw ASGI 3.0 callable for HttpArena."""
    resolved_dataset_path = dataset_path or os.environ.get("DATASET_PATH") or _DEFAULT_DATASET_PATH
    resolved_static_dir = Path(static_dir or os.environ.get("STATIC_DIR") or _DEFAULT_STATIC_DIR).resolve()
    resolved_dsn = (database_url if database_url is not None else (os.environ.get("DATABASE_URL") or "")).strip()
    dataset = load_dataset(resolved_dataset_path)
    brotli_compress = _brotli_compressor()
    pool: Any = None

    async def _handle_lifespan(receive: ASGIReceive, send: ASGISend) -> None:
        nonlocal pool
        while True:
            message = await receive()
            msg_type = message.get("type")
            if msg_type == "lifespan.startup":
                if resolved_dsn:
                    asyncpg_mod = import_optional("asyncpg")
                    if asyncpg_mod is not None:
                        pg_err = getattr(asyncpg_mod, "PostgresError", None)
                        pool_errors: tuple[type[BaseException], ...] = (
                            (OSError, RuntimeError, ValueError, pg_err)
                            if isinstance(pg_err, type) and issubclass(pg_err, BaseException)
                            else (OSError, RuntimeError, ValueError)
                        )
                        try:
                            pool = await asyncpg_mod.create_pool(
                                dsn=resolved_dsn,
                                min_size=1,
                                max_size=_resolve_pool_size(),
                            )
                        except pool_errors as exc:
                            await send({"type": "lifespan.startup.failed", "message": str(exc)})
                            return
                await send({"type": "lifespan.startup.complete"})
            elif msg_type == "lifespan.shutdown":
                if pool is not None:
                    await pool.close()
                    pool = None
                await send({"type": "lifespan.shutdown.complete"})
                return

    async def _asgi_app(scope: ASGIScope, receive: ASGIReceive, send: ASGISend) -> None:
        scope_type = scope.get("type")
        if scope_type == "lifespan":
            await _handle_lifespan(receive, send)
            return
        if scope_type != "http":
            return

        path = str(scope.get("path", "/"))
        method = str(scope.get("method", "GET")).upper()
        headers: list[tuple[bytes, bytes]] = list(scope.get("headers", []))
        raw_qs = scope.get("query_string", b"")

        if path == "/baseline11" and method in {"GET", "POST"}:
            total = 0
            try:
                for _, raw_val in _decode_query_pairs(raw_qs):
                    total += int(raw_val)
                if method == "POST":
                    body = await _receive_body(receive)
                    if body:
                        text = body.decode("utf-8", errors="strict").strip()
                        if text:
                            total += int(text)
            except (UnicodeDecodeError, ValueError):
                await _send_response(send, 400, b"text/plain", b"Bad Request")
                return
            await _send_response(send, 200, b"text/plain", str(total).encode("ascii"))
            return

        if path == "/pipeline" and method == "GET":
            await _send_response(send, 200, b"text/plain", b"ok")
            return

        if path.startswith("/delay/") and method == "GET":
            ms_raw = path.removeprefix("/delay/")
            if not ms_raw or "/" in ms_raw:
                await _send_response(send, 400, b"text/plain", b"Bad Request")
                return
            try:
                ms = int(ms_raw)
            except ValueError:
                await _send_response(send, 400, b"text/plain", b"Bad Request")
                return
            if ms < 0:
                await _send_response(send, 400, b"text/plain", b"Bad Request")
                return
            if ms > 0:
                await asyncio.sleep(ms / 1000.0)
            await _send_response(send, 200, b"text/plain", str(ms).encode("ascii"))
            return

        if path.startswith("/json/") and method == "GET":
            count_raw = path.removeprefix("/json/")
            if not count_raw or "/" in count_raw:
                await _send_response(send, 400, b"text/plain", b"Bad Request")
                return
            params = _decode_query(raw_qs)
            try:
                count = int(count_raw)
                multiplier = _parse_number_or_default(params.get("m"), 1)
            except ValueError:
                await _send_response(send, 400, b"text/plain", b"Bad Request")
                return
            if count < 0:
                await _send_response(send, 400, b"text/plain", b"Bad Request")
                return
            sliced: list[dict[str, Any]] = []
            for item in dataset[:count]:
                entry = dict(item)
                entry["total"] = item["price"] * item["quantity"] * multiplier
                sliced.append(entry)
            payload = encode_json_bytes({"items": sliced, "count": len(sliced)})
            encodings = _accepted_encodings(headers)
            extra_headers: list[tuple[bytes, bytes]] = []
            if "br" in encodings and brotli_compress is not None:
                payload = brotli_compress(payload)
                extra_headers.extend([(b"content-encoding", b"br"), (b"vary", b"Accept-Encoding")])
            elif "gzip" in encodings:
                payload = gzip.compress(payload, compresslevel=6)
                extra_headers.extend([(b"content-encoding", b"gzip"), (b"vary", b"Accept-Encoding")])
            await _send_response(send, 200, b"application/json", payload, extra_headers=extra_headers)
            return

        if path == "/json" and method == "POST":
            params = _decode_query(raw_qs)
            try:
                k = _parse_int_or_default(params.get("k"), 0)
            except ValueError:
                await _send_response(send, 400, b"text/plain", b"Bad Request")
                return
            try:
                body = await _receive_body(receive, max_bytes=_MAX_POST_JSON_BYTES)
            except PayloadTooLargeError:
                await _send_response(send, 413, b"text/plain", b"Payload Too Large")
                return
            try:
                decoded = decode_json(body)
                transformed = transform_json_value(decoded, k)
                payload = encode_json_bytes(transformed)
            except (msgspec.DecodeError, ValueError, UnicodeDecodeError, RecursionError):
                await _send_response(send, 400, b"text/plain", b"Bad Request")
                return
            await _send_response(send, 200, b"application/json", payload)
            return

        if path == "/echo" and method == "POST":
            body = await _receive_body(receive)
            await _send_response(send, 200, b"application/octet-stream", body)
            return

        if path.startswith("/static/") and method in {"GET", "HEAD"}:
            rel_path = path.removeprefix("/static/")
            await _serve_static(
                resolved_static_dir,
                send,
                rel_path,
                _accepted_encodings(headers),
                head_only=method == "HEAD",
            )
            return

        if path == "/async-db" and method == "GET":
            params = _decode_query(raw_qs)
            try:
                min_price = _parse_int_or_default(_first_non_empty_param(params, "min", "min_price"), 0)
                max_price = _parse_int_or_default(_first_non_empty_param(params, "max", "max_price"), 10_000)
                raw_limit = _parse_int_or_default(params.get("limit"), 50)
            except ValueError:
                await _send_response(send, 400, b"text/plain", b"Bad Request")
                return
            limit = max(1, min(50, raw_limit))
            if min_price > max_price:
                await _send_response(
                    send,
                    200,
                    b"application/json",
                    encode_json_bytes({"items": [], "count": 0}),
                )
                return
            if pool is not None:
                async with pool.acquire() as conn:
                    records = await conn.fetch(_SELECT_ITEMS_SQL, min_price, max_price, limit)
                items = [_record_to_item(rec) for rec in records]
            else:
                items = [item for item in _OFFLINE_ITEMS if min_price <= int(item["price"]) <= max_price][:limit]
            await _send_response(
                send,
                200,
                b"application/json",
                encode_json_bytes({"items": items, "count": len(items)}),
            )
            return

        if path == "/fortunes" and method == "GET":
            if pool is not None:
                async with pool.acquire() as conn:
                    records = await conn.fetch(_SELECT_FORTUNES_SQL)
                rows = [(int(rec["id"]), str(rec["message"])) for rec in records]
            else:
                rows = list(_OFFLINE_FORTUNES)
            await _send_response(send, 200, b"text/html; charset=utf-8", _render_fortunes_html(rows))
            return

        await _send_response(send, 404, b"text/plain", b"Not Found")

    return _asgi_app


app: Callable[[ASGIScope, ASGIReceive, ASGISend], Awaitable[None]] = create_app()
