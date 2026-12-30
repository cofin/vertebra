"""Self-contained HttpArena Standard-mode application for Vertebra.

Implements all HTTP/1.1, TLS, h2c, HTTP/2, HTTP/3, WebSocket, static file,
and PostgreSQL (``vertebra-postgres`` + SHM ``LeaseBroker``) benchmark routes
with zero ``tools.*`` or parent-directory imports.
"""

import asyncio
import html
import os
import threading
import weakref
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any, Final
from urllib.parse import parse_qsl

import msgspec

from vertebra._vertebra import Request, Response
from vertebra.db.adapters.postgres import AsyncPostgreSQLDriver, PostgreSQLConfig
from vertebra.db.registry import DatabaseRegistry
from vertebra.framework.app import Vertebra
from vertebra.framework.exceptions import WebSocketDisconnect
from vertebra.framework.frontend.static import StaticFilesConfig, StaticFilesPlugin
from vertebra.framework.middleware.config import CompressionConfig
from vertebra.framework.routing.websocket import WebSocket
from vertebra.utils.module_loader import import_optional
from vertebra.utils.serializers import decode_json, encode_json_bytes

__all__ = (
    "AsyncDbItem",
    "AsyncDbRating",
    "AsyncDbResponse",
    "FortuneRow",
    "app",
    "create_app",
    "load_dataset",
    "transform_json_value",
)

_MAX_JSON_BODY_BYTES: Final[int] = 1_048_576
_DEFAULT_DATASET_PATH: Final[str] = "/data/dataset.json"
_DEFAULT_STATIC_DIR: Final[Path] = Path("/data/static")
_DEFAULT_TEMPLATE_DIR: Final[Path] = Path(__file__).resolve().parent / "templates"
_RUNTIME_FORTUNE_MESSAGE: Final[str] = "Additional fortune added at request time."
_TEXT_HEADERS: Final[list[tuple[str, str]]] = [("content-type", "text/plain; charset=utf-8")]
_JSON_HEADERS: Final[list[tuple[str, str]]] = [("content-type", "application/json")]
_HTML_HEADERS: Final[list[tuple[str, str]]] = [("content-type", "text/html; charset=utf-8")]
_OCTET_HEADERS: Final[list[tuple[str, str]]] = [("content-type", "application/octet-stream")]
_SELECT_FORTUNES_SQL: Final[str] = "SELECT id, message FROM fortune"
_SELECT_ITEMS_SQL: Final[str] = (
    "SELECT id, name, category, price, quantity, active, tags, rating_score, rating_count "
    "FROM items WHERE price BETWEEN $1 AND $2 ORDER BY id LIMIT $3"
)
_CATEGORIES: Final[tuple[str, ...]] = ("electronics", "books", "home", "sports", "tools")
_TAG_POOL: Final[tuple[str, ...]] = ("featured", "sale", "popular", "new", "eco", "pro", "compact", "bundle")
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


class FortuneRow(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Immutable HttpArena ``fortune`` row."""

    id: int
    message: str


class AsyncDbRating(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Nested item rating summary for ``/async-db`` responses."""

    score: float
    count: int


class AsyncDbItem(msgspec.Struct, frozen=True, kw_only=True):
    """Immutable 9-column HttpArena ``items`` row."""

    id: int
    name: str
    category: str
    price: int
    quantity: int
    active: bool
    tags: list[str]
    rating: AsyncDbRating


class AsyncDbResponse(msgspec.Struct, frozen=True, kw_only=True):
    """Response envelope for ``GET /async-db``."""

    items: list[AsyncDbItem]
    count: int


def load_dataset(path: str = _DEFAULT_DATASET_PATH) -> list[dict[str, Any]]:
    """Load the HttpArena ``dataset.json`` catalog or return a 50-item fallback."""
    target = Path(path)
    if target.is_file():
        decoded = decode_json(target.read_bytes())
        if isinstance(decoded, list):
            return [dict(item) for item in decoded if isinstance(item, Mapping)]
        if isinstance(decoded, Mapping):
            nested = decoded.get("items")
            if isinstance(nested, list):
                return [dict(item) for item in nested if isinstance(item, Mapping)]
    return [dict(item) for item in msgspec.to_builtins(_fallback_items()[:50])]


def transform_json_value(value: Any, k: int) -> Any:
    """Recursively reverse every list and rotate right by ``k % len(arr)``.

    Preserves ``bool`` separately from ``int``, ``float``, ``str``, and ``None``.
    """
    if isinstance(value, list):
        transformed = [transform_json_value(item, k) for item in value]
        reversed_items = transformed[::-1]
        if reversed_items:
            shift = k % len(reversed_items)
            if shift:
                return reversed_items[-shift:] + reversed_items[:-shift]
        return reversed_items
    if isinstance(value, dict):
        return {key: transform_json_value(item, k) for key, item in value.items()}
    return value


def _fallback_fortunes() -> list[FortuneRow]:
    """Return 200 deterministic fallback ``fortune`` rows for offline tests."""
    rows = [FortuneRow(id=row_id, message=message) for row_id, message in _CANONICAL_FORTUNES]
    template_count = len(_SYNTHETIC_FORTUNE_TEMPLATES)
    for idx in range(len(_CANONICAL_FORTUNES) + 1, 201):
        template = _SYNTHETIC_FORTUNE_TEMPLATES[(idx - len(_CANONICAL_FORTUNES) - 1) % template_count]
        rows.append(FortuneRow(id=idx, message=template.format(idx=idx)))
    return rows


def _fallback_items() -> list[AsyncDbItem]:
    """Return 100 deterministic fallback ``items`` rows for offline tests."""
    items: list[AsyncDbItem] = []
    for idx in range(1, 101):
        category = _CATEGORIES[(idx - 1) % len(_CATEGORIES)]
        items.append(
            AsyncDbItem(
                id=idx,
                name=f"Item {idx:03d}",
                category=category,
                price=((idx * 7) % 120) + 1,
                quantity=((idx * 3) % 50) + 1,
                active=idx % 5 != 0,
                tags=[category, _TAG_POOL[(idx - 1) % len(_TAG_POOL)], _TAG_POOL[(idx + 2) % len(_TAG_POOL)]],
                rating=AsyncDbRating(
                    score=round(3.0 + ((idx % 20) * 0.1), 1),
                    count=10 + ((idx * 11) % 250),
                ),
            )
        )
    return items


def _parse_int_or_default(raw: str | None, default: int) -> int:
    """Parse an optional integer query string with a safe default."""
    if raw is None:
        return default
    stripped = raw.strip()
    if not stripped:
        return default
    try:
        return int(stripped)
    except ValueError:
        return default


def _parse_tags(raw_tags: Any) -> list[str]:
    """Decode PostgreSQL ``tags`` JSONB or sequence payloads into ``list[str]``."""
    if raw_tags is None:
        return []
    if isinstance(raw_tags, (bytes, bytearray, memoryview)):
        raw_tags = bytes(raw_tags).decode("utf-8")
    if isinstance(raw_tags, str):
        stripped = raw_tags.strip()
        if not stripped:
            return []
        decoded = decode_json(stripped)
        if isinstance(decoded, list):
            return [str(tag) for tag in decoded]
        return [str(decoded)]
    if isinstance(raw_tags, Sequence):
        return [str(tag) for tag in raw_tags]
    return [str(raw_tags)]


def _row_to_item(record: Mapping[str, Any]) -> AsyncDbItem:
    """Convert a PostgreSQL ``items`` mapping row into ``AsyncDbItem``."""
    return AsyncDbItem(
        id=int(record["id"]),
        name=str(record["name"]),
        category=str(record["category"]),
        price=int(record["price"]),
        quantity=int(record["quantity"]),
        active=bool(record["active"]),
        tags=_parse_tags(record["tags"]),
        rating=AsyncDbRating(
            score=float(record["rating_score"]),
            count=int(record["rating_count"]),
        ),
    )


class _PostgresStore:
    """Loop-aware ``AsyncPostgreSQLDriver`` manager backed by a shared ``LeaseBroker``."""

    __slots__ = ("_dsn", "_guard", "_locks", "_max_conn", "_pool")

    def __init__(self, dsn: str, max_conn: int) -> None:
        self._dsn = dsn
        self._max_conn = max(1, max_conn)
        self._guard = threading.Lock()
        self._locks: weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, asyncio.Lock] = weakref.WeakKeyDictionary()
        self._pool: weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, AsyncPostgreSQLDriver] = (
            weakref.WeakKeyDictionary()
        )

    def _loop_lock(self, loop: asyncio.AbstractEventLoop) -> asyncio.Lock:
        with self._guard:
            lock = self._locks.get(loop)
            if lock is None:
                lock = asyncio.Lock()
                self._locks[loop] = lock
            return lock

    async def driver(self) -> AsyncPostgreSQLDriver:
        """Return a connected ``AsyncPostgreSQLDriver`` bound to the current event loop."""
        loop = asyncio.get_running_loop()
        existing = self._pool.get(loop)
        if existing is not None:
            return existing
        async with self._loop_lock(loop):
            existing = self._pool.get(loop)
            if existing is not None:
                return existing
            raw_workers = os.environ.get("WORKERS", "").strip() or os.environ.get("VERTEBRA_WORKERS", "").strip()
            workers = max(1, _parse_int_or_default(raw_workers or None, os.cpu_count() or 1))
            per_worker = max(1, self._max_conn // workers)
            broker = DatabaseRegistry.default_broker(pool_size=self._max_conn)
            cfg = PostgreSQLConfig.from_url(
                self._dsn,
                min_size=1,
                max_size=per_worker,
                broker=broker,
            )
            drv = AsyncPostgreSQLDriver(cfg)
            await drv.connect()
            self._pool[loop] = drv
            return drv

    async def fetch_items(self, min_price: int, max_price: int, limit: int) -> list[AsyncDbItem]:
        """Query filtered 9-column ``items`` rows from PostgreSQL."""
        drv = await self.driver()
        rows = await drv.select(_SELECT_ITEMS_SQL, (min_price, max_price, limit))
        return [_row_to_item(row) for row in rows]

    async def fetch_fortunes(self) -> list[FortuneRow]:
        """Query all ``fortune`` rows from PostgreSQL."""
        drv = await self.driver()
        rows = await drv.select(_SELECT_FORTUNES_SQL)
        return [FortuneRow(id=int(row["id"]), message=str(row["message"])) for row in rows]

    async def close_all(self) -> None:
        """Close all loop-bound PostgreSQL driver pools."""
        with self._guard:
            drivers = list(self._pool.values())
            self._pool.clear()
        for drv in drivers:
            await drv.close()


class _FortunesRenderer:
    """Render ``templates/fortunes.html`` via Jinja2 (or escaped file template when Jinja2 is absent)."""

    __slots__ = ("_body_prefix", "_body_suffix", "_jinja_template")

    def __init__(self, template_dir: Path) -> None:
        template_path = template_dir / "fortunes.html"
        jinja2_mod = import_optional("jinja2")
        if jinja2_mod is not None:
            env = jinja2_mod.Environment(
                loader=jinja2_mod.FileSystemLoader(str(template_dir)),
                autoescape=True,
            )
            self._jinja_template: Any = env.get_template("fortunes.html")
            self._body_prefix = ""
            self._body_suffix = ""
        else:
            raw_template = template_path.read_text(encoding="utf-8")
            start_marker = "{% for item in fortunes %}"
            end_marker = "{% endfor %}"
            start_idx = raw_template.index(start_marker)
            end_idx = raw_template.index(end_marker, start_idx)
            self._jinja_template = None
            self._body_prefix = raw_template[:start_idx]
            self._body_suffix = raw_template[end_idx + len(end_marker) :]

    def render(self, rows: Sequence[FortuneRow]) -> bytes:
        """Render sorted ``FortuneRow`` instances to UTF-8 HTML bytes."""
        if self._jinja_template is not None:
            return str(self._jinja_template.render(fortunes=rows)).encode()
        rendered_rows = "".join(
            f"<tr><td>{row.id}</td><td>{html.escape(row.message, quote=True)}</td></tr>\n" for row in rows
        )
        return f"{self._body_prefix}{rendered_rows}{self._body_suffix}".encode()


def _handle_baseline11(request: Request) -> Response:
    """Sum integer query parameters and optional integer POST body."""
    total = 0
    query = request.query
    if query:
        for _, raw_val in parse_qsl(query, keep_blank_values=False):
            try:
                total += int(raw_val)
            except ValueError:
                return Response(400, b"Invalid integer query parameter", _TEXT_HEADERS)
    if request.method == "POST":
        raw_body = request.body
        if raw_body:
            try:
                text = raw_body.decode("utf-8", errors="strict").strip()
            except UnicodeDecodeError:
                return Response(400, b"Invalid UTF-8 body", _TEXT_HEADERS)
            if text:
                try:
                    total += int(text)
                except ValueError:
                    return Response(400, b"Invalid integer body", _TEXT_HEADERS)
    return Response(200, str(total).encode("ascii"), _TEXT_HEADERS)


def _handle_json_transform(request: Request, k: str | None) -> Response:
    """Strictly parse RFC 8259 JSON up to 1 MiB and reverse/rotate every array."""
    if k is None:
        shift = 0
    else:
        stripped_k = k.strip()
        if not stripped_k:
            return Response(400, b"Invalid k parameter", _TEXT_HEADERS)
        try:
            shift = int(stripped_k)
        except ValueError:
            return Response(400, b"Invalid k parameter", _TEXT_HEADERS)

    raw_body = request.body
    if raw_body is None or len(raw_body) == 0:
        return Response(400, b"Invalid JSON payload", _TEXT_HEADERS)
    if len(raw_body) > _MAX_JSON_BODY_BYTES:
        return Response(413, b"Payload Too Large", _TEXT_HEADERS)
    try:
        decoded = decode_json(raw_body)
        transformed = transform_json_value(decoded, shift)
        payload = encode_json_bytes(transformed)
    except (msgspec.DecodeError, ValueError, UnicodeDecodeError, RecursionError):
        return Response(400, b"Invalid JSON payload", _TEXT_HEADERS)
    return Response(200, payload, _JSON_HEADERS)


async def _handle_async_db(
    pg_store: _PostgresStore | None,
    fallback_items: Sequence[AsyncDbItem],
    *,
    min_val: str | None,
    max_val: str | None,
    min_price: str | None,
    max_price: str | None,
    limit: str | None,
) -> Response:
    """Query 9-column ``items`` filtered by ``[min, max]`` or ``min_price``/``max_price``."""
    raw_min = min_val if min_val is not None and min_val.strip() else min_price
    raw_max = max_val if max_val is not None and max_val.strip() else max_price
    resolved_min = _parse_int_or_default(raw_min, 0)
    resolved_max = _parse_int_or_default(raw_max, 10_000)
    resolved_limit = max(1, min(50, _parse_int_or_default(limit, 50)))
    if resolved_min > resolved_max:
        return Response(200, encode_json_bytes(AsyncDbResponse(items=[], count=0)), _JSON_HEADERS)
    if pg_store is not None:
        items = await pg_store.fetch_items(resolved_min, resolved_max, resolved_limit)
    else:
        items = [item for item in fallback_items if resolved_min <= item.price <= resolved_max][:resolved_limit]
    return Response(200, encode_json_bytes(AsyncDbResponse(items=items, count=len(items))), _JSON_HEADERS)


def create_app(
    *,
    dataset_path: str = _DEFAULT_DATASET_PATH,
    static_dir: str | Path = _DEFAULT_STATIC_DIR,
    template_dir: str | Path | None = None,
    database_url: str | None = None,
) -> Vertebra:
    """Create the flagship HttpArena Standard-mode ``Vertebra`` application."""
    dataset = load_dataset(dataset_path)
    resolved_static_dir = Path(static_dir)
    resolved_template_dir = _DEFAULT_TEMPLATE_DIR if template_dir is None else Path(template_dir)
    renderer = _FortunesRenderer(resolved_template_dir)
    fallback_fortunes = _fallback_fortunes()
    fallback_items = _fallback_items()

    resolved_dsn = (os.environ.get("DATABASE_URL", "") if database_url is None else database_url).strip()
    max_conn = max(1, _parse_int_or_default(os.environ.get("DATABASE_MAX_CONN"), 256))
    pg_store = _PostgresStore(resolved_dsn, max_conn) if resolved_dsn else None

    plugins: list[Any] = []
    if resolved_static_dir.is_dir():
        plugins.append(
            StaticFilesPlugin(
                StaticFilesConfig(
                    path="/static",
                    directories=(resolved_static_dir,),
                    precompressed=True,
                )
            )
        )

    application = Vertebra(
        compression_config=CompressionConfig(
            backend="gzip",
            minimum_size=256,
            exclude_content_types=("application/octet-stream", "text/plain"),
        ),
        plugins=plugins,
    )

    if pg_store is not None:

        @application.on_shutdown
        async def _close_postgres() -> None:
            """Drain loop-bound PostgreSQL pools on worker shutdown."""
            await pg_store.close_all()

    @application.route("/baseline11", http_method=("GET", "POST"))
    def baseline11(request: Request) -> Response:
        """Sum integer query parameters and optional integer POST body."""
        return _handle_baseline11(request)

    @application.get("/baseline2")
    def baseline2(a: int = 0, b: int = 0) -> Response:
        """Sum integer query parameters ``a`` and ``b`` for HTTP/2 baselines."""
        return Response(200, str(a + b).encode("ascii"), _TEXT_HEADERS)

    @application.get("/pipeline")
    def pipeline() -> Response:
        """Return ``ok`` for HTTP/1.1 pipelined throughput checks."""
        return Response(200, b"ok", _TEXT_HEADERS)

    @application.get("/delay/{ms}")
    async def delay(ms: int) -> Response:
        """Sleep ``ms`` milliseconds when positive and return ``str(ms)``."""
        if ms < 0:
            return Response(400, b"Invalid delay parameter", _TEXT_HEADERS)
        if ms > 0:
            await asyncio.sleep(ms / 1000.0)
        return Response(200, str(ms).encode("ascii"), _TEXT_HEADERS)

    @application.get("/json/{count}")
    def json_catalog(count: int, m: int = 1) -> Response:
        """Slice ``dataset[:count]`` and compute ``total = price * quantity * m``."""
        if count < 0:
            return Response(400, b"Invalid count parameter", _TEXT_HEADERS)
        sliced = dataset[:count]
        computed = [{**item, "total": item["price"] * item["quantity"] * m} for item in sliced]
        return Response(200, encode_json_bytes({"items": computed, "count": len(computed)}), _JSON_HEADERS)

    @application.post("/json")
    def json_transform(request: Request, k: str | None = None) -> Response:
        """Strictly parse RFC 8259 JSON up to 1 MiB and reverse/rotate every array."""
        return _handle_json_transform(request, k)

    @application.post("/echo")
    def echo(request: Request) -> Response:
        """Echo the exact request payload bytes as ``application/octet-stream``."""
        payload = request.body or b""
        return Response(200, payload, _OCTET_HEADERS)

    @application.websocket("/ws")
    async def ws_echo(socket: WebSocket) -> None:
        """Echo incoming text and binary WebSocket frames until disconnect."""
        await socket.accept()
        try:
            while True:
                message = await socket.receive()
                text = message.get("text")
                if text is not None:
                    await socket.send_text(str(text))
                else:
                    payload = message.get("bytes")
                    if payload is not None:
                        await socket.send_bytes(bytes(payload))
        except WebSocketDisconnect:
            return

    @application.get("/async-db")
    async def async_db(
        min: str | None = None,
        max: str | None = None,
        min_price: str | None = None,
        max_price: str | None = None,
        limit: str | None = None,
    ) -> Response:
        """Query 9-column ``items`` filtered by ``[min, max]`` or ``min_price``/``max_price``."""
        return await _handle_async_db(
            pg_store,
            fallback_items,
            min_val=min,
            max_val=max,
            min_price=min_price,
            max_price=max_price,
            limit=limit,
        )

    @application.get("/fortunes")
    async def fortunes() -> Response:
        """Query ``fortune`` rows, append the runtime row, sort, and render HTML."""
        rows = await pg_store.fetch_fortunes() if pg_store is not None else list(fallback_fortunes)
        rows.append(FortuneRow(id=0, message=_RUNTIME_FORTUNE_MESSAGE))
        rows.sort(key=lambda row: row.message)
        return Response(200, renderer.render(rows), _HTML_HEADERS)

    return application


app: Vertebra = create_app()
