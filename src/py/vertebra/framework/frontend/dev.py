"""Serve development assets and inject the native hot reload client into HTML."""

import hashlib
import http.client
import logging
import pkgutil
import re
import time
import urllib.error
import urllib.request
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import Any, ClassVar, Final, Protocol

import msgspec

from vertebra.utils.concurrency import run_sync
from vertebra.utils.serializers import encode_json_bytes

__all__ = ("HMR_BOOT_PATH", "ASGIApp", "DevMiddleware", "HmrNotifier", "TypeAssets", "TypeBridge")

logger = logging.getLogger(__name__)

HMR_BOOT_PATH: Final = "/__vertebra/hmr-boot.js"
_HMR_BOOT_SCRIPT: Final = b'import { initHotReload } from "/__vertebra/client/hmr/index.js";\ninitHotReload();\n'
_HMR_SCRIPT_TAG: Final = b'<script type="module" src="/__vertebra/hmr-boot.js"></script>'
_BODY_CLOSE_RE: Final = re.compile(rb"</body\s*>", re.IGNORECASE)
_MAX_HTML_BYTES: Final = 8 * 1024 * 1024
_CLIENT_SRC: Final = (Path(__file__).resolve().parents[4] / "ts" / "vertebra-client" / "src").resolve()


class ASGIApp(Protocol):
    """Protocol for an ASGI 3.0 callable."""

    async def __call__(self, scope: dict[str, Any], receive: Any, send: Any, /) -> None: ...


def _should_inject_html(method: str, status: int, headers: Sequence[tuple[bytes, bytes]]) -> bool:
    if method == "HEAD" or status < 200 or status in (204, 205, 206, 304):
        return False
    html = False
    for name, value in headers:
        field = name.lower()
        if field == b"content-type":
            html = value.partition(b";")[0].strip().lower() == b"text/html"
        elif field == b"content-range" or (field == b"content-encoding" and value.strip().lower() != b"identity"):
            return False
    return html


def _inject_hmr_script(body: bytes) -> bytes:
    if _HMR_SCRIPT_TAG in body:
        return body
    offset = max((match.start() for match in _BODY_CLOSE_RE.finditer(body)), default=-1)
    return body if offset < 0 else body[:offset] + _HMR_SCRIPT_TAG + body[offset:]


def _client_asset(path: str) -> tuple[bytes, str] | None:
    candidates = [path, f"{path}.js", f"{path}/index.js"]
    if path.endswith(".js"):
        candidates.append(f"{path[:-3]}/index.js")
    for candidate in candidates:
        try:
            data = pkgutil.get_data("vertebra", f"server/_js/bundle/{candidate}")
        except OSError:
            continue
        if data is not None:
            if candidate.endswith(".json"):
                return data, "application/json"
            if candidate.endswith(".wasm"):
                return data, "application/wasm"
            if candidate.endswith(".d.ts"):
                return data, "application/typescript"
            return data, "application/javascript; charset=utf-8"

    if _CLIENT_SRC.is_dir():
        stem = path.removesuffix(".d.ts").removesuffix(".js")
        for suffix in (".ts", ".tsx", "/index.ts", "/index.tsx"):
            source = (_CLIENT_SRC / f"{stem}{suffix}").resolve()
            if source.is_relative_to(_CLIENT_SRC) and source.is_file():
                content_type = (
                    "application/typescript" if path.endswith(".d.ts") else "application/javascript; charset=utf-8"
                )
                return source.read_bytes(), content_type
    return None


class TypeAssets(msgspec.Struct, frozen=True, gc=False):
    """Container for generated type assets."""

    version: str = ""
    ts_declarations: str = ""
    zod_schemas: str = ""
    routes: str = ""
    manifest: str = ""
    timestamp: float = msgspec.field(default_factory=time.time)
    valibot_schemas: str = ""


class TypeBridge:
    """Manage delivery of generated types, validation schemas, and route manifests."""

    def __init__(
        self,
        codegen_dir: Path | str,
        on_invalidate: Callable[[TypeAssets], None] | None = None,
    ) -> None:
        self.codegen_dir = Path(codegen_dir)
        self._on_invalidate = on_invalidate
        self._cache: TypeAssets | None = None

    @property
    def on_invalidate(self) -> Callable[[TypeAssets], None] | None:
        """Callback invoked with refreshed ``TypeAssets`` on cache invalidation, or None."""
        return self._on_invalidate

    @on_invalidate.setter
    def on_invalidate(self, callback: Callable[[TypeAssets], None] | None) -> None:
        """Set the invalidation callback."""
        self._on_invalidate = callback

    @property
    def version(self) -> str:
        """Current 12-character SHA-256 hex digest of generated type assets."""
        return self.get_assets().version

    def get_assets(self) -> TypeAssets:
        """Return the current type assets, rebuilding the cache if needed."""
        if self._cache is not None:
            return self._cache

        ts_path = self.codegen_dir / "types.d.ts"
        zod_path = self.codegen_dir / "schemas.zod.ts"
        valibot_path = self.codegen_dir / "schemas.valibot.ts"
        routes_path = self.codegen_dir / "routes.ts"
        manifest_path = self.codegen_dir / "manifest.json"

        ts_content = ts_path.read_text(encoding="utf-8") if ts_path.exists() else ""
        zod_content = zod_path.read_text(encoding="utf-8") if zod_path.exists() else ""
        valibot_content = valibot_path.read_text(encoding="utf-8") if valibot_path.exists() else ""
        routes_content = routes_path.read_text(encoding="utf-8") if routes_path.exists() else ""
        manifest_content = manifest_path.read_text(encoding="utf-8") if manifest_path.exists() else "{}"

        combined = ts_content + zod_content + valibot_content + routes_content + manifest_content
        version = hashlib.sha256(combined.encode()).hexdigest()[:12]

        self._cache = TypeAssets(
            version=version,
            ts_declarations=ts_content,
            zod_schemas=zod_content,
            routes=routes_content,
            manifest=manifest_content,
            valibot_schemas=valibot_content,
        )
        return self._cache

    def invalidate(self) -> None:
        """Clear the asset cache to force a reload on next access and notify callback."""
        self._cache = None
        if self._on_invalidate is not None:
            self._on_invalidate(self.get_assets())


class HmrNotifier:
    """Notify the Rust HMR endpoint after code generation completes."""

    def __init__(self, base_url: str = "http://127.0.0.1:8000") -> None:
        self._url = f"{base_url.rstrip('/')}/__vertebra/hmr/signal"

    def notify(self) -> None:
        """Notify the browser that generated types changed."""
        self.notify_types_update()

    def notify_types_update(self, version: str = "") -> None:
        """Send the new schema version when available."""
        event = {"type": "types-update"}
        if version:
            event["version"] = version
        self._post_event(event)

    def notify_reload(self, reason: str = "") -> None:
        """Request a page reload after a successful build."""
        event = {"type": "full-reload"}
        if reason:
            event.update(reason=reason, path=reason)
        self._post_event(event)

    def notify_css_update(self, path: str) -> None:
        """Refresh a stylesheet in place."""
        self._post_event({"type": "css-update", "path": path})

    def notify_update(self, paths: Sequence[str]) -> None:
        """Send individual stylesheet changes or one mixed module update."""
        if not paths:
            return
        if all(path.lower().endswith(".css") for path in paths):
            for path in paths:
                self.notify_css_update(path)
        else:
            self._post_event({"type": "update", "path": paths[0], "updates": list(paths)})

    def _post_event(self, payload: dict[str, Any]) -> None:
        try:
            request = urllib.request.Request(
                self._url, data=encode_json_bytes(payload), headers={"Content-Type": "application/json"}, method="POST"
            )
            with urllib.request.urlopen(request, timeout=1):
                return
        except (urllib.error.URLError, OSError, http.client.HTTPException):
            logger.debug(
                "HMR signal to %s failed (is the server running?)",
                self._url,
                exc_info=True,
            )


class DevMiddleware:
    """Serve development assets and connect HTML pages to the native HMR socket."""

    _ASSET_ROUTES: ClassVar[dict[str, tuple[str, str]]] = {
        "/__vertebra/types.d.ts": ("ts_declarations", "application/typescript"),
        "/__vertebra/types/version": ("version", "text/plain"),
        "/__vertebra/schemas.zod.ts": ("zod_schemas", "application/typescript"),
        "/__vertebra/schemas.valibot.ts": ("valibot_schemas", "application/typescript"),
        "/__vertebra/routes.ts": ("routes", "application/typescript"),
        "/__vertebra/manifest.json": ("manifest", "application/json"),
    }

    def __init__(
        self,
        app: ASGIApp,
        type_bridge: TypeBridge,
        *,
        hmr_base_url: str | None = None,
        hmr_notifier: HmrNotifier | None = None,
    ) -> None:
        self.app = app
        self.type_bridge = type_bridge
        self._hmr_notifier = hmr_notifier
        if hmr_notifier is None and hmr_base_url:
            self._hmr_notifier = HmrNotifier(hmr_base_url)
        type_bridge.on_invalidate = self._handle_assets_invalidated

    def _handle_assets_invalidated(self, assets: TypeAssets) -> None:
        if self._hmr_notifier is not None:
            self._hmr_notifier.notify_types_update(version=assets.version)

    async def __call__(self, scope: dict[str, Any], receive: Any, send: Any) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return
        if scope["path"].startswith("/__vertebra/"):
            await self.handle_dev_request(scope, receive, send)
            return

        method = str(scope.get("method", "GET")).upper()
        start: dict[str, Any] | None = None
        chunks: list[bytes] = []
        size = 0

        async def wrapped_send(message: dict[str, Any]) -> None:
            nonlocal start, size
            if message["type"] == "http.response.start" and _should_inject_html(
                method, message["status"], message.get("headers", ())
            ):
                start = message
                return
            if start is None:
                await send(message)
                return
            if message["type"] != "http.response.body" or size + len(message.get("body", b"")) > _MAX_HTML_BYTES:
                await send(start)
                start = None
                for chunk in chunks:
                    await send({"type": "http.response.body", "body": chunk, "more_body": True})
                chunks.clear()
                await send(message)
                return
            chunk = bytes(message.get("body", b""))
            if chunk:
                chunks.append(chunk)
                size += len(chunk)
            if message.get("more_body", False):
                return

            body = _inject_hmr_script(b"".join(chunks))
            chunks.clear()
            discard = {b"content-length", b"transfer-encoding"}
            if len(body) != size:
                discard.update((b"etag", b"content-md5", b"digest", b"content-digest"))
            headers = [(k, v) for k, v in start.get("headers", ()) if k.lower() not in discard]
            headers.append((b"content-length", str(len(body)).encode()))
            await send({**start, "headers": headers})
            start = None
            await send({**message, "body": body, "more_body": False})

        await self.app(scope, receive, wrapped_send)

    async def handle_dev_request(self, scope: dict[str, Any], _receive: Any, send: Any) -> None:
        """Serve generated declarations, manifests and browser modules."""
        path = scope["path"]
        method = str(scope.get("method", "GET")).upper()
        head = method == "HEAD"
        if path == HMR_BOOT_PATH:
            if method not in ("GET", "HEAD"):
                await self.send_response(
                    send, b"Method Not Allowed", "text/plain", 405, extra_headers=((b"allow", b"GET, HEAD"),)
                )
                return
            await self.send_response(
                send,
                _HMR_BOOT_SCRIPT,
                "application/javascript; charset=utf-8",
                cache_control="no-store",
                head_only=head,
            )
            return
        if path in self._ASSET_ROUTES:
            attr_name, content_type = self._ASSET_ROUTES[path]
            content = getattr(self.type_bridge.get_assets(), attr_name)
            await self.send_response(send, content.encode(), content_type, head_only=head)
            return
        if path.startswith("/__vertebra/client/"):
            relative = path.removeprefix("/__vertebra/client/") or "index.js"
            if (
                any(char in relative for char in ("\\", "\x00"))
                or relative.startswith("/")
                or ".." in Path(relative).parts
                or Path(relative).is_absolute()
            ):
                await self.send_response(send, b"Forbidden", "text/plain", 403, head_only=head)
                return
            asset = await run_sync(_client_asset, relative)
            if asset is not None:
                await self.send_response(send, *asset, head_only=head)
                return
        await self.send_response(send, b"Not Found", "text/plain", 404, head_only=head)

    async def send_response(
        self,
        send: Any,
        body: bytes,
        content_type: str,
        status: int = 200,
        *,
        cache_control: str = "no-cache",
        extra_headers: Sequence[tuple[bytes, bytes]] = (),
        head_only: bool = False,
    ) -> None:
        """Send development asset metadata and omit the payload on HEAD."""
        headers = [
            (b"content-type", content_type.encode()),
            (b"content-length", str(len(body)).encode()),
            (b"cache-control", cache_control.encode()),
            *extra_headers,
        ]
        await send({"type": "http.response.start", "status": status, "headers": headers})
        await send({"type": "http.response.body", "body": b"" if head_only else body})
