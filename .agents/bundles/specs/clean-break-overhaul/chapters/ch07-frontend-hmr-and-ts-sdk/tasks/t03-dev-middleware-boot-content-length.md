---
type: Task
id: "ch07:t03"
chapter_id: ch07-frontend-hmr-and-ts-sdk
title: "Fix DevMiddleware /__vertebra/hmr-boot.js, content-length recalculation, and remove /__vertebra/ws"
description: "Remove the broken Python ASGI /__vertebra/ws WebSocket endpoint from framework/dev.py, serve CSP-safe external /__vertebra/hmr-boot.js calling initHotReload(), buffer HTML responses to recalculate content-length after injection, and forward TypeBridge invalidation through HmrNotifier."
worksheet_format: full
status: stable
state: completed
priority: high
verification_strategy: regression_tdd
depends_on:
  - "ch07:t02"
read_set:
  - "src/py/vertebra/framework/dev.py:1-56"
  - "src/py/vertebra/framework/dev.py:120-257"
  - "src/py/vertebra/framework/dev.py:258-321"
  - "src/py/tests/unit/framework/test_dev_middleware.py:1-245"
  - "src/py/tests/unit/build/test_assets.py:98-117"
files:
  - src/py/vertebra/framework/dev.py
tests:
  - src/py/tests/unit/framework/test_dev_middleware.py
estimated_loc: 180
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: null
claimed_at: null
commit: 7346f650
sources:
  - id: dev-middleware
    resource: "repo:src/py/vertebra/framework/dev.py::DevMiddleware"
    title: "Dev middleware script injection and legacy WebSocket endpoint"
  - id: codegen-watch
    resource: "repo:src/py/vertebra/build/codegen/_watch.py::HmrNotifier"
    title: "HMR signal notifier posting to Rust /__vertebra/hmr/signal"
tags:
  - python
  - hmr
  - asgi
  - csp
---

# Task ch07:t03 — Fix DevMiddleware /__vertebra/hmr-boot.js, content-length recalculation, and remove /__vertebra/ws

## Objective & Scope Boundary

Repair all four `DevMiddleware` defects in `src/py/vertebra/framework/dev.py`[^dev-middleware]:

1. Remove the broken in-process Python ASGI WebSocket handler (`handle_ws`, `_ws_clients`, `broadcast_hmr_event`, and the `/__vertebra/ws` branch in `__call__`), forwarding all WebSocket scopes directly to `self.app` because Rust `hmr.rs` owns `/__vertebra/hmr`.
2. Serve CSP-safe external `HMR_BOOT_PATH = "/__vertebra/hmr-boot.js"` (`GET`/`HEAD`, `Cache-Control: no-store`, exact `Content-Length`, `Allow: GET, HEAD` on `405`, aligned with Rust `hmr.rs`) importing `initHotReload` from `"/__vertebra/client/hmr/index.js"` and invoking `initHotReload()`, and inject `<script type="module" src="/__vertebra/hmr-boot.js"></script>` into eligible HTML responses.
3. Buffer `http.response.start` and `http.response.body` chunks for uncompressed `text/html` responses and insert the script before the last closing `</body>` tag (case-insensitive). Strip both `content-length` and `transfer-encoding` (RFC 9112 section 6.3), then write the exact `content-length`.
4. Tighten `/__vertebra/client/` path containment in `handle_dev_request` by rejecting leading `/` or `\` paths with `403` and verifying source fallback candidates satisfy `candidate.resolve().is_relative_to(ts_src_dir)`.

Also wire `TypeBridge.invalidate()` in `DevMiddleware` to an optional `HmrNotifier`[^codegen-watch] (`hmr_base_url` or `hmr_notifier` constructor kwargs) and remove the unused `from __future__ import annotations`, `asyncio`, `contextlib`, `decode_json`, and `encode_json` imports from `dev.py`. Keep zero inline `#` comments in Python.

## Bounded Read Manifest

- `src/py/vertebra/framework/dev.py:1-56` — imports, `__all__`, legacy `broadcast_hmr_event`, and `TypeAssets`.
- `src/py/vertebra/framework/dev.py:120-257` — `DevMiddleware`, HTML injection, `handle_dev_request`, and `send_response`.
- `src/py/vertebra/framework/dev.py:258-321` — legacy `handle_ws`, `_handle_assets_invalidated`, and `_ws_clients`.
- `src/py/tests/unit/framework/test_dev_middleware.py:1-245` — existing unit tests to migrate and expand.
- `src/py/tests/unit/build/test_assets.py:98-117` — external caller verifying `DevMiddleware` serves `/__vertebra/client/fixture.wasm` (keep constructor backwards-compatible with `DevMiddleware(app, type_bridge)`).

## Symbol & Signature Contracts

Update `src/py/vertebra/framework/dev.py`:

1. **Exports (`__all__`)**:
   - `("ASGIApp", "DevMiddleware", "HMR_BOOT_PATH", "TypeAssets", "TypeBridge")` — remove `"broadcast_hmr_event"`.
2. **Module constants**:
   - `HMR_BOOT_PATH: Final = "/__vertebra/hmr-boot.js"`
   - `_HMR_BOOT_SCRIPT: Final = b'import { initHotReload } from "/__vertebra/client/hmr/index.js";\ninitHotReload();\n'`
   - `_HMR_SCRIPT_TAG: Final = b'<script type="module" src="/__vertebra/hmr-boot.js"></script>'`
   - `_BODY_CLOSE_RE: Final = re.compile(rb"</body\s*>", re.IGNORECASE)`
3. **`DevMiddleware.__init__`**:
   ```python
   def __init__(
       self,
       app: ASGIApp,
       type_bridge: TypeBridge,
       *,
       hmr_base_url: str | None = None,
       hmr_notifier: HmrNotifier | None = None,
   ) -> None:
   ```
   - Set `self._hmr_notifier = hmr_notifier if hmr_notifier is not None else (HmrNotifier(hmr_base_url) if hmr_base_url else None)`.
   - Register `type_bridge.on_invalidate = self._handle_assets_invalidated`.
4. **`DevMiddleware.__call__`**:
   - If `scope["type"] != "http"`: delegate directly to `await self.app(scope, receive, send)` (zero `/__vertebra/ws` interception).
   - If `path.startswith("/__vertebra/")`: delegate to `await self.handle_dev_request(scope, receive, send)` and return.
   - For all other HTTP paths, wrap `send` using closure-local state (`buffered_start: dict[str, Any] | None = None`, `chunks: list[bytes] = []`, `method = str(scope.get("method", "GET")).upper()`):
     - On `http.response.start`:
       - Determine eligibility via helper `_should_inject_html(method, status, headers)`:
         - Return `False` if `method == "HEAD"` or `status in {204, 304}`.
         - Inspect headers case-insensitively (`k.lower()`): require `"text/html"` in `content-type` (lowercased) and `content-encoding` absent or `"identity"`.
       - If eligible: store `buffered_start = message` without calling `await send(message)` yet.
       - Otherwise: call `await send(message)` immediately.
     - On `http.response.body`:
       - If `buffered_start is None`: pass through `await send(message)`.
       - Otherwise: append `bytes(message.get("body", b""))` to `chunks`; if `message.get("more_body", False)` is `True`, return immediately.
       - On final chunk (`not message.get("more_body", False)`):
         - Compute `full_body = b"".join(chunks)` and `injected_body = _inject_hmr_script(full_body)` (inserts `_HMR_SCRIPT_TAG` immediately before the last match of `_BODY_CLOSE_RE` if any match exists; otherwise leaves `full_body` unchanged).
         - Rebuild headers from `buffered_start.get("headers", [])` removing any existing `content-length` and `transfer-encoding` headers (case-insensitive: `k.lower() not in {b"content-length", b"transfer-encoding"}`) and appending `(b"content-length", str(len(injected_body)).encode("ascii"))`.
         - Send `{**buffered_start, "headers": updated_headers}` followed by `{**message, "body": injected_body, "more_body": False}`.
         - Reset `buffered_start = None` and `chunks.clear()`.
     - Any other ASGI message type: pass through `await send(message)`.
5. **`DevMiddleware.handle_dev_request` & `send_response`**:
   - Extend `send_response(self, send: Any, body: bytes, content_type: str, status: int = 200, *, cache_control: str = "no-cache", extra_headers: Sequence[tuple[bytes, bytes]] = (), head_only: bool = False) -> None`: emits `content-length: str(len(body))`, `cache-control: cache_control`, and `extra_headers`, sending `b""` in `http.response.body` when `head_only` is `True`.
   - Handle `path == HMR_BOOT_PATH`:
     - Read `method = str(scope.get("method", "GET")).upper()`.
     - If `method not in {"GET", "HEAD"}`: call `await self.send_response(send, b"Method Not Allowed", "text/plain", status=405, extra_headers=((b"allow", b"GET, HEAD"),))`.
     - Otherwise call `await self.send_response(send, _HMR_BOOT_SCRIPT, "application/javascript; charset=utf-8", cache_control="no-store", head_only=(method == "HEAD"))` (matching Rust `hmr.rs` headers and `HEAD` semantics identically).
   - Keep `_ASSET_ROUTES` and `/__vertebra/client/` asset lookup intact (with `content-type: application/javascript; charset=utf-8` for `.js` files) with strict path containment:
     - Reject `rel_client_path` with `403 Forbidden` if `rel_client_path.startswith(("/", "\\"))` or `"\\"` in `rel_client_path` or `"\x00"` in `rel_client_path` or `Path(rel_client_path).is_absolute()` or `".."` in `Path(rel_client_path).parts`.
     - Resolve `ts_src_dir = (Path(__file__).resolve().parents[3] / "ts" / "vertebra-client" / "src").resolve()`, and before reading any `src_candidate`, verify `src_candidate.resolve().is_relative_to(ts_src_dir)`.
6. **`DevMiddleware._handle_assets_invalidated`**:
   - If `self._hmr_notifier is not None`: call `self._hmr_notifier.notify_types_update(version=assets.version)`.

## Edge Cases & Error Semantics

- Multi-chunk HTML responses where `</body>` is split across two `http.response.body` frames (for example `b"</bo"` + `b"dy>"`) must still inject the script once and emit the exact combined `content-length`.
- Responses with mixed-case `Content-Length` or `Transfer-Encoding: chunked` headers must strip both before appending a single `content-length` matching `len(injected_body)` (never emitting both `transfer-encoding` and `content-length`).
- Direct ASGI requests to `/__vertebra/client//tmp/foo.js`, `/__vertebra/client/\tmp\foo.js`, or `/__vertebra/client/../dev.py` must return `403 Forbidden` and never read files outside `ts_src_dir`.
- HTML fragments lacking `</body>` pass through unmodified without script injection while preserving accurate `content-length`.
- Gzip/brotli/zstd-encoded HTML responses (`Content-Encoding: gzip`) stream straight through unbuffered and untouched.
- `HEAD` requests to HTML routes pass through unbuffered so original headers and empty body stay intact.
- All WebSocket requests (including `/__vertebra/ws` or `/__vertebra/ws/chat`) forward straight to `self.app` without interception.

## Public-Seam Test Blueprint

Rewrite and expand `src/py/tests/unit/framework/test_dev_middleware.py`:

1. Remove legacy `_ws_clients`, `broadcast_hmr_event`, and `handle_ws` tests; verify `broadcast_hmr_event` is no longer exported from `vertebra.framework.dev` and that WebSocket scopes (including `/__vertebra/ws`) pass directly through to `self.app`.
2. Verify `GET /__vertebra/hmr-boot.js` returns `200`, `application/javascript; charset=utf-8`, `cache-control: no-store`, exact `content-length`, and body importing `initHotReload` from `/__vertebra/client/hmr/index.js` and invoking `initHotReload()`; verify `HEAD` returns empty body with matching `content-length` and `cache-control: no-store`; verify `POST` returns `405` with `Allow: GET, HEAD`.
3. Verify `/__vertebra/client/index.js` and `/__vertebra/client/hmr/index.js` serve `200` from the wheel bundle or source fallback, and verify `/__vertebra/client//tmp/foo.js`, `/__vertebra/client/\tmp\foo.js`, and `/__vertebra/client/../dev.py` return `403 Forbidden`.
4. Verify `WelcomePageRenderer` HTML injection inserts `<script type="module" src="/__vertebra/hmr-boot.js"></script>` (zero inline script code) and updates `content-length` to equal `len(body["body"])` exactly (replacing any pre-existing `Content-Length` header without duplicates).
5. Verify multi-chunk HTML where `</body>` spans two chunks and the inner app sends `Transfer-Encoding: chunked` injects once before the final `</body>`, strips `transfer-encoding`, and sets exact `content-length`.
6. Verify HTML fragments without `</body>`, `HEAD` requests, `204`/`304` responses, and `Content-Encoding: gzip` HTML responses are not corrupted.
7. Verify `TypeBridge.invalidate()` invokes `hmr_notifier.notify_types_update(version=bridge.version)` when configured, and is a no-op when `hmr_notifier` is omitted.
8. Keep existing `schemas.valibot.ts` and `pkgutil.get_data` `OSError` fallthrough tests passing.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/framework/dev.py src/py/tests/unit/framework/test_dev_middleware.py
uv run --no-sync ruff format --check src/py/vertebra/framework/dev.py src/py/tests/unit/framework/test_dev_middleware.py
uv run --no-sync mypy src/py/vertebra/framework/dev.py src/py/tests/unit/framework/test_dev_middleware.py
uv run --no-sync pytest src/py/tests/unit/framework/test_dev_middleware.py src/py/tests/unit/build/test_assets.py -q --tb=short
```

## Acceptance Criteria

- `handle_ws`, `_ws_clients`, `broadcast_hmr_event`, and `/__vertebra/ws` handling are deleted from `src/py/vertebra/framework/dev.py`.
- `DevMiddleware` serves CSP-safe `GET|HEAD /__vertebra/hmr-boot.js` (`Cache-Control: no-store`, `Allow: GET, HEAD`), injects `<script type="module" src="/__vertebra/hmr-boot.js"></script>`, strips both `content-length` and `transfer-encoding` before emitting exact `content-length`, and rejects leading `/`/`\` or escaping `/__vertebra/client/` paths with `403`.
- `TypeBridge.invalidate()` signals Rust `hmr.rs` via `HmrNotifier.notify_types_update` when configured.
- Ruff, Mypy, `test_dev_middleware.py`, and `test_assets.py` pass with zero errors and zero inline `#` comments.

## Notes & Discoveries

- `src/py/tests/unit/build/test_assets.py:112` instantiates `DevMiddleware(app, TypeBridge(tmp_path))` with two positional arguments; keeping `hmr_base_url` and `hmr_notifier` keyword-only with `None` defaults preserves full caller compatibility.

Bypass partial, encoded and bodyless responses, preserve repeated headers, and discard stale validators after an edit. Serve the same boot module as the native server.
