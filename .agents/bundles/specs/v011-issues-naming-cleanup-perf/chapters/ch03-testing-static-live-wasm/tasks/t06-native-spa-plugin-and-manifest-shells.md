---
type: Task
id: "ch03-testing-static-live-wasm:t06"
chapter_id: ch03-testing-static-live-wasm
title: "Native SPAPlugin, SPA fallback routing, and AssetManifest HTML shells with Early Hints and CSP nonces"
description: "Add SPAConfig and SPAPlugin to vertebra.framework.static with SPA fallback, segment-boundary exclude_prefixes, Rust offload parity, and AssetManifest HTML shell rendering."
worksheet_format: full
status: draft
state: completed
priority: high
verification_strategy: integration_acceptance
depends_on:
  - "ch03-testing-static-live-wasm:t05"
read_set:
  - "src/py/vertebra/framework/static.py:1-260"
  - "src/py/vertebra/framework/_app.py:305-320"
  - "src/py/vertebra/framework/__init__.py:10-40"
  - "src/py/vertebra/framework/__init__.py:240-335"
  - "src/py/vertebra/framework/__init__.py:405-466"
  - "src/py/vertebra/build/_assets.py:83-251"
  - "src/py/vertebra/framework/vite.py:123-165"
files:
  - src/py/vertebra/framework/static.py
  - src/py/vertebra/framework/__init__.py
tests:
  - src/py/tests/unit/framework/test_static_spa.py
estimated_loc: 245
plan_revision: 1
plan_commit: 13bb251
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: src-build-assets
    resource: src/py/vertebra/build/_assets.py
    title: "AssetManifest, ResolvedAssetTags, and EarlyHintsSpec"
  - id: src-app
    resource: src/py/vertebra/framework/_app.py
    title: "Vertebra on_app_ready hook and route registration"
  - id: src-framework-init
    resource: src/py/vertebra/framework/__init__.py
    title: "Lazy exports for vertebra.framework"
tags:
  - spa
  - static-files
  - plugins
  - early-hints
  - csp
completed_at: 2026-12-09T22:34:11Z
blocked_reason: null
---

# Task t06 — Native `SPAPlugin`, SPA Fallback Routing, and `AssetManifest` HTML Shells

## Objective & Scope Boundary

Add `SPAConfig` and `SPAPlugin(InitPlugin)` to `src/py/vertebra/framework/static.py` (created in `t05`) and lazily re-export them from `src/py/vertebra/framework/__init__.py` [^src-framework-init]. Support disk `index.html` SPAs offloaded directly to Rust. Also support `AssetManifest` [^src-build-assets] shells and custom `index_file` SPAs that offload static assets to Rust and route shell rendering to Python `GET`/`HEAD` handlers via `on_app_ready` [^src-app].

Out of scope for this task: build-time `html_template` generation in `build/spa.py` (`ch04`) and Rust static mount changes (`t03`).

## Bounded Read Manifest

- `src/py/vertebra/framework/static.py:1-260` — `StaticFilesConfig`, `StaticFilesPlugin`, `_validate_and_decode_rel_path`, and shared file/sidecar helpers from `t05`.
- `src/py/vertebra/framework/_app.py:305-320` — `Vertebra.__init__` route registration and `on_app_ready` invocation.
- `src/py/vertebra/framework/__init__.py:10-40` — `TYPE_CHECKING` imports.
- `src/py/vertebra/framework/__init__.py:240-335` — `__all__` and `__lazy_modules__`.
- `src/py/vertebra/framework/__init__.py:405-466` — `_EXPORT_MAP`.
- `src/py/vertebra/build/_assets.py:83-251` — `EarlyHintsSpec`, `ResolvedAssetTags`, `AssetManifest.from_file`, and `AssetManifest.resolve_entry`.
- `src/py/vertebra/framework/vite.py:123-165` — CSP nonce escaping and manifest resolution conventions.

## Symbol & Signature Contracts

### Additions in `src/py/vertebra/framework/static.py`

1. `class SPAConfig(msgspec.Struct, frozen=True, kw_only=True)`:
   - `directory: Path | str` — coerced to `Path` in `__post_init__`.
   - `path: str = "/"` — normalized to `"/"` or `f"/{stripped}"`; validated with the same rules as `StaticFilesConfig.path`.
   - `index_file: str = "index.html"` — must be a clean relative filename without leading `"/"`, `"\\"`, `".."`, or NUL bytes; raise `ValueError` otherwise.
   - `exclude_prefixes: tuple[str, ...] = ()` — normalized segment-boundary exclusion prefixes.
   - `follow_symlinks: bool = False`
   - `headers: dict[str, str] = msgspec.field(default_factory=dict)`
   - `precompressed: bool = True`
   - `immutable_max_age: int = 31_536_000`
   - `default_max_age: int = 0`
   - `manifest: AssetManifest | Path | str | None = None` — parsed manifest or path/directory loaded via `AssetManifest.from_file`.
   - `entry: str | None = None` — manifest entrypoint key; when `manifest` is provided and `entry` is `None`, select the sole `is_entry=True` entry or raise `ValueError` when missing or ambiguous.
   - `asset_url: str | None = None` — asset URL base for `AssetManifest.resolve_entry`; defaults to `"/"` when `path == "/"` or `f"{path}/"` otherwise.
   - `title: str = "Vertebra"` — HTML-escaped `<title>` used in manifest shells.
   - `root_id: str = "app"` — root element `id` validated against `^[A-Za-z][A-Za-z0-9:._-]*$`.
   - `csp_nonce: str | Callable[[Request], str | None] | None = None` — static nonce or per-request resolver.
   - `emit_early_hints: bool = True` — emit `Link` header from `EarlyHintsSpec.to_link_header()` and store `EarlyHintsSpec` in `request.state["early_hints"]`.
   - `preload_dynamic: bool = False`
   - `def to_offload_spec(self) -> StaticMountOffloadSpec`:
     - Set `offloads_html = (self.manifest is None and self.index_file == "index.html")`.
     - Compute `effective_exclude = self.exclude_prefixes`. When `self.manifest is not None`, append the mount-scoped index path (`f"/{self.index_file}"` or `f"{self.path}/{self.index_file}"`) if absent. This stops Rust offload from serving raw disk `index.html` around Python CSP nonce and Early Hints rendering.
     - Emit `StaticMountOffloadSpec(path_prefix=self.path, directories=(str(Path(self.directory).resolve()),), html_mode=offloads_html, send_as_attachment=False, headers=dict(self.headers), follow_symlinks=self.follow_symlinks, exclude_prefixes=effective_exclude, precompressed=self.precompressed, immutable_max_age=self.immutable_max_age, default_max_age=self.default_max_age)`.
2. Shared helper `_accepts_spa_fallback(cleaned_rel: str, headers: Mapping[str, str]) -> bool`:
   - Mirrors Rust `accepts_spa_fallback` (`src/rs/vertebra-http/src/response.rs:267-298`) identically:
     - Return `True` when `cleaned_rel == ""` (mount root).
     - Return `False` when the final `"/"`-delimited segment of `cleaned_rel` contains `"."`.
     - If `sec-fetch-dest` is present, return `value.strip().lower() in {"document", "frame", "iframe"}`.
     - Otherwise inspect `accept` (splitting comma-separated media ranges) and return `True` only when a range matches `"text/html"` (case-insensitive) with no `q <= 0.0` parameter. Both `Accept: application/json` and `Accept: */*` return `False`.
3. `class SPAPlugin(InitPlugin)`:
   - `__slots__ = ("_config", "_manifest", "_offloads_html", "_resolved_entry")`
   - `__init__(self, config: SPAConfig) -> None` — loads `AssetManifest` if `config.manifest` is a `Path | str`, validates/resolves `entry`, and computes `self._offloads_html = (self._manifest is None and config.index_file == "index.html")`.
   - `@property def config(self) -> SPAConfig`
   - `@property def manifest(self) -> AssetManifest | None`
   - `def render_shell(self, *, csp_nonce: str | None = None) -> tuple[bytes, EarlyHintsSpec]`:
     - Resolves `self._manifest.resolve_entry(entry, asset_url=..., csp_nonce=csp_nonce, preload_dynamic=self._config.preload_dynamic)` and renders a standards-compliant HTML5 shell (`<!doctype html>`, `<title>{escaped_title}</title>`, resolved stylesheet/preload/module tags, `<div id="{root_id}"></div>`).
   - `def on_app_init(self, app_config: AppConfig) -> AppConfig`:
     - Always appends `self._config.to_offload_spec()` to `app_config.static_mounts` and `_SPAMiddleware(self)` to `app_config.middleware`.
     - When `self._offloads_html` is `True` (disk `index.html` SPA): registers zero routes on `app_config.route_handlers` so Rust `resolve_route` observes unmatched paths and serves disk `index.html` directly.
     - When `self._offloads_html` is `False` (dynamic `AssetManifest` shell or custom `index_file != "index.html"`): appends an `on_app_ready` callback to `app_config.on_app_ready` that registers internal `GET` and `HEAD` fallback `Route(..., include_in_schema=False)` entries after user routes:
       - Mount root (`self._config.path`) only when no user route already claims that method (or `"ANY"`) at `self._config.path`.
       - Catch-all sub-path (`"/{spa_path:path}"` when `self._config.path == "/"` else `f"{self._config.path}/{{spa_path:path}}"`).
   - `def _handle_dynamic_shell(self, request: Request) -> Response`:
     - Handler invoked by the registered `GET`/`HEAD` fallback routes when `not self._offloads_html`.
     - Rejects `_is_excluded(request.path, self._config.exclude_prefixes)` with `NotFoundException()`.
     - Extracts `rel_path = _match_prefix(request.path, self._config.path)` and runs `_validate_and_decode_rel_path(rel_path)` (raw + `urllib.parse.unquote`), raising `NotFoundException()` on `_BlockedStaticPath`.
     - Checks eligibility: allow when `cleaned == ""`, when `self._manifest is not None and cleaned == self._config.index_file`, or when `_accepts_spa_fallback(cleaned, request.headers)` is `True`; otherwise raise `NotFoundException()`.
     - When `self._manifest is not None`: resolves nonce (`csp_nonce(request)` if callable else `csp_nonce`), renders via `render_shell(csp_nonce=nonce)`, sets `Content-Type: text/html; charset=utf-8`, `Cache-Control: public, max-age=0, must-revalidate`, custom `config.headers`, and empty body on `HEAD`. When `emit_early_hints=True` and `early_hints.links` is non-empty, sets the `Link` header and stores `early_hints` in `request.state["early_hints"]`.
     - Otherwise (custom `index_file != "index.html"`): resolves `index_file` safely inside `directory` (enforcing `follow_symlinks`) and builds the response via `_build_file_response` with non-fingerprinted `Cache-Control`.
4. `_SPAMiddleware`:
   - Bypasses immediately (`return await call_next(request)`) whenever `is_rust_offload_active()` is `True`. Under Rust ingress, Rust serves static assets for both modes, disk SPA fallback for `html_mode=True`, and routes dynamic shells to `_handle_dynamic_shell`.
   - When `not is_rust_offload_active()`:
     - For non-`GET`/`HEAD`, unmatched prefix, or `_is_excluded(req_path, exclude_prefixes)`: delegate straight to `await call_next(request)`.
     - Validate raw + `urllib.parse.unquote`-decoded `rel_path` via `_validate_and_decode_rel_path(rel_path)` and return `404` on `_BlockedStaticPath` (never falling back to HTML).
     - When `cleaned` is non-empty and not `(self._manifest is not None and cleaned == self._config.index_file)`: try `_resolve_safe_file`; return `404` on `_BlockedStaticPath`; if a real static asset exists on disk, serve it via `_build_file_response`.
     - Delegate `response = await call_next(request)`.
     - If `not self._offloads_html`: return `response` (the registered dynamic fallback route already handled shell rendering).
     - For disk SPAs (`self._offloads_html` is `True`): return `response` unless `response.status == 404`, `request.handler_id == 0`, `not request.state.get("_vertebra_mount_matched", False)` (matching Rust unmatched-route resolution so matched API handler `404`s are never overwritten), and `_accepts_spa_fallback(cleaned, request.headers)` is `True`. When all hold, serve `index_file` safely inside `directory` via `_build_file_response`.
5. Exports:
   - Add `"SPAConfig"` and `"SPAPlugin"` to `__all__` in `src/py/vertebra/framework/static.py`.
   - Add `"SPAConfig"` and `"SPAPlugin"` to `TYPE_CHECKING`, `__all__`, and `_EXPORT_MAP` in `src/py/vertebra/framework/__init__.py`.

## Edge Cases & Error Semantics

- **Matched route `404` preservation**: A matched API handler such as `@get("/users/{user_id:int}")` returning `404` has non-zero `request.handler_id` (and never hits `{spa_path:path}`), so it always returns `404` even with `Accept: text/html` and without listing `/users` in `exclude_prefixes`.
- **Segment-boundary exclusions**: `exclude_prefixes=("/api",)` returns `404` for `/api/missing`, never `index.html`, while serving SPA HTML for `/apiv2/dashboard` with `Accept: text/html`.
- **Missing asset files never get HTML**: `/assets/missing.js` or `/missing.wasm` has an extension on the final segment, so it returns `404` instead of HTML.
- **Accept and `Sec-Fetch-Dest` parity with Rust**: `GET /dashboard` with `Accept: application/json`, `Accept: */*`, or `Sec-Fetch-Dest: empty` preserves `404`, whereas `Accept: text/html` or `Sec-Fetch-Dest: document` serves SPA HTML.
- **Registered routes win**: `@get("/")` or `@get("/health")` returns its route handler response even when `SPAPlugin(SPAConfig(directory=dist, path="/"))` is registered.
- **Blocked metadata and raw/encoded traversal**: `GET /tauri.conf.json`, `GET /.vertebra/importmap.json`, `GET /%2evertebra/importmap.json`, `GET /%2e%2e/secret`, `%2f`, `%5c`, and `%00` return `404`, never HTML.
- **Dynamic shell + coexisting disk `index.html`**: When `manifest` is set, `to_offload_spec()` sets `html_mode=False` and adds `/{index_file}` (or `{path}/{index_file}`) to `exclude_prefixes`. Rust serves `/assets/*.js` and `/app.wasm` while forwarding `/`, `/index.html`, and `/dashboard` to Python `_handle_dynamic_shell` for per-request CSP nonces and `Link` Early Hints.
- **Invalid `root_id` or missing `index_file`**: Invalid `root_id` raises `ValueError` at config construction; missing disk `index_file` returns `404`.

## Public-Seam Test Blueprint

Extend `src/py/tests/unit/framework/test_static_spa.py` using `SyncTestClient` and `AsyncTestClient`:

1. Static disk SPA (`SPAConfig(directory=dist, path="/", exclude_prefixes=("/api",))`):
   - Serves static assets (`.js` immutable, `.wasm` as `application/wasm`, precompressed `.zst`/`.br`/`.gz`).
   - Serves `index.html` on `/` (with or without `Accept`), and on `/dashboard/settings`, `/dashboard/`, and `/apiv2/view` with `Accept: text/html` or `Sec-Fetch-Dest: document`.
   - Preserves registered `@get("/api/ping")` (`200`) and matched `@get("/users/{user_id:int}")` returning `404` (even with `Accept: text/html` and without `/users` in `exclude_prefixes`).
   - Returns `404` for `/api/unknown`, `/assets/missing.js`, `/tauri.conf.json`, `/.vertebra/foo`, `/%2e%2e/secret`, `/%2evertebra/importmap.json`, and `/dashboard` with `Accept: application/json`, `Accept: */*`, or `Sec-Fetch-Dest: empty`.
   - Registers zero routes on `app.routes` and emits `StaticMountOffloadSpec(html_mode=True, exclude_prefixes=("/api",), precompressed=..., immutable_max_age=..., default_max_age=...)` in `app.build_offload_plan()`.
2. Non-root SPA mount (`path="/app"`): serves `/app`, `/app/settings` (`Accept: text/html`), and `/app/assets/main-12345678.js` without matching `/app2`.
3. `AssetManifest` shell SPA (`manifest=...`, `entry="src/main.ts"`, `csp_nonce=lambda req: req.headers.get("x-nonce")`, `emit_early_hints=True`) in a directory that also contains a raw disk `index.html`:
   - Renders escaped `title`, `root_id`, and SRI `<link>`/`<script>` tags carrying the per-request `nonce="..."` attribute on `GET /`, `GET /index.html`, and `GET /dashboard` (`Accept: text/html`), never serving raw disk `index.html`.
   - Emits `Link` header matching `EarlyHintsSpec.to_link_header()` and populates `request.state["early_hints"]`.
   - Emits `StaticMountOffloadSpec(html_mode=False, exclude_prefixes=(..., "/index.html"), precompressed=..., immutable_max_age=..., default_max_age=...)` in `app.build_offload_plan()`.
   - Registers internal `include_in_schema=False` `GET`/`HEAD` fallback routes so HTML shell rendering works identically under both `VERTEBRA_RUST_OFFLOAD=0` and `VERTEBRA_RUST_OFFLOAD=1` while registered `@get("/api/ping")` and `@get("/users/{user_id:int}")` returning `404` still win.
4. Custom `index_file="shell.html"` (`manifest=None`): emits `html_mode=False`, registers internal `GET`/`HEAD` fallback routes, and serves `shell.html` cleanly.
5. Lazy re-exports: `from vertebra.framework import SPAConfig, SPAPlugin` resolves cleanly.

## Verification

Run static/SPA tests, lint, and type checks:

```bash
uv run --no-sync pytest src/py/tests/unit/framework/test_static_spa.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/framework/static.py src/py/vertebra/framework/__init__.py src/py/tests/unit/framework/test_static_spa.py
uv run --no-sync mypy src/py/vertebra/framework/static.py src/py/vertebra/framework/__init__.py src/py/tests/unit/framework/test_static_spa.py
uv run --no-sync pyright
```

## Acceptance Criteria

- [x] `SPAConfig` and `SPAPlugin` ship in `src/py/vertebra/framework/static.py` and re-export lazily from `vertebra.framework`.
- [x] Disk SPAs emit `html_mode=True` offload specs with zero Python routes and preserve `404` responses from matched API handlers.
- [x] Manifest and custom-index SPAs emit `html_mode=False` (excluding `index_file` from Rust offload when `manifest` is active) and register internal `GET`/`HEAD` fallback routes rendering CSP nonces and `EarlyHintsSpec` `Link` headers.
- [x] `to_offload_spec()` forwards `precompressed`, `immutable_max_age`, and `default_max_age`, and raw plus `urllib.parse.unquote` checks reject traversal and protected metadata before fallback.
- [x] All verification commands exit `0` with zero inline `#` comments.

## Notes & Discoveries

- Disk SPAs (`html_mode=True`) register zero Python routes so Rust `resolve_route` sees unmatched paths directly. Dynamic shells (`html_mode=False`) register internal `on_app_ready` routes so Rust forwards `/` and SPA navigations to Python without serving disk `index.html`.
- `_accepts_spa_fallback` inspects `vertebra._vertebra.Headers` via `get_all` as well as generic `Mapping[str, str]` inputs for case-insensitive parity with Rust `accepts_spa_fallback`.
- Verification: `pytest src/py/tests/unit/framework/test_static_spa.py` (65 passed), `pytest src/py/tests/unit/framework/test_app.py` (128 passed), `ruff check`, `ruff format --check`, `mypy`, and targeted `pyright` on all three touched files all exited `0` with `0` inline `#` comments. Bare workspace `pyright` reported 2 unrelated errors in out-of-scope `src/py/vertebra/testing/_websocket.py:79-80` (untouched).

[^src-build-assets]: `src/py/vertebra/build/_assets.py` — AssetManifest, ResolvedAssetTags, and EarlyHintsSpec.
[^src-app]: `src/py/vertebra/framework/_app.py` — Vertebra on_app_ready hook and route registration.
[^src-framework-init]: `src/py/vertebra/framework/__init__.py` — Lazy exports for vertebra.framework.
