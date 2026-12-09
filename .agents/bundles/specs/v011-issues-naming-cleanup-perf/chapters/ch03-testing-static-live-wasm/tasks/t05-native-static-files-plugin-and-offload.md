---
type: Task
id: "ch03-testing-static-live-wasm:t05"
chapter_id: ch03-testing-static-live-wasm
title: "Native StaticFilesPlugin, Vertebra build_offload_plan static mounts, and lazy exports"
description: "Implement StaticFilesConfig, StaticFilesPlugin, and Python fallback static serving middleware, emit static_mounts from Vertebra.build_offload_plan, and lazily export from vertebra.framework."
worksheet_format: full
status: draft
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on:
  - "ch03-testing-static-live-wasm:t04"
read_set:
  - "src/py/vertebra/framework/_config.py:68-110"
  - "src/py/vertebra/framework/_app.py:100-215"
  - "src/py/vertebra/framework/_app.py:287-325"
  - "src/py/vertebra/framework/_app.py:501-535"
  - "src/py/vertebra/framework/_app.py:1137-1160"
  - "src/py/vertebra/framework/__init__.py:10-40"
  - "src/py/vertebra/framework/__init__.py:240-335"
  - "src/py/vertebra/framework/__init__.py:405-466"
  - "src/py/vertebra/framework/_plugins.py:93-110"
  - "src/py/vertebra/server/_offload.py:59-68"
  - "src/py/vertebra/server/_offload.py:213-232"
  - "src/py/vertebra/build/_assets.py:25-62"
files:
  - src/py/vertebra/framework/static.py
  - src/py/vertebra/framework/_app.py
  - src/py/vertebra/framework/__init__.py
tests:
  - src/py/tests/unit/framework/test_static_spa.py
  - src/py/tests/unit/framework/test_native_middleware_and_logging.py
estimated_loc: 240
plan_revision: 1
plan_commit: 13bb251
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: src-app
    resource: src/py/vertebra/framework/_app.py
    title: "Vertebra application config, build_offload_plan, and dev welcome route"
  - id: src-framework-init
    resource: src/py/vertebra/framework/__init__.py
    title: "Lazy re-exports for vertebra.framework"
  - id: src-offload
    resource: src/py/vertebra/server/_offload.py
    title: "StaticMountOffloadSpec and Rust offload flag"
  - id: src-build-assets
    resource: src/py/vertebra/build/_assets.py
    title: "Protected build metadata and fingerprinted asset checks"
tags:
  - static-files
  - plugins
  - offload
  - security
completed_at: 2026-12-09T22:25:06Z
blocked_reason: null
---

# Task t05 — Native `StaticFilesPlugin`, `Vertebra.build_offload_plan()`, and Lazy Exports

## Objective & Scope Boundary

Create `src/py/vertebra/framework/static.py` implementing `StaticFilesConfig` and `StaticFilesPlugin(InitPlugin)`, wire `static_mounts` into `Vertebra` and `Vertebra.build_offload_plan()` [^src-app], and add lazy re-exports to `src/py/vertebra/framework/__init__.py` [^src-framework-init]. Serve static files via Python fallback middleware when Rust offload is inactive without registering any Python catch-all `Route`.

Out of scope for this task: `SPAConfig`, `SPAPlugin`, SPA fallback routing, and `AssetManifest` HTML shell rendering (`t06`).

## Bounded Read Manifest

- `src/py/vertebra/framework/_config.py:68-110` — `AppConfig.static_mounts` added in `t04`.
- `src/py/vertebra/framework/_app.py:100-215` — `Vertebra.__slots__` and `__init__` `AppConfig` construction.
- `src/py/vertebra/framework/_app.py:287-325` — frozen application config fields after plugin init.
- `src/py/vertebra/framework/_app.py:501-535` — `Vertebra.build_offload_plan()` currently hardcoding `static_mounts=()`.
- `src/py/vertebra/framework/_app.py:1137-1160` — `ensure_dev_welcome_route` root conflict checks.
- `src/py/vertebra/framework/__init__.py:10-40` — `TYPE_CHECKING` submodule imports.
- `src/py/vertebra/framework/__init__.py:240-335` — `__all__` and `__lazy_modules__`.
- `src/py/vertebra/framework/__init__.py:405-466` — `_EXPORT_MAP` entries.
- `src/py/vertebra/framework/_plugins.py:93-110` — `InitPlugin` base class.
- `src/py/vertebra/server/_offload.py:59-68` — `StaticMountOffloadSpec` with `exclude_prefixes` [^src-offload].
- `src/py/vertebra/server/_offload.py:213-232` — `is_rust_offload_active()`.
- `src/py/vertebra/build/_assets.py:25-62` — `is_protected_build_metadata_path` and `is_fingerprinted_asset` [^src-build-assets].

## Symbol & Signature Contracts

### New module `src/py/vertebra/framework/static.py`

1. `class StaticFilesConfig(msgspec.Struct, frozen=True, kw_only=True)`:
   - `path: str = "/static"` — normalized in `__post_init__` to `"/"` or `f"/{stripped}"`; reject empty/whitespace, `"//"`, `".."`, `"?"`, `"#"`, or `"\x00"` with `ValueError`.
   - `directories: tuple[Path | str, ...] = ()` — coerced to `tuple[Path, ...]` in `__post_init__`; reject empty tuple with `ValueError`.
   - `html_mode: bool = False`
   - `send_as_attachment: bool = False`
   - `follow_symlinks: bool = False`
   - `headers: dict[str, str] = msgspec.field(default_factory=dict)`
   - `exclude_prefixes: tuple[str, ...] = ()` — each normalized at segment boundaries to `"/"` or `f"/{stripped}"`.
   - `precompressed: bool = True`
   - `immutable_max_age: int = 31_536_000` (must be `>= 0`)
   - `default_max_age: int = 0` (must be `>= 0`)
   - `def to_offload_spec(self) -> StaticMountOffloadSpec`: returns `StaticMountOffloadSpec(path_prefix=self.path, directories=tuple(str(Path(d).resolve()) for d in self.directories), html_mode=self.html_mode, send_as_attachment=self.send_as_attachment, headers=dict(self.headers), follow_symlinks=self.follow_symlinks, exclude_prefixes=self.exclude_prefixes, precompressed=self.precompressed, immutable_max_age=self.immutable_max_age, default_max_age=self.default_max_age)`.
2. `class StaticFilesPlugin(InitPlugin)`:
   - `__slots__ = ("_config",)`
   - `__init__(self, config: StaticFilesConfig) -> None`
   - `@property def config(self) -> StaticFilesConfig`
   - `def on_app_init(self, app_config: AppConfig) -> AppConfig`: appends `self._config.to_offload_spec()` to `app_config.static_mounts` and appends `_StaticFilesMiddleware(self._config)` to `app_config.middleware`. Registers zero routes on `app_config.route_handlers`.
3. Shared static serving helpers (structured for reuse by `SPAPlugin` in `t06`):
   - `_match_prefix(req_path: str, prefix: str) -> str | None` — segment-boundary prefix match returning relative path without leading `"/"`.
   - `_is_excluded(req_path: str, exclude_prefixes: tuple[str, ...]) -> bool` — segment-boundary check (`/api` excludes `/api` and `/api/...`, never `/apiv2`).
   - `_validate_and_decode_rel_path(raw_rel_path: str) -> str` — validates both raw undecoded `Request.path` input and `urllib.parse.unquote(raw_rel_path)` before any filesystem lookup. Rejects raw `"\x00"`, `"\\"`, case-insensitive `"%00"`, `"%2f"`, `"%5c"`, and raw `is_protected_build_metadata_path(raw_rel_path)` with `_BlockedStaticPath`. Decodes via `urllib.parse.unquote`, rejects `"\x00"`, `"\\"`, Windows drive prefixes, empty internal segments, `"."`, `".."`, `":"`, and decoded `is_protected_build_metadata_path(cleaned)` with `_BlockedStaticPath`, returning `cleaned` (stripped of leading and trailing `"/"`).
   - `_resolve_safe_file(directories: tuple[Path, ...], rel_path: str, *, follow_symlinks: bool) -> tuple[Path, Path, str, Path] | None` — calls `_validate_and_decode_rel_path(rel_path)` first and resolves against each directory's `canonical_root`. Raises `_BlockedStaticPath` on symlink escapes outside `canonical_root` (when `not follow_symlinks`) or symlinks targeting protected metadata, returning `(logical_path, real_path, normalized_rel, canonical_root)` for existing files.
   - `_negotiate_sidecar(real_path, logical_path, canonical_root, accept_encoding) -> tuple[Path, str] | None`: check `.zst` (`zstd`) > `.br` (`br`) > `.gz` (`gzip`), honoring `q=0` in `Accept-Encoding`. Re-verify symlink confinement and protected metadata on the chosen sidecar.
   - `_mime_type_for(path: Path) -> str` — guarantees `.wasm` -> `"application/wasm"`, `.js`/`.mjs` -> `"application/javascript"`, `.css` -> `"text/css"`, `.html` -> `"text/html; charset=utf-8"`, `.json`/`.map` -> `"application/json"`, `.svg` -> `"image/svg+xml"`, `.woff2` -> `"font/woff2"`, `.ico` -> `"image/x-icon"`, fallback `mimetypes.guess_type` or `"application/octet-stream"`.
   - `_build_file_response(request, logical_path, real_path, rel_path, *, config, canonical_root) -> Response`:
     - Build `200` or `304 Not Modified` when weak `ETag` matches `If-None-Match`.
     - Set `Vary: Accept-Encoding` when `precompressed=True`, plus `Content-Encoding` when a sidecar is selected.
     - Apply immutable `Cache-Control` for fingerprinted files (`is_fingerprinted_asset`), `Content-Disposition: attachment` if `send_as_attachment=True`, custom `config.headers`, and empty body on `HEAD`.

### Updates in `src/py/vertebra/framework/_app.py` and `src/py/vertebra/framework/__init__.py`

1. In `Vertebra.__slots__`, add `"_static_mounts"`.
2. In `Vertebra.__init__`, accept `static_mounts: Sequence[StaticMountOffloadSpec] = ()`, pass `static_mounts=list(static_mounts)` into `AppConfig`, and freeze `self._static_mounts = tuple(app_config.static_mounts)` after plugin init.
3. Add `@property def static_mounts(self) -> tuple[StaticMountOffloadSpec, ...]`.
4. Update `Vertebra.build_offload_plan(self)`: return `None` only when `self._static_mounts` is also empty; pass `static_mounts=self._static_mounts` into `OffloadPlan(...)`.
5. Update `ensure_dev_welcome_route(self)`: treat `any(m.path_prefix == "/" for m in self._static_mounts)` as claiming root `"/"`.
6. In `src/py/vertebra/framework/__init__.py`: add `"vertebra.framework.static"` to `__lazy_modules__`, and add `"static"`, `"StaticFilesConfig"`, and `"StaticFilesPlugin"` to `TYPE_CHECKING`, `__all__`, and `_EXPORT_MAP`.

## Edge Cases & Error Semantics

- **Rust offload bypass**: When `is_rust_offload_active()` returns `True`, `_StaticFilesMiddleware` delegates straight to `await call_next(request)`.
- **No catch-all route shadowing**: `app.routes` contains zero routes added by `StaticFilesPlugin`, preserving Rust `allow_spa_fallback` resolution.
- **Traversal and symlink escapes**: Both raw and `urllib.parse.unquote`-decoded forms of `%2e%2e`, `%2f`, `%5c`, `%00`, `%2evertebra`, raw `..`, backslashes, and NUL bytes return `404` immediately. Symlinks escaping the configured directory (`follow_symlinks=False`) or pointing to protected metadata also return `404`.
- **Protected metadata**: `manifest.json`, `.vite/manifest.json`, `ssr-manifest.json`, `hot`, `.litestar.json`, `tauri.conf.json`, and any `.vertebra/` subpath return `404`.
- **Precompression q-values**: `Accept-Encoding: zstd;q=0, br;q=0.8, gzip` skips `.zst` and serves `.br` with `Content-Encoding: br`, `Vary: Accept-Encoding`, and the original asset's `Content-Type`.
- **Non-GET/HEAD methods**: `POST`, `PUT`, `PATCH`, `DELETE`, and `OPTIONS` pass straight to `await call_next(request)`.

## Public-Seam Test Blueprint

1. Create `src/py/tests/unit/framework/test_static_spa.py` exercising `StaticFilesPlugin` via `SyncTestClient` and `AsyncTestClient`:
   - Multi-directory fallback lookup, `HEAD` empty body, custom `headers`, `send_as_attachment=True`, and `html_mode=True` directory index serving.
   - `.wasm` served as `application/wasm`, fingerprinted `app-12345678.js` served with `public, max-age=31536000, immutable`, non-fingerprinted file with `public, max-age=0, must-revalidate`, and `If-None-Match` returning `304`.
   - Precompressed negotiation `.zst` > `.br` > `.gz` honoring `q=0` and always emitting `Vary: Accept-Encoding`.
   - Fail-closed `404` on `tauri.conf.json`, `.vertebra/importmap.json`, `.vertebra/any.txt`, `%2e%2e/secret`, `%2f`, `%5c`, `%00`, `%2evertebra/importmap.json`, and escaping symlinks (`follow_symlinks=False`), versus allowing a symlink when `follow_symlinks=True`.
   - Segment-boundary `exclude_prefixes=("/static/api",)` lets `@get("/static/api/ping")` pass through while serving `/static/apiv2/file.txt`.
   - Zero routes registered on `app.routes`, Rust offload active bypass (`monkeypatch.setenv("VERTEBRA_RUST_OFFLOAD", "1")`), and lazy re-exports from `vertebra.framework`.
2. In `src/py/tests/unit/framework/test_native_middleware_and_logging.py`: verify `Vertebra(plugins=[StaticFilesPlugin(...)])` populates `app.static_mounts`, emits `static_mounts` with `exclude_prefixes`, `precompressed`, `immutable_max_age_secs`, and `default_max_age_secs` from `app.build_offload_plan()` and `_extract_offload_config_json(app)`, and suppresses the dev welcome route on `"/"`.

## Verification

Run static plugin and middleware offload tests, lint, and type checks:

```bash
uv run --no-sync pytest src/py/tests/unit/framework/test_static_spa.py src/py/tests/unit/framework/test_native_middleware_and_logging.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/framework/static.py src/py/vertebra/framework/_app.py src/py/vertebra/framework/__init__.py src/py/tests/unit/framework/test_static_spa.py
uv run --no-sync mypy src/py/vertebra/framework/static.py src/py/vertebra/framework/_app.py src/py/vertebra/framework/__init__.py src/py/tests/unit/framework/test_static_spa.py
uv run --no-sync pyright
```

## Acceptance Criteria

- [ ] `StaticFilesConfig` and `StaticFilesPlugin` are implemented in `src/py/vertebra/framework/static.py` and lazily exported from `vertebra.framework`.
- [ ] `Vertebra.build_offload_plan()` emits configured `static_mounts` including `exclude_prefixes`, `precompressed`, `immutable_max_age_secs`, and `default_max_age_secs`.
- [ ] Zero catch-all `Route` entries are added to `app.routes`, and middleware bypasses when `is_rust_offload_active()` is `True`.
- [ ] `.wasm` MIME type, `.zst` > `.br` > `.gz` negotiation, immutable fingerprinted caching, and fail-closed metadata/traversal/symlink checks pass.
- [ ] All verification commands exit `0` with zero inline `#` comments.

## Notes & Discoveries

- Keep internal static helpers cleanly factored in `static.py` so `t06` adds `SPAConfig` and `SPAPlugin` without duplicating file resolution, MIME detection, or sidecar negotiation.

[^src-app]: `src/py/vertebra/framework/_app.py` — Vertebra application config, build_offload_plan, and dev welcome route.
[^src-framework-init]: `src/py/vertebra/framework/__init__.py` — Lazy re-exports for vertebra.framework.
[^src-offload]: `src/py/vertebra/server/_offload.py` — StaticMountOffloadSpec and Rust offload flag.
[^src-build-assets]: `src/py/vertebra/build/_assets.py` — Protected build metadata and fingerprinted asset checks.
