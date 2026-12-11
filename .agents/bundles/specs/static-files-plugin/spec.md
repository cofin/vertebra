---
type: Spec
flow_id: static-files-plugin
title: Static Files and SPA Plugin Parity Fixes
description: Close the remaining gaps in the native StaticFilesPlugin and SPAPlugin so fallback 404s follow the app's exception policy, MIME types match between Python and Rust, and the usage guide shows how to serve a built SPA.
status: stable
state: planned
planning_quality: standard
planning_degraded_reason: null
has_chapters: false
plan_revision: 2
plan_commit: 06acb8fb6
current_task: static-files-plugin:t01
last_verified_checkpoint: null
last_reviewed_commit: null
generated: { by: flow/0.39.0, at: 2026-12-11T00:00:00Z }
verified: [{ by: agent:code-reviewer, at: "2026-12-11T01:17:52Z", commit: 06acb8fb6 }]
sources:
  - id: issue-308
    resource: https://github.com/cofin/vertebra/issues/308
    title: "Native StaticFiles / SPA serving plugin with precompression and history fallback"
  - id: static-plugin
    resource: repo:src/py/vertebra/framework/static.py::StaticFilesPlugin
    title: "Native static files plugin, config, and Python fallback middleware"
  - id: spa-plugin
    resource: repo:src/py/vertebra/framework/static.py::SPAPlugin
    title: "Native SPA plugin, manifest shell, and fallback middleware"
  - id: protected-helper
    resource: repo:src/py/vertebra/build/_assets.py::is_protected_build_metadata_path
    title: "Shared protected build metadata and traversal check"
  - id: offload-spec
    resource: repo:src/py/vertebra/server/_offload.py::StaticMountOffloadSpec
    title: "Framework-neutral static mount offload spec"
  - id: rust-mime
    resource: repo:src/rs/vertebra-http/src/assets.rs::mime_for_path
    title: "Rust static asset MIME table"
  - id: rust-protected
    resource: repo:src/rs/vertebra-http/src/assets.rs::is_protected_build_metadata
    title: "Rust protected metadata and Windows device-name check"
  - id: rust-intercept
    resource: repo:src/rs/vertebra-http/src/response.rs::try_intercept_static_mounts
    title: "Rust static mount interception before route dispatch"
  - id: problem-details
    resource: repo:src/py/vertebra/framework/problem_details.py::ProblemDetailsPlugin
    title: "RFC 9457 Problem Details plugin"
  - id: not-found
    resource: repo:src/py/vertebra/framework/_exceptions.py::NotFoundException
    title: "HTTP 404 exception routed through the exception policy"
  - id: test-client
    resource: repo:src/py/vertebra/testing/_client.py::AsyncTestClient
    title: "In-process async test client that runs middleware and exception handlers"
  - id: static-tests
    resource: repo:src/py/tests/unit/framework/test_static_spa.py::test_static_fail_closed_protected_metadata_and_traversal
    title: "Static and SPA plugin unit tests"
  - id: litestar-offload
    resource: repo:src/py/vertebra/extensions/litestar/offload.py::offload_middlewares
    title: "Litestar StaticFiles extraction into StaticMountOffloadSpec"
  - id: routing-chapter
    resource: repo:.agents/bundles/knowledge/domains/framework/routing-and-app.md
    title: "Framework routing and static serving knowledge chapter"
tags: [static-files, spa, framework, offload, mime]
---

# Static Files and SPA Plugin Parity Fixes

<!-- truth: start -->
- `StaticFilesPlugin` / `StaticFilesConfig` and `SPAPlugin` / `SPAConfig` already ship in `vertebra.framework.static` for 0.12.0 (unreleased; newest tag `v0.11.0`). This spec closes the gaps they leave.
- Both plugins keep their public constructors and config fields unchanged. No new public names are added.
- Python fallback 404s (blocked path, protected metadata, file gone between resolve and read, missing disk index) raise `NotFoundException`. The app's exception policy renders them, so `ProblemDetailsPlugin` produces `application/problem+json` for blocked paths too.
- `SPAPlugin` with `exclude_prefixes=("/api",)` keeps an unknown `/api/...` HTML navigation as the app's 404. An `AsyncTestClient` test asserts the Problem Details body.
- Python static MIME lookup uses one explicit, case-insensitive extension table and defaults to `application/octet-stream`. It no longer reads the host `mimetypes` database.
- A direct request for a sidecar (`app.js.br`, `.gz`, `.zst`) is served as `application/octet-stream` without `Content-Encoding`, matching Rust. Today Python labels `.br` and `.gz` sidecars `text/javascript`, which corrupts the response, and `.zst` as `application/zstd`.
- Rust `mime_for_path` in `vertebra-http` covers the same extension table, case-insensitively. HTML stays `text/html` in Rust and `text/html; charset=utf-8` in Python.
- `is_protected_build_metadata_path` rejects Windows reserved device names (`CON`, `PRN`, `AUX`, `NUL`, `COM1`-`COM9`, `LPT1`-`LPT9`, with any extension), matching Rust. The rule also reaches the Litestar Vite route guard. Under a root mount it shadows native routes with such a segment, as Rust already does.
- With no static plugin installed, request handling is unchanged. With Rust offload active, the fallback middleware still returns `call_next(request)` first.
- Docs: a "Serving static files and SPAs" section in the frontend usage guide, a cross-link from the static SPA export guide, the framework reference paragraph, the 0.12.0 changelog line in both changelog copies, and three knowledge chapters.
- Files: `framework/static.py`, `build/_assets.py`, `vertebra-http/src/assets.rs`, two test modules, four docs pages, the root `CHANGELOG.md`, three knowledge chapters. Run `make dev` after the Rust task before running the full Python suites.
<!-- truth: end -->

## 1. Specification, Context & Provenance

### 1.1 Problem Statement & Objectives

Issue #308 asks for a first-party plugin that serves static directories and built SPAs on a native `Vertebra` app [^issue-308].
The branch already ships it as two plugins with Rust offload and a Python fallback for in-process test clients [^static-plugin] [^spa-plugin].
Reading the code against the issue's acceptance criteria leaves five gaps:

- **Two 404 shapes from one module.** The fallback middleware answers blocked paths with a hard-coded `text/plain` "Not Found". The SPA shell route raises `NotFoundException` for the same paths. Apps using `ProblemDetailsPlugin` get Problem Details from one and plain text from the other [^problem-details].
- **Corrupt sidecar responses.** Python falls back to `mimetypes.guess_type`, which maps `app.js.br` and `app.js.gz` to `text/javascript` and drops the encoding, and maps `app.js.zst` to `application/zstd`. A direct request for a `.br` or `.gz` sidecar returns compressed bytes labelled as JavaScript with no `Content-Encoding`. The host `mimetypes` database also varies by machine.
- **Rust MIME gaps.** Rust serves `robots.txt`, `sitemap.xml`, `site.webmanifest`, WebP, AVIF, GIF, TTF, OTF, WebM, MP3, and PDF as `application/octet-stream`, and matches extensions case-sensitively [^rust-mime]. Tests pass on the Python fallback while production sends a different `Content-Type`.
- **Device-name parity.** Rust blocks Windows reserved device names in static paths [^rust-protected]. The shared Python check does not [^protected-helper].
- **No usage guide.** The reference page lists the plugins, but no usage page shows how to serve a built SPA.

Objectives:

- Make every fallback 404 go through the app's exception policy.
- Give Python and Rust the same deterministic extension table.
- Match Rust's protected-path rules in Python.
- Document the plugins with a working example.

### 1.2 Upstream Execution Baseline

The issue was written against 0.11.0. The code differs from it in these ways:

- The issue says static offload exists only in third-party adapters. `StaticMountOffloadSpec` and `AppConfig.static_mounts` are framework-neutral [^offload-spec], and Rust `StaticAssetMount` serves them through `try_intercept_static_mounts` before route dispatch [^rust-intercept]. No Rust offload work is needed.
- The issue offers `StaticFilesPlugin` / `SPAPlugin` as alternatives. Both ship. `StaticFilesPlugin` serves one prefix from one or more directories. `SPAPlugin` serves one directory with history fallback and an optional manifest shell. Several prefixes use several plugin instances, which the plugin registry keeps because it deduplicates by identity.
- The issue names `AssetManifest`, `EarlyHintsSpec`, and `CSPNonce`. The first two exist in `vertebra.build._assets`. No `CSPNonce` type exists; the nonce is `SPAConfig.csp_nonce: str | Callable[[Request], str | None] | None`.
- Applications need no private `vertebra._vertebra` import. The plugins import `Response` internally.
- The Litestar, Starlette, and FastAPI adapters extract their own `StaticFiles` mounts into the same `StaticMountOffloadSpec` [^litestar-offload]. They share no helpers with the native plugin, so there is nothing to deduplicate.
- `test_static_spa.py` already covers asset serving, sidecar negotiation, WASM MIME, traversal and protected metadata, symlink escape, exclusions, manifest shells, and Rust offload bypass [^static-tests]. No test asserts a Problem Details body.
- In Rust, a protected path returns an empty 404 from the asset manager, and a parent segment falls through to routing. An unmatched route returns Rust's plain 404. That route-level 404 format belongs to routing, not to this plugin.

### 1.3 Code Analysis & Interface Summary

| Area | Files Examined | Public Interface & Dependency Category | Affected Docs / OKF Chapters |
| --- | --- | --- | --- |
| Static and SPA plugins | `src/py/vertebra/framework/static.py::StaticFilesPlugin`, `::SPAPlugin` | `InitPlugin` constructors and frozen configs; in-process | `docs/usage/frontend-and-ssr.md`, `docs/reference/framework.md`, `routing-and-app.md` |
| Protected path check | `src/py/vertebra/build/_assets.py::is_protected_build_metadata_path` | Public helper re-exported by `vertebra.build` and `vertebra.framework.vite`; in-process | `routing-and-app.md` |
| Litestar Vite route guard | `src/py/vertebra/extensions/litestar/vite/plugin.py` | Affected caller of the protected-path check; inherits the device-name rule with no code change, matching Rust `dev_proxy.rs` | None |
| Exception policy | `src/py/vertebra/framework/problem_details.py::ProblemDetailsPlugin`, `src/py/vertebra/framework/_exceptions.py::NotFoundException` | Unchanged; middleware exceptions reach `handle_exception_async` in the test client and the worker | None |
| Offload spec | `src/py/vertebra/server/_offload.py::StaticMountOffloadSpec` | Unchanged; Python-to-Rust boundary | `protocol-and-offload-modules.md` |
| Rust asset serving | `src/rs/vertebra-http/src/assets.rs::mime_for_path`, `::is_protected_build_metadata`; `src/rs/vertebra-http/src/response.rs::try_intercept_static_mounts` | Crate-private; MIME table only changes | `protocol-and-offload-modules.md`, `plugin-limitations.md` |
| Tests | `src/py/tests/unit/framework/test_static_spa.py`, `src/py/tests/unit/build/test_assets.py`, `assets.rs` `mod tests` | Public seams: `SyncTestClient`, `AsyncTestClient`, helper calls, Rust unit tests | None |

### 1.4 Relevant OKF Knowledge Chapters & Skills

- [Python Framework, Routing & Serialization](../../knowledge/domains/framework/routing-and-app.md) — section 2 describes the static and SPA plugins [^routing-chapter].
- [Protocol and Offload Modules](../../knowledge/architecture/http/protocol-and-offload-modules.md) — Rust static mount serving.
- [Built-In Plugin Limitations](../../knowledge/domains/framework/plugin-limitations.md) — where Python fallback limits belong.
- [Hot-Path Caching & Single-Wake Async Dispatch](../../knowledge/patterns/python/hot-path-and-async-dispatch.md) — the fallback middleware must stay a no-op when offload is active.
- `.agents/skills/python-framework/SKILL.md` — no inline comments, Google docstrings, private helpers on their owning module.
- `.agents/skills/http-ingress/SKILL.md` — static asset paths stay confined to the configured root.

## 2. Requirements, Concrete Contracts & Architecture

### Requirements

- **R1** — The static and SPA fallback middleware raise `NotFoundException` for blocked paths, protected metadata, a file that disappears before it is read, and a blocked disk index [^not-found]. No hard-coded 404 response remains in `static.py`.
- **R2** — With `ProblemDetailsPlugin(ProblemDetailsConfig(enable_for_all_http_exceptions=True))`, a blocked static path and an excluded SPA prefix both return 404 `application/problem+json` through `AsyncTestClient` [^problem-details] [^test-client].
- **R3** — Without a Problem Details plugin, a blocked static path returns the same status, content type, and body as an unmatched route in the same app.
- **R4** — Python static MIME lookup uses the extension table below, matched on the lowercased final suffix, defaulting to `application/octet-stream`. `static.py` no longer imports `mimetypes`.
- **R5** — Rust `mime_for_path` returns the same values as R4 for every listed extension, except that HTML stays `text/html`. Matching is case-insensitive and does not allocate [^rust-mime].
- **R6** — `is_protected_build_metadata_path` returns `True` for any segment whose part before the first `.`, with trailing spaces removed, is a Windows reserved device name. This matches Rust's `is_windows_reserved_device_name` [^rust-protected].
- **R7** — With no static plugin installed, nothing on the request path changes. With Rust offload active, both middlewares still return `call_next(request)` before any other work.
- **R8** — The frontend usage guide gains a section on serving static files and SPAs, and the static SPA export guide links to it. The framework reference, the 0.12.0 changelog line for #308 (identical in `docs/changelog/index.md` and `CHANGELOG.md`), and three knowledge chapters describe current behavior.

### Extension Table

Both languages carry this table. Unlisted extensions, including `.br`, `.gz`, and `.zst`, map to `application/octet-stream`.

| Extensions | Content-Type |
| --- | --- |
| `.html`, `.htm` | `text/html; charset=utf-8` in Python, `text/html` in Rust |
| `.js`, `.mjs` | `application/javascript` |
| `.css` | `text/css` |
| `.json`, `.map` | `application/json` |
| `.webmanifest` | `application/manifest+json` |
| `.wasm` | `application/wasm` |
| `.txt` | `text/plain; charset=utf-8` |
| `.xml` | `application/xml` |
| `.svg` | `image/svg+xml` |
| `.png` | `image/png` |
| `.jpg`, `.jpeg` | `image/jpeg` |
| `.gif` | `image/gif` |
| `.webp` | `image/webp` |
| `.avif` | `image/avif` |
| `.ico` | `image/x-icon` |
| `.woff2` | `font/woff2` |
| `.woff` | `font/woff` |
| `.ttf` | `font/ttf` |
| `.otf` | `font/otf` |
| `.mp4` | `video/mp4` |
| `.webm` | `video/webm` |
| `.mp3` | `audio/mpeg` |
| `.pdf` | `application/pdf` |

### Public Signatures

The public surface is unchanged. These are the entry points the tests exercise:

```python
class StaticFilesPlugin(InitPlugin):
    """Native Vertebra plugin serving static files via Rust offload or Python fallback middleware."""

    def __init__(self, config: StaticFilesConfig) -> None:
        """Initialize the plugin with a validated ``StaticFilesConfig``."""


class SPAPlugin(InitPlugin):
    """Native Vertebra plugin serving Single Page Applications with optional AssetManifest shells."""

    def __init__(self, config: SPAConfig) -> None:
        """Initialize the SPA plugin, loading and validating any configured ``AssetManifest``."""

    def render_shell(self, *, csp_nonce: str | None = None) -> tuple[bytes, EarlyHintsSpec]:
        """Render the HTML5 shell document and Early Hints specification from the configured manifest."""


def is_protected_build_metadata_path(path: str) -> bool:
    """Return True when path targets protected build metadata, unsafe traversal, a Windows device name, or dev-server state.

    Args:
        path: URL-relative or filesystem-relative path to check.

    Returns:
        True when the path must never be served.
    """
```

Private contracts in `static.py`:

- `_MIME_TYPES: Final[dict[str, str]]` replaces `_MIME_OVERRIDES` and holds the Python column of the extension table.
- `_mime_type_for(path: Path) -> str` returns `_MIME_TYPES.get(path.suffix.lower(), "application/octet-stream")`.
- `_not_found_response` is deleted. Call sites raise `NotFoundException()`.

Rust keeps `fn mime_for_path(path: &Path) -> &'static str`.

### Caller -> Interface -> Collaborator Map

| Caller | Interface | Collaborator |
| --- | --- | --- |
| Application author | `Vertebra(plugins=[StaticFilesPlugin(...)])` / `SPAPlugin(...)` | `AppConfig.static_mounts`, `AppConfig.middleware`, `on_app_ready` |
| `vertebra-server` startup | `Vertebra.build_offload_plan()` | `StaticMountOffloadSpec` -> Rust `StaticAssetMount` -> `AssetManager.serve_static_representation` -> `mime_for_path` |
| `SyncTestClient` / `AsyncTestClient` / worker without offload | `_StaticFilesMiddleware.__call__`, `_SPAMiddleware.__call__` | `_validate_and_decode_rel_path` -> `is_protected_build_metadata_path`; `NotFoundException` -> `handle_exception_async` -> `ProblemDetailsPlugin` handler |
| SPA manifest or custom-index mode | `SPAPlugin._handle_dynamic_shell` route | `AssetManifest.resolve_entry`, `NotFoundException` |

### Edge-Case & Failure-Mode Matrix

| Input | Python fallback result | Rust offload result |
| --- | --- | --- |
| `/static/.litestar.json`, `/static/.vertebra/x` | `NotFoundException` -> app 404 | Empty 404 from asset manager |
| `/static/%2e%2e/secret.txt`, `/static/sub\secret.txt` | `NotFoundException` -> app 404 | Falls through to routing -> 404 |
| `/static/CON`, `/static/nul.txt`, `/static/com1.js` | `NotFoundException` -> app 404 | Empty 404 from asset manager |
| `/static/app.js.br` requested directly | 200 `application/octet-stream`, no `Content-Encoding` | Same |
| Plugin mounted at `/`, native route `/api/printers/lpt1` or `/users/aux` | `NotFoundException` -> app 404 before routing; the route never runs unless its prefix is in `exclude_prefixes` | Same: the asset manager returns an empty 404 before routing |
| `/static/APP.JS` | 200 `application/javascript` | Same |
| `/static/robots.txt` | 200 `text/plain; charset=utf-8` | Same |
| `/static/blob.xyz` | 200 `application/octet-stream` | Same |
| File removed after resolve, before stat or read | `NotFoundException` -> app 404 | Not in scope |
| `GET /api/missing` with `Accept: text/html`, `/api` excluded | Router 404 via exception policy; no `index.html` | Excluded from mount; routing answers |
| Rust offload active | Middleware returns `call_next(request)` immediately | Rust serves the mount |

### Acceptance Scenarios

1. An app with `StaticFilesPlugin` and `ProblemDetailsPlugin(enable_for_all_http_exceptions=True)` returns 404 `application/problem+json` for `/static/.litestar.json` and `/static/%2e%2e/secret.txt` through `AsyncTestClient`.
2. An app with `SPAPlugin(SPAConfig(directory=dist, exclude_prefixes=("/api",)))` and the same Problem Details plugin returns 404 `application/problem+json` for `GET /api/missing` with `Accept: text/html`. The body does not contain the disk `index.html`.
3. Without Problem Details, `/static/tauri.conf.json` returns the same status, content type, and body as `/no-such-route`.
4. `/static/app.js.br` with `Accept-Encoding: br` returns `application/octet-stream` and no `Content-Encoding`. `/static/app.js` with the same header still returns the `.br` sidecar with `Content-Encoding: br` and `Content-Type: application/javascript`.
5. `/static/CON` returns 404 when a file named `CON` exists in the directory.
6. `cargo test -p vertebra-http --lib assets::tests` passes with assertions for every extension in the table, an uppercase extension, and `.br`.

### Alternatives Considered

- **One plugin with an SPA mode versus two plugins.** Two plugins ship and have different config shapes: `directories` plus `html_mode` and attachments, versus one `directory` plus manifest, entry, nonce, and Early Hints. Merging them would rename public API for no new behavior. Keep both.
- **Blocked paths delegate to `call_next` versus raise `NotFoundException`.** Delegating would let a user catch-all route answer a traversal attempt and would need a flag to stop SPA fallback. Rust answers protected paths itself without consulting routes. Raising matches that and matches the SPA shell route. Chosen: raise.
- **Keep `mimetypes` as a fallback versus one explicit table.** The `mimetypes` database differs per host and caused the sidecar bug. An explicit table gives identical results in tests and production. Chosen: explicit table.
- **Expose Rust `mime_for_path` to Python through `_vertebra` versus two tables.** A binding adds a stub, a stubtest entry, and a rebuild dependency for a lookup of about twenty entries. Chosen: two tables, each tested in its own language, with the table written once in this spec and in the knowledge chapter.
- **Default SPA `exclude_prefixes` such as `/api`, `/ws`, `/mcp`.** Fallback already requires `Accept: text/html` or `Sec-Fetch-Dest: document`, so API clients get 404. Defaults would silently hide SPA routes that share those names. Keep `()` and document the recommended list; see the planner notes.

### Non-Goals / Out-of-Scope

- Range requests and streaming in the Python fallback. It reads whole files and returns 200 for `Range` requests, which HTTP allows. Rust handles ranges in production.
- The 404 format for unmatched routes under the Rust router.
- The dev-proxy MIME table in `vertebra-http/src/dev_proxy.rs`.
- Adding `charset=utf-8` to Rust HTML responses. Cross-origin isolation compares the MIME string to `text/html` exactly.
- Changes to the Litestar, Starlette, FastAPI, Flask, or Django static extraction.
- New public names, config fields, or default `exclude_prefixes`.

### Failure Modes / Invariants

- A protected or traversal path never reaches the filesystem read in either runtime.
- Every 404 produced by `static.py` goes through the app's exception policy.
- Python and Rust return the same `Content-Type` for every extension in the table, except for the HTML charset.
- The fallback middleware does no work beyond the offload check when Rust offload is active.
- `exclude_prefixes` match at segment boundaries on both the raw and the decoded path.

## 3. Documentation & OKF Knowledge Plan

[0/8 files documented]

- [ ] `docs/usage/frontend-and-ssr.md` — new "Serving static files and SPAs" section: `StaticFilesPlugin` for asset directories, `SPAPlugin` for a `vtb js build --target static` output, `exclude_prefixes` guidance with a recommended list, a manifest shell example with `csp_nonce`, precompressed sidecars, and the WASM MIME guarantee.
- [ ] `docs/usage/native-webview.md` — after the `vtb js build --target static` instructions, link to the new frontend-and-ssr section for serving the build from a `Vertebra` app.
- [ ] `docs/reference/framework.md` — the static paragraph states the extension table summary, Windows device-name blocking, and that fallback 404s use the app's exception handlers.
- [ ] `docs/changelog/index.md` — the 0.12.0 #308 line mentions Problem Details 404s and matching MIME types in both runtimes.
- [ ] `CHANGELOG.md` — the hand-maintained root copy carries a byte-identical #308 bullet; `diff <(grep -F '#308' CHANGELOG.md) <(grep -F '#308' docs/changelog/index.md)` prints nothing.
- [ ] `.agents/bundles/knowledge/domains/framework/routing-and-app.md` — section 2: fallback 404s raise `NotFoundException`, the explicit MIME table, device-name blocking, and protected-path list including `.litestar.json`.
- [ ] `.agents/bundles/knowledge/architecture/http/protocol-and-offload-modules.md` — Rust static mounts: protected paths return an empty 404, parent segments fall through, and `mime_for_path` mirrors the Python table.
- [ ] `.agents/bundles/knowledge/domains/framework/plugin-limitations.md` — Python static fallback limits: whole-file reads, no `Range`, HTML charset difference, unlisted extensions served as `application/octet-stream`. Protected names (metadata files, `.vertebra/`, Windows device names) shadow native routes under a root mount in both runtimes; list route prefixes in `exclude_prefixes`.

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Task(s) | Verification |
| --- | --- | --- |
| R1 | `static-files-plugin:t02` | `test_static_spa.py` blocked-path and missing-index cases |
| R2 | `static-files-plugin:t02` | `AsyncTestClient` Problem Details tests |
| R3 | `static-files-plugin:t02` | Blocked versus unmatched comparison test |
| R4 | `static-files-plugin:t02` | MIME and direct-sidecar tests |
| R5 | `static-files-plugin:t03` | `assets.rs` `test_mime_types` |
| R6 | `static-files-plugin:t01`, `static-files-plugin:t02` | `test_assets.py` parity cases; `/static/CON` plugin case |
| R7 | `static-files-plugin:t02` | Existing `test_static_async_client_and_rust_offload_bypass` stays green |
| R8 | `static-files-plugin:t04` | `make docs` at finish; `make review-check` and the changelog `diff` check in the gate |

## 5. Implementation Plan

- [ ] static-files-plugin:t01 — Block Windows reserved device names in the shared protected-path check (tasks/t01-device-name-parity.md)
- [ ] static-files-plugin:t02 — Route fallback 404s through the exception policy and use one explicit MIME table (tasks/t02-fallback-404-and-mime.md)
- [ ] static-files-plugin:t03 — Align the Rust static MIME table with Python (tasks/t03-rust-mime-table.md)
- [ ] static-files-plugin:t04 — Document static and SPA serving and sync knowledge chapters (tasks/t04-docs-and-knowledge.md)

Steps: `t01` and `t03` are independent. `t02` follows `t01`. `t04` follows `t01`, `t02`, and `t03`.

**Chapter / Phase Recovery Checkpoint (< 60s)**

```bash
uv run --no-sync ruff check src/py/vertebra/framework/static.py src/py/vertebra/build/_assets.py src/py/tests/unit/framework/test_static_spa.py src/py/tests/unit/build/test_assets.py
uv run --no-sync ruff format --check src/py/vertebra/framework/static.py src/py/vertebra/build/_assets.py src/py/tests/unit/framework/test_static_spa.py src/py/tests/unit/build/test_assets.py
uv run --no-sync mypy src/py/vertebra/framework/static.py src/py/vertebra/build/_assets.py
uv run --no-sync pytest src/py/tests/unit/framework/test_static_spa.py src/py/tests/unit/build/test_assets.py -q --tb=short
(cd src/rs && cargo fmt --all -- --check && cargo clippy -p vertebra-http --features tls,compression --all-targets -- -D warnings)
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http --features tls,compression --lib assets::tests
make review-check
```

The Python tests use the fallback path and need no rebuild. Run `make dev` after `t03` before `/flow:finish` runs the full Python suites.

## 6. Current State & Remaining Plan Snapshot

- The plugins, offload spec, Rust static mounts, and most acceptance tests exist on this branch.
- No task has started. `t01` and `t03` can start in parallel.
- Remaining: four tasks covering the Python 404 path, two MIME tables, one shared helper, and eight documentation files.

[^issue-308]: https://github.com/cofin/vertebra/issues/308
[^static-plugin]: repo:src/py/vertebra/framework/static.py::StaticFilesPlugin
[^spa-plugin]: repo:src/py/vertebra/framework/static.py::SPAPlugin
[^protected-helper]: repo:src/py/vertebra/build/_assets.py::is_protected_build_metadata_path
[^offload-spec]: repo:src/py/vertebra/server/_offload.py::StaticMountOffloadSpec
[^rust-mime]: repo:src/rs/vertebra-http/src/assets.rs::mime_for_path
[^rust-protected]: repo:src/rs/vertebra-http/src/assets.rs::is_protected_build_metadata
[^rust-intercept]: repo:src/rs/vertebra-http/src/response.rs::try_intercept_static_mounts
[^problem-details]: repo:src/py/vertebra/framework/problem_details.py::ProblemDetailsPlugin
[^not-found]: repo:src/py/vertebra/framework/_exceptions.py::NotFoundException
[^test-client]: repo:src/py/vertebra/testing/_client.py::AsyncTestClient
[^static-tests]: repo:src/py/tests/unit/framework/test_static_spa.py::test_static_fail_closed_protected_metadata_and_traversal
[^litestar-offload]: repo:src/py/vertebra/extensions/litestar/offload.py::offload_middlewares
[^routing-chapter]: repo:.agents/bundles/knowledge/domains/framework/routing-and-app.md
