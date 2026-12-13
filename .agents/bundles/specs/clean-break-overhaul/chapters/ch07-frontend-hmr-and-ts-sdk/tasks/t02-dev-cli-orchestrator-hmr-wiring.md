---
type: Task
id: "ch07:t02"
chapter_id: ch07-frontend-hmr-and-ts-sdk
title: "Expand HmrNotifier payloads and wire vtb dev and BuildOrchestrator watchers"
description: "Send typed HMR JSON payloads from HmrNotifier, pass hmr_base_url unconditionally from vtb dev, dispatch CSS and full-reload signals from BuildOrchestrator native dev loops, and run CodegenWatcher during dev mode."
worksheet_format: full
status: stable
state: completed
priority: high
verification_strategy: regression_tdd
depends_on: []
read_set:
  - "src/py/vertebra/build/codegen/_watch.py:55-128"
  - "src/py/vertebra/build/_orchestrator.py:34-126"
  - "src/py/vertebra/build/_orchestrator.py:234-269"
  - "src/py/vertebra/build/_orchestrator.py:270-318"
  - "src/py/vertebra/build/_orchestrator.py:339-367"
  - "src/py/vertebra/cli/dev.py:155-244"
  - "src/py/tests/unit/build/codegen/test_codegen_watch.py:1-52"
  - "src/py/tests/unit/build/test_orchestrator.py:325-425"
  - "src/py/tests/unit/cli/test_cli_dev.py:66-142"
files:
  - src/py/vertebra/build/codegen/_watch.py
  - src/py/vertebra/build/_orchestrator.py
  - src/py/vertebra/cli/dev.py
tests:
  - src/py/tests/unit/build/codegen/test_codegen_watch.py
  - src/py/tests/unit/build/test_orchestrator.py
  - src/py/tests/unit/cli/test_cli_dev.py
estimated_loc: 195
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: null
claimed_at: null
commit: 7346f650
sources:
  - id: codegen-watch
    resource: "repo:src/py/vertebra/build/codegen/_watch.py::HmrNotifier"
    title: "HMR notifier and CodegenWatcher"
  - id: build-orchestrator
    resource: "repo:src/py/vertebra/build/_orchestrator.py::BuildOrchestrator"
    title: "Frontend build orchestrator and native dev loop"
  - id: cli-dev
    resource: "repo:src/py/vertebra/cli/dev.py::_start_frontend_dev"
    title: "vtb dev frontend launcher"
tags:
  - python
  - hmr
  - cli
  - watcher
  - build
---

# Task ch07:t02 — Expand HmrNotifier payloads and wire vtb dev and BuildOrchestrator watchers

## Objective & Scope Boundary

Wire end-to-end watcher signaling from `vtb dev` and `BuildOrchestrator` into Rust `POST /__vertebra/hmr/signal`:

1. Extend `HmrNotifier` in `src/py/vertebra/build/codegen/_watch.py`[^codegen-watch] to send typed JSON event bodies (`types-update`, `full-reload`, `css-update`, `update`) with `Content-Type: application/json`, and add `CodegenWatcher.is_running`. Leave unused `HmrEventRouter` untouched.
2. Update `BuildOrchestrator` in `src/py/vertebra/build/_orchestrator.py`[^build-orchestrator] to include `"css"` in non-isolated `BundleDevConfig.extensions` and reuse one `HmrNotifier` in `_dev_loop`. Normalize watched CSS paths to relative POSIX paths before emitting `css-update` (vs `full-reload` for other rebuilds), preserve the JS dependency guard on `_resolve_js_deps()`, and run `CodegenWatcher` via a fresh Python subprocess during `dev(*, watch_codegen=True)`.
3. Fix `src/py/vertebra/cli/dev.py`[^cli-dev] so `hmr_base_url=f"http://{notify_host}:{port}"` and `watch_codegen=not no_reload` are passed for all `vtb dev` runs, start `BuildOrchestrator` whenever `config.has_frontend or (config.codegen and watch_codegen)`, forward `watch_codegen` into `orchestrator.dev(watch_codegen=watch_codegen)`, and guard the isolated static frontend branch (`frontend_prefix` synchronous start and `VERTEBRA_STATIC_DIR`) on `config.has_frontend`.

Follow Vertebra Python conventions: zero inline `#` comments, PEP 585/604 types, and Google-style docstrings.

## Bounded Read Manifest

- `src/py/vertebra/build/codegen/_watch.py:55-128` — `HmrNotifier` and `CodegenWatcher` lifecycle.
- `src/py/vertebra/build/_orchestrator.py:34-126` — `BuildOrchestrator.__init__`, `is_watching`, `stop`, and `dev`.
- `src/py/vertebra/build/_orchestrator.py:234-269` — `_run_native` `BundleDevConfig` and `dev_config.extensions` setup.
- `src/py/vertebra/build/_orchestrator.py:270-318` — `_run_native` dev rebuild loop and `HmrNotifier` call.
- `src/py/vertebra/build/_orchestrator.py:339-367` — `_run_codegen` implementation.
- `src/py/vertebra/cli/dev.py:155-244` — `dev` frontend launch call and `_start_frontend_dev`.
- `src/py/tests/unit/build/codegen/test_codegen_watch.py:1-52` — existing `HmrNotifier` tests.
- `src/py/tests/unit/build/test_orchestrator.py:325-425` — existing native dev watcher and `test_isolated_dev_reuses_one_sdk_client_copy` tests.
- `src/py/tests/unit/cli/test_cli_dev.py:66-142` — existing `vtb dev` launch tests.

## Symbol & Signature Contracts

1. **`src/py/vertebra/build/codegen/_watch.py`**:
   - On `HmrNotifier`:
     - Add private `_post_event(self, payload: dict[str, Any]) -> None`: encodes `payload` with `encode_json(payload).encode("utf-8")`, creates `urllib.request.Request(self._url, data=data, headers={"Content-Type": "application/json"}, method="POST")`, and sends via `urllib.request.urlopen(request, timeout=1)`, suppressing `(urllib.error.URLError, OSError, http.client.HTTPException)` with debug logging.
     - `notify(self) -> None`: delegates to `self.notify_types_update()`.
     - `notify_types_update(self, version: str = "") -> None`: posts `{"type": "types-update", "version": version}` when `version` is non-empty, else `{"type": "types-update"}`.
     - `notify_reload(self, reason: str = "") -> None`: posts `{"type": "full-reload", "reason": reason, "path": reason}` when `reason` is non-empty, else `{"type": "full-reload"}`.
     - `notify_css_update(self, path: str) -> None`: posts `{"type": "css-update", "path": path}`.
     - `notify_update(self, paths: Sequence[str]) -> None`: if `paths` is empty, return; if every path ends with `.css` (case-insensitive), call `self.notify_css_update(path)` for each; otherwise post `{"type": "update", "path": paths[0], "updates": list(paths)}`.
   - On `CodegenWatcher`:
     - Add property `is_running(self) -> bool` returning `bool(self._thread is not None and self._thread.is_alive())`.
   - Leave `HmrEventRouter` unchanged.
2. **`src/py/vertebra/build/_orchestrator.py`**:
   - Import `subprocess`, `sys`, and `CodegenWatcher` (alongside `HmrNotifier` from `vertebra.build.codegen._watch`).
   - Add `self._codegen_watcher: CodegenWatcher | None = None` in `__init__`.
   - Update `is_watching` property to return `True` if either the native bundler watcher loop is alive OR `(self._codegen_watcher is not None and self._codegen_watcher.is_running)`.
   - Update `stop()` to stop and clear `self._codegen_watcher` before clearing bundler/vite handles.
   - Add private helper `_normalize_css_hmr_path(self, raw_path: str, frontend_root: Path) -> str`:
     - Construct `candidate = Path(raw_path)`.
     - If `candidate.is_absolute()`: resolve `resolved = candidate.resolve()`; if `resolved.is_relative_to(frontend_root)` return `resolved.relative_to(frontend_root).as_posix()`; else if `resolved.is_relative_to(self.project_dir)` return `resolved.relative_to(self.project_dir).as_posix()`; else return `candidate.name`.
     - Otherwise return `candidate.as_posix()`.
   - Add private helper `_run_codegen_subprocess(self) -> bool`:
     - Invokes `[sys.executable, "-c", _CODEGEN_SUBPROCESS_SCRIPT, str(self.project_dir), self._app_path, str(self.project_dir / self.config.codegen_output), ",".join(self.config.codegen_targets)]` with `cwd=str(self.project_dir)`, `capture_output=True`, `text=True`, `check=False`, `timeout=30`, and `env` prepending `str(self.project_dir)` to `PYTHONPATH` so edited modules under `self.project_dir` load fresh outside the parent process's `sys.modules` cache.
     - `_CODEGEN_SUBPROCESS_SCRIPT` reads `sys.argv[1:5]` (no code string interpolation), constructs `BuildOrchestrator(Path(project_dir), BuildConfig(codegen=True, app=app_path, codegen_output=out_dir, codegen_targets=targets), app_path=app_path)`, and runs `.codegen_only(output_dir=Path(out_dir), targets=targets)`.
     - Returns `True` on exit code `0`; logs `stderr` at `WARNING` and returns `False` on non-zero exit or timeout so broken mid-edit Python files do not emit spurious `types-update` signals.
   - Update `dev(self, *, watch_codegen: bool = True) -> None`:
     - Resolve dev port only when `self.config.has_frontend`.
     - If `self.config.codegen`:
       - Run initial `self._run_codegen()`.
       - If `watch_codegen and self._app_path`: instantiate `notifier = HmrNotifier(self._hmr_base_url) if self._hmr_base_url else None`, define `_on_python_change` calling `if self._run_codegen_subprocess() and notifier is not None: notifier.notify_types_update()`, create and start `self._codegen_watcher = CodegenWatcher(self.project_dir, _on_python_change)`, and register `atexit.register(self.stop)`.
     - If `self.config.has_frontend`:
       - Preserve the dependency guard: `if self.config.js.dependencies or self.config.js.dev_dependencies: self._resolve_js_deps()`.
       - Run `self._run_bundler(dev=True)`.
   - In `_run_native`:
     - In the `if dev:` block (lines 251-267): keep the extended list for `self._frontend_base is not None`, and in the `else:` branch (non-isolated dev mode) ensure `"css"` is appended to `dev_config.extensions` when `"css" not in dev_config.extensions` so `SourceWatcher` reports `.css` edits.
     - In `_dev_loop()`:
       - Instantiate `notifier = HmrNotifier(self._hmr_base_url) if self._hmr_base_url else None` once before the loop.
       - After `build()` succeeds on `changed`: if `notifier is not None`:
         - When `self._frontend_base is None` and all `p.lower().endswith(".css")` for `p in changed`: call `notifier.notify_css_update(self._normalize_css_hmr_path(path, frontend_root))` for each `path` in `changed`.
         - Otherwise: call `notifier.notify_reload(reason=changed[0])`.
3. **`src/py/vertebra/cli/dev.py`**:
   - In `dev()`:
     - Pass `hmr_base_url=f"http://{notify_host}:{port}"` unconditionally and `watch_codegen=not no_reload` to `_start_frontend_dev(...)`.
     - Guard the isolated static frontend environment wiring (line 168) on `config.has_frontend`: `if scope is not None and frontend_orch is not None and frontend_orch.config.has_frontend:`.
   - Update `_start_frontend_dev` signature:
     ```python
     def _start_frontend_dev(
         project_dir: Path,
         app_path: str,
         *,
         frontend_prefix: str | None = None,
         hmr_base_url: str | None = None,
         watch_codegen: bool = True,
     ) -> tuple[BuildOrchestrator | None, threading.Thread | None]:
     ```
   - Return `(None, None)` only when `not config.has_frontend and not (config.codegen and watch_codegen)`.
   - Pass `frontend_prefix=frontend_prefix if config.has_frontend else None` to `BuildOrchestrator(...)`.
   - Guard the synchronous isolated frontend branch (line 231) on `if frontend_prefix is not None and config.has_frontend:`, calling `orchestrator.dev(watch_codegen=watch_codegen)`.
   - Otherwise start `threading.Thread(target=orchestrator.dev, kwargs={"watch_codegen": watch_codegen}, name="vertebra-frontend-dev", daemon=True)` and return `(orchestrator, thread)`.

## Edge Cases & Error Semantics

- `HmrNotifier` delivery failures (`URLError`, `OSError`, `HTTPException`) continue to log at `DEBUG` without raising into watcher threads.
- When `self._frontend_base is not None` (isolated static SPA dev), CSS files are hashed into the exported bundle, so CSS edits must still emit `notify_reload(reason=changed[0])` rather than `notify_css_update`.
- Normalized CSS HMR paths must never contain absolute OS filesystem prefixes (for example `/tmp/.../src/app.css` normalizes to `src/app.css`) so `HotReloadClient.hotSwapCss` matches `<link rel="stylesheet" href="/src/app.css">` and `<link rel="stylesheet" href="src/app.css">` without falling back to a full page reload.
- Leaving `self._resolve_js_deps()` guarded by `if self.config.js.dependencies or self.config.js.dev_dependencies:` preserves `test_isolated_dev_reuses_one_sdk_client_copy` (which asserts only `.vertebra/dev-sdk` is synced when no JS dependencies are declared).
- When `watch_codegen=False` (`vtb dev --no-reload`), `BuildOrchestrator.dev(watch_codegen=False)` still performs the initial `_run_codegen()` if `config.codegen` is `True`, but does not start `CodegenWatcher`.
- When `cross_origin_isolation` sets `scope` on a backend-only app (`has_frontend=False`, `codegen=True`), `_start_frontend_dev` runs on the daemon thread without invoking the synchronous isolated frontend branch, and `dev()` does not set `VERTEBRA_STATIC_DIR`.
- `BuildOrchestrator.stop()` must be idempotent even when called from both `finally` and `atexit`.
- `cli/dev.py` with IPv6 `host="::"` continues normalizing `notify_host` to `"127.0.0.1"`, and explicit IPv6 addresses wrap in brackets (`[::1]`).

## Public-Seam Test Blueprint

1. `src/py/tests/unit/build/codegen/test_codegen_watch.py`:
   - Verify `HmrNotifier.notify()` sends `{"type": "types-update"}` with `Content-Type: application/json`.
   - Verify `notify_types_update("abc123")`, `notify_reload("src/app.ts")`, `notify_css_update("src/app.css")`, and `notify_update(["src/a.css"])` vs `notify_update(["src/a.ts", "src/b.css"])` emit exact JSON payloads to `/__vertebra/hmr/signal`.
2. `src/py/tests/unit/build/test_orchestrator.py`:
   - Verify `BuildOrchestrator(..., hmr_base_url="http://127.0.0.1:8000").dev()` in non-isolated mode watches `.css` edits (confirming `"css"` is in `dev_config.extensions`), triggers `notify_reload` on `.ts` edit, and triggers `notify_css_update("src/app.css")` (relative POSIX path, not absolute OS path) on `.css`-only edit.
   - Verify `BuildOrchestrator.dev()` with `codegen=True` starts `CodegenWatcher` on a temporary `.py` app module already cached in `sys.modules`. Editing that `.py` file to add or change a route must re-emit updated route output via the fresh subprocess, call `notify_types_update`, and stop cleanly on `stop()`.
   - Verify `BuildOrchestrator.dev(watch_codegen=False)` with `codegen=True` runs initial codegen once without starting `CodegenWatcher`.
   - Keep existing `test_isolated_dev_reuses_one_sdk_client_copy` passing unchanged.
3. `src/py/tests/unit/cli/test_cli_dev.py`:
   - Verify `vtb dev` passes `hmr_base_url="http://127.0.0.1:8000"` and `watch_codegen=True` (and `watch_codegen=False` with `--no-reload`) to `_start_frontend_dev` even when no `cross_origin_isolation` offload plan is active.
   - Verify `_start_frontend_dev` with `has_frontend=False`, `codegen=True`, `frontend_prefix="/app"` uses the daemon thread (not synchronous isolated branch) and forwards `watch_codegen` to `BuildOrchestrator.dev`.
   - Verify `dev()` with `cross_origin_isolation` scope and a codegen-only `frontend_orch` (`has_frontend=False`) does not set `VERTEBRA_STATIC_DIR`.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/build/codegen/_watch.py src/py/vertebra/build/_orchestrator.py src/py/vertebra/cli/dev.py src/py/tests/unit/build/codegen/test_codegen_watch.py src/py/tests/unit/build/test_orchestrator.py src/py/tests/unit/cli/test_cli_dev.py
uv run --no-sync ruff format --check src/py/vertebra/build/codegen/_watch.py src/py/vertebra/build/_orchestrator.py src/py/vertebra/cli/dev.py
uv run --no-sync mypy src/py/vertebra/build/codegen/_watch.py src/py/vertebra/build/_orchestrator.py src/py/vertebra/cli/dev.py
uv run --no-sync pytest src/py/tests/unit/build/codegen/test_codegen_watch.py src/py/tests/unit/build/test_orchestrator.py src/py/tests/unit/cli/test_cli_dev.py -q --tb=short
```

## Acceptance Criteria

- `HmrNotifier` emits typed JSON bodies (`types-update`, `full-reload`, `css-update`, `update`) with `Content-Type: application/json`, and `HmrEventRouter` remains unmodified.
- `vtb dev` always supplies `hmr_base_url` and `watch_codegen=not no_reload` to `_start_frontend_dev`, and guards isolated frontend launch and `VERTEBRA_STATIC_DIR` on `config.has_frontend`.
- `BuildOrchestrator.dev(watch_codegen=...)` watches `.css` files in non-isolated dev mode, normalizes CSS paths to relative POSIX paths for `notify_css_update`, and preserves the JS dependency guard on `_resolve_js_deps()`. `CodegenWatcher` refreshes run in a fresh Python subprocess so `.py` edits update emitted output, and `stop()` cleans up all watchers.
- Ruff, Mypy, and all three targeted pytest files pass with zero errors and zero inline Python `#` comments.

## Notes & Discoveries

- In `src/py/vertebra/cli/dev.py:166`, the existing conditional `if scope is not None else None` disabled HMR signal delivery for all standard apps without `CrossOriginIsolationPolicy`. Removing that guard restores live watcher-to-Rust-HMR signaling across every `vtb dev` workflow.

The CLI supplies the wheel client directory. An IPv6 wildcard listener uses [::1] as its notification host. Use fresh bytecode when regenerating after rapid source edits.
