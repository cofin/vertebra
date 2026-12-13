---
type: Task
id: "ch07:t16"
chapter_id: ch07-frontend-hmr-and-ts-sdk
title: "Send typed JSON HMR payloads from HmrNotifier and expose CodegenWatcher.is_running"
description: "Make HmrNotifier post typed JSON bodies (types-update, full-reload, css-update, update) with Content-Type: application/json to /__vertebra/hmr/signal, and add a CodegenWatcher.is_running property."
worksheet_format: compact
status: stable
state: in_progress
priority: high
verification_strategy: regression_tdd
depends_on: []
read_set:
  - "src/py/vertebra/build/codegen/_watch.py:1-20"
  - "src/py/vertebra/build/codegen/_watch.py:57-127"
  - "src/py/vertebra/utils/serializers/_json.py::encode_json_bytes"
  - "src/py/tests/unit/build/codegen/test_codegen_watch.py:1-94"
files:
  - src/py/vertebra/build/codegen/_watch.py
tests:
  - src/py/tests/unit/build/codegen/test_codegen_watch.py
estimated_loc: 115
plan_revision: 4
plan_commit: ea74084
state_revision: 1
claimed_by: codex:clean-break-ch07
claimed_at: 2026-12-13T05:43:40Z
commit: null
sources:
  - id: codegen-watch
    resource: "repo:src/py/vertebra/build/codegen/_watch.py::HmrNotifier"
    title: "HMR notifier and CodegenWatcher"
  - id: json-serializer
    resource: "repo:src/py/vertebra/utils/serializers/_json.py::encode_json_bytes"
    title: "Thread-local JSON serializer pool bytes encoder"
tags:
  - python
  - hmr
  - watcher
  - build
---

# Task ch07:t16 — Send typed JSON HMR payloads from `HmrNotifier` and expose `CodegenWatcher.is_running`

## Objective & Scope Boundary

`HmrNotifier` in `src/py/vertebra/build/codegen/_watch.py`[^codegen-watch] has two methods. `notify()` calls `notify_reload()`, and `notify_reload(reason)` posts `{"reason": reason}` with no `Content-Type` header, or an empty body when `reason` is empty. The payload carries no event type, so the Rust signal endpoint cannot tell a CSS edit from a type regeneration.

This task gives the notifier one method per event kind and a typed JSON body for each, encoded with `encode_json_bytes`[^json-serializer]. It also adds `CodegenWatcher.is_running`, which `BuildOrchestrator.is_watching` reads in `ch07:t17`.

Out of scope: `HmrEventRouter` and `classify_file` stay as they are, and no caller of `HmrNotifier` changes here (`ch07:t17` and `ch07:t03` adopt the new methods).

## Bounded Read Manifest

- `src/py/vertebra/build/codegen/_watch.py:1-20` — imports, `__all__`, and `logger`.
- `src/py/vertebra/build/codegen/_watch.py:57-127` — `HmrNotifier` and the `CodegenWatcher` constructor, `start`, and `stop`.
- `src/py/vertebra/utils/serializers/_json.py::encode_json_bytes` — `encode_json_bytes(data: Any) -> bytes`, exported from `vertebra.utils.serializers`.
- `src/py/tests/unit/build/codegen/test_codegen_watch.py:1-94` — `_DummyResponse`, the `fake_urlopen(request, *, timeout)` stub pattern, and the existing notifier and watcher tests.

## Contracts & Edge Cases

Edits in `src/py/vertebra/build/codegen/_watch.py`:

- Imports: `from collections.abc import Callable, Sequence` and `from vertebra.utils.serializers import encode_json, encode_json_bytes` (`HmrEventRouter._broadcast` keeps using `encode_json`).
- `HmrNotifier`:
  ```python
  def notify(self) -> None:
      """POST a types-update signal without surfacing delivery errors."""
      self.notify_types_update()

  def notify_types_update(self, version: str = "") -> None:
      """POST a types-update signal, including ``version`` when it is non-empty."""

  def notify_reload(self, reason: str = "") -> None:
      """POST a full-reload signal, including ``reason`` and ``path`` when ``reason`` is non-empty."""

  def notify_css_update(self, path: str) -> None:
      """POST a css-update signal for one stylesheet path."""

  def notify_update(self, paths: Sequence[str]) -> None:
      """POST css-update signals for stylesheet-only changes, or one update signal otherwise."""

  def _post_event(self, payload: dict[str, Any]) -> None:
      """POST one JSON event to the signal endpoint and log delivery failures at debug level."""
  ```
  - `notify_types_update("")` posts `{"type": "types-update"}`; a non-empty `version` posts `{"type": "types-update", "version": version}`.
  - `notify_reload("")` posts `{"type": "full-reload"}`; a non-empty `reason` posts `{"type": "full-reload", "reason": reason, "path": reason}`.
  - `notify_css_update(path)` posts `{"type": "css-update", "path": path}`.
  - `notify_update(paths)` returns without posting when `paths` is empty. When every path ends with `.css` (compared with `path.lower().endswith(".css")`) it calls `self.notify_css_update(path)` once per path in order. Otherwise it posts `{"type": "update", "path": paths[0], "updates": list(paths)}`.
  - `_post_event` builds `urllib.request.Request(self._url, data=encode_json_bytes(payload), headers={"Content-Type": "application/json"}, method="POST")`, opens it with `urllib.request.urlopen(request, timeout=1)` inside a `with` block, and catches `(urllib.error.URLError, OSError, http.client.HTTPException)` with the existing `logger.debug("HMR signal to %s failed (is the server running?)", self._url, exc_info=True)` call.
- `CodegenWatcher`: add below `uses_native_watcher`:
  ```python
  @property
  def is_running(self) -> bool:
      """Return True while the watcher thread is alive."""
      return self._thread is not None and self._thread.is_alive()
  ```

Edge cases:

- Delivery failures never raise into the watcher thread that calls the notifier.
- `notify_update(["src/a.CSS"])` counts as stylesheet-only.
- A `400` from the signal endpoint raises `urllib.error.HTTPError`, a `URLError` subclass, and is logged at debug level like any other delivery failure.
- The module keeps zero inline `#` comments.

## Test Matrix

All tests live in `src/py/tests/unit/build/codegen/test_codegen_watch.py`. Add `from vertebra.utils.serializers import decode_json` to the imports, and add a module-level helper `_decoded_body(request: urllib.request.Request) -> Any` that asserts `isinstance(request.data, bytes)` and returns `decode_json(request.data)`.

| Case | Setup | Expected Outcome |
| --- | --- | --- |
| `test_hmr_notifier_posts_to_signal_endpoint` (existing, extended) | `HmrNotifier("http://127.0.0.1:9000").notify()` with the `fake_urlopen` stub | One `POST` to `http://127.0.0.1:9000/__vertebra/hmr/signal`; `calls[0].get_header("Content-type") == "application/json"`; `_decoded_body(calls[0]) == {"type": "types-update"}` |
| `test_hmr_notifier_posts_typed_payloads` | `@pytest.mark.parametrize(("method", "args", "expected"), ...)` with `ids`, calling `getattr(notifier, method)(*args)` | `("notify_types_update", ("abc123",), [{"type": "types-update", "version": "abc123"}])`; `("notify_reload", (), [{"type": "full-reload"}])`; `("notify_reload", ("src/app.ts",), [{"type": "full-reload", "reason": "src/app.ts", "path": "src/app.ts"}])`; `("notify_css_update", ("src/app.css",), [{"type": "css-update", "path": "src/app.css"}])`; `("notify_update", (["src/a.css", "src/b.CSS"],), [{"type": "css-update", "path": "src/a.css"}, {"type": "css-update", "path": "src/b.CSS"}])`; `("notify_update", (["src/a.ts", "src/b.css"],), [{"type": "update", "path": "src/a.ts", "updates": ["src/a.ts", "src/b.css"]}])`; `("notify_update", ([],), [])`. `[_decoded_body(call) for call in calls] == expected`, and every request carries `Content-type: application/json` |
| `test_hmr_notifier_swallows_delivery_errors` (existing) | `fake_urlopen` raises `OSError` | `notify()` returns without raising |
| `test_codegen_watcher_is_running_tracks_thread_lifecycle` | `CodegenWatcher(tmp_path, lambda: None, poll_interval=0.05)` | `is_running` is `False` before `start()`, `True` after `start()`, and `False` after `stop()` |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/build/codegen/_watch.py src/py/tests/unit/build/codegen/test_codegen_watch.py
uv run --no-sync ruff format --check src/py/vertebra/build/codegen/_watch.py src/py/tests/unit/build/codegen/test_codegen_watch.py
uv run --no-sync mypy src/py/vertebra/build/codegen/_watch.py src/py/tests/unit/build/codegen/test_codegen_watch.py
uv run --no-sync pytest src/py/tests/unit/build/codegen/test_codegen_watch.py -q --tb=short
```

## Acceptance Criteria

- `HmrNotifier` posts typed JSON bodies for `types-update`, `full-reload`, `css-update`, and `update` with `Content-Type: application/json`.
- `HmrNotifier.notify()` posts `{"type": "types-update"}`.
- `CodegenWatcher.is_running` reports whether the watcher thread is alive.
- `HmrEventRouter` is unchanged.
- Ruff, Mypy, and `test_codegen_watch.py` pass with zero inline `#` comments.
