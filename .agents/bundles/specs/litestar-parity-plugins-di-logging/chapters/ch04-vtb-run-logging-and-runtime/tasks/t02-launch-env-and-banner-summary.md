---
type: Task
id: "ch04-vtb-run-logging-and-runtime:t02"
chapter_id: ch04-vtb-run-logging-and-runtime
title: "Extend ServerLaunchEnv logging propagation and StartupSummary banner renderer"
description: "Propagate VERTEBRA_LOG_FORMAT, VERTEBRA_ACCESS_LOG, and VERTEBRA_ACCESS_LOG_FORMAT via ServerLaunchEnv, load [tool.vertebra.logging] overrides, and render compact startup summaries in TTY and non-TTY modes."
worksheet_format: compact
status: draft
state: completed
priority: P1
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/py/vertebra/cli/_launch.py:54-205"
  - "src/py/vertebra/cli/banner/__init__.py:1-5"
  - "src/py/vertebra/cli/banner/renderer.py:1-119"
  - "src/py/vertebra/cli/theme.py:56-130"
  - "src/py/tests/unit/cli/test_cli_banner.py:1-134"
files:
  - src/py/vertebra/cli/_launch.py
  - src/py/vertebra/cli/banner/__init__.py
  - src/py/vertebra/cli/banner/renderer.py
tests:
  - src/py/tests/unit/cli/test_cli_banner.py
estimated_loc: 170
plan_revision: 1
plan_commit: a62dae6
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: null
last_verified_commit: null
verification_evidence: null
created_at: "2026-11-30T17:02:00Z"
updated_at: "2026-11-30T17:02:00Z"
commit: 448f508d
sources:
  - id: vtb-cli-launch
    resource: src/py/vertebra/cli/_launch.py::ServerLaunchEnv
    title: "CLI ServerLaunchEnv and pyproject config helpers"
  - id: vtb-cli-banner
    resource: src/py/vertebra/cli/banner/renderer.py::render_banner
    title: "CLI banner and startup summary renderer"
tags:
  - cli
  - logging
  - banner
---

# Extend `ServerLaunchEnv` Logging Propagation and `StartupSummary` Banner Renderer

## Objective & Scope Boundary

Add logging environment propagation and `[tool.vertebra.logging]` override loading to `src/py/vertebra/cli/_launch.py`, and add `StartupSummary` plus compact TTY and non-TTY startup summary rendering to `src/py/vertebra/cli/banner/renderer.py`.[^vtb-cli-launch][^vtb-cli-banner]

Out of scope: Click option declarations in `run.py` and `dev.py` (handled by `t03`).

## Bounded Read Manifest

- `src/py/vertebra/cli/_launch.py:54-205`
- `src/py/vertebra/cli/banner/__init__.py:1-5`
- `src/py/vertebra/cli/banner/renderer.py:1-119`
- `src/py/vertebra/cli/theme.py:56-130`
- `src/py/tests/unit/cli/test_cli_banner.py:1-134`

## Contracts & Edge Cases

- `src/py/vertebra/cli/_launch.py`:
  - Export `load_logging_pyproject_config` in `__all__`.
  - `load_logging_pyproject_config(project_dir: Path | None = None) -> dict[str, Any]`:
    - Resolve `pyproject_path = (project_dir or Path.cwd()) / "pyproject.toml"`. Return `{}` when missing.
    - Read `section = read_pyproject_section("logging", start_path=pyproject_path)` directly (supports `[tool.vertebra.logging]` and `[tool.vtb.logging]` fallback without importing `vertebra.telemetry.logger` or `vertebra._vertebra`).
    - Return a normalized dictionary containing only keys explicitly present in `section`:
      - `"level"`: `str(section["level"]).strip().lower()` when present and non-empty.
      - `"log_format"`: `str(section["format"]).strip().lower()` when `"format"` is present and non-empty; else `"json"` / `"plain"` from `bool(section["json_format"])` when `"json_format"` is present.
      - `"access_log_enabled"`: `bool(section["access_log_enabled"])` when present.
      - `"access_log_format"`: `str(section["access_log_format"]).strip()` when present and non-empty.
  - Update frozen fields on `ServerLaunchEnv`:
    - `log_level: str | None = None`
    - `log_format: str | None = None`
    - `access_log: bool | None = None`
    - `access_log_format: str | None = None`
  - Update `ServerLaunchEnv.to_environ`:
    - Resolve `env["VERTEBRA_LOG_LEVEL"] = (self.log_level or env.get("VERTEBRA_LOG_LEVEL") or "info").strip().lower() or "info"`.
    - Resolve `env["VERTEBRA_LOG_FORMAT"] = (self.log_format or env.get("VERTEBRA_LOG_FORMAT") or "auto").strip().lower() or "auto"`.
    - If `self.access_log is True`: set `env["VERTEBRA_ACCESS_LOG"] = "1"`.
    - If `self.access_log is False`: set `env["VERTEBRA_ACCESS_LOG"] = "0"`.
    - If `self.access_log is None`: preserve any inherited `VERTEBRA_ACCESS_LOG` without overwriting it.
    - If `self.access_log_format` is non-empty after stripping: set `env["VERTEBRA_ACCESS_LOG_FORMAT"] = self.access_log_format.strip()`.
- `src/py/vertebra/cli/banner/renderer.py` and `src/py/vertebra/cli/banner/__init__.py`:
  - Export `__all__ = ("StartupSummary", "inspect_app_summary", "render_banner", "render_shutdown", "render_startup_summary")` in both `renderer.py` and `banner/__init__.py`.
  - Define `StartupSummary(msgspec.Struct, frozen=True, gc=False, kw_only=True)` with fields: `app_path: str`, `url: str`, `mode: str = "serve"`, `topology: str = "embedded"`, `workers: int = 1`, `threads: int = 1`, `interface: str = "native"`, `loop: str = "auto"`, `route_count: int | None = None`, `plugins: tuple[str, ...] = ()`.
  - Define `inspect_app_summary(app: Any) -> tuple[int | None, tuple[str, ...]]`:
    - Accept an already-resolved application object (no `import_app` call inside `banner/renderer.py`). Return `(None, ())` when `app is None`.
    - Extract `route_count` from `len(app.routes)` when `app.routes` is sized (falling back to `len(app._handlers)` when `routes` is absent).
    - Extract plugin class names from `app.plugins` (supporting `PluginRegistry` iteration or `list`/`tuple`).
  - Define `render_startup_summary(summary: StartupSummary, *, vc: Console | None = None) -> None`:
    - Render a compact, readable summary to `target = vc or console` (`stderr`) showing `app_path`, `url`, `topology`, `workers`/`threads`, `interface`, `loop`, and optional `route_count` and `plugins` (works in both TTY and non-TTY modes; omits ASCII logo in non-TTY).
  - Update `render_banner(*, mode: str = "serve", host: str = "127.0.0.1", port: int = 8000, workers: int = 1, vc: Console | None = None, summary: StartupSummary | None = None, log_level: str = "info") -> None`:
    - When `log_level.strip().lower() in {"warning", "warn", "error", "critical"}`: return immediately without printing in both TTY and non-TTY modes.
    - When `not target.is_tty`: if `summary is None`, return immediately (preserving existing non-TTY skip behavior); if `summary is not None`, call `render_startup_summary(summary, vc=target)` and return.
    - When `target.is_tty`: render logo, version, and either rich `StartupSummary` details (when `summary is not None`) or the existing `mode -> host:port` line, followed by Python/Rust/Frontend line and `render_startup_blocks(target)`.

## Test Matrix

| Case | Input | Expected Output / Error |
| --- | --- | --- |
| `ServerLaunchEnv` defaults | `ServerLaunchEnv(app_path="m:app", host="127.0.0.1", port=8000).to_environ({})` | Sets `VERTEBRA_LOG_LEVEL="info"` and `VERTEBRA_LOG_FORMAT="auto"`; omits `VERTEBRA_ACCESS_LOG` and `VERTEBRA_ACCESS_LOG_FORMAT` |
| `ServerLaunchEnv` preserves inherited logging env | `log_level=None`, `log_format=None`, `access_log=None`, `base={"VERTEBRA_LOG_LEVEL": "debug", "VERTEBRA_LOG_FORMAT": "json", "VERTEBRA_ACCESS_LOG": "0"}` | Preserves `"debug"`, `"json"`, and `"0"` without overwriting |
| `ServerLaunchEnv` explicit logging fields | `log_level="warning"`, `log_format="json"`, `access_log=False`, `access_log_format="combined"` | Overrides base env with `VERTEBRA_LOG_LEVEL="warning"`, `VERTEBRA_LOG_FORMAT="json"`, `VERTEBRA_ACCESS_LOG="0"`, `VERTEBRA_ACCESS_LOG_FORMAT="combined"` |
| `load_logging_pyproject_config` | `tmp_path/pyproject.toml` with partial `[tool.vertebra.logging]` or `[tool.vtb.logging]` | Returns only declared keys without importing `vertebra._vertebra` |
| `inspect_app_summary` on resolved app | Resolved `Vertebra` app vs `None` | Returns `(route_count, plugin_names)` for live app and `(None, ())` for `None` |
| `render_banner` TTY with `StartupSummary` | `summary=StartupSummary(app_path="demo:app", url="https://127.0.0.1:8443", topology="shm", workers=4, threads=2, interface="native", loop="uvloop", route_count=12, plugins=("OpenAPIPlugin",))` | Output includes app path, `https://127.0.0.1:8443`, `shm`, `4 workers`, `2 threads`, `native`, `uvloop`, `12 routes`, and `OpenAPIPlugin` |
| `render_banner` non-TTY with `StartupSummary` | Pipe console + `summary=...` | Emits compact plain-text summary without ASCII block logo |
| `render_banner` non-TTY without `StartupSummary` | Pipe console + `summary=None` | Produces empty string (existing `test_banner_skips_non_tty` passes) |
| `render_banner` suppressed by warning/error log level | `log_level="warning"` or `"error"` on TTY and non-TTY | Produces empty string |

## Verification

- Initial: Add tests to `src/py/tests/unit/cli/test_cli_banner.py` covering `ServerLaunchEnv` logging vars, `StartupSummary`, non-TTY compact output, and warning/error suppression; run `uv run --no-sync pytest src/py/tests/unit/cli/test_cli_banner.py -q` and confirm failure before edits.
- Final: Run `uv run --no-sync pytest src/py/tests/unit/cli/test_cli_banner.py -q` and `uv run --no-sync ruff check src/py/vertebra/cli/_launch.py src/py/vertebra/cli/banner/__init__.py src/py/vertebra/cli/banner/renderer.py src/py/tests/unit/cli/test_cli_banner.py` and confirm exit `0`.

## Acceptance Criteria

- [ ] Maps to R2 (`REQ-10`).
- [ ] `ServerLaunchEnv.to_environ` propagates `VERTEBRA_LOG_FORMAT`, `VERTEBRA_ACCESS_LOG`, and `VERTEBRA_ACCESS_LOG_FORMAT` while preserving omitted env overrides.
- [ ] `render_banner` and `render_startup_summary` display full runtime metadata in TTY and non-TTY modes and stay silent for `warning`/`error` log levels.

[^vtb-cli-launch]: `src/py/vertebra/cli/_launch.py::ServerLaunchEnv`
[^vtb-cli-banner]: `src/py/vertebra/cli/banner/renderer.py::render_banner`


## Notes & Discoveries

- Red run: the new tests failed at collection with `ImportError: cannot import name 'load_logging_pyproject_config'`.
- Green run: `test_cli_banner.py` gives 65 passed. Ruff check, Ruff format check, Mypy, and Pyright pass on the three owned files and the test file.
- `uv run` could not lock its read-only cache, so pytest, Ruff, Mypy, and Pyright ran from `.venv/bin`. `make lint` was not run, because it auto-fixes files across the repository that other workers are editing.
- A wider run over `src/py/tests/unit/cli`, `test_runtime_tuning.py`, and `test_lazy_mounts.py` gives 414 passed, 5 failed. The 5 failures are pooled-transport tests in `test_mcp_cli.py`, which does not reference `_launch`, `banner`, or `ServerLaunchEnv`. Their cause was not investigated.
- The "without importing `vertebra._vertebra`" clause is met by construction (`_launch.py` imports only `read_pyproject_section`). No test asserts it, because the test process has already imported the extension.
- `ServerLaunchEnv.log_level` now defaults to `None`, so a launch without it inherits `VERTEBRA_LOG_LEVEL`. The Litestar plugin, `run.py`, and `dev.py` all pass `log_level` explicitly.
- The new `ServerLaunchEnv` fields `log_format`, `access_log`, and `access_log_format` are appended after `base_app_path`.
- Caveats are recorded in `.agents/bundles/knowledge/domains/telemetry/limitations.md`.
