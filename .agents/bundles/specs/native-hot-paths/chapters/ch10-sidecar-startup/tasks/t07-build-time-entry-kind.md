---
type: Task
id: native-hot-paths:ch10:t07
chapter_id: ch10-sidecar-startup
title: Build-time entry kind
description: Resolve the sidecar entry kind at build time and render a bootstrap per kind, so a server-kind launch starts vertebra-server without importing the application first.
status: draft
state: completed
priority: medium
verification_strategy: staged-runtime-tests-with-import-counting
worksheet_format: full
depends_on: ["native-hot-paths:ch10:t05", "native-hot-paths:ch10:t06"]
read_set:
  - .agents/bundles/specs/native-hot-paths/chapters/ch10-sidecar-startup/spec.md
  - src/py/vertebra/build/packaging/standalone.py
  - src/py/vertebra/cli/build.py
  - src/py/tests/unit/build/test_sidecar_runtime.py
  - src/py/tests/unit/build/test_tauri_sidecar.py
files:
  - src/py/vertebra/build/packaging/standalone.py
  - src/py/vertebra/cli/build.py
tests:
  - src/py/tests/unit/build/test_sidecar_runtime.py
  - src/py/tests/unit/build/test_tauri_sidecar.py
estimated_loc: 190
plan_revision: 1
plan_commit: null
commit: 6136d5a6
sources:
  - id: chapter-spec
    resource: .agents/bundles/specs/native-hot-paths/chapters/ch10-sidecar-startup/spec.md
    title: Chapter spec sections 1.3 and 2.9
tags: [sidecar, startup, bootstrap, cli]
---
# Build-time entry kind

## Objective & Scope Boundary

Fix the double-import half of brief item 3. [^chapter-spec] The sidecar bootstrap imports the entry module only to choose between calling it and serving it. This task makes that choice once, at build time. Only the sidecar path changes. The ordinary standalone bootstrap keeps its run-time probe and `_EMBEDDED_SERVER_ENV`.

## Bounded Read Manifest

Read chapter spec sections 1.3 and 2.9. In `standalone.py`, read `build_sidecar`, `_manifest`, `_write_outputs`, `_render_bootstrap`, `_SIDECAR_SERVER_ENV`, `_run_checked`, and `_clean_env`. In `cli/build.py`, read the Tauri branch. In the two test files, read every test that launches `__main__.py`, because `test_stages_and_runs_verified_target_python_with_no_host_python` switches kind by argument today.

## Symbol & Signature Contracts

In `src/py/vertebra/build/packaging/standalone.py`:

```python
type EntryKind = Literal["server", "command"]

def build_sidecar(
    self,
    output_dir: Path,
    *,
    runtime_archive: Path,
    runtime_sha256: str,
    wheelhouse: Path,
    requirements_lock: Path,
    server_sha256: str,
    excluded_paths: tuple[Path, ...] = (),
    entry_kind: EntryKind | Literal["auto"] = "auto",
) -> Path: ...

def _probe_entry_kind(stage: Path, module: str, attribute: str) -> EntryKind:
    """Import the staged entry once with the staged interpreter and classify it."""

def _render_sidecar_bootstrap(self, kind: EntryKind) -> str:
    """Render the sidecar bootstrap for one entry kind."""
```

- `_ENTRY_PROBE` is a module constant holding the probe source. It inserts `site-packages` and `app` on `sys.path`, imports the module, reads the attribute, applies the same predicate as `_accepts_zero_positional_args` to the target and then to its `run`, and prints `command` or `server`.
- `_probe_entry_kind` runs `[python, "-I", "-S", "-B", "-c", _ENTRY_PROBE, module, attribute]` through `subprocess.run` with `cwd=stage / "app"`, `env=_clean_env()`, and captured output.
- The probe runs after `_install_wheels` and before `_compile_bytecode`.
- `build_sidecar` validates `entry_kind` against the three values, resolves `auto` through the probe, stores the result in `manifest["entry_kind"]`, and passes it to `_write_outputs`.
- `_write_outputs` takes `entry_kind: EntryKind | None` in place of `offline`. It renders `_render_sidecar_bootstrap(entry_kind)` when the kind is set and the ordinary bootstrap otherwise, and records `staged_paths` only for the sidecar. `_render_bootstrap` loses its `offline` parameter and every `offline` branch, and renders only the ordinary bootstrap.
- `_validate_staged_output` also requires `manifest.get("entry_kind")` to be `server` or `command`.

Server-kind bootstrap, required properties:

- Imports exactly `os` and `sys`.
- Computes the root from `os.path.dirname(os.path.abspath(__file__))`.
- Builds the same environment `_SIDECAR_SERVER_ENV` builds today, then sets `VERTEBRA_APP`, `VERTEBRA_APP_ROOT`, `VERTEBRA_SERVER_BINARY`, and `PYTHONPATH` as `<app><os.pathsep><site-packages>`.
- Changes directory to `app/`, then calls `os.execve(server, [server, *sys.argv[1:]], env)`.
- Writes `vertebra-server binary not found` to stderr and exits 1 when the binary is not a file.

Command-kind bootstrap, required properties:

- Sets `VERTEBRA_APP_ROOT` and `VERTEBRA_SERVER_BINARY`, changes directory to `app/`, and puts `site-packages` and `app` on `sys.path`, as today.
- Imports the entry once, then calls the target or its zero-argument `run`, and returns the integer result or 0.
- Writes `Sidecar entrypoint is not a zero-argument command` to stderr and exits 1 when neither applies. It never starts the server.

Rewrite `_SIDECAR_SERVER_ENV` in terms of `os.path` if that keeps the server-kind import list to `os` and `sys`. The resulting variables and values must not change.

In `src/py/vertebra/cli/build.py`:

```python
@click.option(
    "--entry-kind",
    type=click.Choice(["auto", "server", "command"]),
    default=None,
    help="Tauri sidecar entry kind (default: auto, resolved by importing the entry once at build time).",
)
```

The value is passed to `build_sidecar` as `entry_kind or "auto"`. A non-`None` value without `--tauri-sidecar` raises `click.ClickException("--entry-kind requires --tauri-sidecar")`.

## Edge Cases & Error Semantics

| Case | Behavior |
| --- | --- |
| Build-time import raises | `ValueError("Unable to classify the sidecar entrypoint <spec>: <stderr tail>. Pass --entry-kind server or --entry-kind command.")` |
| Probe prints anything else | Same `ValueError` |
| Attribute missing on the module | Same `ValueError`, raised at build time instead of first launch |
| `--entry-kind server` with an entry that cannot import at build time | Build succeeds; no import happens at build time |
| `--entry-kind command` with a non-callable entry | Build succeeds; launch exits 1 with the command-kind message |
| Entry kind depends on arguments or environment | The build-time result is final |
| Probe has import side effects | They happen once on the build host, in `app/` of the stage, with a clean environment and no arguments |

Repository rules: no inline `#` comments in Python source this task writes by hand, Google-style docstrings, PEP 585/604/695 types. The generated bootstrap text also carries no `#` comments.

## Public-Seam Test Blueprint

`test_sidecar_runtime.py`:

| Test | Arrange | Assert |
| --- | --- | --- |
| `test_stages_and_runs_verified_target_python_with_no_host_python` (rewrite the kind switch) | Entry `app:main`, a function returning 17 | Launch returns 17; `manifest["entry_kind"] == "command"` |
| `test_server_kind_bootstrap_starts_server_without_importing_the_app` (add) | `app.py` appends one line to the file named by `IMPORT_LOG` at import and defines `app = object()`; build with default `auto` | `manifest["entry_kind"] == "server"`; the build wrote exactly one line (the probe); after truncating the log and launching `__main__.py server`, the stub server returns 19 and the log is empty |
| Same test | Read the staged `__main__.py` | It contains no `import importlib`, `import inspect`, `import subprocess`, or `pathlib` |
| `test_explicit_entry_kind_skips_the_build_time_import` (add) | `app.py` raises at import; `entry_kind="server"` | Build succeeds and the launch reaches the stub server |
| `test_auto_entry_kind_reports_unimportable_entry` (add) | Same `app.py`; default kind | `ValueError` matching `--entry-kind server` |
| `test_command_kind_rejects_non_command_entry` (add) | `app = object()`; `entry_kind="command"` | Launch exits 1 with `not a zero-argument command` on stderr |
| Server environment unchanged | Extend the stub C server in `native_runtime` to exit 19 only when `VERTEBRA_APP`, `VERTEBRA_APP_ROOT`, `PYTHONHOME`, `PYTHONPATH`, and `VERTEBRA_PYTHON_BIN` are all set | The server-kind launch returns 19 |

`test_tauri_sidecar.py`:

| Test | Assert |
| --- | --- |
| `test_native_cli_requires_both_packaging_flags_and_explicit_inputs` (extend) | `--entry-kind server` without `--tauri-sidecar` exits non-zero and names `--tauri-sidecar` |
| `test_native_tauri_binary_executes_without_host_python_and_reuses_private_payload` | Passes unchanged with its `app:main` command entry |

## Verification

Each command finishes in under 60 seconds. No Rust changes, so `make dev` is not needed.

```bash
uv run --no-sync ruff check --fix src/py/vertebra/build/packaging/standalone.py src/py/vertebra/cli/build.py src/py/tests/unit/build/test_sidecar_runtime.py src/py/tests/unit/build/test_tauri_sidecar.py
uv run --no-sync ruff format src/py/vertebra/build/packaging/standalone.py src/py/vertebra/cli/build.py src/py/tests/unit/build/test_sidecar_runtime.py src/py/tests/unit/build/test_tauri_sidecar.py
uv run --no-sync mypy src/py/vertebra/build/packaging/standalone.py src/py/vertebra/cli/build.py
uv run --no-sync pytest src/py/tests/unit/build/test_sidecar_runtime.py -q
uv run --no-sync pytest src/py/tests/unit/build/test_tauri_sidecar.py -q
uv run --no-sync pytest src/py/tests/unit/build/test_packaging_and_pgo.py -q -k "standalone or bootstrap"
```

The last command guards the ordinary bootstrap, whose behavior must not change.

## Acceptance Criteria

- The listed tests pass.
- Application imports per server-kind launch drop from two to one. The import-log test shows zero imports in the bootstrap process.
- Measurement: with an `app.py` that sleeps 0.05 s at import, time ten server-kind launches of the staged `__main__.py` against the stub server, before and after. The after median is lower by at least 0.04 s.

```bash
for i in 1 2 3 4 5 6 7 8 9 10; do
  /usr/bin/time -p "$STAGED/runtime/bin/python3" -I -S -B "$STAGED/__main__.py" server 2>&1 | grep real
done
```

| Measure | Before | After |
| --- | --- | --- |
| Bootstrap-process imports of the entry module, server kind | 1 | 0 |
| Server-kind launch to stub server, median | 0.1001 s | 0.0291 s |
| Modules imported by the server-kind bootstrap (`python -X importtime` line count) | 82 | 22 |

## Notes & Discoveries

- Parsing the entry source cannot classify an assigned object such as `app = App()`, which is the common server case. That is why the probe imports.
- The sidecar feature is new on this branch and unreleased, so the bootstrap contract can change without a migration path.
- `_ZERO_ARGUMENT_PREDICATE` holds the `_accepts_zero_positional_args` source once. The ordinary bootstrap, the command-kind bootstrap, and `_ENTRY_PROBE` all embed it. A check against the `dd43135e` renderer confirmed the ordinary bootstrap text is byte-identical for three entrypoint shapes, with and without a bundled server.
- `_entry_target()` returns `(module, attribute or "app")` for the probe and both renderers.
- The probe reads the last non-empty stdout line, so an entry module that prints at import still classifies. A non-zero exit or any other last line raises the `ValueError` with the last stderr line.
- `test_sidecar_runtime.py` gained `test_server_kind_bootstrap_starts_server_without_importing_the_app`, which also covers the command-kind rejection (the planned `test_command_kind_rejects_non_command_entry`), and `test_explicit_entry_kind_skips_the_build_time_import`, which also covers the auto-kind failure (the planned `test_auto_entry_kind_reports_unimportable_entry`). Combining them keeps the file under 60 seconds on the loaded host (48.8 s at load average 35).
- t06's application syntax-error case passes `entry_kind="command"`, because the build-time probe now runs before bytecode compilation and would report the syntax error first. That case is `test_sidecar_rejects_uncompilable_application`; the dependency case moved into `test_sidecar_stages_unchecked_hash_bytecode`.
- The stub server in `native_runtime` exits 3 unless `VERTEBRA_APP`, `VERTEBRA_APP_ROOT`, `PYTHONHOME`, and `PYTHONPATH` are set, and 19 only with `VERTEBRA_PYTHON_BIN` under `/runtime/bin/python3`.
- Measurement on Apple M1 Max, load average 21: one staged tree (with t06 bytecode) whose `app.py` sleeps 0.05 s at import, against a stub server that exits 19. The `dd43135e` sidecar bootstrap gave a 0.1001 s median and 82 `-X importtime` lines. The server-kind bootstrap gave 0.0291 s and 22 lines, 0.071 s lower.
- This decision is listed for the user in `planner-notes.md` under Open Questions.

[^chapter-spec]: [Chapter spec](../spec.md) — verified double import and the entry-kind contract.
