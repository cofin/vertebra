---
type: Task
id: "ch09:t09"
chapter_id: ch09-sqlspec-sqlalchemy-host-extensions
title: "Add vtb flask CLI integration and Flask inspection support (#506)"
description: "Add src/py/vertebra/cli/flask.py exposing the vtb flask command group (FLASK_APP/factory resolution, app.cli command discovery, routes), mount it in cli/__init__.py, add Flask url_map/plugin inspection in cli/inspect_cmd.py, and regenerate docs/reference/cli.md."
worksheet_format: full
status: draft
state: completed
priority: medium
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/py/vertebra/cli/__init__.py:39-100"
  - "src/py/vertebra/cli/inspect_cmd.py:216-243"
  - "src/py/vertebra/cli/inspect_cmd.py:311-440"
  - "src/py/vertebra/cli/sqlspec.py:79-145"
  - "docs/reference/cli.md:1-60"
  - "src/py/tests/unit/extensions/flask/test_plugin.py:1400-1488"
files:
  - src/py/vertebra/cli/flask.py
  - src/py/vertebra/cli/__init__.py
  - src/py/vertebra/cli/inspect_cmd.py
  - docs/reference/cli.md
tests:
  - src/py/tests/unit/extensions/flask/test_plugin.py
estimated_loc: 190
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: e6d18d3b0
sources:
  - id: cli-init
    resource: "repo:src/py/vertebra/cli/__init__.py::_build_cli"
    title: "Root vtb Click CLI command registration"
tags:
  - flask
  - cli
  - wsgi
completed_at: 2026-12-17T00:15:19Z
blocked_reason: null
---

# Task ch09:t09 — Add vtb flask CLI integration and Flask inspection support (#506)

## Objective & Scope Boundary

Integrate Flask applications into `vtb` via a new `src/py/vertebra/cli/flask.py` module mounted in `src/py/vertebra/cli/__init__.py`[^cli-init] and Flask route/plugin introspection in `src/py/vertebra/cli/inspect_cmd.py`. Avoids touching `ch01`-owned CLI modules (`plugin_registry.py`, `run.py`, `dev.py`, `banner/renderer.py`). Covers GitHub issue `#506` only.

## Bounded Read Manifest

- `src/py/vertebra/cli/__init__.py:39-100` (`_build_cli`)
- `src/py/vertebra/cli/inspect_cmd.py:216-243,311-440` (`_iter_app_plugins`, `_extract_routes_from_iterable`, `_extract_routes`)
- `src/py/vertebra/cli/sqlspec.py:79-145` (reference lazy Click subgroup pattern)
- `docs/reference/cli.md:1-60` (generated CLI reference regenerated after mounting `vtb flask`)
- `src/py/tests/unit/extensions/flask/test_plugin.py:1400-1488`

## Symbol & Signature Contracts

1. **`src/py/vertebra/cli/flask.py`**:
   - Import `flask` and `vertebra.extensions.flask` lazily inside command handlers and `resolve_flask_app` rather than at module import time, keeping `vertebra/cli/*` (`vertebra-core` wheel) importable when `flask` or `vertebra-server` (`vertebra/extensions/flask/*`) is not installed.
   - Define `resolve_flask_app(app_path: str | None = None, *, app_dir: Path | None = None) -> tuple[Any, str]` resolving `app_path`, `FLASK_APP`, `VERTEBRA_APP`, `[tool.vertebra].app` / `[tool.flask].app`, or Flask autodiscovery (`app.py`, `wsgi.py`), invoking `create_app()`/`make_app()` factories (including `ScriptInfo`-free or zero-arg factories) and lazily importing `ensure_vertebra_integration` from `vertebra.extensions.flask` to ensure `VertebraPlugin` attachment.
   - Define `FlaskCLIGroup(VertebraGroup)` (`name="flask"`) that lazily merges commands from the resolved Flask `app.cli.commands` (and `Blueprint` CLI groups) alongside built-in `vtb flask routes` and `vtb flask shell` (or `run` forwarding to `vertebra.cli.run.run`), setting `with app.app_context():` when invoking Flask `app.cli` commands.
   - Define `register_flask_cli(cli_group: click.Group) -> None` and export `flask_group`.
2. **`src/py/vertebra/cli/__init__.py`**:
   - Mount `flask_mod.flask_group` on `root_cli` inside `_build_cli()` without eagerly importing `flask` or `vertebra.extensions.flask` at `vtb` import time (`import_optional("flask")` / lazy `FlaskCLIGroup` resolution only when `vtb flask` is invoked or inspected).
3. **`src/py/vertebra/cli/inspect_cmd.py`**:
   - Extend `_extract_routes` and `_iter_app_plugins` to inspect Flask `app.url_map.iter_rules()` (reporting sorted HTTP methods, rule paths, and endpoint view functions) and `app.extensions` (`vertebra` `FlaskPluginState` -> `plugin`), so `vtb info` and `vtb routes` work on Flask apps and factories.
4. **`docs/reference/cli.md`**:
   - Regenerate `docs/reference/cli.md` with `uv run --no-sync python -m tools.docs.generate_cli_docs` after mounting `flask_mod.flask_group` so `make docs` (`generate_cli_docs --check`) stays green. Coordinate with `ch01:t08`, which also regenerates `docs/reference/cli.md`.

## Edge Cases & Error Semantics

- `import vertebra.cli` must succeed without `flask` or `vertebra.extensions.flask` installed (`MissingDependencyError` or clean `CLIError` only when running `vtb flask` commands without Flask).
- Flask apps without `VertebraPlugin` manually attached must still be auto-integrated and have their `url_map` routes and `@app.cli.command()` commands discovered.
- Never import `vertebra.cli` from `vertebra.extensions.flask` so `test_import_boundaries.py` layer ordering stays intact.

## Public-Seam Test Blueprint

- Extend `src/py/tests/unit/extensions/flask/test_plugin.py` with `CliRunner` tests covering:
  - `vtb flask` discovering a Flask instance and a `create_app()` factory via `--app` and `FLASK_APP`.
  - Custom `@app.cli.command("seed")` invoked through `vtb flask --app ... seed` inside Flask's `app_context`.
  - `vtb flask routes --app ...`, `vtb routes --app ... --format json`, and `vtb info --app ... --json` reporting Flask routes and `VertebraPlugin`.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/cli/flask.py src/py/vertebra/cli/__init__.py src/py/vertebra/cli/inspect_cmd.py src/py/tests/unit/extensions/flask/test_plugin.py && uv run --no-sync mypy src/py/vertebra/cli/flask.py src/py/vertebra/cli/__init__.py src/py/vertebra/cli/inspect_cmd.py && uv run --no-sync pytest src/py/tests/unit/extensions/flask/test_plugin.py -q --tb=short && uv run --no-sync python -m tools.docs.generate_cli_docs --check
```

## Acceptance Criteria

- Issue `#506` criteria pass: Flask app instances and factories integrate with `vtb` (`vtb flask`, `vtb routes`, `vtb info`, and `app.cli` command discovery) with lazy imports keeping `vertebra/cli/*` isolated from `vertebra/extensions/flask/*`.
- `ruff`, `mypy`, `test_plugin.py`, `generate_cli_docs --check`, and `test_import_boundaries.py` pass with zero errors.

## Notes & Discoveries

- Note for `ch12` (`#529`): Update `.agents/bundles/knowledge/domains/framework/framework-extension-limitations.md` once `vtb flask` CLI integration lands.
- `ensure_vertebra_integration` resides in `vertebra.cli.plugin_registry` rather than `vertebra.extensions.flask`; `resolve_flask_app` lazily imports `vertebra.extensions.flask` via `import_optional` and attaches `VertebraPlugin` when neither `FlaskPluginState` nor `VertebraPlugin` is already present (preserving custom-configured plugins).
- `vtb info` and `vtb routes` resolve via `VertebraEnv.from_env` (`VERTEBRA_APP` / `[tool.vertebra].app`), whereas `vtb flask` (`resolve_flask_app`) also checks `FLASK_APP`, `[tool.flask].app`, `app.py`/`wsgi.py`, and defaulted factories.
