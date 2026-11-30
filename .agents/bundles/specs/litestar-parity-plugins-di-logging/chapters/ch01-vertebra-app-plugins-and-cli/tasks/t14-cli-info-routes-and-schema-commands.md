---
type: Task
id: "ch01-vertebra-app-plugins-and-cli:t14"
chapter_id: ch01-vertebra-app-plugins-and-cli
title: "Add vtb info, vtb routes, and vtb schema CLI Commands"
description: "Implement vtb info, vtb routes, and vtb schema in cli/inspect_cmd.py, register them in cli/__init__.py, and remove the duplicate discover_entry_point_commands call in _build_cli."
worksheet_format: full
status: draft
state: completed
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch01-vertebra-app-plugins-and-cli:t05"
  - "ch01-vertebra-app-plugins-and-cli:t11"
read_set:
  - "src/py/vertebra/cli/__init__.py:41-95"
  - "src/py/vertebra/cli/plugin_registry.py:86-160"
  - "src/py/vertebra/framework/openapi.py::OpenAPISpecBuilder"
  - "src/py/vertebra/framework/asyncapi.py::AsyncAPISpecBuilder"
files:
  - src/py/vertebra/cli/inspect_cmd.py
  - src/py/vertebra/cli/__init__.py
tests:
  - src/py/tests/unit/cli/test_cli_inspect.py
estimated_loc: 210
plan_revision: 2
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
updated_at: "2026-11-30T17:35:00Z"
sources:
  - id: vtb-cli-init
    resource: src/py/vertebra/cli/__init__.py::_build_cli
    title: "Root vtb Click group construction"
  - id: research-dossier
    resource: .agents/bundles/research/litestar_parity_plugins_di_logging_20261130.md
    title: "Litestar Parity Research Dossier"
tags:
  - cli
  - openapi
  - asyncapi
  - inspection
commit: 713518f2
---

# t14: Add vtb info, vtb routes, and vtb schema CLI Commands

## Objective & Scope Boundary

Add Litestar-parity application inspection commands (`vtb info`, `vtb routes`, and `vtb schema`) in `src/py/vertebra/cli/inspect_cmd.py`. Register them on the root `vtb` Click group in `src/py/vertebra/cli/__init__.py`, and remove the redundant `discover_entry_point_commands(root_cli)` call in `_build_cli` so `VertebraExtensionGroup._prepare` performs the sole entry-point scan.

Out of scope: changing `vtb run` or `vtb dev` startup banners or logging flags (Chapter 04).

## Bounded Read Manifest

- `src/py/vertebra/cli/__init__.py:41-95` (`_build_cli` command registration and duplicate entry-point scan at line 89)
- `src/py/vertebra/cli/plugin_registry.py:86-160` (`VertebraEnv` fields)
- `src/py/vertebra/framework/openapi.py::OpenAPISpecBuilder` (plus `OpenAPIPlugin` added in `t05`)
- `src/py/vertebra/framework/asyncapi.py::AsyncAPISpecBuilder` (plus `AsyncAPIPlugin` added in `t05`)

## Symbol & Signature Contracts

### `src/py/vertebra/cli/inspect_cmd.py`

- `@click.command("info")`
  - Option: `--json` (`as_json: bool = False`)
  - Callback signature: `def info(env: VertebraEnv, as_json: bool = False) -> None` (injected via `VertebraGroup`).
  - Collects `app_path`, `app_type` (`f"{type(app).__module__}.{type(app).__qualname__}"`), `vertebra_version`, `python_version`, `debug`, `route_count`, `mount_count`, and `plugins` (`{"name": type(p).__name__, "protocols": [...]}`).
  - Emits formatted JSON via `format_json(...)` when `--json` is passed, or a human-readable summary table to `click.echo`.
- `@click.command("routes")`
  - Options: `--method` (`str | None = None`), `--tag` (`str | None = None`), `--json` (`as_json: bool = False`)
  - Callback signature: `def routes(env: VertebraEnv, method: str | None = None, tag: str | None = None, as_json: bool = False) -> None`.
  - Extracts routes from native `Vertebra` (`app.routes`) or host frameworks exposing `.routes`. Filters case-insensitively by `--method` and `--tag`, sorts by `(path, method)`, and outputs JSON or a formatted table.
- `@click.command("schema")`
  - Options: `--type` (`schema_type: Literal["openapi", "asyncapi"] = "openapi"`), `--format` (`output_format: Literal["json", "yaml"] = "json"`), `--output` (`output: Path | None = None`)
  - Callback signature: `def schema(env: VertebraEnv, schema_type: str = "openapi", output_format: str = "json", output: Path | None = None) -> None`.
  - For `openapi`: reads `OpenAPIPlugin.builder.build()` if registered in `app.plugins`, else `app._openapi_builder.build()`, else `OpenAPISpecBuilder.from_app(app, config=getattr(app, "openapi_config", None)).build()` for native `Vertebra` (or `app.openapi_schema.to_schema()` on Litestar).
  - For `asyncapi`: reads `AsyncAPIPlugin.builder.build()` if registered in `app.plugins`, else `app.state["asyncapi_builder"].build()`, else `AsyncAPISpecBuilder().build()`.
  - Serializes JSON via `format_json(doc)`. For `--format yaml`, imports optional `yaml` via `import_optional("yaml")`; when unavailable, raises `CLIError("YAML export requires PyYAML.", hint="Install PyYAML or use --format json.", exit_code=EXIT_CONFIG_ERROR)`.
  - Writes UTF-8 text to `output` when `--output` is passed, or prints to stdout via `click.echo`.

### `src/py/vertebra/cli/__init__.py`

- Load `inspect_mod = ensure_module("vertebra.cli.inspect_cmd")`.
- Register `root_cli.add_command(inspect_mod.info)`, `root_cli.add_command(inspect_mod.routes)`, and `root_cli.add_command(inspect_mod.schema)`.
- Remove line 89 `plugin_registry.discover_entry_point_commands(root_cli)` so `VertebraExtensionGroup._prepare` is the sole entry-point scan location.

## Edge Cases & Error Semantics

- `vtb routes` with `--method POST` filters out non-POST routes cleanly; when zero routes match, outputs `[]` for `--json` or `"No routes matched."` in text mode.
- `vtb schema --output <path>` creates parent directories if needed and writes valid JSON or YAML.
- `vtb schema --type asyncapi` works both with `AsyncAPIPlugin` attached and when absent (emitting an empty valid AsyncAPI 3.0.0 skeleton).
- Missing `--app` or unresolvable app path raises `CLIError` with non-zero exit code.

## Public-Seam Test Blueprint

| Case | Input | Expected Output / Error |
| --- | --- | --- |
| `vtb --help` lists new commands | `runner.invoke(cli, ["--help"])` | Contains `info`, `routes`, and `schema` |
| `vtb --app mod:app info --json` | Native `Vertebra` with routes and plugins | Exit 0; JSON contains `app_path`, `route_count`, `plugins` with protocol tags |
| `vtb --app mod:app routes --method GET --tag users --json` | Native `Vertebra` with mixed GET/POST and tagged routes | Exit 0; JSON returns only matching sorted routes |
| `vtb --app mod:app schema --type openapi --output out.json` | Native `Vertebra` with `OpenAPIPlugin` and routes | Exit 0; written file parses as OpenAPI 3.1 JSON containing registered paths |
| `vtb --app mod:app schema --type asyncapi` | Native `Vertebra` with `AsyncAPIPlugin` and channel | Exit 0; stdout JSON parses as AsyncAPI 3.0.0 with channel entry |
| No duplicate entry-point scan | Import fresh `_build_cli()` and invoke `runner.invoke(group, ["--help"])` | `entry_points(group="vertebra.cli")` called once |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/cli/test_cli_inspect.py src/py/tests/unit/cli/test_cli.py -q
uv run --no-sync ruff check src/py/vertebra/cli/inspect_cmd.py src/py/vertebra/cli/__init__.py src/py/tests/unit/cli/test_cli_inspect.py
uv run --no-sync mypy src/py/vertebra/cli/inspect_cmd.py src/py/vertebra/cli/__init__.py
uv run --no-sync pyright src/py/vertebra/cli/inspect_cmd.py src/py/vertebra/cli/__init__.py
```

## Acceptance Criteria

- `vtb info`, `vtb routes`, and `vtb schema` work in both text and JSON modes and pass all unit tests.
- Entry points scan once per `VertebraExtensionGroup`.
- Ruff, Mypy, and Pyright pass cleanly.

## Notes & Discoveries

- `vtb schema` lives directly on the root CLI in `cli/__init__.py`, eliminating duplicate `CLIPlugin` boilerplate on `OpenAPIPlugin`.
