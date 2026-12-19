---
type: Research
title: "CLI Dependencies and Package Topology"
description: "Evaluation of removing rich, rich-click, pyyaml, and click from Vertebra and assessing the vertebra-core and vertebra-server distribution split."
status: stable
tags:
  - research
  - cli
  - dependencies
  - packaging
  - litestar
generated:
  by: agent:bb-scout
  at: "2026-12-18T21:35:00Z"
verified:
  - by: agent:bb-scout
    at: "2026-12-18T21:35:00Z"
    commit: "93ae94cb7"
sources:
  - id: pyproject
    resource: repo:pyproject.toml
    title: "Root vertebra-core manifest, extras, and bumpversion config"
  - id: server-pyproject
    resource: repo:src/rs/vertebra-http/pyproject.toml
    title: "vertebra-server Maturin manifest and dependencies"
  - id: http-cargo
    resource: repo:src/rs/vertebra-http/Cargo.toml
    title: "vertebra-http Rust crate dependencies"
  - id: root-init
    resource: repo:src/py/vertebra/__init__.py::main_cli
    title: "Lazy package exports and vtb fail-loud entrypoint"
  - id: cli-init
    resource: repo:src/py/vertebra/cli/__init__.py::_build_cli
    title: "Root Click CLI builder"
  - id: cli-config
    resource: repo:src/py/vertebra/cli/config.py::configure_rich_click
    title: "Sole runtime rich_click import"
  - id: cli-theme
    resource: repo:src/py/vertebra/cli/theme.py::Console
    title: "Central CLI console wrapper over Rich"
  - id: cli-banner
    resource: repo:src/py/vertebra/cli/banner/renderer.py::render_banner
    title: "Startup and shutdown banner renderer"
  - id: cli-logging
    resource: repo:src/py/vertebra/cli/logging_setup.py::configure_logging
    title: "CLI log formatters and RichHandler configuration"
  - id: cli-tui
    resource: repo:src/py/vertebra/cli/tui.py::run_dev_tui
    title: "Dev mode Rich Live TUI"
  - id: cli-inspect
    resource: repo:src/py/vertebra/cli/inspect_cmd.py::_format_routes_text
    title: "Existing zero-dependency table, tree, and optional YAML schema renderer"
  - id: cli-tables
    resource: repo:src/py/vertebra/cli/doctor.py
    title: "CLI Rich table callers (doctor, convert, ai/bot)"
  - id: cli-registry
    resource: repo:src/py/vertebra/cli/plugin_registry.py::VertebraExtensionGroup
    title: "Click extension group, entry-point loading, and ensure_vertebra_integration"
  - id: cli-litestar
    resource: repo:src/py/vertebra/cli/litestar.py::build_litestar_run_command
    title: "Litestar run Click command builder"
  - id: ext-litestar
    resource: repo:src/py/vertebra/extensions/litestar/plugin.py::VertebraPlugin.on_cli_init
    title: "Litestar CLIPluginProtocol hook"
  - id: cli-orm-flask
    resource: repo:src/py/vertebra/cli/flask.py::FlaskCLIGroup
    title: "Flask, Advanced Alchemy, and SQLSpec Click group bridges"
  - id: cli-init-cmd
    resource: repo:src/py/vertebra/cli/init.py::init
    title: "Project scaffolding command"
  - id: fw-plugins
    resource: repo:src/py/vertebra/framework/plugins.py::CLIPluginProtocol
    title: "Vertebra CLIPluginProtocol typed against click.Group"
  - id: supervisor-worker
    resource: repo:src/py/vertebra/supervisor/_worker.py
    title: "Worker startup imports into vertebra.cli"
  - id: supervisor-main
    resource: repo:src/py/vertebra/supervisor/_supervisor.py::_run_with_tui
    title: "Supervisor imports of cli.banner and cli.tui"
  - id: testing-fixtures
    resource: repo:src/py/vertebra/testing/fixtures.py
    title: "Sole unconditional runtime yaml import in src/py/vertebra"
  - id: telemetry-logger
    resource: repo:src/py/vertebra/telemetry/logger.py::VALID_LOG_FORMATS
    title: "Shared log format constants"
  - id: import-boundaries
    resource: repo:src/py/tests/unit/test_import_boundaries.py
    title: "Package layer rank and neutral server import boundary tests"
  - id: wheel-verify
    resource: repo:tools/scripts/_wheel_verify.py::verify_server_wheel
    title: "Core and server wheel isolation and dependency assertions"
  - id: check-extras
    resource: repo:tools/scripts/check_extras.py::find_extras_mismatches
    title: "Optional import to pyproject extra parity checker"
  - id: check-meta
    resource: repo:tools/scripts/check_package_metadata.py::iter_package_pyprojects
    title: "PyPI metadata validator across published manifests"
  - id: cli-docs-gen
    resource: repo:tools/docs/generate_cli_docs.py::render_cli_reference
    title: "Click introspection Markdown reference generator"
  - id: readme
    resource: repo:README.md
    title: "Root repository install instructions"
  - id: pypi-core
    resource: https://pypi.org/pypi/vertebra-core/json
    title: "PyPI JSON metadata for vertebra-core"
  - id: pypi-vertebrae
    resource: https://pypi.org/pypi/vertebrae/json
    title: "Existing PyPI project vertebrae (edit-distance-1 similarity risk for bare vertebra)"
  - id: utils-loops
    resource: repo:src/py/vertebra/utils/concurrency/_loops.py::create_event_loop
    title: "Event loop auto-detection across winloop, uvloop, zuvloop, rloop, and asyncio"
  - id: utils-sync-tools
    resource: repo:src/py/vertebra/utils/concurrency/_pool.py::SyncPool
    title: "Zero-anyio SyncPool, CapacityLimiter, and asyncio.run helpers"
  - id: msgspec-bridge
    resource: repo:src/rs/vertebra-py/src/msgspec_bridge.rs
    title: "Lazy runtime msgspec lookup in Rust PyO3 bridge"
  - id: tests-conftest
    resource: repo:src/py/tests/conftest.py::pytest_pyfunc_call
    title: "Pytest native asyncio.Runner hook backed by create_event_loop"
  - id: cloud-common
    resource: repo:src/py/vertebra/db/cloud/_common.py
    title: "Sole anyio.lowlevel.RunVar usage"
---

# CLI Dependencies and Package Topology

<!-- truth: start -->
- Replacing `rich`, `rich-click`, and `pyyaml` with plain `click>=8.1` on `vertebra-server` removes 6 POSIX packages (2.59 MB in Linux wheels, 9.30 MiB unpacked). It also drops the Cython `pyyaml` C-extension GIL risk on free-threaded Python 3.14t and 3.15t.[^server-pyproject][^testing-fixtures]
- Runtime `rich` and `rich-click` usage is confined to 1 `rich_click` file (`cli/config.py`), 6 `rich` files (`cli/{theme,logging_setup,tui,doctor,convert,ai/bot}.py`), and 1 Rich markup consumer (`cli/banner/renderer.py`), while `pyyaml` has only 1 unconditional import (`testing/fixtures.py`).[^cli-config][^cli-theme][^testing-fixtures]
- Keeping plain `click>=8.1` (126.2 KB pure-Python wheel, 0 POSIX transitive dependencies) preserves all 50 `vtb` commands, Litestar `CLIPluginProtocol` plugins, `litestar run`, `vtb db`, `vtb sqlspec`, `vtb flask`, `vertebra.cli` entry points, CLI doc generation, and 36 `CliRunner` test files.[^cli-registry][^cli-litestar][^cli-docs-gen]
- Runtime supervisor modules (`supervisor/_worker.py` and `supervisor/_supervisor.py`) currently import `vertebra.cli.{errors,logging_setup,plugin_registry,banner,tui}` at worker boot, pulling `click` and `rich` into every server worker; moving those non-CLI helpers into `vertebra.server` and `vertebra.telemetry` cleans up runtime imports even while keeping `click` for `vtb`.[^supervisor-worker][^supervisor-main]
- Splitting `vertebra-framework` out of `vertebra-server` saves zero third-party dependencies (`framework/` imports only `anyio` and `msgspec`) and requires untangling 19 `server -> framework` files and 12 `framework -> server` files while `vertebra-server` still depends on it.[^import-boundaries]
- Live PyPI checks show `vertebra`, `vertebra-py`, `vertebra-framework`, and `vertebra-server` return HTTP 404 on `/pypi/<name>/json`, but `vertebrae` (v1.1.0) exists on PyPI and may block claiming bare `vertebra` via PyPI similarity checks.[^pypi-core][^pypi-vertebrae]
- `README.md` and `vtb init` currently instruct users to install `vertebra-core` and then run `vtb run` or import `Vertebra`, which fails on the slim core wheel; fixing that install path (with a thin `vertebra` meta-package only if PyPI allows claiming `vertebra`, otherwise making `vertebra-server` the headline web install) resolves the UX gap without splitting `framework/`.[^readme][^cli-init-cmd][^root-init]
- Removing `anyio` from runtime dependencies cuts 3 more packages (`anyio`, `idna`, `typing-extensions`; 1.06 MiB unpacked) and removes `anyio.to_thread.run_sync` hot-path overhead across 100 sites; `vertebra.utils.loops` already auto-detects `winloop`, `uvloop`, `zuvloop`, and `rloop` over stdlib `asyncio`, and `trio` is unused.[^utils-loops][^utils-sync-tools][^tests-conftest]
- Rust (`vertebra-py/src/msgspec_bridge.rs`) already loads `msgspec` lazily, so `msgspec` is required today only because 384 Python files define 759 `msgspec.Struct` classes and wrap `msgspec.json`/`msgpack`. Keeping `msgspec` (1 wheel, 231 KB, 0 transitive deps) avoids a 384-file rewrite, whereas a zero-`msgspec` ASGI-only server path would need ~25 server/runtime files converted to `@dataclass(slots=True)` plus a stdlib `json` fallback.[^msgspec-bridge]
<!-- truth: end -->

## Question and Scope

This brief evaluates three related decisions for reducing Vertebra's Python dependency footprint and clarifying its PyPI distribution layout:

1. Removing `rich` and `rich-click` (plus evaluating `pyyaml`) from runtime dependencies.
2. Keeping plain `click` versus replacing it with stdlib `argparse`, a Rust `clap` binary, or an optional `[cli]` extra, including exact Litestar and plugin ecosystem effects.
3. Assessing whether the 18-package layout (`vertebra-core`, `vertebra-server`, and 16 companion extensions) is sufficient or should add `vertebra-framework` and a meta-installer (`vertebra` or `vertebra-py`).

## 1. Removing `rich`, `rich-click`, and `pyyaml`

`vertebra-core` already requires only `anyio>=4.0` and `msgspec>=0.23.0` (4 total packages on POSIX Python below 3.15, or 3 on Python 3.15+).[^pyproject] Every CLI and YAML dependency lives on `vertebra-server` and the root `[cli]` extra.[^server-pyproject]

| Package | Wheel (Linux x86_64) | Installed Size | Files | Transitive Deps (POSIX) | Runtime Importers in `src/py/vertebra` |
| --- | --- | --- | --- | --- | --- |
| `rich-click` 1.9.9 | 71.9 KB | 312.3 KiB | 33 | `click`, `rich` (`colorama` on win32) | 1 (`cli/config.py`)[^cli-config] |
| `rich` 15.0.0 | 310.7 KB | 1,216.8 KiB | 107 | `markdown-it-py`, `pygments` | 6 (`cli/{theme,logging_setup,tui,doctor,convert,ai/bot}.py`)[^cli-theme] |
| `markdown-it-py` + `mdurl` | 107.0 KB | 276.1 KiB | 90 | none | 0 (transitive via `rich`) |
| `pygments` 2.21.0 | 1,250.1 KB | 4,513.5 KiB | 352 | none | 0 (transitive via `rich`) |
| `pyyaml` 6.0.4 | 849.2 KB | 2,983.4 KiB | 26 | none (Cython/libyaml C-ext) | 1 eager (`testing/fixtures.py`), 2 already optional[^testing-fixtures][^cli-inspect] |
| `click` 8.5.1 | 126.2 KB | 439.5 KiB | 24 | 0 POSIX (`colorama` on win32) | 27 runtime `cli/*.py`, 3 `TYPE_CHECKING` in `framework/`[^cli-init][^fw-plugins] |

Swapping `pyyaml`, `rich`, and `rich-click` for plain `click>=8.1` cuts 6 POSIX packages (2.59 MB wheel downloads, 9.30 MiB unpacked across 608 files). A full `vertebra-server` install drops from 11 external packages to 5 on POSIX below Python 3.15 (4 on 3.15+): `anyio`, `idna`, `typing-extensions` (`<3.15`), `msgspec`, and `click`. Removing `pyyaml` also drops a Cython C-extension that can re-enable the GIL under PEP 779 on free-threaded Python 3.14t and 3.15t.

### Concrete Code Replacements

- **CLI help styling (`cli/config.py`, `cli/__init__.py`)**: Delete `cli/config.py` and drop `configure_rich_click()` from `_build_cli()`.[^cli-config][^cli-init] Plain Click renders standard help text cleanly and lets `pyproject.toml` remove two `rich_click` pytest warning suppressions.[^pyproject]
- **Console output and banner (`cli/theme.py`, `cli/banner/renderer.py`)**: Replace `RichConsole` with a ~110-line zero-dependency ANSI `Console` and lightweight thread spinner. Honor `NO_COLOR`, `FORCE_COLOR`, `TERM=dumb`, `stderr.isatty()`, and Click `CliRunner` stream redirection.[^cli-theme] Replace the 24 Rich bracket tags in `cli/banner/renderer.py` with direct ANSI style calls.[^cli-banner]
- **CLI tables (`cli/doctor.py`, `cli/convert.py`, `cli/ai/bot.py`)**: Extract a shared aligned table helper from the existing zero-dependency table and Unicode tree renderers already in `cli/inspect_cmd.py`, replacing all four `rich.table.Table` call sites.[^cli-inspect][^cli-tables]
- **Logging and tracebacks (`cli/logging_setup.py`, `telemetry/logger.py`, `cli/launch.py`)**: Keep `StructuredFormatter` and `JsonFormatter`, and replace `RichHandler` with an ANSI `DevFormatter`. Use stdlib `traceback.TracebackException` with `capture_locals=tracebacks_show_locals` for verbose tracebacks.[^cli-logging][^telemetry-logger] Decide whether `--log-format rich` and `VERTEBRA_LOG_FORMAT=rich` stay as aliases to the ANSI dev formatter or are removed.
- **Dev TUI (`cli/tui.py`, `supervisor/_supervisor.py`)**: Replace the Rich `Live`/`Layout`/`Panel` split view with ANSI-colored streaming logs, matching Vite, Uvicorn, and Granian while preserving native terminal scrollback. Alternatively, build a ~120-line ANSI scroll-region footer.[^cli-tui][^supervisor-main]
- **Optional PyYAML (`testing/fixtures.py`, `tools/scripts/check_extras.py`)**: `cli/inspect_cmd.py` and `agent/mcp/skills.py` already load `yaml` through `import_optional("yaml")`, and zero `msgspec.yaml` calls exist. Switching `testing/fixtures.py` to lazy `ensure_module("yaml", package="pyyaml", extra="yaml")` makes `pyyaml` fully optional across `src/py/vertebra` (while keeping `pyyaml` in `[dependency-groups].test` and `dev` for workflow YAML tests and `tools/scripts/review_setup/markdown.py`).[^testing-fixtures][^check-extras]
- **Benchmark tools and verification checks**: Migrate `tools/benchmarks/{cli,reports}.py` and their two unit tests to plain Click and aligned text tables so `rich` and `rich-click` can also be dropped from `[dependency-groups].dev` and `doc`. Update `tools/scripts/_wheel_verify.py:238`, `src/py/vertebra/__init__.py:548`, `test_optional_driver_wheels.py`, and `test_import_boundaries.py`.[^wheel-verify][^root-init]

## 2. Keeping Plain `click` vs Removing `click`

The `vtb` CLI currently spans 40 files (14,381 lines), 12 command groups, 50 leaf commands, 261 options, 22 arguments, 39 test files (36 using `CliRunner`), and the Markdown doc generator in `tools/docs/generate_cli_docs.py`.[^cli-init][^cli-docs-gen]

| Option | Added Deps (POSIX) | Cold Import | Code and Test Migration | `litestar run` Support | `vtb` Plugin Parity (Litestar, Alchemy, SQLSpec, Flask) | Verdict |
| --- | --- | --- | --- | --- | --- | --- |
| **Plain `click>=8.1`** | 1 pkg (126 KB, 0 transitive) | ~42 ms | Minimal (delete `cli/config.py`) | Full (identical) | Full across all 4 ecosystems and `vertebra.cli` entry points | **Recommended** |
| **Stdlib `argparse`** | 0 pkgs (0 KB) | ~7.6 ms | Rewrite 40 CLI files, 36 `CliRunner` test suites, doc gen, and custom envvar/eager/completion helpers | Partial (works only if `cli/litestar.py` stays Click, creating 2 CLI stacks) | Breaks `CLIPluginProtocol`, `vtb db`, `vtb sqlspec`, `vtb flask`, and Click entry points | Not recommended |
| **Rust `clap` binary** | 0 Python pkgs (+Rust crate) | ~3 to 5 ms (`--help`) | Dual-language parser; 45 of 50 commands still boot Python | Unchanged (still needs Python Click for Litestar) | Breaks dynamic Python plugin commands unless forwarding back to Python Click | Not recommended |
| **Optional `click` (`[cli]` extra)** | 0 in base, 1 in `[cli]` | ~42 ms when used | Must first move worker helpers out of `cli/` | Works via Litestar's Click | Breaks `vtb run` after `uv add vertebra-server` to save 126 KB | Worse UX than peer servers |

### How Litestar Support Changes If `click` Is Removed

Litestar's CLI works in two directions, and removing `click` affects them differently:

1. **Running `litestar run` on a Litestar app (`Litestar -> Vertebra`)**: Litestar 2.x depends on `click`, `rich`, and `rich-click` directly and passes its `LitestarExtensionGroup` (`click.Group` subclass) to `VertebraPlugin.on_cli_init(cli)`.[^ext-litestar] Because `on_cli_init` loads `vertebra.cli.litestar:build_litestar_run_command` by entry point, `litestar run` could still work without `click` in `vertebra-server`. Doing that leaves `cli/litestar.py` in Click while rewriting `vtb` in another parser, creating two CLI stacks.[^cli-litestar]
2. **Running `vtb` against a Litestar, Flask, Advanced Alchemy, or SQLSpec app (`Vertebra -> Plugins`)**: `VertebraExtensionGroup` passes a `click.Group` to `plugin.on_cli_init(cli_group)`, matching `CLIPluginProtocol` in `framework/plugins.py` [^cli-registry][^fw-plugins]. `cli/alchemy.py`, `cli/sqlspec.py`, and `cli/flask.py` also mount external Click commands directly onto Click groups [^cli-orm-flask]. Replacing `click` breaks those integrations unless a Click bridge stays alongside the new parser.

### Hidden Runtime Cleanup Worth Doing Regardless

Right now, `supervisor/_worker.py:29-31` eagerly imports `EXIT_STARTUP_FAILURE` (`cli.errors` -> `click` and `cli.theme`), `configure_logging_from_env` (`cli.logging_setup` -> `rich`), and `ensure_vertebra_integration` (`cli.plugin_registry` -> `click`). `src/rs/vertebra-http/src/main.rs:115` also imports `vertebra.cli.logging_setup` on embedded startup.[^supervisor-worker] Moving those three runtime helpers into `vertebra.server` and `vertebra.telemetry` saves a ~42 ms `click` import on every worker boot and isolates `click` to CLI commands.

## 3. Package Distribution Topology

Vertebra currently defines 18 distributions: slim `vertebra-core` (`_vertebra` + `db`, `storage`, `cache`, `telemetry`, `embeddings`, `wasm`, and framework-free `sqlalchemy`/`sqlspec`/`alchemy`/`broker` extensions), `vertebra-server` (`vertebra-server` binary + `framework`, `server`, `cli`, `supervisor`, `agent`, `build`, `testing`, `_js/bundle`, and web framework extensions), and 16 companion or standalone native extensions.[^pyproject][^server-pyproject][^wheel-verify]

### Live Packaging Defect to Fix First

`README.md:21-28` instructs new users to run `uv add vertebra-core` and then `vtb run myapp:app`. `vtb init` (`cli/init.py:36,42`) scaffolds `dependencies = ["vertebra-core"]` with `from vertebra import Vertebra, get`.[^readme][^cli-init-cmd] On the slim `vertebra-core` wheel, `vtb run` exits with a missing `vertebra-server` error and `from vertebra import Vertebra` raises a raw `ModuleNotFoundError` without an install hint.[^root-init] Meanwhile `pyproject.toml:144-152` exposes both `[server]` and `[cli]` extras that install the same `vertebra-server` dependency set.

### Why `vertebra-framework` Is Not Needed Right Now

| Criterion | Finding |
| --- | --- |
| Third-party dependency savings | **Zero.** `vertebra/framework/` (146 files, 2.9 MiB unpacked) imports only `anyio` and `msgspec` (already in `vertebra-core`). Same for `agent/` (190 files, 3.7 MiB), `server/` (51 files, 850 KiB), and `build/` (36 files, 494 KiB). |
| Coupling cost | **High.** `server/` imports `framework/` in 19 files (`dispatch/*`, `mounts/*`, `lanes.py`, `platform.py`, `responses/*`), web extensions (`litestar`, `fastapi`, `starlette`, `flask`, `django`, `web`) import `framework.{openapi,security,queues,realtime,frontend,storage,email,di}` in 36 files, and `framework/` imports neutral `server/` modules in 12 files (rank 5 in `test_import_boundaries.py`).[^import-boundaries] |
| Server-user impact | **Zero packages saved.** Because `vertebra-server` and host framework extensions depend on `framework/`, splitting `vertebra-framework` out means `vertebra-server` must still depend on `vertebra-framework==X`. |
| Only beneficiary | A narrow persona running `Vertebra(...)` under Uvicorn or Granian without the Rust `vertebra-server` binary (still requiring ABI-bound `vertebra-core`). |
| Release overhead | Adds a 19th PyPI project, Trusted Publisher config, `bumpversion` sync, `check_package_metadata.py` changes (currently globs only `src/rs/vertebra-*/pyproject.toml`), and wheel verification.[^check-meta] |

`vertebra-http` uses Maturin `bindings = "bin"` with `pyo3` `auto-initialize`, so `vertebra-server` builds 24 to 30 per-ABI binary wheels (`cp312` to `cp315t` across 4 to 5 targets).[^server-pyproject][^http-cargo]

Each wheel repeats ~8.5 MiB (~1.8 MiB compressed) of pure Python across `framework/`, `agent/`, `cli/`, `build/`, and web extensions. Avoiding that duplication is the main long-term case for splitting `vertebra-framework` or `vertebra-agent` later, not dependency savings.

### Meta-Installer: `vertebra` vs `vertebra-py` vs Direct `vertebra-server`

Live queries against PyPI's JSON and PEP 503 simple endpoints returned:

| Candidate Name | `/pypi/<name>/json` | `/simple/<name>/` | Notes |
| --- | --- | --- | --- |
| `vertebra-core` | HTTP 200 (v0.11.0) | HTTP 200 | Published slim core runtime and DB base[^pypi-core] |
| `vertebra-server` | HTTP 404 | HTTP 404 | Configured in repo, pending first release bootstrap |
| `vertebra` | HTTP 404 | HTTP 404 | **Collision risk:** `vertebrae` (v1.1.0) exists on PyPI (edit distance 1); PyPI similarity rules may block claiming bare `vertebra`[^pypi-vertebrae] |
| `vertebra-py` | HTTP 404 | HTTP 404 | No collision, but collides conceptually with Rust crate `src/rs/vertebra-py` and creates a 3-way naming split (`core`, `server`, `py`) |
| `vertebra-framework` | HTTP 404 | HTTP 404 | No collision; low value while `server` depends on `framework` |

**Recommendation for package topology**:

1. **If you can claim bare `vertebra` on PyPI** (verify with a real TestPyPI or PyPI upload attempt / support override past `vertebrae`): ship a thin `py3-none-any` `vertebra` meta-package pinning `vertebra-core==X` and `vertebra-server==X` and forwarding all driver and storage extras. That gives a clear two-package story: `uv add vertebra` for web, server, framework, and CLI users (5 external deps total), and `uv add "vertebra-core[postgres]"` for data-only users (2 direct deps).
2. **If PyPI rejects bare `vertebra` due to `vertebrae`**: skip `vertebra-py` and keep the 18-package layout. Make `uv add vertebra-server` the headline install in `README.md` and `vtb init`, mirror driver/storage extras onto `vertebra-server` (`vertebra-server[postgres]`) so users need only one requirement string, collapse the redundant `vertebra-core[cli]` extra (or alias it to `[server]`), and add an install hint to `vertebra/__init__.py::__getattr__`.

## 4. Removing `anyio` and Making `msgspec` Optional

### Why `anyio` Is Removable (and Faster Without It)

Vertebra does not support Trio. `src/py/tests/conftest.py` locks `anyio_backend` to `["asyncio"]`, and `vertebra.server` already imports zero `anyio` [^tests-conftest]. Meanwhile `src/py/vertebra/utils/loops.py` already auto-detects `winloop` (Windows), `uvloop` (POSIX), `zuvloop`, and `rloop` over stdlib `asyncio`, with free-threaded GIL quarantine and eager task factories [^utils-loops]. In fact, `_should_start_eagerly` exists specifically to work around `anyio.TaskGroup` breaking under eager task start [^utils-loops].

Removing `anyio` drops 3 packages (`anyio`, `idna`, `typing-extensions` below Python 3.15; 245 KB wheels, 1.06 MiB unpacked) and cuts thread-offload overhead on hot paths. Across 134 runtime files, every `anyio` primitive maps cleanly to Python 3.12+ stdlib `asyncio` and existing helpers in `vertebra.utils.sync_tools` [^utils-sync-tools]:

| `anyio` Primitive | Runtime Count | Replacement on Python 3.12+ |
| --- | --- | --- |
| `to_thread.run_sync` | 100 calls (`extensions/{fastapi,starlette,litestar}`, `framework/auth`, `sqlspec`, `cli`) | `asyncio.to_thread` or `SyncPool.default().submit_async` in `utils/sync_tools.py` (removes `sniffio`, `CancelScope`, and `WorkerThread` overhead)[^utils-sync-tools] |
| `CancelScope(shield=True)` | 167 calls (28 `db/` files, 10 `sqlspec` files, `litestar`) | ~30-line cancellation-deferral cleanup helper over `asyncio` in `utils/sync_tools.py` |
| `Lock`, `Event`, `sleep`, `run`, `current_time` | 58 / 31 / 17 / 14 / 7 calls | Stdlib `asyncio.Lock`, `Event`, `sleep`, `asyncio.run(..., loop_factory=create_event_loop)`, `loop.time()` |
| `create_task_group`, `fail_after`, `move_on_after` | 23 / 21 / 6 calls (mostly `agent/`; 0 `tg.start()` calls) | Stdlib `asyncio.TaskGroup`, `asyncio.timeout`, and a ~25-line `move_on_after` + cancellable group wrapper (26 `.cancel_scope` refs) |
| `create_memory_object_stream` | 6 calls across 4 `agent/` files | ~80-line typed `asyncio.Queue` channel with explicit EOF and close errors |
| `CapacityLimiter`, `RunVar`, `Path` | 14 / 1 / 1 | Existing `sync_tools.CapacityLimiter` and `AsyncLoopShardedResource` (`db/cloud/_common.py`), stdlib `os.PathLike`[^utils-sync-tools][^cloud-common] |

In tests, 361 files carry 3,081 `@pytest.mark.anyio` markers and only 6 async fixtures. A ~35-line `pytest_pyfunc_call` hook in `src/py/tests/conftest.py` using `asyncio.Runner(loop_factory=create_event_loop)` can run both plain `async def` tests and existing `@pytest.mark.anyio` tests on auto-detected `uvloop`/`winloop`/`zuvloop`/`rloop` without `anyio` or `pytest-asyncio`.

### Why `msgspec` Is Currently Required for the ASGI Server

The Rust layer (`vertebra-py/src/msgspec_bridge.rs` and 17 other `.rs` files) already imports `msgspec` lazily and handles its absence gracefully [^msgspec-bridge]. The compiled `vertebra-server` binary does not require `msgspec`.

`msgspec` is required today purely because 384 Python files define 759 `msgspec.Struct` classes (`server/` alone has 26 files, `db/` has 34, `framework/` has 88, `agent/` has 116) and call `msgspec.json` and `msgspec.msgpack`. Even serving a plain FastAPI or Django app currently imports `Vertebra` in `supervisor/_worker.py:32,76` just to wrap a single `/` mount tuple, plus ~18 internal structs in `server/` and `utils/loops.py` and JSON serialization for `VERTEBRA_OFFLOAD_CONFIG` and structured logs.

| Path for `msgspec` | Result for ASGI/WSGI/RSGI Server Users | Implementation Cost |
| --- | --- | --- |
| **Keep `msgspec` in `vertebra-core`** | 1 extra wheel (231 KB, 0 transitive deps, free-threaded safe); combined with dropping `anyio` + `rich` + `rich-click` + `pyyaml`, `vertebra-server` needs only **`msgspec` + `click`** (2 external packages total) | Zero rewrite across 384 files; keeps fast JSON/msgpack across DB, cache, logs, and framework |
| **Make `msgspec` optional for ASGI/WSGI/RSGI server path** | Pure server + `vertebra-core` drops to **1 external dep (`click`)** (or 0 on core), matching `granian` | Convert ~25 structs in `server/`, `supervisor/`, `utils/loops.py`, `telemetry/logger.py`, `cli/{launch,run}.py` to `@dataclass(frozen=True, slots=True)`, stop wrapping plain mounts in `Vertebra()` in `_worker.py:76`, and add a stdlib `json` fallback in `utils/serializers/_json.py`; native `framework/`, `agent/`, and `msgpack` stores stay `msgspec`-dependent |

## Decisions Needed Before Spec Authoring

1. **Dev TUI (`cli/tui.py`)**: Retire the Rich `Live` split-panel TUI in favor of ANSI-colored streaming logs (recommended, preserves scrollback) or build a small ANSI cursor-redraw footer.
2. **Log format compatibility (`--log-format rich` / `VERTEBRA_RICH_TRACEBACKS`)**: Keep `"rich"` as a compatibility alias to the ANSI dev formatter (recommended for non-breaking migration) or remove it cleanly in `0.12.0`.
3. **PyYAML extra policy**: Add an explicit `yaml` extra in `pyproject.toml` (recommended for `testing/fixtures.py`, `vtb schema --format yaml`, and `agent/mcp/skills.py`) or mark `pyyaml` as app-provided in `check_extras.py`.
4. **Remove `anyio`**: Drop `anyio` across runtime and tests using stdlib `asyncio` plus `create_event_loop` auto-detection (recommended; cuts 3 deps and hot-path `to_thread` overhead).
5. **`msgspec` policy**: Keep `msgspec` as `vertebra-core`'s sole core dependency (231 KB, 0 transitive deps; 2 total deps on `vertebra-server` with `click`). Alternatively, decouple the ~25-file ASGI/WSGI/RSGI server boot path to stdlib `@dataclass` and `json` so server-only users need only `click`.
6. **PyPI `vertebra` meta-package test**: Attempt claiming bare `vertebra` on PyPI before deciding between the thin `vertebra` meta-installer and making `vertebra-server` the primary web install.

## Skipped Subtrees and Open Risks

- Prose docs outside `README.md`, `docs/getting-started/{installation,configuration}.md`, `docs/reference/cli.md`, `docs/usage/testing/fixtures.md`, and `docs/changelog/index.md` were not audited line-by-line and should be swept for `rich` or `vertebra-core` install references during implementation.
- PyPI name-prohibition rules (such as similarity rejection against `vertebrae`) cannot be confirmed by read-only `GET` requests and require an actual upload attempt on PyPI.
- `docs/changelog/index.md:695` still states `pyyaml` is a core dependency, `.agents/bundles/knowledge/domains/framework/cli.md:91` still cites `vtb = "vertebra.cli:cli"` and `rich-click`, and ADR-003 pre-dates the `vertebra-core` / `vertebra-server` wheel split; sync all three during implementation.
