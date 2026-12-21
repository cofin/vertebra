---
type: Concept
title: "Standalone & Onefile Packaging, Wheel Matrix, and PGO Tooling"
description: "Relocatable StandaloneBuilder, self-extracting VTB1FILE OnefileBuilder, BuildTarget resolution, cibuildwheel 3.12-3.15t release matrix, and Rust/CPython PGO pipelines."
status: stable
tags:
  - domains
  - frontend
  - packaging
  - pgo
  - build
generated:
  by: flow/0.26.0
  at: "2026-11-04T04:33:00Z"
verified:
  - by: agent:flow-learn
    at: "2026-12-19T23:45:00Z"
    commit: "1a00d9f8"
  - by: agent:flow-learn
    at: "2026-12-19T17:35:00Z"
    commit: "309c17a5"
  - by: agent:bb-executor
    at: "2026-12-18T17:50:00Z"
    commit: "86a84d91b"
  - by: agent:flow-executor
    at: "2026-12-09T23:50:00Z"
    commit: ecf49a73
  - by: agent:codex
    at: '2026-11-29T02:53:38.051053+00:00'
    commit: 4a66a64f
  - by: agent:flow-executor
    at: "2026-11-17T08:02:00Z"
    commit: 5a833832
  - by: agent:flow-learn
    at: "2026-11-14T17:15:00Z"
    commit: 1b191388
  - by: agent:flow-setup
    at: "2026-11-07T03:55:00Z"
    commit: 067fa901
sources:
  - id: src-bundler-wheel-manifest
    resource: repo:src/rs/vertebra-bundler/pyproject.toml
    title: "Bundler wheel source ownership"
  - id: src-storage-wheel-manifest
    resource: repo:src/rs/vertebra-storage/pyproject.toml
    title: "Storage wheel source ownership"
  - id: src-spanner-wheel-manifest
    resource: repo:src/rs/vertebra-spanner/pyproject.toml
    title: "Spanner wheel source ownership"
  - id: src-bigquery-wheel-manifest
    resource: repo:src/rs/vertebra-bigquery/pyproject.toml
    title: "BigQuery wheel source ownership"
  - id: src-postgres-wheel-manifest
    resource: repo:src/rs/vertebra-postgres/pyproject.toml
    title: "PostgreSQL wheel source ownership"
  - id: src-sqlite-wheel-manifest
    resource: repo:src/rs/vertebra-sqlite/pyproject.toml
    title: "SQLite wheel source ownership"
  - id: src-redis-wheel-manifest
    resource: repo:src/rs/vertebra-redis/pyproject.toml
    title: "Redis wheel source ownership"
  - id: src-valkey-wheel-manifest
    resource: repo:src/rs/vertebra-valkey/pyproject.toml
    title: "Valkey wheel source ownership"
  - id: src-pyproject-toml
    resource: repo:pyproject.toml
    title: "Root package manifest, optional extras, and maturin exclusions"
  - id: src-server-wheel-manifest
    resource: repo:src/rs/vertebra-http/pyproject.toml
    title: "Server wheel manifest, binary bindings, and Python package ownership"
  - id: src-vertebra-init-py
    resource: repo:src/py/vertebra/__init__.py
    title: "Root package lazy facade and main_cli vtb entrypoint"
  - id: src-check-extras-py
    resource: repo:tools/scripts/check_extras.py
    title: "Bidirectional pyproject.toml optional extras verifier"
  - id: src-wheel-verify-py
    resource: repo:tools/scripts/_wheel_verify.py
    title: "Shared wheel and sdist ownership verifier"
  - id: src-verify-wheels-py
    resource: repo:tools/scripts/verify_wheels.py
    title: "Table-driven companion and standalone wheel isolation verifier"
  - id: src-build-packaging-init-py
    resource: repo:src/py/vertebra/build/packaging/__init__.py
    title: "Python implementation module (src/py/vertebra/build/packaging/__init__.py)"
  - id: src-build-packaging-standalone-py
    resource: repo:src/py/vertebra/build/packaging/standalone.py
    title: "Python implementation module (src/py/vertebra/build/packaging/standalone.py)"
  - id: src-build-packaging-onefile-py
    resource: repo:src/py/vertebra/build/packaging/onefile.py
    title: "Python implementation module (src/py/vertebra/build/packaging/onefile.py)"
  - id: src-build-packaging-targets-py
    resource: repo:src/py/vertebra/build/packaging/targets.py
    title: "Python implementation module (src/py/vertebra/build/packaging/targets.py)"
  - id: src-cli-build-py
    resource: repo:src/py/vertebra/cli/build.py
    title: "Python implementation module (src/py/vertebra/cli/build.py)"
  - id: src-tools-pgo-init-py
    resource: repo:tools/pgo/__init__.py
    title: "Repository tooling module (tools/pgo/__init__.py)"
  - id: src-tools-pgo-rust-pgo-py
    resource: repo:tools/pgo/rust_pgo.py
    title: "Repository tooling module (tools/pgo/rust_pgo.py)"
  - id: src-tools-pgo-python-pgo-py
    resource: repo:tools/pgo/python_pgo.py
    title: "Repository tooling module (tools/pgo/python_pgo.py)"
  - id: src-makefile
    resource: repo:Makefile
    title: "Canonical polyglot build, test, lint, docs, and benchmark targets"
  - id: src-cargo-toml
    resource: repo:src/rs/Cargo.toml
    title: "Rust crate manifest (src/rs/Cargo.toml)"
  - id: src-release-yaml
    resource: repo:.github/workflows/release.yaml
    title: "GitHub Actions workflow (release.yaml)"
  - id: src-check-package-metadata
    resource: repo:tools/scripts/check_package_metadata.py::find_metadata_problems
    title: "Manifest field and maturin>=1.12,<2 checks across all 18 pyprojects"
  - id: src-build-ci-wheels
    resource: repo:tools/scripts/build_ci_wheels.py::stage_wheel_binaries
    title: "Recursive nested native extension staging for CI wheels"
  - id: src-import-map
    resource: repo:src/py/vertebra/build/import_map.py::ImportMapGenerator.sync_wheel_client
    title: "Wheel client package.json sync emitting sideEffects: false for Bun worker tree-shaking"
---

# Standalone & Onefile Packaging, Wheel Matrix, and PGO Tooling

<!-- truth: start -->
- `vertebra.build.packaging` exports user-facing production packaging (`BuildTarget`, `StandaloneBuilder`, `OnefileBuilder`) and stages project sources and lockfiles agnostically across pip, uv, pdm, poetry, and conda projects.
- `StandaloneBuilder` writes `CHECKED_HASH` `.pyc` files with app-relative paths into `__pycache__/<name>.<tag>.pyc` for the building interpreter's tag; `OnefileBuilder` streams a single-pass tar into `zlib` or `zstd` (`--compression zstd` requires `zstandard`), normalizes tar metadata (`SOURCE_DATE_EPOCH` or `0`), writes output atomically, seeks directly to the 48-byte `VTB1FILE` trailer with streaming SHA-256 verification, and extracts with `filter="data"`.
- `vertebra-core` depends solely on `msgspec>=0.23.0` (zero `anyio`, `pyyaml`, `rich`, or `rich-click`), declares only `server` and the 16 companion packages as optional extras, and ships the lean runtime (`_vertebra`, `db`, `storage`, `cache`, `telemetry`, `embeddings`, `wasm`, `utils`, `typing`), framework-free data extensions (`extensions/__init__.py`, `storage_common.py`, `sqlalchemy`, `sqlspec`, `alchemy`, `broker`), `[project.entry-points."sqlalchemy.dialects"]`, and the `vtb = "vertebra:main_cli"` console script. `vertebra-server` (`src/rs/vertebra-http/pyproject.toml`, `bindings = "bin"`) pins `vertebra-core==0.12.0`, requires only `click>=8.1`, mirrors all 16 companion extras, and owns the `vertebra-server` binary plus `framework`, `server`, `cli`, `supervisor`, `agent`, `build`, `testing`, host/protocol extensions (`apex`, `django`, `fastapi`, `flask`, `grpc`, `litestar`, `starlette`, `web`), seven framework-coupled extension files (`alchemy/{native,providers,exceptions}.py`, `sqlspec/{native,store}.py`, `sqlalchemy/store.py`, `broker/plugin.py`), `__main__.py`, `server/_js/bundle/`, and `vertebra.{agent.host_adapters,cli.litestar,cli.plugins,server.lifespan_hooks}` entry points.
- `release.yaml` is the sole workflow triggered by `release: [published]`. It builds `vertebra-core` and `vertebra-server` first in a 4-platform `build_core_canary` stage (`arm64` macOS by default, with an optional `include_macos_x86_64` `workflow_dispatch` input; Linux `vertebra-server` wheels install `uv`-managed shared CPython builds `3.12`–`3.15t` and point `maturin` at distinct `/tmp/cibw-shared-py/<abi>` symlinks), then builds all 16 companion packages (18 total distributions) in 5 grouped jobs sharing `CARGO_TARGET_DIR` across `cp312`–`cp315t` (PyO3 `immutable_type` requires Python `>= 3.14` under `abi3`, so extensions ship native per-version ABI wheels). `validate_release_manifest` blocks git source pins, and `approve_release` (`environment: release`) approves both GitHub Release bundle upload and PyPI publishing once on `github.event_name == 'release'`; `check_extras.py` enforces optional-import parity in `make lint`.
- Contributor PGO tooling lives only in `tools/pgo/` (`rust_pgo.py`, `python_pgo.py`, `make build-pgo`) and discovers extension crates from `src/rs/vertebra-*/pyproject.toml`.
<!-- truth: end -->

[`vertebra.build.packaging`](../../../../../src/py/vertebra/build/packaging/__init__.py)[^src-build-packaging-init-py] implements relocatable standalone staging and self-extracting executables (`vtb build --standalone|--onefile`). Multi-version wheel distribution (`cp312`–`cp315t`) runs in `.github/workflows/release.yaml`, while contributor Rust/CPython PGO tooling lives under [`tools/pgo/`](../../../../../tools/pgo/rust_pgo.py)[^src-tools-pgo-rust-pgo-py].

## 1. Build Targets, Standalone & Onefile Builders (`build/packaging/`)

| Symbol | Source | Responsibility |
|---|---|---|
| [`BuildTarget`](../../../../../src/py/vertebra/build/packaging/targets.py)[^src-build-packaging-targets-py] | `targets.py` | Frozen `msgspec.Struct` validating `SUPPORTED_PYTHON_VERSIONS` (`3.12`, `3.13`, `3.14`, `3.14t`, `3.15`, `3.15t`), resolving host/cross target triples (Linux glibc/musl, macOS, Windows), and formatting `python-build-standalone` URLs. |
| [`StandaloneBuilder`](../../../../../src/py/vertebra/build/packaging/standalone.py)[^src-build-packaging-standalone-py] | `standalone.py` | Copies project sources and lockfiles (excluding VCS, `.venv*`, caches, `node_modules`, `dist`, `target`), precompiles `CHECKED_HASH` `.pyc` files into `__pycache__`, stages optional `server_binary` into `bin/` with `VERTEBRA_SERVER_BINARY` bootstrap in `__main__.py`, and writes `manifest.json` / `build-manifest.json`. |
| [`OnefileBuilder`](../../../../../src/py/vertebra/build/packaging/onefile.py)[^src-build-packaging-onefile-py] | `onefile.py` | Streams a single-pass tar of a standalone dir with normalized ownership/mtimes (`SOURCE_DATE_EPOCH` or `0`) through `zlib` (level 9) or optional `zstandard` (level 19, up to 8 worker threads, content size in the frame header) with incremental SHA-256, prepends a `/bin/sh` extractor stub, appends a 48-byte `TRAILER_STRUCT` (`VTB1FILE` magic, length, SHA-256), and writes atomically via temp-file rename. |

- **Safe Verification & Extraction**: `OnefileBuilder.inspect_trailer` seeks directly to the final 48-byte `TRAILER_STRUCT` and verifies payload integrity via streaming SHA-256 without buffering the full binary in memory; `extract_to` blocks path traversal and extracts with `filter="data"`.
- **Release Workflow Guards**: [`release.yaml`](../../../../../.github/workflows/release.yaml)[^src-release-yaml] is the only workflow triggered by `release: [published]` and the only job owner of `environment: release`. It runs `validate_release_manifest` first to block `[tool.uv.sources]` git/rev/branch/tag pins before `build_core_canary` (`vertebra-core` and `vertebra-server` on Linux `x86_64`, Linux `aarch64`, macOS `arm64`, Windows `AMD64`, with optional `include_macos_x86_64`), 5 batched companion groups in `build_wheels` (`duckdb`, `sql-core`, `sql-enterprise`, `cloud-nosql`, `cache-runtime`) sharing a host-mounted `CARGO_TARGET_DIR` and `CIBW_ENVIRONMENT_PASS_LINUX` across `cp312-*`..`cp315t-*` (`pypa/cibuildwheel@v4.4.0`), and `build_sdist` (`uv build --sdist` across all 18 packages). Because `manylinux_2_28` `/opt/python` builds are static and `vertebra-http` enables `pyo3` `auto-initialize`, `Build server wheels` installs `uv` plus shared `3.12`–`3.15t` runtimes in `CIBW_BEFORE_ALL_LINUX`, runs `tools/scripts/build_server_binary.py link-build-python /tmp/cibw-shared-py` in `CIBW_BEFORE_BUILD_LINUX`, and maps each `cp3XX-manylinux*` and `cp3XXt-manylinux*` selector in `src/rs/vertebra-http/pyproject.toml` via `config-settings` (`maturin.build-args = "--interpreter=/tmp/cibw-shared-py/<abi>"`) so Cargo tracks a distinct `PYO3_PYTHON` path per ABI. PyO3 `#[pyclass(..., immutable_type)]` requires Python `>= 3.14` under `abi3`, so `abi3-py312` is not used and all extension wheels keep full native per-version ABI builds. `approve_release` waits once on `environment: release` after `verify_dists`, then `upload_release` and `upload_pypi` (`ubuntu-slim`, 18 packages) run together only on `github.event_name == 'release'`. For a new PyPI distribution (`vertebra-server`), bootstrap the project with a temporary API token (`0.0.1a0` placeholder via `uv publish`), attach the shared `cofin/vertebra` `release.yaml` (`pypi`) Trusted Publisher, yank `0.0.1a0`, and revoke the temporary token before cutting the normal release. Release Rust binaries use `[profile.release]` in [`src/rs/Cargo.toml`](../../../../../src/rs/Cargo.toml)[^src-cargo-toml].

## 2. Contributor PGO Tooling (`tools/pgo/`)

- **Two-Phase Rust PGO ([`rust_pgo.py`](../../../../../tools/pgo/rust_pgo.py)[^src-tools-pgo-rust-pgo-py], `make build-pgo`)**: Discovers `vertebra-py` and every `src/rs/vertebra-*` crate with its own `pyproject.toml`, compiles instrumented binaries and extensions, runs the default or custom workload, merges and validates `.profraw` counters into `.profdata`, and recompiles with `-Cprofile-use` (falling back to a standard release build if `.profdata` is missing or corrupt; supports `PROFDATA=<path> make build-pgo`).
- **CPython Runtime Inspection ([`python_pgo.py`](../../../../../tools/pgo/python_pgo.py)[^src-tools-pgo-python-pgo-py])**: `detect_python_build` and `check_pgo_availability` report PGO, LTO, BOLT, tail-call interpreter, JIT (`sys._jit`), free-threaded (`Py_GIL_DISABLED`), and frame-pointer build flags into `PythonBuildInfo`.

## 3. Core/Server Split, Companion Wheel Isolation & Extras Parity

- **Core vs. Server Split**: Root [`pyproject.toml`](../../../../../pyproject.toml)[^src-pyproject-toml] builds `vertebra-core` with `maturin>=1.12,<2`, PEP 639 `license = "MIT"`, `authors`, `Free Threading :: 3 - Stable`, and only `msgspec>=0.23.0` as its runtime dependency (no `anyio`, `pyyaml`, `rich`, or `rich-click`), declaring only `server` plus the 16 companion `vertebra-*==0.12.0` packages under `[project.optional-dependencies]`. It ships `vertebra/extensions/__init__.py`, `storage_common.py`, and framework-free `extensions/{sqlalchemy,sqlspec,alchemy,broker}` modules alongside `[project.entry-points."sqlalchemy.dialects"]` (`postgresql`, `oracle`, `mysql`, `sqlite`, `mssql`, `duckdb`, `bigquery`, `spanner`, `spangres`, `db2`, `sybase`, `databricks` `.vertebra`/`.vtb` sync and async dialects — 12 engines, 48 entry points). It excludes `__main__.py`, `framework/`, `server/`, `cli/`, `supervisor/`, `agent/`, `build/`, `testing/`, `bin/`, recursive `**/_native.pyi` (wheel) and separate `**/*.so`, `**/*.pyd`, and `**/*.dylib` companion binary excludes, the eight host/protocol extension subpackages (`apex`, `django`, `fastapi`, `flask`, `grpc`, `litestar`, `starlette`, `web`), and the seven framework-coupled extension files (`alchemy/native.py`, `alchemy/providers.py`, `alchemy/exceptions.py`, `sqlspec/native.py`, `sqlspec/store.py`, `sqlalchemy/store.py`, `broker/plugin.py`). Because `maturin` `bindings = "bin"` rejects `[project.scripts]`, root `pyproject.toml` declares `vtb = "vertebra:main_cli"` and [`main_cli`](../../../../../src/py/vertebra/__init__.py)[^src-vertebra-init-py] delegates to `vertebra.cli.cli` or exits `1` with an install hint when `vertebra-server` or `click` is absent.
- **Server Wheel Ownership & Entry-Point Groups**: [`src/rs/vertebra-http/pyproject.toml`](../../../../../src/rs/vertebra-http/pyproject.toml)[^src-server-wheel-manifest] builds `vertebra-server` (`bindings = "bin"`, `module-name = "vertebra"`, excluding `_vertebra.pyi`, recursive `**/_native.pyi`, and separate `**/*.so`, `**/*.pyd`, and `**/*.dylib` entries so companion binaries like `vertebra/build/_native.*` never leak), retagged to the target CPython ABI (`cp3XX-cp3XX-<platform>.whl` via `retag_server_wheel` in `tools/scripts/build_server_binary.py` and `repair-server-wheel` in `release.yaml`), ships the `vertebra-server` binary in `.data/scripts/` plus `__main__.py`, `framework/`, `server/`, `server/_js/bundle/`, `cli/`, `supervisor/`, `agent/`, `build/`, `testing/`, the eight host/protocol extension subpackages (`apex`, `django`, `fastapi`, `flask`, `grpc`, `litestar`, `starlette`, `web`), and the seven framework-coupled extension files (`alchemy/{native,providers,exceptions}.py`, `sqlspec/{native,store}.py`, `sqlalchemy/store.py`, `broker/plugin.py`) with zero path overlap against `vertebra-core`. It declares the server-only entry-point groups (`vertebra.agent.host_adapters`, `vertebra.cli.litestar`, `vertebra.cli.plugins`, `vertebra.server.lifespan_hooks`) without `sqlalchemy.dialects`, pins `vertebra-core==0.12.0`, requires only `click>=8.1`, and mirrors all 16 companion extras (`bigquery`, `bundler`, `databricks`, `db2`, `duckdb`, `mongodb`, `mssql`, `mysql`, `oracle`, `postgres`, `redis`, `spanner`, `sqlite`, `storage`, `sybase`, `valkey`). `make dev` and `make build` install `vertebra-core`, `vertebra-server` (`-m src/rs/vertebra-http/Cargo.toml`), and all 16 companion extensions via `maturin develop` [^src-makefile].
- **Companion Wheel Ownership, Relocated `_native` Layout & Core+Driver Venv Checks**: All 16 companion distributions (`bigquery`, `bundler`, `databricks`, `db2`, `duckdb`, `mongodb`, `mssql`, `mysql`, `oracle`, `postgres`, `redis`, `spanner`, `sqlite`, `storage`, `sybase`, `valkey`) export `#[pymodule(name = "_native", gil_used = false)]` into their owning subpackage (`vertebra.build._native`, `vertebra.storage._native`, or `vertebra.db.adapters.<engine>._native`) while keeping unique Cargo `[lib] name = "_<pkg>"` to avoid `CARGO_TARGET_DIR` collisions. Each manifest declares `maturin>=1.12,<2`, PEP 639 `license = "MIT"`, `authors`, `Free Threading :: 3 - Stable`, `python-packages = []`, and separate `**/*.so`, `**/*.pyd`, and `**/*.dylib` `exclude` entries (plus a globset brace `exclude` for sibling adapter directories on the 14 database companions, without excluding `**/*.pyi`, since maturin `exclude` overrides `include`), shipping only its single `_native.<ext>` binary and `_native.pyi` stub in wheels and a single `_native.pyi` under `py/` in sdists. [`build_ci_wheels.py::stage_wheel_binaries`](../../../../../tools/scripts/build_ci_wheels.py)[^src-build-ci-wheels] stages nested native binaries recursively (`relative.endswith(NATIVE_SUFFIXES)`), and `release.yaml` passes nested Windows `delvewheel --namespace-pkg` flags for companion subpackages. In [`verify_wheels.py`](../../../../../tools/scripts/verify_wheels.py)[^src-verify-wheels-py], the 8 `COMPANION_SPECS` packages (`storage`, `bigquery`, `databricks`, `db2`, `spanner`, `bundler`, `oracle`, `postgres`) run wheel, sdist, and `verify_isolated_venv_contract` checks in an isolated venv outside the checkout (pre-install `MissingDependencyError` and post-install smoke probes). `bundler` sets `python_owner="server"`, so `verify_wheels.py` always installs `vertebra-server` alongside `vertebra-core` rather than testing a standalone PEP 420 `vertebra.build._native` import without `vertebra-server`. The other 7 `COMPANION_SPECS` packages install against slim `vertebra-core` alone (for `postgres`, the post-install probe also verifies `vertebra.extensions.broker.BrokerConfig`, absence of `vertebra.framework` and `vertebra.extensions.broker.plugin`, and, when `sqlalchemy`/`sqlspec` are present, `sqlalchemy.dialects.registry.load("postgresql.vertebra")` and `PostgresSyncConfig`/`PostgresAsyncConfig` imports). The remaining 8 packages (`sqlite`, `duckdb`, `mysql`, `mssql`, `redis`, `valkey`, `mongodb`, `sybase`) live in `STANDALONE_SPECS` and run wheel archive-layout checks only.
- **Extras Parity, Metadata Guard, Wheel Client Tree-Shaking & Verification Targets**: [`tools/scripts/check_extras.py`](../../../../../tools/scripts/check_extras.py)[^src-check-extras-py] enforces bidirectional parity between companion optional imports in `src/py/vertebra/**/*.py` and `[project.optional-dependencies]`, while [`check_package_metadata.py::find_metadata_problems`](../../../../../tools/scripts/check_package_metadata.py)[^src-check-package-metadata] checks all 18 manifests for the exact `maturin>=1.12,<2` requirement, a description, a nonblank license string, authors, classifiers without `License ::`, a nonempty README file, five required URL keys and HTTPS prefixes on every URL. MIT and the stable free-threading classifier are manifest choices. SPDX parsing, author equality and specific classifier values fall outside this check. [`ImportMapGenerator.sync_wheel_client`](../../../../../src/py/vertebra/build/import_map.py)[^src-import-map] writes `"sideEffects": False` into generated `@vertebra/client/package.json` so Bun static-export worker bundles tree-shake unused `/__vertebra/hmr` chunks. [`_wheel_verify.py`](../../../../../tools/scripts/_wheel_verify.py)[^src-wheel-verify-py] and [`verify_wheels.py`](../../../../../tools/scripts/verify_wheels.py)[^src-verify-wheels-py] provide `verify_slim_core_wheel`, `verify_server_wheel`, `make core-wheel-check`, `make server-wheel-check`, and `make <name>-wheel-check` [^src-release-yaml][^src-bundler-wheel-manifest][^src-bigquery-wheel-manifest][^src-postgres-wheel-manifest][^src-sqlite-wheel-manifest][^src-redis-wheel-manifest][^src-valkey-wheel-manifest][^src-spanner-wheel-manifest][^src-storage-wheel-manifest].

Provenance sources: [^src-cli-build-py], [^src-tools-pgo-init-py], [^src-makefile].

## Offline Tauri sidecar

`vtb build --standalone --onefile --tauri-sidecar` stages a checksum-verified target interpreter and server and installs platform-compatible wheels from a local hash lock. The native executable embeds the compressed archive and a `VTBTREE1` tree manifest, and uses Tauri target-triple naming under `src-tauri/binaries` by default. Keep writable app data outside the extraction tree. [Tauri external binaries](https://v2.tauri.app/develop/sidecar/)

- **Tree manifest**: `_tree_manifest` in `onefile.py` lists every directory and file of the stage, sorted by path bytes, with the mode the launcher writes (`0o700` for directories and executables, `0o600` otherwise) and each file's size and SHA-256. The builder passes the payload path and digest and the manifest path and digest to Cargo as `VERTEBRA_SIDECAR_PAYLOAD`, `VERTEBRA_SIDECAR_SHA256`, `VERTEBRA_SIDECAR_TREE`, and `VERTEBRA_SIDECAR_TREE_SHA256`.
- **Warm launch**: the launcher checks the manifest against its compiled-in digest, then walks the cache directory once. Each directory passes `private_directory`; any path absent from the manifest, any kind mismatch, and any missing path fails. Files are hashed on up to 8 scoped threads; each passes `read_regular` (no symlink, one link, owned by the user, no group or world bits) and must match the manifest size, mode, and digest. The lowest failing manifest entry is reported. A warm launch never reads or inflates the embedded archive.
- **Extraction**: the cache directory is keyed by the payload checksum. On first launch the launcher verifies the archive's SHA-256, extracts into a `0o700` staging directory, proves each member against its manifest entry while writing it, requires the visited paths and their ancestors to equal the manifest path set, writes the completion marker, and renames the directory into place. A lost rename race validates the winner with the warm check.
- **Hashing and inflate**: `sha2 0.11.2` selects SHA-2 CPU instructions at run time on `aarch64` and `x86_64`; zlib payloads inflate through `zlib-rs`. The release profile uses LTO, one codegen unit, and `panic = "abort"`.
- **Bytecode**: `_compile_bytecode` compiles `unchecked-hash` bytecode into `__pycache__` for `app/`, `site-packages/`, and the staged standard library minus `test/`, with source paths relative to `app/`. Application compile errors fail the build; dependency files that do not compile are left without bytecode. Nothing writes into the verified tree at run time.
- **Entry kind**: `build_sidecar(entry_kind="auto")` imports the entrypoint once with the staged interpreter at build time and records `server` or `command` in `manifest.json`. The server-kind bootstrap imports only `os` and `sys` and `execve`s `vertebra-server`; the command-kind bootstrap imports the entry once and calls it or its zero-argument `run`. `--entry-kind server|command` skips the probe.
- **Compression**: `--compression` resolves to `zstd` with `--tauri-sidecar` and to `zlib` otherwise. The payload streams from `tarfile` mode `w|` into the compressor through a hashing writer, so Python never holds the full archive; zstd output is identical for any worker count of one or more.
- **Bench**: `tools/scripts/sidecar_startup_bench.py` builds a synthetic 78 MiB, 3,500-file stage with stub executables, links the real launcher, and prints payload, build, cold, and warm launch times and the Python allocation peak as JSON.

`src/py/vertebra/build/packaging/standalone.py`, `src/py/vertebra/build/packaging/onefile.py`, and `src/py/vertebra/build/packaging/_tauri_launcher/src/main.rs` own staging, linking, and verification. `src/py/tests/unit/build/test_sidecar_runtime.py` covers native staging, bytecode layout and use (`test_sidecar_stages_unchecked_hash_bytecode`, `test_sidecar_rejects_uncompilable_application`), and the entry kind (`test_server_kind_bootstrap_starts_server_without_importing_the_app`, `test_explicit_entry_kind_skips_the_build_time_import`). `src/py/tests/unit/build/test_tauri_sidecar.py` covers the tree manifest format, the Cargo inputs, the zstd default, concurrent extraction, cache tampering, a corrupted embedded payload, and ad hoc Apple signature verification. The launcher's own unit tests in `main.rs` cover manifest parsing, extraction proofs, and each warm-launch tamper case. `src/py/tests/unit/build/packaging/test_onefile.py` covers payload determinism, worker-count independence, and streaming memory. The verified Tauri target is `aarch64-apple-darwin`. WKWebView loads the exported frontend, starts the sidecar with an empty child `PATH`, reads a loopback health response backed by a packaged wheel, and stops the process. Cold launch and a loopback-only restart pass. The Apple arm64 wheel contains the launcher Cargo manifest, lockfile, and source.

[^src-build-packaging-init-py]: `src/py/vertebra/build/packaging/__init__.py` — Python implementation module (src/py/vertebra/build/packaging/__init__.py).
[^src-build-packaging-standalone-py]: `src/py/vertebra/build/packaging/standalone.py` — Python implementation module (src/py/vertebra/build/packaging/standalone.py).
[^src-build-packaging-onefile-py]: `src/py/vertebra/build/packaging/onefile.py` — Python implementation module (src/py/vertebra/build/packaging/onefile.py).
[^src-build-packaging-targets-py]: `src/py/vertebra/build/packaging/targets.py` — Python implementation module (src/py/vertebra/build/packaging/targets.py).
[^src-cli-build-py]: `src/py/vertebra/cli/build.py` — Python implementation module (src/py/vertebra/cli/build.py).
[^src-tools-pgo-init-py]: `tools/pgo/__init__.py` — Repository tooling module (tools/pgo/__init__.py).
[^src-tools-pgo-rust-pgo-py]: `tools/pgo/rust_pgo.py` — Repository tooling module (tools/pgo/rust_pgo.py).
[^src-tools-pgo-python-pgo-py]: `tools/pgo/python_pgo.py` — Repository tooling module (tools/pgo/python_pgo.py).
[^src-makefile]: `Makefile` — Canonical polyglot build, test, lint, docs, and benchmark targets.
[^src-cargo-toml]: `src/rs/Cargo.toml` — Rust crate manifest (src/rs/Cargo.toml).
[^src-release-yaml]: `.github/workflows/release.yaml` — GitHub Actions workflow (release.yaml).
[^src-bigquery-wheel-manifest]: `src/rs/vertebra-bigquery/pyproject.toml` — BigQuery wheel source ownership.
[^src-postgres-wheel-manifest]: `src/rs/vertebra-postgres/pyproject.toml` — PostgreSQL wheel source ownership.
[^src-sqlite-wheel-manifest]: `src/rs/vertebra-sqlite/pyproject.toml` — SQLite wheel source ownership.
[^src-redis-wheel-manifest]: `src/rs/vertebra-redis/pyproject.toml` — Redis wheel source ownership.
[^src-valkey-wheel-manifest]: `src/rs/vertebra-valkey/pyproject.toml` — Valkey wheel source ownership.
[^src-pyproject-toml]: `pyproject.toml` — Root package manifest, optional extras, and maturin exclusions.
[^src-server-wheel-manifest]: `src/rs/vertebra-http/pyproject.toml` — Server wheel manifest, binary bindings, and Python package ownership.
[^src-vertebra-init-py]: `src/py/vertebra/__init__.py` — Root package lazy facade and `main_cli` `vtb` entrypoint.
[^src-check-extras-py]: `tools/scripts/check_extras.py` — Bidirectional `pyproject.toml` optional extras verifier.
[^src-spanner-wheel-manifest]: `src/rs/vertebra-spanner/pyproject.toml` — Spanner wheel source ownership.
[^src-storage-wheel-manifest]: `src/rs/vertebra-storage/pyproject.toml` — Storage wheel source ownership.
[^src-bundler-wheel-manifest]: `src/rs/vertebra-bundler/pyproject.toml` — Bundler wheel source ownership.
[^src-wheel-verify-py]: `tools/scripts/_wheel_verify.py` — Shared wheel and sdist ownership verifier.
[^src-verify-wheels-py]: `tools/scripts/verify_wheels.py` — Table-driven companion and standalone wheel isolation verifier.
[^src-check-package-metadata]: `tools/scripts/check_package_metadata.py::find_metadata_problems` — Manifest field and `maturin>=1.12,<2` checks across all 18 manifests.
[^src-build-ci-wheels]: `tools/scripts/build_ci_wheels.py::stage_wheel_binaries` — Recursive nested native extension staging for CI wheels.
[^src-import-map]: `src/py/vertebra/build/import_map.py::ImportMapGenerator.sync_wheel_client` — Wheel client `package.json` sync emitting `"sideEffects": False` for Bun worker tree-shaking.
