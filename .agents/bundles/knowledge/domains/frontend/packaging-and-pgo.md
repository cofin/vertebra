---
type: Concept
title: "Standalone & Onefile Packaging, Wheel Matrix, and PGO Tooling"
description: "Relocatable StandaloneBuilder, programmatic vacpack VACPCK01 OnefileBuilder and PackagingPlugin, BuildTarget resolution, cibuildwheel 3.12-3.15t release matrix, and Rust PGO pipeline."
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
  - by: agent:bb-executor
    at: "2026-12-23T03:29:00Z"
    commit: "692e01b7a"
  - by: agent:bb-executor
    at: "2026-12-23T01:38:00Z"
    commit: "ff41021a5"
  - by: agent:flow-executor
    at: "2026-12-21T03:45:00Z"
    commit: "3bed344b"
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
    resource: repo:crates/vertebra-bundler/pyproject.toml
    title: "Bundler wheel source ownership"
  - id: src-storage-wheel-manifest
    resource: repo:crates/vertebra-storage/pyproject.toml
    title: "Storage wheel source ownership"
  - id: src-spanner-wheel-manifest
    resource: repo:crates/vertebra-spanner/pyproject.toml
    title: "Spanner wheel source ownership"
  - id: src-bigquery-wheel-manifest
    resource: repo:crates/vertebra-bigquery/pyproject.toml
    title: "BigQuery wheel source ownership"
  - id: src-postgres-wheel-manifest
    resource: repo:crates/vertebra-postgres/pyproject.toml
    title: "PostgreSQL wheel source ownership"
  - id: src-snowflake-wheel-manifest
    resource: repo:crates/vertebra-snowflake/pyproject.toml
    title: "Snowflake wheel source ownership"
  - id: src-lake-wheel-manifest
    resource: repo:crates/vertebra-lake/pyproject.toml
    title: "Lakehouse wheel source ownership"
  - id: src-sqlite-wheel-manifest
    resource: repo:crates/vertebra-sqlite/pyproject.toml
    title: "SQLite wheel source ownership"
  - id: src-redis-wheel-manifest
    resource: repo:crates/vertebra-redis/pyproject.toml
    title: "Redis wheel source ownership"
  - id: src-valkey-wheel-manifest
    resource: repo:crates/vertebra-valkey/pyproject.toml
    title: "Valkey wheel source ownership"
  - id: src-pyproject-toml
    resource: repo:pyproject.toml
    title: "Root package manifest, optional extras, and maturin exclusions"
  - id: src-server-wheel-manifest
    resource: repo:crates/vertebra-http/pyproject.toml
    title: "Server wheel manifest, binary bindings, and Python package ownership"
  - id: src-vertebra-init-py
    resource: repo:python/vertebra/__init__.py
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
    resource: repo:python/vertebra/build/packaging/__init__.py
    title: "Python implementation module (python/vertebra/build/packaging/__init__.py)"
  - id: src-build-packaging-standalone-py
    resource: repo:python/vertebra/build/packaging/standalone.py
    title: "Python implementation module (python/vertebra/build/packaging/standalone.py)"
  - id: src-build-packaging-onefile-py
    resource: repo:python/vertebra/build/packaging/onefile.py
    title: "Python implementation module (python/vertebra/build/packaging/onefile.py)"
  - id: src-build-packaging-plugin-py
    resource: repo:python/vertebra/build/packaging/plugin.py
    title: "Vacpack plugin for Vertebra staging, server relocation, and bootstrap generation"
  - id: src-build-packaging-targets-py
    resource: repo:python/vertebra/build/packaging/targets.py
    title: "Python implementation module (python/vertebra/build/packaging/targets.py)"
  - id: src-cli-build-py
    resource: repo:python/vertebra/cli/build.py
    title: "Python implementation module (python/vertebra/cli/build.py)"
  - id: src-tools-pgo-init-py
    resource: repo:tools/pgo/__init__.py
    title: "Repository tooling module (tools/pgo/__init__.py)"
  - id: src-tools-pgo-rust-pgo-py
    resource: repo:tools/pgo/rust_pgo.py
    title: "Repository tooling module (tools/pgo/rust_pgo.py)"
  - id: src-makefile
    resource: repo:Makefile
    title: "Canonical polyglot build, test, lint, docs, and benchmark targets"
  - id: src-cargo-toml
    resource: repo:Cargo.toml
    title: "Rust crate manifest (Cargo.toml)"
  - id: src-release-yaml
    resource: repo:.github/workflows/release.yaml
    title: "GitHub Actions workflow (release.yaml)"
  - id: src-check-package-metadata
    resource: repo:tools/scripts/check_package_metadata.py::find_metadata_problems
    title: "Manifest field and maturin>=1.12,<2 checks across all 21 pyprojects"
  - id: src-build-ci-wheels
    resource: repo:tools/scripts/build_ci_wheels.py::stage_wheel_binaries
    title: "Recursive nested native extension staging for CI wheels"
  - id: src-import-map
    resource: repo:python/vertebra/build/import_map.py::ImportMapGenerator.sync_wheel_client
    title: "Wheel client package.json sync emitting sideEffects: false for Bun worker tree-shaking"
  - id: src-vtb-rs
    resource: repo:crates/vertebra-http/src/bin/vtb.rs
    title: "Pure-std vtb CLI launcher binary in vertebra-server invoking sibling Python -m vertebra"
---

# Standalone & Onefile Packaging, Wheel Matrix, and PGO Tooling

<!-- truth: start -->
- `vertebra.build.packaging` exports user-facing production packaging (`BuildTarget`, `StandaloneBuilder`, `OnefileConfig`, `OnefileResult`, `OnefileBuilder`, `PackagingPlugin`) and stages project sources and lockfiles agnostically across pip, uv, pdm, poetry, and conda projects.
- `StandaloneBuilder` writes `CHECKED_HASH` `.pyc` files with app-relative paths into `__pycache__/<name>.<tag>.pyc` for the building interpreter's tag without requiring `vacpack`; `OnefileBuilder` invokes `vacpack>=0.3.0` (`vertebra-server[pack]`) programmatically with `PackagingPlugin` to emit `VACPCK01` static Go launcher executables and Tauri sidecars across all 8 single-architecture targets (`linux-x64`, `linux-arm64`, `linux-x64-musl`, `linux-arm64-musl`, `darwin-x64`, `darwin-arm64`, `windows-x64`, `windows-arm64`) plus macOS universal FAT Mach-O (`darwin-universal` / `macos-universal`).
- `vertebra-core` depends solely on `msgspec>=0.23.0` (zero `anyio`, `pyyaml`, `rich`, or `rich-click`), declares `server`, `pack` (`vacpack>=0.3.0`), and the 19 companion packages as optional extras, and ships the lean runtime (`_vertebra`, `db`, `storage`, `cache`, `telemetry`, `embeddings`, `wasm`, `utils`, `typing`), framework-free data and wire extensions (`extensions/__init__.py`, `storage_common.py`, `sqlalchemy`, `sqlspec`, `alchemy`, `broker`, `wire`), and `[project.entry-points."sqlalchemy.dialects"]`. `vertebra-server` (`crates/vertebra-http/pyproject.toml`, `bindings = "bin"`) pins `vertebra-core==<version>`, requires only `click>=8.1`, omits `[project.scripts]` (forbidden by Maturin 1.17+ on `bindings = "bin"`) and instead ships the pure-`std` `vtb` launcher binary (`[[bin]] name = "vtb"`, `crates/vertebra-http/src/bin/vtb.rs`, zero `libpython` linkage, invoking sibling `python`/`python3`/`python.exe -m vertebra`) alongside `vertebra-server` (`default-run`) in `.data/scripts/`, mirrors `pack` and all 19 companion extras, and owns the `vertebra-server` binary plus `framework`, `server`, `cli`, `supervisor`, `agent`, `build`, `testing`, host/protocol extensions (`django`, `fastapi`, `flask`, `grpc`, `litestar`, `ords`, `starlette`, `web`), eight framework-coupled extension files (`session_helpers.py`, `alchemy/{native,providers,exceptions}.py`, `sqlspec/{native,store}.py`, `sqlalchemy/store.py`, `broker/plugin.py`), `__main__.py`, `server/_js/bundle/`, and `vertebra.{agent.host_adapters,cli.litestar,cli.plugins,server.lifespan_hooks}` plus `vacpack.plugins` (`vertebra = "vertebra.build.packaging:PackagingPlugin"`) entry points.
- `release.yaml` is the sole workflow triggered by `release: [published]`. It builds `vertebra-core` and `vertebra-server` first in a 7-platform `build_core_canary` stage (Linux `x86_64` and `aarch64` across `manylinux` and `musllinux`, macOS `arm64` + `x86_64` by default on tagged releases and `workflow_dispatch` with `include_macos_x86_64` default `true`, Windows `AMD64`, and `windows-11-arm` `ARM64`; Linux `vertebra-server` wheels install `uv`-managed shared CPython builds `3.12`–`3.15t` and point `maturin` at distinct `/tmp/cibw-shared-py/<abi>` symlinks), then builds companion packages (21 total distributions on full platforms; `duckdb` and `sql-enterprise` excluded on `musllinux` and `windows-11-arm`; `wire-platform` with `p1: wire`, `p2: snowflake`, and `p3: lake` builds on every platform) in 6 grouped jobs sharing `CARGO_TARGET_DIR` across `cp312`–`cp315t` (PyO3 `immutable_type` requires Python `>= 3.14` under `abi3`, so extensions ship native per-version ABI wheels). `validate_release_manifest` blocks git source pins, and `approve_release` (`environment: release`) approves both GitHub Release bundle upload (`ubuntu-latest`) and PyPI publishing (`ubuntu-latest`) once on `github.event_name == 'release'` or on `workflow_dispatch` with `resume_run_id` and `publish_release_tag` (reusing a prior run's `cibw-*` artifacts through `test_wheels` and `verify_dists`); `check_extras.py` enforces optional-import parity in `make lint`.
- Contributor PGO tooling lives only in `tools/pgo/` (`rust_pgo.py`, `make build-pgo`) and discovers extension crates from `crates/vertebra-*/pyproject.toml`.
<!-- truth: end -->

[`vertebra.build.packaging`](../../../../../python/vertebra/build/packaging/__init__.py)[^src-build-packaging-init-py] implements relocatable standalone staging and self-extracting executables (`vtb build --standalone|--onefile`). Multi-version wheel distribution (`cp312`–`cp315t`) runs in `.github/workflows/release.yaml`, while contributor Rust PGO tooling lives under [`tools/pgo/`](../../../../../tools/pgo/rust_pgo.py)[^src-tools-pgo-rust-pgo-py].

## 1. Build Targets, Standalone & Onefile Builders (`build/packaging/`)

| Symbol | Source | Responsibility |
|---|---|---|
| [`BuildTarget`](../../../../../python/vertebra/build/packaging/targets.py)[^src-build-packaging-targets-py] | `targets.py` | Frozen `msgspec.Struct` validating `SUPPORTED_PYTHON_VERSIONS` (`3.12`, `3.13`, `3.14`, `3.14t`, `3.15`, `3.15t`), resolving all 8 single-architecture target triples, aliases, and macOS universal aliases (`darwin-universal`, `macos-universal`, `universal-apple-darwin`, `universal2-apple-darwin` with `is_universal` and `expand()`), delegating lazily to `vacpack` via `to_vacpack_target()` (returning `TargetSpec.universal_darwin()` for universal targets, with a macOS `13.0` default floor configurable via `min_macos_version`), and formatting `python-build-standalone` `20260807` URLs for single-architecture targets. |
| [`StandaloneBuilder`](../../../../../python/vertebra/build/packaging/standalone.py)[^src-build-packaging-standalone-py] | `standalone.py` | Copies project sources and lockfiles (excluding VCS, `.venv*`, caches, `node_modules`, `dist`, `build`, `src-tauri`), precompiles `CHECKED_HASH` `.pyc` files into `__pycache__`, stages optional `server_binary` into `bin/` with `VERTEBRA_SERVER_BINARY` bootstrap in `__main__.py`, and writes `manifest.json` / `build-manifest.json` without requiring `vacpack`. |
| [`PackagingPlugin`](../../../../../python/vertebra/build/packaging/plugin.py)[^src-build-packaging-plugin-py] | `plugin.py` | Structural `vacpack.VacpackPlugin` registered under `[project.entry-points."vacpack.plugins"]` as `vertebra`; stages loose project sources (excluding `src-tauri/`, `lockfile`, `cache_dir`, local `runtimes[].path` entries, and configured build outputs), optional `.agents/skills`, and `vertebra-server` (with macOS `install_name_tool` + ad-hoc `codesign` relocation, cross-build warning when `otool`/`install_name_tool` are absent, and a `libpython` retention guard on Linux, macOS, and Windows `python3XX[t].dll`), wires `VERTEBRA_*` runtime env vars, probes entry kind, and renders `__main__.py` and manifests. |
| [`OnefileBuilder`](../../../../../python/vertebra/build/packaging/onefile.py)[^src-build-packaging-onefile-py] | `onefile.py` | Programmatically drives `vacpack.Packer` (`PackConfig.with_overrides` preserving `[tool.vacpack]`, `PythonConfig`, `SignConfig`, `RuntimeConfig`, and `AssetConfig` with `cwd` defaulting to the project root) with `PackagingPlugin` to emit `VACPCK01` single-file executables (`pack` and multi-target `pack_targets`), Tauri sidecars, and reproducible `.tar.zst`/`.tar.gz` archives (`OnefileConfig`, `OnefileResult`); prefetches Python runtimes, companion runtimes, and launchers via `OnefileBuilder.download(..., runtimes=...)`, verifies trailers via `vacpack.TrailerCodec`, detects zstd/gzip payloads in `extract_to` via `vacpack.ArchiveExtractor`, and checks signatures via `vacpack.ArtifactSigner`. |

- **Safe Verification & Extraction**: `OnefileBuilder.inspect_trailer` delegates to `vacpack.TrailerCodec.verify` to inspect the 48-byte `VACPCK01` trailer and verify streaming SHA-256 integrity; `extract_to` delegates to `vacpack.TrailerCodec.extract_archive` and `vacpack.ArchiveExtractor.extract` for confined extraction, and `verify_signature` delegates to `vacpack.ArtifactSigner.verify`.
- **Release Workflow Guards**: [`release.yaml`](../../../../../.github/workflows/release.yaml)[^src-release-yaml] is the only workflow triggered by `release: [published]` and the only job owner of `environment: release`. It runs `validate_release_manifest` first to block `[tool.uv.sources]` git/rev/branch/tag pins before `build_core_canary` (`vertebra-core` and `vertebra-server` on Linux `x86_64`/`aarch64` `manylinux` and `musllinux`, macOS `arm64` + `x86_64` by default via `include_macos_x86_64`, Windows `AMD64`, and `windows-11-arm` `ARM64`), 6 batched companion groups in `build_wheels` (`duckdb`, `sql-core`, `sql-enterprise`, `cloud-nosql`, `cache-runtime`, `wire-platform`, excluding `duckdb` and `sql-enterprise` on `musllinux` and `windows-11-arm`) sharing per-libc container mounts and `CIBW_ENVIRONMENT_PASS_LINUX` (with `RUSTFLAGS="-C target-feature=-crt-static"` on `musllinux`) across `cp312-*`..`cp315t-*` (`pypa/cibuildwheel@v4.4.0`), and `build_sdist` (`uv build --sdist` across all 21 packages). Because `manylinux_2_28` and `musllinux_1_2` `/opt/python` builds are static and `vertebra-http` enables `pyo3` `auto-initialize`, `Build server wheels` installs `uv` plus shared `3.12`–`3.15t` runtimes in `CIBW_BEFORE_ALL_LINUX`, runs `tools/scripts/build_server_binary.py link-build-python /tmp/cibw-shared-py` in `CIBW_BEFORE_BUILD_LINUX`, and maps each `cp3XX-*linux*` and `cp3XXt-*linux*` selector in `crates/vertebra-http/pyproject.toml` via `config-settings` (`maturin.build-args = "--interpreter=/tmp/cibw-shared-py/<abi>"`) so Cargo tracks a distinct `PYO3_PYTHON` path per ABI. PyO3 `#[pyclass(..., immutable_type)]` requires Python `>= 3.14` under `abi3`, so `abi3-py312` is not used and all extension wheels keep full native per-version ABI builds. `approve_release` waits once on `environment: release` after `verify_dists` (`ubuntu-latest`), then `upload_release` (`ubuntu-latest`, using `tar -I 'gzip -1'` and removing bundled inputs per platform) and `upload_pypi` (`ubuntu-latest`, 21 packages) run together on `github.event_name == 'release'` or on `workflow_dispatch` when `resume_run_id` and `publish_release_tag` are both set (resuming from a prior run's `cibw-*` artifacts through `test_wheels` and `verify_dists` without rebuilding; setting `publish_release_tag` alone publishes existing GitHub Release tarballs directly to PyPI). Each `upload_pypi` job runs in its own `pypi-<package>` environment. Every PyPI project needs a Trusted Publisher for owner `cofin`, repository `vertebra`, workflow `release.yaml`, and environment `pypi-<package>` (for example `pypi-core`). PyPI allows one pending publisher per owner, repository, workflow, and environment, so a new package registers its own pending publisher under its own environment name and needs no API token or placeholder upload. Release Rust binaries use `[profile.release]` in [`Cargo.toml`](../../../../../Cargo.toml)[^src-cargo-toml].

## 2. Contributor PGO Tooling (`tools/pgo/`)

- **Two-Phase Rust PGO ([`rust_pgo.py`](../../../../../tools/pgo/rust_pgo.py)[^src-tools-pgo-rust-pgo-py], `make build-pgo`)**: Discovers `vertebra-py` and every `crates/vertebra-*` crate with its own `pyproject.toml`, compiles instrumented binaries and extensions, runs the default or custom workload, merges and validates `.profraw` counters into `.profdata`, and recompiles with `-Cprofile-use` (falling back to a standard release build if `.profdata` is missing or corrupt; supports `PROFDATA=<path> make build-pgo`).

## 3. Core/Server Split, Companion Wheel Isolation & Extras Parity

- **Core vs. Server Split**: Root [`pyproject.toml`](../../../../../pyproject.toml)[^src-pyproject-toml] builds `vertebra-core` with `maturin>=1.12,<2`, PEP 639 `license = "MIT"`, `authors`, `Free Threading :: 3 - Stable`, and only `msgspec>=0.23.0` as its runtime dependency (no `anyio`, `pyyaml`, `rich`, or `rich-click`), declaring `server`, `pack` (`vacpack>=0.3.0`), and the 19 companion `vertebra-*==<version>` packages under `[project.optional-dependencies]`. It ships `vertebra/extensions/__init__.py`, `storage_common.py`, and framework-free `extensions/{sqlalchemy,sqlspec,alchemy,broker,wire}` modules alongside `[project.entry-points."sqlalchemy.dialects"]` (`postgresql`, `oracle`, `mysql`, `sqlite`, `mssql`, `duckdb`, `bigquery`, `spanner`, `spangres`, `db2`, `sybase`, `databricks`, `snowflake` `.vertebra` and `.vertebra_async` dialects — 13 engines, 26 entry points). It excludes `__main__.py`, `framework/`, `server/`, `cli/`, `supervisor/`, `agent/`, `build/`, `testing/`, `bin/`, recursive `**/_native.pyi` (wheel) and separate `**/*.so`, `**/*.pyd`, and `**/*.dylib` companion binary excludes, the eight host/protocol extension subpackages (`django`, `fastapi`, `flask`, `grpc`, `litestar`, `ords`, `starlette`, `web`), and the eight framework-coupled extension files (`session_helpers.py`, `alchemy/native.py`, `alchemy/providers.py`, `alchemy/exceptions.py`, `sqlspec/native.py`, `sqlspec/store.py`, `sqlalchemy/store.py`, `broker/plugin.py`). The `vtb` command ships from `vertebra-server` as a second `[[bin]]` target ([`crates/vertebra-http/src/bin/vtb.rs`](../../../../../crates/vertebra-http/src/bin/vtb.rs)[^src-vtb-rs], `default-run = "vertebra-server"`) because Maturin 1.17+ rejects `[project.scripts]` under `bindings = "bin"`; the launcher executes sibling `python`/`python3`/`python.exe -m vertebra` (`cli(prog_name="vtb")`), falling back to `VIRTUAL_ENV` and `PATH`, with zero `libpython` linkage.
- **Server Wheel Ownership & Entry-Point Groups**: [`crates/vertebra-http/pyproject.toml`](../../../../../crates/vertebra-http/pyproject.toml)[^src-server-wheel-manifest] builds `vertebra-server` (`bindings = "bin"`, `module-name = "vertebra"`, excluding `_vertebra.pyi`, `_testing.py*`, recursive `**/_native.pyi`, and separate `**/*.so`, `**/*.pyd`, and `**/*.dylib` entries so companion binaries like `vertebra/build/_native.*` never leak), retagged to the target CPython ABI (`cp3XX-cp3XX-<platform>.whl` via `retag_server_wheel` in `tools/scripts/build_server_binary.py` and `repair-server-wheel` in `release.yaml`), ships the `vertebra-server` and `vtb` binaries in `.data/scripts/` plus `__main__.py`, `framework/`, `server/`, `server/_js/bundle/`, `cli/`, `supervisor/`, `agent/`, `build/`, `testing/`, the eight host/protocol extension subpackages (`django`, `fastapi`, `flask`, `grpc`, `litestar`, `ords`, `starlette`, `web`), and the eight framework-coupled extension files (`session_helpers.py`, `alchemy/{native,providers,exceptions}.py`, `sqlspec/{native,store}.py`, `sqlalchemy/store.py`, `broker/plugin.py`) with zero path overlap against `vertebra-core`. It declares the server-only entry-point groups (`vertebra.agent.host_adapters`, `vertebra.cli.litestar`, `vertebra.cli.plugins`, `vertebra.server.lifespan_hooks`, `vacpack.plugins`) without `sqlalchemy.dialects`, pins `vertebra-core==<version>`, requires only `click>=8.1`, and mirrors `pack` plus all 19 companion extras (`bigquery`, `bundler`, `databricks`, `db2`, `duckdb`, `lake`, `mongodb`, `mssql`, `mysql`, `oracle`, `postgres`, `redis`, `snowflake`, `spanner`, `sqlite`, `storage`, `sybase`, `valkey`, `wire`). `make dev` and `make build` install `vertebra-core`, `vertebra-server` (`-m crates/vertebra-http/Cargo.toml`), and all 19 companion extensions via `maturin develop` [^src-makefile].
- **Companion Wheel Ownership, Relocated `_native` Layout & Core+Driver Venv Checks**: All 19 companion distributions (`bigquery`, `bundler`, `databricks`, `db2`, `duckdb`, `lake`, `mongodb`, `mssql`, `mysql`, `oracle`, `postgres`, `redis`, `snowflake`, `spanner`, `sqlite`, `storage`, `sybase`, `valkey`, `wire`) export `#[pymodule(name = "_native", gil_used = false)]` into their owning subpackage (`vertebra.build._native`, `vertebra.storage._native`, `vertebra.extensions.wire._native`, `vertebra.db.lake._native`, or `vertebra.db.adapters.<engine>._native`) while keeping unique Cargo `[lib] name = "_<pkg>"` to avoid `CARGO_TARGET_DIR` collisions. Each manifest declares `maturin>=1.12,<2`, PEP 639 `license = "MIT"`, `authors`, `Free Threading :: 3 - Stable`, `python-packages = []`, and separate `**/*.so`, `**/*.pyd`, and `**/*.dylib` `exclude` entries (plus `**/python/vertebra/db/lake/**` and a globset brace `exclude` for sibling adapter directories on the 15 database companions, and `**/python/vertebra/db/adapters/**` on `vertebra-lake`, without excluding `**/*.pyi`, since maturin `exclude` overrides `include`), shipping only its single `_native.<ext>` binary and `_native.pyi` stub in wheels and a single `_native.pyi` under `py/` in sdists. [`build_ci_wheels.py::stage_wheel_binaries`](../../../../../tools/scripts/build_ci_wheels.py)[^src-build-ci-wheels] stages nested native binaries recursively (`relative.endswith(NATIVE_SUFFIXES)`), and `release.yaml` passes nested Windows `delvewheel --namespace-pkg` flags for companion subpackages (including `vertebra.db.lake` and `vertebra.db.adapters.snowflake`). In [`verify_wheels.py`](../../../../../tools/scripts/verify_wheels.py)[^src-verify-wheels-py], the 11 `COMPANION_SPECS` packages (`storage`, `bigquery`, `databricks`, `db2`, `lake`, `snowflake`, `spanner`, `bundler`, `oracle`, `postgres`, `wire`) run wheel, sdist, and `verify_isolated_venv_contract` checks in an isolated venv outside the checkout (pre-install `MissingDependencyError` and post-install smoke probes). `bundler` sets `python_owner="server"`, so `verify_wheels.py` always installs `vertebra-server` alongside `vertebra-core` rather than testing a standalone PEP 420 `vertebra.build._native` import without `vertebra-server`. The other 10 `COMPANION_SPECS` packages install against slim `vertebra-core` alone (for `postgres`, the post-install probe also verifies `vertebra.extensions.broker.BrokerConfig`, absence of `vertebra.framework` and `vertebra.extensions.broker.plugin`, and, when `sqlalchemy`/`sqlspec` are present, `sqlalchemy.dialects.registry.load("postgresql.vertebra")` and `PostgresSyncConfig`/`PostgresAsyncConfig` imports). The remaining 8 packages (`sqlite`, `duckdb`, `mysql`, `mssql`, `redis`, `valkey`, `mongodb`, `sybase`) live in `STANDALONE_SPECS` and run wheel archive-layout checks only.
- **Extras Parity, Metadata Guard, Wheel Client Tree-Shaking & Verification Targets**: [`tools/scripts/check_extras.py`](../../../../../tools/scripts/check_extras.py)[^src-check-extras-py] enforces bidirectional parity between companion optional imports in `python/vertebra/**/*.py` and `[project.optional-dependencies]`, while [`check_package_metadata.py::find_metadata_problems`](../../../../../tools/scripts/check_package_metadata.py)[^src-check-package-metadata] checks all 21 manifests for the exact `maturin>=1.12,<2` requirement, a description, a nonblank license string, authors, classifiers without `License ::`, a nonempty README file, five required URL keys and HTTPS prefixes on every URL. MIT and the stable free-threading classifier are manifest choices. SPDX parsing, author equality and specific classifier values fall outside this check. [`ImportMapGenerator.sync_wheel_client`](../../../../../python/vertebra/build/import_map.py)[^src-import-map] writes `"sideEffects": False` into generated `@vertebra/client/package.json` so Bun static-export worker bundles tree-shake unused `/__vertebra/hmr` chunks. [`_wheel_verify.py`](../../../../../tools/scripts/_wheel_verify.py)[^src-wheel-verify-py] and [`verify_wheels.py`](../../../../../tools/scripts/verify_wheels.py)[^src-verify-wheels-py] provide `verify_slim_core_wheel`, `verify_server_wheel`, `make core-wheel-check`, `make server-wheel-check`, and `make <name>-wheel-check` [^src-release-yaml][^src-bundler-wheel-manifest][^src-bigquery-wheel-manifest][^src-postgres-wheel-manifest][^src-snowflake-wheel-manifest][^src-lake-wheel-manifest][^src-sqlite-wheel-manifest][^src-redis-wheel-manifest][^src-valkey-wheel-manifest][^src-spanner-wheel-manifest][^src-storage-wheel-manifest].

Provenance sources: [^src-cli-build-py], [^src-tools-pgo-init-py], [^src-makefile].

## 4. Unified `vacpack` Onefile & Tauri Sidecar Pipeline

`vtb build --onefile` and `vtb build --onefile --tauri-sidecar` share a single programmatic `vacpack>=0.3.0` pipeline through [`OnefileBuilder`](../../../../../python/vertebra/build/packaging/onefile.py)[^src-build-packaging-onefile-py] and [`PackagingPlugin`](../../../../../python/vertebra/build/packaging/plugin.py)[^src-build-packaging-plugin-py]. Tauri mode defaults output to `src-tauri/binaries/<name>-<triple>[.exe]` using `vacpack.format_tauri_sidecar_name` across all 8 single-architecture targets plus macOS universal (`universal-apple-darwin`) without requiring a Rust toolchain or Cargo prefetch on the build host.

- **Launcher, Compression & Cache**: `vacpack` embeds a prebuilt static Go launcher stub and a 48-byte `VACPCK01` trailer carrying the SHA-256 digest and launch config. On first launch the launcher verifies the payload checksum, extracts `.tar.zst` or `.tar.gz` archives into a confined content-addressed runtime cache, and publishes atomically; warm launches reuse the cached runtime. `OnefileBuilder.extract_to` inspects the zstd magic header (`\x28\xb5\x2f\xfd`) to extract `.tar.zst` or `.tar.gz` payloads cleanly, and `vtb build --prefetch` / `OnefileBuilder.download(..., runtimes=...)` prefetch target Python runtimes, companion runtimes, and launchers into a local cache.
- **Configuration, CLI Flags & Staging Guards**: `PackConfig.with_overrides` preserves `[tool.vacpack]` settings from `pyproject.toml` when applying explicit overrides. `vtb build` exposes repeatable `--target`, `--runtime`, `--runtime-path`, `--assets-cmd`, and `--assets-mount`, plus `--prefetch`, `--compression`, `--compression-level`, `--python-size`, `--min-macos`, `--lockfile`, `--no-lock`, `--extra`, `--all-extras`, `--group`, and `--cache-dir`. `PackagingPlugin` excludes `lockfile`, `cache_dir`, `wheels_dir`, and local `runtimes[].path` entries from staged app trees, validates that any `libpython` linked by `bin/vertebra-server` remains present (`readelf` on Linux, `otool` on macOS, `python3XX[t].dll` on Windows), and warns when cross-building macOS without `otool`/`install_name_tool`. `tools/scripts/build_server_binary.py` also adds `@loader_path/../python/lib` to macOS `LC_RPATH` before ad-hoc signing so wheels resolve bundled `libpython` on cross-host builds.
- **Offline & Air-Gapped Builds**: Passing `--offline`, `--no-pypi`, `--runtime-archive`, `--runtime-sha256`, repeatable `--wheels-dir`, `--requirements-lock`, `--server-binary`, and `--server-sha256` stages verified local inputs and splits hashed dependency installs from local project wheels cleanly in `vacpack>=0.3.0`.
- **Bytecode & Entry Kind**: `--compile-bytecode none|checked-hash|unchecked-hash` runs `vacpack` bytecode compilation after `PackagingPlugin.after_stage` so staged app sources and `__main__.py` are compiled with relative paths while third-party syntax fixtures in `python/` remain non-fatal. `--entry-kind auto` probes the staged entrypoint once on native hosts; `server` renders an `os`/`sys`-only bootstrap that `execve`s `vertebra-server`, and `command` invokes a zero-argument callable or `.run()`.
- **Signing & Compatibility**: `vacpack` runs ELF/Mach-O/PE compatibility verification by default (defaulting to a macOS `13.0` deployment target floor configurable via `--min-macos` / `min_macos_version`; `--skip-compat-check` opts out) and applies platform signing via `--sign-mode auto|adhoc|sign|none` and `--sign-identity`.
- **Bench**: `tools/scripts/sidecar_startup_bench.py` builds a synthetic stage via `vacpack.OnefileBundler` with `--compression gzip|zstd`, `--compression-level`, and `--cache-dir`, records `compression` on `BenchResult`, and prints payload, build, cold, and warm launch timings as JSON.

`python/vertebra/build/packaging/{standalone,plugin,onefile,targets}.py` own staging, plugin wiring, and programmatic `vacpack` integration, covered by `tests/unit/build/packaging/{test_plugin,test_packaging_builders}.py` and `tests/unit/build/{test_sidecar_runtime,test_tauri_sidecar}.py`.

[^src-build-packaging-init-py]: `python/vertebra/build/packaging/__init__.py` — Python implementation module (python/vertebra/build/packaging/__init__.py).
[^src-build-packaging-standalone-py]: `python/vertebra/build/packaging/standalone.py` — Python implementation module (python/vertebra/build/packaging/standalone.py).
[^src-build-packaging-onefile-py]: `python/vertebra/build/packaging/onefile.py` — Python implementation module (python/vertebra/build/packaging/onefile.py).
[^src-build-packaging-plugin-py]: `python/vertebra/build/packaging/plugin.py` — Vacpack plugin for Vertebra staging, server relocation, and bootstrap generation.
[^src-build-packaging-targets-py]: `python/vertebra/build/packaging/targets.py` — Python implementation module (python/vertebra/build/packaging/targets.py).
[^src-cli-build-py]: `python/vertebra/cli/build.py` — Python implementation module (python/vertebra/cli/build.py).
[^src-tools-pgo-init-py]: `tools/pgo/__init__.py` — Repository tooling module (tools/pgo/__init__.py).
[^src-tools-pgo-rust-pgo-py]: `tools/pgo/rust_pgo.py` — Repository tooling module (tools/pgo/rust_pgo.py).
[^src-makefile]: `Makefile` — Canonical polyglot build, test, lint, docs, and benchmark targets.
[^src-cargo-toml]: `Cargo.toml` — Rust crate manifest (Cargo.toml).
[^src-release-yaml]: `.github/workflows/release.yaml` — GitHub Actions workflow (release.yaml).
[^src-bigquery-wheel-manifest]: `crates/vertebra-bigquery/pyproject.toml` — BigQuery wheel source ownership.
[^src-postgres-wheel-manifest]: `crates/vertebra-postgres/pyproject.toml` — PostgreSQL wheel source ownership.
[^src-snowflake-wheel-manifest]: `crates/vertebra-snowflake/pyproject.toml` — Snowflake wheel source ownership.
[^src-lake-wheel-manifest]: `crates/vertebra-lake/pyproject.toml` — Lakehouse wheel source ownership.
[^src-sqlite-wheel-manifest]: `crates/vertebra-sqlite/pyproject.toml` — SQLite wheel source ownership.
[^src-redis-wheel-manifest]: `crates/vertebra-redis/pyproject.toml` — Redis wheel source ownership.
[^src-valkey-wheel-manifest]: `crates/vertebra-valkey/pyproject.toml` — Valkey wheel source ownership.
[^src-pyproject-toml]: `pyproject.toml` — Root package manifest, optional extras, and maturin exclusions.
[^src-server-wheel-manifest]: `crates/vertebra-http/pyproject.toml` — Server wheel manifest, binary bindings, and Python package ownership.
[^src-vertebra-init-py]: `python/vertebra/__init__.py` — Root package lazy facade and `main_cli` `vtb` entrypoint.
[^src-check-extras-py]: `tools/scripts/check_extras.py` — Bidirectional `pyproject.toml` optional extras verifier.
[^src-spanner-wheel-manifest]: `crates/vertebra-spanner/pyproject.toml` — Spanner wheel source ownership.
[^src-storage-wheel-manifest]: `crates/vertebra-storage/pyproject.toml` — Storage wheel source ownership.
[^src-bundler-wheel-manifest]: `crates/vertebra-bundler/pyproject.toml` — Bundler wheel source ownership.
[^src-wheel-verify-py]: `tools/scripts/_wheel_verify.py` — Shared wheel and sdist ownership verifier.
[^src-verify-wheels-py]: `tools/scripts/verify_wheels.py` — Table-driven companion and standalone wheel isolation verifier.
[^src-check-package-metadata]: `tools/scripts/check_package_metadata.py::find_metadata_problems` — Manifest field and `maturin>=1.12,<2` checks across all 21 manifests.
[^src-build-ci-wheels]: `tools/scripts/build_ci_wheels.py::stage_wheel_binaries` — Recursive nested native extension staging for CI wheels.
[^src-import-map]: `python/vertebra/build/import_map.py::ImportMapGenerator.sync_wheel_client` — Wheel client `package.json` sync emitting `"sideEffects": False` for Bun worker tree-shaking.
[^src-vtb-rs]: `crates/vertebra-http/src/bin/vtb.rs` — Pure-`std` `vtb` launcher binary (zero `libpython` linkage) shipped alongside `vertebra-server` in `.data/scripts/`.
