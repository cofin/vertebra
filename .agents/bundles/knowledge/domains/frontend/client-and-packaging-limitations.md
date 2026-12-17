---
type: Concept
title: "Client, Bundler, WASM, and Packaging Limitations"
description: "Operational boundaries across single-entry _bundler transforms, OnefileBuilder zstd extras, WASI preview1 allow_network enforcement, fail-closed WebMCP confirmation, BuildOrchestrator dev watch roots, and release.yaml git source pin blocks."
status: stable
tags:
  - domains
  - frontend
  - bundler
  - packaging
  - wasm
  - webmcp
  - limitations
generated:
  by: flow/0.30.1
  at: "2026-11-17T08:02:00Z"
verified:
  - by: agent:bb-executor
    at: "2026-12-17T06:00:00Z"
    commit: 5adf4c459
  - by: agent:coordinator
    at: "2026-12-08T02:15:00Z"
    commit: 8be11953
  - by: agent:flow-executor
    at: "2026-11-17T08:02:00Z"
    commit: 5a833832
sources:
  - id: bundler-rs
    resource: repo:src/rs/vertebra-bundler/src/bundler.rs
    title: "Single-entry Oxc Bundler.build implementation"
  - id: build-orchestrator-py
    resource: repo:src/py/vertebra/build/_orchestrator.py
    title: "BuildOrchestrator native dev watch_dirs configuration"
  - id: onefile-py
    resource: repo:src/py/vertebra/build/packaging/onefile.py
    title: "OnefileBuilder zlib default and optional zstandard extra"
  - id: cli-build-py
    resource: repo:src/py/vertebra/cli/build.py
    title: "vtb build --compression option defaulting to zlib"
  - id: wasm-init-py
    resource: repo:src/py/vertebra/wasm/__init__.py
    title: "WASMSandboxPolicy fail-closed _validate_policy_support enforcement"
  - id: webmcp-ts
    resource: repo:src/ts/vertebra-client/src/webmcp.ts
    title: "WebMCP fail-closed requiresConfirmation execution gate"
  - id: release-yaml
    resource: repo:.github/workflows/release.yaml
    title: "Release workflow validate_release_manifest git-pin blocker"
  - id: pyproject-toml
    resource: repo:pyproject.toml
    title: "Root pyproject.toml [tool.uv.sources] and [zstandard] extra"
  - id: server-pyproject-toml
    resource: repo:src/rs/vertebra-http/pyproject.toml
    title: "vertebra-server maturin bin manifest and server package ownership"
  - id: vertebra-init-py
    resource: repo:src/py/vertebra/__init__.py
    title: "main_cli vtb fail-loud guard when vertebra-server is not installed"
  - id: bundler-npm-rs
    resource: repo:src/rs/vertebra-bundler/src/npm.rs
    title: "Native npm tarball bounds, atomic staging extraction, and verify_lockfile_satisfies"
  - id: bundler-test-runner-rs
    resource: repo:src/rs/vertebra-bundler/src/test_runner.rs
    title: "Embedded Oxc transform diagnostics and QuickJS runtime/context reset"
  - id: build-typecheck-py
    resource: repo:src/py/vertebra/build/typecheck.py
    title: "Managed tsgo pinned SHA-256 checksum table (fail-closed for unpinned versions)"
  - id: ssr-ipc-py
    resource: repo:src/py/vertebra/framework/frontend/ssr/_ipc.py
    title: "StdioIPCTransport correlation ID validation, deadlines, and shutdown sync"
  - id: inertia-redirects-py
    resource: repo:src/py/vertebra/framework/frontend/inertia/_redirects.py
    title: "Inertia redirect header percent-encoding for non-ASCII locations"
  - id: codegen-ts-py
    resource: repo:src/py/vertebra/build/codegen/typescript.py
    title: "toRoute() specificity ranking (static, parameterized, catch-all)"
  - id: build-spa-py
    resource: repo:src/py/vertebra/build/spa.py
    title: "Static SPA export and Bun subprocess NODE_PATH environment"
---

# Client, Bundler, WASM, and Packaging Limitations

<!-- truth: start -->
- `vertebra._bundler` (`Bundler.build`) runs single-entry Oxc TypeScript/JSX transforms into `<outdir>/<entry_stem>.js` without resolving or bundling imports, emitting source maps, or generating asset manifests; multi-file bundling requires `bundler="vite"` [^bundler-rs].
- `BuildOrchestrator._run_native(dev=True)` initializes `BundleDevConfig` with `watch_dirs=[<project_dir>/src]` and default `extensions=["ts", "tsx", "js", "jsx"]`, so changes outside `project_dir/src` or in Python modules do not trigger native bundler rebuilds directly [^build-orchestrator-py].
- `OnefileBuilder` and `vtb build --onefile` default to stdlib `zlib` compression (`compression="zlib"`); selecting `--compression zstd` resolves `zstandard` lazily via `ensure_module` and raises `MissingDependencyError` unless the `[zstandard]` extra is installed [^onefile-py] [^cli-build-py].
- `_validate_policy_support` raises `ImproperConfigurationError` for `WASMSandboxPolicy(allow_network=True)` under WASI preview1 `wasmtime` runtimes lacking `WasiConfig.inherit_network`, when `Linker.define_wasi`/`Store.set_wasi` are absent, or in `exports` callback mode [^wasm-init-py].
- `WASMPluginHost._check_preopen_dir` re-resolves each preopen directory before `WasiConfig.preopen_dir`, but wasmtime-py opens preopens by path only, so a symlink swapped between that check and wasmtime opening the directory is not caught [^wasm-init-py].
- Automatic WASI linking covers only `wasi_snapshot_preview1` imports; WASI 0.2 component guests and `wasi_unstable` imports are not linked [^wasm-init-py].
- The `exports`-mode `epoch_timeout_ms` deadline is checked when a Python callable returns, so it never preempts a callable that does not return [^wasm-init-py].
- `WASMSandboxPolicy(env_vars=...)` raises `ImproperConfigurationError` when a module is registered with Python `exports`, which run in-process without a WASI environment; Wasmtime guests receive exactly those variables [^wasm-init-py].
- `registerWebMCPTools` fails closed for tools marked `requiresConfirmation: true`: when `onConfirm` is omitted and `globalThis.confirm` is unavailable (headless, SSR, or worker environments), `execute` throws `WebMCPConfirmationDeclinedError` instead of invoking the tool [^webmcp-ts].
- `.github/workflows/release.yaml` `validate_release_manifest` blocks `build_wheels` and `build_sdist` if `[tool.uv.sources]` in `pyproject.toml` contains any `git`, `rev`, `branch`, or `tag` source pins; `pyproject.toml` currently references only local workspace wheel paths alongside PyPI version specifiers (`sqlspec>=0.76.2`, `advanced-alchemy>=1.13.0b5`) [^release-yaml] [^pyproject-toml].
- `vertebra-bundler` npm resolution enforces `http`/`https` tarball URLs, a `128 MiB` chunked download cap, bounded gzip streams, `50,000` archive entries, atomic staging-directory extraction, and `(source, dep_name)` semver constraints with `checked_add(1)` upper bounds; `verify_lockfile_satisfies` validates semver ranges and does not re-resolve non-`latest` dist-tags offline [^bundler-npm-rs].
- `TSGO_CHECKSUMS` pins SHA-256 digests only for `DEFAULT_TSGO_VERSION` (`7.0.0-dev.20250601.1`) across the six supported platforms; unpinned versions or platforms fail closed with `TypecheckError` unless an explicit `checksums` override, `tsgo_bin`, or `VERTEBRA_TSGO_BIN` is supplied [^build-typecheck-py].
- Oxc transform diagnostics are checked through `transform_result.diagnostics` in both `bundler.rs` and `test_runner.rs`; `test_runner.rs` propagates bail on file-read, transpile, or init errors and recreates the QuickJS runtime and context on timeout, unsettled promises, or pending jobs [^bundler-rs] [^bundler-test-runner-rs].
- `StdioIPCTransport` copies outgoing payloads before assigning integer `id`, rejects non-`int` response IDs (`type(req_id) is not int`), bounds write-lock acquisition and `stdin.drain()` by deadline, reads `stderr` in `4096`-byte chunks, and synchronizes post-spawn `self._closed` with `close()` [^ssr-ipc-py].
- Inertia redirect headers percent-encode non-ASCII locations, and TypeScript `toRoute()` codegen ranks static routes ahead of parameterized routes ahead of catch-all routes [^inertia-redirects-py] [^codegen-ts-py].
- Installing `vertebra-core` alone omits `framework`, `server`, `cli`, `supervisor`, `agent`, `build`, `testing`, `bin`, `__main__.py`, the eight host/protocol extensions (`apex`, `django`, `fastapi`, `flask`, `grpc`, `litestar`, `starlette`, `web`), and seven framework-coupled extension files (`alchemy/{native,providers,exceptions}.py`, `sqlspec/{native,store}.py`, `sqlalchemy/store.py`, `broker/plugin.py`), while shipping `extensions/__init__.py`, `storage_common.py`, framework-free `sqlalchemy`, `sqlspec`, `alchemy`, and `broker` modules, and `[project.entry-points."sqlalchemy.dialects"]`; invoking `vtb` prints a `vertebra-server` install hint to stderr and exits `1` unless `vertebra-server` (or `vertebra-core[server]` / `vertebra-core[cli]`) is installed [^pyproject-toml] [^server-pyproject-toml] [^vertebra-init-py].
<!-- truth: end -->

## Operational Boundaries

- **Single-Entry Native Bundler**: [`Bundler.build`](../../../../../src/rs/vertebra-bundler/src/bundler.rs)[^bundler-rs] reads only `config.entry`, transforms TypeScript and JSX via `oxc_parser` and `oxc_transformer`, and writes `<outdir>/<entry_stem>.js`. Even though `BundleConfig` exposes `sourcemap` and `target` fields, `build_internal` emits neither source maps nor content-hashed asset manifests and never follows `import` graphs; applications needing multi-module bundling must select `bundler = "vite"`.
- **Native Dev Watch Scope**: [`BuildOrchestrator._run_native`](../../../../../src/py/vertebra/build/_orchestrator.py)[^build-orchestrator-py] restricts `BundleDevConfig.watch_dirs` to `[str(self.project_dir / "src")]`. Frontend files in sibling directories (such as `resources/`) or Python route modules require Vite dev mode or `CodegenWatcher` to observe changes.
- **Onefile `zstd` Extra Requirement**: [`OnefileBuilder`](../../../../../src/py/vertebra/build/packaging/onefile.py)[^onefile-py] and [`vtb build`](../../../../../src/py/vertebra/cli/build.py)[^cli-build-py] default to stdlib `zlib` (`b"ZLIB"`, level 9) so single-binary builds work in base installs without compiled compression wheels. Passing `--compression zstd` (`compression="zstd"`) calls `ensure_module("zstandard", package="zstandard", extra="zstandard")` and fails with `MissingDependencyError` when `[zstandard]` is not installed.
- **WASI Preview1 `allow_network=True` Rejection**: [`_require_wasi_support`](../../../../../src/py/vertebra/wasm/__init__.py)[^wasm-init-py] enforces fail-closed capability checks at `WASMPluginHost` construction and, through `_validate_policy_support`, at `register_module` time. Because `wasmtime` WASI preview1 `WasiConfig` omits `inherit_network` (and Python `exports` callbacks have no WASI sandbox), `WASMSandboxPolicy(allow_network=True)` raises `ImproperConfigurationError`.
- **Non-Preemptive `exports` Deadline**: [`WASMPluginHost._invoke_host_export`](../../../../../src/py/vertebra/wasm/__init__.py)[^wasm-init-py] measures a Python `exports` callable with `time.monotonic_ns()` and raises `WASMExecutionError` only after it returns. A callable that never returns blocks the call, the same way Wasmtime epoch interruption cannot preempt time spent inside a host function.
- **Path-Only Preopens**: wasmtime-py `WasiConfig.preopen_dir(path, guest_path, fs_mutable)` takes no directory descriptor and has no no-follow option. [`WASMPluginHost._check_preopen_dir`](../../../../../src/py/vertebra/wasm/__init__.py)[^wasm-init-py] confirms the stored resolved path still resolves to itself and sits inside the host directories immediately before the preopen, which leaves only the interval between that check and wasmtime's own open. Symlinks inside an opened preopen cannot escape it, because Wasmtime resolves guest paths relative to the opened directory.
- **WASI Preview1 Only**: [`WASMPluginHost.register_module`](../../../../../src/py/vertebra/wasm/__init__.py)[^wasm-init-py] links WASI automatically only for imports from `wasi_snapshot_preview1`. Guests built against WASI 0.2 components or the older `wasi_unstable` namespace fail to instantiate with `WASMExecutionError`.
- **`exports` Mode `env_vars` Rejection**: [`_validate_policy_support`](../../../../../src/py/vertebra/wasm/__init__.py)[^wasm-init-py] rejects `WASMSandboxPolicy(env_vars=...)` when a module is registered with Python `exports`, because those callables share the host process environment and have no WASI environment to scope. Wasmtime guests receive the variables through the `WasiConfig.env` setter and see none of the host environment.
- **WebMCP Headless Confirmation Gate**: [`registerWebMCPTools`](../../../../../src/ts/vertebra-client/src/webmcp.ts)[^webmcp-ts] gates tools with `requiresConfirmation: true` through `resolveConfirmation`. Without an explicit `onConfirm: WebMCPConfirmationHandler` or a browser `globalThis.confirm` function, execution fails closed with `WebMCPConfirmationDeclinedError`, an `Error` subclass whose message is `WebMCP tool call '<name>' cancelled: user confirmation declined`.
- **Release Git-Pin Check**: [`release.yaml`](../../../../../.github/workflows/release.yaml)[^release-yaml] runs `validate_release_manifest` before wheel and sdist builds, rejecting any `[tool.uv.sources]` git pin in [`pyproject.toml`](../../../../../pyproject.toml)[^pyproject-toml]. Both `sqlspec` (`>=0.76.2`) and `advanced-alchemy` (`>=1.13.0b5`) resolve from published PyPI specifiers with zero upstream git pins.
- **Slim Core CLI & Server Split Boundary**: [`pyproject.toml`](../../../../../pyproject.toml)[^pyproject-toml] ships only `anyio` and `msgspec` with `vertebra-core` alongside `vertebra/extensions/__init__.py`, `storage_common.py`, framework-free `sqlalchemy`, `sqlspec`, `alchemy`, and `broker` modules, and `[project.entry-points."sqlalchemy.dialects"]`, while excluding `framework/`, `server/`, `cli/`, `supervisor/`, `agent/`, `build/`, `testing/`, `bin/`, `__main__.py`, the eight host/protocol extensions (`apex`, `django`, `fastapi`, `flask`, `grpc`, `litestar`, `starlette`, `web`), and the seven framework-coupled extension files (`alchemy/{native,providers,exceptions}.py`, `sqlspec/{native,store}.py`, `sqlalchemy/store.py`, `broker/plugin.py`). [`src/rs/vertebra-http/pyproject.toml`](../../../../../src/rs/vertebra-http/pyproject.toml)[^server-pyproject-toml] owns those excluded server/host packages plus the `vertebra.agent.host_adapters`, `vertebra.cli.litestar`, `vertebra.cli.plugins`, and `vertebra.server.lifespan_hooks` entry points, and uses `maturin` `bindings = "bin"` (which forbids `[project.scripts]`), so `vtb` routes through [`main_cli`](../../../../../src/py/vertebra/__init__.py)[^vertebra-init-py] and exits `1` with `"The 'vtb' CLI requires 'vertebra-server'. Install it with: pip install vertebra-server"` until `vertebra-server` is installed. Likewise, `vertebra-bundler` verifies its Python orchestrator (`vertebra/build/`) against `vertebra-server` rather than slim `vertebra-core`.
- **`NODE_PATH` Scope Outside `frontend_root`**: `build_node_path_env` in `vertebra.build.executor` prepends `<frontend_root>/node_modules` to `NODE_PATH` for Vite, [`export_static_spa`](../../../../../src/py/vertebra/build/spa.py)[^build-spa-py], `vtb js typecheck`, and `vtb js test` subprocesses, so sources outside `frontend_root` resolve frontend packages there. The native `--target assets` Oxc bundler does not use `NODE_PATH`, so single-entry native transforms do not resolve external packages from `<frontend_root>/node_modules`.
- **Native npm, `tsgo`, QuickJS & SSR Bounds**: [`npm.rs`](../../../../../src/rs/vertebra-bundler/src/npm.rs)[^bundler-npm-rs] rejects invalid package name characters, non-`http`/`https` tarball URLs, downloads over `128 MiB`, and tarballs exceeding `50,000` entries; offline lockfile checks via `verify_lockfile_satisfies` do not refresh non-`latest` dist-tags. [`typecheck.py`](../../../../../src/py/vertebra/build/typecheck.py)[^build-typecheck-py] pins `TSGO_CHECKSUMS` for `DEFAULT_TSGO_VERSION` (`"7.0.0-dev.20250601.1"`) across the six supported platforms (`darwin-arm64`, `darwin-x64`, `linux-x64`, `linux-arm64`, `win32-x64`, `win32-arm64`), and `resolve_tsgo_binary` fails closed with `TypecheckError` for unpinned versions unless callers pass `checksums=...`, `tsgo_bin`, or `VERTEBRA_TSGO_BIN`. [`test_runner.rs`](../../../../../src/rs/vertebra-bundler/src/test_runner.rs)[^bundler-test-runner-rs] recreates the QuickJS runtime and context after timeouts or unsettled jobs, and [`_ipc.py`](../../../../../src/py/vertebra/framework/frontend/ssr/_ipc.py)[^ssr-ipc-py] closes newly spawned child processes if `close()` races with startup.

Related domain capabilities live in [Frontend Bundler, Codegen & Client SDK Domain](bundler-and-client-sdk.md), [Standalone & Onefile Packaging, Wheel Matrix, and PGO Tooling](packaging-and-pgo.md), and [WASM Plugin Host & Browser Bridge](wasm.md).

[^bundler-rs]: `src/rs/vertebra-bundler/src/bundler.rs` — Single-entry Oxc `Bundler.build` implementation.
[^build-orchestrator-py]: `src/py/vertebra/build/_orchestrator.py` — `BuildOrchestrator` native dev `watch_dirs` configuration.
[^onefile-py]: `src/py/vertebra/build/packaging/onefile.py` — `OnefileBuilder` `zlib` default and optional `zstandard` extra.
[^cli-build-py]: `src/py/vertebra/cli/build.py` — `vtb build --compression` option defaulting to `zlib`.
[^wasm-init-py]: `src/py/vertebra/wasm/__init__.py` — `WASMSandboxPolicy` fail-closed `_validate_policy_support` enforcement.
[^webmcp-ts]: `src/ts/vertebra-client/src/webmcp.ts` — WebMCP fail-closed `requiresConfirmation` execution gate.
[^release-yaml]: `.github/workflows/release.yaml` — Release workflow `validate_release_manifest` git-pin blocker.
[^pyproject-toml]: `pyproject.toml` — Root `pyproject.toml` `[tool.uv.sources]` and `[zstandard]` extra.
[^server-pyproject-toml]: `src/rs/vertebra-http/pyproject.toml` — `vertebra-server` maturin `bin` manifest and server package ownership.
[^vertebra-init-py]: `src/py/vertebra/__init__.py` — `main_cli` `vtb` fail-loud guard when `vertebra-server` is not installed.
[^bundler-npm-rs]: `src/rs/vertebra-bundler/src/npm.rs` — Native npm tarball bounds, atomic staging extraction, and `verify_lockfile_satisfies`.
[^bundler-test-runner-rs]: `src/rs/vertebra-bundler/src/test_runner.rs` — Embedded Oxc transform diagnostics and QuickJS runtime/context reset.
[^build-typecheck-py]: `src/py/vertebra/build/typecheck.py` — Managed `tsgo` checksum table pinning `DEFAULT_TSGO_VERSION` (fail-closed for unpinned versions).
[^ssr-ipc-py]: `src/py/vertebra/framework/frontend/ssr/_ipc.py` — `StdioIPCTransport` correlation ID validation, deadlines, and shutdown synchronization.
[^inertia-redirects-py]: `src/py/vertebra/framework/frontend/inertia/_redirects.py` — Inertia redirect header percent-encoding for non-ASCII locations.
[^build-spa-py]: `src/py/vertebra/build/spa.py` — `export_static_spa` Bun subprocess `NODE_PATH` environment from `frontend_root`.
[^codegen-ts-py]: `src/py/vertebra/build/codegen/typescript.py` — `toRoute()` specificity ranking (static, parameterized, catch-all).
