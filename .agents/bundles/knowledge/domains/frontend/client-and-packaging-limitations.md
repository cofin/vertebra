---
type: Concept
title: "Client, Bundler, WASM, and Packaging Limitations"
description: "Operational boundaries across native _bundler multi-file bundling, OnefileBuilder optional vacpack dependency, WASI preview1 and 0.2 Component Model enforcement, WASMClient owned-v1 ABI, fail-closed WebMCP confirmation, @vertebra/client exports, slim vertebra-core/vertebra-server packaging, and release.yaml git source pin blocks."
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
    at: "2026-12-23T01:38:00Z"
    commit: "ff41021a5"
  - by: agent:flow-executor
    at: "2026-12-21T03:45:00Z"
    commit: "3bed344b"
  - by: agent:executor
    at: "2026-12-20T20:55:00Z"
    commit: "712f80c60"
  - by: agent:executor
    at: "2026-12-19T18:45:00Z"
    commit: "48cc1425"
  - by: agent:bb-executor
    at: "2026-12-17T23:15:00Z"
    commit: cd553e2a4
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
    resource: repo:src/rs/vertebra-bundler/src/bundler.rs::Bundler
    title: "Multi-file Oxc Bundler.build implementation"
  - id: bundler-resolver-rs
    resource: repo:src/rs/vertebra-bundler/src/resolver/mod.rs::ModuleResolver
    title: "ModuleResolver relative, alias, tsconfig, and node_modules graph resolution"
  - id: bundler-linker-rs
    resource: repo:src/rs/vertebra-bundler/src/linker/mod.rs::link_module_graph
    title: "ESM/CJS/JSON module-graph linker and combined source map generator"
  - id: build-orchestrator-py
    resource: repo:src/py/vertebra/build/_orchestrator.py
    title: "BuildOrchestrator native dev watch_dirs configuration"
  - id: onefile-py
    resource: repo:src/py/vertebra/build/packaging/onefile.py
    title: "OnefileBuilder lazy vacpack dependency guard via vertebra-server[pack]"
  - id: cli-build-py
    resource: repo:src/py/vertebra/cli/build.py
    title: "vtb build onefile, archive, signing, and offline flags"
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
    title: "Root pyproject.toml slim vertebra-core dependencies, companion-only extras, and [tool.uv.sources]"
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
  - id: wasm-ts
    resource: repo:src/ts/vertebra-client/src/wasm.ts::WASMClient
    title: "WASMClient borrowed and owned-v1 copy-before-free linear memory ABI"
  - id: client-pkg-json
    resource: repo:src/ts/vertebra-client/package.json
    title: "@vertebra/client 26 ESM subpath exports and optional peer dependencies"
  - id: vtb-rs
    resource: repo:src/rs/vertebra-http/src/bin/vtb.rs
    title: "Pure-std vtb launcher binary shipped in vertebra-server .data/scripts/"
  - id: osv-scanner-toml
    resource: repo:.github/osv-scanner.toml
    title: "Time-bounded OSV scanner advisory ignores for transitive dev/upstream dependencies"
---

# Client, Bundler, WASM, and Packaging Limitations

<!-- truth: start -->
- `vertebra.build._native` (`Bundler.build`) resolves relative, `tsconfig.json` `paths`/`baseUrl`, explicit `aliases`, and `node_modules` ESM/CJS/JSON graphs through `ModuleResolver` and `link_module_graph`, emits combined `.js.map` source maps, and writes `AssetManifest`-compatible `manifest.json` files; each configured entry still produces a standalone bundle (no cross-entry shared vendor chunks), and dynamic non-literal `require(expr)` or `import(expr)` specifiers are not resolved at bundle time [^bundler-rs] [^bundler-resolver-rs] [^bundler-linker-rs].
- `BuildOrchestrator._run_native(dev=True)` scopes `BundleDevConfig.watch_dirs` to `frontend_root/src`, entry parent directories, `html_template` parent when set, and `frontend_root/public` when `frontend_prefix` is set (defaulting to `frontend_root/src` if none exist), so changes in other sibling directories or Python modules do not trigger native bundler rebuilds directly [^build-orchestrator-py].
- `OnefileBuilder` and `vtb build --onefile|--tauri-sidecar|--archive|--prefetch` resolve `vacpack>=0.3.0` lazily via `ensure_module("vacpack", package="vertebra-server[pack]", extra="pack")` and raise `MissingDependencyError` unless the `pack` extra is installed (`StandaloneBuilder.build()` and `--standalone` alone remain free of `vacpack`). Host-only platform wheels require `vtb build --prefetch`, `OnefileBuilder.download(..., runtimes=...)`, or `--cache-dir` for offline cross-target builds; `python_size="minimal"` must retain `libpython` (`readelf`/`otool`) or `python3XX[t].dll` (Windows) when `bin/vertebra-server` links against it; macOS universal (`darwin-universal` / `macos-universal`) requires onefile project-dir mode with explicit `--entry-kind` (`server` or `command`) and rejects `--standalone`, `--archive`, `--runtime-archive`, `--server-binary`, and custom launchers; Node.js `26.15.1` covers 7 targets including `linux-x64-musl` (`linux-arm64-musl` has no upstream Node.js tarball); and macOS `--sign-mode sign` (Hardened Runtime) warns when `com.apple.security.cs.allow-jit` entitlements are omitted for bundled `bun`, `node`, or `wasmtime` [^onefile-py] [^cli-build-py] [^pyproject-toml].
- `_validate_policy_support` raises `ImproperConfigurationError` for `WASMSandboxPolicy(allow_network=True)` in `exports` mode, for WASI preview1 modules on `wasmtime` runtimes lacking `WasiConfig.inherit_network`, `Linker.define_wasi`, or `Store.set_wasi`, and for Component Model guests importing `wasi:sockets/*` when `WasiConfig.inherit_network` is absent or importing `wasi:http/*` when `wasmtime.component` `add_wasi_http`/`set_wasi_http` is absent [^wasm-init-py].
- `WASMPluginHost._check_preopen_dir` re-resolves each preopen directory before `WasiConfig.preopen_dir`, which mounts each directory at `/preopen/{index}` read-only by default unless `WASMSandboxPolicy(allow_preopen_write=True)` is explicitly opted in; wasmtime-py opens preopens by path only, so a symlink swapped between that check and wasmtime opening the directory is not caught [^wasm-init-py].
- Automatic WASI linking covers `wasi_snapshot_preview1` core modules and WASI 0.2 Component Model guests (`WASM_COMPONENT_MAGIC_HEADER`, `add_wasip2`, and `add_wasi_http` when `allow_network=True`), while `wasi_unstable` imports are not linked; live WASI 0.2 HTTP/preview2 linking paths are currently exercised with fake component runtimes when the installed `wasmtime` wheel omits those hooks [^wasm-init-py].
- The `exports`-mode `epoch_timeout_ms` deadline is checked when a Python callable returns, so it never preempts a callable that does not return [^wasm-init-py].
- `WASMSandboxPolicy(env_vars=...)` raises `ImproperConfigurationError` when a module is registered with Python `exports`, which run in-process without a WASI environment; Wasmtime guests receive exactly those variables [^wasm-init-py].
- `registerWebMCPTools` fails closed for tools marked `requiresConfirmation: true`: when `onConfirm` is omitted and `globalThis.confirm` is unavailable (headless, SSR, or worker environments), `execute` throws `WebMCPConfirmationDeclinedError` instead of invoking the tool [^webmcp-ts].
- `.github/workflows/release.yaml` `validate_release_manifest` blocks `build_wheels` and `build_sdist` if `[tool.uv.sources]` in `pyproject.toml` contains any `git`, `rev`, `branch`, or `tag` source pins; `pyproject.toml` currently references only local workspace wheel paths alongside PyPI version specifiers (`sqlspec>=0.77.0`, `vacpack>=0.3.0`, `advanced-alchemy>=1.13.0b5`) [^release-yaml] [^pyproject-toml].
- `vertebra-bundler` npm resolution enforces `http`/`https` tarball URLs, a `128 MiB` chunked download cap, bounded gzip streams, `50,000` archive entries, atomic staging-directory extraction, and `(source, dep_name)` semver constraints with `checked_add(1)` upper bounds; `verify_lockfile_satisfies` validates semver ranges and does not re-resolve non-`latest` dist-tags offline [^bundler-npm-rs].
- `TSGO_CHECKSUMS` pins SHA-256 digests only for `DEFAULT_TSGO_VERSION` (`7.0.0-dev.20250601.1`) across the six supported platforms; unpinned versions or platforms fail closed with `TypecheckError` unless an explicit `checksums` override, `tsgo_bin`, or `VERTEBRA_TSGO_BIN` is supplied [^build-typecheck-py].
- Oxc transform diagnostics are checked through `transform_result.diagnostics` in both `bundler.rs` and `test_runner.rs`; `test_runner.rs` propagates bail on file-read, transpile, or init errors and recreates the QuickJS runtime and context on timeout, unsettled promises, or pending jobs [^bundler-rs] [^bundler-test-runner-rs].
- `StdioIPCTransport` copies outgoing payloads before assigning integer `id`, rejects non-`int` response IDs (`type(req_id) is not int`), bounds write-lock acquisition and `stdin.drain()` by deadline, reads `stderr` in `4096`-byte chunks, and synchronizes post-spawn `self._closed` with `close()` [^ssr-ipc-py].
- Inertia redirect headers percent-encode non-ASCII locations, and TypeScript `toRoute()` codegen ranks static routes ahead of parameterized routes ahead of catch-all routes [^inertia-redirects-py] [^codegen-ts-py].
- `WASMClient` (`@vertebra/client/wasm`) defaults to `memoryAbi: "borrowed"` (allocates input, copies output, and does not call guest `free()`); `memoryAbi: "owned-v1"` requires exported `memory`, `alloc(size)`, and `free(ptr, size)`, copies output bytes before freeing distinct guest allocations in `finally`, permits exact-prefix in-place aliasing (`outPtr === inPtr && outLen <= inLen`), and rejects partial input/output overlap or out-of-bounds ranges with `RangeError` [^wasm-ts].
- `@vertebra/client` publishes 26 ESM exports (`.` root plus 25 subpaths: `./csrf`, `./vite`, `./react`, `./vue`, `./svelte`, `./angular`, `./htmx`, `./store`, `./hmr`, `./sse`, `./websocket`, `./wasm`, `./arrow`, `./live`, `./apex`, `./telemetry`, `./router`, `./webmcp`, `./agent`, `./agent/mcp`, `./agent/a2a`, `./agent/a2ui`, `./agent/stream`, `./agent/workflow`, `./agent/acp`) with optional framework/bundler peer dependencies (`react`, `vue`, `svelte`, `@angular/core`, `vite`) [^client-pkg-json].
- Slim `vertebra-core` declares only `msgspec>=0.23.0` as a runtime dependency and optional extras (`server`, `pack`, plus 16 companion distributions), with no console scripts. `vertebra-server` depends on `vertebra-core==<version>` and `click>=8.1` (no `rich`, `rich-click`, or `pyyaml` runtime dependencies), ships the pure-`std` `vtb` launcher binary (`src/rs/vertebra-http/src/bin/vtb.rs`, zero `libpython` linkage, invoking sibling `python`/`python3`/`python.exe -m vertebra`) alongside `vertebra-server` in `.data/scripts/` because Maturin rejects `[project.scripts]` with `bindings = "bin"`, mirrors `pack` and all 16 companion extras, and owns `vertebra/cli/**`, `framework`, `server`, `supervisor`, `agent`, `build`, `testing`, `__main__.py`, the eight host/protocol extensions (`apex`, `django`, `fastapi`, `flask`, `grpc`, `litestar`, `starlette`, `web`), and eight framework-coupled extension files (`session_helpers.py`, `alchemy/{native,providers,exceptions}.py`, `sqlspec/{native,store}.py`, `sqlalchemy/store.py`, `broker/plugin.py`) [^pyproject-toml] [^server-pyproject-toml] [^vertebra-init-py] [^vtb-rs].
- `.github/osv-scanner.toml` temporarily ignores two transitive upstream advisories until `2027-03-31`: `GHSA-rr9w-vmjp-9cg9` (`pillow 13.0.0`, dev-only via `fastembed 0.10.1`) and `RUSTSEC-2026-0543` (`chrono 0.4.46`, unmaintained via `arrow-array` and `object_store`). In `src/rs/Cargo.lock`, `smallvec 2.0.0` is pulled transitively by `oxc_* 0.165.1` while the workspace stays on `smallvec = "1.16"`, and `fallible-iterator` remains pinned at `"=0.2.0"` [^osv-scanner-toml].
<!-- truth: end -->

## Operational Boundaries

- **Native Multi-File Bundler Boundaries**: [`Bundler.build`](../../../../../src/rs/vertebra-bundler/src/bundler.rs)[^bundler-rs] resolves relative imports, `tsconfig.json` `paths`/`baseUrl`, explicit `BundleConfig.aliases`, and `node_modules` ESM/CJS/JSON graphs through [`ModuleResolver`](../../../../../src/rs/vertebra-bundler/src/resolver/mod.rs)[^bundler-resolver-rs] and [`link_module_graph`](../../../../../src/rs/vertebra-bundler/src/linker/mod.rs)[^bundler-linker-rs], emits combined `.js.map` source maps when `sourcemap=True`, and writes `AssetManifest`-compatible `manifest.json` with SHA-256 `integrity` digests when `manifest=True`. Remaining limits: each configured entry emits a standalone bundle without cross-entry shared vendor chunks, and only static string-literal `import(...)` and CJS `require("...")` specifiers are resolved (dynamic runtime `require(expr)` or `import(expr)` calls are not bundled); applications needing code-split shared vendor chunks or Vite plugin pipelines can select `bundler = "vite"`.
- **Native Dev Watch Scope**: [`BuildOrchestrator._run_native`](../../../../../src/py/vertebra/build/_orchestrator.py)[^build-orchestrator-py] populates `BundleDevConfig.watch_dirs` from `frontend_root/src`, resolved entry parent directories, the `html_template` parent directory when configured, and `frontend_root/public` when `frontend_prefix` is set (falling back to `[frontend_root/src]`). Frontend files in other sibling directories (such as `resources/`) or Python route modules require Vite dev mode or `CodegenWatcher` to observe changes.
- **Onefile Optional `vacpack` Requirement**: [`OnefileBuilder`](../../../../../src/py/vertebra/build/packaging/onefile.py)[^onefile-py] and [`vtb build`](../../../../../src/py/vertebra/cli/build.py)[^cli-build-py] resolve `vacpack>=0.3.0` lazily via `ensure_module("vacpack", package="vertebra-server[pack]", extra="pack")` when `--onefile`, `--tauri-sidecar`, `--archive`, or `--prefetch` is requested, raising `MissingDependencyError` unless `vertebra-server[pack]` is installed. `StandaloneBuilder.build()` (`--standalone` alone and `--target backend`) never imports `vacpack`. Because published wheels only bundle host-platform launchers/helpers, offline cross-target builds require prefetching via `vtb build --prefetch` / `OnefileBuilder.download(..., runtimes=...)` or pointing `--cache-dir` at a pre-populated cache. When `python_size="minimal"` is selected, `libpython` must remain in `python/lib/` (or `python3XX[t].dll` in `python/` on Windows) whenever `bin/vertebra-server` is staged (`PackagingPlugin` fails the build otherwise via `readelf` on Linux, `otool` on macOS, or the PE DLL check on Windows). Universal macOS targets (`darwin-universal`, `macos-universal`, `universal-apple-darwin`, `universal2-apple-darwin`) build combined FAT Mach-O binaries from `project_dir` via `vacpack.Packer` without `lipo`, require explicit `entry_kind` (`"server"` or `"command"`), and reject `--standalone`, `--archive`, `--runtime-archive`, `--server-binary`, `dist_dir`, and `custom_launcher`. `vacpack 0.3.0` pins Node.js `26.15.1` across 7 targets including `linux-x64-musl`, leaving `linux-arm64-musl` unsupported upstream. On macOS cross-builds without `otool`/`install_name_tool`, `PackagingPlugin` warns that pre-`LC_RPATH` binaries need relocation on macOS before Hardened Runtime signing, and `vacpack` warns when `--sign-mode sign` runs without an entitlements plist while `bun`, `node`, or `wasmtime` is staged.
- **WASI Network Enforcement & `wasi:sockets` Gap**: [`_require_wasi_support`](../../../../../src/py/vertebra/wasm/__init__.py)[^wasm-init-py] enforces fail-closed capability checks at `WASMPluginHost` construction and, through `_validate_policy_support`, at `register_module` time. Python `exports` callbacks have no WASI sandbox and always reject `allow_network=True`. For WASI preview1 modules and Component Model guests importing `wasi:sockets/*`, `wasmtime` runtimes lacking `WasiConfig.inherit_network` raise `ImproperConfigurationError`. Component Model guests importing `wasi:http/*` or `wasi:sockets/*` are also rejected when `allow_network=False`.
- **Non-Preemptive `exports` Deadline**: [`WASMPluginHost._invoke_host_export`](../../../../../src/py/vertebra/wasm/__init__.py)[^wasm-init-py] measures a Python `exports` callable with `time.monotonic_ns()` and raises `WASMExecutionError` only after it returns. A callable that never returns blocks the call, the same way Wasmtime epoch interruption cannot preempt time spent inside a host function.
- **Path-Only Preopens**: wasmtime-py `WasiConfig.preopen_dir(path, guest_path, fs_mutable)` takes no directory descriptor and has no no-follow option; Vertebra mounts each preopen at `/preopen/{index}` read-only by default (`allow_preopen_write=False`). [`WASMPluginHost._check_preopen_dir`](../../../../../src/py/vertebra/wasm/__init__.py)[^wasm-init-py] confirms the stored resolved path still resolves to itself and sits inside the host directories immediately before the preopen, which leaves only the interval between that check and wasmtime's own open. Symlinks inside an opened preopen cannot escape it, because Wasmtime resolves guest paths relative to the opened directory.
- **WASI 0.1 & 0.2 Component Model Linking**: [`WASMPluginHost.register_module`](../../../../../src/py/vertebra/wasm/__init__.py)[^wasm-init-py] links core modules importing `wasi_snapshot_preview1` via `Linker.define_wasi()` and Component Model binaries (`WASM_COMPONENT_MAGIC_HEADER`, `\x00asm\x0d\x00\x01\x00`) via `wasmtime.component.Linker.add_wasip2()` and, when `allow_network=True`, `add_wasi_http()`. Legacy `wasi_unstable` imports remain unlinked and fail instantiation with `WASMExecutionError`, and Component Model guests require `Component.type.imports` introspection. End-to-end `add_wasip2` and `add_wasi_http` linking against live WASI 0.2 guest fixtures depends on a `wasmtime` runtime exposing those hooks; unit tests currently verify real component compilation/execution alongside fake component runtimes for WASI 0.2/HTTP hook wiring.
- **`exports` Mode `env_vars` Rejection**: [`_validate_policy_support`](../../../../../src/py/vertebra/wasm/__init__.py)[^wasm-init-py] rejects `WASMSandboxPolicy(env_vars=...)` when a module is registered with Python `exports`, because those callables share the host process environment and have no WASI environment to scope. Wasmtime guests receive the variables through the `WasiConfig.env` setter and see none of the host environment.
- **WebMCP Headless Confirmation Gate**: [`registerWebMCPTools`](../../../../../src/ts/vertebra-client/src/webmcp.ts)[^webmcp-ts] gates tools with `requiresConfirmation: true` through `resolveConfirmation`. Without an explicit `onConfirm: WebMCPConfirmationHandler` or a browser `globalThis.confirm` function, execution fails closed with `WebMCPConfirmationDeclinedError`, an `Error` subclass whose message is `WebMCP tool call '<name>' cancelled: user confirmation declined`.
- **Release Git-Pin Check**: [`release.yaml`](../../../../../.github/workflows/release.yaml)[^release-yaml] runs `validate_release_manifest` before wheel and sdist builds, rejecting any `[tool.uv.sources]` git pin in [`pyproject.toml`](../../../../../pyproject.toml)[^pyproject-toml]. `sqlspec` (`>=0.77.0`), `vacpack` (`>=0.3.0`), and `advanced-alchemy` (`>=1.13.0b5`) resolve from published PyPI specifiers with zero upstream git pins.
- **`WASMClient` `owned-v1` Copy-Before-Free & Client Subpath Exports**: [`WASMClient`](../../../../../src/ts/vertebra-client/src/wasm.ts)[^wasm-ts] (`@vertebra/client/wasm`) enforces `maxMemoryPages` (default `256`, `16 MiB`) across imported and exported `WebAssembly.Memory` instances. Its default `"borrowed"` ABI allocates input, copies output bytes, and does not call guest `free()`; opting into `memoryAbi: "owned-v1"` requires exported `memory`, `alloc(size)`, and `free(ptr, size)`, slices output bytes out of linear memory before calling `free(outPtr, outLen)` and `free(inPtr, inLen)` in `finally`, frees once on exact-prefix in-place aliasing (`outPtr === inPtr && outLen <= inLen`), and throws `RangeError` on partial input/output overlap or out-of-bounds ranges. [`package.json`](../../../../../src/ts/vertebra-client/package.json)[^client-pkg-json] exposes 26 ESM exports (`.` root plus 25 subpaths: `./csrf`, `./vite`, `./react`, `./vue`, `./svelte`, `./angular`, `./htmx`, `./store`, `./hmr`, `./sse`, `./websocket`, `./wasm`, `./arrow`, `./live`, `./apex`, `./telemetry`, `./router`, `./webmcp`, `./agent`, `./agent/mcp`, `./agent/a2a`, `./agent/a2ui`, `./agent/stream`, `./agent/workflow`, `./agent/acp`) with optional peer dependencies for framework and Vite integrations.
- **Slim Core CLI & Server Split Boundary**: [`pyproject.toml`](../../../../../pyproject.toml)[^pyproject-toml] keeps `vertebra-core` slim with only `msgspec>=0.23.0` as a runtime dependency and optional extras (`server`, `pack`, plus 16 companion packages; no `[zstandard]` or `[cli]` extras, and no console script), shipping `vertebra/extensions/__init__.py`, `storage_common.py`, framework-free `sqlalchemy`, `sqlspec`, `alchemy`, and `broker` modules, and `[project.entry-points."sqlalchemy.dialects"]`, while excluding `framework/`, `server/`, `cli/`, `supervisor/`, `agent/`, `build/`, `testing/`, `bin/`, `__main__.py`, the eight host/protocol extensions (`apex`, `django`, `fastapi`, `flask`, `grpc`, `litestar`, `starlette`, `web`), and the eight framework-coupled extension files (`session_helpers.py`, `alchemy/{native,providers,exceptions}.py`, `sqlspec/{native,store}.py`, `sqlalchemy/store.py`, `broker/plugin.py`). [`src/rs/vertebra-http/pyproject.toml`](../../../../../src/rs/vertebra-http/pyproject.toml)[^server-pyproject-toml] depends on `vertebra-core==<version>` and `click>=8.1` (zero `rich`, `rich-click`, or `pyyaml` runtime dependencies), ships the pure-`std` `vtb` launcher binary ([`vtb.rs`](../../../../../src/rs/vertebra-http/src/bin/vtb.rs)[^vtb-rs]) alongside `vertebra-server` in `.data/scripts/` because Maturin rejects `[project.scripts]` with `bindings = "bin"`, mirrors `pack` plus the 16 companion extras, owns `vertebra/cli/**` and those excluded server/host packages plus the `vertebra.agent.host_adapters`, `vertebra.cli.litestar`, `vertebra.cli.plugins`, `vertebra.server.lifespan_hooks`, and `vacpack.plugins` entry points. Likewise, `vertebra-bundler` verifies its Python orchestrator (`vertebra/build/`) against `vertebra-server` rather than slim `vertebra-core`. When third-party `rich-click` is present in an environment, Click `MultiCommand` deprecation warnings originate in `rich_click/patch.py:321` rather than Vertebra.
- **`NODE_PATH` Scope Outside `frontend_root`**: `build_node_path_env` in `vertebra.build.executor` prepends `<frontend_root>/node_modules` to `NODE_PATH` for Vite, [`export_static_spa`](../../../../../src/py/vertebra/build/spa.py)[^build-spa-py], `vtb js typecheck`, and `vtb js test` subprocesses, so sources outside `frontend_root` resolve frontend packages there. The native `--target assets` Oxc bundler does not use `NODE_PATH`; instead, `BuildOrchestrator._run_native` sets `BundleConfig.project_root` to `frontend_root` so [`ModuleResolver`](../../../../../src/rs/vertebra-bundler/src/resolver/mod.rs)[^bundler-resolver-rs] resolves `<frontend_root>/node_modules` directly.
- **Native npm, `tsgo`, QuickJS & SSR Bounds**: [`npm.rs`](../../../../../src/rs/vertebra-bundler/src/npm.rs)[^bundler-npm-rs] rejects invalid package name characters, non-`http`/`https` tarball URLs, downloads over `128 MiB`, and tarballs exceeding `50,000` entries; offline lockfile checks via `verify_lockfile_satisfies` do not refresh non-`latest` dist-tags. Loopback `npm::tests` in `vertebra-bundler` require `NO_PROXY=127.0.0.1,localhost` when `HTTP_PROXY` or `http_proxy` is set in the environment. [`typecheck.py`](../../../../../src/py/vertebra/build/typecheck.py)[^build-typecheck-py] pins `TSGO_CHECKSUMS` for `DEFAULT_TSGO_VERSION` (`"7.0.0-dev.20250601.1"`) across the six supported platforms (`darwin-arm64`, `darwin-x64`, `linux-x64`, `linux-arm64`, `win32-x64`, `win32-arm64`), and `resolve_tsgo_binary` fails closed with `TypecheckError` for unpinned versions unless callers pass `checksums=...`, `tsgo_bin`, or `VERTEBRA_TSGO_BIN`. [`test_runner.rs`](../../../../../src/rs/vertebra-bundler/src/test_runner.rs)[^bundler-test-runner-rs] recreates the QuickJS runtime and context after timeouts or unsettled jobs, and [`_ipc.py`](../../../../../src/py/vertebra/framework/frontend/ssr/_ipc.py)[^ssr-ipc-py] closes newly spawned child processes if `close()` races with startup.

Related domain capabilities live in [Frontend Bundler, Codegen & Client SDK Domain](bundler-and-client-sdk.md), [Standalone & Onefile Packaging, Wheel Matrix, and PGO Tooling](packaging-and-pgo.md), and [WASM Plugin Host & Browser Bridge](wasm.md).

[^bundler-rs]: `src/rs/vertebra-bundler/src/bundler.rs::Bundler` — Multi-file Oxc `Bundler.build` implementation.
[^bundler-resolver-rs]: `src/rs/vertebra-bundler/src/resolver/mod.rs::ModuleResolver` — Relative, alias, `tsconfig.json`, and `node_modules` graph resolution.
[^bundler-linker-rs]: `src/rs/vertebra-bundler/src/linker/mod.rs::link_module_graph` — ESM/CJS/JSON module-graph linker and combined source map generator.
[^build-orchestrator-py]: `src/py/vertebra/build/_orchestrator.py` — `BuildOrchestrator` native dev `watch_dirs` configuration.
[^onefile-py]: `src/py/vertebra/build/packaging/onefile.py` — `OnefileBuilder` lazy `vacpack` dependency guard via `vertebra-server[pack]`.
[^cli-build-py]: `src/py/vertebra/cli/build.py` — `vtb build` onefile, archive, signing, and offline flags.
[^wasm-init-py]: `src/py/vertebra/wasm/__init__.py` — `WASMSandboxPolicy` fail-closed `_validate_policy_support` enforcement.
[^webmcp-ts]: `src/ts/vertebra-client/src/webmcp.ts` — WebMCP fail-closed `requiresConfirmation` execution gate.
[^release-yaml]: `.github/workflows/release.yaml` — Release workflow `validate_release_manifest` git-pin blocker.
[^pyproject-toml]: `pyproject.toml` — Root `pyproject.toml` slim `vertebra-core` dependencies, companion-only extras, and `[tool.uv.sources]`.
[^server-pyproject-toml]: `src/rs/vertebra-http/pyproject.toml` — `vertebra-server` maturin `bin` manifest and server package ownership.
[^vertebra-init-py]: `src/py/vertebra/__init__.py` — `main_cli` `vtb` fail-loud guard when `vertebra-server` is not installed.
[^bundler-npm-rs]: `src/rs/vertebra-bundler/src/npm.rs` — Native npm tarball bounds, atomic staging extraction, and `verify_lockfile_satisfies`.
[^bundler-test-runner-rs]: `src/rs/vertebra-bundler/src/test_runner.rs` — Embedded Oxc transform diagnostics and QuickJS runtime/context reset.
[^build-typecheck-py]: `src/py/vertebra/build/typecheck.py` — Managed `tsgo` checksum table pinning `DEFAULT_TSGO_VERSION` (fail-closed for unpinned versions).
[^ssr-ipc-py]: `src/py/vertebra/framework/frontend/ssr/_ipc.py` — `StdioIPCTransport` correlation ID validation, deadlines, and shutdown synchronization.
[^inertia-redirects-py]: `src/py/vertebra/framework/frontend/inertia/_redirects.py` — Inertia redirect header percent-encoding for non-ASCII locations.
[^build-spa-py]: `src/py/vertebra/build/spa.py` — `export_static_spa` Bun subprocess `NODE_PATH` environment from `frontend_root`.
[^codegen-ts-py]: `src/py/vertebra/build/codegen/typescript.py` — `toRoute()` specificity ranking (static, parameterized, catch-all).
[^wasm-ts]: `src/ts/vertebra-client/src/wasm.ts::WASMClient` — `WASMClient` `borrowed` and `owned-v1` copy-before-free linear memory ABI.
[^client-pkg-json]: `src/ts/vertebra-client/package.json` — `@vertebra/client` 26 ESM subpath exports and optional peer dependencies.
[^vtb-rs]: `src/rs/vertebra-http/src/bin/vtb.rs` — Pure-`std` `vtb` launcher binary shipped alongside `vertebra-server` in `.data/scripts/`.
[^osv-scanner-toml]: `.github/osv-scanner.toml` — Time-bounded OSV scanner ignores (`GHSA-rr9w-vmjp-9cg9`, `RUSTSEC-2026-0543`) until `2027-03-31`.
