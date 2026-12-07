---
okf_version: "0.2"
kind: task
flow_id: ecosystem-parity-and-toolchain
task_id: t01
title: Rust vertebra-bundler Multi-Entry Service Worker, Native npm Resolver/Lockfile, and Oxc+QuickJS JS Test Runner
state: completed
commit: 3d80b4c8
---

# t01: Rust `vertebra-bundler` Multi-Entry Service Worker, Native npm Resolver/Lockfile, and Oxc+QuickJS JS Test Runner

## Read List

- `src/rs/Cargo.toml`
- `src/rs/vertebra-bundler/Cargo.toml`
- `src/rs/vertebra-bundler/src/{lib.rs,config.rs,bundler.rs,errors.rs,ssr.rs}`
- `src/py/vertebra/_bundler.pyi`
- `src/py/vertebra/build/_bundler.py`

## Scope

1. **Multi-entry & `service-worker` target (`#256`)**: Add `BundleEntrySpec(entry, target="browser", output_name=None, hash=False)` and `BundleConfig.entries`, plus `BundleOutput.target`. Emit deterministic unhashed service-worker outputs without HMR injection and fail loudly on invalid targets or colliding output paths.
2. **Native npm resolver, cache & lockfile (`#255`)**: Add `src/rs/vertebra-bundler/src/npm.rs` with `reqwest` packument resolution (under `py.detach`), semver range matching (`semver` + `tar`), `vertebra-js.lock` v1 read/write, `package-lock.json` v2/v3 & `bun.lock` JSONC reader, mandatory SHA-512 SRI verification, path-traversal-safe tarball unpacking, offline cache, `--frozen` / `--offline` enforcement, and PyO3 `NpmInstallConfig`, `NpmResolvedPackage`, `NpmInstallResult`, `install_npm_packages`, `read_js_lockfile`.
3. **Embedded Oxc + QuickJS JS test runner (`#257`)**: Add `src/rs/vertebra-bundler/src/test_runner.rs` stripping TS/TSX via Oxc, resolving relative imports & `@vertebra/client` aliases inside isolated QuickJS `Runtime`/`Context` per file across `std::thread::scope` threads under `py.detach`, injecting `describe`/`it`/`test`/`beforeAll`/`afterAll`/`beforeEach`/`afterEach`/`expect`/`.not`/`.resolves`/`.rejects`/`mock.fn()`, draining async Promises with per-test interrupt timeouts, and exposing `JsTestCaseResult`, `JsTestFileResult`, `JsTestReport`, `run_js_tests`.
4. Update `src/py/vertebra/_bundler.pyi` and `src/py/vertebra/build/_bundler.py` for full `stubtest` parity.

## Verification

- `gmake dev-ext EXT=bundler`
- `cargo test --manifest-path src/rs/Cargo.toml -p vertebra-bundler`
- `cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-bundler --all-targets -- -D warnings`
- `uv run --no-sync python -m mypy.stubtest vertebra._bundler`
