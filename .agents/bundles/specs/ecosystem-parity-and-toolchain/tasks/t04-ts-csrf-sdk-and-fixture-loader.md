---
okf_version: "0.2"
kind: task
flow_id: ecosystem-parity-and-toolchain
task_id: t04
title: TypeScript SDK CSRF Helpers and Framework-Neutral Async JSON/YAML Fixture Loader
state: completed
commit: 5ef5e034
---

# t04: TypeScript SDK CSRF Helpers and Framework-Neutral Async JSON/YAML Fixture Loader

## Read List

- `src/ts/vertebra-client/{package.json,tsup.config.ts,src/index.ts,src/htmx/index.ts,tests/htmx.test.ts}`
- `src/py/vertebra/testing/__init__.py`

## Scope

1. **TypeScript SDK CSRF helpers (`@vertebra/client/csrf`)**: Add `src/ts/vertebra-client/src/csrf.ts` exporting `DEFAULT_CSRF_COOKIE_NAME`, `DEFAULT_CSRF_HEADER_NAME`, `CSRF_SAFE_METHODS`, `getCsrfToken`, `isTrustedOrigin`, `csrfFetch`, and `createCsrfFetch` with strict same-origin / `trustedOrigins` enforcement (never leaking CSRF tokens cross-origin). Re-export from `src/index.ts`, expose `./csrf` in `package.json` and `tsup.config.ts`, and wire opt-outable auto-CSRF header injection into `src/htmx/index.ts`.
2. **Framework-neutral sync/async JSON/JSONL/YAML fixture loader (`#277`)**: Add `src/py/vertebra/testing/fixtures.py` exporting `FixtureError`, `FixtureFormat`, `open_fixture_sync`, `open_fixture_async`, `open_fixture`, `load_fixture`, and `load_fixture_async` with `.json` > `.jsonl` > `.yaml` > `.yml` priority, `yaml.safe_load`, `msgspec.json.decode`/`msgspec.convert`, `anyio.to_thread.run_sync`, and strict path/symlink confinement. Re-export from `src/py/vertebra/testing/__init__.py`.

## Verification

- `gmake lint-ts && gmake ts-test`
- `uv run --no-sync pytest src/py/tests/unit/testing/test_fixtures.py -q`
