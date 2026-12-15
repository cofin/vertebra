---
type: Decision
title: "ADR-003: PyPI vertebra-core Distribution and Wheel-Bundled TypeScript Client"
description: "Architectural decision to publish the PyPI distribution as vertebra-core while preserving the vertebra Python namespace and bundling @vertebra/client inside the wheel."
status: stable
tags:
  - decisions
  - adr
  - packaging
  - pypi
  - typescript
  - importmap
generated:
  by: flow/0.26.0
  at: "2026-11-04T04:33:00Z"
verified:
  - by: agent:coordinator
    at: "2026-12-08T02:36:00Z"
    commit: 8be11953
  - by: agent:flow-setup
    at: "2026-11-27T22:10:00Z"
    commit: f3b624a2
  - by: agent:flow-setup
    at: "2026-11-07T03:55:00Z"
    commit: 067fa901
  - by: agent:flow-setup
    at: "2026-11-04T04:33:00Z"
    commit: f741701
sources:
  - id: src-pyproject-toml
    resource: repo:pyproject.toml
    title: "Python package metadata, dependencies, and tool configuration"
  - id: src-package-json
    resource: repo:src/ts/vertebra-client/package.json
    title: "TypeScript package manifest (src/ts/vertebra-client/package.json)"
  - id: src-tsup-config-ts
    resource: repo:src/ts/vertebra-client/tsup.config.ts
    title: "TypeScript client module (src/ts/vertebra-client/tsup.config.ts)"
  - id: src-sync-bundle-mjs
    resource: repo:src/ts/vertebra-client/scripts/sync-bundle.mjs
    title: "Client bundle sync script (src/ts/vertebra-client/scripts/sync-bundle.mjs)"
  - id: src-build-import-map-py
    resource: repo:src/py/vertebra/build/_import_map.py
    title: "Python implementation module (src/py/vertebra/build/_import_map.py)"
  - id: src-framework-dev-py
    resource: repo:src/py/vertebra/framework/frontend/dev.py
    title: "Python implementation module (src/py/vertebra/framework/frontend/dev.py)"
---

# ADR-003: PyPI `vertebra-core` Distribution and Wheel-Bundled TypeScript Client

<!-- truth: start -->
- **Decision**: Publish the Python distribution on PyPI as `vertebra-core` (`[project] name = "vertebra-core"`) while keeping the import namespace `vertebra` (`[tool.maturin] python-packages = ["vertebra"]`), and ship the compiled `@vertebra/client` ESM bundle and `.d.ts` declarations directly inside the Python wheel under `src/py/vertebra/server/_js/bundle/`.
- **Status**: Accepted (`v0.2.0`).
<!-- truth: end -->

## Context

Full-stack Python + TypeScript applications frequently suffer from version skew between the backend Python package and the frontend NPM client package, or require Node.js/`node_modules` toolchains in production container images just to resolve client SDK imports. Furthermore, on PyPI the distribution name `vertebra-core` is the canonical published coordinate while ergonomic Python code expects `import vertebra` and `vtb` CLI commands.

## Alternatives Considered

| Option | Trade-offs | Outcome |
| :--- | :--- | :--- |
| **Separate PyPI and NPM releases (`npm install @vertebra/client`)** | Familiar to JS-only projects, but introduces version drift between Python codegen and TypeScript runtime types and requires NPM registry publishing for every release. | Rejected. |
| **Rename Python import namespace to `vertebra_core`** | Matches PyPI project name literally, but degrades import ergonomics across every Python module, extension, and user guide. | Rejected. |
| **`vertebra-core` PyPI distribution + `vertebra` import namespace + wheel-bundled `@vertebra/client`** | Single atomic install (`uv add vertebra-core` / `pip install vertebra-core`) delivers the Rust runtime, Python `vertebra` package, and lockstep `@vertebra/client` ESM + `.d.ts` bundle served via `/__vertebra/client/*` and `.vertebra/importmap.json` (or Vite aliases via `get_vertebra_client_vite_aliases`). | **Selected**. |

## Consequences

- `pyproject.toml` configures `[project] name = "vertebra-core"` (`0.10.0`), `[tool.maturin] python-packages = ["vertebra"]`, and `[tool.maturin] include` for `src/py/vertebra/server/_js/bundle/**/*` (in both `sdist` and `wheel`), while `importlib.metadata.version("vertebra-core")` resolves the installed package version.
- `src/ts/vertebra-client/package.json` (`0.10.0`, lockstep with `vertebra-core`) builds all 18 `@vertebra/client` ESM entrypoints and `.d.ts` declarations via `tsup` (`tsup.config.ts`) and syncs `dist/` into `src/py/vertebra/server/_js/bundle/` via `bun scripts/sync-bundle.mjs` prior to building wheels. At project setup/build time, `ImportMapGenerator.sync_wheel_client(output_dir)` copies the wheel-bundled `server/_js/bundle/` directory and emits a version-synchronized `package.json` (via `_resolve_client_version()`) into `<output_dir>/client/`, and user documentation never instructs running `npm install @vertebra/client` or `bun add @vertebra/client`.

Provenance sources: [^src-pyproject-toml], [^src-package-json], [^src-tsup-config-ts], [^src-sync-bundle-mjs], [^src-build-import-map-py], [^src-framework-dev-py].

[^src-pyproject-toml]: `pyproject.toml` — Python package metadata, dependencies, and tool configuration.
[^src-package-json]: `src/ts/vertebra-client/package.json` — TypeScript package manifest (src/ts/vertebra-client/package.json).
[^src-tsup-config-ts]: `src/ts/vertebra-client/tsup.config.ts` — TypeScript client module (src/ts/vertebra-client/tsup.config.ts).
[^src-sync-bundle-mjs]: `src/ts/vertebra-client/scripts/sync-bundle.mjs` — Client bundle sync script copying `dist/` into `src/py/vertebra/server/_js/bundle/`.
[^src-build-import-map-py]: `src/py/vertebra/build/_import_map.py` — Python implementation module (src/py/vertebra/build/_import_map.py).
[^src-framework-dev-py]: `src/py/vertebra/framework/frontend/dev.py` — Python implementation module (src/py/vertebra/framework/frontend/dev.py).
