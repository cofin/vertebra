---
type: Spec
flow_id: spa-build-config
title: SPA Build Configuration Gap Closure
description: Close the verified gaps left in frontend_root module resolution, custom HTML shell templates, and dedicated worker entries for static and Tauri SPA exports.
status: stable
state: active
planning_quality: standard
planning_degraded_reason: null
has_chapters: true
chapters: [ch01-frontend-root, ch02-html-shell, ch03-worker-entries]
current_chapter: ch03-worker-entries
last_reviewed_chapter: null
current_task: null
plan_revision: 2
plan_commit: 06acb8fb6
last_verified_checkpoint: null
last_reviewed_commit: null
generated: { by: flow/0.39.0, at: 2026-12-11T00:00:00Z }
verified: [{ by: agent:code-reviewer, at: "2026-12-11T01:17:52Z", commit: 06acb8fb6 }]
sources:
  - id: issue-314
    resource: https://github.com/cofin/vertebra/issues/314
    title: "Polyglot frontend_root for subdirectory package.json and node_modules"
  - id: issue-312
    resource: https://github.com/cofin/vertebra/issues/312
    title: "Configurable HTML shell template, title, and root mount ID"
  - id: issue-313
    resource: https://github.com/cofin/vertebra/issues/313
    title: "Dedicated Web Worker entry target and module worker bundling"
  - id: build-config
    resource: repo:src/py/vertebra/build/_config.py::BuildConfig
    title: "BuildConfig view of [tool.vertebra]"
  - id: entry-config
    resource: repo:src/py/vertebra/build/_config.py::BuildEntryConfig
    title: "Structured [[tool.vertebra.entries]] entry"
  - id: static-export
    resource: repo:src/py/vertebra/build/spa.py::export_static_spa
    title: "Static SPA export pipeline"
  - id: tauri-config
    resource: repo:src/py/vertebra/build/tauri.py::TauriConfig
    title: "[tool.vertebra.tauri] configuration"
  - id: tauri-target
    resource: repo:src/py/vertebra/build/tauri.py::resolve_tauri_target
    title: "Tauri target path resolution and guards"
  - id: doctor
    resource: repo:src/py/vertebra/cli/doctor.py::FrontendDoctor
    title: "vtb doctor frontend diagnostics"
  - id: manifest
    resource: repo:src/py/vertebra/build/_assets.py::AssetManifest
    title: "Asset manifest parser and tag resolver"
  - id: manifest-entry
    resource: repo:src/py/vertebra/build/_assets.py::ManifestEntry
    title: "Single manifest.json entry"
  - id: isolation-py
    resource: repo:src/py/vertebra/framework/_config.py::CrossOriginIsolationPolicy
    title: "Python cross-origin isolation policy value object"
  - id: isolation-rs
    resource: repo:src/rs/vertebra-http/src/assets.rs::CrossOriginIsolationPolicy
    title: "Rust isolation header application, including Sec-Fetch-Dest worker detection"
  - id: zod-codegen
    resource: repo:src/py/vertebra/build/codegen/zod.py::ZodGenerator
    title: "Zod schema codegen that imports zod from generated files"
  - id: tsconfig
    resource: repo:src/py/vertebra/build/_typecheck.py::resolve_tsconfig_path
    title: "tsconfig.json resolution under frontend_root"
  - id: frontend-docs
    resource: repo:docs/usage/frontend-and-ssr.md
    title: "Frontend, SSR, and static export user guide"
  - id: bundler-knowledge
    resource: repo:.agents/bundles/knowledge/domains/frontend/bundler-and-client-sdk.md
    title: "Frontend bundler, codegen, and client SDK knowledge chapter"
  - id: bun-resolution
    resource: https://bun.sh/docs/runtime/modules
    title: "Bun module resolution"
  - id: vite-index
    resource: https://vite.dev/guide/#index-html-and-project-root
    title: "Vite index.html and project root convention"
tags: [build, frontend, spa, tauri, workers, bundler]
---

<!-- truth: start -->
- Scope: GitHub issues 314 (`frontend_root`), 312 (HTML shell), and 313 (worker entries) for `vtb js build --target static|tauri`.
- Baseline: release 0.12.0 already ships `frontend_root`, `title`, `root_id`, `html_template`, and `target = "worker"` with tests and docs.
- This spec closes only gaps verified against the current code or by running Bun 1.4.5.
- It adds no `BuildConfig` field. The final `[tool.vertebra]` field list is in section 2.2.
- Gap 1: Bun cannot resolve `<frontend_root>/node_modules` from sources outside `frontend_root`, such as `.vertebra/generated` Zod schemas.
- Gap 2: `[tool.vertebra.tauri].public_dir` and its doctor scan resolve from the project root, while the default `public/` resolves from `frontend_root`.
- Gap 3: A Vite-style template keeps its `<script type="module" src="/src/main.tsx">` tag, so the export requests a missing source file.
- Gap 4: A template stored in `public/`, the Create React App layout, collides with the generated `index.html` during the public copy. A `public/manifest.json` still collides by design.
- Gap 5: The `</head>` lookup matches text inside an HTML comment.
- Gap 6: `manifest.json` cannot tell dedicated workers from service workers, so hashed worker URLs cannot feed `CrossOriginIsolationPolicy.worker_paths`.
- Gap 7: `new URL("./worker.js", import.meta.url)` for a `worker.ts` entry is never rewritten.
- Bun 1.4.5 leaves `new Worker(new URL(...))` unbundled. Declared worker entries plus the existing URL rewrite stay the design.
- Public changes: `TauriConfig.public_dir` resolution, template entry-script removal, `ManifestEntry.target`, and `AssetManifest.worker_paths()`.
- Chapters run in order because all three edit `build/spa.py`.
- No request hot path changes. All work runs at build time or once at app construction.
- Chapter check: Ruff and Mypy on touched files plus targeted pytest modules. Each chapter check runs in under 5 seconds today.
<!-- truth: end -->

## 1. Specification, Context & Provenance

### 1.1 Problem Statement & Objectives

Polyglot repositories keep `package.json`, `node_modules/`, and `public/` under a subdirectory such as `src/js/`[^issue-314].
They also want an application-owned HTML shell[^issue-312] and standalone module workers[^issue-313].
Release 0.12.0 delivers the configuration surface for all three, but seven edge cases still break real projects.

Objectives:

- Static and Tauri exports resolve npm packages from `<frontend_root>/node_modules` for every source file, including generated code at the project root.
- Every frontend-owned path, including the Tauri `public_dir` override, uses one resolution rule.
- Vite `index.html` files work as `html_template` without edits. A Create React App `public/index.html` works as the shell once `%PUBLIC_URL%` is replaced and the PWA manifest is renamed, for example to `manifest.webmanifest`.
- Worker bundles are identifiable in `manifest.json` and can feed `CrossOriginIsolationPolicy.worker_paths` without hardcoding hashed names.

### 1.2 Upstream Execution Baseline

The issues describe release 0.11.0. The code disagrees with them in these places, and this spec follows the code:

| Issue claim | Current code |
| --- | --- |
| `export_static_spa` always runs Bun with `cwd=project` (314) | Bun runs with `cwd=<frontend_root>`, and `public_dir` defaults to `<frontend_root>/public`[^static-export]. |
| `vtb js install`, `typecheck`, `test`, and `doctor` assume root-level JS files (314) | Each resolves `frontend_root` through `BuildConfig.resolve_frontend_root`[^build-config]. `js.tsconfig` defaults to `<frontend_root>/tsconfig.json`[^tsconfig]. |
| `_write_document` hardcodes `<title>Vertebra</title>` and `<div id="app">` (312) | `title`, `root_id`, and `html_template` exist and are validated. The template injection runs before `</head>`. |
| `BuildEntryConfig.target` allows only `browser` and `service-worker` (313) | `target = "worker"` exists[^entry-config]. Workers build as standalone ESM with a `.wasm` file loader, SRI, precompression, and ownership coverage. |

Empirical checks with Bun 1.4.5:

- A source outside `frontend_root` that imports a package from `<frontend_root>/node_modules` fails with `Could not resolve` under `cwd=<frontend_root>`. The same build succeeds with `NODE_PATH=<frontend_root>/node_modules`[^bun-resolution].
- `Bun.build` emits `new URL("./worker.ts", import.meta.url)` unchanged and does not bundle the worker.

The `vtb dev` static flow calls `export_static_spa(development=True)`, so it inherits every fix in this spec.

### 1.3 Code Analysis & Interface Summary

| Area | Files Examined | Public Interface & Dependency Category | Affected Docs / OKF Chapters |
| --- | --- | --- | --- |
| Config | `src/py/vertebra/build/_config.py::BuildConfig`, `::BuildEntryConfig` | In-process value objects. They are unchanged in this spec. | `docs/usage/frontend-and-ssr.md` |
| Static export | `src/py/vertebra/build/spa.py::export_static_spa`, `::_bundle`, `::_compile_worker`, `::_bundle_service_worker`, `::_render_index_html`, `::_copy_public` | In-process orchestration around the external Bun subprocess. Tests run real Bun and skip when it is absent. | `bundler-and-client-sdk.md` |
| Tauri | `src/py/vertebra/build/tauri.py::resolve_tauri_target`[^tauri-target], `::TauriConfig`[^tauri-config], `::export_tauri_spa` | In-process. Delegates to `export_static_spa`. | `docs/usage/frontend-and-ssr.md` |
| Doctor | `src/py/vertebra/cli/doctor.py::FrontendDoctor`[^doctor] | In-process CLI diagnostics | `framework/cli.md` (no change needed) |
| Manifest | `src/py/vertebra/build/_assets.py::ManifestEntry`[^manifest-entry], `::AssetManifest`[^manifest] | Public value objects exported from `vertebra.build` | `bundler-and-client-sdk.md` |
| Isolation | `src/py/vertebra/framework/_config.py::CrossOriginIsolationPolicy`[^isolation-py], `src/rs/vertebra-http/src/assets.rs::CrossOriginIsolationPolicy` | Public policy. Rust already sends COEP to scripts fetched with `Sec-Fetch-Dest: worker`[^isolation-rs]. | `docs/usage/frontend-and-ssr.md` |

### 1.4 Relevant OKF Knowledge Chapters & Skills

- [Frontend Bundler, Codegen & Client SDK Domain](../../knowledge/domains/frontend/bundler-and-client-sdk.md)[^bundler-knowledge]: Static SPA export section.
- [Client, Bundler, WASM, and Packaging Limitations](../../knowledge/domains/frontend/client-and-packaging-limitations.md): operational boundaries for the Bun resolver.
- [`vtb` Command-Line Interface](../../knowledge/domains/framework/cli.md): `vtb js` and `vtb doctor` command matrix.
- Skills: `.agents/skills/python-framework/SKILL.md` (module layout, no inline comments, `msgspec` value objects) and `.agents/skills/typescript-client/SKILL.md` (the Bun driver scripts embedded in `spa.py`).

## 2. Requirements, Concrete Contracts & Architecture

### 2.1 Requirements

- **R1** (ch01): Bun subprocesses for browser, worker, and service-worker bundles resolve bare imports from `<frontend_root>/node_modules` for any source file. Callers do not set `NODE_PATH`. A caller-set `NODE_PATH` keeps working.
- **R2** (ch01): `[tool.vertebra.tauri].public_dir` resolves from `frontend_root` first and falls back to a project-prefixed path. It rejects symlinks, escapes, `..` segments, and backslashes. It also rejects any directory that contains `frontend_root` or overlaps `<frontend_root>/src`, `<frontend_root>/node_modules`, the Tauri configuration directory, or a protected top-level project directory (`src`, `.git`, `node_modules`, `dist`, `.vertebra`) unless the directory sits inside a `frontend_root` that one of them contains.
- **R3** (ch01): `vtb doctor` resolves the Tauri `public_dir` through the same `TauriConfig.resolve_public_dir` call as the export, so it applies every R2 rejection. It warns about a rejected value instead of scanning it, and keeps its warning for out-of-tree values.
- **R4** (ch01): Unit tests cover a `src/py` plus `src/js` layout end to end for `--target static` and `--target tauri`.
- **R5** (ch02): A template `<script>` element whose `src` resolves to the selected browser entry source is removed before the bundled tags are injected.
- **R6** (ch02): A template that lives inside the public directory is not copied into the output. Other public files that collide with generated files, such as `manifest.json`, still raise.
- **R7** (ch02): The `</head>` injection point ignores HTML comments. A template with no `</head>` outside comments is rejected before Bun runs.
- **R8** (ch03): `manifest.json` entries for standalone bundles carry `target` (`"worker"` or `"service-worker"`). `AssetManifest.worker_paths(prefix)` returns their served URL paths.
- **R9** (ch03): The browser URL rewrite maps a `.js`, `.mjs`, or `.jsx` specifier to a configured worker whose source uses the matching TypeScript extension.
- **R10** (all): User docs and OKF chapters describe the path rules, template handling, and worker manifest lookup in present tense.

### 2.2 Shared Configuration Contract

This is the complete `[tool.vertebra]` surface after all three chapters. No key is added or renamed.

| Key (aliases) | Default | Resolution base | Owner |
| --- | --- | --- | --- |
| `entry` (string or array) | `""` | Frontend-first[^build-config] | existing |
| `outdir` | `"dist"` | Project root | existing |
| `bundler` | `"native"` | n/a | existing |
| `dev_port` (`dev-port`) | `None` | n/a | existing |
| `codegen` | `false` | n/a | existing |
| `codegen_output` (`codegen-output`) | `".vertebra/generated"` | Project root | existing |
| `codegen_targets` (`codegen-targets`) | `["zod"]` | n/a | existing |
| `app` | `""` | n/a | existing |
| `api_base_url` (`api-base-url`) | `""` | n/a | existing |
| `asset_base_url` (`asset-base-url`) | `"./"` | n/a | existing |
| `precompress` | `true` | n/a | existing |
| `frontend_root` (`frontend-root`, `js_dir`, `js-dir`) | `"."` | Project root, no symlinks or escapes | existing, ch01 |
| `title` | `"Vertebra"` | n/a | existing, ch02 |
| `root_id` (`root-id`) | `"app"` | n/a | existing, ch02 |
| `html_template` (`html-template`) | `None` | Frontend-first | existing, ch02 |
| `[tool.vertebra.js]` `dependencies`, `dev_dependencies`, `tsgo_version` | empty | n/a | existing |
| `[tool.vertebra.js]` `tsconfig` | `""`, which means `tsconfig.json` | Frontend-first lookup through its own resolver; absolute paths allowed[^tsconfig] | existing |
| `[[tool.vertebra.entries]]` `src` | required | Frontend-first | existing |
| `[[tool.vertebra.entries]]` `target` | `"browser"` | `browser`, `service-worker`, or `worker` | existing, ch03 |
| `[[tool.vertebra.entries]]` `output`, `hash`, `hmr` | `None` | `output` is relative to `outdir` | existing |
| `[tool.vertebra.tauri]` `conf_path`, `frontend_dist` | `src-tauri/tauri.conf.json`, `native-dist` | Project root | existing |
| `[tool.vertebra.tauri]` `public_dir` (`public-dir`) | `None`, which means `<frontend_root>/public` | Frontend-first (changes from project root) | ch01 |
| `[tool.vertebra.tauri]` `disable_service_worker` | `true` | n/a | existing |

### 2.3 Path Resolution Rules

- **Frontend-first** means the path is tried under `frontend_root`. If that file is missing and `frontend_root` is not the project root, the project-prefixed path is used when it exists.
- `BuildConfig.resolve_frontend_path` implements the rule for `entry`, `[[tool.vertebra.entries]].src`, `html_template`, and the Tauri `public_dir`. For those fields it rejects absolute paths, `..` segments, backslashes, and symlinked segments in both bases.
- `js.tsconfig` uses the same lookup order through `resolve_tsconfig_path`, which accepts absolute paths and does not check symlinks or `..`.
- **Project root** applies to build outputs and Vertebra metadata: `outdir`, `codegen_output`, `.vertebra/`, and the Tauri `conf_path` and `frontend_dist`.
- Why frontend-first for sources: `frontend_root = "src/js"` with `entry = "src/main.tsx"` reads as the frontend tool sees it. The project-prefixed fallback keeps every 0.12.0 configuration working.
- Why project root for outputs: Python packages serve the output (for example `src/py/app/static/dist`), and the ownership guard already protects `<frontend_root>`, its `node_modules/`, and its `public/` from being an output.
- With `frontend_root = "."` both bases are the same directory, so every rule matches the 0.12.0 behavior.

### 2.4 Public Signatures

`_assets.py` declares its own literal so runtime modules that import `_assets.py` do not load `vertebra.build._config`. `ManifestEntry` gains one field. The existing `rename` map is unchanged, so the key serializes as `target`.

```python
type ManifestTarget = Literal["worker", "service-worker"]
```

```python
class ManifestEntry(
    msgspec.Struct,
    frozen=True,
    gc=False,
    rename={"is_entry": "isEntry", "is_dynamic_entry": "isDynamicEntry", "dynamic_imports": "dynamicImports"},
):
    """Single entry in a Vite or Rolldown build manifest.json."""

    file: str
    src: str | None = None
    is_entry: bool = False
    is_dynamic_entry: bool = False
    imports: tuple[str, ...] = ()
    dynamic_imports: tuple[str, ...] = ()
    css: tuple[str, ...] = ()
    assets: tuple[str, ...] = ()
    integrity: str | None = None
    target: ManifestTarget | None = None
    """Configured target of a standalone worker or service-worker bundle; ``None`` for browser graph chunks."""
```

```python
class AssetManifest(msgspec.Struct, frozen=True, gc=False):
    def worker_paths(self, prefix: str) -> tuple[str, ...]:
        """Return the served URL paths of dedicated worker bundles.

        Args:
            prefix: Absolute URL path where the static output directory is served, such as ``"/lab/"``.
                A missing trailing slash is added.

        Returns:
            Sorted URL paths of entries whose ``target`` is ``"worker"``, ready for
            ``CrossOriginIsolationPolicy.worker_paths``.

        Raises:
            ValueError: If *prefix* does not start with ``"/"`` or contains ``"?"``, ``"#"``, or ``"\\"``.
        """
```

Usage:

```python
from vertebra import CrossOriginIsolationPolicy, Vertebra
from vertebra.build import AssetManifest

manifest = AssetManifest.from_file("dist/manifest.json")
app = Vertebra(
    cross_origin_isolation=CrossOriginIsolationPolicy(
        mode="require-corp",
        frontend_prefix="/lab",
        worker_paths=manifest.worker_paths("/lab/"),
    ),
)
```

Private helpers and their contracts are defined in each chapter spec.

### 2.5 Caller -> Interface -> Collaborator Map

| Caller | Interface | Collaborator |
| --- | --- | --- |
| `vtb js build --target static` | `BuildOrchestrator.build_static` -> `export_static_spa` | Bun subprocess (external) with `NODE_PATH` from `frontend_root` (ch01) |
| `vtb js build --target tauri` | `export_tauri_spa` -> `resolve_tauri_target` -> `export_static_spa` | `TauriConfig.resolve_public_dir` for `public_dir` (ch01) |
| `vtb doctor` | `FrontendDoctor.run` -> `_check_protected_metadata_exposure` | `TauriConfig.resolve_public_dir` -> `BuildConfig.resolve_frontend_path` (ch01) |
| `export_static_spa` | template read -> entry-script removal -> `_write_document` -> `_copy_public` | Template file under `frontend_root` (ch02) |
| `export_static_spa` | `_stage_worker`, `_bundle_service_worker` -> `ManifestEntry(target=...)` | `manifest.json` (ch03) |
| Application code | `AssetManifest.from_file(...).worker_paths(prefix)` | `CrossOriginIsolationPolicy` -> Rust `CrossOriginIsolationPolicy.apply` (ch03) |

### 2.6 Edge-Case & Failure-Mode Matrix

| Case | Behavior | Chapter |
| --- | --- | --- |
| `frontend_root = "."` | No `NODE_PATH` change beyond prepending `./node_modules` when it exists. Output matches 0.12.0 except the new `target` key in `manifest.json`. | ch01, ch03 |
| `<frontend_root>/node_modules` missing | Bun inherits the caller environment unchanged. | ch01 |
| Caller already sets `NODE_PATH` | `<frontend_root>/node_modules` goes first, then the caller entries, joined with `os.pathsep`. | ch01 |
| Tauri `public_dir` exists under both bases | The frontend-relative directory wins. | ch01 |
| Tauri `public_dir` contains `frontend_root` or overlaps `<frontend_root>/src` or `<frontend_root>/node_modules` (for example `"src"` with `frontend_root = "src/js"`) | `ValueError` before any build step | ch01 |
| Tauri `public_dir` overlaps the Tauri configuration directory or a protected top-level directory outside `frontend_root` (for example `"src/py"`, `".git"`, `"src-tauri"`, `".vertebra"`, or a hoisted `"node_modules"`) | `ValueError` naming the protected directory | ch01 |
| Tauri `public_dir = "assets/../desktop"` or a value with a backslash | `ValueError` from `resolve_frontend_path`, which rejects these values with any `frontend_root`, including `"."`. | ch01 |
| Tauri `public_dir = "../x"` | `ValueError` from Tauri. `vtb doctor` reports a warning containing `outside the project root`. | ch01 |
| `vtb doctor` with Tauri `public_dir = "src"` and `frontend_root = "src/js"` | Doctor warns that it rejects `'src'` and does not scan `src/js/src`. | ch01 |
| Template script `src="/src/main.tsx"` | Resolves against `frontend_root`. Removed when it names the selected entry. | ch02 |
| Template script `src="./src/main.tsx"` or `src="src/main.tsx"` | Resolves against the template directory. Removed when it names the selected entry. | ch02 |
| Template script names an unrelated file or a URL | Left verbatim | ch02 |
| Template at `<public>/index.html` | Used as the shell and skipped by the public copy, so no collision error | ch02 |
| `<public>/manifest.json` (stock Create React App) | Still raises the collision error naming `manifest.json`. Rename it, for example to `manifest.webmanifest`. | ch02 |
| `<!-- </head> -->` before the real `</head>` | Injection lands before the real `</head>`. | ch02 |
| Template has only a commented `</head>` | `ValueError("HTML template must contain a closing </head> tag")` before Bun runs | ch02 |
| Hashed worker, app needs `worker_paths` | `manifest.worker_paths("/lab/")` returns `("/lab/calc.worker-<hash>.js",)`. | ch03 |
| `worker_paths("lab/")` | `ValueError` | ch03 |
| Browser source uses `new URL("./worker.js", ...)` for `worker.ts` | Rewritten to the emitted worker URL. No unreferenced-worker warning is logged. | ch03 |
| A Vite manifest without `target` keys | Decodes with `target=None`, and `worker_paths` returns `()`. | ch03 |

### 2.7 Acceptance Scenarios

1. A project with `pyproject.toml` at the root, `frontend_root = "src/js"`, `src/js/node_modules/zod`, and a browser entry that imports the generated `.vertebra/generated/schemas.ts`[^zod-codegen] builds with `vtb js build --target static`. `NODE_PATH` is unset.
2. The same layout with `[tool.vertebra.tauri] public_dir = "public-desktop"` exports `src/js/public-desktop/*` into `native-dist`.
3. A Vite `src/js/index.html` with `<script type="module" src="/src/main.tsx"></script>` exports an `index.html` that loads only the hashed bundle with SRI.
4. A Create React App layout with `html_template = "public/index.html"`, `root_id = "root"`, `%PUBLIC_URL%` replaced, and the PWA manifest renamed to `manifest.webmanifest` exports without a collision error. `public/favicon.ico` is still copied.
5. A browser entry plus a hashed `target = "worker"` entry produce a `manifest.json` whose worker entry has `"target": "worker"`, and `worker_paths("/lab/")` returns the hashed URL.

### 2.8 Alternatives Considered

| Decision | Chosen | Rejected and why |
| --- | --- | --- |
| Package resolution outside `frontend_root` | Set `NODE_PATH` for the Bun subprocess internally. Verified with Bun 1.4.5. | An `onResolve` fallback plugin duplicates the resolver and must be written into three drivers. Rejecting sources outside `frontend_root` breaks the project-root codegen output. |
| Entry and output path rules | Keep frontend-first sources and project-root outputs (section 2.3). | Project-root-only sources make `entry = "src/main.tsx"` mean different files depending on `frontend_root`. Frontend-only sources break 0.12.0 project-prefixed configs. |
| Tauri `public_dir` base | Frontend-first with project fallback | Keeping the project root leaves the only frontend-owned path that ignores `frontend_root`. |
| Vite entry script in template | Remove it and inject bundled tags before `</head>`[^vite-index]. | Rejecting the template forces users to keep two `index.html` files. Replacing it in place would put module tags in `<body>` and need a second injection point. |
| Template title and root id | Template owns `<title>` and the mount element. `title` and `root_id` shape only the default shell. | Placeholder substitution such as `%TITLE%` adds a template language for little gain. |
| Worker discovery | Declared `target = "worker"` entries plus the existing URL rewrite | Auto-bundling `new Worker(new URL(...))` would need a full graph pass. Bun 1.4.5 does not do it natively. |
| Feeding `worker_paths` | `ManifestEntry.target` plus `AssetManifest.worker_paths(prefix)` | Runtime auto-registration in `SPAPlugin` couples serving to build metadata. Docs-only leaves hashed workers without a deterministic lookup. Rust already covers browsers that send `Sec-Fetch-Dest`[^isolation-rs], so this lookup handles explicit configuration. |

### 2.9 Public-Surface Change Register

| Name | Change | Chapter | Approval |
| --- | --- | --- | --- |
| `TauriConfig.public_dir` | Resolution base becomes frontend-first with a project fallback. Values with `..` segments or backslashes, such as `"assets/../desktop"`, now raise `ValueError`. Directories that contain `frontend_root`, overlap its `src/` or `node_modules/`, overlap the Tauri configuration directory, or overlap a protected top-level project directory are rejected. | ch01 | Approved |
| `TauriConfig.resolve_public_dir(project_dir, build_config)` | New method shared by the Tauri export and `vtb doctor` | ch01 | Approved |
| `export_static_spa` with `html_template` | Removes a template script that loads the selected entry source. Skips copying a template that lives in `public/`. | ch02 | Approved |
| `ManifestEntry.target` | New optional field. `manifest.json` gains a `target` key on every entry. | ch03 | Approved |
| `AssetManifest.worker_paths(prefix)` | New method | ch03 | Approved |

### 2.10 Non-Goals / Out-of-Scope

- New `[tool.vertebra]` keys or renames.
- Module resolution outside `frontend_root` for the native Rust bundler (`--target assets`), `vtb js typecheck`, or `vtb js test`.
- Defaults for `SPAConfig.title` and `SPAConfig.root_id` taken from `BuildConfig` when the server renders the shell at runtime.
- Create React App `%PUBLIC_URL%` placeholders or other template variables.
- Worker URL rewriting inside worker bundles (nested workers).
- Removing or wiring the unused `[[tool.vertebra.entries]].hmr` key.

### 2.11 Failure Modes / Invariants

- A failed export never replaces the previous output. Template and path errors raise before Bun runs, and staging plus ownership validation stay unchanged.
- Every path that comes from configuration stays inside the project root and traverses no symlink.
- `index.html`, worker bundles, and their assets stay inside the ownership manifest and the precompression pass.
- Nothing in this spec runs per request. `worker_paths` runs once when the application is built.

## 3. Documentation & OKF Knowledge Plan

`[6/6 files documented]`

- [x] `docs/usage/frontend-and-ssr.md`[^frontend-docs]: path resolution table, Tauri `public_dir` rule, template entry-script and `public/` handling, and the `worker_paths` lookup (ch01, ch02, ch03).
- [x] `docs/usage/native-webview.md`: the Tauri target configuration section states the frontend-first `public_dir` rule and links the path table in `frontend-and-ssr.md` (ch01).
- [x] `docs/changelog/index.md`: one entry per user-visible change at the end of the matching `### Added` or `### Fixed` subsection of `## 0.12.0`, the unreleased version (ch01, ch02, ch03).
- [x] `CHANGELOG.md`: the same bullets as `docs/changelog/index.md`, with identical text. Nothing syncs the two files, so each docs task checks them with `diff <(awk '/^## /{n++} n==1' CHANGELOG.md) <(awk '/^## /{n++} n==1' docs/changelog/index.md)` (ch01, ch02, ch03).
- [x] `.agents/bundles/knowledge/domains/frontend/bundler-and-client-sdk.md`[^bundler-knowledge]: Static SPA export paragraph and a new `AssetManifest` / `ManifestEntry` row in the `vertebra.build` table (ch01, ch02, ch03).
- [x] `.agents/bundles/knowledge/domains/frontend/client-and-packaging-limitations.md`: Bun `NODE_PATH` boundary and the native-bundler non-goal (ch01).

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Tasks |
| --- | --- |
| R1 | `spa-build-config:ch01:t01` |
| R2, R3 | `spa-build-config:ch01:t02` |
| R4 | `spa-build-config:ch01:t01`, `spa-build-config:ch01:t02` |
| R5, R6, R7 | `spa-build-config:ch02:t01` |
| R8 | `spa-build-config:ch03:t01`, `spa-build-config:ch03:t02` |
| R9 | `spa-build-config:ch03:t02` |
| R10 | `spa-build-config:ch01:t03`, `spa-build-config:ch02:t02`, `spa-build-config:ch03:t03` |

## 5. Implementation Plan

- [x] ch01-frontend-root — Bun package resolution from `frontend_root` and frontend-first Tauri `public_dir` (chapters/ch01-frontend-root/spec.md)
  - [x] [0aa8a6279] spa-build-config:ch01:t01 — Bun subprocess `NODE_PATH` from `frontend_root` (chapters/ch01-frontend-root/tasks/t01-bun-module-resolution.md)
  - [x] [209838d8d] spa-build-config:ch01:t02 — Frontend-first Tauri `public_dir` and doctor scan (chapters/ch01-frontend-root/tasks/t02-tauri-public-dir.md)
  - [x] [90b5a5388] spa-build-config:ch01:t03 — Path resolution docs and knowledge (chapters/ch01-frontend-root/tasks/t03-docs-frontend-root.md)
- [x] ch02-html-shell — Vite template compatibility and Create React App `public/` templates (chapters/ch02-html-shell/spec.md)
  - [x] [21214988a] spa-build-config:ch02:t01 — Template entry-script removal, public skip, comment-safe head (chapters/ch02-html-shell/tasks/t01-template-compat.md)
  - [x] [030a9cb91] spa-build-config:ch02:t02 — HTML shell docs and knowledge (chapters/ch02-html-shell/tasks/t02-docs-html-shell.md)
- [x] ch03-worker-entries — Worker manifest targets, `worker_paths` lookup, and `.js` specifier mapping (chapters/ch03-worker-entries/spec.md)
  - [x] [c3de1a844] spa-build-config:ch03:t01 — `ManifestEntry.target` and `AssetManifest.worker_paths` (chapters/ch03-worker-entries/tasks/t01-manifest-worker-target.md)
  - [x] [9317786ec] spa-build-config:ch03:t02 — Tag staged bundles and map `.js` worker specifiers (chapters/ch03-worker-entries/tasks/t02-worker-url-and-target-tags.md)
  - [x] [62616f14d] spa-build-config:ch03:t03 — Worker docs and knowledge (chapters/ch03-worker-entries/tasks/t03-docs-worker-entries.md)

**Chapter / Phase Recovery Checkpoint** (`< 60s`, Python only, no Rust or TypeScript package changes). Each chapter spec lists its exact command. The shared form is:

```bash
uv run --no-sync ruff check <touched .py files> && uv run --no-sync ruff format --check <touched .py files> && uv run --no-sync mypy <touched .py files> && uv run --no-sync pytest <targeted test modules> -q --tb=short
```

The targeted modules (`test_spa_export.py`, `test_tauri_target_and_executor.py`, `test_doctor_cli.py`, `test_assets.py`) pass in about 2 seconds today. No task needs `make dev`. The four SDK-client tests in `test_spa_export.py` (`test_static_cli_builds_hashed_sdk_css_lazy_wasm_and_public_files`, `test_static_export_uses_supplied_sdk_client`, and `test_static_export_bundles_dedicated_worker_with_wasm_sdk_url_rewrite_sri_and_precompress`) need the built, gitignored `src/py/vertebra/server/_js/bundle`; a checkout without it fails them with a Bun parse error in the copied client.

## 6. Current State & Remaining Plan Snapshot

- State: active. All three chapters are implemented: Bun subprocesses resolve packages from `<frontend_root>/node_modules`, the Tauri `public_dir` resolves frontend-first in exports and `vtb doctor`, Vite and Create React App `index.html` templates work as `html_template`, and `manifest.json` worker targets feed `AssetManifest.worker_paths()`.
- Next: independent chapter review, then `/flow:finish`.
- Remaining: no implementation tasks.
- Open user decisions are listed under `## Open Questions` in each chapter's `planner-notes.md`.

[^issue-314]: https://github.com/cofin/vertebra/issues/314
[^issue-312]: https://github.com/cofin/vertebra/issues/312
[^issue-313]: https://github.com/cofin/vertebra/issues/313
[^build-config]: repo:src/py/vertebra/build/_config.py::BuildConfig
[^entry-config]: repo:src/py/vertebra/build/_config.py::BuildEntryConfig
[^static-export]: repo:src/py/vertebra/build/spa.py::export_static_spa
[^tauri-config]: repo:src/py/vertebra/build/tauri.py::TauriConfig
[^tauri-target]: repo:src/py/vertebra/build/tauri.py::resolve_tauri_target
[^doctor]: repo:src/py/vertebra/cli/doctor.py::FrontendDoctor
[^manifest]: repo:src/py/vertebra/build/_assets.py::AssetManifest
[^manifest-entry]: repo:src/py/vertebra/build/_assets.py::ManifestEntry
[^isolation-py]: repo:src/py/vertebra/framework/_config.py::CrossOriginIsolationPolicy
[^isolation-rs]: repo:src/rs/vertebra-http/src/assets.rs::CrossOriginIsolationPolicy
[^zod-codegen]: repo:src/py/vertebra/build/codegen/zod.py::ZodGenerator
[^tsconfig]: repo:src/py/vertebra/build/_typecheck.py::resolve_tsconfig_path
[^frontend-docs]: repo:docs/usage/frontend-and-ssr.md
[^bundler-knowledge]: repo:.agents/bundles/knowledge/domains/frontend/bundler-and-client-sdk.md
[^bun-resolution]: https://bun.sh/docs/runtime/modules
[^vite-index]: https://vite.dev/guide/#index-html-and-project-root
