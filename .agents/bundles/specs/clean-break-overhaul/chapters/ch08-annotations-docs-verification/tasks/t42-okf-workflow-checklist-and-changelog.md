---
type: Task
id: "ch08:t42"
chapter_id: ch08-annotations-docs-verification
title: "Curate workflow.md, checklist.md, docs/changelog/index.md, and CHANGELOG.md"
description: "Update workflow.md for specs/index.md link-integrity checks and removed [profile.ci], sync review-core checklist.md (PY-03, PY-04, FFI-09, PERF-09), and append clean-break release notes under ## 0.12.0 in both docs/changelog/index.md and CHANGELOG.md referencing all 19 closed issues (#339-#356, #359) after #355 and #352/#353 verification completes."
worksheet_format: full
status: stable
state: completed
priority: P1
verification_strategy: documentation_validation
depends_on:
  - "ch08:t43"
read_set:
  - ".agents/bundles/knowledge/workflow.md:105-160"
  - ".agents/skills/review-core/references/checklist.md:45-95"
  - "docs/changelog/index.md:1-120"
  - "CHANGELOG.md:1-120"
files:
  - .agents/bundles/knowledge/workflow.md
  - .agents/skills/review-core/references/checklist.md
  - docs/changelog/index.md
  - CHANGELOG.md
tests: []
estimated_loc: 220
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: null
claimed_at: null
commit: 4fd5f786
sources:
  - id: workflow-doc
    resource: "repo:.agents/bundles/knowledge/workflow.md"
    title: "Project workflow and verification commands guide"
  - id: review-checklist
    resource: "repo:.agents/skills/review-core/references/checklist.md"
    title: "Vertebra engineering review checklist"
  - id: changelog
    resource: "repo:docs/changelog/index.md"
    title: "Public release changelog"
  - id: root-changelog
    resource: "repo:CHANGELOG.md"
    title: "Repository root changelog mirror"
tags:
  - okf-docs
  - changelog
  - workflow
  - checklist
---

# ch08:t42 — Curate `workflow.md`, `checklist.md`, `docs/changelog/index.md`, and `CHANGELOG.md`

## Objective & Scope Boundary

Update `.agents/bundles/knowledge/workflow.md`, `.agents/skills/review-core/references/checklist.md`, `docs/changelog/index.md`, and its root mirror `CHANGELOG.md` to reflect shipped and verified `ch01`–`ch07`, `ch08:t26`, `ch08:t30`, and `ch08:t43` outcomes, including all 19 closed GitHub issues (`#339` through `#356`, plus `#359`)[^workflow-doc][^review-checklist][^changelog][^root-changelog].

Runs in Step 6 after `ch08:t43` (and transitively `ch08:t30`) so `#355` annotation edits and `#352`/`#353` stability verification are complete and `make docs` scans a quiet Python source tree.

## Bounded Read Manifest

- `.agents/bundles/knowledge/workflow.md:105-160` — CI profiles, `make review-check`, and `make bench-check` baseline description.
- `.agents/skills/review-core/references/checklist.md:45-95` — `FFI-09` (stubtest module list), `PY-03` (typing and `TYPE_CHECKING`-only PEP 747 `TypeForm` exception), `PY-04` (`BaseStruct`/`FrozenBaseStruct` GC rule), and `PERF-09` (`[profile.release]` rule).
- `docs/changelog/index.md:1-120` — `## 0.12.0` formatting, section order (`Added`, `Changed`, `Removed`, `Fixed`), plain user-first style, and GitHub issue link syntax `[#NNN](https://github.com/cofin/vertebra/issues/NNN)`.
- `CHANGELOG.md:1-120` — root changelog mirror keeping identical release entries below its line-3 intro (`All notable changes to Vertebra (\`vertebra-core\`) are documented in this file.`).

## Symbol & Signature Contracts

### `.agents/bundles/knowledge/workflow.md`

- Document `.agents/bundles/specs/index.md` (and bundle `index.md`) relative link-integrity validation under `make review-check` (`tools/scripts/review_setup/validator.py`).
- Update `make bench-baseline` / `make bench-check` default baseline from `pre-cleanup` to `pre-refactor` (`ch04:t24`) and note `static_serving` in `make rs-bench`.
- Remove `[profile.ci]` reference (`ch05`) and record the locked `[profile.release]` from `ch04:t26`.
- Record zero `from __future__ import annotations` policy (`#355`) and stamp `verified[0].at >= generated.at` (OKF section 5.3 trust currency).

### `.agents/skills/review-core/references/checklist.md`

- **`PY-03`**: Update line 54 to preserve PEP 695/604/585 typing and zero runtime `typing_extensions` dependency while explicitly recording the narrow `TYPE_CHECKING`-only PEP 747 `from typing_extensions import TypeForm` exception (with quoted `"TypeForm[T]"` annotations shipped by `ch02:t03`–`t05`, mirroring existing `TYPE_CHECKING`-only `typing_extensions` imports in `framework/auth/accounts.py` and `framework/security/_principal.py`).
- **`PY-04`**: Update to match `BaseStruct`/`FrozenBaseStruct` defaulting to `gc=True` (`#344`), with explicit `gc=False` restricted to audited immutable/acyclic primitive value objects.
- **`FFI-09`**: Update the stub list from 13 to all 17 native extensions (adding `_databricks`, `_db2`, `_mongodb`, `_sybase`) to match `make stubtest`.
- **`PERF-09`**: Align `[profile.release]` requirement with the empirically locked profile from `ch04:t26`.
- Keep all checklist IDs strictly increasing with zero retired or renamed IDs so `make review-check` (`checklist` and `suppressions` rules) exits `0`.

### `docs/changelog/index.md` and `CHANGELOG.md`

- Append identical clear, cold-reader, plain-prose entries under the existing `## 0.12.0` heading (matching `pyproject.toml` `current_version = "0.12.0"`) in both `docs/changelog/index.md` and `CHANGELOG.md` (preserving only each file's existing line-3 intro) across `Added`, `Changed`, `Removed`, and `Fixed`, covering every user-visible feature, breaking contract change, removal, and fix:
  - **Added**: Direct DB-to-HTTP SQLSpec serialization (`execute(..., return_format="json_bytes"|"msgpack_bytes")`, `RawJsonResponse`, `RawMsgPackResponse`, `json_decode_mode="raw"`, `select_raw_json_value()`, `ArrowCursor.to_json_buffer()`/`to_msgpack_buffer()`/`to_structs()`), `Request.decode_with`/`WsgiInput.decode_with`, `JSONSerializer.encode_lines`/`decode_lines`, parameterized mount prefixes (`#349`), custom HTTP methods across SHM and embedded transports (`#346`), DuckDB `statement_cache_size`, and wired TLS client-identity XFCC/DER and WebSocket mount enforcement.
  - **Changed (Wire, Routing & Discovery)**: **Breaking** Wire Protocol v2 (`VRE2` 24-byte response frame preserving flags on small and overflow responses `#359`, 64-byte `TransportNode`, 2-function PyO3 submit surface). Rust `matchit` `Router`, flattened mounted `Vertebra` routes, Litestar path normalization (`#356`), and unified SHA-256 ETag discovery (`#347`, `#348`).
  - **Changed (Serializers & Bridge)**: `msgspec>=0.23.0` (`#345`), unified thread-local serializer pool (`#339`, `#342`, `#343`), L1/L2/LRU `msgspec_bridge`, and positional vectorcall hydration (`#340`, `#341`). **Breaking** `BaseStruct` and `FrozenBaseStruct` default to `gc=True` (`#344`).
  - **Changed (Data Plane & Runtime)**: Route-scoped lock-free `SQLSpecPlugin` on `DIContext`, DuckDB `prepare_cached` and clean `:memory:` defaults, SQLite `schema_epoch` column cache, 2-hop async blocking drivers, cached local storage root, and single-runtime `ObjectStoreEngine`. HTTP ingress vectored writes, compressor reuse, Python dispatch fast paths, and native Rust mount/ASGI/WSGI/RSGI hooks (`_mount_pipeline.py` rewritten onto `WsgiMountCapture`/`RsgiMountProtocol`/`AsgiStreamChannel`).
  - **Changed (Frontend, Modules & Annotations)**: Unified Rust dev HMR (`/__vertebra/hmr-boot.js`) and minified `@vertebra/client` wheel bundle (preserving all 18 root exports) with React/Vue/Svelte/Angular/A2UI/ACP speed-ups. Consolidated SQL queue and KV store internals, decomposed Python and Rust modules, and repo-wide removal of `from __future__ import annotations` (`#355`).
  - **Removed**: Unused slab `BatchWriter` (~17 MiB startup RAM), `server/_route_matcher.py`, pure-Python `_mount_pipeline.py` protocol shims, legacy PyO3 submit helpers and `init_transport` sizing args/env vars, `Request.cached_headers`, `DevMiddleware` `/__vertebra/ws`, duplicate SQL queue and KV store modules, dead `computeBackoffDelay` re-export in `@vertebra/client/src/client/types.ts`, and wheel-bundled TypeScript sourcemaps.
  - **Fixed**: MsgPack `type_encoders` (`#350`), unrenderable 500 error `media_type` (`#351`), async route `drive_native_batch` `raw_header` overhead (`#354`), `_asgi/_ws_bridge.py` owner-checked session pop and `_forward` cancellation, `BatchBridge` silent drop, dev HMR CSP/keepalive/`content-length`/watcher defects, import-map subpath resolution, and `#352` / `#353` test stability.
- Every one of the 19 closed issues (`#339`–`#356`, `#359`) appears linked in `[#NNN](https://github.com/cofin/vertebra/issues/NNN)` syntax.
- Cold-reader rule (`product-guidelines.md` §4): zero contributor `make` commands in `docs/changelog/index.md` or `CHANGELOG.md`.

## Edge Cases & Error Semantics

- Do not alter historical sections (`## 0.11.0` and earlier) in `docs/changelog/index.md` or `CHANGELOG.md`.
- Keep `diff -u CHANGELOG.md docs/changelog/index.md` limited strictly to line 3 (`documented in this file.` vs `documented on this page.`).
- Do not renumber or delete any checklist ID in `checklist.md` (existing `false-positive-suppressions.md` and `review-*/SKILL.md` reference exact IDs).
- Keep zero privacy findings, zero retired vocabulary words, and zero exclamation marks.

## Public-Seam Test Blueprint

- Verify `make review-check` and `bb validate --okf --strict --workspace . --json` validate `workflow.md` and `checklist.md` cleanly.
- Verify `make docs` renders `docs/changelog/index.md` into the Zensical site with zero warnings or broken links.
- Verify `CHANGELOG.md` and `docs/changelog/index.md` match on every line below line 3.

## Verification

```bash
make review-check
bb validate --okf --strict --workspace . --json
make docs
diff -u <(tail -n +4 CHANGELOG.md) <(tail -n +4 docs/changelog/index.md)
```

## Acceptance Criteria

- [x] `workflow.md` (`verified[0].at >= generated.at`) and `checklist.md` (`PY-03`, `PY-04`, `FFI-09`, `PERF-09`) reflect all shipped `ch01`–`ch08` conventions and pass `make review-check` and `bb validate --okf --strict --workspace . --json`.
- [x] `docs/changelog/index.md` and `CHANGELOG.md` append identical clean-break release notes under `## 0.12.0` referencing all 19 issues (`#339`–`#356`, `#359`) and `/__vertebra/hmr-boot.js`, and `make docs` exits `0`.

## Notes & Discoveries

- Heading locked to existing `## 0.12.0` in both `docs/changelog/index.md` and `CHANGELOG.md`, matching `pyproject.toml` `current_version = "0.12.0"`.
