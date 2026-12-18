---
type: Task
id: "ch12:t06"
chapter_id: ch12-packaging-and-docs
title: "Align storage, SQLSpec, and framework extension limitation chapters (#529)"
description: "Resolve contradictory create-only multipart statements in object-storage-limitations.md, remove stale extra=adk/vite and old class/floor names in sqlspec-limitations.md and framework-extension-limitations.md."
worksheet_format: compact
status: draft
state: pending
priority: medium
verification_strategy: documentation_validation
depends_on: []
read_set:
  - ".agents/bundles/knowledge/domains/storage/object-storage-limitations.md:72-99"
  - ".agents/bundles/knowledge/domains/extensions/sqlspec-limitations.md:145-215"
  - ".agents/bundles/knowledge/domains/framework/framework-extension-limitations.md:61-98"
  - "src/rs/vertebra-storage/src/store/engine.rs:1551-1645"
  - "src/py/vertebra/extensions/litestar/vite/plugin.py:23-85"
files:
  - .agents/bundles/knowledge/domains/storage/object-storage-limitations.md
  - .agents/bundles/knowledge/domains/extensions/sqlspec-limitations.md
  - .agents/bundles/knowledge/domains/framework/framework-extension-limitations.md
tests: []
estimated_loc: 150
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: storage-limits
    resource: "repo:.agents/bundles/knowledge/domains/storage/object-storage-limitations.md"
    title: "Object storage limitation chapter"
  - id: sqlspec-limits
    resource: "repo:.agents/bundles/knowledge/domains/extensions/sqlspec-limitations.md"
    title: "SQLSpec adapter, proxy, and store limitation chapter"
  - id: framework-ext-limits
    resource: "repo:.agents/bundles/knowledge/domains/framework/framework-extension-limitations.md"
    title: "Framework extension limitation chapter"
  - id: storage-engine-rs
    resource: "repo:src/rs/vertebra-storage/src/store/engine.rs::ObjectStoreEngine"
    title: "ObjectStoreEngine conditional copy, rename, and create-only multipart"
  - id: litestar-vite-plugin
    resource: "repo:src/py/vertebra/extensions/litestar/vite/plugin.py::create_vite_plugin"
    title: "Litestar Vite plugin and BundlerVitePlugin wrapper"
tags:
  - okf-docs
  - limitations
  - storage
  - sqlspec
  - framework
  - issue-529
---

## Objective & Scope Boundary

Fix contradictory and stale claims in `object-storage-limitations.md`, `sqlspec-limitations.md`, and `framework-extension-limitations.md` against live code for GitHub issue `#529` and post-`ch08`/`ch09`/`ch10` changes.

Scope boundaries:
- Edit only `.agents/bundles/knowledge/domains/storage/object-storage-limitations.md`, `.agents/bundles/knowledge/domains/extensions/sqlspec-limitations.md`, and `.agents/bundles/knowledge/domains/framework/framework-extension-limitations.md`.
- Preserve `<!-- truth: start --> ... <!-- truth: end -->` bounds (`<= 40` lines), valid `sources:` `repo:` URIs, inline `[^id]` citations, and zero standalone `---` rules.

## Bounded Read Manifest

- `.agents/bundles/knowledge/domains/storage/object-storage-limitations.md:72-99` — create-only copy/rename vs cloud multipart pre-check lines[^storage-limits]
- `.agents/bundles/knowledge/domains/extensions/sqlspec-limitations.md:145-215` — `sqlspec>=0.75.1`, `_adk/`, `extra="adk"`, `No Replica Pool`, and `Oracle Sessionless` notes[^sqlspec-limits]
- `.agents/bundles/knowledge/domains/framework/framework-extension-limitations.md:61-98` — `extra="vite"`, `VertebraVitePlugin`, `PY-07`, and `_queue_doubles.py` notes[^framework-ext-limits]
- `src/rs/vertebra-storage/src/store/engine.rs:1551-1645` and `src/rs/vertebra-storage/src/store/multipart.rs:440-472` — conditional `copy_if_not_exists` vs `PutMode::Create` multipart support[^storage-engine-rs]
- `src/py/vertebra/extensions/litestar/vite/plugin.py:23-85` — `BundlerVitePlugin` and `ensure_module("litestar_vite", package="litestar-vite")`[^litestar-vite-plugin]

## Contracts & Edge Cases

1. **`object-storage-limitations.md`**:
   - Distinguish clearly between `copy_if_not_exists` / `rename_if_not_exists` (S3 `S3CopyIfNotExists::Multipart`, R2 `cf-copy-destination-if-none-match: *`) and streaming `create_multipart` / `ObjectStoreBackend` `overwrite=False` (`LocalCreateOnlyUpload` / `MemoryCreateOnlyUpload` atomic `PutMode::Create` vs cloud/HTTP `create_multipart` behavior after `ch10` + `object_store 0.13.2`).
   - Update `ch10` storage changes (timeouts, atomic rename, GCS CMEK presigning, ranged reads with `expected_sha256`).
2. **`sqlspec-limitations.md`**:
   - Update dependency floor references (`sqlspec>=0.75.1` -> live `pyproject.toml` floor after `ch09`, e.g. `>=0.76.2`).
   - Replace `_adk/` with `adk/` and remove the nonexistent `extra="adk"` claim (`ensure_module("sqlspec.extensions.adk.memory.store", package="google-adk")` uses the app-installed package with no Vertebra `adk` extra).
   - Update `No Replica Pool`, `Oracle Sessionless`, and `ProxyAsyncConfig` notes to match `ch04` (`vertebra._oracle` sessionless support) and `ch09` (`SQLSpecPlugin` read routing/replica pool keys and proxy/native parity).
3. **`framework-extension-limitations.md`**:
   - Replace `ensure_module("litestar_vite", extra="vite")`, `VertebraVitePlugin`, and the stale `PY-07` allowlist warning with live `ensure_module("litestar_vite", package="litestar-vite")` and `BundlerVitePlugin` (moving non-limit behavioral notes out if resolved).
   - Update `_queue_doubles.py`, `SharedQueue`, FastAPI/Starlette `init_app`, and Litestar/generic controller notes to match `ch08`–`ch10` live code.

## Test Matrix

- Every resolved item matches live Python/Rust source and `pyproject.toml`.
- `bb okf validate --strict --json` reports zero errors or broken source references.

## Verification

- `bb okf validate --strict --json`
- `make review-check`

## Acceptance Criteria

- Create-only multipart semantics in `object-storage-limitations.md` are internally consistent and match `engine.rs`/`multipart.rs`.
- Zero references to nonexistent `extra="adk"` or `extra="vite"`, `_adk/`, `VertebraVitePlugin`, or old `sqlspec>=0.75.1` floors remain.
- `bb okf validate --strict --json` passes with zero findings.
