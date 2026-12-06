---
type: Task
id: "ch01-server-runtime:t19"
chapter_id: ch01-server-runtime
title: "Update docs, changelog, and knowledge"
description: "Record the moved HandlerSpec path and internal dispatch changes in the changelog, and rewrite knowledge chapters that cite the partition_batch prefix fallback or the pre-split server/_dispatch.py and worker.py paths."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: static_validation
depends_on:
  - "ch01-server-runtime:t13"
  - "ch01-server-runtime:t18"
read_set:
  - "docs/changelog/index.md"
  - "CHANGELOG.md"
  - ".agents/bundles/knowledge/patterns/python/hot-path-and-async-dispatch.md"
  - ".agents/bundles/knowledge/architecture/runtime/platform-and-lifecycle.md"
  - ".agents/bundles/knowledge/architecture/runtime/topologies-and-embedding.md"
  - ".agents/bundles/knowledge/architecture/worker/asgi-and-wsgi-runners.md"
  - ".agents/bundles/knowledge/architecture/worker/pyo3-ffi-and-batch-dispatch.md"
  - ".agents/bundles/knowledge/domains/server/worker-and-protocols.md"
  - ".agents/bundles/knowledge/domains/server/dispatch-and-runtime-logging-limitations.md"
  - ".agents/bundles/knowledge/domains/framework/plugin-limitations.md"
  - ".agents/bundles/knowledge/gotchas/pyo3-and-python-runtime.md"
  - ".agents/bundles/knowledge/patterns/python/module-and-class-layout.md"
  - ".agents/skills/python-framework/references/routing-di-and-extensions.md"
files:
  - docs/changelog/index.md
  - CHANGELOG.md
  - .agents/bundles/knowledge/patterns/python/hot-path-and-async-dispatch.md
  - .agents/bundles/knowledge/architecture/runtime/platform-and-lifecycle.md
  - .agents/bundles/knowledge/architecture/runtime/topologies-and-embedding.md
  - .agents/bundles/knowledge/architecture/worker/asgi-and-wsgi-runners.md
  - .agents/bundles/knowledge/architecture/worker/pyo3-ffi-and-batch-dispatch.md
  - .agents/bundles/knowledge/domains/server/worker-and-protocols.md
  - .agents/bundles/knowledge/domains/server/dispatch-and-runtime-logging-limitations.md
  - .agents/bundles/knowledge/domains/framework/plugin-limitations.md
  - .agents/bundles/knowledge/gotchas/pyo3-and-python-runtime.md
  - .agents/bundles/knowledge/patterns/python/module-and-class-layout.md
  - .agents/skills/python-framework/references/routing-di-and-extensions.md
tests:
  - src/py/tests/unit/docs/test_examples.py
estimated_loc: 140
plan_revision: 2
plan_commit: a75234db
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-06T06:22:00Z"
last_verified_commit: 42790b7e
last_reviewed_commit: null
verification_evidence: "docs/changelog/knowledge synced, pytest test_examples 20/20, review_setup validate & catalog lint exit 0"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T06:22:00Z"
commit: 42790b7e
sources:
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "R9 and the documentation plan"
  - id: hot-path-pattern
    resource: .agents/bundles/knowledge/patterns/python/hot-path-and-async-dispatch.md
    title: "Hot-path dispatch pattern"
  - id: batch-dispatch
    resource: .agents/bundles/knowledge/architecture/worker/pyo3-ffi-and-batch-dispatch.md
    title: "PyO3 FFI and batch dispatch architecture"
tags:
  - docs
  - knowledge
  - changelog
---

# Update docs, changelog, and knowledge

## Objective & Scope Boundary

Bring docs and knowledge in step with the chapter's completed tasks per R9 [^root-spec]. Runs last in `ch01-server-runtime` (after `t13` and `t18`), so PA-01 through PA-04 changelog and knowledge updates from `t06`–`t10` and `t13` are already in place, and `docs/reference/server.md` is already updated by `t12`.

R10 note: `.agents/skills/python-framework/references/routing-di-and-extensions.md` sits outside the knowledge tree. This task edits only its `server/_dispatch.py` path citations.

## Bounded Read Manifest

- `docs/changelog/index.md` top section and `CHANGELOG.md`, which carries release notes.
- `hot-path-and-async-dispatch.md` lines that cite the `partition_batch` prefix fallback, `_CONTEXT_CACHE`, and the `HandlerSpec` snippet [^hot-path-pattern].
- `asgi-and-wsgi-runners.md` and `pyo3-ffi-and-batch-dispatch.md` lines that say "longest boundary-safe prefix" fallback, and their `server/_dispatch.py` links for `HandlerSpec`, `compile_handler_table`, `_submit_coerced`, and `_coerce_response` [^batch-dispatch].
- `platform-and-lifecycle.md` "Sharded ASGI Mounts" bullet and `worker-and-protocols.md` rows naming moved symbols.
- Every other hit of the verification grep below.

## Contracts & Edge Cases

- Changelog entries for internal changes users may notice: `HandlerSpec` and `compile_handler_spec` moved to `vertebra.server._handler_spec`; `partition_batch` no longer falls back to path-prefix mount matching and takes compiled `HandlerSpec` entries only. Write both in `docs/changelog/index.md` and `CHANGELOG.md`.
- Each `server/_dispatch.py` link moves to the module that now holds the symbol, per the chapter spec's module table. Links to `BatchDispatchPlan`, `partition_batch`, and `dispatch_batch` stay on `server/_dispatch.py`.
- `_AsgiMountRunner`, `_instantiate_mount_runners`, and `_build_mount_adapters` links move to `server/_mounts.py`.
- Remove "with longest boundary-safe prefix fallback" wording; mounts resolve only through `MOUNT_HANDLER_BASE | mount_idx`.
- Update any remaining `_CONTEXT_CACHE` or process-global `_BACKGROUND_STREAM_TASKS` citations to reflect pre-merged per-route exception contexts and per-loop stream-task tracking.
- Knowledge chapters: present tense, current state only, no history words. Keep footnotes 1:1 with `sources:`, and update `sources:` resource paths that point at moved symbols.
- Update each knowledge chapter's `verified:` list with this commit only if its frontmatter already carries that key.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Stale path search | First command below | Each remaining hit names a symbol that still lives in `server/_dispatch.py` |
| Prefix fallback search | Second command below | No output |
| Docs examples | `test_examples.py` | Passes |
| Bundle validation | `/flow:validate` | No errors for edited chapters |

## Verification

```bash
git grep -n "server/_dispatch.py\|server/worker.py#\|_AsgiMountRunner" -- docs .agents/bundles/knowledge .agents/skills AGENTS.md ':!docs/changelog'
git grep -n -i "boundary-safe prefix\|prefix matching fallback" -- docs .agents/bundles/knowledge .agents/skills AGENTS.md ':!docs/changelog'
uv run --no-sync pytest src/py/tests/unit/docs/test_examples.py -q --tb=short
```

## Acceptance Criteria

- Every `server/_dispatch.py` citation names a symbol defined there.
- The prefix-fallback search prints nothing.
- Edited knowledge chapters pass `/flow:validate`.

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — R9 and the documentation plan.
[^hot-path-pattern]: `.agents/bundles/knowledge/patterns/python/hot-path-and-async-dispatch.md` — Hot-path dispatch pattern.
[^batch-dispatch]: `.agents/bundles/knowledge/architecture/worker/pyo3-ffi-and-batch-dispatch.md` — PyO3 FFI and batch dispatch architecture.
