---
type: Task
id: "ch06-host-frameworks:t27"
chapter_id: ch06-host-frameworks
title: "Sync docs and knowledge for host extensions"
description: "Update CHANGELOG, docs reference pages, and extension knowledge chapters for the moved modules and removed helpers in this chapter."
worksheet_format: compact
status: stable
state: completed
priority: P3
verification_strategy: static_validation
depends_on:
  - "ch06-host-frameworks:t21"
  - "ch06-host-frameworks:t22"
read_set:
  - "CHANGELOG.md"
  - "docs/reference/extensions.md"
  - "docs/usage/extensions.md"
  - ".agents/bundles/knowledge/domains/extensions/litestar.md"
  - ".agents/bundles/knowledge/domains/extensions/grpc.md"
  - ".agents/bundles/knowledge/domains/framework/subdomains.md"
  - ".agents/bundles/knowledge/patterns/python/hot-path-and-async-dispatch.md"
  - ".agents/bundles/knowledge/gotchas/pyo3-and-python-runtime.md"
files:
  - CHANGELOG.md
  - docs/reference/extensions.md
  - docs/usage/extensions.md
  - .agents/bundles/knowledge/domains/extensions/litestar.md
  - .agents/bundles/knowledge/domains/extensions/grpc.md
  - .agents/bundles/knowledge/domains/framework/subdomains.md
  - .agents/bundles/knowledge/patterns/python/hot-path-and-async-dispatch.md
  - .agents/bundles/knowledge/gotchas/pyo3-and-python-runtime.md
tests: []
estimated_loc: 80
plan_revision: 2
plan_commit: a75234db
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-06T12:00:00Z"
last_verified_commit: fe191d6f
last_reviewed_commit: null
verification_evidence: "changelog + 5 OKF knowledge chapters synced to split host-extension paths, validate.py + review_setup validate pass"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T12:00:00Z"
commit: fe191d6f
sources:
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-host-frameworks.md
    title: "Scout audit: Host-Framework Extensions"
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Root spec requirements R1-R9 and Owner Approval Register"
tags:
  - docs
  - changelog
  - knowledge
---

# Sync docs and knowledge for host extensions

## Objective & Scope Boundary

Apply R9 for this chapter's core cleanup tasks [^root-spec]. Approved PA tasks `t23` and `t25` carry their own `CHANGELOG.md` entries (`t24` is deferred).

- `CHANGELOG.md`: one internal entry listing the new private modules (`_web/{host_bind,asgi_headers,wsgi_fastpath,state,offload,vite,docs}.py`, `litestar/{_handlers,_direct_plan,_responses,cli}.py`, `grpc/{status,framing,registry,proto,plugin}.py`) and the removed `_web/asgi_starlette.py`.
- Knowledge chapters: replace links to `litestar/fastpath.py` symbols that moved, `grpc/__init__.py` implementation links, `_web/asgi_starlette.py`, and `_web/fastpath_base.py` helpers with the new paths.
- `docs/reference/extensions.md` and `docs/usage/extensions.md`: confirm gRPC and plugin mkdocstrings paths still resolve.

## Bounded Read Manifest

- Files in `read_set`.
- `git grep -n 'asgi_starlette\|grpc/__init__\|litestar/fastpath\|fastpath_base\|litestar/plugin.py' -- docs .agents/bundles/knowledge`.

## Contracts & Edge Cases

- Knowledge chapters keep OKF `sources` and footnotes in step with any changed link.
- Write present tense only. No history notes.

## Test Matrix

| Case | Check | Expectation |
| --- | --- | --- |
| Stale paths in docs and knowledge | `git grep` from the manifest | No hit for a deleted path |

## Verification

```bash
git grep -n 'asgi_starlette' -- docs .agents/bundles/knowledge
uv run --no-sync ruff check src/py/vertebra/extensions src/py/tests/unit/extensions src/py/tests/unit/server
```

The `git grep` prints nothing. `make docs` runs at `/flow:finish`.

## Acceptance Criteria

- No doc or knowledge link points at a deleted or moved path.
- Root spec section 3 rows owned by ch06 are reflected.

Provenance: [^scout].

[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-host-frameworks.md` — Scout audit: Host-Framework Extensions.
[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec requirements R1-R9 and Owner Approval Register.
