---
type: Task
id: "ch02-framework:t19"
chapter_id: ch02-framework
title: "Update docs, changelog, and knowledge paths for chapter 2"
description: "Add the CHANGELOG entry for the security/ and params/ package splits, confirm docs reference paths resolve, and point knowledge sources at the new package paths."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: static_validation
depends_on:
  - "ch02-framework:t17"
  - "ch02-framework:t18"
read_set:
  - "CHANGELOG.md"
  - "docs/reference/auth.md"
  - "docs/reference/framework.md"
  - ".agents/bundles/knowledge/domains/framework/subdomains.md"
files:
  - CHANGELOG.md
  - docs/reference/auth.md
  - docs/reference/framework.md
  - .agents/bundles/knowledge/domains/framework/subdomains.md
  - .agents/bundles/knowledge/domains/framework/routing-and-app.md
  - .agents/bundles/knowledge/domains/framework/plugin-limitations.md
  - .agents/bundles/knowledge/patterns/python/hot-path-and-async-dispatch.md
  - .agents/bundles/knowledge/domains/agent/embeddings-limitations.md
  - .agents/bundles/knowledge/domains/agent/embeddings-and-vectors.md
  - .agents/bundles/knowledge/domains/extensions/grpc.md
tests: []
estimated_loc: 60
plan_revision: 2
plan_commit: a75234db
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-06T10:42:00Z"
last_verified_commit: e1595a6b
last_reviewed_commit: null
verification_evidence: "changelog + 7 OKF knowledge chapters synced to security/ and params/ packages, 0 stale paths"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T10:42:00Z"
commit: e1595a6b
sources:
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Requirement R9 and the Owner Approval Register"
tags:
  - framework
  - docs
  - changelog
---

# Update docs, changelog, and knowledge paths for chapter 2

## Objective & Scope Boundary

Class `equivalent`. Finalize chapter 2 docs, changelog, and knowledge paths per R9 [^root-spec]. Runs last in `ch02-framework` (after `t17` and `t18`), so all PA-04 through PA-08 and PA-30 changelog and knowledge updates from `t07`–`t11` and `t16` are already in place.

- `CHANGELOG.md`: one entry stating that `vertebra.framework.security` and `vertebra.framework.params` are now packages and that every remaining public import path is unchanged.
- `docs/reference/auth.md` and `docs/reference/framework.md`: confirm every `:::` path into `vertebra.framework.security` and `vertebra.framework.params` resolves through the package `__init__`. Change a path only if it named a private symbol.
- Knowledge: `security.py` and `params.py` no longer exist after `t14` and `t15`. Point each source and footnote that names them at the new module that holds the symbol:
  - `subdomains.md` and `routing-and-app.md` module sources at `src/py/vertebra/framework/security/__init__.py` and `src/py/vertebra/framework/params/__init__.py`.
  - `plugin-limitations.md` `SecurityPlugin` source at `src/py/vertebra/framework/security/plugin.py`.
  - `hot-path-and-async-dispatch.md` `RequestParams` source at `src/py/vertebra/framework/params/_request.py`.
  - `embeddings-limitations.md`, `embeddings-and-vectors.md`, and `grpc.md` `JWKSVerifier` sources at `src/py/vertebra/framework/security/jwt.py::JWKSVerifier`.

## Bounded Read Manifest

- Files in `read_set`
- `git grep -n 'framework/security\.py\|framework/params\.py' -- .agents/bundles/knowledge docs`

## Contracts & Edge Cases

- Present tense; no history notes in docs pages or knowledge chapters.
- Keep footnotes 1:1 with `sources:` in every edited knowledge chapter.
- Link text and relative links in knowledge tables follow the same new paths as their sources.

## Test Matrix

| Case | Check |
| --- | --- |
| No knowledge or docs file cites the deleted modules | `git grep` in Bounded Read Manifest returns no hits |
| Docs build | `make docs` once before commit (outside the 60-second gate) |

## Verification

```bash
git grep -n 'framework/security\.py\|framework/params\.py' -- .agents/bundles/knowledge docs
uv run --no-sync ruff check src/py/vertebra/framework src/py/tests/unit/framework
```

## Acceptance Criteria

- `CHANGELOG.md` has the package-split entry.
- `git grep` finds no `framework/security.py` or `framework/params.py` path under `docs/` or `.agents/bundles/knowledge/`.

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Requirement R9 and the Owner Approval Register.
