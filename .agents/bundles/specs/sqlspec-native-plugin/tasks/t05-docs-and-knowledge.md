---
type: Task
id: sqlspec-native-plugin:t05
chapter_id: null
title: Docs, changelog, and knowledge updates
description: Describe distinct driver-type injection, replica and routing session keys, and factory option forwarding in the usage guides, both 0.12.0 changelog entries, and both SQLSpec knowledge chapters.
status: stable
state: pending
priority: P2
verification_strategy: documentation_validation
worksheet_format: compact
depends_on: [sqlspec-native-plugin:t01, sqlspec-native-plugin:t02, sqlspec-native-plugin:t03, sqlspec-native-plugin:t04]
read_set:
  - .agents/bundles/specs/sqlspec-native-plugin/spec.md
  - src/py/vertebra/extensions/sqlspec/native.py
  - src/py/vertebra/extensions/sqlspec/plugin.py
  - docs/usage/extensions.md
  - docs/usage/databases.md
  - docs/changelog/index.md
  - CHANGELOG.md
  - .agents/bundles/knowledge/domains/extensions/sqlspec-alchemy-and-dialects.md
  - .agents/bundles/knowledge/domains/extensions/sqlspec-limitations.md
files:
  - docs/usage/extensions.md
  - docs/usage/databases.md
  - docs/changelog/index.md
  - CHANGELOG.md
  - .agents/bundles/knowledge/domains/extensions/sqlspec-alchemy-and-dialects.md
  - .agents/bundles/knowledge/domains/extensions/sqlspec-limitations.md
tests: []
estimated_loc: 75
plan_revision: 2
plan_commit: 06acb8fb6
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: docs-extensions
    resource: repo:docs/usage/extensions.md
    title: "Extensions usage guide"
  - id: docs-databases
    resource: repo:docs/usage/databases.md
    title: "Databases usage guide"
  - id: changelog
    resource: repo:docs/changelog/index.md
    title: "0.12.0 changelog"
  - id: root-changelog
    resource: repo:CHANGELOG.md
    title: "Root changelog copy"
  - id: kb-sqlspec
    resource: repo:.agents/bundles/knowledge/domains/extensions/sqlspec-alchemy-and-dialects.md
    title: "SQLSpec extension knowledge chapter"
  - id: kb-sqlspec-limits
    resource: repo:.agents/bundles/knowledge/domains/extensions/sqlspec-limitations.md
    title: "SQLSpec limitations knowledge chapter"
tags: [docs, okf, sqlspec]
---

# t05 — Docs, changelog, and knowledge updates

## Objective & Scope Boundary

Implement R13 from the spec and complete the section 3 checklist.
Write present-tense, user-facing prose. Do not mention task ids, chapters, or test narration in `docs/**` or the changelog.

In scope: the six files in `files:`.
Out of scope: `docs/reference/extensions.md`, which renders the plugin and factory from docstrings.

## Bounded Read Manifest

- `docs/usage/extensions.md` — the "Native Vertebra plugin" bullet and the SQLSpec example [^docs-extensions].
- `docs/usage/databases.md` — the `SQLSpecPlugin` example and the Litestar factory paragraph [^docs-databases].
- `docs/changelog/index.md` — the 0.12.0 "Added" bullet for #307 [^changelog].
- `CHANGELOG.md` — the matching #307 bullet in the root copy [^root-changelog].
- `sqlspec-alchemy-and-dialects.md` — truth block, factory table row, and "Native `SQLSpecPlugin`" section [^kb-sqlspec].
- `sqlspec-limitations.md` — truth block and "Operational Boundaries" [^kb-sqlspec-limits].

## Contracts & Edge Cases

- `extensions.md`: state that each driver type held by one config injects by type, and shared types inject by type only for the default binding. List `replica_session_key`, `replica_connection_key`, and `routing_session_key` with their defaults. Extend the example with a `db_replica_session` read.
- `databases.md`: add one sentence on multi-config typing and one on `create_sqlspec_plugin` forwarding extra options to the selected plugin.
- Changelogs: extend the existing #307 bullet in `docs/changelog/index.md`, then make the `CHANGELOG.md` bullet identical. Do not add a second bullet to either file.
- `sqlspec-alchemy-and-dialects.md`: update the "Per-config settings", "Wiring", and "Transactions" bullets, and the factory row. Keep the truth block at 40 lines or fewer. Append a `verified:` entry only at closeout, with the real commit SHA.
- `sqlspec-limitations.md`: add a native plugin bullet. The native plugin provides no routing middleware (headers, primary-pin cookies), no replica pool key, and no type keys for replica or routing sessions. Brokered `ProxyAsyncConfig` forwards the wrapped config's `driver_type`, while its sessions are proxy drivers.
- Every new `sources:` id in a knowledge chapter gets exactly one matching `[^id]:` footnote. Use `repo:` URIs for symbols that exist after t01 to t04.
- No standalone `---` rules, no `Revision History`, no `~~`.

## Test Matrix

| Check | Command | Pass condition |
| --- | --- | --- |
| OKF bundle | `flow okf validate .agents/bundles` | No errors in the two chapters |
| Review manifests | `make review-check` | Exit 0 |
| Example imports | `uv run --no-sync python -c "from vertebra import NamedDependency, TypeDependency, Vertebra, post; from vertebra.extensions.sqlspec import PostgresAsyncConfig, PostgresAsyncDriver, SQLiteAsyncConfig, SQLiteAsyncDriver, SQLSpecPlugin"` | Exit 0 |

## Verification

```bash
flow okf validate .agents/bundles
make review-check
```

## Acceptance Criteria

- [ ] Section 3 of the spec reads `[6/6 files documented]`.
- [ ] The #307 bullet is identical in `docs/changelog/index.md` and `CHANGELOG.md`.
- [ ] Docs describe only shipped behaviour, in present tense.
- [ ] Both knowledge chapters validate.

[^docs-extensions]: repo:docs/usage/extensions.md
[^docs-databases]: repo:docs/usage/databases.md
[^changelog]: repo:docs/changelog/index.md
[^root-changelog]: repo:CHANGELOG.md
[^kb-sqlspec]: repo:.agents/bundles/knowledge/domains/extensions/sqlspec-alchemy-and-dialects.md
[^kb-sqlspec-limits]: repo:.agents/bundles/knowledge/domains/extensions/sqlspec-limitations.md
