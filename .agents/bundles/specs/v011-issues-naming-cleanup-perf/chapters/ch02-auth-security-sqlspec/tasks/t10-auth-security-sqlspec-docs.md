---
type: Task
id: "ch02-auth-security-sqlspec:t10"
chapter_id: ch02-auth-security-sqlspec
title: "Reference and usage documentation for passkey signup, refresh tokens, and SQLSpecPlugin"
description: "Document passkey signup, JWT refresh-token rotation with dual cookie/Bearer auth, and native SQLSpecPlugin in user and API reference docs."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: documentation_validation
depends_on:
  - "ch02-auth-security-sqlspec:t01"
  - "ch02-auth-security-sqlspec:t06"
  - "ch02-auth-security-sqlspec:t08"
  - "ch02-auth-security-sqlspec:t09"
read_set:
  - "docs/reference/auth.md:145-200"
  - "docs/reference/extensions.md:31-74"
  - "docs/usage/databases.md:145-195"
  - "docs/usage/extensions.md:120-155"
files:
  - docs/reference/auth.md
  - docs/reference/extensions.md
  - docs/usage/databases.md
  - docs/usage/extensions.md
tests: []
estimated_loc: 100
plan_revision: 1
plan_commit: 13bb251
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: src-docs-auth
    resource: docs/reference/auth.md
    title: "Authentication API reference"
  - id: src-docs-ref-extensions
    resource: docs/reference/extensions.md
    title: "Extensions API reference"
  - id: src-docs-databases
    resource: docs/usage/databases.md
    title: "Databases usage guide"
  - id: src-docs-extensions
    resource: docs/usage/extensions.md
    title: "Extensions usage guide"
tags:
  - documentation
  - auth
  - security
  - sqlspec
---

# Task t10 — Reference and usage documentation for passkey signup, refresh tokens, and SQLSpecPlugin

## Objective & Scope Boundary

Update user and API reference documentation to cover passwordless passkey signup (`#305`), rotating JWT refresh tokens and dual cookie/Bearer authentication (`#306`), and native `SQLSpecPlugin` with `vtb sqlspec` CLI without Litestar (`#307`).

Out of scope: editing Python source files, tests, or `.agents/bundles/knowledge/**` chapters (deferred to closeout). Keep user documentation written for a cold reader without contributor `make` commands.

## Bounded Read Manifest

- `docs/reference/auth.md:145-200` — Passkeys section and `PasskeyService` member list [^src-docs-auth].
- `docs/reference/extensions.md:31-74` — `## SQLSpec Integration` API reference section [^src-docs-ref-extensions].
- `docs/usage/databases.md:145-195` — SQLSpec integration example currently showing Litestar only [^src-docs-databases].
- `docs/usage/extensions.md:120-155` — SQLSpec extension overview and example [^src-docs-extensions].

## Contracts & Edge Cases

- **`docs/reference/auth.md`**:
  - Add `PasskeySignupResult` and add `begin_signup` and `finish_signup` to the `PasskeyService` `members:` list.
  - Add a `## Refresh Tokens & Cookie JWT Auth` section referencing `vertebra.framework.security.refresh_tokens.RefreshTokenConfig`, `RefreshTokenService`, `TokenCookieConfig`, `TokenPair`, and `TokenPairService`.
- **`docs/reference/extensions.md`**:
  - Under `## SQLSpec Integration`, add `::: vertebra.extensions.sqlspec.native.SQLSpecPlugin` and `::: vertebra.extensions.sqlspec.plugin.create_sqlspec_plugin` alongside the existing adapter, proxy, and provider entries.
- **`docs/usage/databases.md`**:
  - Show native `SQLSpecPlugin` wired directly into `Vertebra(route_handlers=[...], plugins=[SQLSpecPlugin(db_config)])` without importing `litestar`, injecting `TypeDependency[PostgresAsyncDriver]`.
  - Retain a concise Litestar note showing `create_sqlspec_plugin(db_config, framework="litestar")`.
- **`docs/usage/extensions.md`**:
  - Document native `SQLSpecPlugin` (pool lifecycle, `extension_config["vertebra"]` with `"litestar"` fallback, request-scoped transaction commit/rollback, `vtb sqlspec` CLI) alongside `create_sqlspec_plugin(..., framework="litestar")` and `SQLSpecStore`.
- Verify every mkdocstrings symbol path matches the exact post-`ch01` and `ch02` module paths so `make docs` resolves with zero unresolved references.

## Test Matrix

- `make docs` validates public `.pyi` docstrings, CLI docs, diagrams, mkdocstrings symbol resolution, and Zensical site generation with exit code `0`.

## Verification

```bash
make docs
```

## Acceptance Criteria

- [ ] `docs/reference/auth.md` documents `PasskeySignupResult`, `begin_signup`, `finish_signup`, and refresh-token service symbols.
- [ ] `docs/reference/extensions.md` documents `::: vertebra.extensions.sqlspec.native.SQLSpecPlugin` and `::: vertebra.extensions.sqlspec.plugin.create_sqlspec_plugin` under `## SQLSpec Integration`.
- [ ] `docs/usage/databases.md` and `docs/usage/extensions.md` show native `SQLSpecPlugin` on `Vertebra` without Litestar, `vtb sqlspec` CLI, and `create_sqlspec_plugin(..., framework="litestar")`.
- [ ] `make docs` succeeds with zero warnings or broken references and zero contributor `make` commands appear in user docs.

[^src-docs-auth]: `docs/reference/auth.md` — Authentication API reference.
[^src-docs-ref-extensions]: `docs/reference/extensions.md` — Extensions API reference.
[^src-docs-databases]: `docs/usage/databases.md` — Databases usage guide.
[^src-docs-extensions]: `docs/usage/extensions.md` — Extensions usage guide.
