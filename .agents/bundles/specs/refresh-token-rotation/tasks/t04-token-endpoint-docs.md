---
type: Task
id: refresh-token-rotation:t04
chapter_id: null
title: Usage, reference, and knowledge docs for token endpoints
description: Document cookie-safe delivery, the built-in refresh and logout endpoints, the cookieless CSRF flag, and the new CLI label across usage docs, API reference, both changelog copies, and the framework subdomains chapter.
status: stable
state: pending
priority: P2
verification_strategy: documentation_validation
worksheet_format: compact
depends_on: ["refresh-token-rotation:t03"]
read_set:
  - docs/usage/native-webview-identity.md
  - docs/usage/framework-features.md
  - docs/reference/auth.md
  - .agents/bundles/knowledge/domains/framework/subdomains.md
  - docs/changelog/index.md
  - CHANGELOG.md
  - src/py/vertebra/framework/security/refresh_tokens.py
  - src/py/vertebra/framework/security/_token_endpoints.py
  - src/py/vertebra/framework/security/_config.py
files:
  - docs/usage/native-webview-identity.md
  - docs/usage/framework-features.md
  - docs/reference/auth.md
  - .agents/bundles/knowledge/domains/framework/subdomains.md
  - docs/changelog/index.md
  - CHANGELOG.md
tests: []
estimated_loc: 160
plan_revision: 2
plan_commit: 06acb8fb6
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: identity-guide
    resource: repo:docs/usage/native-webview-identity.md
    title: Identity, local accounts, passkeys, and OAuth usage guide
  - id: framework-guide
    resource: repo:docs/usage/framework-features.md
    title: DI, security, and OpenAPI usage guide
  - id: auth-reference
    resource: repo:docs/reference/auth.md
    title: Authentication API reference
  - id: subdomains-chapter
    resource: repo:.agents/bundles/knowledge/domains/framework/subdomains.md
    title: Framework subdomains knowledge chapter
  - id: docs-changelog
    resource: repo:docs/changelog/index.md
    title: Published docs changelog
  - id: root-changelog
    resource: repo:CHANGELOG.md
    title: Root hand-written changelog copy
tags: [docs, security, refresh-tokens, okf]
---

## Objective & Scope Boundary

Describe the shipped behavior from `t01`-`t03` in present tense.
Edit only the six files listed.

## Bounded Read Manifest

- `native-webview-identity.md`[^identity-guide]: "First-Party Auth Sessions" for example style; insert the new section after it.
- `framework-features.md`[^framework-guide]: "CSRF, Security Headers & CSP Nonces" and "Route Security Posture CLI".
- `auth.md`[^auth-reference]: "Refresh Tokens & Cookie JWT Auth" mkdocstrings blocks.
- `subdomains.md`[^subdomains-chapter]: "Refresh Tokens and Cookie Delivery", the `SecurityPlugin` plugin-table row, `sources:`, and footnotes.
- `docs/changelog/index.md`[^docs-changelog] and `CHANGELOG.md`[^root-changelog]: the 0.12.0 "Refresh-token rotation" entry for #306. The root file is a separate hand-written copy.
- Final signatures in `refresh_tokens.py`, `src/py/vertebra/framework/security/_token_endpoints.py`, and `src/py/vertebra/framework/security/_config.py`.

## Contracts & Edge Cases

- `native-webview-identity.md`: add `## Refresh Tokens for Browser and Native Clients` with one runnable Python example wiring `LocalAccessTokenIssuer`, `RefreshTokenService`, `TokenPairService`, and `SecurityPlugin(token_pairs=..., token_routes=TokenRouteConfig())`, an app login handler using `deliver`, a status table copied from root `spec.md` section 2.4, and a short native-client request example.
- `framework-features.md`: one bullet on route opt `csrf_exempt_cookieless`, and the `required (cookieless-exempt)` label in the CLI section.
- `auth.md`: mkdocstrings blocks for `TokenDelivery`, `CookieTokenResponse`, `RefreshTokenRequest`, `TokenErrorResponse` (module `refresh_tokens`) and `TokenRouteConfig` (public path `vertebra.framework.security.TokenRouteConfig`), using the existing `heading_level: 4`, `members: false`, `summary: false` options.
- `subdomains.md`: rewrite the refresh section in present tense; add `sources:` entries and matching `[^id]:` footnotes for `_token_endpoints.py` and the new e2e test; bump `verified` only through the normal Flow sync.
- `docs/changelog/index.md` and `CHANGELOG.md`: extend the #306 entry, identically in both files, with `TokenDelivery`, `CookieTokenResponse`, `RefreshTokenRequest`, `TokenErrorResponse`, `TokenRouteConfig`, `SecurityPlugin(token_pairs=, token_routes=)`, the `csrf_exempt_cookieless` route option, and the `required (cookieless-exempt)` label in `vtb security routes`. Describe only what changed, with no internal ceremony.
- Example code: no inline `#` comments, env-var secrets with dev fallbacks like existing examples, no internal hostnames or private paths.
- No standalone `---` rules, no history notes, no `~~`.

## Test Matrix

- `flow okf validate .agents/bundles` passes with no findings in `subdomains.md`.
- Every symbol named in the docs exists in `vertebra.framework.security.__all__`.
- `grep -c TokenRouteConfig docs/changelog/index.md CHANGELOG.md` reports a match in both files, and the two #306 lines are identical.
- Python example parses: `uv run --no-sync python -c "import ast,sys; ast.parse(sys.stdin.read())"` on the extracted snippet.

## Verification

```bash
flow okf validate .agents/bundles
uv run --no-sync python -c "import vertebra.framework.security as s; [getattr(s, n) for n in ('TokenDelivery','CookieTokenResponse','RefreshTokenRequest','TokenErrorResponse','TokenRouteConfig')]"
```

`make docs` runs at `/flow:finish`, not in the chapter gate.

## Acceptance Criteria

- All six files describe the endpoints, DTOs, CSRF flag, and CLI label accurately and in present tense.
- Root `spec.md` section 3 counter reads `[6/6 files documented]`.
- OKF validation passes.

[^identity-guide]: repo:docs/usage/native-webview-identity.md
[^framework-guide]: repo:docs/usage/framework-features.md
[^auth-reference]: repo:docs/reference/auth.md
[^subdomains-chapter]: repo:.agents/bundles/knowledge/domains/framework/subdomains.md
[^docs-changelog]: repo:docs/changelog/index.md
[^root-changelog]: repo:CHANGELOG.md
