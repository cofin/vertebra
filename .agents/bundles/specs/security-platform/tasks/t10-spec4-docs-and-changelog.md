---
okf_version: "0.2"
kind: task
flow_id: security-platform
task_id: t10
title: Security User Guides, CLI Reference Sync, and Changelogs
state: completed
commit: 09e3439b
sources:
  - id: framework_docs
    path: ../../../../../docs/usage/framework-features.md
  - id: identity_docs
    path: ../../../../../docs/usage/native-webview-identity.md
  - id: auth_ref
    path: ../../../../../docs/reference/auth.md
  - id: changelog
    path: ../../../../../CHANGELOG.md
---

# t10: Security User Guides, CLI Reference Sync, and Changelogs

## Scope

Document the Spec 4 security platform and synchronize CLI/API reference and changelogs[^framework_docs][^identity_docs][^auth_ref][^changelog]:
- Update `docs/usage/framework-features.md` (DI-in-Guards, `SecureController`/`PublicController`, layered `auth=` policies, `CurrentUser[T]`, `AuthorizationSnapshot`, `SecurityHeadersConfig.hardened()`, `csp_nonce`, policy-driven CSRF & `csrf_exempt_header_credentials`, shared `RateLimitStore`, `AccessTokenRevocationStore`).
- Update `docs/usage/native-webview-identity.md` (local accounts, RFC 6238 TOTP MFA, API keys, `OAuthAccountService` encrypted vault, `WebViewOriginPolicy.allowed_native_origins`, general WebSocket connect tokens).
- Keep `docs/reference/auth.md` HTML `<= 120,000` bytes, regenerate `docs/reference/cli.md` (adding `vtb security routes`), and update `CHANGELOG.md` and `docs/changelog/index.md`.

## Verification

- `gmake docs`
- `uv run --no-sync pytest src/py/tests/unit/docs -q`

[^framework_docs]: `docs/usage/framework-features.md`
[^identity_docs]: `docs/usage/native-webview-identity.md`
[^auth_ref]: `docs/reference/auth.md`
[^changelog]: `CHANGELOG.md`
