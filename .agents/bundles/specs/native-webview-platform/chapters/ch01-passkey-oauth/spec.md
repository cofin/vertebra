---
type: Spec
flow_id: native-webview-platform
title: Passkeys, OAuth2 and native app associations
description: Passkeys, OAuth2 and native app associations.
status: stable
state: completed
planning_quality: standard
plan_revision: 1
plan_commit: f0075cc4
planning_status: complete
has_chapters: false
chapter_id: ch01-passkey-oauth
parent_flow: native-webview-platform
depends_on_chapters: []
current_task: null
generated: {by: flow/0.35.0, at: "2026-11-29T00:07:20.489060+00:00"}
sources:
  - id: upstream-issue
    resource: https://github.com/cofin/vertebra/issues/167
    title: Vertebra issue 167
tags: [native-webview, platform]
last_reviewed_commit: 4a66a64f
---
# Passkeys, OAuth2 and native app associations

<!-- truth: start -->
A Vertebra application can verify a passkey registration or sign-in, or accept a login from a configured OAuth/OIDC provider. Authentication builds on the existing `Principal`, `SecurityContext` and guard contracts. Applications supply storage, account recovery/linking policy and session/token issuer callbacks. The project ships browser-cookie and native deep-link integration examples that invoke those callbacks.

#### Implementation

1. Add opt-in passkey helpers for registration and assertion options and verification. Use the maintained `webauthn` verifier from `py_webauthn` behind an extra. Admit the dependency after import and representative ceremony checks on the supported Python and free-threaded matrix. Expose typed `msgspec.Struct` request and response DTOs through `vtb js generate-types`. Require explicit RP ID and origin configuration, a trusted authenticated user for registration, and user verification for registration and sign-in. Accept exact HTTPS origins and platform-attested native origins, including Android signing-certificate origins derived from configured fingerprints. Apple native flows use the associated RP domain. A native app with a custom OAuth redirect uses its platform credential origin for WebAuthn. [Android passkey origin verification](https://developer.android.com/identity/passkeys/architecture), [Apple passkeys](https://developer.apple.com/documentation/authenticationservices/supporting-passkeys) Default to discoverable credentials and no attestation. Validate origin and RP ID via the verifier. Persist credential ID, public key, owner, sign counter, and device/backup metadata through app-provided storage. Apply the verifier's defined counter policy and include zero-counter synced passkeys in fixtures. [WebAuthn Level 3](https://www.w3.org/TR/webauthn-3/), [verifier API](https://github.com/duo-labs/py_webauthn)
2. Define explicit per-app interfaces for short-lived transactions and credentials. Bind each challenge to the ceremony, tenant and owner or anonymous login transaction, and permitted origin. Require atomic one-use consumption and registration uniqueness/counter update across workers. Provide an in-process test store and documented atomic storage contracts for `KeyValueStore` and SQL adapters. A production adapter must expose atomic consumption and conditional credential updates. Store account identity by an app-defined stable ID. Compare WebAuthn user handles against credential ownership and use a consistent public failure response for failed sign-ins.
3. Add authorization-code OAuth and OIDC helpers with PKCE `S256`. Generate and persist state, verifier, redirect URI, issuer and OIDC nonce in a short-lived, single-use transaction. Bind the callback to the same initiation context and reject unconfigured providers and redirect URIs. Configure discovery and token endpoints from trusted issuer configuration. Require HTTPS except RFC 8252 loopback redirect handling, verify issuer mix-up protection, and avoid logging secrets. In OIDC mode, verify the ID token signature, issuer, audience, expiry, nonce and applicable authorized-party claim before mapping the user by `(iss, sub)`. Normalize Google, Sign in with Apple and custom OIDC profiles from verified claims, and GitHub and Discord profiles from their authenticated user endpoints. Normalize optional display/contact fields separately from the stable provider subject. Native apps authorize in the OS browser, using `ASWebAuthenticationSession` on Apple platforms, and prefer a registered claimed HTTPS redirect. Support provider-registered desktop loopback and reverse-domain custom-scheme callbacks where appropriate. A native callback carries an authorization code or single-use application handoff code, with the access token delivered only by the authenticated exchange. For providers that require a confidential HTTPS callback and lack upstream S256, permit an explicit confidential provider adapter with a separate app-side S256-bound handoff. No provider silently downgrades a requested S256 transaction. Preserve provider-specific transport requirements, including Apple `form_post`. [Apple token validation](https://developer.apple.com/documentation/signinwithapplerestapi/generate-and-validate-tokens), [Apple authentication session](https://developer.apple.com/documentation/authenticationservices/aswebauthenticationsession), [OAuth Security BCP](https://www.rfc-editor.org/rfc/rfc9700), [PKCE](https://www.rfc-editor.org/rfc/rfc7636), [OAuth for Native Apps](https://www.rfc-editor.org/rfc/rfc8252), [OIDC ID token validation](https://openid.net/specs/openid-connect-core-1_0.html#IDTokenValidation)
4. Add explicit helpers for `/.well-known/apple-app-site-association` and `/.well-known/assetlinks.json`. Render validated, deterministic JSON at the configured HTTPS domain with `200`, `application/json`, and no redirect. Configure Apple app IDs and `webcredentials` and Android package names, SHA-256 signing fingerprints and `delegate_permission/common.get_login_creds`. Support universal/app-link relations through explicit configuration. Publish example entitlements and digital-asset setup for the RP site. Exercise a secure browser ceremony and test native origin allowlists and owned-domain associations with platform-derived fixtures. [Apple passkeys](https://developer.apple.com/documentation/authenticationservices/supporting-passkeys), [associated domains](https://developer.apple.com/documentation/xcode/supporting-associated-domains), [Android credential association](https://developer.android.com/identity/credential-manager/prerequisites)

#### Acceptance

- A browser virtual authenticator registers and asserts a valid discoverable credential. Signature, RP ID, exact origin, tenant/owner mismatch, expiration, replay, required user verification, and racing transactions have explicit tests. Concurrent successful assertions cannot roll stored counters backward.
- An external-provider fixture proves authorization and exchange use the same registered redirect and an `S256` verifier. Mismatched state, issuer, nonce, audience, reused callbacks, and provider errors fail before account or session material is issued. Fixtures cover each provider profile mapper, expected native callback URL binding, and one-use native token exchange. Browser integration issues an app-supplied HTTP-only secure cookie on success. Include Apple confidential flow and missing/downgraded PKCE cases.
- Both well-known endpoints are absent by default. An opt-in HTTPS fixture checks the platform schemas, exact paths, and MIME/status with no redirect. Configured routes respect normal application collision rules.
- Generated TypeScript compiles against the passkey DTOs. The existing guard and cookie/CSRF regression tests and a two-app transaction/configuration isolation test pass. Metrics use bounded ceremony/outcome labels and traces carry no secrets or subject/token data.
<!-- truth: end -->

## 1. Specification, Context & Provenance

Follow the existing tracked scope. [^upstream-issue]

## 2. Requirements, Concrete Contracts & Architecture

A Vertebra application can verify a passkey registration or sign-in, or accept a login from a configured OAuth/OIDC provider. Authentication builds on the existing `Principal`, `SecurityContext` and guard contracts. Applications supply storage, account recovery/linking policy and session/token issuer callbacks. The project ships browser-cookie and native deep-link integration examples that invoke those callbacks.

#### Implementation

1. Add opt-in passkey helpers for registration and assertion options and verification. Use the maintained `webauthn` verifier from `py_webauthn` behind an extra. Admit the dependency after import and representative ceremony checks on the supported Python and free-threaded matrix. Expose typed `msgspec.Struct` request and response DTOs through `vtb js generate-types`. Require explicit RP ID and origin configuration, a trusted authenticated user for registration, and user verification for registration and sign-in. Accept exact HTTPS origins and platform-attested native origins, including Android signing-certificate origins derived from configured fingerprints. Apple native flows use the associated RP domain. A native app with a custom OAuth redirect uses its platform credential origin for WebAuthn. [Android passkey origin verification](https://developer.android.com/identity/passkeys/architecture), [Apple passkeys](https://developer.apple.com/documentation/authenticationservices/supporting-passkeys) Default to discoverable credentials and no attestation. Validate origin and RP ID via the verifier. Persist credential ID, public key, owner, sign counter, and device/backup metadata through app-provided storage. Apply the verifier's defined counter policy and include zero-counter synced passkeys in fixtures. [WebAuthn Level 3](https://www.w3.org/TR/webauthn-3/), [verifier API](https://github.com/duo-labs/py_webauthn)
2. Define explicit per-app interfaces for short-lived transactions and credentials. Bind each challenge to the ceremony, tenant and owner or anonymous login transaction, and permitted origin. Require atomic one-use consumption and registration uniqueness/counter update across workers. Provide an in-process test store and documented atomic storage contracts for `KeyValueStore` and SQL adapters. A production adapter must expose atomic consumption and conditional credential updates. Store account identity by an app-defined stable ID. Compare WebAuthn user handles against credential ownership and use a consistent public failure response for failed sign-ins.
3. Add authorization-code OAuth and OIDC helpers with PKCE `S256`. Generate and persist state, verifier, redirect URI, issuer and OIDC nonce in a short-lived, single-use transaction. Bind the callback to the same initiation context and reject unconfigured providers and redirect URIs. Configure discovery and token endpoints from trusted issuer configuration. Require HTTPS except RFC 8252 loopback redirect handling, verify issuer mix-up protection, and avoid logging secrets. In OIDC mode, verify the ID token signature, issuer, audience, expiry, nonce and applicable authorized-party claim before mapping the user by `(iss, sub)`. Normalize Google, Sign in with Apple and custom OIDC profiles from verified claims, and GitHub and Discord profiles from their authenticated user endpoints. Normalize optional display/contact fields separately from the stable provider subject. Native apps authorize in the OS browser, using `ASWebAuthenticationSession` on Apple platforms, and prefer a registered claimed HTTPS redirect. Support provider-registered desktop loopback and reverse-domain custom-scheme callbacks where appropriate. A native callback carries an authorization code or single-use application handoff code, with the access token delivered only by the authenticated exchange. For providers that require a confidential HTTPS callback and lack upstream S256, permit an explicit confidential provider adapter with a separate app-side S256-bound handoff. No provider silently downgrades a requested S256 transaction. Preserve provider-specific transport requirements, including Apple `form_post`. [Apple token validation](https://developer.apple.com/documentation/signinwithapplerestapi/generate-and-validate-tokens), [Apple authentication session](https://developer.apple.com/documentation/authenticationservices/aswebauthenticationsession), [OAuth Security BCP](https://www.rfc-editor.org/rfc/rfc9700), [PKCE](https://www.rfc-editor.org/rfc/rfc7636), [OAuth for Native Apps](https://www.rfc-editor.org/rfc/rfc8252), [OIDC ID token validation](https://openid.net/specs/openid-connect-core-1_0.html#IDTokenValidation)
4. Add explicit helpers for `/.well-known/apple-app-site-association` and `/.well-known/assetlinks.json`. Render validated, deterministic JSON at the configured HTTPS domain with `200`, `application/json`, and no redirect. Configure Apple app IDs and `webcredentials` and Android package names, SHA-256 signing fingerprints and `delegate_permission/common.get_login_creds`. Support universal/app-link relations through explicit configuration. Publish example entitlements and digital-asset setup for the RP site. Exercise a secure browser ceremony and test native origin allowlists and owned-domain associations with platform-derived fixtures. [Apple passkeys](https://developer.apple.com/documentation/authenticationservices/supporting-passkeys), [associated domains](https://developer.apple.com/documentation/xcode/supporting-associated-domains), [Android credential association](https://developer.android.com/identity/credential-manager/prerequisites)

#### Acceptance

- A browser virtual authenticator registers and asserts a valid discoverable credential. Signature, RP ID, exact origin, tenant/owner mismatch, expiration, replay, required user verification, and racing transactions have explicit tests. Concurrent successful assertions cannot roll stored counters backward.
- An external-provider fixture proves authorization and exchange use the same registered redirect and an `S256` verifier. Mismatched state, issuer, nonce, audience, reused callbacks, and provider errors fail before account or session material is issued. Fixtures cover each provider profile mapper, expected native callback URL binding, and one-use native token exchange. Browser integration issues an app-supplied HTTP-only secure cookie on success. Include Apple confidential flow and missing/downgraded PKCE cases.
- Both well-known endpoints are absent by default. An opt-in HTTPS fixture checks the platform schemas, exact paths, and MIME/status with no redirect. Configured routes respect normal application collision rules.
- Generated TypeScript compiles against the passkey DTOs. The existing guard and cookie/CSRF regression tests and a two-app transaction/configuration isolation test pass. Metrics use bounded ceremony/outcome labels and traces carry no secrets or subject/token data.

## 3. Documentation & OKF Knowledge Plan

[3/3 files documented]

The native webview identity guide, framework domain chapter and test matrix describe passkey ceremonies, PKCE, app associations and browser verification.

## 4. Requirement-to-Task Traceability Matrix

- native-webview-platform:ch01-passkey-oauth:t01 implements Implement WebAuthn ceremonies and credential persistence.
- native-webview-platform:ch01-passkey-oauth:t02 implements Implement OAuth2 and OIDC client with PKCE.
- native-webview-platform:ch01-passkey-oauth:t03 implements Serve Apple and Android native app associations.
- native-webview-platform:ch01-passkey-oauth:t04 implements Verify and publish native identity workflows.

## 5. Implementation Plan

- [x] [525dfac9] native-webview-platform:ch01-passkey-oauth:t01 — Implement WebAuthn ceremonies and credential persistence (tasks/t01-passkey-ceremonies.md)
- [x] [06cd0dd0] native-webview-platform:ch01-passkey-oauth:t02 — Implement OAuth2 and OIDC client with PKCE (tasks/t02-oauth-pkce-client.md)
- [x] [ea28c9e8] native-webview-platform:ch01-passkey-oauth:t03 — Serve Apple and Android native app associations (tasks/t03-app-associations.md)
- [x] [ea87ceab] native-webview-platform:ch01-passkey-oauth:t04 — Verify and publish native identity workflows (tasks/t04-auth-conformance.md)

### Chapter Recovery Checkpoint

Run the affected entrypoint tests and lint in the fast gate. Record native platform and browser evidence before closeout.

## 6. Current State & Remaining Plan Snapshot

Use the worksheet state and its declared verification to track the active work.

[^upstream-issue]: [Vertebra #167](https://github.com/cofin/vertebra/issues/167).
