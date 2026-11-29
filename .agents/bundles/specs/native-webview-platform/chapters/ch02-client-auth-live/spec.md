---
type: Spec
flow_id: native-webview-platform
title: Bearer auth for the client SDK and LiveState
description: Bearer auth for the client SDK and LiveState.
status: stable
state: completed
planning_quality: standard
plan_revision: 1
plan_commit: f0075cc4
planning_status: complete
has_chapters: false
chapter_id: ch02-client-auth-live
parent_flow: native-webview-platform
depends_on_chapters: []
current_task: null
generated: {by: flow/0.35.0, at: "2026-11-29T00:07:20.489060+00:00"}
sources:
  - id: upstream-issue
    resource: https://github.com/cofin/vertebra/issues/168
    title: Vertebra issue 168
tags: [native-webview, platform]
last_reviewed_commit: 4a66a64f
---
# Bearer auth for the client SDK and LiveState

<!-- truth: start -->
Applications can use a remote HTTPS API from a Tauri webview through an application-supplied access-token provider. The browser client can reconnect authenticated LiveState sockets after token rotation. Existing browser cookie authentication remains the default when the client has no `auth` option.

#### Implementation

1. Add optional `getAccessToken?: () => string | null | Promise<string | null>`, `onUnauthorized?: () => Promise<boolean>`, and `credentials?: RequestCredentials` to `ClientConfig`. Invoke the token provider per operation. Coalesce `onUnauthorized` across concurrent `401` responses for the rejected token and re-read the token after a successful refresh. Automatically replay only `GET` and `HEAD`, or operations that explicitly opt in with a documented replay-safe contract. Let other callers handle the original `401` and choose when to retry. Enforce configured API origin and HTTPS/WSS for token-bearing operations, permit an explicit loopback-only dev setting, omit cookies by default in bearer mode, and avoid following auth redirects. Keep abort behavior per caller and keep token persistence in the integrator's storage provider. [Fetch CORS protocol](https://fetch.spec.whatwg.org/#http-cors-protocol)
2. Add a `getAuthTicket` option on `WebSocketClient` and expose shared token-to-ticket wiring through a `LiveStateClient` transport connector. For browser webviews, obtain a fresh ticket on each initial connection and reconnect through a guarded `POST` using `Authorization: Bearer`, then open the browser WebSocket using that ticket. Authenticate and authorize the principal for the target room/topic at issuance and validate authority again at upgrade as required by the mount's policy. Bind each unpredictable ticket to principal, app/mount, allowed `Origin` and room/topic, atomically consume it across workers, and default its TTL to 30 seconds, capped by session validity. Keep the bearer out of URLs and WebSocket subprotocols. Use HTTPS/WSS and `Cache-Control: no-store` on issuance. Redact the ticket on framework access logs, traces and exception paths and document proxy redaction. Reconnect with a fresh ticket and cancellation-aware, bounded backoff. Populate the same `Principal` and `SecurityContext` for cookie and ticket upgrades. Bind session identity at upgrade and close at authorization expiration or on policy-driven revocation. Gate the initial connector on the supported LiveState path. [WHATWG WebSocket interface](https://websockets.spec.whatwg.org/#the-websocket-interface)
3. Add an opt-in shared exact-origin preset for HTTP CORS and the socket mount's `Origin` checks. Cover optionally selected `tauri://localhost`, `http://tauri.localhost`, `https://tauri.localhost`, and `capacitor://localhost`. Keep app/browser HTTPS origins and dev-server origins independently configurable. For bearer requests, answer valid preflight with the exact origin, explicit `Authorization` and configured methods/headers, and correct `Vary`. Cookies require explicit credentialed configuration and guard policy. Reject missing, opaque `null`, wildcard and unlisted origins on the browser ticket path. Test the effective origin observed on each advertised webview. [Tauri WebView origins](https://v2.tauri.app/reference/javascript/api/namespacewebview/), [Tauri HTTPS scheme](https://v2.tauri.app/reference/config/#usehttpsscheme), [Capacitor configuration](https://capacitorjs.com/docs/config), [Fetch standard](https://fetch.spec.whatwg.org/#http-cors-protocol)

#### Acceptance

- Parallel requests share a refresh. Rotation succeeds without reconnect loops. An auth redirect, wrong origin, `403`, or unsafe mutation never causes unapproved token forwarding or replay. Tests cover cancellation and logout during refresh and an in-flight socket attempt.
- One valid ticket upgrades once for the intended principal, origin and topic. A second worker attempting to consume it loses. Expired, reused, copied-to-other-origin or wrong-room tickets fail prior to upgrade. Principal/tenant identity cannot be chosen by an untrusted topic or query parameter.
- Existing cookie-based HTTP and socket applications pass their baseline tests, including CSRF and cookie origin protections. Browser HMR/dev and HTTPS API tests exercise the exact CORS and preflight behavior. A Tauri fixture confirms origin, authenticated HTTP, LiveState updates and refresh/reconnect on each advertised configuration.
- Existing authenticator implementations can supply credentials. [#167](https://github.com/cofin/vertebra/issues/167) is an optional identity source for the integrated example.
<!-- truth: end -->

## 1. Specification, Context & Provenance

Follow the existing tracked scope. [^upstream-issue]

## 2. Requirements, Concrete Contracts & Architecture

Applications can use a remote HTTPS API from a Tauri webview through an application-supplied access-token provider. The browser client can reconnect authenticated LiveState sockets after token rotation. Existing browser cookie authentication remains the default when the client has no `auth` option.

#### Implementation

1. Add optional `getAccessToken?: () => string | null | Promise<string | null>`, `onUnauthorized?: () => Promise<boolean>`, and `credentials?: RequestCredentials` to `ClientConfig`. Invoke the token provider per operation. Coalesce `onUnauthorized` across concurrent `401` responses for the rejected token and re-read the token after a successful refresh. Automatically replay only `GET` and `HEAD`, or operations that explicitly opt in with a documented replay-safe contract. Let other callers handle the original `401` and choose when to retry. Enforce configured API origin and HTTPS/WSS for token-bearing operations, permit an explicit loopback-only dev setting, omit cookies by default in bearer mode, and avoid following auth redirects. Keep abort behavior per caller and keep token persistence in the integrator's storage provider. [Fetch CORS protocol](https://fetch.spec.whatwg.org/#http-cors-protocol)
2. Add a `getAuthTicket` option on `WebSocketClient` and expose shared token-to-ticket wiring through a `LiveStateClient` transport connector. For browser webviews, obtain a fresh ticket on each initial connection and reconnect through a guarded `POST` using `Authorization: Bearer`, then open the browser WebSocket using that ticket. Authenticate and authorize the principal for the target room/topic at issuance and validate authority again at upgrade as required by the mount's policy. Bind each unpredictable ticket to principal, app/mount, allowed `Origin` and room/topic, atomically consume it across workers, and default its TTL to 30 seconds, capped by session validity. Keep the bearer out of URLs and WebSocket subprotocols. Use HTTPS/WSS and `Cache-Control: no-store` on issuance. Redact the ticket on framework access logs, traces and exception paths and document proxy redaction. Reconnect with a fresh ticket and cancellation-aware, bounded backoff. Populate the same `Principal` and `SecurityContext` for cookie and ticket upgrades. Bind session identity at upgrade and close at authorization expiration or on policy-driven revocation. Gate the initial connector on the supported LiveState path. [WHATWG WebSocket interface](https://websockets.spec.whatwg.org/#the-websocket-interface)
3. Add an opt-in shared exact-origin preset for HTTP CORS and the socket mount's `Origin` checks. Cover optionally selected `tauri://localhost`, `http://tauri.localhost`, `https://tauri.localhost`, and `capacitor://localhost`. Keep app/browser HTTPS origins and dev-server origins independently configurable. For bearer requests, answer valid preflight with the exact origin, explicit `Authorization` and configured methods/headers, and correct `Vary`. Cookies require explicit credentialed configuration and guard policy. Reject missing, opaque `null`, wildcard and unlisted origins on the browser ticket path. Test the effective origin observed on each advertised webview. [Tauri WebView origins](https://v2.tauri.app/reference/javascript/api/namespacewebview/), [Tauri HTTPS scheme](https://v2.tauri.app/reference/config/#usehttpsscheme), [Capacitor configuration](https://capacitorjs.com/docs/config), [Fetch standard](https://fetch.spec.whatwg.org/#http-cors-protocol)

#### Acceptance

- Parallel requests share a refresh. Rotation succeeds without reconnect loops. An auth redirect, wrong origin, `403`, or unsafe mutation never causes unapproved token forwarding or replay. Tests cover cancellation and logout during refresh and an in-flight socket attempt.
- One valid ticket upgrades once for the intended principal, origin and topic. A second worker attempting to consume it loses. Expired, reused, copied-to-other-origin or wrong-room tickets fail prior to upgrade. Principal/tenant identity cannot be chosen by an untrusted topic or query parameter.
- Existing cookie-based HTTP and socket applications pass their baseline tests, including CSRF and cookie origin protections. Browser HMR/dev and HTTPS API tests exercise the exact CORS and preflight behavior. A Tauri fixture confirms origin, authenticated HTTP, LiveState updates and refresh/reconnect on each advertised configuration.
- Existing authenticator implementations can supply credentials. [#167](https://github.com/cofin/vertebra/issues/167) is an optional identity source for the integrated example.

## 3. Documentation & OKF Knowledge Plan

[3/3 files documented]

The realtime guide, LiveState chapter and client SDK patterns describe origin-scoped bearer refresh and one-use socket credentials.

## 4. Requirement-to-Task Traceability Matrix

- native-webview-platform:ch02-client-auth-live:t01 implements Implement dynamic HTTP bearer auth and refresh.
- native-webview-platform:ch02-client-auth-live:t02 implements Implement WebSocket and LiveState auth refresh.
- native-webview-platform:ch02-client-auth-live:t03 implements Validate LiveState tickets before upgrade and expose exact webview CORS origins.
- native-webview-platform:ch02-client-auth-live:t04 implements Verify native client auth and LiveState.

## 5. Implementation Plan

- [x] [0de05874] native-webview-platform:ch02-client-auth-live:t01 — Implement dynamic HTTP bearer auth and refresh (tasks/t01-http-token-lifecycle.md)
- [x] [a94c6539] native-webview-platform:ch02-client-auth-live:t02 — Implement WebSocket and LiveState auth refresh (tasks/t02-live-transport-tickets.md)
- [x] [3838028f] native-webview-platform:ch02-client-auth-live:t03 — Validate LiveState tickets before upgrade and expose exact webview CORS origins (tasks/t03-realtime-upgrade-and-cors.md)
- [x] [4a66a64f] native-webview-platform:ch02-client-auth-live:t04 — Verify native client auth and LiveState (tasks/t04-webview-auth-conformance.md)

### Chapter Recovery Checkpoint

Run the affected entrypoint tests and lint in the fast gate. Record native platform and browser evidence before closeout.

## 6. Current State & Remaining Plan Snapshot

Use the worksheet state and its declared verification to track the active work.

[^upstream-issue]: [Vertebra #168](https://github.com/cofin/vertebra/issues/168).
