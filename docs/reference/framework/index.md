# Framework Primitives

Core primitives in `vertebra.framework` for dependency injection, OpenAPI and AsyncAPI specs, live state sync, typed RPC procedures, static files and SPAs, email, and key-value stores. See [Security, Identity, Passkeys & OAuth](../auth/index.md) for authentication and guard APIs, and [Framework Features](../../usage/framework-features.md) for usage examples.

| Page | Responsibility |
| --- | --- |
| **[Dependency Injection, OpenAPI & AsyncAPI](di-and-openapi.md)** | Declare scoped providers, resolve dependencies without per-request reflection, and publish OpenAPI and AsyncAPI documents. |
| **[Live State & Procedures](live-state.md)** | Sync server state to clients through live state rooms and ticket-authenticated mounts, and expose typed RPC procedures. |
| **[Static Files & Single-Page Apps](static-files.md)** | Serve static assets and single-page apps through the native offload path with precompressed sidecars and SPA fallback. |
| **[Email & Stores](email-and-stores.md)** | Send email through `EmailService` and register named key-value stores. |
