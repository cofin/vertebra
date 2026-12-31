# Framework Primitives

Core primitives in `vertebra.framework` for OpenAPI and AsyncAPI specs, live state sync, typed RPC procedures, static files and SPAs, email, and key-value stores. For standalone dependency injection and cache stores in `vertebra-core`, see [Dependency Injection (`vertebra.di`)](../di.md) and [Cache Stores (`vertebra.cache`)](../cache.md). See [Security, Identity, Passkeys and OAuth](../auth/index.md) for authentication and guard APIs, and [Framework Features](../../usage/framework-features.md) for usage examples.

| Page | Responsibility |
| --- | --- |
| **[OpenAPI and AsyncAPI](openapi-and-asyncapi.md)** | Publish OpenAPI 3.1 and AsyncAPI 3.1 documents and interactive portals. |
| **[Live State and Procedures](live-state.md)** | Sync server state to clients through live state rooms and ticket-authenticated mounts, and expose typed RPC procedures. |
| **[Static Files and Single-Page Apps](static-files.md)** | Serve static assets and single-page apps through the native offload path with precompressed sidecars and SPA fallback. |
| **[Email and Stores](email-and-stores.md)** | Send email through `EmailService` and register named key-value stores. |
