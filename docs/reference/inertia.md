# Inertia v3, QuickJS SSR & HTMX

Server-driven UI primitives in `vertebra.framework.frontend.inertia`, `vertebra.framework.frontend.ssr`, and `vertebra.framework.frontend.htmx` for Inertia v3 responses, pooled QuickJS or sidecar SSR, and HTMX helpers. See [Frontend, Inertia & SSR](../usage/frontend-and-ssr.md) for usage examples.

| Subsystem | Purpose |
| --- | --- |
| **Inertia v3 Core** | Negotiate `X-Inertia` JSON versus initial HTML responses, handle `409 Conflict` asset version changes, and support partial reloads. |
| **Inertia v3 Props** | Control deferred props, shallow and deep client merges, infinite scroll pagination, and lazy evaluation. |
| **QuickJS SSR** | Pre-render initial HTML inside the embedded QuickJS pool or an external Node or Bun sidecar. |
| **HTMX Helpers** | Read `HX-*` request headers and emit trigger, retarget, push-URL, and out-of-band swap responses. |

## Inertia v3 Configuration & Responses

::: vertebra.framework.frontend.inertia.InertiaConfig
    options:
      heading_level: 4
      members: false

::: vertebra.framework.frontend.inertia.InertiaPlugin
    options:
      heading_level: 4
      members: false

::: vertebra.framework.frontend.inertia.InertiaResponse
    options:
      heading_level: 4
      members: false

::: vertebra.framework.frontend.inertia.SyncInertiaMiddleware
    options:
      heading_level: 4
      members: false

::: vertebra.framework.frontend.inertia.AsyncInertiaMiddleware
    options:
      heading_level: 3

## Inertia v3 Prop Descriptors

::: vertebra.framework.frontend.inertia.DeferredProp
    options:
      heading_level: 4
      members: false

::: vertebra.framework.frontend.inertia.MergeProp
    options:
      heading_level: 4
      members: false

::: vertebra.framework.frontend.inertia.DeepMergeProp
    options:
      heading_level: 4
      members: false

::: vertebra.framework.frontend.inertia.OnceProp
    options:
      heading_level: 4
      members: false

::: vertebra.framework.frontend.inertia.ScrollProp
    options:
      heading_level: 4
      members: false

::: vertebra.framework.frontend.inertia.OptionalProp
    options:
      heading_level: 4
      members: false

## QuickJS Server-Side Rendering

::: vertebra.framework.frontend.ssr.SSRConfig
    options:
      heading_level: 4
      members: false

::: vertebra.framework.frontend.ssr.SSRPlugin
    options:
      heading_level: 4
      members: false

::: vertebra.framework.frontend.ssr.SSRResult
    options:
      heading_level: 4
      members: false

::: vertebra.framework.frontend.ssr.SyncEmbeddedSSRClient
    options:
      heading_level: 4
      members: false

::: vertebra.framework.frontend.ssr.AsyncEmbeddedSSRClient
    options:
      heading_level: 3

::: vertebra.framework.frontend.ssr.SyncSidecarSSRClient
    options:
      heading_level: 4
      members: false

::: vertebra.framework.frontend.ssr.AsyncSidecarSSRClient
    options:
      heading_level: 4
      members: false

## HTMX Request & Response Helpers

::: vertebra.framework.frontend.htmx.HTMXPlugin
    options:
      heading_level: 4
      members: false

::: vertebra.framework.frontend.htmx.HxSwap
    options:
      heading_level: 4
      members: false

::: vertebra.framework.frontend.htmx.HTMXRequest
    options:
      heading_level: 3

::: vertebra.framework.frontend.htmx.HTMXResponse
    options:
      heading_level: 3

::: vertebra.framework.frontend.vite.ViteConfig
    options:
      heading_level: 4
      members: false

::: vertebra.framework.frontend.vite.ViteBridge
    options:
      heading_level: 4
      members: false

::: vertebra.framework.frontend.vite.VitePlugin
    options:
      heading_level: 4
      members: false
