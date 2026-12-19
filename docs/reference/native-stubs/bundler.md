# Bundler & QuickJS SSR

`vertebra.build._native` wraps the `vertebra-bundler` crate: Oxc and Rolldown asset bundling, a pooled QuickJS runtime for
server-side rendering, and isolated `.d.ts` declaration generation. Applications reach these through
[Inertia, HTMX & SSR](../inertia.md) and [Build, Wasm & Supervisor](../build-and-wasm/index.md).

## Bundling

::: vertebra.build._native.BundleConfig
    options:
      heading_level: 4
      members: false
      show_signature: false

::: vertebra.build._native.BundleDevConfig
    options:
      heading_level: 4
      members: false
      show_signature: false

::: vertebra.build._native.BundleResult
    options:
      heading_level: 4
      members: false
      show_signature: false

::: vertebra.build._native.BundleOutput
    options:
      heading_level: 4
      members: false
      show_signature: false

::: vertebra.build._native.Bundler
    options:
      heading_level: 3

## SSR & Declarations

::: vertebra.build._native.SSRPool
    options:
      heading_level: 4
      members: false
      show_signature: false

::: vertebra.build._native.TypeDeclarationGenerator
    options:
      heading_level: 4
      members: false
      show_signature: false
