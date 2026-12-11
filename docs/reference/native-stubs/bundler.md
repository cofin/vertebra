# Bundler & QuickJS SSR

`vertebra._bundler` wraps the `vertebra-bundler` crate: Oxc and Rolldown asset bundling, a pooled QuickJS runtime for
server-side rendering, and isolated `.d.ts` declaration generation. Applications reach these through
[Inertia, HTMX & SSR](../inertia.md) and [Build, Wasm & Supervisor](../build-and-wasm/index.md).

## Bundling

::: vertebra._bundler.BundleConfig
    options:
      heading_level: 4
      members: false
      show_signature: false

::: vertebra._bundler.BundleDevConfig
    options:
      heading_level: 4
      members: false
      show_signature: false

::: vertebra._bundler.BundleResult
    options:
      heading_level: 4
      members: false
      show_signature: false

::: vertebra._bundler.BundleOutput
    options:
      heading_level: 4
      members: false
      show_signature: false

::: vertebra._bundler.Bundler
    options:
      heading_level: 3

## SSR & Declarations

::: vertebra._bundler.SSRPool
    options:
      heading_level: 4
      members: false
      show_signature: false

::: vertebra._bundler.TypeDeclarationGenerator
    options:
      heading_level: 4
      members: false
      show_signature: false
