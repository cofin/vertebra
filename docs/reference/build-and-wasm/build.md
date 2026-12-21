# Build Orchestration & Packaging

`BuildOrchestrator` coordinates Rust extension builds, TypeScript codegen, and frontend bundling from `pyproject.toml`. The packaging builders produce relocatable directories and self-extracting binaries.

## Build Configuration & Orchestration

::: vertebra.build.config.JsConfig
    options:
      heading_level: 4
      members: false

::: vertebra.build.config.BuildConfig
    options:
      heading_level: 4
      members: false

::: vertebra.build._orchestrator.BuildOrchestrator
    options:
      heading_level: 3

::: vertebra.build._bundler.BundleConfig
    options:
      heading_level: 4
      members: false

::: vertebra.build._bundler.BundleDevConfig
    options:
      heading_level: 4
      members: false

::: vertebra.build._bundler.BundleResult
    options:
      heading_level: 4
      members: false

::: vertebra.build._bundler.BundleOutput
    options:
      heading_level: 4
      members: false

::: vertebra.build._bundler.Bundler
    options:
      heading_level: 3

## Standalone & Onefile Packaging

::: vertebra.build.packaging.BuildTarget
    options:
      heading_level: 4
      members: false

::: vertebra.build.packaging.StandaloneBuilder
    options:
      heading_level: 3

::: vertebra.build.packaging.OnefileConfig
    options:
      heading_level: 4
      members: false

::: vertebra.build.packaging.OnefileResult
    options:
      heading_level: 4
      members: false

::: vertebra.build.packaging.OnefileBuilder
    options:
      heading_level: 3

::: vertebra.build.packaging.PackagingPlugin
    options:
      heading_level: 3
