# Build Orchestration & Packaging

`BuildOrchestrator` coordinates Rust extension builds, TypeScript codegen, and frontend bundling from `pyproject.toml`. The packaging builders produce relocatable directories and self-extracting binaries.

## Build Configuration & Orchestration

::: vertebra.build._config.JsConfig
    options:
      heading_level: 4
      members: false

::: vertebra.build._config.BuildConfig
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

::: vertebra.build.packaging.standalone.BuildTarget
    options:
      heading_level: 4
      members: false

::: vertebra.build.packaging.standalone.StandaloneBuilder
    options:
      heading_level: 3

::: vertebra.build.packaging.onefile.OnefileBuilder
    options:
      heading_level: 3
