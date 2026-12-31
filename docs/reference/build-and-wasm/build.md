# Build orchestration and packaging

`BuildOrchestrator` coordinates TypeScript codegen, import maps, and frontend bundling from `pyproject.toml`. The packaging builders produce relocatable directories and self-extracting binaries.

## Build configuration and orchestration

::: vertebra.build.config.JsConfig
    options:
      heading_level: 4
      members: false

::: vertebra.build.config.BuildConfig
    options:
      heading_level: 4
      members: false

::: vertebra.build.BuildOrchestrator
    options:
      heading_level: 3

::: vertebra.build.BundleConfig
    options:
      heading_level: 4
      members: false

::: vertebra.build.BundleDevConfig
    options:
      heading_level: 4
      members: false

::: vertebra.build.BundleResult
    options:
      heading_level: 4
      members: false

::: vertebra.build.BundleOutput
    options:
      heading_level: 4
      members: false

::: vertebra.build.Bundler
    options:
      heading_level: 3

## Standalone and onefile packaging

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
