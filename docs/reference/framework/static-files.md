# Static Files & Single-Page Apps

`StaticFilesPlugin` and `SPAPlugin` serve static assets and Single Page Applications through the Rust ingress offload path, falling back automatically to Python middleware when running in-process or without the native server. Both honor segment-boundary `exclude_prefixes`, serve `.wasm` assets as `application/wasm`, negotiate precompressed `.zst`, `.br`, and `.gz` sidecars with `Vary: Accept-Encoding`, and emit immutable cache headers for fingerprinted assets. `SPAPlugin` additionally falls back extensionless navigation requests to `index_file` or renders dynamic HTML5 shells from an `AssetManifest` with optional `103 Early Hints` `Link` headers and per-request CSP nonces.

::: vertebra.framework.static.StaticFilesConfig
    options:
      heading_level: 4
      members: false
      summary: false
      show_bases: false

::: vertebra.framework.static.StaticFilesPlugin
    options:
      heading_level: 4
      members: false
      summary: false
      show_bases: false

::: vertebra.framework.static.SPAConfig
    options:
      heading_level: 4
      members: false
      summary: false
      show_bases: false

::: vertebra.framework.static.SPAPlugin
    options:
      heading_level: 4
      members: false
      summary: false
      show_bases: false
