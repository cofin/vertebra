# Static Files & Single-Page Apps

`StaticFilesPlugin` and `SPAPlugin` serve static assets and Single Page Applications through the native ingress offload path, falling back automatically to Python middleware when running in-process or without the native server. Both honor segment-boundary `exclude_prefixes`, serve `.wasm` assets as `application/wasm`, negotiate precompressed `.zst`, `.br`, and `.gz` sidecars with `Vary: Accept-Encoding`, and emit immutable cache headers for fingerprinted assets. The native server and the Python fallback set `Content-Type` from one case-insensitive extension table and serve unlisted extensions, including directly requested sidecars, as `application/octet-stream`. Dotfiles (except `.well-known`, unless `allow_dotfiles=True`), protected build metadata, `.vertebra/` paths, traversal attempts, and Windows reserved device names (`CON`, `PRN`, `AUX`, `NUL`, `CONIN$`, `CONOUT$`, `COM1`-`COM9`, `LPT1`-`LPT9`, and `COM` or `LPT` followed by `¹`, `²`, or `³`, with any extension) return 404 across both the Rust static offload and the Python fallback, and the Python fallback raises `NotFoundException` for them so the app's exception handlers, including `ProblemDetailsPlugin`, render the response. `SPAPlugin` additionally falls back extensionless navigation requests to `index_file` or renders dynamic HTML5 shells from an `AssetManifest` with optional `103 Early Hints` `Link` headers and per-request CSP nonces.

::: vertebra.framework.frontend.static.StaticFilesConfig
    options:
      heading_level: 4
      members: false
      summary: false
      show_bases: false

::: vertebra.framework.frontend.static.StaticFilesPlugin
    options:
      heading_level: 4
      members: false
      summary: false
      show_bases: false

::: vertebra.framework.frontend.static.SPAConfig
    options:
      heading_level: 4
      members: false
      summary: false
      show_bases: false

::: vertebra.framework.frontend.static.SPAPlugin
    options:
      heading_level: 4
      members: false
      summary: false
      show_bases: false
