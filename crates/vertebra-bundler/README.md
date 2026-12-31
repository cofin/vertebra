# vertebra-bundler

Optional frontend asset bundler, CSS minifier, asset precompressor, `.d.ts` declaration emitter, file watcher, npm installer, and QuickJS SSR/test runtime for Python, powered by Oxc and QuickJS (`rquickjs`).

`vertebra-bundler` pulls only `vertebra-core` and `msgspec`, with no Node.js runtime or web server required.

## Install

```bash
uv add vertebra-bundler
```

Or with pip:

```bash
pip install vertebra-bundler
```

When pairing the bundler with the Vertebra HTTP server, `vertebra.build` orchestrator (`ImportMapGenerator`, `BuildOrchestrator`, `AssetManifest`), Inertia v3 SSR, and the `vtb build` / `vtb js` CLI commands, install the matching extra on `vertebra-server`:

```bash
uv add "vertebra-server[bundler]"
```

Or with pip:

```bash
pip install "vertebra-server[bundler]"
```

## Standalone vs. Server-Paired APIs

| Package install | Available modules | Capabilities |
| --- | --- | --- |
| `vertebra-bundler` (standalone) | `vertebra.build._native` | `Bundler`, `BundleConfig`, `BundleEntrySpec`, `BundleDevConfig`, `minify_css`, `precompress_assets`, `SourceWatcher`, `TypeDeclarationGenerator`, `SSRPool`, `run_js_tests`, `install_npm_packages`, `read_js_lockfile` |
| `vertebra-server[bundler]` | `vertebra.build._native`, `vertebra.build`, `vtb` CLI | Adds `BuildOrchestrator`, `AssetManifest`, `vertebra.build.import_map.ImportMapGenerator`, TypeScript schema codegen, Inertia v3 SSR integration, `vtb build`, and `vtb js` |

## Features

- Oxc-powered JavaScript, TypeScript, and JSX/TSX parser, transformer, module linker, and source-map generator releasing the GIL during builds.
- Multi-entry builds for browser bundles, dedicated Web Workers, and root-scoped service workers via `BundleEntrySpec`.
- Native CSS minification (`minify_css`), parallel zstd/brotli/gzip static asset precompression (`precompress_assets`), and Oxc isolated `.d.ts` emission (`TypeDeclarationGenerator`).
- Debounced native filesystem watching (`SourceWatcher`) for rebuild and HMR loops.
- Pooled in-process QuickJS runtimes for server-side rendering (`SSRPool`) with atomic generation reload and parallel JS/TS test execution (`run_js_tests`).
- Native npm semver resolution, SHA-512 SRI verification, tarball extraction, and lockfile inspection (`install_npm_packages`, `read_js_lockfile`).

## Standalone Python Usage

All symbols below ship inside `vertebra-bundler` (`vertebra.build._native`) with no web server installed.

```python
from vertebra.build._native import (
    BundleConfig,
    Bundler,
    SourceWatcher,
    TypeDeclarationGenerator,
    minify_css,
    precompress_assets,
)

bundler = Bundler(
    BundleConfig(
        entry="frontend/src/main.tsx",
        outdir="static/dist",
        minify=True,
        sourcemap=True,
        project_root=".",
    )
)
result = bundler.build()
compressed = precompress_assets("static/dist", [item.path for item in result.outputs])

minified_css = minify_css("/* layout */ .app { display: grid; gap: 1rem; }")
declarations = TypeDeclarationGenerator().emit_dts(
    "api.ts",
    "export function greet(name: string): string { return name; }",
)

watcher = SourceWatcher(["frontend/src"], extensions=["ts", "tsx", "css"], debounce_ms=100)
watcher.start()
events = watcher.poll_events(timeout_ms=50)
watcher.stop()
```

## Pairing with `vertebra-server[bundler]`

When `vertebra-server` is also installed, `vertebra.build` provides the higher-level build facade, import-map generation, and `vtb` CLI workflows:

```python
from vertebra.build import BundleConfig, Bundler
from vertebra.build.import_map import ImportMapGenerator

import_map = ImportMapGenerator.generate(["htmx.org@2.0.4"], include_client=True)
result = Bundler(
    BundleConfig(
        entry="frontend/src/main.tsx",
        outdir="static/dist",
        minify=True,
        sourcemap=True,
    )
).build()
```

```bash
vtb build
vtb js install --frozen
vtb js test
```

## Compatibility

- Python 3.12 to 3.15, including free-threaded builds (`3.14t`, `3.15t`).
- Prebuilt wheels for Linux x86_64 and aarch64 (glibc 2.28+ or musl 1.2+), macOS x86_64 and arm64, and Windows x64 and ARM64.

## Links

- [Documentation](https://cofin.github.io/vertebra/)
- [Frontend and SSR guide](https://cofin.github.io/vertebra/usage/frontend-and-ssr/)
- [Native bundler stub reference](https://cofin.github.io/vertebra/reference/native-stubs/bundler/)
- [Source](https://github.com/cofin/vertebra/tree/main/crates/vertebra-bundler)
- [Issues](https://github.com/cofin/vertebra/issues)
- [Changelog](https://cofin.github.io/vertebra/changelog/)
