# vertebra-databricks

Databricks SQL client extension for [Vertebra](https://cofin.github.io/vertebra/).

This package contains the compiled `vertebra._databricks` module that Vertebra's Databricks SQL drivers run on. You don't import it directly. Install it through the `vertebra-core` extra so both packages stay on the same version:

```bash
pip install "vertebra-core[databricks]"
uv add "vertebra-core[databricks]"
```

Without it, the Databricks SQL drivers raise `MissingDependencyError`.

## Features

- Statement Execution REST API v2.0 for Databricks SQL warehouses with `EXTERNAL_LINKS` (`ARROW_STREAM` + `LZ4_FRAME`) and `INLINE` (`JSON_ARRAY`) dispositions.
- Clean-room HiveServer2 Thrift (`TBinaryProtocol`) over HTTP for interactive clusters and custom Thrift endpoints, including bound `TSparkParameter` values and Cloud Fetch links.
- Shared-memory `VTBARROW` Arrow IPC streaming into `ArrowCursor` without C or ODBC dependencies.

## Usage

| | |
| --- | --- |
| Native config (`vertebra.db.adapters.databricks`) | `DatabricksConfig` |
| Drivers | `SyncDatabricksDriver`, `AsyncDatabricksDriver` |
| Cursors | `SyncDatabricksCursor`, `AsyncDatabricksCursor` |

## Compatibility

- Python 3.12 to 3.15, including free-threaded builds.
- Prebuilt wheels for Linux (x86_64, aarch64; glibc 2.28+), macOS (x86_64, arm64), and Windows (x64).

## Links

- [Documentation](https://cofin.github.io/vertebra/)
- [Databases guide](https://cofin.github.io/vertebra/usage/databases/)
- [Source](https://github.com/cofin/vertebra/tree/main/src/rs/vertebra-databricks)
- [Issues](https://github.com/cofin/vertebra/issues)
- [Changelog](https://cofin.github.io/vertebra/changelog/)
