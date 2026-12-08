# vertebra-sybase

Pure-Rust Sybase Adaptive Server (TDS 5.0) client extension for [Vertebra](https://cofin.github.io/vertebra/).

This package contains the compiled `vertebra._sybase` module that Vertebra's Sybase drivers run on. You don't import it directly. Install it through the `vertebra-core` extra so both packages stay on the same version:

```bash
pip install "vertebra-core[sybase]"
uv add "vertebra-core[sybase]"
```

Without it, the Sybase drivers raise `MissingDependencyError`.

## Features

- Clean-room Rust TDS 5.0 wire protocol for Sybase ASE with direct TLS (`rustls` + `aws-lc-rs`) and ENCRYPT4 RSA-OAEP-SHA1 password encryption. No FreeTDS or ODBC driver required.
- `?`, `:name`, and `@name` placeholders rewritten for `TDS_DYNAMIC` execution while preserving `@@` system globals.
- Out-of-band `ATTENTION` query cancellation, native PEP 249 cursors, and zero-row schema-preserving Arrow IPC output over `VTBARROW` shared memory.

## Usage

| | |
| --- | --- |
| Native config (`vertebra.db.adapters.sybase`) | `SybaseConfig` |
| Drivers | `SyncSybaseDriver`, `AsyncSybaseDriver` |

## Compatibility

- Python 3.12 to 3.15, including free-threaded builds (`3.14t` / `3.15t`).
- Prebuilt wheels for Linux (x86_64, aarch64; glibc 2.28+), macOS (x86_64, arm64), and Windows (x64).

## License

MIT

## Links

- [Documentation](https://cofin.github.io/vertebra/)
- [Databases guide](https://cofin.github.io/vertebra/usage/databases/)
- [Source](https://github.com/cofin/vertebra/tree/main/src/rs/vertebra-sybase)
- [Issues](https://github.com/cofin/vertebra/issues)
- [Changelog](https://cofin.github.io/vertebra/changelog/)
