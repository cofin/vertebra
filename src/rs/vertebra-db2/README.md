# vertebra-db2

Pure-Rust IBM Db2 LUW (DRDA) client and connection pool extension for [Vertebra](https://cofin.github.io/vertebra/).

This package provides the compiled `vertebra._db2` module used by Vertebra's Db2 drivers for IBM Db2 LUW `11.5` and `12.1`. You do not import it directly; install it through the `vertebra-core` extra so both packages stay on the same version:

```bash
pip install "vertebra-core[db2]"
uv add "vertebra-core[db2]"
```

Without it, the Db2 drivers raise `MissingDependencyError`.

## Features

- Pure-Rust DRDA client protocol with no IBM CLI/ODBC (`clidriver`) native library dependency.
- Synchronous and asynchronous clients, bounded connection pools, and immutable PEP 249 cursors.
- Streaming Arrow IPC shared-memory export (`select_to_arrow`, `stream_arrow_batches`) and progressive LOB streaming (`stream_lob`).
- DRDA password mechanisms (`USRIDPWD`, `USRENCPWD`, `EUSRIDPWD`), fail-closed GSSAPI/Kerberos token authentication (`krb_token` / `token_provider`), and out-of-band query cancellation (`INTRDBRQS`).
- TLS uses `aws-lc-rs` as the active `rustls` crypto provider (`ring` is linked only for upstream random numbers).

## Usage

| | |
| --- | --- |
| SQLSpec configs (`vertebra.extensions.sqlspec`) | `Db2SyncConfig`, `Db2AsyncConfig` |
| Native config (`vertebra.db.adapters.db2`) | `Db2Config` |
| Drivers | `SyncDb2Driver`, `AsyncDb2Driver` |

## Compatibility

- Python 3.12 to 3.15, including free-threaded builds (`gil_used = false`).
- IBM Db2 LUW `11.5` and `12.1`.
- Prebuilt wheels for Linux (`x86_64`, `aarch64`; glibc 2.28+), macOS (`x86_64`, `arm64`), and Windows (`x64`).

## License

MIT License.

## Links

- [Documentation](https://cofin.github.io/vertebra/)
- [Databases guide](https://cofin.github.io/vertebra/usage/databases/)
- [Source](https://github.com/cofin/vertebra/tree/main/src/rs/vertebra-db2)
- [Issues](https://github.com/cofin/vertebra/issues)
- [Changelog](https://cofin.github.io/vertebra/changelog/)
