# vertebra-mongodb

Pure-Rust MongoDB and wire-compatible document database client extension for [Vertebra](https://cofin.github.io/vertebra/).

This package contains the compiled `vertebra._mongodb` module that Vertebra's MongoDB drivers run on. You don't import it directly. Install it through the `vertebra-core` extra so both packages stay on the same version:

```bash
pip install "vertebra-core[mongodb]"
uv add "vertebra-core[mongodb]"
```

Without it, the MongoDB drivers raise `MissingDependencyError`.

## Features

- Pure-Rust driver over `mongodb` and `bson` with zero external C database libraries.
- TLS powered by `rustls` with the `aws-lc-rs` crypto provider and built-in Amazon DocumentDB RDS CA support.
- Authentication mechanisms: `SCRAM-SHA-256`, `SCRAM-SHA-1`, `MONGODB-X509`, `PLAIN`, and `MONGODB-OIDC` (with optional `aws-auth` Cargo feature for `MONGODB-AWS`).
- Exact typed BSON wrappers (`ObjectId`, `Decimal128`, `Int64`, `Int32`, `BsonBinary`, `BsonTimestamp`, `BsonRegex`, `BsonJavaScript`, `BsonSymbol`, `MinKey`, `MaxKey`, `BsonUndefined`) plus streaming Arrow IPC export.

## Usage

| | |
| --- | --- |
| Native config (`vertebra.db.adapters.mongodb`) | `MongoDBConfig` |
| Drivers | `SyncMongoDBDriver`, `AsyncMongoDBDriver` |

## Compatibility

- Python 3.12 to 3.15, including free-threaded builds.
- Prebuilt wheels for Linux (x86_64, aarch64; glibc 2.28+), macOS (x86_64, arm64), and Windows (x64).

## Links

- [Documentation](https://cofin.github.io/vertebra/)
- [Databases guide](https://cofin.github.io/vertebra/usage/databases/)
- [Source](https://github.com/cofin/vertebra/tree/main/src/rs/vertebra-mongodb)
- [Issues](https://github.com/cofin/vertebra/issues)
- [Changelog](https://cofin.github.io/vertebra/changelog/)
