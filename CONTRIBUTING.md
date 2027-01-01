# Contributing to Vertebra

Vertebra is a monorepo with Rust crates (`crates/`), Python packages (`python/vertebra/`), and the `@vertebra/client` TypeScript SDK (`js/vertebra-client/`).

## Prerequisites

- Python 3.12+ and [uv](https://docs.astral.sh/uv/)
- Rust stable toolchain (`rustup`)
- [Bun](https://bun.sh/) for building and testing `@vertebra/client`

## Local setup

```bash
make install
```

After editing Rust code, rebuild the server binary and native extensions:

```bash
make dev
```

## Verification

```bash
make lint      # Auto-fix and check Rust, Python, TypeScript, extras, metadata, and stubs
make rs-test   # Rust workspace tests
make py-test   # Python test suite
make ts-test   # TypeScript SDK tests
make docs      # Build and verify Zensical documentation
```

For single-engine database work, run `make <engine>-test` (for example `make postgres-test` or `make sqlite-test`).

## Pull requests

1. Branch off `main` and use GPG-signed conventional commits.
2. Add or update tests alongside code changes.
3. Run `make lint` and the relevant test targets before opening a PR.
