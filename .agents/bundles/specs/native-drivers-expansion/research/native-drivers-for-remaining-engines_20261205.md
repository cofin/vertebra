---
type: Research
title: Native Drivers for the Remaining Assessment Collector Engines
description: Feasibility of native Rust driver wheels for IBM Db2 LUW, MongoDB and compatible services, Databricks SQL, and SAP ASE, the collector source engines that have no native driver yet.
status: stable
state: promoted
promoted_to: native-drivers-expansion
tags:
  - research
  - database
  - drivers
  - db2
  - mongodb
  - databricks
  - sybase
generated:
  by: bb-scout
  at: "2026-12-05T19:30:00Z"
verified:
  - by: agent:bb-researcher
    at: "2026-12-05T19:30:00Z"
    commit: 2d02accc
sources:
  - id: cargo-workspace
    resource: src/rs/Cargo.toml
    title: Workspace members and pinned rustls, reqwest, Arrow, tiberius, and lz4_flex dependencies
  - id: db-provider
    resource: src/rs/vertebra-db/src/lib.rs
    title: Process-default rustls provider installed by vertebra-db
  - id: mssql-crate
    resource: src/rs/vertebra-mssql/Cargo.toml
    title: Wire-protocol driver crate layout and vertebra-db feature selection
  - id: bigquery-crate
    resource: src/rs/vertebra-bigquery/Cargo.toml
    title: HTTP and Arrow IPC driver crate layout
  - id: oracle-crate
    resource: src/rs/vertebra-oracle/Cargo.toml
    title: Exact-version pin of a prerelease upstream client crate
  - id: registry
    resource: src/py/vertebra/db/registry.py::REGISTERED_CONFIG_TYPES
    title: Config class tuple that feeds URL scheme dispatch
  - id: driver-common
    resource: src/py/vertebra/db/driver/_common.py::BaseDatabaseConfig
    title: Dialect tags and lazy driver class resolution
  - id: conformance
    resource: src/py/tests/integration/db/test_driver_conformance.py::CacheConformanceSpec
    title: SQL and non-SQL conformance specs
  - id: conftest
    resource: src/py/tests/conftest.py
    title: Container fixture plugin list
  - id: drivers-chapter
    resource: .agents/bundles/knowledge/domains/data/database-drivers-and-dialers.md
    title: Existing driver layout, shared transport, and bundled cloud CA roots
  - id: collector-engines
    resource: sibling collector repository, collector/manifests/_platform.py::EngineFamily
    title: Engine families the assessment collector supports
  - id: collector-db2
    resource: sibling collector repository, collector/engines/db2/connector.py::Db2Collector
    title: Db2 live collector
  - id: collector-mongodb
    resource: sibling collector repository, collector/engines/mongodb/connector.py::MongodbCollector
    title: MongoDB live collector
  - id: collector-databricks
    resource: sibling collector repository, collector/engines/databricks/connector.py::DatabricksCollector
    title: Databricks live collector and token resolution
  - id: collector-sybase
    resource: sibling collector repository, collector/engines/sybase/connector.py::SybaseCollector
    title: SAP ASE live collector
  - id: crate-mongodb
    resource: https://crates.io/crates/mongodb/3.10.2
    title: Official MongoDB Rust driver
  - id: crate-bson
    resource: https://crates.io/crates/bson/3.1.0
    title: BSON encoding and decoding crate
  - id: crate-justybase-db2
    resource: https://crates.io/crates/justybase-db2/0.1.0-alpha.3
    title: Independent pure-Rust DRDA driver for Db2 LUW
  - id: crate-ibm-db
    resource: https://crates.io/crates/ibm_db/1.0.8
    title: Db2 crate that wraps the IBM CLI driver
  - id: crate-db2-placeholder
    resource: https://crates.io/crates/db2/0.0.2
    title: Placeholder Db2 crate
  - id: crate-arrowbricks
    resource: https://crates.io/crates/arrowbricks/6.5.0
    title: Community Databricks SQL client
  - id: crate-tiberius
    resource: https://crates.io/crates/tiberius/0.13.0
    title: SQL Server TDS driver used by vertebra-mssql
  - id: release-workflow
    resource: .github/workflows/release.yaml
    title: Per-package PyPI OIDC Trusted Publisher matrix
  - id: rust-oracledb-100
    resource: https://github.com/oracle/rust-oracledb/issues/100
    title: Open upstream issue requesting Connection::transaction_in_progress()
  - id: rust-oracledb-101
    resource: https://github.com/oracle/rust-oracledb/issues/101
    title: Open upstream issue on statement_cache reset when AUTH_MAX_OPEN_CURSORS is absent
  - id: rust-oracledb-beta6
    resource: https://github.com/oracle/rust-oracledb/releases/tag/v26.0.0-beta.6
    title: Latest published oracle/rust-oracledb release on crates.io and GitHub
  - id: pypi-warehouse-github-oidc
    resource: https://github.com/pypi/warehouse/blob/main/warehouse/oidc/models/github.py
    title: PendingGitHubPublisher uniqueness constraint across repository, owner, workflow, and environment
  - id: dbx-connector
    resource: https://pypi.org/project/databricks-sql-connector/4.9.0/
    title: Python connector backend options, read from the installed databricks/sql/client.py
  - id: fixtures
    resource: https://pypi.org/project/pytest-databases/0.20.0b3/
    title: Container fixtures for db2, mongodb, and sybase, read from the installed pytest_databases/docker/
  - id: web-search
    resource: Web search summaries read on 2026-12-05; primary pages not opened
    title: Vendor limits and third-party driver facts that were not checked against primary documentation
---

# Native Drivers for the Remaining Assessment Collector Engines

<!-- truth: start -->
- The assessment collector connects to Oracle, SQL Server, PostgreSQL, MySQL, MariaDB, IBM Db2, MongoDB and its compatible services, Databricks, and SAP ASE. Db2, MongoDB, Databricks, and SAP ASE have no native driver wheel here [^collector-engines] [^cargo-workspace].
- All four are feasible. Databricks SQL and MongoDB can start now. Db2 depends on one alpha crate. SAP ASE has no Rust client, so its wire protocol must be written here [^crate-mongodb] [^crate-justybase-db2] [^crate-tiberius].
- The existing SQL Server driver cannot reach SAP ASE. `tiberius` 0.13.0 covers TDS 7.0 through 7.4 and has no TDS 5.0 login [^crate-tiberius].
- The workspace builds `rustls` with the `aws_lc_rs` provider and `vertebra-db` installs it as the process default [^cargo-workspace] [^db-provider].
- No driver in this study was connected to a live server. Evidence is source reading, crates.io metadata, and a compile check of the two candidate crates.
<!-- truth: end -->

## Question & Scope

Which source engines does the assessment collector connect to that have no native driver wheel in this repository, and can each one get a `vertebra-<engine>` crate, a `vertebra._<engine>` extension, and an adapter under `src/py/vertebra/db/adapters/<engine>/`?

Facts about this repository were read at commit `2d02accc`. The working tree carried unrelated uncommitted edits from other work during the study, so line counts and dependency facts come from the commit, not the tree.

## Verdict by Engine

| Engine | Verdict | Build on | Model in this repo | Main risk |
| --- | --- | --- | --- | --- |
| Databricks SQL | Feasible now | In-house REST client on the workspace `reqwest` and `arrow-ipc` | `vertebra-bigquery` | No test container exists |
| MongoDB, Atlas, DocumentDB, Cosmos DB for MongoDB, Percona Server | Feasible now | `mongodb` 3.10.2 with `rustls-tls-aws-lc` | `vertebra-redis` and `vertebra-valkey` | It is not a SQL engine |
| IBM Db2 LUW | Feasible, with dependency risk | `justybase-db2` pinned at `=0.1.0-alpha.3` | `vertebra-mssql`, `vertebra-oracle` | Alpha crate first published 2026-10-15 |
| SAP ASE | Feasible, all protocol work is ours | Nothing exists | `vertebra-mssql` for layout only | Largest amount of new wire code |

## What the Collector Calls

Each new driver has to cover these calls. They are narrower than the existing drivers' full surface.

| Engine | Client today | Calls the driver must cover |
| --- | --- | --- |
| Db2 | `ibm_db` through a SQLSpec config | Connect with database, host, port, user, password, and an optional `security` value; run read-only SQL; return an Arrow table; close the pool [^collector-db2] |
| MongoDB | `pymongo` async client | Connect from a URI with a 5 second server selection timeout; run admin and database commands; `aggregate` with `maxTimeMS`; `find` with a projection; list collections; return typed BSON values [^collector-mongodb] |
| Databricks | `databricks-sql-connector` | Connect with host, HTTP path, and bearer token; execute SQL with values already substituted; fetch the whole result as Arrow [^collector-databricks] |
| SAP ASE | `pymssql` over FreeTDS with `TDSVER=5.0` | Connect with host, port, user, password, and database in autocommit mode; open one connection per user database; run SQL batches without bind parameters; return an Arrow table [^collector-sybase] |

The collector sets no TLS option on its SAP ASE connection and passes only `security` for Db2 [^collector-sybase] [^collector-db2].

## Databricks SQL

- **Build on:** the Statement Execution REST API with Arrow results fetched from presigned links. The workspace already has `reqwest` 0.13, `arrow-ipc` 60.1, and `lz4_flex` 0.14, and `vertebra-bigquery` already combines `reqwest` with Arrow IPC [^cargo-workspace] [^bigquery-crate].
- **No published vendor crate:** crates.io has no `databricks-sql-kernel`. The Python connector 4.9.0 describes a Rust kernel that it loads through its own optional extra, and calls that the supported REST path [^dbx-connector].
- **Community crate as reference only:** `arrowbricks` 6.5.0 (MIT) implements both REST and Thrift, but it pins Arrow 59.1 and `ring`, while this workspace pins Arrow 60 and `aws_lc_rs` [^crate-arrowbricks] [^cargo-workspace].
- **Auth:** the collector resolves one bearer token from an explicit token, the `databricks`, `az`, or `gcloud` command-line tools, an OAuth client-credentials exchange at `/oidc/v1/token`, an environment variable, or a config file. The driver needs a token and a refresh hook; resolution can stay in Python [^collector-databricks].
- **Cluster paths:** the collector's path normalizer also accepts cluster-style HTTP paths. The REST API takes a warehouse id, so those paths need the Thrift protocol. Plan Thrift as a later task in the same spec. This was not confirmed against the API reference.
- **Limits to design for (web search only):** inline results stop at 25 MiB and external links cover up to 100 GiB. Link downloads must not send the `Authorization` header. Results stay available for one hour [^web-search].
- **Tests:** there is no Databricks container, so tests are loopback HTTP fakes plus an opt-in live run against a real warehouse.

## MongoDB and Compatible Services

- **Build on:** `mongodb` 3.10.2 (Apache-2.0, minimum Rust 1.88) with `bson` 3.1.0 (MIT). It is Tokio-based and exposes `run_command`, `run_raw_command`, `run_cursor_command`, `aggregate`, `list_collections`, and raw batch cursors [^crate-mongodb] [^crate-bson].
- **TLS:** the `rustls-tls-aws-lc` feature matches the workspace provider. A dependency graph with only that feature contains `aws-lc-rs` and no `ring` [^crate-mongodb] [^db-provider].
- **Auth:** SCRAM, X.509, and PLAIN are built in. `MONGODB-AWS` sits behind `aws-auth`, which adds the AWS SDK config crates. OIDC accepts a caller-supplied callback, so the existing cloud token providers can feed it. `gssapi-auth` needs a system Kerberos library and should stay out of the default wheel [^crate-mongodb].
- **Driver surface:** MongoDB has no SQL, so it does not fit the SQL driver base classes. It needs a command and cursor API of its own. The Redis and Valkey adapters are the closest existing shape, and `CacheConformanceSpec` shows that a non-SQL conformance spec already exists [^conformance] [^drivers-chapter].
- **BSON values:** the collector classifies values by BSON type and measures encoded document size. The extension must expose typed BSON values and an encoder, or do that reduction in Rust [^collector-mongodb].
- **Compatible services:** the collector turns off profiler reads on DocumentDB and Cosmos DB [^collector-mongodb]. DocumentDB is reported to require TLS with the AWS RDS certificate roots (web search only) [^web-search]. This repository already bundles those roots [^drivers-chapter].
- **Oracle Database API for MongoDB:** `oracle/rust-oracledb` speaks Oracle Net only and has zero MongoDB, BSON, or SODA APIs or open issues tracking them. Oracle Database 23ai and 26ai expose MongoDB compatibility through Oracle REST Data Services (ORDS) over the MongoDB wire protocol (web search only) [^web-search]. Those endpoints connect through `vertebra-mongodb`, not `vertebra-oracle`, using `authMechanism=PLAIN`, `authSource=$external`, `tls=true`, `retryWrites=false`, and `loadBalanced=true` [^crate-mongodb] [^web-search].
- **Upstream `oracle/rust-oracledb` status:** the latest published crate remains `26.0.0-beta.6` from 2026-11-12 [^rust-oracledb-beta6]. Both tracked upstream issues remain open as of 2026-12-05: issue 100 (`transaction_in_progress()`, maintainer asked whether a future `end_request()` method is sufficient) and issue 101 (`statement_cache` reset when `AUTH_MAX_OPEN_CURSORS` is absent, marked for investigation) [^rust-oracledb-100] [^rust-oracledb-101]. Thirty unreleased commits sit on upstream `main` (including PL/SQL `rows_affected() == 0`, token auth, DRCP return fix, pool growth fix, and Arrow 60.2), so a separate `vertebra-oracle` update should wait for the next release.
- **Tests:** the installed fixture package ships a MongoDB container fixture that defaults to `mongo:latest`. It is not in the plugin list yet [^fixtures] [^conftest].

## IBM Db2 LUW

- **Build on:** `justybase-db2` 0.1.0-alpha.3 (MIT, minimum Rust 1.98.1). It speaks DRDA directly over TCP or TLS with no IBM client library, and supports password login, the two encrypted-password mechanisms, TLS 1.2 and 1.3, pooling, row streaming, and query cancel [^crate-justybase-db2].
- **Why it is a risk:** it is an independent alpha, first published on 2026-10-15, and its own documentation says the API may change. Its live testing covers Db2 LUW 12.1.5 on Linux x64 and one 11.5.8 run. Db2 for z/OS and IBM i are outside its testing [^crate-justybase-db2].
- **Gaps to fill here:** it returns rows, not Arrow, so the Arrow conversion is ours. It caps a materialized result at 32 MiB, so the driver must use its streaming reader. Kerberos works only with a caller-supplied token [^crate-justybase-db2].
- **TLS provider:** it depends on `ring` directly, so the `_db2` wheel would contain `ring` next to the workspace provider. The other wheels are unaffected because each driver is its own extension [^crate-justybase-db2] [^mssql-crate].
- **Precedent:** `vertebra-oracle` already pins a prerelease upstream client at an exact version [^oracle-crate].
- **Other crates:** `ibm_db` 1.0.8 downloads and links the IBM CLI driver, which breaks self-contained wheels. `db2` 0.0.2 is an empty placeholder [^crate-ibm-db] [^crate-db2-placeholder].
- **Fallback:** if the alpha stalls, its MIT license allows a fork. Writing DRDA from nothing is about the size of that crate, roughly 31,000 lines including examples and benches [^crate-justybase-db2].
- **Tests:** the installed fixture package defaults to `icr.io/db2_community/db2:12.1.5.0`, the same server version the crate tests against [^fixtures].

## SAP ASE

- **No client exists:** crates.io searches for Sybase, TDS 5.0, ASE, and FreeTDS return only SQL Server drivers. `tiberius` builds only the SQL Server pre-login and login packets [^crate-tiberius].
- **What must be written:** the TDS 5.0 login and capability exchange, the language request, the result token parser, error and message tokens, cancel, and type conversion to Arrow.
- **First release can be small:** the collector sends SQL batches without bind parameters, and every one of its 22 SAP ASE query files casts columns to character types. Prepared statements, bulk load, and large object streaming can follow later [^collector-sybase].
- **Encrypted login (web search only):** servers configured to require network password encryption reject plain logins, so the login must also implement the RSA password exchange [^web-search].
- **Reference material (web search only):** permissively licensed TDS 5.0 drivers exist in Go and .NET, and the protocol specification is public. FreeTDS is LGPL, so it can be read but not copied [^web-search].
- **Reuse:** transport, TLS, the async bridge, Arrow export, and the cursor layout come from `vertebra-db` and the `vertebra-mssql` layout. None of the `tiberius`-typed codec code carries over [^mssql-crate].
- **Tests:** the installed fixture package defaults to the community image `datagrip/sybase:16.0` [^fixtures].

## Size Anchors

Lines of source at commit `2d02accc`, and upstream crate sizes as unpacked from crates.io.

| Item | Rust lines | Python adapter lines |
| --- | --- | --- |
| `vertebra-bigquery` | 5,756 | 3,672 |
| `vertebra-mssql` | 7,018 | 2,080 |
| `vertebra-redis` plus `vertebra-valkey` | 4,838 | 3,963 |
| `mongodb` 3.10.2 (upstream) | 57,129 | n/a |
| `justybase-db2` 0.1.0-alpha.3 (upstream) | 30,926 | n/a |
| `tiberius` 0.13.0 (upstream) | 38,454 | n/a |

## Shared Wiring per New Wheel

Every engine touches the same shared files, so engines are wired in one at a time.

- Workspace member and crate with a `_<engine>` library name and the `vertebra-db` features it needs [^cargo-workspace] [^mssql-crate].
- Stub file `src/py/vertebra/_<engine>.pyi` and an adapter package with `config.py`, `core.py`, `_sync.py`, `_async.py`, and `driver.py` [^drivers-chapter].
- A config class in `REGISTERED_CONFIG_TYPES` and a new dialect tag [^registry] [^driver-common].
- An optional-dependency extra, `<engine>-test` and `<engine>-wheel-check` Makefile targets, and CI matrix rows.
- A fixture plugin entry and a conformance spec entry [^conftest] [^conformance].

## PyPI Publishing Setup (Manual Step Before First Release)

All four package names return HTTP 404 on PyPI as of 2026-12-05 and are available: `vertebra-databricks`, `vertebra-mongodb`, `vertebra-db2`, and `vertebra-sybase`.

The release workflow publishes each companion package in its own matrix job using PyPI OIDC Trusted Publishers (`pypa/gh-action-pypi-publish@release/v1`, `id-token: write`) [^release-workflow]. PyPI enforces a database uniqueness constraint (`_pending_github_oidc_publisher_uc`) on pending publishers across `(repository_owner, repository_name, workflow_filename, environment)` [^pypi-warehouse-github-oidc]. Because all companion packages share `(cofin, vertebra, release.yaml, pypi)`, PyPI allows **at most one pending publisher at a time** for that tuple. Once a project already exists on PyPI, any number of projects can share the same permanent Trusted Publisher.

Two bootstrap paths work:

1. **Shipping multiple new drivers in one release (manual first publish):** build or download the GitHub Release wheels and sdist. Run a one-time `uv publish` or `twine upload` with a temporary PyPI API token to create each project, then revoke the token. Next, open `https://pypi.org/manage/project/<pkg>/settings/publishing/` and attach the shared Trusted Publisher below. Note that `upload_pypi` has `skip-existing: true` [^release-workflow].
2. **Shipping one new driver per release (sequential pending publisher):** register one Pending Publisher at `https://pypi.org/manage/account/publishing/` before releasing that driver. Once `release.yaml` publishes it, PyPI converts the pending row into a permanent Trusted Publisher link, freeing the pending slot for the next driver release.

| Field | Value |
| --- | --- |
| PyPI Project Name | `vertebra-databricks`, `vertebra-mongodb`, `vertebra-db2`, or `vertebra-sybase` |
| Owner | `cofin` |
| Repository name | `vertebra` |
| Workflow name | `release.yaml` |
| Environment name | `pypi` |

## Decisions and Recommendations

| Decision | Recommendation |
| --- | --- |
| TLS provider | Stay on `aws_lc_rs`, which the workspace already uses. Accept `ring` inside the `_db2` wheel only. |
| Db2 client | Adopt `justybase-db2` at an exact pin and rely on the conformance suite to catch upstream changes. |
| MongoDB surface | Give it a command and cursor API and a non-SQL conformance spec. Do not force it into the SQL driver contract. |
| Databricks protocol | REST first for SQL warehouses, Thrift later for cluster paths. |
| Order | Databricks, MongoDB, Db2, then SAP ASE. |

## How This Was Checked

- Read the collector connectors and this repository's crates, registry, and tests at commit `2d02accc`.
- Queried crates.io with `cargo info` and `cargo search` on 2026-12-05 and read the unpacked sources of `mongodb`, `bson`, `justybase-db2`, `ibm_db`, `db2`, `arrowbricks`, and `tiberius`.
- Ran `cargo check` on a throwaway crate outside this workspace. It depends on `mongodb` 3.10.2 with `rustls-tls-aws-lc`, `justybase-db2` 0.1.0-alpha.3, and `rustls` with `aws_lc_rs`. It passed on rustc 1.99.1. The crate had no PyO3 code.
- Items marked web search only were read from search summaries and not from the vendor pages.

## Skipped Subtrees & Open Risks

- No candidate crate was run against a server, and no extension was built for free-threaded Python.
- `vertebra-redis`, `vertebra-valkey`, and `vertebra-resp` were sized but not read, so their fit as a MongoDB model is a judgement from the knowledge chapter.
- The collector's SQL files were sampled only for column casts.
- The Databricks Thrift protocol was not evaluated.
- License terms for running the Db2 and SAP ASE container images in CI were not checked.
- Not read: `vertebra-core`, `vertebra-http`, `vertebra-py`, `vertebra-bundler`, `vertebra-storage`, `vertebra-spanner`, `vertebra-duckdb`, `vertebra-postgres`, `vertebra-sqlite`, `src/py/vertebra/extensions`, `src/ts`, `tools/`, and `docs/`.

[^cargo-workspace]: `src/rs/Cargo.toml` — workspace members and pinned dependencies.
[^db-provider]: `src/rs/vertebra-db/src/lib.rs` — installs the `aws_lc_rs` provider as the process default.
[^mssql-crate]: `src/rs/vertebra-mssql/Cargo.toml` — wire-protocol driver crate layout.
[^bigquery-crate]: `src/rs/vertebra-bigquery/Cargo.toml` — HTTP and Arrow IPC driver crate layout.
[^oracle-crate]: `src/rs/vertebra-oracle/Cargo.toml` — exact pin of a prerelease upstream client.
[^registry]: `src/py/vertebra/db/registry.py::REGISTERED_CONFIG_TYPES` — config classes behind URL scheme dispatch.
[^driver-common]: `src/py/vertebra/db/driver/_common.py::BaseDatabaseConfig` — dialect tags and lazy driver loading.
[^conformance]: `src/py/tests/integration/db/test_driver_conformance.py::CacheConformanceSpec` — SQL and non-SQL conformance specs.
[^conftest]: `src/py/tests/conftest.py` — container fixture plugin list.
[^drivers-chapter]: `.agents/bundles/knowledge/domains/data/database-drivers-and-dialers.md` — driver layout and bundled cloud CA roots.
[^collector-engines]: Sibling collector repository, `collector/manifests/_platform.py::EngineFamily`.
[^collector-db2]: Sibling collector repository, `collector/engines/db2/connector.py::Db2Collector`.
[^collector-mongodb]: Sibling collector repository, `collector/engines/mongodb/connector.py::MongodbCollector`.
[^collector-databricks]: Sibling collector repository, `collector/engines/databricks/connector.py::DatabricksCollector`.
[^collector-sybase]: Sibling collector repository, `collector/engines/sybase/connector.py::SybaseCollector`.
[^crate-mongodb]: https://crates.io/crates/mongodb/3.10.2
[^crate-bson]: https://crates.io/crates/bson/3.1.0
[^crate-justybase-db2]: https://crates.io/crates/justybase-db2/0.1.0-alpha.3
[^crate-ibm-db]: https://crates.io/crates/ibm_db/1.0.8
[^crate-db2-placeholder]: https://crates.io/crates/db2/0.0.2
[^crate-arrowbricks]: https://crates.io/crates/arrowbricks/6.5.0
[^crate-tiberius]: https://crates.io/crates/tiberius/0.13.0 — `src/tds/codec/login.rs::FeatureLevel`.
[^release-workflow]: `.github/workflows/release.yaml` — per-package `upload_pypi` matrix using OIDC Trusted Publishers.
[^rust-oracledb-100]: https://github.com/oracle/rust-oracledb/issues/100 — open issue on `Connection::transaction_in_progress()`.
[^rust-oracledb-101]: https://github.com/oracle/rust-oracledb/issues/101 — open issue on `statement_cache` reset when `AUTH_MAX_OPEN_CURSORS` is absent.
[^rust-oracledb-beta6]: https://github.com/oracle/rust-oracledb/releases/tag/v26.0.0-beta.6 — latest published `oracledb` crate release.
[^pypi-warehouse-github-oidc]: https://github.com/pypi/warehouse/blob/main/warehouse/oidc/models/github.py — `PendingGitHubPublisher` unique constraint `_pending_github_oidc_publisher_uc`.
[^dbx-connector]: `databricks-sql-connector` 4.9.0, `databricks/sql/client.py` connection docstring.
[^fixtures]: `pytest-databases` 0.20.0b3, `pytest_databases/docker/{db2,mongodb,sybase}.py`.
[^web-search]: Web search summaries read on 2026-12-05; primary pages not opened.
