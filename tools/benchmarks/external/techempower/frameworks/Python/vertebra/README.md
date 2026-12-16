# Vertebra — Local Archived TechEmpower Reference Suite

Local reference package for the archived TechEmpower Framework Benchmarks (`tfb`) harness.

## Included Permutations

- `default` (`vertebra.dockerfile`): Multi-worker `--topology shm` server (`vtb run app:app`) using `vertebra-postgres` (`AsyncPostgreSQLDriver`) and the shared-memory `LeaseBroker` (`VTB_BENCH_BROKER_MODE=shm_broker`).
- `vertebra-ft` (`vertebra-ft.dockerfile`): Free-threaded Python (`3.14t` / `3.15t`) single-process multi-thread server (`--topology embedded --workers 0 --threads $(nproc)`) with `PYTHON_GIL=0` and `VERTEBRA_STRICT_FREE_THREADING=1`.
- `vertebra-sqlspec` (`vertebra-sqlspec.dockerfile`): Multi-worker `--topology shm` server using `SQLSpec` (`PostgresAsyncConfig`) over `vertebra-postgres` and SHM `LeaseBroker`.

## Environment & Compliance Settings

All three Dockerfiles expose port `8080` and configure:

- `VERTEBRA_SERVER_HEADER=vertebra` (mandatory TFB `Server` header)
- `VERTEBRA_H1_PIPELINE_FLUSH=1` (HTTP/1.1 `/plaintext` pipelining flush)
- `ARG INSTALL_SOURCE=pypi|source` (defaults to `pypi`)

`app.py` bridges PostgreSQL configuration from `VTB_BENCH_DB_DSN`, `DATABASE_URL`, or standard `PGHOST`/`PGPORT`/`PGUSER`/`PGPASSWORD`/`PGDATABASE` variables, and falls back to deterministic in-memory `world` and `fortune` datasets when no PostgreSQL host is configured.

## Local Build & Verification

Build from PyPI (default):

```bash
docker build -f vertebra.dockerfile -t vertebra-tfb .
docker build -f vertebra-ft.dockerfile -t vertebra-ft-tfb .
docker build -f vertebra-sqlspec.dockerfile -t vertebra-sqlspec-tfb .
```

Build from local repository source:

```bash
docker build \
  --build-arg INSTALL_SOURCE=source \
  --build-context repo=../../../../../../.. \
  -f vertebra.dockerfile \
  -t vertebra-tfb-source .
```

Run with an archived local `tfb` checkout (copying this directory into `<tfb>/frameworks/Python/vertebra/`):

```bash
./tfb --mode verify --test vertebra vertebra-ft vertebra-sqlspec
```
