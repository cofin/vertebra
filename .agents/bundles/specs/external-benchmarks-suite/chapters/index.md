# External Benchmarks Suite Chapters

Chapter catalog for [`external-benchmarks-suite`](../spec.md). Organizes Rust HTTP controls, PostgreSQL driver and SQLSpec SHM proxy parity, compliant endpoints, lean external packages, and `Makefile`/OKF sync into four sequential chapters.

| Chapter | Title | Depends on | Planning | State |
| --- | --- | --- | --- | --- |
| [`ch01-http-ingress-and-pg-drivers`](ch01-http-ingress-and-pg-drivers/spec.md) | HTTP Ingress Benchmark Controls, Seeders & PostgreSQL / SQLSpec SHM Parity | — | complete | planned |
| [`ch02-benchmark-endpoints-and-matrix`](ch02-benchmark-endpoints-and-matrix/spec.md) | Compliant Benchmark Endpoints & PostgreSQL SHM Ablation Matrix | `ch01-http-ingress-and-pg-drivers` | complete | planned |
| [`ch03-external-submission-packages`](ch03-external-submission-packages/spec.md) | Lean HttpArena, The Benchmarker v2 & Local Archived TFB Packages | `ch01-http-ingress-and-pg-drivers`, `ch02-benchmark-endpoints-and-matrix` | complete | planned |
| [`ch04-makefile-docs-and-okf-sync`](ch04-makefile-docs-and-okf-sync/spec.md) | `Makefile` Targets & OKF Knowledge Sync | `ch01-http-ingress-and-pg-drivers`, `ch02-benchmark-endpoints-and-matrix`, `ch03-external-submission-packages` | complete | planned |

## Execution Order Summary

1. **Step 1 (`ch01-http-ingress-and-pg-drivers`)**: Add opt-in `ServerConfig.server_header` and `h1_pipeline_flush`, benchmark models (`HelloMessage`, `FortuneRow`, 9-column `AsyncDbItem`, `AsyncDbResponse`), `fortune`/`items` seeders, `strip_shm_broker_dsn`, `AsyncpgWorldDriver`/`PsycopgAsyncWorldDriver`, and SQLSpec `ProxyAsyncConfig` SHM parity.
2. **Step 2 (`ch02-benchmark-endpoints-and-matrix`)**: Wire dynamic `/json` (including `data_frameworks.py`), `/plaintext`, `/fortunes`, and `/async-db` across internal benchmark apps and add 5 SHM PostgreSQL ablation targets (`8171`–`8175`) and `pg-ablation` CLI presets.
3. **Step 3 (`ch03-external-submission-packages`)**: Build lean submission packages under `tools/benchmarks/external/` for HttpArena (`vertebra`, `vertebra-asgi`, `vertebra-grpc`), The Benchmarker v2 (`python/vertebra/`), and local archived TFB (`vertebra.dockerfile`, `vertebra-ft.dockerfile`, `vertebra-sqlspec.dockerfile`), backed by offline contract tests.
4. **Step 4 (`ch04-makefile-docs-and-okf-sync`)**: Add `Makefile` targets (`bench-pg-ablation`, `bench-external-check`) and update OKF knowledge chapters before opening the PR.
