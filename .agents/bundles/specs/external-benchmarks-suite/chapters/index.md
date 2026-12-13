# External Benchmarks Suite Chapters

Chapter catalog for [`external-benchmarks-suite`](../spec.md), organizing the single consolidated PR (Rust HTTP benchmark headers/pipelining, full PostgreSQL driver & ORM parity, compliant `/fortunes` and `/async-db` endpoints, HttpArena / The Benchmarker v2 / local TFB packages, and `Makefile`/OKF sync) into four sequential chapters.

| Chapter | Title | Depends on | Planning | State |
| --- | --- | --- | --- | --- |
| [`ch01-http-ingress-and-pg-drivers`](ch01-http-ingress-and-pg-drivers/spec.md) | HTTP Ingress Benchmark Controls, Seeders & PostgreSQL Driver Parity | — | complete | planned |
| [`ch02-benchmark-endpoints-and-matrix`](ch02-benchmark-endpoints-and-matrix/spec.md) | Compliant Benchmark Endpoints & 2D PostgreSQL Ablation Matrix | `ch01-http-ingress-and-pg-drivers` | complete | planned |
| [`ch03-external-submission-packages`](ch03-external-submission-packages/spec.md) | HttpArena, The Benchmarker v2 & Local Archived TFB Packages | `ch01-http-ingress-and-pg-drivers`, `ch02-benchmark-endpoints-and-matrix` | complete | planned |
| [`ch04-makefile-docs-and-okf-sync`](ch04-makefile-docs-and-okf-sync/spec.md) | `Makefile` Targets & OKF Knowledge Sync | `ch01-http-ingress-and-pg-drivers`, `ch02-benchmark-endpoints-and-matrix`, `ch03-external-submission-packages` | complete | planned |

## Execution Order Summary

1. **Step 1 (`ch01-http-ingress-and-pg-drivers`)**: Add opt-in `ServerConfig.server_header` and `h1_pipeline_flush`, `FortuneRow`/`AsyncDbItem`/`encode_json_hello`/`render_fortunes_html`, `fortune`/`items` seeders, and `AsyncpgWorldDriver`/`PsycopgAsyncWorldDriver` + ORM/SQLite parity.
2. **Step 2 (`ch02-benchmark-endpoints-and-matrix`)**: Wire dynamic `/json`, `/plaintext`, `/fortunes`, and `/async-db` across native/ASGI/RSGI/WSGI benchmark apps and add the 2D Postgres ablation targets (`8171`–`8178`) and `pg-ablation` CLI preset.
3. **Step 3 (`ch03-external-submission-packages`)**: Build submission-ready external packages under `tools/benchmarks/external/` for HttpArena (`vertebra`, `vertebra-ft`, `vertebra-asgi`, `vertebra-rsgi`, `vertebra-sqlspec`, `vertebra-alchemy`), The Benchmarker v2 (port `3000`), and local archived TFB (6 Dockerfiles), backed by offline contract tests.
4. **Step 4 (`ch04-makefile-docs-and-okf-sync`)**: Add `Makefile` targets (`bench-pg-ablation`, `bench-external-check`) and update OKF knowledge chapters before opening the PR.
