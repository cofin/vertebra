# Clean-Break Overhaul Chapters

Chapter catalog for [`clean-break-overhaul`](../spec.md), partitioning the consolidated clean-break PR (19 open issues, direct DB-to-HTTP SQLSpec serialization, measured performance headroom, dead-code removal, monolith splits, dev HMR, `@vertebra/client` overhaul, and annotation cleanup) into eight deliverable-scoped chapters.

| Chapter | Title | Depends on | Planning | State |
| --- | --- | --- | --- | --- |
| [`ch02-serializers-bridge-caches`](ch02-serializers-bridge-caches/spec.md) | `msgspec>=0.23.0`, Unified Serializers, L1/L2 Bridge, Vectorcall & GC Safety | — | complete | completed |
| [`ch01-wire-routing-discovery`](ch01-wire-routing-discovery/spec.md) | Wire Protocol v2, PyO3 Routing, Discovery, Ingress TLS/WS & WS Bridge | `ch02-serializers-bridge-caches` | complete | completed |
| [`ch03-sqlspec-data-plane`](ch03-sqlspec-data-plane/spec.md) | Route-Scoped `SQLSpecPlugin`, Direct DB-to-HTTP Serialization & Driver Cleanups | `ch01-wire-routing-discovery`, `ch02-serializers-bridge-caches` | complete | completed |
| [`ch04-runtime-drivers-ingress-perf`](ch04-runtime-drivers-ingress-perf/spec.md) | DuckDB `prepare_cached`, SQLite Caches, 2-Hop Async Drivers, Storage & Ingress Perf | `ch01-wire-routing-discovery`, `ch03-sqlspec-data-plane` | complete | completed |
| [`ch05-dead-code-and-dedup`](ch05-dead-code-and-dedup/spec.md) | 17 MiB `BatchWriter` & Dead Code Removal, SQL Queue Consolidation & Store Dedup | `ch01-wire-routing-discovery`, `ch04-runtime-drivers-ingress-perf` | complete | completed |
| [`ch07-frontend-hmr-and-ts-sdk`](ch07-frontend-hmr-and-ts-sdk/spec.md) | Unified Rust Dev HMR, Import-Map Subpath Fix & `@vertebra/client` Overhaul | `ch01-wire-routing-discovery`, `ch05-dead-code-and-dedup` | complete | completed |
| [`ch06-monolith-rewrites`](ch06-monolith-rewrites/spec.md) | Python Package Monolith Splits, Rust Module Splits & `tests.rs` Extraction | `ch05-dead-code-and-dedup`, `ch07-frontend-hmr-and-ts-sdk` | complete | completed |
| [`ch08-annotations-docs-verification`](ch08-annotations-docs-verification/spec.md) | Future-Annotations Removal (`#355`), `#352`/`#353`, OKF Docs/ADRs & Release Check | `ch06-monolith-rewrites`, `ch07-frontend-hmr-and-ts-sdk` | complete | completed |

## Execution Order Summary

Chapters execute strictly sequentially (one chapter at a time, with parallel separate-file tasks inside each chapter):

1. **Step 1**: `ch02-serializers-bridge-caches` executes first on serializers, `msgspec_bridge.rs`, vectorcall hydration, and struct GC safety.
2. **Step 2**: `ch01-wire-routing-discovery` executes second (depending on `ch02`) so Wire Protocol v2, PyO3 routing, discovery, and `_responses.py` build cleanly on `ch02`'s unified serializer pool without file overlaps.
3. **Step 3**: `ch03-sqlspec-data-plane` executes once wire and serializer contracts settle.
4. **Step 4**: `ch04-runtime-drivers-ingress-perf` lands measured driver, storage, async bridge, ingress, and Python dispatch optimizations plus benchmark parity.
5. **Step 5**: `ch05-dead-code-and-dedup` removes ~17 MiB of unused `BatchWriter` startup RAM, dead Rust/Python shims, `Cargo.lock` dev deps, and 6,674 LOC of duplicated SQL queue code.
6. **Step 6**: `ch07-frontend-hmr-and-ts-sdk` lands unified Rust HMR (`hmr.rs`), import-map subpath fixes, and the `@vertebra/client` overhaul without colliding with `.venv` rebuilds or `Cargo.lock` changes.
7. **Step 7**: `ch06-monolith-rewrites` decomposes deduplicated Python and Rust monoliths (and `test_orchestrator.py`) into cohesive packages and `tests.rs` submodules.
8. **Step 8**: `ch08-annotations-docs-verification` strips `from __future__ import annotations` repo-wide, adds specs link-integrity validation, curates OKF v0.3 knowledge and ADR-008 through ADR-011, updates `docs/changelog/index.md` and `CHANGELOG.md`, and runs full verification and benchmarks.
