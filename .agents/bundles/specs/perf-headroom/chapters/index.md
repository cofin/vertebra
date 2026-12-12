# Chapters: Non-Breaking Performance and Cleanup Headroom

Each chapter ships as one pull request. The pull requests form one linear stack on top of the root spec's `plan_commit`, in this order: ch01, ch02, ch03, ch05, ch06, ch07, ch08, ch09, ch11, ch12, ch04, ch10. The mounted-app work, the prefix-based mount router, trailing-slash routing, and `Request.app` are already in `plan_commit`. Every task works on the tree its predecessors in the stack leave; the Depends On column lists only what a chapter needs beyond its place in the stack.

| Chapter | State | Delivers | Depends on | Planning |
| --- | --- | --- | --- | --- |
| [ch01-bench-baseline](ch01-bench-baseline/spec.md) | planned | The isolated release environment, benchmarks that measure production paths, and a recorded release baseline | None | complete |
| [ch02-duckdb-statement-reuse](ch02-duckdb-statement-reuse/spec.md) | planned | Prepared-statement reuse and fewer bootstrap statements | ch01 | complete |
| [ch03-storage-local-fastpath](ch03-storage-local-fastpath/spec.md) | planned | One root resolution per store, calling-thread file reads, one-call memory puts | ch01 | complete |
| [ch04-python-request-path](ch04-python-request-path/spec.md) | planned | Plain-type guards, query fast path, cached compression backend, leaner middleware and DI | ch01, ch07 | complete |
| [ch05-async-completion-path](ch05-async-completion-path/spec.md) | planned | Two hand-offs per async driver call and a leaner completion drainer | ch02, ch03 | complete |
| [ch06-http-ingress](ch06-http-ingress/spec.md) | planned | Vectored writes, reused compressors, fewer per-request allocations | ch01 | complete |
| [ch07-bridge-submit-path](ch07-bridge-submit-path/spec.md) | planned | Fewer wakes, probes, and copies on the worker response path | ch01 | complete |
| [ch08-typescript-client](ch08-typescript-client/spec.md) | planned | Smaller bundle, fewer renders, cheaper A2UI updates | ch01 | complete |
| [ch09-rust-removals](ch09-rust-removals/spec.md) | planned | Unreachable Rust code and its startup memory removed | ch06, ch07 | complete |
| [ch10-python-removals](ch10-python-removals/spec.md) | planned | Unreachable Python helpers removed | ch04, ch05, ch09 | complete |
| [ch11-release-profile](ch11-release-profile/spec.md) | planned | Release profile chosen from a measurement | ch09 | complete |
| [ch12-free-threaded-contention](ch12-free-threaded-contention/spec.md) | planned | Free-threaded candidates applied where measured | ch09, ch11 | complete |

* [ch01 — Benchmark Baseline](ch01-bench-baseline/spec.md) — [planned] Create the isolated release environment, point benchmarks at production paths, and record a release baseline.
* [ch02 — DuckDB Statement Reuse](ch02-duckdb-statement-reuse/spec.md) — [planned] Reuse prepared statements and skip bootstrap statements that equal engine defaults.
* [ch03 — Local Storage Fast Path](ch03-storage-local-fastpath/spec.md) — [planned] Resolve the storage root once, read files on the calling thread, and build put results in one call.
* [ch04 — Python Request Path](ch04-python-request-path/spec.md) — [planned] Skip repeated classification, parsing, imports, and allocations on common request shapes.
* [ch05 — Async Completion Path](ch05-async-completion-path/spec.md) — [planned] Halve thread hand-offs in async blocking drivers and trim the completion drainer.
* [ch06 — HTTP Ingress](ch06-http-ingress/spec.md) — [planned] Forward vectored writes, reuse compressor state, and cut per-request allocations.
* [ch07 — Bridge Submit Path](ch07-bridge-submit-path/spec.md) — [planned] Remove needless wakes, exception-building probes, and copies between worker and server.
* [ch08 — TypeScript Client](ch08-typescript-client/spec.md) — [planned] Shrink the bundle and cut renders and clones.
* [ch09 — Rust Removals](ch09-rust-removals/spec.md) — [planned] Delete unreachable Rust code and the startup memory it reserves.
* [ch10 — Python Removals](ch10-python-removals/spec.md) — [planned] Delete unreachable Python helpers.
* [ch11 — Release Profile](ch11-release-profile/spec.md) — [planned] Measure thin against full link-time optimisation and align the profile with its documents.
* [ch12 — Free-Threaded Contention](ch12-free-threaded-contention/spec.md) — [planned] Measure free-threaded contention and apply the candidates that show a gain.
