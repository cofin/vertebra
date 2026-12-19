# Open Research Briefs (`research/`)

Un-promoted technical research briefs. Research from active and completed specs lives under each spec's `research/` directory or is folded into [`../knowledge/`](../knowledge/index.md).

- [Repo-Wide Performance, Correctness, and Non-Breaking Debloat Audit](repo-wide-performance-and-debloat_20261219.md) — Full-repository audit (`~740k` prod LOC across Python, Rust, WASM, MCP, and TypeScript) evaluating +20% perf / -20% non-breaking LOC targets and scoping one unified 8-chapter performance spec.
- [SQLSpec Performance, Non-Breaking Debloat, and Polyglot Surface Audit](sqlspec-perf-debloat-and-polyglot-surfaces_20261219.md) — Deep-dive SQLSpec, Rust DB/core, WASM, MCP, and `@vertebra/client` audit feeding the repo-wide brief.
- [Polyglot Test Suite Overhaul: Coverage, Isolation, and Maintainability](polyglot-test-suite-overhaul_20261219.md) — Separate overhaul plan across Python, Rust, and TypeScript test suites targeting -30%–40% test LOC, 71 -> 17 Cargo integration binaries, full `pytest -n auto` isolation, and polyglot branch/line coverage gates.
