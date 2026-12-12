---
type: Task
id: "perf-headroom:ch01:t01"
chapter_id: ch01-bench-baseline
title: Release benchmark environment
description: Create the worktree-local release environment behind .tmp/bench-env.sh, build release artifacts into it, prove the shared .venv is untouched, and describe the mechanism in the benchmark knowledge chapter.
status: stable
state: pending
priority: P1
verification_strategy: characterization
worksheet_format: compact
depends_on: []
read_set:
  - .agents/bundles/specs/perf-headroom/chapters/ch01-bench-baseline/spec.md
  - Makefile
  - pyproject.toml
  - src/py/vertebra/supervisor/_supervisor.py
  - .agents/bundles/knowledge/testing/benchmarks-and-free-threaded.md
files:
  - .agents/bundles/knowledge/testing/benchmarks-and-free-threaded.md
tests: []
estimated_loc: 25
plan_revision: 3
plan_commit: 4bec977f3
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: chapter-spec
    resource: repo:.agents/bundles/specs/perf-headroom/chapters/ch01-bench-baseline/spec.md
    title: "Release Benchmark Environment and Rebuilding inside the environment"
  - id: makefile
    resource: repo:Makefile
    title: "build, ts-install, bench-tools, and rs-test targets"
  - id: pyproject
    resource: repo:pyproject.toml
    title: "Root [tool.maturin], dependency groups, and editable extension sources"
  - id: find-binary
    resource: repo:src/py/vertebra/supervisor/_supervisor.py::find_server_binary
    title: "Server binary lookup order"
  - id: bench-guide
    resource: repo:.agents/bundles/knowledge/testing/benchmarks-and-free-threaded.md
    title: "Benchmark knowledge chapter"
tags: [benchmarks, release-build, environment]
---

# ch01:t01 — Release Benchmark Environment

## Objective & Scope Boundary

Create the isolated release environment every chapter of this plan builds, tests, and benchmarks in, and build release artifacts into it (R1.3, release build). The chapter spec's Release Benchmark Environment section defines every command; this worksheet orders them.[^chapter-spec]

In scope: `.tmp/bench-env.sh`, `.tmp/venv-bench`, the release build, the isolation checks, and one closing section in the benchmark knowledge chapter. Out of scope: any source change, any change to the shared `.venv` or the primary checkout, the baseline run (t04), and committing anything under `.tmp/`.

## Bounded Read Manifest

- Chapter spec section Release Benchmark Environment, with its sub-sections Rebuilding inside the environment and Cargo commands that link Python.[^chapter-spec]
- `Makefile` targets `build`, `ts-install`, `bench-tools`, and `rs-test`.[^makefile]
- `pyproject.toml` `[tool.maturin]` and `[dependency-groups]`.[^pyproject]
- `find_server_binary` in `src/py/vertebra/supervisor/_supervisor.py`.[^find-binary]
- `benchmarks-and-free-threaded.md`, its last numbered section and the `Provenance sources:` line after it.[^bench-guide]

## Contracts & Edge Cases

Run every step from the worktree root.

1. Run environment step 1: write `.tmp/bench-env.sh` with the quoted heredoc, exactly as the spec gives it.
2. Run environment step 2: write `.tmp/bench/shared-venv-pth.sha256` (the `.pth` and `*.dist-info/METADATA` hashes) and `.tmp/bench/shared-venv-dist-info.sha256` (the hash of the sorted `*.dist-info` names) before any build.
3. Run environment step 3. First run `df -B1G --output=avail .`; if it prints a value below `60`, stop and report it, deleting nothing. Then `source .tmp/bench-env.sh`, `uv sync`, `make ts-install`, `make build`, `make bench-tools`. If `make bench-tools` reports a load driver it cannot install, record the driver name in the commit body and continue; `oha` is the only driver the baseline scenarios need, and a missing `oha` stops the task.
4. Run environment step 4: import paths, both executables, the checksum check, and the names check. If either check reports a change, stop and report it; do not continue or repair.
5. Run the server-binary command from Rebuilding inside the environment once. The single-package build leaves `vertebra-db`'s empty `default` feature off where the workspace build turns it on, so this first run recompiles `vertebra-db` and `vertebra-http` with no code difference. Later runs of the same command reuse those artifacts.
6. In `benchmarks-and-free-threaded.md`, add a section `## Release Benchmarks in a Linked Worktree` after the last numbered section and before the `Provenance sources:` line. The heading carries no number, and no existing section is renumbered. It states, in present tense:
   - A linked worktree's `.venv` can link to the primary checkout's environment, so `make dev`, `make build`, and `maturin develop` there would repoint that environment's editable installs at the worktree.
   - Release builds and benchmarks in such a worktree run with `UV_PROJECT_ENVIRONMENT` set to an environment under the ignored `.tmp/` folder, with `PYO3_PYTHON` pointing at its interpreter and `CARGO_TARGET_DIR` at the worktree's `src/rs/target`.
   - `find_server_binary` checks `VERTEBRA_SERVER_BINARY` before `CARGO_TARGET_DIR`, so the variable is unset for these runs.
   - Rebuilds stay in release mode: `maturin develop --uv -r` with `-m src/rs/vertebra-<ext>/Cargo.toml` for a companion extension, without `-m` for `_vertebra` (the root `[tool.maturin]` builds it), and `cargo build --release -p vertebra-http --features python,tls,compression,http3` for the server binary.
   - Two checks guard every rebuild: a checksum of the shared environment's `.pth` files and distribution metadata before and after, and the import paths of `vertebra` and its extensions. A hash of the sorted distribution directory names also catches an added distribution.
   - Cite existing footnotes (`[^src-makefile]`, `[^src-pyproject-toml]`) and add none that lack a definition. Record no benchmark numbers.

Edge cases:

- `uv sync --frozen` fails when `uv.lock` is out of date with `pyproject.toml`. Report the failure and stop; the task never relocks.
- `make build` runs `uv build`, which writes `dist/`. `dist/`, `.tmp/`, and `*.so` are ignored, so the commit holds only the knowledge chapter edit.
- `git status --short` shows any other new change, such as a lockfile: report it and leave it unstaged.

## Test Matrix

| Check | Expected result |
| --- | --- |
| `cat .tmp/bench-env.sh` | Five lines; the first contains the literal text `$(git rev-parse --show-toplevel)` |
| Environment step 4 import paths | Every path starts with the worktree's `src/py/vertebra/` |
| `test -x src/rs/target/release/vertebra-server && test -x "$UV_PROJECT_ENVIRONMENT/bin/vtb"` | Exit `0` |
| `uv run --no-sync python -c "from vertebra.supervisor._supervisor import find_server_binary; print(find_server_binary())"` | The worktree's `src/rs/target/release/vertebra-server` |
| `df -B1G --output=avail .`, before `make build` | `60` or more |
| `sha256sum -c .tmp/bench/shared-venv-pth.sha256` | Only `OK` lines |
| Names check from environment step 2 | No output |
| `rg -n '^## ' .agents/bundles/knowledge/testing/benchmarks-and-free-threaded.md` | Existing numbered headings unchanged; `## Release Benchmarks in a Linked Worktree` last |
| `flow okf validate` | No finding names the edited knowledge chapter |

## Verification

```bash
source .tmp/bench-env.sh
"$PYO3_PYTHON" -c "import vertebra, vertebra._vertebra as a, vertebra._duckdb as b, vertebra._sqlite as c, vertebra._storage as d; print(vertebra.__file__, a.__file__, b.__file__, c.__file__, d.__file__)"
test -x src/rs/target/release/vertebra-server && test -x "$UV_PROJECT_ENVIRONMENT/bin/vtb"
uv run --no-sync python -c "from vertebra.supervisor._supervisor import find_server_binary; print(find_server_binary())"
(cd src/rs && cargo build --release -p vertebra-http --features python,tls,compression,http3)
sha256sum -c .tmp/bench/shared-venv-pth.sha256
(cd "$(readlink -f .venv)/lib/python3.12/site-packages" && ls -1d *.dist-info | sort | sha256sum) | diff - .tmp/bench/shared-venv-dist-info.sha256
rg -n '^## ' .agents/bundles/knowledge/testing/benchmarks-and-free-threaded.md
flow okf validate
git status --short
```

## Acceptance Criteria

- `.tmp/bench-env.sh` matches the spec and resolves paths from the Git top level when sourced.
- The environment imports `vertebra` and its extensions from the worktree, and the release server binary and `vtb` exist.
- The shared environment's checksums and distribution names match before and after the build.
- The knowledge chapter ends with the unnumbered release-benchmark section, in present tense, with no numbers and no renumbered sections.
- Every command under Verification exits `0`.

[^chapter-spec]: repo:.agents/bundles/specs/perf-headroom/chapters/ch01-bench-baseline/spec.md
[^makefile]: repo:Makefile
[^pyproject]: repo:pyproject.toml
[^find-binary]: repo:src/py/vertebra/supervisor/_supervisor.py::find_server_binary
[^bench-guide]: repo:.agents/bundles/knowledge/testing/benchmarks-and-free-threaded.md
