---
type: Task
id: "ch04:t25"
chapter_id: ch04-runtime-drivers-ingress-perf
title: "Add vtb-h2c and vtb-h2-tls benchmark targets with ephemeral TLS cert hook"
description: "Add scheme support to Target and build_url, implement EphemeralTlsCertHook in runner.py, wire it in cli.py, and register vtb-h2c (port 8023) and vtb-h2-tls (port 8024) in targets.py."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: integration_acceptance
depends_on:
  - "ch04:t24"
read_set:
  - "tools/benchmarks/targets.py:35-100"
  - "tools/benchmarks/targets.py:280-316"
  - "tools/benchmarks/targets.py:555-605"
  - "tools/benchmarks/targets.py:1090-1101"
  - "tools/benchmarks/runner.py:195-304"
  - "tools/benchmarks/cli.py:95-155"
  - "src/py/tests/unit/tools/test_benchmarks_cli.py:1-120"
  - "src/py/tests/unit/tools/test_bench_runner_hooks.py:1-120"
files:
  - tools/benchmarks/targets.py
  - tools/benchmarks/runner.py
  - tools/benchmarks/cli.py
tests:
  - src/py/tests/unit/tools/test_benchmarks_cli.py
  - src/py/tests/unit/tools/test_bench_runner_hooks.py
estimated_loc: 160
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: null
claimed_at: null
commit: 7a0a950c
sources:
  - id: bench-targets
    resource: "repo:tools/benchmarks/targets.py::ALL_TARGETS"
    title: "Benchmark target registry"
  - id: bench-runner
    resource: "repo:tools/benchmarks/runner.py::ServerRunner"
    title: "Benchmark server runner and lifecycle hooks"
  - id: bench-cli
    resource: "repo:tools/benchmarks/cli.py::_build_target_hooks"
    title: "Benchmark CLI target hook and load config builder"
tags:
  - benchmarks
  - http2
  - tls
---

# ch04:t25 — Add `vtb-h2c` and `vtb-h2-tls` Benchmark Targets with Ephemeral TLS Cert Hook

## Objective & Scope Boundary

Add cleartext HTTP/2 (`vtb-h2c`) and TLS HTTP/2 (`vtb-h2-tls`) targets in `tools/benchmarks/targets.py`, and add `scheme` support to `Target` and `build_url`[^bench-targets][^bench-runner]. Implement `EphemeralTlsCertHook` in `tools/benchmarks/runner.py` and wire it in `tools/benchmarks/cli.py::_build_target_hooks` so HTTP/2 benchmarks run end-to-end with `h2load` without committed certificate fixtures or port collisions[^bench-cli].

## Bounded Read Manifest

- `tools/benchmarks/targets.py:35-100` — `Target` `__slots__` and `__init__`.
- `tools/benchmarks/targets.py:280-316` — `_vtb(...)` helper defaulting `category="vertebra"`.
- `tools/benchmarks/targets.py:555-605` — `ALL_TARGETS` `_vtb(...)` entries and port `8022` neighbor.
- `tools/benchmarks/targets.py:1090-1101` — `VERTEBRA_TARGETS` computed comprehension over `ALL_TARGETS` filtered by `category == "vertebra"`.
- `tools/benchmarks/runner.py:195-304` — `ServerRunner`, `ServerLifecycleHook` protocol, and `build_url`.
- `tools/benchmarks/cli.py:95-155` — `_build_target_hooks`, `_select_driver`, and `_build_load_config`.
- `src/py/tests/unit/tools/test_benchmarks_cli.py:1-120` — CLI driver selection and URL building tests.
- `src/py/tests/unit/tools/test_bench_runner_hooks.py:1-120` — `ServerRunner` hook lifecycle tests.

## Contracts & Edge Cases

- **`tools/benchmarks/targets.py`**:
  - Add `"scheme"` to `Target.__slots__` and `scheme: str = "http"` parameter to `Target.__init__` and `_vtb(...)`.
  - Register two new `_vtb(...)` entries inside `ALL_TARGETS` with `category="vertebra"` (so the `VERTEBRA_TARGETS` list comprehension at `tools/benchmarks/targets.py:1094` includes both automatically):
    - `vtb-h2c`: port `8023`, `protocol="http2"`, `scheme="http"`, `transport="native"`, `category="vertebra"`, `env={"VERTEBRA_H2C": "1"}`, serving the standard benchmark app (`_VTB_APP`).
    - `vtb-h2-tls`: port `8024`, `protocol="http2"`, `scheme="https"`, `transport="native"`, `category="vertebra"`, serving `_VTB_APP` (TLS cert/key env vars injected at runtime by `EphemeralTlsCertHook`).
  - Confirm ports `8023` and `8024` have zero collisions across `ALL_TARGETS`.
- **`tools/benchmarks/runner.py`**:
  - Update `def build_url(host: str, port: int, path: str, *, scheme: str = "http") -> str: return f"{scheme}://{host}:{port}{path}"`.
  - Implement `class EphemeralTlsCertHook` conforming to `ServerLifecycleHook`:
    - `pre_start(self) -> dict[str, str]`: creates a `tempfile.TemporaryDirectory(prefix="vertebra-bench-tls-")`, generates a self-signed RSA/ECDSA PEM certificate + private key for `127.0.0.1`/`localhost` (preferring `openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes -keyout ... -out ... -days 1 -subj /CN=127.0.0.1 -addext subjectAltName=IP:127.0.0.1,DNS:localhost` with a clear `RuntimeError` if `openssl` is unavailable), and returns `{"VERTEBRA_TLS_CERT": cert_path, "VERTEBRA_TLS_KEY": key_path}`.
    - `post_stop(self) -> None`: cleans up the temporary directory unconditionally (`self._tmpdir.cleanup()`) and resets `self._tmpdir = None`.
- **`tools/benchmarks/cli.py`**:
  - Update `_build_target_hooks(target)` to collect hooks in a `list[ServerLifecycleHook]`: append `BrokerHostHook(...)` when `target.broker_mode.lower() == "shm_broker"` and append `EphemeralTlsCertHook()` when `target.scheme.lower() == "https"`.
  - Update `_build_load_config` to call `build_url(target.host, target.port, scenario.path, scheme=target.scheme)` so `vtb-h2-tls` produces `https://127.0.0.1:8024/...` and `vtb-h2c` produces `http://127.0.0.1:8023/...` (both automatically selecting `h2load` via `_select_driver`).
- **Edge cases**:
  - `EphemeralTlsCertHook.post_stop()` must be idempotent (calling twice or calling after a failed `pre_start()` must not raise).
  - Zero inline `#` comments in Python; use PEP 585/604 types and Google docstrings.

## Test Matrix

| Case | File | Assertion |
| --- | --- | --- |
| Target registration, ports, `h2load` selection, `https://` URL | `test_benchmarks_cli.py` | `vtb-h2c` (port `8023`, `http://`, `VERTEBRA_H2C=1`) and `vtb-h2-tls` (port `8024`, `https://`, `EphemeralTlsCertHook` attached) both resolve to `h2load` and pass `test_targets_no_port_collisions`. |
| `EphemeralTlsCertHook` lifecycle and cleanup | `test_bench_runner_hooks.py` | `pre_start()` creates readable PEM files and returns `VERTEBRA_TLS_CERT` + `VERTEBRA_TLS_KEY`; `post_stop()` removes the temp directory cleanly and is idempotent. |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/tools/test_bench_infrastructure.py src/py/tests/unit/tools/test_benchmarks_cli.py src/py/tests/unit/tools/test_bench_runner_hooks.py -q --tb=short
uv run --no-sync ruff check tools/benchmarks/targets.py tools/benchmarks/runner.py tools/benchmarks/cli.py
uv run --no-sync mypy tools/benchmarks/targets.py tools/benchmarks/runner.py tools/benchmarks/cli.py
```

## Acceptance Criteria

- [ ] `vtb-h2c` (`8023`) and `vtb-h2-tls` (`8024`) are registered in `targets.py` with zero port collisions and select `h2load`.
- [ ] `EphemeralTlsCertHook` generates temporary self-signed PEM files on `pre_start()` and removes them on `post_stop()`.
- [ ] `build_url` supports `scheme` and CLI builds `https://` URLs for `vtb-h2-tls`.
- [ ] Pytest, Ruff, and Mypy checks pass with zero errors.

Send the configured request method and bytes with h2load. Verify response status before reporting throughput.

h2load 1.71 completed 23,707 requests without errors across four one-second local smoke checks. Both h2c and TLS 1.3 served GET /plaintext and POST /echo. These runs check request semantics and protocol negotiation.
