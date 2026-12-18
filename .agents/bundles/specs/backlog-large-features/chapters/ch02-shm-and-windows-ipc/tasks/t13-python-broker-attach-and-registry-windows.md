---
type: Task
id: "ch02:t13"
chapter_id: ch02-shm-and-windows-ipc
title: "Wire Windows SHM broker attachment and DatabaseRegistry sharing in Python (#418)"
description: "Update SyncBrokerTransport._attach_unix_socket to close attach handles via BrokerAttachClient.close_handle, remove the win32 fallback in DatabaseRegistry._resolve_default_broker, and enable Windows registry/broker unit tests."
worksheet_format: compact
status: draft
state: completed
priority: high
verification_strategy: regression_tdd
depends_on:
  - "ch02:t11"
read_set:
  - "src/py/vertebra/extensions/broker/transport.py:333-346"
  - "src/py/vertebra/db/registry.py:451-501"
  - "src/py/tests/unit/db/test_registry.py:472-538"
  - "src/py/tests/unit/extensions/broker/test_shm_broker.py:425-476"
files:
  - src/py/vertebra/extensions/broker/transport.py
  - src/py/vertebra/db/registry.py
tests:
  - src/py/tests/unit/db/test_registry.py
  - src/py/tests/unit/extensions/broker/test_shm_broker.py
estimated_loc: 110
plan_revision: 2
plan_commit: "64b3c27"
state_revision: 1
claimed_by: null
claimed_at: null
commit: cdb3f5bce
sources:
  - id: py-broker-transport
    resource: "repo:src/py/vertebra/extensions/broker/transport.py::_BaseBrokerTransport"
    title: "Broker transport socket/pipe attachment"
  - id: py-registry
    resource: "repo:src/py/vertebra/db/registry.py::DatabaseRegistry"
    title: "Process-wide default shared-memory broker resolution"
tags:
  - windows
  - broker
  - registry
  - python
  - issue-418
completed_at: 2026-12-17T16:15:52Z
blocked_reason: null
---

## Objective & Scope Boundary

Wire Windows shared-memory broker attachment and `DatabaseRegistry` cross-process pool sharing in Python for GitHub issue `#418` [^py-broker-transport] [^py-registry]:
- Replace `os.close(raw_fd)` in `_attach_unix_socket` (`transport.py`) with `BrokerAttachClient.close_handle(raw_fd)` so Win32 section handles close cleanly without CRT `EBADF`.
- Remove the `sys.platform == "win32"` in-process fallback in `DatabaseRegistry._resolve_default_broker` (`registry.py`) so Windows processes share `VERTEBRA_BROKER_SHM_NAME` named segments across `spawn` workers.

Scope boundaries:
- Follow project Python style: no `from __future__ import annotations`, no inline `#` comments, PEP 585/604 types, Google-style docstrings.

## Bounded Read Manifest

- `src/py/vertebra/extensions/broker/transport.py:333-346` — `_attach_unix_socket` [^py-broker-transport]
- `src/py/vertebra/db/registry.py:451-501` — `DatabaseRegistry._resolve_default_broker` [^py-registry]
- `src/py/tests/unit/db/test_registry.py:472-538` — `win32`-skipped named broker tests
- `src/py/tests/unit/extensions/broker/test_shm_broker.py:425-476` — `test_uds_broker_attach_wrong_secret_perms_and_worker_transport`

## Contracts & Edge Cases

1. **`src/py/vertebra/extensions/broker/transport.py`**:
   - In `_attach_unix_socket`, call `BrokerAttachClient.close_handle(raw_fd)` in the `finally:` block instead of `os.close(raw_fd)` so both POSIX FDs and Windows `HANDLE`s close cleanly after `LeaseBroker.from_fd(raw_fd, shm_size)` duplicates them.
2. **`src/py/vertebra/db/registry.py`**:
   - Remove `if sys.platform == "win32": return LeaseBroker(pool_size=pool_size, max_overflow=max_overflow)` from `_resolve_default_broker` so Windows attaches to `VERTEBRA_BROKER_SHM_NAME` or creates `/vtb-pool-<pid>-<random>` and registers `_unlink_owned_broker` at exit.
3. **`src/py/tests/unit/db/test_registry.py`**:
   - Remove `@pytest.mark.skipif(sys.platform == "win32", reason="named shared memory is POSIX only")` on lines 473, 487, 506, and 520 so all four named/cross-process broker sharing tests run on Windows too.
4. **`src/py/tests/unit/extensions/broker/test_shm_broker.py`**:
   - Update `test_uds_broker_attach_wrong_secret_perms_and_worker_transport` to use `tmp_path` instead of hardcoded `dir="/tmp"` on Windows. Guard POSIX `os.chmod` checks (`os.chmod(sock_dir, 0o700)` at line 429 and both `os.chmod(..., 0o755)` rejection blocks at lines 444-449 and 470-475) under `if os.name == "posix":` while running `BrokerHost` attach, wrong-secret rejection, and shared lease exhaustion on both platforms.

## Test Matrix

- `src/py/tests/unit/db/test_registry.py`: Named broker creation, spawned child lease sharing, `VERTEBRA_BROKER_SHM_NAME` attach, and env-var sizing across POSIX and Windows.
- `src/py/tests/unit/extensions/broker/test_shm_broker.py`: `BrokerHost` + `SyncBrokerTransport` attach handshake and wrong-secret rejection.

## Verification

- `uv run --no-sync ruff check src/py/vertebra/extensions/broker/transport.py src/py/vertebra/db/registry.py src/py/tests/unit/db/test_registry.py src/py/tests/unit/extensions/broker/test_shm_broker.py`
- `uv run --no-sync mypy src/py/vertebra/extensions/broker/transport.py src/py/vertebra/db/registry.py`
- `uv run --no-sync pytest src/py/tests/unit/db/test_registry.py src/py/tests/unit/extensions/broker/test_shm_broker.py -q --tb=short`

## Acceptance Criteria

- `DatabaseRegistry` and `SyncBrokerTransport` share named/attached SHM broker segments on Windows without falling back to per-process brokers.
- Ruff, Mypy, `test_registry.py`, and `test_shm_broker.py` pass.
