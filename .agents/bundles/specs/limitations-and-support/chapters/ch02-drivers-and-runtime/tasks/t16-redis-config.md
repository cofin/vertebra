---
type: Task
id: "t16"
chapter_id: ch02-drivers-and-runtime
title: "Expose Redis routing flags in Python"
description: "Expose Redis routing flags in Python."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: regression_tdd
depends_on: ["t15"]
read_set: ["src/py/vertebra/db/adapters/redis/config.py::RedisConfig","src/py/vertebra/db/adapters/redis/core.py::build_redis_client_kwargs","src/py/tests/unit/db/adapters/redis_valkey/test_driver.py:1-35"]
files:
  - "src/py/vertebra/db/adapters/redis/config.py"
  - "src/py/vertebra/db/adapters/redis/core.py"
  - "src/py/vertebra/db/driver/resp.py"
tests: ["src/py/tests/unit/db/adapters/redis_valkey/test_driver.py"]
estimated_loc: 80
plan_revision: 2
plan_commit: "c6dca30"
state_revision: 1
claimed_by: null
claimed_at: null
commit: bcca37b7
sources:
  - id: redis-config
    resource: "repo:src/py/vertebra/db/adapters/redis/config.py::RedisConfig"
    title: "Expose Redis routing flags in Python"
tags: [compatibility]
---
# Expose Redis routing flags in Python

## Objective & Scope Boundary

Expose Redis routing flags in Python.[^redis-config] Preserve unrelated driver defaults.

## Bounded Read Manifest

- `src/py/vertebra/db/adapters/redis/config.py::RedisConfig`
- `src/py/vertebra/db/adapters/redis/core.py::build_redis_client_kwargs`
- `src/py/tests/unit/db/adapters/redis_valkey/test_driver.py:1-35`

## Contracts & Edge Cases

Add read_from_replicas: bool = False and enable_capa_redirect: bool = False to RedisConfig only. Forward both through build_redis_client_kwargs for sync and async clients. Do not reinterpret the redirect retry count.

Include `read_from_replicas` and `enable_capa_redirect` in `RedisConfig.pool_key()` (`db/driver/resp.py:332-375`) to prevent silent native pool collisions.

## Test Matrix

Check default, individual and combined overrides reach both client factories for URL and node configurations. Confirm Valkey behavior and explicit retry budgets stay unchanged.

## Verification

```sh
make redis-test valkey-test
uv run --no-sync ruff check src/py/vertebra/db/adapters/redis/config.py src/py/vertebra/db/adapters/redis/core.py src/py/tests/unit/db/adapters/redis_valkey/test_driver.py
```

## Acceptance Criteria

- [x] Check default, individual and combined overrides reach both client factories for URL and node configurations.
- [x] Run the listed checks and identify any skipped live cases.
