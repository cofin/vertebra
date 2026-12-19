---
type: Task
id: "t15"
chapter_id: ch02-drivers-and-runtime
title: "Pass replica reads and redirect negotiation to RESP"
description: "Pass replica reads and redirect negotiation to RESP."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: regression_tdd
depends_on: []
read_set: ["src/rs/vertebra-resp/src/config.rs::RedisBuildOptions","src/rs/vertebra-redis/src/py_client.rs::build_engine_from_args","src/py/vertebra/_redis.pyi:72-220"]
files: ["src/rs/vertebra-resp/src/config.rs","src/rs/vertebra-redis/src/py_client.rs","src/py/vertebra/_redis.pyi"]
tests: ["src/rs/vertebra-resp/src/config.rs"]
estimated_loc: 155
plan_revision: 2
plan_commit: "c6dca30"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 60b9a1b1
sources:
  - id: redis-native
    resource: "repo:src/rs/vertebra-resp/src/config.rs::RedisBuildOptions"
    title: "Pass replica reads and redirect negotiation to RESP"
tags: [compatibility]
---
# Pass replica reads and redirect negotiation to RESP

## Objective & Scope Boundary

Pass replica reads and redirect negotiation to RESP.[^redis-native] Preserve unrelated driver defaults.

## Bounded Read Manifest

- `src/rs/vertebra-resp/src/config.rs::RedisBuildOptions`
- `src/rs/vertebra-redis/src/py_client.rs::build_engine_from_args`
- `src/py/vertebra/_redis.pyi:72-220`

## Contracts & Edge Cases

Add read_from_replicas and enable_capa_redirect booleans defaulting to false to RedisBuildOptions, both native Redis constructors as trailing keywords and their stubs. Replace hardcoded false fields in build_redis_with_options. Keep Valkey defaults and max_redirections independent. Preserve topology rules.

Update `AsyncRedisClient.__new__` (`_redis.pyi:194-218`) and `vertebra-resp/src/config.rs:1965-1977` exhaustive struct literal. Share `vertebra-resp` test harness between Redis and Valkey.

## Test Matrix

Assert all four flag combinations reach RespConfig independently. Verify omitted flags, sync and async signatures and Valkey defaults.

## Verification

```sh
cargo test -q --manifest-path src/rs/Cargo.toml -p vertebra-resp
gmake dev-ext EXT=redis && gmake redis-test valkey-test
uv run --no-sync ruff check src/py/vertebra/_redis.pyi
```

## Acceptance Criteria

- [ ] Assert all four flag combinations reach RespConfig independently.
- [ ] Run the listed checks and identify any skipped live cases.
