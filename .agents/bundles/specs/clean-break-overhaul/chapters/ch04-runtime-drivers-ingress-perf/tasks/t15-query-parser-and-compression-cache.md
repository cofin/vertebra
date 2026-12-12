---
type: Task
id: "ch04:t15"
chapter_id: ch04-runtime-drivers-ingress-perf
title: "Split query parser fast path and cached CompressionMiddleware backend"
description: "Add a split-based fast path for unencoded query strings in params/_request.py and resolve CompressionMiddleware compression backends once at initialization."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/py/vertebra/framework/params/_request.py:615-651"
  - "src/py/vertebra/framework/middleware/_builtin.py:240-320"
  - "src/py/vertebra/framework/middleware/_builtin.py:1025-1065"
  - "src/py/tests/unit/framework/test_params.py:1-120"
files:
  - src/py/vertebra/framework/params/_request.py
  - src/py/vertebra/framework/middleware/_builtin.py
tests:
  - src/py/tests/unit/framework/test_params.py
  - src/py/tests/unit/framework/test_compression_middleware_cache.py
estimated_loc: 150
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: params-request
    resource: "repo:src/py/vertebra/framework/params/_request.py::_parse_query_dict"
    title: "Query string parsing helpers"
  - id: mw-builtin
    resource: "repo:src/py/vertebra/framework/middleware/_builtin.py::CompressionMiddleware"
    title: "Python compression middleware and backend resolution"
tags:
  - python-framework
  - middleware
  - performance
---

# ch04:t15 — Split Query Parser Fast Path and Cached `CompressionMiddleware` Backend

## Objective & Scope Boundary

Land two measured Python framework hot-path speedups: a split-based unencoded query string fast path in `params/_request.py` (44% measured latency drop) and once-per-middleware compression backend caching in `middleware/_builtin.py` (58% measured latency drop)[^params-request][^mw-builtin].

## Bounded Read Manifest

- `src/py/vertebra/framework/params/_request.py:615-651` — `_parse_query_dict` and `_parse_query_multi_dict`.
- `src/py/vertebra/framework/middleware/_builtin.py:240-320` — `_compress_body` and codec availability probes.
- `src/py/vertebra/framework/middleware/_builtin.py:1025-1065` — `CompressionMiddleware.__init__` and response compression path.
- `src/py/tests/unit/framework/test_params.py:1-120` — query parameter extraction tests.

## Contracts & Edge Cases

- **Split query parser (`params/_request.py`)**:
  - In `_parse_query_dict(qs: str) -> dict[str, str]` and `_parse_query_multi_dict(qs: str) -> dict[str, list[str]]`:
    - Return `{}` immediately when `not qs`.
    - When `"%" not in qs and "+" not in qs`, split directly on `"&"` (`for part in qs.split("&"):`), skip empty parts (`if not part: continue`), split each part with `k, sep, v = part.partition("=")` (so bare flags like `?debug` yield `("debug", "")` and `a=b=c` yields `("a", "b=c")`, matching `urllib.parse.parse_qsl(..., keep_blank_values=True)`).
    - Keep `urllib.parse.parse_qsl` fallback whenever `"%" in qs or "+" in qs`.
  - Match exact last-value-wins semantics in `_parse_query_dict` and order-preserving list accumulation in `_parse_query_multi_dict`.
- **Cached compression backend (`middleware/_builtin.py`)**:
  - Add a module-level cached backend resolver (`_resolve_compression_backend(encoding: str, level: int) -> Callable[[bytes], bytes] | None`) that probes optional codecs (`zstd`/`compression.zstd`/`zstandard`, `brotli`, stdlib `gzip`) once and binds a direct callable (`functools.partial` or small closure taking `bytes -> bytes`).
  - In `CompressionMiddleware.__init__`, pre-compute `self._backends: dict[str, Callable[[bytes], bytes]]` for all enabled encodings once so per-response compression performs a single dict lookup and direct call with zero `importlib`/attribute probing per request.
- **Code style**: PEP 585/604 types, Google docstrings, zero inline `#` comments.

## Test Matrix

| Case | File | Assertion |
| --- | --- | --- |
| Unencoded, encoded (`%20`, `+`), blank values, bare flags, repeated `=` | `test_params.py` | Fast path and `parse_qsl` fallback return identical dicts/multi-dicts across all edge cases. |
| Single backend resolution and encoding parity | `test_compression_middleware_cache.py` | `CompressionMiddleware` resolves backend callables once at `__init__`, compresses gzip/zstd/brotli responses cleanly, and skips compression below `minimum_size` or when unsupported. |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/framework/test_params.py src/py/tests/unit/framework/test_compression_middleware_cache.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/framework/params/_request.py src/py/vertebra/framework/middleware/_builtin.py src/py/tests/unit/framework/test_params.py src/py/tests/unit/framework/test_compression_middleware_cache.py
uv run --no-sync mypy src/py/vertebra/framework/params/_request.py src/py/vertebra/framework/middleware/_builtin.py
```

## Acceptance Criteria

- [ ] `_parse_query_dict` and `_parse_query_multi_dict` take the split fast path when `"%"` and `"+"` are absent and match `parse_qsl` on every edge case.
- [ ] `CompressionMiddleware` caches resolved compression backend callables once in `__init__`.
- [ ] Pytest, Ruff, and Mypy checks pass with zero errors.
