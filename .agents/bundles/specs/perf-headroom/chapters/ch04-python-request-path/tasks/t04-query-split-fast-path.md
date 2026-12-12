---
type: Task
id: "perf-headroom:ch04:t04"
chapter_id: ch04-python-request-path
title: Query strings without escapes skip parse_qsl
description: Parse query strings that contain neither percent nor plus by splitting on ampersands, with a seeded equivalence test against parse_qsl for both the single-value and multi-value parsers.
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on: ["perf-headroom:ch04:t01"]
read_set:
  - src/py/vertebra/framework/params/_request.py
  - src/py/tests/unit/framework/test_params.py
  - tools/benchmarks/micro.py
files:
  - src/py/vertebra/framework/params/_request.py
tests:
  - src/py/tests/unit/framework/test_params.py
estimated_loc: 140
plan_revision: 3
plan_commit: 4bec977f3
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: parse-dict
    resource: repo:src/py/vertebra/framework/params/_request.py::_parse_query_dict
    title: "Single-value query parser"
  - id: parse-multi
    resource: repo:src/py/vertebra/framework/params/_request.py::_parse_query_multi_dict
    title: "Multi-value query parser"
  - id: extract
    resource: repo:src/py/vertebra/framework/params/_request.py::RequestParams
    title: "Query extraction call sites"
  - id: headroom
    resource: repo:.agents/bundles/specs/perf-headroom/research/performance-headroom_20261211.md
    title: "Measured query parsing times"
tags: [query, params, performance]
---

# ch04:t04 — Query Strings Without Escapes Skip `parse_qsl`

## Objective & Scope Boundary

Every request with a plain query string parses it in about a fifth of today's time (R4.2) [^headroom].
Only `_parse_query_dict` [^parse-dict] and `_parse_query_multi_dict` [^parse-multi] change. Form-body parsing in `RequestParams._decode_body` keeps `parse_qsl`.

## Bounded Read Manifest

- `src/py/vertebra/framework/params/_request.py` — re-read both parsers and their callers in `RequestParams.extract_and_validate` and `RequestParams.compile_positional_extractor` [^extract].
- `src/py/tests/unit/framework/test_params.py` — `_make_request`, `test_sequence_query_mixed_with_scalar_query_extracts_last_scalar_value`, `test_sequence_query_parameter_extracts_repeated_values`.

## Contracts & Edge Cases

1. Annotation step, as the chapter spec defines it: drop `from __future__ import annotations` from `_request.py` and `test_params.py`, quote `TYPE_CHECKING`-only names, the enclosing class, and names defined later in the module. Run Mypy on both files, then `uv run --no-sync pytest src/py/tests/unit/server src/py/tests/unit/framework -q -x` once. `_request.py` has no function defined inside a per-request function, so the nested-annotation check does not apply.
2. Both parsers keep `if not raw_query`, `qs = raw_query.lstrip("?")`, and `if not qs`.
3. When `"%" not in qs and "+" not in qs`, iterate `qs.split("&")`, skip empty pieces, and take `name, _, value = piece.partition("=")`. The single-value parser assigns `out[name] = value`; the multi-value parser appends to `out.setdefault(name, [])`.
4. Otherwise call `parse_qsl(qs, keep_blank_values=True)` exactly as today.
5. Equality with today's parsers holds because, without `%` or `+`, `parse_qsl` splits only on `&`, drops empty pieces, splits once on `=`, keeps blank values, and returns names and values unchanged.

| Input | Single-value result |
| --- | --- |
| `""` and `"?"` | `{}` |
| `a` | `{"a": ""}` |
| `a=` | `{"a": ""}` |
| `=b` | `{"": "b"}` |
| `a=1&&b` | `{"a": "1", "b": ""}` |
| `a=1&a=2` | `{"a": "2"}`; multi-value `{"a": ["1", "2"]}` |
| `a=1;b=2` | `{"a": "1;b=2"}` |
| `a=b=c` | `{"a": "b=c"}` |
| `x=é&y=中` | Values unchanged |
| `a=1&` | `{"a": "1"}` |
| `a=%41`, `a+b=1` | Fallback path, same as today |

## Test Matrix

In `test_params.py`:

| Test | Assertion |
| --- | --- |
| `test_query_parsers_match_reference_on_edge_inputs` | Every row above, plus `None`, for both parsers, equals the reference parsers |
| `test_query_parsers_match_reference_on_generated_inputs` | `random.Random(20261211)` builds 20,000 strings of 0 to 12 tokens from `a`, `bc`, `=`, `&`, `;`, `?`, `é`, `中`, space, `#`, `\x00`, `\udcff`, `%`, `+`, `%41`, `%zz`; both parsers equal the reference parsers on every string; at least 1,000 strings take each path |
| `test_query_extraction_reads_plain_and_encoded_values` | `extract_and_validate` with `SkipValidation[FromQuery[str \| None]]` declarations reads `a=1&&b` and `a=%41+b` as today |

The reference parsers are module-level test helpers that copy today's function bodies exactly: `if not raw_query: return {}`, `qs = raw_query.lstrip("?")`, `if not qs: return {}`, then `dict(parse_qsl(qs, keep_blank_values=True))`, or the `setdefault(k, []).append(v)` fold for the multi-value parser. Comparing against bare `parse_qsl` would skip the `lstrip("?")` and empty-string steps the fast path must keep.
`\udcff` is a lone surrogate. The split path never encodes, so the test pins that its output matches `parse_qsl`'s for such strings.
No property-testing library is a dev dependency, so the generator is seeded `random` inside the module.

## Verification

```bash
source .tmp/bench-env.sh
uv run --no-sync ruff check src/py/vertebra/framework/params/_request.py src/py/tests/unit/framework/test_params.py
uv run --no-sync mypy src/py/vertebra/framework/params/_request.py src/py/tests/unit/framework/test_params.py
uv run --no-sync pytest src/py/tests/unit/framework/test_params.py -q --tb=short
```

Benchmark: cases `query_parse`, `query_parse_multi`, and `params_extract_invoke` with the chapter's measurement protocol. The keep rule applies to `query_parse` and `query_parse_multi`.
The pull request carries the `full-ci` label, so the equivalence tests run on Python 3.12, 3.13, 3.14, 3.14t, 3.15, and 3.15t.

## Acceptance Criteria

- `_request.py` and `test_params.py` no longer carry `from __future__ import annotations`.
- Every row passes on every supported Python.
- `query_parse` and `query_parse_multi` each improve by more than the spread, or the fast path is restored with the result recorded. The commit body records all three cases.

[^parse-dict]: repo:src/py/vertebra/framework/params/_request.py::_parse_query_dict
[^parse-multi]: repo:src/py/vertebra/framework/params/_request.py::_parse_query_multi_dict
[^extract]: repo:src/py/vertebra/framework/params/_request.py::RequestParams
[^headroom]: repo:.agents/bundles/specs/perf-headroom/research/performance-headroom_20261211.md
