---
type: Task
id: "ch03:t02"
chapter_id: ch03-external-submission-packages
title: "Create PR-ready The Benchmarker v2 package on port 3000"
description: "Author tools/benchmarks/external/the_benchmarker/python/vertebra/ with upstream Mustache-compatible config.yaml (specs: v2), pyproject.toml, port 3000 server.py passing all .spec/v2 Gherkin rules, and README.md."
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
worksheet_format: full
depends_on: []
read_set:
  - ".agents/bundles/specs/external-benchmarks-suite/research/techempower-benchmarks_20261213.md:151-167"
  - "tools/benchmarks/apps/data_native.py:1-99"
files:
  - tools/benchmarks/external/the_benchmarker/python/vertebra/README.md
  - tools/benchmarks/external/the_benchmarker/python/vertebra/config.yaml
  - tools/benchmarks/external/the_benchmarker/python/vertebra/pyproject.toml
  - tools/benchmarks/external/the_benchmarker/python/vertebra/server.py
tests: []
estimated_loc: 230
plan_revision: 4
plan_commit: 5a018240
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: ch03-spec
    resource: "repo:.agents/bundles/specs/external-benchmarks-suite/chapters/ch03-external-submission-packages/spec.md"
    title: "Chapter 03 concrete contracts"
  - id: research-tfb
    resource: "repo:.agents/bundles/specs/external-benchmarks-suite/research/techempower-benchmarks_20261213.md"
    title: "The Benchmarker v2 contract"
tags:
  - benchmarks
  - python
---

# `ch03:t02` — Create PR-ready The Benchmarker v2 package on port 3000

## Objective & Scope Boundary

Create the PR-ready package for `the-benchmarker/web-frameworks` under `tools/benchmarks/external/the_benchmarker/python/vertebra/` matching upstream's `python/Dockerfile` Mustache layout and `.spec/v2/*.feature` contracts in `ch03` spec[^ch03-spec] and the research audit[^research-tfb].

## Bounded Read Manifest

- `.agents/bundles/specs/external-benchmarks-suite/research/techempower-benchmarks_20261213.md` — Exact `.spec/v2/*.feature` 6-route validation rules on port `3000` and `config.yaml` schema.
- `tools/benchmarks/apps/data_native.py` — Native `Vertebra` + `Response` + `msgspec` patterns.

## Symbol & Signature Contracts

Reference `ch03-external-submission-packages/spec.md`[^ch03-spec]:

- `config.yaml`: declares `specs: v2`, `reviewers: [cofin]`, `framework: {website, github: cofin/vertebra, version, engines: [vertebra]}`, and `language.engines.vertebra.command` launching `VERTEBRA_ACCESS_LOG=0 vtb run server:app --host 0.0.0.0 --port 3000 --workers $(nproc) --no-banner` (matching upstream `python/Dockerfile` Mustache generation).
- `pyproject.toml`: PEP 621 manifest depending on `vertebra-core` so upstream `pip install .` builds cleanly.
- `server.py`: self-contained `Vertebra` app (zero `tools.*` imports) exporting `create_app() -> Vertebra` and `app`, implementing all 6 `.spec/v2` routes on port `3000`:
  1. `GET /` -> `200`, empty body `b""`.
  2. `GET /user/{id}` -> percent-decode `{id}`, require exact 8 ASCII digits (`len == 8 and val.isascii() and val.isdigit()`), return `200` `{"id": val}`; reject non-ASCII digits, newlines, or wrong lengths with `400`/`404`.
  3. `POST /user` -> `200`, empty body `b""`.
  4. `GET /serialization` -> inspect the raw query string before dict collapsing and reject empty or trailing `&` segments. Percent-decode keys via `parse_qsl` and require exact 1 param with decoded key `"seed"` and exact 8 lowercase ASCII letters (`len == 8 and v.isascii() and v.islower() and v.isalpha()`). Return `200` with 100 `{"seed": seed}` objects via `encode_json_bytes`, or `400` on invalid inputs.
  5. `POST /deserialization` -> check `Content-Type` before reading or parsing (`application/json`, `*/*+json`, `text/x-json`, `application/jsonrequest`, case-insensitive without `; params`; return `415` otherwise). Reject any query string with `400`. Decode a JSON object with `items` of exact length `100` where each item is a `dict` with `"id"` as `int` (not `bool`) or finite integral `float` in `[0, 1_000_000]`, returning `200` `{"count": 100, "checksum": sum_ids}`.
  6. `POST /upload` -> check `Content-Type` before parsing: require `multipart/form-data` (else `415`) with a valid non-empty `boundary` (else `400`) and allow 256 KiB+ bodies. Require exact 1 uploaded file part named `"file"` with non-empty `filename`, ignoring unselected `filename=""` parts, extra fields, and query `?file=`, and rejecting text-field or duplicate `"file"` parts with `400`. Return `200` `{"first_byte": None, "last_byte": None, "checksum": sha256(b"").hexdigest()}` for 0-byte files or `{"first_byte": data[0], "last_byte": data[-1], "checksum": sha256(data).hexdigest()}` otherwise.
- `README.md`: documents upstream `bundle exec rake config` and `make -f python/vertebra/.Makefile test` commands plus local source verification.

## Edge Cases & Error Semantics

- `POST /deserialization` and `POST /upload` return `415` for wrong/missing `Content-Type` even when the body is empty or malformed, and even when `Accept: application/json` is sent.
- `GET /serialization?seed=abcdefgh&%73eed=abcdefgh` returns `400` (percent-encoded duplicate key caught before dict collapsing).
- `POST /deserialization` accepts `{"id": 2.0}` and `{"id": 2e0}` as integer `2`, while rejecting `{"id": true}`, `{"id": 2.5}`, `{"id": "2"}`, and `{"id": -1}` with `400`.

## Public-Seam Test Blueprint

Covered in `ch03:t04` (`test_external_benchmark_submissions.py`).

## Verification

```bash
uv run --no-sync ruff check tools/benchmarks/external/the_benchmarker && uv run --no-sync mypy tools/benchmarks/external/the_benchmarker/python/vertebra/server.py
```

## Acceptance Criteria

- `config.yaml` specifies `specs: v2` and configures `server:app` on port `3000` with `VERTEBRA_ACCESS_LOG=0`.
- All 6 v2 routes and negative `.spec/v2` edge cases pass in-process via `SyncTestClient`.

## Notes & Discoveries

Upstream `the-benchmarker/web-frameworks` generates the container `Dockerfile` from `python/Dockerfile` (`pip install .`), so `pyproject.toml` replaces a standalone custom Dockerfile inside `python/vertebra/`.
