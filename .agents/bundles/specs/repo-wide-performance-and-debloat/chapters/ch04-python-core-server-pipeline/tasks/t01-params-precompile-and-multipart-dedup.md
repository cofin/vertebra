---
type: Task
id: "ch04:t01"
chapter_id: ch04-python-core-server-pipeline
title: "Precompile RequestParams Body Plans and Deduplicate Multipart Helpers"
description: "Precompute multipart and nullability flags plus a direct body decoder in RequestParams.__init__, specialize scalar FromPath/FromQuery/FromHeader extraction using headers.get_last() with get_all()[-1] fallback, and deduplicate _multipart.py helpers."
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on:
  - "ch02:t07"
read_set:
  - src/py/vertebra/framework/params/request.py
  - src/py/vertebra/framework/params/_multipart.py
  - src/py/vertebra/framework/params/declaration.py
  - src/py/vertebra/framework/params/markers.py
  - src/py/tests/unit/framework/test_params.py
files:
  - src/py/vertebra/framework/params/request.py
  - src/py/vertebra/framework/params/_multipart.py
  - src/py/vertebra/framework/params/declaration.py
  - src/py/vertebra/framework/params/markers.py
tests:
  - src/py/tests/unit/framework/test_params.py
estimated_loc: 380
plan_revision: 3
plan_commit: f9db7db3
commit: null
generated:
  by: flow/0.30.1
  at: "2026-12-19T20:56:00Z"
verified:
  - by: agent:spec-reviewer
    at: "2026-12-19T21:55:00Z"
    commit: f9db7db3
sources:
  - id: ch-spec
    resource: ../spec.md
    title: "Chapter 04 specification"
  - id: py-params-req
    resource: repo:src/py/vertebra/framework/params/request.py::RequestParams
    title: "RequestParams extraction and body decoding"
  - id: py-multipart
    resource: repo:src/py/vertebra/framework/params/_multipart.py::decode_multipart_body
    title: "Multipart annotation inspection and decoding"
  - id: py-decl
    resource: repo:src/py/vertebra/framework/params/declaration.py::ParamDeclaration
    title: "ParamDeclaration annotation unwrapping helpers"
  - id: py-markers
    resource: repo:src/py/vertebra/framework/params/markers.py::ParamValidationError
    title: "Validation error formatting helpers"
tags:
  - params
  - multipart
  - performance
  - debloat
  - python
---

# Precompile RequestParams Body Plans and Deduplicate Multipart Helpers

## Objective & Scope Boundary

Eliminate per-request `typing.get_type_hints()` calls and duplicate `Content-Type` header lookups during JSON and form body decoding in `RequestParams`[^ch-spec][^py-params-req]. Specialize scalar `FromPath`, `FromQuery`, and `FromHeader` extraction to avoid list allocations from `headers.get_all()` and unnecessary `msgspec.convert` overhead, and deduplicate `_multipart.py` helpers against `declaration.py` and `markers.py` (`~220–300` LOC saved)[^py-multipart][^py-decl][^py-markers].

Scope is strictly limited to `src/py/vertebra/framework/params/{request,_multipart,declaration,markers}.py` and `src/py/tests/unit/framework/test_params.py`. Do not alter public parameter markers or `ParamValidationError` error payload schemas.

## Bounded Read Manifest

- `src/py/vertebra/framework/params/request.py` — `RequestParams.__init__`, `extract_and_validate`, `compile_positional_extractor`, `_decode_body`, and `_lookup_request_content_type`.
- `src/py/vertebra/framework/params/_multipart.py` — `is_multipart_upload_annotation`, `decode_multipart_body`, wrapper/union/sequence helpers, and payload builders.
- `src/py/vertebra/framework/params/declaration.py` — `_allows_none`, `_is_sequence_type`, and annotation unwrapping helpers.
- `src/py/vertebra/framework/params/markers.py` — `_extract_pydantic_validation_entries` and `_parse_msgspec_error`.
- `src/py/tests/unit/framework/test_params.py` — Existing unit test suite for parameter extraction, validation, and multipart uploads.

## Contracts & Edge Cases

- **Startup precomputation in `RequestParams.__init__`**:
  - Precompute `_is_multipart_target = is_multipart_upload_annotation(target_type)`, `_is_static_multipart_media = bool(decl.media_type and "multipart/form-data" in decl.media_type.lower())`, `_allows_none_body = _allows_none(target_type)`, and a direct `_body_decoder: Callable[[Request], Any] | None` callable once when `body_declaration is not None`[^py-params-req].
  - Look up `request.headers.get("content-type")` at most once per request inside `_decode_body`, and skip it entirely for `RawBody`, `bytes`, `bytearray`, `memoryview`, or when `decl.media_type` is static JSON/MsgPack without `multipart_form_part_limit`[^py-params-req].
  - Preserve exact empty-body handling: missing-boundary `multipart/form-data` headers still fail validation even when `len(request.body_view) == 0`; otherwise `decl.default` / `decl.default_factory()` and `_allows_none_body` resolve cleanly.
- **Scalar parameter specialization**:
  - Replace `headers.get_all(wire_name)[-1]` with `headers.get_last(wire_name)` (added on `vertebra._vertebra.Headers` in `ch02:t07`, falling back to `headers.get_all(wire_name)[-1]` when `get_last` is absent on non-native mappings) when extracting scalar `FromHeader` parameters in both `extract_and_validate` and `compile_positional_extractor`, preserving last-wins repeated-header semantics (`test_repeated_headers_use_last_wins_consistently_across_thresholds`) without allocating intermediate Python lists (retain `get_all()` only when a sequence annotation explicitly expects multiple header values; never use `headers.get()`, which returns first-match)[^py-params-req].
  - Specialize `compile_positional_extractor` for unconstrained scalar `str`/`int`/`float`/`bool` `FromPath`, `FromQuery`, and `FromHeader` declarations when `dec_hook is None`, raising identical `ParamValidationError` entries on invalid input or missing required fields.
  - Keep `msgspec.convert` for constrained (`msgspec.Meta`), union, custom-decoder, and structured parameter types.
- **Multipart helper deduplication**:
  - Reuse shared wrapper-unwrapping, nullability (`_allows_none`), sequence classification (`_is_sequence_type`), and validation-error conversion helpers from `declaration.py` and `markers.py` instead of duplicating them in `_multipart.py`[^py-multipart][^py-decl][^py-markers].
  - Consolidate repeated multi-value field insertion shared by `_build_mapping_payload` and `_build_model_payload` into one helper.
  - Cache `_resolve_model_field_hints` on multipart model plans or inside `RequestParams.__init__` so repeated multipart model requests avoid re-running `get_type_hints()`.

## Test Matrix

- **No per-request `get_type_hints`**: Spy/monkeypatch `typing.get_type_hints` after `compile_request_params` and assert zero calls during 100 JSON `msgspec.Struct` body decodes and multipart model decodes.
- **Single `Content-Type` lookup**: Verify `_decode_body` calls `headers.get("content-type")` at most once on dynamic media types and zero times on `RawBody`/`bytes`.
- **Scalar path/query/header specialization**: Test valid, missing-required, defaulted, and malformed `str`/`int`/`float`/`bool` path, query, and header inputs via both `extract_and_validate` and `compile_positional_extractor`, verifying identical `ParamValidationError.errors` payloads.
- **Header `get_last()` vs `get_all()` & last-wins parity**: Verify scalar `FromHeader` uses `headers.get_last()` on native `Headers` without invoking `get_all()`, falls back to `headers.get_all(wire_name)[-1]` for non-native mappings lacking `get_last`, preserves last-wins semantics in `test_repeated_headers_use_last_wins_consistently_across_thresholds`, and keeps `get_all()` for `list[str]` / sequence header parameters.
- **Empty body & multipart edge cases**: Empty body with `T | None`, `default_factory`, and `multipart/form-data` missing `boundary=` all retain exact status codes (`400` / `413`).

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/framework/params src/py/tests/unit/framework/test_params.py
uv run --no-sync mypy src/py/vertebra/framework/params
uv run --no-sync pytest src/py/tests/unit/framework/test_params.py -q --tb=short
```

## Acceptance Criteria

- [ ] `RequestParams.__init__` precomputes `_is_multipart_target`, `_is_static_multipart_media`, `_allows_none_body`, and `_body_decoder`, with zero `typing.get_type_hints()` calls per JSON request.
- [ ] Scalar `FromHeader` extraction uses `headers.get_last(wire_name)` (with `get_all(wire_name)[-1]` fallback for non-native mappings) preserving last-wins repeated-header semantics without list allocations, and unconstrained scalar `FromPath`/`FromQuery`/`FromHeader` positional extractors run specialized coercion.
- [ ] Duplicated unwrapping, nullability, sequence, payload-insertion, and error-formatting helpers in `_multipart.py` are consolidated with `declaration.py` and `markers.py`.
- [ ] All targeted `ruff`, `mypy`, and `pytest` checks pass with zero regressions.

[^ch-spec]: `../spec.md`
[^py-params-req]: `src/py/vertebra/framework/params/request.py::RequestParams`
[^py-multipart]: `src/py/vertebra/framework/params/_multipart.py::decode_multipart_body`
[^py-decl]: `src/py/vertebra/framework/params/declaration.py::ParamDeclaration`
[^py-markers]: `src/py/vertebra/framework/params/markers.py::ParamValidationError`
