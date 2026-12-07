---
okf_version: "0.2"
kind: task
flow_id: security-platform
task_id: t01
title: PyO3 Response.set_header In-Place Header Replacement
state: completed
commit: 98e94ab9
sources:
  - id: py_response
    path: ../../../../../src/rs/vertebra-py/src/response.rs
  - id: stub
    path: ../../../../../src/py/vertebra/_vertebra.pyi
---

# t01: PyO3 Response.set_header In-Place Header Replacement

## Scope

Add zero-copy in-place header replacement on PyO3 `Response` for `#267` nonce-bearing CSP replacement[^py_response][^stub]:
- Add `Response.set_header(name: str, value: str) -> None` in `src/rs/vertebra-py/src/response.rs`, removing any existing case-insensitive occurrences of `name` and inserting `(name, value)` with strict RFC 9110 name and CRLF/NUL value validation (matching `append_header`).
- Update `src/py/vertebra/_vertebra.pyi` byte-for-byte and add Rust + Python FFI unit tests in `src/py/tests/unit/ffi/test_request_response_extensions.py`.

## Verification

- `cargo test --manifest-path src/rs/Cargo.toml -p vertebra-py`
- `uv run --no-sync maturin develop --uv` + `gmake stubtest`
- `uv run --no-sync pytest src/py/tests/unit/ffi/test_request_response_extensions.py -v`

[^py_response]: `src/rs/vertebra-py/src/response.rs`
[^stub]: `src/py/vertebra/_vertebra.pyi`
