---
type: Task
id: "perf-headroom:ch07:t03"
chapter_id: ch07-bridge-submit-path
title: Python 3.12 type probes miss without an exception
description: A private type_has_attr answers to_fastpath_tuple and iter_tasks probes on 3.12 through CPython's _PyObject_LookupAttr, or through _PyType_Lookup with a metatype guard when the header check fails, and calls hasattr everywhere else.
status: stable
state: pending
priority: P2
verification_strategy: behavior_tdd
worksheet_format: full
depends_on: ["perf-headroom:ch07:t01"]
read_set:
  - src/rs/vertebra-py/src/asgi/finalize.rs
  - src/rs/vertebra-py/build.rs
  - src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py
files:
  - src/rs/vertebra-py/src/asgi/finalize.rs
tests:
  - src/rs/vertebra-py/src/asgi/finalize.rs
  - src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py
estimated_loc: 160
plan_revision: 3
plan_commit: 4bec977f3
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: special
    resource: repo:src/rs/vertebra-py/src/asgi/finalize.rs::try_submit_native_special_checked
    title: "Type-level and instance-level special-return probes"
  - id: finalize-test
    resource: repo:src/rs/vertebra-py/src/asgi/finalize.rs::plain_struct_and_enc_hook_serialization_fastpath
    title: "Existing struct finalization test"
  - id: py-tests
    resource: repo:src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py::test_drive_native_batch_struct_fastpath_and_direct_encoder
    title: "Python native struct return tests"
  - id: pyo3-compat
    resource: https://github.com/PyO3/pyo3/blob/v0.30.1/pyo3-ffi/src/compat/py_3_13.rs
    title: "PyObject_HasAttrWithError emulation before 3.13"
  - id: cpython-object
    resource: https://github.com/python/cpython/blob/3.12/Include/cpython/object.h
    title: "CPython 3.12 _PyObject_LookupAttr and _PyType_Lookup declarations"
  - id: build-rs
    resource: repo:src/rs/vertebra-py/build.rs
    title: "pyo3 version cfgs"
tags: [pyo3, python-312, worker-bridge]
---

# ch07:t03 — Python 3.12 Type Probes Miss Without an Exception

## Objective & Scope Boundary

`try_submit_native_special_checked` probes the return value's type for `to_fastpath_tuple` and `iter_tasks` at three call sites.[^special] On Python 3.12, pyo3-ffi 0.30.1 emulates `PyObject_HasAttrWithError` with `PyObject_GetAttr`, `PyErr_ExceptionMatches`, and `PyErr_Clear`, so each miss builds and frees an `AttributeError`.[^pyo3-compat] A plain `msgspec.Struct` return misses twice per response. Requirement R7.2.

After this task a miss on 3.12 builds no exception. Python 3.13 and later call `hasattr` as today.

In scope: the three type-level call sites. Out of scope: the instance-level probes for `__aiter__`, `buffer_view`, `status_code`, and `status`, and the `is_direct_async_stream` probes.

## Bounded Read Manifest

- `src/rs/vertebra-py/src/asgi/finalize.rs`: `try_submit_native_special_checked`, the `tests` module, `plain_struct_and_enc_hook_serialization_fastpath`.[^finalize-test]
- `src/rs/vertebra-py/build.rs`: `pyo3_build_config::use_pyo3_cfgs()` supplies `Py_3_13`, `Py_LIMITED_API`, `PyPy`, and `GraalPy`.[^build-rs]
- The 3.12 headers of `$PYO3_PYTHON`: `cpython/object.h` and `internal/pycore_typeobject.h`.[^cpython-object]

## Step 1: Confirm the 3.12 Lookup and Select the Design

Run before writing code, and paste the output into the commit body.

```bash
source .tmp/bench-env.sh
INC="$("$PYO3_PYTHON" -c 'import sysconfig; print(sysconfig.get_paths()["include"])')"
LIBDIR="$("$PYO3_PYTHON" -c 'import sysconfig; print(sysconfig.get_config_var("LIBDIR"))')"
grep -n "_PyObject_LookupAttr\b\|_PyType_Lookup\b" "$INC/cpython/object.h"
grep -n "suppress_missing_attribute" "$INC/internal/pycore_typeobject.h"
nm -D "$LIBDIR"/libpython3.12.so* | grep -wE "_PyObject_LookupAttr|_PyType_Lookup"
grep -rn "_PyObject_LookupAttr\|_PyType_Lookup" ~/.cargo/registry/src/*/pyo3-ffi-0.30.1/src
"$PYO3_PYTHON" -c '
import timeit
class C: pass
def caught():
    try:
        C.nope
    except AttributeError:
        pass
print("hasattr", timeit.timeit("hasattr(C, \"nope\")", globals=globals(), number=1000000))
print("except", timeit.timeit(caught, number=1000000))
'
```

| Check | Passes when |
| --- | --- |
| A. Declaration | `cpython/object.h` shows `PyAPI_FUNC(int) _PyObject_LookupAttr(PyObject *, PyObject *, PyObject **);` |
| B. Suppress path | `pycore_typeobject.h` shows `_Py_type_getattro_impl(PyTypeObject *type, PyObject *name, int *suppress_missing_attribute)` |
| C. Export | `nm -D` lists `_PyObject_LookupAttr` with type `T` |
| D. Behaviour | The `hasattr` time is at most one third of the `except` time |

Selection rule: if A, B, C, and D all pass, implement design A. If any fails, implement design B. The pyo3-ffi search shows only the `skipped private _PyType_Lookup` comments, so either design declares its CPython function in a local `extern "C"` block.

On the planning host (CPython 3.12.16 from `uv python find 3.12`), all four pass: `object.h` declares `_PyObject_LookupAttr` at line 305 and `_PyType_Lookup` at line 274, `libpython3.12.so` exports both, and a class miss took 57 ns through `hasattr` against 490 ns through `try`/`except`.

## Symbol & Signature Contracts

```rust
/// Report whether `ty` has attribute `name`, with the same result and error as `hasattr(ty, name)`.
fn type_has_attr(ty: &Bound<'_, PyType>, name: &Bound<'_, PyString>) -> PyResult<bool>;
```

- On any build except `cfg(all(not(Py_3_13), not(Py_LIMITED_API), not(PyPy), not(GraalPy)))`, `type_has_attr` is `ty.hasattr(name)` and nothing else.
- The three call sites become `type_has_attr(&raw_type, pyo3::intern!(py, "to_fastpath_tuple"))` and the same for `iter_tasks`. They keep their order, short-circuiting, and error mapping to `SpecialSubmitError::BeforeSubmit`.
- The 3.12 cfg is the 3.12 CPython build: both `extern` blocks and the 3.12 branch of `type_has_attr` carry the same `#[cfg(...)]`, and the other branch carries its `not(...)`. PyO3 emits `GraalPy` as well as `PyPy`; neither exports CPython's private lookups.
- Items under the 3.12 cfg name FFI items by full path (`pyo3::ffi::PyObject`, `pyo3::ffi::PyTypeObject`, `pyo3::ffi::Py_TYPE`, `pyo3::ffi::PyType_Type`) and add no `use` line, so a 3.13 or later build has no unused import. Any helper used only on 3.12 carries the same cfg.
- Every `unsafe` block carries a `// SAFETY:` comment, as `headers.rs::wire_str` does.

### Design A: `_PyObject_LookupAttr`

```rust
#[cfg(all(not(Py_3_13), not(Py_LIMITED_API), not(PyPy), not(GraalPy)))]
unsafe extern "C" {
    #[link_name = "_PyObject_LookupAttr"]
    fn py_object_lookup_attr(
        obj: *mut pyo3::ffi::PyObject,
        name: *mut pyo3::ffi::PyObject,
        result: *mut *mut pyo3::ffi::PyObject,
    ) -> std::ffi::c_int;
}
```

- On the 3.12 cfg, call `py_object_lookup_attr(ty.as_ptr(), name.as_ptr(), &mut result)`.
- `1`: take ownership of `result` with `Bound::from_owned_ptr` and drop it; return `Ok(true)`.
- `0`: return `Ok(false)`. CPython leaves no exception set.
- `-1`: return `Err(PyErr::fetch(py))`.
- This is the call CPython 3.12's builtin `hasattr` makes, so results and errors equal `hasattr` for every class shape, with no metatype guard. For a type whose metatype keeps `type.__getattribute__`, CPython takes `_Py_type_getattro_impl` with `suppress_missing_attribute` and never builds the `AttributeError`.

### Design B: `_PyType_Lookup` with a metatype guard

```rust
#[cfg(all(not(Py_3_13), not(Py_LIMITED_API), not(PyPy), not(GraalPy)))]
unsafe extern "C" {
    #[link_name = "_PyType_Lookup"]
    fn py_type_lookup(
        ty: *mut pyo3::ffi::PyTypeObject,
        name: *mut pyo3::ffi::PyObject,
    ) -> *mut pyo3::ffi::PyObject;
}
```

- On the 3.12 cfg, return `Ok(false)` without calling `hasattr` when all three hold:
  1. The metatype's `tp_getattro` equals `PyType_Type.tp_getattro`, read through `&raw const pyo3::ffi::PyType_Type`. A metaclass that defines `__getattribute__` or `__getattr__` fails this test.
  2. `py_type_lookup(ty.as_type_ptr(), name.as_ptr())` returns null.
  3. `py_type_lookup(pyo3::ffi::Py_TYPE(ty.as_ptr()), name.as_ptr())` returns null.
- In every other case return `ty.hasattr(name)`. A hit always goes through `hasattr`, because a descriptor's `__get__` may raise.
- `_PyType_Lookup` returns a borrowed reference; only its null test is used. It reads the type method cache, which CPython invalidates on class mutation, and runs with the GIL held.
- Equivalence argument for a miss: `type.__getattribute__` looks up `name` on the metatype's MRO, then the type's MRO, then raises `AttributeError`. When both lookups miss and the metatype keeps that default, `hasattr` returns `False`. `msgspec.StructMeta` keeps the default.

## Edge Cases & Error Semantics

| Case | `type_has_attr` on 3.12 (either design) |
| --- | --- |
| Plain `msgspec.Struct` subclass | `False`; no exception built |
| Method defined on the class or a base | `True` |
| Attribute only on a metaclass | `True` |
| Metaclass with `__getattr__` returning a value | Same as `hasattr` |
| Metaclass with `__getattr__` raising `ValueError` | `Err(ValueError)`, as `hasattr` |
| Attribute set on the class after an earlier miss | Next call returns `True` |
| Attribute deleted after an earlier hit | Next call returns `False` |

## Public-Seam Test Blueprint

Rust tests in the `tests` module of `finalize.rs`, identical for both designs:

| Test | Assertion |
| --- | --- |
| New `type_has_attr_matches_hasattr_on_every_class_shape` | For classes compiled with `PyModule::from_code` (plain class, `msgspec.Struct`, `Struct` with `iter_tasks`, subclass inheriting `to_fastpath_tuple`, class whose metaclass defines `iter_tasks`, class whose metaclass defines `__getattr__` returning a value, class whose metaclass has a property raising `AttributeError`), `type_has_attr(ty, name)` equals `ty.hasattr(name)` for both names |
| Same test, raising metaclass | For a class whose metaclass `__getattr__` raises `ValueError`, both calls return `Err` and both errors are `ValueError` |
| Same test, mutation | `setattr(cls, "iter_tasks", ...)` after a miss gives `True`; `delattr` then gives `False`; each equals `hasattr` |
| Same test, no exception left | `PyErr::take(py).is_none()` after every miss |
| `plain_struct_and_enc_hook_serialization_fastpath` | Passes unchanged |

Python regression pins, unchanged:[^py-tests] `test_drive_native_batch_struct_fastpath_and_direct_encoder`, `test_drive_native_batch_routes_inertia_struct_special_return`, `test_drive_native_batch_routes_background_response_and_subclass`, and `test_native_batch_leaves_plain_struct_for_json_encoding`. This task does not edit that file, so its `from __future__ import annotations` stays.

## Verification

```bash
source .tmp/bench-env.sh
export PYTHONHOME="$("$PYO3_PYTHON" -c 'import sys; print(sys.base_prefix)')"
export PYTHONPATH="$PWD/src/py:$("$PYO3_PYTHON" -c 'import os, site; print(os.pathsep.join(site.getsitepackages()))')"
export LD_LIBRARY_PATH="$("$PYO3_PYTHON" -c 'import sysconfig; print(sysconfig.get_config_var("LIBDIR"))')${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
rm -rf /dev/shm/test-* 2>/dev/null || true
(cd src/rs && cargo fmt --all -- --check && cargo clippy -p vertebra-py --all-targets -- -D warnings)
(cd src/rs && cargo test -p vertebra-py --lib -q -- asgi::finalize::)
uv run --no-sync maturin develop --uv -r
sha256sum -c .tmp/bench/shared-venv-pth.sha256
uv run --no-sync pytest src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py -q --tb=short -k "drive_native_batch or plain_struct"
```

Clippy above runs against 3.12 only. One check against a 3.14 interpreter proves the 3.13-and-later branch compiles without warnings. It runs in a subshell with its own target directory, so the main target directory and the 3.12 `PYO3_PYTHON` fingerprint are untouched, and it links nothing, so it needs no embedded-interpreter variables:

```bash
(
  PY314="$(uv python find 3.14)" || exit 1
  TARGET="$PWD/.tmp/target-ch07-py314"
  cd src/rs && PYO3_PYTHON="$PY314" CARGO_TARGET_DIR="$TARGET" RUSTFLAGS="-D warnings" \
    cargo check -p vertebra-py --all-targets
)
```

Benchmark on Python 3.12 with the chapter's Measurement Procedure, five interleaved rounds per side:

```bash
"$PYO3_PYTHON" -c "from tools.benchmarks.micro import benchmark_drive_native_struct_return as b; print(b(iterations=20000))"
```

Record `median_ns` and `p99_ns` per side, the Python version, and the selected design. Keep rule: the change stays only if the median improves by more than the spread, where spread is the larger of the two sides' maximum minus minimum. Otherwise restore `finalize.rs` from the parent commit; the equivalence test calls `type_has_attr` and leaves with it, and the benchmark from t01 stays. The numbers then go in the body of an empty commit (`git commit --allow-empty`). Python 3.13 and later compile the same `hasattr` call as today and need no measurement.

## Acceptance Criteria

- The step 1 output and the selected design are in the commit body.
- Before the keep decision, the equivalence test passes in the bench environment's 3.12 interpreter.
- `cargo clippy -p vertebra-py` is clean against 3.12, and `cargo check -p vertebra-py --all-targets` with `-D warnings` is clean against 3.14; the `extern` block compiles only under the 3.12 cfg.
- The commit body holds the micro table and whether the change was kept.

## Notes & Discoveries

- A per-type result cache is rejected; see the chapter spec's R7.2 contract.

[^special]: repo:src/rs/vertebra-py/src/asgi/finalize.rs::try_submit_native_special_checked
[^finalize-test]: repo:src/rs/vertebra-py/src/asgi/finalize.rs::plain_struct_and_enc_hook_serialization_fastpath
[^py-tests]: repo:src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py::test_drive_native_batch_struct_fastpath_and_direct_encoder
[^pyo3-compat]: https://github.com/PyO3/pyo3/blob/v0.30.1/pyo3-ffi/src/compat/py_3_13.rs
[^cpython-object]: https://github.com/python/cpython/blob/3.12/Include/cpython/object.h — `_PyObject_LookupAttr`, `_PyType_Lookup`
[^build-rs]: repo:src/rs/vertebra-py/build.rs
