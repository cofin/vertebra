---
type: Pattern
title: "Python Module Structure, Class Layout & PEP 695 Typing"
description: "Python 3.12+ module layout, PEP 810/562 lazy root exports, msgspec.Struct value objects, class member ordering, zero inline comments, and PEP 695/604/585 typing."
status: stable
tags:
  - patterns
  - python
  - code-style
  - typing
  - conventions
generated:
  by: flow/0.26.0
  at: "2026-12-12T01:56:52Z"
verified:
  - by: agent:flow-learn
    at: "2026-12-19T17:35:00Z"
    commit: "309c17a5"
  - by: agent:flow-docs
    at: '2026-12-13T15:48:03Z'
    commit: 30416beb
  - by: agent:flow-learn
    at: "2026-12-12T01:56:52Z"
    commit: 565e5a797
  - by: agent:flow-executor
    at: "2026-12-06T06:15:00Z"
    commit: c111e2ea
  - by: agent:flow-setup
    at: "2026-11-27T22:10:00Z"
    commit: f3b624a2
  - by: agent:flow-completion
    at: "2026-11-14T21:38:00Z"
    commit: c526639f
  - by: agent:flow-setup
    at: "2026-11-07T03:55:00Z"
    commit: 067fa901
  - by: agent:flow-setup
    at: "2026-11-04T04:33:00Z"
    commit: f741701
sources:
  - id: gc-bases
    resource: repo:src/py/vertebra/_typing.py::BaseStruct
    title: Struct bases and garbage collection
  - id: json-codec
    resource: repo:src/py/vertebra/utils/serializers/_json.py
    title: JSON encoding and typed decoding
  - id: src-init-py
    resource: repo:src/py/vertebra/__init__.py
    title: "Python implementation module (src/py/vertebra/__init__.py)"
  - id: src-framework-init-py
    resource: repo:src/py/vertebra/framework/__init__.py
    title: "Python implementation module (src/py/vertebra/framework/__init__.py)"
  - id: src-framework-app-py
    resource: repo:src/py/vertebra/framework/app/core.py
    title: "Python implementation module (src/py/vertebra/framework/app/core.py)"
  - id: src-framework-router-py
    resource: repo:src/py/vertebra/framework/routing/router.py
    title: "Python implementation module (src/py/vertebra/framework/routing/router.py)"
  - id: src-utils-module-loader-py
    resource: repo:src/py/vertebra/utils/module_loader.py
    title: "Python implementation module (src/py/vertebra/utils/module_loader.py)"
  - id: src-typing-py
    resource: repo:src/py/vertebra/typing.py
    title: "Python implementation module (src/py/vertebra/typing.py)"
  - id: src-typing-py-2
    resource: repo:src/py/vertebra/_typing.py
    title: "Python implementation module (src/py/vertebra/_typing.py)"
  - id: src-wheel-verify-py
    resource: repo:tools/scripts/_wheel_verify.py
    title: "Core and server wheel boundary verification rules"
  - id: src-optional-driver-wheels-test
    resource: repo:src/py/tests/unit/db/test_optional_driver_wheels.py
    title: "Core, server, and companion wheel isolation and dependency boundary tests"
  - id: src-pyproject-toml
    resource: repo:pyproject.toml
    title: "Python package metadata, dependencies, and tool configuration"
---

# Python Module Structure, Class Layout & PEP 695 Typing

<!-- truth: start -->
- Every Python module orders top-level sections as module docstring, grouped imports (`stdlib`, third-party, local), `if TYPE_CHECKING:`, `__all__`, public classes and functions, and private `_...` helpers, with zero inline `#` comments.
- `vertebra/__init__.py` and `vertebra/framework/__init__.py` declare PEP 810 `__lazy_modules__` paired with PEP 562 `__getattr__` lazy loading (`lazy_exports`) so root imports incur zero framework or extension import overhead.
- Single-underscore modules and subpackages are private to their containing directory (imports are allowed only from that directory or inside that underscore package itself). The four reserved names (`_sync.py`, `_async.py`, `_common.py`, `_typing.py`) may also be imported anywhere within the same top-level package or the same extension under `vertebra.extensions.<ext>`, while `vertebra._typing` stays restricted to `src/py/vertebra/typing.py` via Ruff `TID251` [^src-pyproject-toml].
- New subpackage `__init__.py` files contain a module docstring only.
- Top-level package imports follow the layer ranking (`cli`/`supervisor` 8, `extensions` 7, `agent`/`build`/`testing` 6, `framework`/`server` 5, `cache`/`embeddings` 4, `db` 3, `storage`/`telemetry`/`wasm` 2, `utils` 1, `typing`/`_typing`/native stubs 0) and the neutral `server` boundary at rank 5; wheel-level core vs. server isolation is enforced by `tools/scripts/_wheel_verify.py` and `src/py/tests/unit/db/test_optional_driver_wheels.py` [^src-wheel-verify-py][^src-optional-driver-wheels-test].
- Public aliases, protocols and struct bases live in `vertebra.typing`. Use PEP 585 collections, PEP 604 unions and PEP 695 generics. For PEP 747 decoder targets, import `TypeForm` from `typing_extensions` under `TYPE_CHECKING` and quote `"TypeForm[T]"`. The import adds no runtime dependency [^json-codec].
- `BaseStruct` and `FrozenBaseStruct` inherit `gc=True`. Set `gc=False` only after checking that all fields hold primitives or acyclic values. A frozen struct can still contain a mutable container that points back to it [^gc-bases].
<!-- truth: end -->

All Python code under [`src/py/vertebra/`](../../../../../src/py/vertebra/__init__.py)[^src-init-py] and [`src/py/tests/`](../../../../../src/py/tests/conftest.py) targets Python 3.12+ (`3.12`, `3.13`, `3.14`, `3.14t`, `3.15`, `3.15t`) under strict Ruff, Mypy (`strict = true`), and Pyright gates configured in [`pyproject.toml`](../../../../../pyproject.toml)[^src-pyproject-toml].

## 1. Module Layout, PEP 810 `__lazy_modules__` & PEP 562 Lazy Root Exports

Every module follows a fixed top-to-bottom layout: module docstring $\to$ grouped top-level imports (`stdlib`, third-party, local) $\to$ `if TYPE_CHECKING:` $\to$ `__all__` $\to$ public classes and functions $\to$ module-scoped `_...` helpers. Both [`vertebra/__init__.py`](../../../../../src/py/vertebra/__init__.py) and [`vertebra/framework/__init__.py`](../../../../../src/py/vertebra/framework/__init__.py)[^src-framework-init-py] declare PEP 810 `__lazy_modules__` (honored natively by Python 3.15+ while remaining a harmless `list[str]` on 3.12–3.14), and [`vertebra/__init__.py`](../../../../../src/py/vertebra/__init__.py) pairs it with PEP 562 `__getattr__` lazy loading so `import vertebra` does not import the framework, server, or native extensions until first attribute access:

```python
def __getattr__(name: str) -> Any:
    """Lazy-load framework exports on first attribute access."""
    if name in ("RawJsonResponse", "RawMsgPackResponse"):
        from vertebra import _vertebra

        value = getattr(_vertebra, name)
        globals()[name] = value
        return value
    if name in _APP_EXPORTS:
        return _import_framework_export("vertebra.framework.app", name)
    if name in _ROUTER_EXPORTS:
        return _import_framework_export("vertebra.framework.routing.router", name)
    msg = f"module {__name__!r} has no attribute {name!r}"
    raise AttributeError(msg)
```

### Directory-Private Underscore Modules, Subpackage `__init__.py` & Layer Boundaries

Module privacy, Ruff `TID251` banned-API rules ([`pyproject.toml`](../../../../../pyproject.toml)[^src-pyproject-toml]), and wheel-boundary checks ([`tools/scripts/_wheel_verify.py`](../../../../../tools/scripts/_wheel_verify.py)[^src-wheel-verify-py], [`src/py/tests/unit/db/test_optional_driver_wheels.py`](../../../../../src/py/tests/unit/db/test_optional_driver_wheels.py)[^src-optional-driver-wheels-test]) keep package layering clean across `src/py/vertebra/`:

- **Directory-private underscore modules and subpackages**: Every module or subpackage whose name begins with a single leading underscore (excluding dunders `__*__` and root native extension stubs) is private to its containing directory. Imports are permitted only from files in that same directory or from inside that underscore package itself (for example, `src/py/vertebra/agent/mcp/_core/` is imported only by `agent/mcp/*.py` and its own members).
- **Four reserved internal module names**: `_sync.py`, `_async.py`, `_common.py`, and `_typing.py` may also be imported anywhere inside the same top-level package (`vertebra.<pkg>`) or inside the same extension under `vertebra.extensions.<ext>`. Root `vertebra._typing` remains restricted exclusively to [`src/py/vertebra/typing.py`](../../../../../src/py/vertebra/typing.py)[^src-typing-py] (enforced by Ruff `TID251`).
- **Docstring-only subpackage `__init__.py` files**: New subpackage `__init__.py` files contain a module docstring only and omit re-exports or side effects.
- **Top-level package layer order**: Root `__init__.py` and `__main__.py` are skipped. All other modules under `src/py/vertebra/` follow a strict non-upward import order (`rank[target_pkg] <= rank[importer_pkg]`), keeping `vertebra-core` modules independent of `vertebra-server` packages (`framework`, `server`, `cli`, `supervisor`, `agent`, `build`, `testing`) and keeping worker/supervisor boot independent of `vertebra.cli` and `click`:

| Rank | Top-Level Packages / Root Modules |
| --- | --- |
| `8` | `cli`, `supervisor` |
| `7` | `extensions` |
| `6` | `agent`, `build`, `testing` |
| `5` | `framework`, `server` |
| `4` | `cache`, `embeddings` |
| `3` | `db` |
| `2` | `storage`, `telemetry`, `wasm` |
| `1` | `utils` |
| `0` | `typing`, `_typing`, root native extension stubs (`_vertebra`, `_storage`, `_bundler`, and companion driver stubs) |

- **Neutral `server` boundary (rank `5`)**: Neutral `server` modules (`protocols`, `routing`, `offload`, `discovery`, `channels`, `loops`, `gil_audit`) never import `vertebra.framework`, and `vertebra.framework` imports only neutral `server` modules from `vertebra.server`.

## 2. Class Member Ordering & Zero Inline `#` Comments

Classes order members strictly as: class attributes / `__slots__` $\to$ `__init__` $\to$ `@property` getters $\to$ public methods $\to$ private `_...` helper methods. Private helpers used by a single class belong on that class as private methods rather than standalone module functions.

- **Zero Inline `#` Comments**: Never write inline `#` comments in Python implementation or test files. Document intent, invariants, and edge cases inside Google-style docstrings.
- No Python module imports `from __future__ import annotations`. Quote forward references individually, including names available only to type checkers.
- **Top-Level Imports, Public `vertebra.typing` Shim & `module_loader`**: Place imports at module top level, or inside `if TYPE_CHECKING:` / [`module_loader.py`](../../../../../src/py/vertebra/utils/module_loader.py)[^src-utils-module-loader-py] (`import_optional`, `ensure_module`, `module_available`, `import_string`, `import_app`). `import_optional` resolves already-loaded modules directly from `sys.modules` (skipping initializing specs), while `module_available` caches `find_spec` booleans in `_dependency_cache` (cleared by `reset_dependency_cache()`) so repeated availability checks resolve in $O(1)$. Catch `Exception` (never `BaseException`) in operational sync/async handlers so `asyncio.CancelledError`, `KeyboardInterrupt`, and `SystemExit` propagate cleanly (reserving `BaseException` strictly for deterministic rollback/context cleanup), and keep blocking sync I/O out of `*_async` DSN parsers. Always import typing aliases, struct bases (`BaseStruct`, `CamelizedBaseStruct`, `FrozenBaseStruct`, `FrozenCamelizedStruct`, `Struct`), sentinels (`Empty`, `EmptyType`, `UNSET`), protocols, and exceptions (`VertebraError`, `MissingDependencyError`, `ImproperConfigurationError`, `IntegrityError`, `PreconditionError`, `UnsupportedBackendError`) from the public [`vertebra.typing`](../../../../../src/py/vertebra/typing.py)[^src-typing-py] shim — never from `vertebra._typing` outside `src/py/vertebra/typing.py`.
- **Fail-Fast `UnsupportedBackendError`**: Unwired or unconfigured external backends raise [`UnsupportedBackendError`](../../../../../src/py/vertebra/typing.py) (`VertebraError` subclass) instead of returning silent placeholder data.
- Keep `typing_extensions.TypeForm` imports under `TYPE_CHECKING`. Runtime code uses the standard library and `vertebra.typing`.

## 3. Value Objects (`msgspec.Struct`), Base Struct Inheritance & `__slots__`

- Keep cyclic GC enabled for user-defined payloads, callbacks and nested containers. Verify the entire reachable object graph before opting out.
- **Canonical Base Structs ([`vertebra.typing`](../../../../../src/py/vertebra/typing.py) / [`vertebra.utils.serializers`](../../../../../src/py/vertebra/utils/serializers/__init__.py))**:
  - [`BaseStruct`](../../../../../src/py/vertebra/typing.py) (`gc=True, omit_defaults=True, repr_omit_defaults=True`) and [`CamelizedBaseStruct`](../../../../../src/py/vertebra/typing.py) (`rename="camel"`) for mutable state objects.
  - [`FrozenBaseStruct`](../../../../../src/py/vertebra/typing.py) (`frozen=True, gc=True, omit_defaults=True, repr_omit_defaults=True`) and [`FrozenCamelizedStruct`](../../../../../src/py/vertebra/typing.py) (`rename="camel", frozen=True`) for immutable wire models (such as A2A 1.0 models in [`agent/a2a/models.py`](../../../../../src/py/vertebra/agent/a2a/models.py) and MCP `2026-07-28` models in [`agent/mcp/models.py`](../../../../../src/py/vertebra/agent/mcp/models.py)).
  - **Inheritance Rules**: At runtime, `msgspec`'s `__struct_config__` automatically propagates `frozen`, `gc`, `rename`, `omit_defaults`, `repr_omit_defaults`, `forbid_unknown_fields`, `cache_hash`, `array_like`, and `tag_field` to subclasses, but **`kw_only=True` applies only to fields declared in that specific class body**. Under `mypy --strict` (PEP 681 `dataclass_transform`), subclasses of a frozen base must still repeat `frozen=True` in their class header (`class AgentSkill(FrozenCamelizedStruct, frozen=True, kw_only=True):`), and frozen structs cannot inherit from a non-frozen base.
- **Option Selection Matrix**:
  - `frozen=True`: Default for all configs, specs, DTOs, and wire frames. If `__post_init__` computes a derived attribute (e.g., [`Provider`](../../../../../src/py/vertebra/framework/di/__init__.py)), use `msgspec.structs.force_setattr(self, name, value)`.
  - `cache_hash=True`: Enable on `frozen=True` value objects whose fields are strictly hashable (no `dict`, `list`, or `set` fields) and that are used as cache keys, route/parameter specs, or URI descriptors ([`BuildTarget`](../../../../../src/py/vertebra/build/packaging/targets.py), [`StatementPlan`](../../../../../src/py/vertebra/extensions/broker/_config.py), [`ParamSpec`](../../../../../src/py/vertebra/framework/routing/router.py)[^src-framework-router-py], [`HandlerInfo`](../../../../../src/py/vertebra/framework/app/core.py)[^src-framework-app-py], [`TraceContext`](../../../../../src/py/vertebra/telemetry/otel.py), [`GenAiUsage`](../../../../../src/py/vertebra/telemetry/genai.py)).
  - `array_like=True`: Serializes the struct in JSON and MessagePack as a **positional array (`[f1, f2, ...]`)** rather than a keyed object (`{"f1": ...}`). It does not alter Python's in-memory C-struct layout. Use `array_like=True` **strictly** on internal binary/MessagePack/IPC ring-buffer frames where both producer and consumer share the exact `Struct` definition ([`ChannelMessage`](../../../../../src/py/vertebra/extensions/broker/_config.py), [`StateDeltaFrame`](../../../../../src/py/vertebra/framework/realtime/live.py), [`TaskEnvelope`](../../../../../src/py/vertebra/framework/queues/base.py), [`DeadLetterEntry`](../../../../../src/py/vertebra/framework/queues/base.py)). Never set `array_like=True` on structs serialized to HTTP/REST/SSE/OpenAPI JSON ([`GenAiUsage`](../../../../../src/py/vertebra/telemetry/genai.py), [`AgentStreamFrame`](../../../../../src/py/vertebra/agent/runtime/_relay.py), [`EmailReceipt`](../../../../../src/py/vertebra/framework/email/base.py)).
  - `forbid_unknown_fields=True`: Enable on strict inbound request/command envelopes ([`ChatRequest`](../../../../../src/py/vertebra/agent/controller.py), [`ConfirmationDecisionRequest`](../../../../../src/py/vertebra/agent/controller.py), [`JSONRPCRequest`](../../../../../src/py/vertebra/agent/core/jsonrpc.py)).
- **`__slots__` on Stateful Classes**: Stateful service and runtime classes (`App`, `Router`, `SyncInertiaMiddleware`, `AsyncInertiaMiddleware`, `JSONSerializer`) declare explicit `__slots__` to eliminate per-instance `__dict__` allocation.
- **PEP 257 Inline Field Docstrings on Public `msgspec.Struct` & `.pyi` Stub Classes**: Document every field of public `msgspec.Struct` classes and `.pyi` stub classes rendered in `docs/reference/` with a single-line PEP 257 string literal immediately below the field declaration (enforced by [`tools/docs/scan_public_docstrings.py`](../../../../../tools/docs/scan_public_docstrings.py) and [`tools/docs/verify_docs_artifacts.py`](../../../../../tools/docs/verify_docs_artifacts.py)). Custom Griffe templates in [`tools/docs/templates/python/material/`](../../../../../tools/docs/templates/python/material/docstring/attributes.html.jinja) filter out un-annotated `__init__` attributes lacking both `annotation` and `description` and render `Default: <code>...</code>` when `description` is omitted.

Provenance sources: [^src-typing-py-2].

[^src-init-py]: `src/py/vertebra/__init__.py` — Python implementation module (src/py/vertebra/__init__.py).
[^src-framework-init-py]: `src/py/vertebra/framework/__init__.py` — Python implementation module (src/py/vertebra/framework/__init__.py).
[^src-framework-app-py]: `src/py/vertebra/framework/app/core.py` — Python implementation module (src/py/vertebra/framework/app/core.py).
[^src-framework-router-py]: `src/py/vertebra/framework/routing/router.py` — Python implementation module (src/py/vertebra/framework/routing/router.py).
[^src-utils-module-loader-py]: `src/py/vertebra/utils/module_loader.py` — Python implementation module (src/py/vertebra/utils/module_loader.py).
[^src-typing-py]: `src/py/vertebra/typing.py` — Python implementation module (src/py/vertebra/typing.py).
[^src-typing-py-2]: `src/py/vertebra/_typing.py` — Python implementation module (src/py/vertebra/_typing.py).
[^src-wheel-verify-py]: `tools/scripts/_wheel_verify.py` — Core and server wheel boundary verification rules.
[^src-optional-driver-wheels-test]: `src/py/tests/unit/db/test_optional_driver_wheels.py` — Core, server, and companion wheel isolation and dependency boundary tests.
[^src-pyproject-toml]: `pyproject.toml` — Python package metadata, dependencies, and tool configuration.
[^gc-bases]: `src/py/vertebra/_typing.py::BaseStruct` — Struct bases and garbage collection.
[^json-codec]: `src/py/vertebra/utils/serializers/_json.py` — JSON encoding and typed decoding.
