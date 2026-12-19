---
name: review-python-framework
description: Use when reviewing Python framework architecture, server runners, Litestar/Starlette/FastAPI/Flask/Django extensions, msgspec schemas, module layout, or serialization discipline. Don't use for implementation edits (use python-framework) or Rust crates.
---

<!-- truth: start -->
- **Comments**: Zero inline `#` comments in Python files; intent lives in Google docstrings (`PY-02`).
- **Typing**: Strict PEP 695/604/585 typing; strict mypy passes with zero ignores (`PY-03`).
- **Structs**: Config, metadata, and wire frames are `msgspec.Struct(..., frozen=True)` (`PY-04`). Keep GC enabled unless immutable primitive fields rule out cycles.
- **Serializers**: JSON serialization routes through `vertebra.utils.serializers` (`PY-05`).
- **Imports**: Top-level grouped imports; public `vertebra.typing` shim only (never `vertebra._typing`); cached `vertebra.utils.module_loader` (`import_optional`, `ensure_module`) instead of raw `importlib.import_module`; PEP 562 lazy loading in packages (`PY-01`, `PY-06`, `PY-08`).
- **Suppressions**: Respect `FP-PY-07`..`FP-PY-09` in the shared catalog.
<!-- truth: end -->

# Python Framework Review (`review-python-framework`)

## Scope

- Paths: `[areas.python-framework]` in [`areas.toml`](../review-core/references/areas.toml).
- Checklist: `PY-01`..`PY-15` in [`checklist.md`](../review-core/references/checklist.md).
- Ledger and finding grammar: [`ledger-format.md`](../review-core/references/ledger-format.md).

## Rulebook

- [Module and class layout](../../bundles/knowledge/patterns/python/module-and-class-layout.md)
- [Serialization and utils](../../bundles/knowledge/patterns/python/serialization-and-utils.md)
- [Hot path and async dispatch](../../bundles/knowledge/patterns/python/hot-path-and-async-dispatch.md)
- [Routing and app](../../bundles/knowledge/domains/framework/routing-and-app.md)
- [Subdomains](../../bundles/knowledge/domains/framework/subdomains.md)
- Code layout and serializers reference: [`references/layout-and-serializers.md`](references/layout-and-serializers.md)

## Review Process

1. **Inline comment audit**: Reject any inline `#` comments; require Google-style docstrings (`PY-02`).
2. **Type annotations**: Verify PEP 695 type parameters, PEP 604 unions (`T | None`), and built-in generics (`PY-03`).
3. **Data models**: Require `msgspec.Struct(frozen=True)` on value objects and wire frames (`PY-04`). Keep GC enabled unless immutable primitive fields rule out cycles.
4. **Serialization hygiene**: Ensure all JSON operations use `vertebra.utils.serializers` (`PY-05`).
5. **Import discipline**: Enforce top-level imports, public `vertebra.typing` shim usage (forbidding `vertebra._typing` outside `vertebra/typing.py`), cached `vertebra.utils.module_loader` (`import_optional`, `ensure_module`) instead of raw `importlib.import_module`, and lazy PEP 562 exports in `__init__.py` files (`PY-06`, `PY-08`).
6. **Class ordering**: Verify slots, `__init__`, properties, public methods, and private methods in sequence (`PY-09`).
7. **Hot path execution**: Prevent loop wakeups and signature inspection on per-request paths (`PY-10`).
8. **CLI surface discipline**: Reject new top-level commands, single-command subgroups, or framework-named groups when an existing `vtb` verb can absorb the behavior via flags or `VertebraEnv` discovery (`PY-15`).

## Suppressions Index

Shared catalog: [`false-positive-suppressions.md`](../review-core/references/false-positive-suppressions.md).

- `FP-PY-07`: Absence of inline comments in Python
- `FP-PY-08`: PEP 562 lazy attribute loading
- `FP-PY-09`: ASGI direct send optimization

## Focused Commands

```bash
uv run --no-sync ruff check src/py/vertebra tools
uv run --no-sync mypy src/py/vertebra tools/scripts tools/pgo tools/docs tools/benchmarks
uv run --no-sync pytest src/py/tests/unit
```
