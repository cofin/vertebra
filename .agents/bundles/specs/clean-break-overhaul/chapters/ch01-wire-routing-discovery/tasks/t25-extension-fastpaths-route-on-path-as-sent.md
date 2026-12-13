---
type: Task
id: "ch01:t25"
chapter_id: ch01-wire-routing-discovery
title: "Route Django and WSGI fastpaths on the path as sent"
description: "Match the shared WSGI fastpath dispatcher and DjangoPlugin.handle_request against Request.raw_path so URL patterns that end in a slash resolve again, and align the Django and A2A tests with the normalized Request.path that handlers observe."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: regression_tdd
depends_on:
  - "ch01:t19"
read_set:
  - "src/py/vertebra/extensions/_web/wsgi_fastpath.py:60-110"
  - "src/py/vertebra/extensions/django/plugin.py:247-292"
  - "src/py/tests/unit/extensions/django/test_plugin.py:275-290"
  - "src/py/tests/unit/extensions/django/test_plugin.py:905-960"
  - "src/py/tests/unit/agent/a2a/test_routes.py:325-355"
  - "src/py/vertebra/agent/a2a/routes.py:214-230"
files:
  - src/py/vertebra/extensions/_web/wsgi_fastpath.py
  - src/py/vertebra/extensions/django/plugin.py
tests:
  - src/py/tests/unit/extensions/django/test_plugin.py
  - src/py/tests/unit/agent/a2a/test_routes.py
estimated_loc: 60
plan_revision: 4
plan_commit: ea74084
state_revision: 1
claimed_by: null
claimed_at: null
commit: adc70241
sources:
  - id: wsgi-fastpath
    resource: "repo:src/py/vertebra/extensions/_web/wsgi_fastpath.py"
    title: "Shared WSGI framework fastpath dispatcher"
  - id: django-plugin
    resource: "repo:src/py/vertebra/extensions/django/plugin.py::handle_request"
    title: "Django plugin request entry point"
tags:
  - django
  - flask
  - path-normalization
  - python
---

## Objective & Scope Boundary

`Request.path` is normalized, without a trailing slash. The shared WSGI fastpath matches framework URL patterns with `self.match(request.method, request.path)` at `src/py/vertebra/extensions/_web/wsgi_fastpath.py:90`[^wsgi-fastpath], and `DjangoPlugin.handle_request` passes `request.path` to `self._fastpath.match` at `src/py/vertebra/extensions/django/plugin.py:281-283`[^django-plugin]. A Django pattern such as `items/<int:item_id>/` never matches, so seven tests in `src/py/tests/unit/extensions/django/test_plugin.py` fail with `404` or `None`.

This task matches framework URL patterns against the path as sent. Handlers that receive a Vertebra `Request` keep seeing the normalized `request.path` and the as-sent `request.raw_path`.

Out of scope: `AsgiScope` (`ch01:t23`) and mount dispatch (`ch01:t24`).

## Bounded Read Manifest

Read the ranges in `read_set`.

## Contracts & Edge Cases

1. **`src/py/vertebra/extensions/_web/wsgi_fastpath.py`**: in `dispatch`, match with `self.match(request.method, request.raw_path.decode("latin-1"))`.
2. **`src/py/vertebra/extensions/django/plugin.py::handle_request`**: keep `path = request.path` for the static-response and MCP path comparisons. For the fastpath lookup, call `self._fastpath.match(method, request.raw_path.decode("latin-1"))`.
3. **`src/py/tests/unit/extensions/django/test_plugin.py`**: in the `dispatch_async` header-and-scheme test, the view also captures `request.raw_path`; assert `captured["path"] == "/items/42"` and `captured["raw_path"] == b"/items/42/"`. Change no other expectation in the module.
4. **`src/py/tests/unit/agent/a2a/test_routes.py:351`**: the guard records the normalized path for both bindings, so the expectation becomes `["/a2a"] if v03_only else ["/a2a", "/a2a"]`.

## Test Matrix

- All seven failing Django tests pass: `test_django_route_compiler_fastpath_openapi_and_mcp`, `test_django_fastpath_async_views_cached_msgspec_view_wrap_asgi_and_send_raw_response`, `test_django_app_config_create_setup_and_root_urlconf_dispatch`, `test_django_fastpath_is_strictly_opt_in_and_returns_none_without_opt_in_routes`, `test_django_fastpath_dispatch_async_preserves_headers_query_and_scheme`, `test_msgspec_view_instantiates_per_request_by_default`, and `test_django_fastpath_preserves_set_cookie_skips_streaming_and_maps_decode_errors`.
- `test_native_plugin_defaults_to_official_jsonrpc_with_explicit_v03_selection` passes for both parameters.
- `src/py/tests/unit/extensions/flask/` passes unchanged.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/_web/wsgi_fastpath.py src/py/vertebra/extensions/django/plugin.py src/py/tests/unit/extensions/django/test_plugin.py src/py/tests/unit/agent/a2a/test_routes.py
uv run --no-sync mypy src/py/vertebra/extensions/_web/wsgi_fastpath.py src/py/vertebra/extensions/django/plugin.py
uv run --no-sync pytest src/py/tests/unit/extensions/django/ src/py/tests/unit/extensions/flask/ src/py/tests/unit/agent/a2a/test_routes.py -q --tb=short
```

## Acceptance Criteria

- Django and Flask fastpath routing matches the path as sent, and handlers observe the normalized `request.path`.
- All commands above exit `0`.
