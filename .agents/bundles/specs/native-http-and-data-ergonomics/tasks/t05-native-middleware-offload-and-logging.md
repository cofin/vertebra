---
okf_version: "0.2"
kind: task
flow_id: native-http-and-data-ergonomics
task_id: t05
title: Native Middleware Pipeline, Offload Wiring, and RequestLoggingConfig
state: completed
sources:
  - id: app
    path: ../../../../../src/py/vertebra/framework/_app.py
  - id: offload
    path: ../../../../../src/py/vertebra/server/_offload.py
  - id: telemetry_logger
    path: ../../../../../src/py/vertebra/telemetry/logger.py
  - id: test_client
    path: ../../../../../src/py/vertebra/testing/_client.py
commit: 8258a4d0
---

# t05: Native Middleware Pipeline, Offload Wiring, and RequestLoggingConfig

## Scope

Implement the Python middleware pipeline, offload wiring, and structured request logging for `#274` and `#276`[^app][^offload][^telemetry_logger][^test_client]:
- Create `src/py/vertebra/framework/middleware/` with `MiddlewareProtocol`, `CORSConfig`, `CompressionConfig`, `ProxyHeadersConfig`, `AllowedHostsConfig`, outer-to-inner chain compiler, and Python fallback middlewares (active only when `not is_rust_offload_active()`, avoiding double execution under `vertebra-http`).
- Add `RequestLoggingConfig` in `src/py/vertebra/telemetry/logger.py` (selectable fields, case-insensitive header/cookie/body redaction, `exclude_paths`, W3C `trace_id`/`span_id` & `x-request-id` injection, custom sink support, offload payload conversion, Python fallback).
- Wire `middleware`, `cors_config`, `compression_config`, `proxy_headers_config`, `allowed_hosts_config`, and `request_logging_config` onto `AppConfig` and `Vertebra`, `middleware` onto `Route`/`Router`/`Controller`, and `Vertebra.build_offload_plan()` / `_vertebra_offload_config_json`.
- Wire `OffloadPlan` and `cli/plugin_registry.py::_extract_offload_config_json` for native `Vertebra` apps, compile middleware into `HandlerSpec`/`Worker` with zero overhead when unused, and integrate middleware + fallback execution + `client=` into `TestClient` / `AsyncTestClient`.

## Verification

- `uv run --no-sync pytest src/py/tests/unit/framework/test_native_middleware_and_logging.py src/py/tests/unit/testing/test_client.py -v`

[^app]: `src/py/vertebra/framework/_app.py`
[^offload]: `src/py/vertebra/server/_offload.py`
[^telemetry_logger]: `src/py/vertebra/telemetry/logger.py`
[^test_client]: `src/py/vertebra/testing/_client.py`
