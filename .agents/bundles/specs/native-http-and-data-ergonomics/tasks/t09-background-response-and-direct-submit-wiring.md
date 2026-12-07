---
okf_version: "0.2"
kind: task
flow_id: native-http-and-data-ergonomics
task_id: t09
title: BackgroundResponse After-Response Enqueue and Async Direct-Submit Hook Wiring
state: completed
sources:
  - id: responses
    path: ../../../../../src/py/vertebra/server/_responses.py
  - id: test_client
    path: ../../../../../src/py/vertebra/testing/_client.py
commit: 37dc9f55
---

# t09: BackgroundResponse After-Response Enqueue and Async Direct-Submit Hook Wiring

## Scope

Connect `BackgroundResponse` after-response enqueue (`#275`) and async `on_direct_submit` hooks (`#272`) across both the live server dispatch pipeline and `TestClient`[^responses][^test_client]:
- In `src/py/vertebra/server/_responses.py`, recognize `BackgroundResponse`, materialize and submit the inner response first (running `before_send` hooks), then schedule/await background callables cleanly (logging exceptions without breaking the already-submitted response), and await async `on_direct_submit` hooks when present.
- In `src/py/vertebra/testing/_client.py`, handle `BackgroundResponse` deterministically by capturing the response first and executing/awaiting background tasks before returning `TestResponse`.
- Add integration tests verifying `BackgroundResponse` + `my_task.defer(...)`, `AlchemyPlugin` direct-submit session finalization, and `ServerSideSessionConfig` + `SQLSpecStore`/`SQLAlchemyStore` roundtrips in `TestClient` and `AsyncTestClient`.

## Verification

- `uv run --no-sync pytest src/py/tests/unit/testing/test_background_response_and_sessions.py src/py/tests/unit/testing/test_client.py -v`

[^responses]: `src/py/vertebra/server/_responses.py`
[^test_client]: `src/py/vertebra/testing/_client.py`
