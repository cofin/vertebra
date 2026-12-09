"""In-process HTTP testing utilities for Vertebra applications.

Provides synchronous ``SyncTestClient`` and asynchronous ``AsyncTestClient`` clients that
execute Vertebra's compiled handler pipeline, dependency injection scopes, guards,
exception handlers, ``before_send`` hooks, cookies, streaming/SSE responses, and
lifespan hooks without opening network sockets.
"""

from __future__ import annotations

from vertebra.testing._client import (
    AsyncTestClient,
    SyncTestClient,
    create_async_test_client,
    create_test_client,
)
from vertebra.testing._response import TestResponse
from vertebra.testing._websocket import (
    AsyncWebSocketTestSession,
    SyncWebSocketTestSession,
    WebSocketDenialError,
)
from vertebra.testing.fixtures import (
    FixtureError,
    FixtureFormat,
    load_fixture,
    load_fixture_async,
    open_fixture_async,
    open_fixture_sync,
)

__all__ = (
    "AsyncTestClient",
    "AsyncWebSocketTestSession",
    "FixtureError",
    "FixtureFormat",
    "SyncTestClient",
    "SyncWebSocketTestSession",
    "TestResponse",
    "WebSocketDenialError",
    "create_async_test_client",
    "create_test_client",
    "load_fixture",
    "load_fixture_async",
    "open_fixture_async",
    "open_fixture_sync",
)
