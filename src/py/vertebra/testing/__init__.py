"""In-process HTTP testing utilities for Vertebra applications.

Provides synchronous ``TestClient`` and asynchronous ``AsyncTestClient`` clients that
execute Vertebra's compiled handler pipeline, dependency injection scopes, guards,
exception handlers, ``before_send`` hooks, cookies, streaming/SSE responses, and
lifespan hooks without opening network sockets.
"""

from __future__ import annotations

from vertebra.testing._client import (
    AsyncTestClient,
    TestClient,
    create_async_test_client,
    create_test_client,
)
from vertebra.testing._response import TestResponse

__all__ = (
    "AsyncTestClient",
    "TestClient",
    "TestResponse",
    "create_async_test_client",
    "create_test_client",
)
