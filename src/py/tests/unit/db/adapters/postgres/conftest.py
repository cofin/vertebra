"""Shared pytest fixtures for PostgreSQL adapter unit tests."""

from __future__ import annotations

import pytest


@pytest.fixture
def anyio_backend() -> str:
    """Pin AnyIO tests in the PostgreSQL adapter suite to asyncio."""
    return "asyncio"
