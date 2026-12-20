"""Shared fixtures and sync/async helpers for SQLSpec unit tests."""

from typing import Literal, cast

import pytest

from tests._support import enter_context, settle

__all__ = (
    "enter_context",
    "mode",
    "settle",
)


@pytest.fixture(params=("sync", "async"), ids=("sync", "async"))
def mode(request: pytest.FixtureRequest) -> Literal["sync", "async"]:
    """Parametrize SQLSpec unit tests across synchronous and asynchronous execution modes."""
    return cast("Literal['sync', 'async']", request.param)
