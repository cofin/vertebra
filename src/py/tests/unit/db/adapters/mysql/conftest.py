"""Shared pytest fixtures for MySQL adapter unit tests."""

from __future__ import annotations

from typing import TYPE_CHECKING

import pytest

from tests.unit.db.adapters.mysql._doubles import _generate_mysql_tls_credentials
from vertebra._mysql import MySQLWireTestServer

if TYPE_CHECKING:
    from collections.abc import Iterator


@pytest.fixture
def mysql_server() -> Iterator[MySQLWireTestServer]:
    """Start an ephemeral MySQL binary wire protocol server for deterministic unit testing."""
    srv = MySQLWireTestServer()
    yield srv
    srv.close()


@pytest.fixture(scope="module")
def mysql_tls_credentials() -> dict[str, tuple[str, str]]:
    """Generate loopback TLS credentials once: a 127.0.0.1 leaf, an unrelated leaf, and a wrong-name leaf."""
    return {
        "loopback": _generate_mysql_tls_credentials("IP:127.0.0.1"),
        "foreign": _generate_mysql_tls_credentials("IP:127.0.0.1"),
        "wrong_name": _generate_mysql_tls_credentials("DNS:other.mysql.example"),
    }
