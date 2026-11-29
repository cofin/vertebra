"""Unit tests for discovery document publication from Python to the ingress."""

from __future__ import annotations

import subprocess
import sys

import pytest

from vertebra._vertebra import discovery_publish

_PUBLISH_WITHOUT_SERVER = (
    "from vertebra._vertebra import discovery_publish\n"
    "print(discovery_publish('/.well-known/x.json', b'{}', 'application/json', '\"e\"'))\n"
)


def test_discovery_publish_without_server_returns_false(monkeypatch: pytest.MonkeyPatch) -> None:
    """A process with no transport and no shared-memory mode reports that no ingress holds the document.

    The call runs in a fresh interpreter because other tests initialize the process-wide transport.
    """
    monkeypatch.delenv("VERTEBRA_TRANSPORT_MODE", raising=False)
    monkeypatch.delenv("VERTEBRA_BROKER_SHM_FD", raising=False)
    completed = subprocess.run(
        [sys.executable, "-c", _PUBLISH_WITHOUT_SERVER],
        capture_output=True,
        text=True,
        check=True,
        timeout=60,
    )
    assert completed.stdout.strip() == "False"


def test_discovery_publish_shared_memory_without_lease_table_returns_false(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("VERTEBRA_TRANSPORT_MODE", "shm")
    monkeypatch.delenv("VERTEBRA_BROKER_SHM_FD", raising=False)
    assert discovery_publish("/.well-known/x.json", b"{}", "application/json", '"e"') is False


@pytest.mark.parametrize(
    ("path", "etag"),
    [
        pytest.param(".well-known/x.json", '"e"', id="relative-path"),
        pytest.param("", '"e"', id="empty-path"),
        pytest.param("/" + "p" * 180, '"e"', id="path-over-180-bytes"),
        pytest.param("/" + "p" * 179, "e" * 76, id="etag-overflows-frame"),
    ],
)
def test_discovery_publish_rejects_invalid_path(path: str, etag: str) -> None:
    with pytest.raises(ValueError, match="discovery"):
        discovery_publish(path, b"{}", "application/json", etag)
