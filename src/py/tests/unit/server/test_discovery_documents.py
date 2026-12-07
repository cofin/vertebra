"""Unit tests for discovery document publication from Python to the ingress."""

from __future__ import annotations

import hashlib
import subprocess
import sys
from typing import Any

import pytest

from vertebra._vertebra import discovery_publish
from vertebra.framework import Vertebra
from vertebra.server._discovery import DiscoveryDocument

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


def _document(**overrides: Any) -> DiscoveryDocument:
    fields: dict[str, Any] = {"path": "/.well-known/mcp.json", "body": b'{"name":"vertebra"}'}
    fields.update(overrides)
    return DiscoveryDocument(**fields)


def test_document_fills_etag_and_serves_conditionals() -> None:
    document = _document(headers=(("Cache-Control", "public, max-age=60"),))
    etag = f'"{hashlib.sha256(document.body).hexdigest()}"'
    assert document.etag == etag
    expected_headers = {"Content-Type": "application/json", "ETag": etag, "Cache-Control": "public, max-age=60"}

    assert document.response("GET") == (200, expected_headers, document.body)
    assert list(document.response("GET")[1]) == ["Content-Type", "ETag", "Cache-Control"]
    assert document.response("HEAD") == (200, expected_headers, b"")
    for if_none_match in (etag, f"W/{etag}", f'"x", {etag}', "*"):
        for method in ("GET", "HEAD"):
            assert document.response(method, if_none_match) == (304, expected_headers, b"")
    assert document.response("GET", '"x"')[0] == 200
    assert _document(etag='W/"v1"').response("GET", '"v1"')[0] == 304


@pytest.mark.parametrize(
    ("preflight", "expected"),
    [
        pytest.param(
            (("Access-Control-Allow-Origin", "*"),), (204, {"Access-Control-Allow-Origin": "*"}, b""), id="preflight"
        ),
        pytest.param((), (405, {"Allow": "GET, HEAD"}, b""), id="no-preflight"),
    ],
)
def test_document_preflight_and_method_rules(
    preflight: tuple[tuple[str, str], ...], expected: tuple[int, dict[str, str], bytes]
) -> None:
    assert _document(preflight_headers=preflight).response("OPTIONS") == expected


@pytest.mark.parametrize(
    "path",
    [
        pytest.param("well-known/x.json", id="relative"),
        pytest.param("/x?y=1", id="query"),
        pytest.param("/x#frag", id="fragment"),
        pytest.param("/" + "é" * 90, id="over-180-utf8-bytes"),
    ],
)
def test_document_rejects_invalid_paths(path: str) -> None:
    with pytest.raises(ValueError, match="discovery document path"):
        _document(path=path)


def test_app_exposes_published_documents_with_ingress_attribute_shapes() -> None:
    app = Vertebra()
    app.publish_discovery_document(
        _document(
            path="/mcp/server-card",
            content_type="application/mcp-server-card+json",
            headers=(("Vary", "Origin"),),
            preflight_headers=(("Allow", "GET, HEAD, OPTIONS"),),
        )
    )
    (document,) = app.discovery_documents
    assert isinstance(document.path, str)
    assert isinstance(document.body, bytes)
    assert isinstance(document.content_type, str)
    assert isinstance(document.etag, str)
    header_groups: tuple[object, ...] = (document.headers, document.preflight_headers)
    for pairs in header_groups:
        assert isinstance(pairs, tuple)
        assert all(isinstance(name, str) and isinstance(value, str) for name, value in pairs)


def test_republishing_replaces_by_path() -> None:
    app = Vertebra()
    app.publish_discovery_document(_document(body=b"{}"))
    app.publish_discovery_document(_document(path="/other.json"))
    app.publish_discovery_document(_document(body=b"[]"))
    assert [(document.path, document.body) for document in app.discovery_documents] == [
        ("/.well-known/mcp.json", b"[]"),
        ("/other.json", b'{"name":"vertebra"}'),
    ]
