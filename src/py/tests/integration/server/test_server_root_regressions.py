"""End-to-end root app behavior under ``vtb run`` with a static plugin, CORS, discovery documents, and a ``/`` mount."""

import time
from pathlib import Path

import pytest

from tests.integration.server.conftest import HttpExchange, http_request, serve_vtb_run

_ROOT_APP_MODULE = """\
import os

from vertebra import CORSConfig, Vertebra
from vertebra.framework.frontend.static import StaticFilesConfig, StaticFilesPlugin
from vertebra.server.discovery import DiscoveryDocument


def answered_by_worker(response, _request) -> None:
    response.append_header("x-answered-by", "worker")


app = Vertebra(
    before_send=[answered_by_worker],
    cors_config=CORSConfig(allow_origins=("https://root.example",)),
    plugins=[StaticFilesPlugin(StaticFilesConfig(path="/static", directories=(os.environ["ROOT_STATIC_DIR"],)))],
)


@app.get("/health")
def health() -> bytes:
    return b"ok"


@app.get("/sync")
def sync_handler() -> tuple[int, dict[str, str], bytes]:
    return 200, {"x-handler": "sync"}, b'{"ok":true}'


@app.get("/publish")
def publish() -> bytes:
    app.publish_discovery_document(DiscoveryDocument(path="/.well-known/late", body=b'{"doc":"late"}'))
    app.publish_discovery_document(DiscoveryDocument(path="/.well-known/clash", body=b'{"doc":"root-clash"}'))
    app.publish_discovery_document(DiscoveryDocument(path="/.well-known/sentinel", body=b'{"doc":"sentinel-late"}'))
    return b"published"


app.publish_discovery_document(DiscoveryDocument(path="/.well-known/root", body=b'{"doc":"root"}'))
app.publish_discovery_document(DiscoveryDocument(path="/.well-known/sentinel", body=b'{"doc":"sentinel-import"}'))

shadow = Vertebra()


@shadow.get("/only-shadow")
def only_shadow() -> bytes:
    return b"shadow"


shadow.publish_discovery_document(DiscoveryDocument(path="/.well-known/root", body=b'{"doc":"shadow"}'))
shadow.publish_discovery_document(DiscoveryDocument(path="/.well-known/clash", body=b'{"doc":"shadow-clash"}'))
if os.environ.get("ROOT_MOUNT") == "yes":
    app.mount("/", shadow)

extra = Vertebra()
extra.publish_discovery_document(DiscoveryDocument(path="/.well-known/extra", body=b'{"doc":"extra"}'))
"""

_SENTINEL_DEADLINE_SECONDS = 5.0


def _await_body(port: int, target: str, expected: bytes) -> HttpExchange:
    """Wait for the ingress cache to serve the expected document.

    Returns:
        The last response read.
    """
    deadline = time.monotonic() + _SENTINEL_DEADLINE_SECONDS
    response = http_request(port, "GET", target)
    while (
        (response[0], response[2]) != (200, expected) or "x-answered-by" in response[1]
    ) and time.monotonic() < deadline:
        time.sleep(0.05)
        response = http_request(port, "GET", target)
    return response


@pytest.mark.parametrize("topology", ["embedded", "shm"])
@pytest.mark.parametrize("with_mount", [True, False], ids=["root-mount", "no-mount"])
def test_root_app_regressions(tmp_path: Path, topology: str, with_mount: bool) -> None:
    """Runtime publications reach ingress with or without a root mount.

    Wait for the last publication before checking the earlier documents. The
    before_send header distinguishes worker responses from ingress cache hits.
    """
    static_dir = tmp_path / "public"
    static_dir.mkdir()
    (static_dir / "hello.txt").write_bytes(b"hello static\n")
    with serve_vtb_run(
        tmp_path,
        topology,
        "root_regressions_app",
        _ROOT_APP_MODULE,
        {"ROOT_STATIC_DIR": str(static_dir), "ROOT_MOUNT": "yes" if with_mount else "no"},
    ) as run:
        port = run.port
        sync_status, sync_headers, sync_body, _ = http_request(port, "GET", "/sync", {"Origin": "https://root.example"})
        static = http_request(port, "GET", "/static/hello.txt")
        only_shadow = http_request(port, "GET", "/only-shadow")
        extra_document = http_request(port, "GET", "/.well-known/extra")
        publish = http_request(port, "GET", "/publish")
        sentinel_document = _await_body(port, "/.well-known/sentinel", b'{"doc":"sentinel-late"}')
        late_document = http_request(port, "GET", "/.well-known/late")
        clash_document = http_request(port, "GET", "/.well-known/clash")
        root_document = http_request(port, "GET", "/.well-known/root")
    stderr = (tmp_path / "stderr.log").read_text(encoding="utf-8")

    assert (sync_status, sync_body) == (200, b'{"ok":true}'), stderr
    assert sync_headers["x-handler"] == "sync", stderr
    assert "content-type" not in sync_headers, stderr
    assert sync_headers["access-control-allow-origin"] == "https://root.example", stderr
    assert (static[0], static[2]) == (200, b"hello static\n"), stderr
    assert (sentinel_document[0], sentinel_document[2]) == (200, b'{"doc":"sentinel-late"}'), stderr
    assert (root_document[0], root_document[2]) == (200, b'{"doc":"root"}'), stderr
    for document in (root_document, late_document, clash_document, sentinel_document):
        assert "x-answered-by" not in document[1], stderr
    if with_mount:
        assert (only_shadow[0], only_shadow[2]) == (200, b"shadow"), stderr
    else:
        assert only_shadow[0] == 404, stderr
    assert extra_document[0] == 404, stderr
    assert (publish[0], publish[2]) == (200, b"published"), stderr
    assert (late_document[0], late_document[2]) == (200, b'{"doc":"late"}'), stderr
    assert (clash_document[0], clash_document[2]) == (200, b'{"doc":"root-clash"}'), stderr
    assert run.proc.returncode == 0, stderr
