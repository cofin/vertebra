"""End-to-end root app behavior under ``vtb run`` with a static plugin, CORS, discovery documents, and a ``/`` mount."""

import time
from pathlib import Path

import pytest

from tests.integration.server.conftest import HttpExchange, http_request, serve_vtb_run

_ROOT_APP_MODULE = """\
import os

from vertebra import CORSConfig, Vertebra
from vertebra.framework.static import StaticFilesConfig, StaticFilesPlugin
from vertebra.server._discovery import DiscoveryDocument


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
app.mount("/", shadow)

extra = Vertebra()
extra.publish_discovery_document(DiscoveryDocument(path="/.well-known/extra", body=b'{"doc":"extra"}'))
"""

_SENTINEL_DEADLINE_SECONDS = 5.0


def _await_body(port: int, target: str, expected: bytes) -> HttpExchange:
    """Poll ``GET target`` until it answers 200 with ``expected`` or the sentinel deadline passes.

    Returns:
        The last response read.
    """
    deadline = time.monotonic() + _SENTINEL_DEADLINE_SECONDS
    response = http_request(port, "GET", target)
    while (response[0], response[2]) != (200, expected) and time.monotonic() < deadline:
        time.sleep(0.05)
        response = http_request(port, "GET", target)
    return response


@pytest.mark.parametrize(
    ("topology", "extra_status"),
    [("embedded", 200), ("shm", 404)],
)
def test_root_app_regressions(tmp_path: Path, topology: str, extra_status: int) -> None:
    """A root app keeps its sync handler, static files, CORS, and discovery documents with an app mounted at ``/``.

    Documents the root publishes while serving answer with the root's body, including one at a path
    the ``/`` mount also holds. Shm workers send only withdraw frames, so the ingress serves the
    root's import-time documents but not an unmounted app's, and the worker answers the root's
    later documents. The root document is read once the ingress answers the sentinel document the
    root republished last with its new body, which proves every earlier withdraw frame has drained.
    The root's ``before_send`` marks every response the worker answers and never runs on the
    ingress copy, so in shm the root document must still come from the ingress then, and a frame
    for the shadowed document would fail the check.
    """
    static_dir = tmp_path / "public"
    static_dir.mkdir()
    (static_dir / "hello.txt").write_bytes(b"hello static\n")
    with serve_vtb_run(
        tmp_path, topology, "root_regressions_app", _ROOT_APP_MODULE, {"ROOT_STATIC_DIR": str(static_dir)}
    ) as run:
        port = run.port
        sync_status, sync_headers, sync_body, _ = http_request(port, "GET", "/sync", {"Origin": "https://root.example"})
        static = http_request(port, "GET", "/static/hello.txt")
        only_shadow = http_request(port, "GET", "/only-shadow")
        extra_document = http_request(port, "GET", "/.well-known/extra")
        publish = http_request(port, "GET", "/publish")
        late_document = http_request(port, "GET", "/.well-known/late")
        clash_document = http_request(port, "GET", "/.well-known/clash")
        sentinel_document = _await_body(port, "/.well-known/sentinel", b'{"doc":"sentinel-late"}')
        root_document = http_request(port, "GET", "/.well-known/root")
    stderr = (tmp_path / "stderr.log").read_text(encoding="utf-8")

    assert (sync_status, sync_body) == (200, b'{"ok":true}'), stderr
    assert sync_headers["x-handler"] == "sync", stderr
    assert "content-type" not in sync_headers, stderr
    assert sync_headers["access-control-allow-origin"] == "https://root.example", stderr
    assert (static[0], static[2]) == (200, b"hello static\n"), stderr
    assert (sentinel_document[0], sentinel_document[2]) == (200, b'{"doc":"sentinel-late"}'), stderr
    assert (root_document[0], root_document[2]) == (200, b'{"doc":"root"}'), stderr
    if topology == "shm":
        assert "x-answered-by" not in root_document[1], stderr
        assert late_document[1].get("x-answered-by") == "worker", stderr
        assert sentinel_document[1].get("x-answered-by") == "worker", stderr
    assert (only_shadow[0], only_shadow[2]) == (200, b"shadow"), stderr
    assert extra_document[0] == extra_status, stderr
    assert (publish[0], publish[2]) == (200, b"published"), stderr
    assert (late_document[0], late_document[2]) == (200, b'{"doc":"late"}'), stderr
    assert (clash_document[0], clash_document[2]) == (200, b'{"doc":"root-clash"}'), stderr
    if extra_status == 200:
        assert extra_document[2] == b'{"doc":"extra"}', stderr
    assert run.proc.returncode == 0, stderr
