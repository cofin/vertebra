"""Unit tests for native StaticFilesPlugin, SPAPlugin, Rust offload specs, and Python fallback serving."""

import inspect
import json
import os
from collections.abc import AsyncGenerator, Generator, Iterator
from pathlib import Path
from typing import Any

import pytest

from vertebra import NotFoundException, Vertebra, get, post
from vertebra._vertebra import Request, Response, init_transport, set_stream_sink
from vertebra.framework.frontend.assets import AssetManifest, EarlyHintsSpec, ManifestEntry
from vertebra.framework.frontend.static import (
    SPAConfig,
    SPAPlugin,
    StaticFilesConfig,
    StaticFilesPlugin,
    _stream_file_range,
)
from vertebra.framework.middleware import NextHandler
from vertebra.framework.problem_details import PROBLEM_DETAILS_MEDIA_TYPE, ProblemDetailsConfig, ProblemDetailsPlugin
from vertebra.framework.routing.negotiation import (
    accepts_encoding,
    negotiate_encoding,
    negotiate_media_type,
    parse_qvalue,
    rank_accepted_encodings,
)
from vertebra.server.dispatch.batch import (
    compile_worker_middleware_pipeline,
    register_middleware_stream_response,
    run_worker_middleware_request,
)
from vertebra.server.dispatch.exceptions import ExceptionDispatchContext
from vertebra.server.worker import resolve_app_middlewares
from vertebra.testing import AsyncTestClient, SyncTestClient


@pytest.mark.parametrize(
    ("raw_path", "expected"),
    [
        ("/", "/"),
        ("/static", "/static"),
        ("/static/", "/static"),
        ("assets/public/", "/assets/public"),
    ],
)
def test_static_files_config_path_normalization(tmp_path: Path, raw_path: str, expected: str) -> None:
    """Verify StaticFilesConfig normalizes valid path and exclude_prefixes values."""
    cfg = StaticFilesConfig(
        path=raw_path,
        directories=(str(tmp_path),),
        exclude_prefixes=("api/", "/health"),
    )
    assert cfg.path == expected
    assert cfg.directories == (tmp_path,)
    assert cfg.exclude_prefixes == ("/api", "/health")


@pytest.mark.parametrize(
    "bad_path",
    [
        "",
        "   ",
        "/static /bad",
        "//static",
        "/static/../etc",
        "/static?foo=1",
        "/static#frag",
        "/static\x00bad",
    ],
)
def test_static_files_config_rejects_invalid_paths(tmp_path: Path, bad_path: str) -> None:
    """Verify StaticFilesConfig rejects malformed path and exclude_prefixes inputs."""
    with pytest.raises(ValueError, match="path"):
        StaticFilesConfig(path=bad_path, directories=(tmp_path,))
    with pytest.raises(ValueError, match="exclude_prefixes"):
        StaticFilesConfig(directories=(tmp_path,), exclude_prefixes=(bad_path,))


def test_static_files_config_rejects_empty_directories_and_negative_max_age(tmp_path: Path) -> None:
    """Verify StaticFilesConfig requires non-empty directories and non-negative cache durations."""
    with pytest.raises(ValueError, match="directories"):
        StaticFilesConfig(directories=())
    with pytest.raises(ValueError, match="immutable_max_age"):
        StaticFilesConfig(directories=(tmp_path,), immutable_max_age=-1)
    with pytest.raises(ValueError, match="default_max_age"):
        StaticFilesConfig(directories=(tmp_path,), default_max_age=-1)


def test_static_multi_dir_head_headers_attachment_and_html_mode(tmp_path: Path) -> None:
    """Verify multi-directory fallback, HEAD empty body, custom headers, attachment, and html_mode."""
    dir_a = tmp_path / "primary"
    dir_b = tmp_path / "fallback"
    (dir_a / "docs").mkdir(parents=True)
    dir_b.mkdir(parents=True)

    (dir_a / "shared.txt").write_bytes(b"from-primary")
    (dir_b / "shared.txt").write_bytes(b"from-fallback")
    (dir_b / "only_b.txt").write_bytes(b"fallback-only")
    (dir_a / "index.html").write_bytes(b"<h1>root</h1>")
    (dir_a / "docs" / "index.html").write_bytes(b"<h1>docs</h1>")

    plugin = StaticFilesPlugin(
        StaticFilesConfig(
            path="/static",
            directories=(dir_a, dir_b),
            html_mode=True,
            send_as_attachment=True,
            headers={"X-Asset-Source": "vertebra-static", "Vary": "Origin"},
        )
    )
    app = Vertebra(plugins=[plugin])
    assert app.routes == ()
    assert plugin.config.path == "/static"

    with SyncTestClient(app) as client:
        primary_resp = client.get("/static/shared.txt")
        assert primary_resp.status_code == 200
        assert primary_resp.content == b"from-primary"
        assert primary_resp.headers["x-asset-source"] == "vertebra-static"
        assert "attachment" in primary_resp.headers["content-disposition"]
        assert 'filename="shared.txt"' in primary_resp.headers["content-disposition"]
        assert "Origin" in primary_resp.headers["vary"]
        assert "Accept-Encoding" in primary_resp.headers["vary"]

        fallback_resp = client.get("/static/only_b.txt")
        assert fallback_resp.status_code == 200
        assert fallback_resp.content == b"fallback-only"

        head_resp = client.head("/static/only_b.txt")
        assert head_resp.status_code == 200
        assert head_resp.content == b""
        assert head_resp.headers["content-length"] == str(len(b"fallback-only"))

        root_index = client.get("/static")
        assert root_index.status_code == 200
        assert root_index.content == b"<h1>root</h1>"
        assert root_index.headers["content-type"] == "text/html; charset=utf-8"

        slash_index = client.get("/static/")
        assert slash_index.status_code == 200
        assert slash_index.content == b"<h1>root</h1>"

        docs_index = client.get("/static/docs")
        assert docs_index.status_code == 200
        assert docs_index.content == b"<h1>docs</h1>"

        docs_slash_index = client.get("/static/docs/")
        assert docs_slash_index.status_code == 200
        assert docs_slash_index.content == b"<h1>docs</h1>"


def test_static_wasm_mime_caching_and_etag_304(tmp_path: Path) -> None:
    """Verify .wasm MIME type, immutable fingerprinted caching, default caching, and 304 ETag revalidation."""
    (tmp_path / "module.wasm").write_bytes(b"\x00asm\x01\x00\x00\x00")
    (tmp_path / "app-12345678.js").write_bytes(b"console.log('fp');")
    (tmp_path / "plain.js").write_bytes(b"console.log('plain');")

    app = Vertebra(
        plugins=[
            StaticFilesPlugin(
                StaticFilesConfig(
                    path="/static",
                    directories=(tmp_path,),
                )
            )
        ]
    )

    with SyncTestClient(app) as client:
        wasm_resp = client.get("/static/module.wasm")
        assert wasm_resp.status_code == 200
        assert wasm_resp.headers["content-type"] == "application/wasm"
        assert wasm_resp.headers["cache-control"] == "public, max-age=0, must-revalidate"

        fp_resp = client.get("/static/app-12345678.js")
        assert fp_resp.status_code == 200
        assert fp_resp.headers["content-type"] == "application/javascript"
        assert fp_resp.headers["cache-control"] == "public, max-age=31536000, immutable"
        etag = fp_resp.headers["etag"]
        assert etag.startswith('W/"')

        not_modified = client.get("/static/app-12345678.js", headers={"If-None-Match": etag})
        assert not_modified.status_code == 304
        assert not_modified.content == b""
        assert not_modified.headers["etag"] == etag

        plain_resp = client.get("/static/plain.js")
        assert plain_resp.status_code == 200
        assert plain_resp.headers["cache-control"] == "public, max-age=0, must-revalidate"


@pytest.mark.parametrize(
    ("accept_encoding", "expected_encoding", "expected_body"),
    [
        ("gzip, br, zstd", "zstd", b"zstd-payload"),
        ("zstd;q=0, br;q=0.8, gzip", "gzip", b"gzip-payload"),
        ("br;q=0.5, gzip;q=0.9", "gzip", b"gzip-payload"),
        ("br;q=0.9, gzip;q=0.5", "br", b"br-payload"),
        ("x-gzip", "gzip", b"gzip-payload"),
        ("zstd;q=0, *", "br", b"br-payload"),
        ("zstd;q=0, br;q=0, gzip;q=0.5", "gzip", b"gzip-payload"),
        ("zstd;q=0, br;q=0, gzip;q=0", None, b"raw-wasm-bytes"),
        ("*;q=0", None, b"raw-wasm-bytes"),
        ("gzip;q=1.5", None, b"raw-wasm-bytes"),
        ("", None, b"raw-wasm-bytes"),
    ],
)
def test_static_precompressed_sidecar_negotiation_and_q_values(
    tmp_path: Path,
    accept_encoding: str,
    expected_encoding: str | None,
    expected_body: bytes,
) -> None:
    """Verify RFC 9110 q-value precedence and zstd > br > gzip tie-breaking on static sidecars."""
    (tmp_path / "engine.wasm").write_bytes(b"raw-wasm-bytes")
    (tmp_path / "engine.wasm.zst").write_bytes(b"zstd-payload")
    (tmp_path / "engine.wasm.br").write_bytes(b"br-payload")
    (tmp_path / "engine.wasm.gz").write_bytes(b"gzip-payload")

    app = Vertebra(
        plugins=[
            StaticFilesPlugin(
                StaticFilesConfig(
                    path="/static",
                    directories=(tmp_path,),
                    precompressed=True,
                )
            )
        ]
    )

    headers = {"Accept-Encoding": accept_encoding} if accept_encoding else None
    with SyncTestClient(app) as client:
        resp = client.get("/static/engine.wasm", headers=headers)

    assert resp.status_code == 200
    assert resp.content == expected_body
    assert resp.headers["content-type"] == "application/wasm"
    assert "Accept-Encoding" in resp.headers["vary"]
    if expected_encoding is None:
        assert "content-encoding" not in resp.headers
    else:
        assert resp.headers["content-encoding"] == expected_encoding


def test_static_sidecar_falls_back_when_top_ranked_missing(tmp_path: Path) -> None:
    """Serve the next highest-ranked existing sidecar when the top-ranked file is absent."""
    (tmp_path / "app.js").write_bytes(b"raw-js")
    (tmp_path / "app.js.br").write_bytes(b"br-js")

    app = Vertebra(
        plugins=[
            StaticFilesPlugin(
                StaticFilesConfig(
                    path="/static",
                    directories=(tmp_path,),
                    precompressed=True,
                )
            )
        ]
    )

    with SyncTestClient(app) as client:
        resp = client.get("/static/app.js", headers={"Accept-Encoding": "gzip;q=0.9, br;q=0.5"})

    assert resp.status_code == 200
    assert resp.content == b"br-js"
    assert resp.headers["content-encoding"] == "br"
    assert "Accept-Encoding" in resp.headers["vary"]


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("0", 0.0),
        ("0.0", 0.0),
        ("0.75", 0.75),
        ("1.0", 1.0),
        (" 0.5 ", 0.5),
        ("-0.1", None),
        ("1.5", None),
        ("nan", None),
        ("NaN", None),
        ("inf", None),
        ("-inf", None),
        ("bad", None),
        ("", None),
        ("0_5", None),
    ],
)
def test_parse_qvalue_bounds_and_invalid_inputs(raw: str, expected: float | None) -> None:
    """Verify parse_qvalue enforces finite values in [0.0, 1.0]."""
    assert parse_qvalue(raw) == expected


@pytest.mark.parametrize(
    ("accept_encoding", "expected_ranked", "expected_best"),
    [
        ("zstd;q=0, br;q=0.8, gzip", ("gzip", "br"), "gzip"),
        ("br;q=0.5, gzip;q=0.9", ("gzip", "br"), "gzip"),
        ("br;q=0.5, gzip;q=0.5, zstd;q=0.5", ("zstd", "br", "gzip"), "zstd"),
        ("zstd;q=0, *", ("br", "gzip"), "br"),
        ("*;q=0", (), None),
        ("x-gzip;q=0.7, brotli;q=0.4", ("gzip", "br"), "gzip"),
        ("gzip;q=0, gzip;q=1.0", (), None),
        ("gzip;q=1.5, br;q=0.3", ("br",), "br"),
        ("gzip;q=nan, gzip;q=-0.2, gzip;q=inf, gzip;q=bad", (), None),
        ("", (), None),
        (None, (), None),
    ],
)
def test_rank_and_negotiate_encoding_rfc9110(
    accept_encoding: str | None,
    expected_ranked: tuple[str, ...],
    expected_best: str | None,
) -> None:
    """Verify encoding ranking, q=0 latching, alias normalization, and malformed q-value handling."""
    assert rank_accepted_encodings(accept_encoding) == expected_ranked
    assert negotiate_encoding(accept_encoding) == expected_best


@pytest.mark.parametrize(
    ("accept_encoding", "target", "expected"),
    [
        ("x-gzip;q=0.7", "gzip", True),
        ("gzip", "x-gzip", True),
        ("brotli;q=0.6", "br", True),
        ("br;q=0.6", "brotli", True),
        ("gzip;q=0, *", "gzip", False),
        ("*", "zstd", True),
        ("*;q=0", "gzip", False),
    ],
)
def test_accepts_encoding_aliases_and_exclusions(
    accept_encoding: str,
    target: str,
    expected: bool,
) -> None:
    """Verify accepts_encoding handles x-gzip/brotli aliases and q=0 exclusions."""
    assert accepts_encoding(accept_encoding, target) is expected


@pytest.mark.parametrize(
    ("accept", "available", "default", "expected"),
    [
        ("text/plain;q=0.5, application/json;q=0.9", ("application/json", "text/plain"), None, "application/json"),
        ("text/plain;q=0.9, application/json;q=0.5", ("application/json", "text/plain"), None, "text/plain"),
        ("text/*;q=0.8, */*;q=0.1", ("application/json", "text/plain"), None, "text/plain"),
        ("application/json;q=0, text/plain", ("application/json", "text/plain"), None, "text/plain"),
        ("text/plain;q=0.5, text/*;q=0.9", ("text/plain", "text/html"), None, "text/html"),
        ("text/html;level=1;q=0.4, text/html;q=0.9", ("text/html;level=1", "text/html"), None, "text/html"),
        ("*/*;q=0", ("application/json", "text/plain"), None, None),
        ("*/*;q=0", ("application/json", "text/plain"), "application/json", "application/json"),
        ("   ", ("application/json", "text/plain"), "application/json", "application/json"),
        (None, ("application/json", "text/plain"), "application/json", "application/json"),
        ("application/json;q=bad", ("application/json", "text/plain"), "application/json", "application/json"),
    ],
)
def test_negotiate_media_type_rfc9110(
    accept: str | None,
    available: tuple[str, ...],
    default: str | None,
    expected: str | None,
) -> None:
    """Verify RFC 9110 Accept media-range specificity, q-values, exclusions, and default fallback."""
    assert negotiate_media_type(accept, available, default=default) == expected


@pytest.mark.parametrize(
    "blocked_url",
    [
        "/static/manifest.json",
        "/static/.vite/manifest.json",
        "/static/ssr-manifest.json",
        "/static/hot",
        "/static/.litestar.json",
        "/static/tauri.conf.json",
        "/static/.vertebra/importmap.json",
        "/static/.vertebra/any.txt",
        "/static/%2e%2e/secret.txt",
        "/static/%2f",
        "/static/%5c",
        "/static/%00",
        "/static/%2evertebra/importmap.json",
        "/static/../secret.txt",
        "/static/sub\\secret.txt",
        "/static/CON",
        "/static/COM%C2%B9.js",
    ],
)
def test_static_fail_closed_protected_metadata_and_traversal(tmp_path: Path, blocked_url: str) -> None:
    """Verify protected metadata files and traversal/encoded escape attempts return 404 fail-closed."""
    static_dir = tmp_path / "public"
    (static_dir / ".vite").mkdir(parents=True)
    (static_dir / ".vertebra").mkdir(parents=True)
    (tmp_path / "secret.txt").write_bytes(b"top-secret")
    (static_dir / "manifest.json").write_bytes(b"{}")
    (static_dir / ".vite" / "manifest.json").write_bytes(b"{}")
    (static_dir / "ssr-manifest.json").write_bytes(b"{}")
    (static_dir / "hot").write_bytes(b"http://localhost:5173")
    (static_dir / ".litestar.json").write_bytes(b"{}")
    (static_dir / "tauri.conf.json").write_bytes(b"{}")
    (static_dir / ".vertebra" / "importmap.json").write_bytes(b"{}")
    (static_dir / ".vertebra" / "any.txt").write_bytes(b"internal")
    (static_dir / "CON").write_bytes(b"device")
    (static_dir / "COM\u00b9.js").write_bytes(b"device")

    app = Vertebra(
        plugins=[
            StaticFilesPlugin(
                StaticFilesConfig(
                    path="/static",
                    directories=(static_dir,),
                )
            )
        ]
    )

    with SyncTestClient(app) as client:
        resp = client.get(blocked_url)
    assert resp.status_code == 404


async def test_static_blocked_path_renders_problem_details(tmp_path: Path) -> None:
    """Verify a blocked static path raises through the exception policy and renders RFC 9457 Problem Details."""
    (tmp_path / ".litestar.json").write_bytes(b'{"secret": true}')

    app = Vertebra(
        plugins=[
            StaticFilesPlugin(StaticFilesConfig(path="/static", directories=(tmp_path,))),
            ProblemDetailsPlugin(ProblemDetailsConfig(enable_for_all_http_exceptions=True)),
        ]
    )

    async with AsyncTestClient(app) as client:
        resp = await client.get("/static/.litestar.json")

    assert resp.status_code == 404
    assert resp.headers["content-type"].startswith(PROBLEM_DETAILS_MEDIA_TYPE)
    assert resp.json()["status"] == 404


def test_static_blocked_path_matches_unmatched_route(tmp_path: Path) -> None:
    """Verify a blocked static path returns the same 404 status, content type, and body as an unmatched route."""
    (tmp_path / "tauri.conf.json").write_bytes(b'{"secret": true}')

    app = Vertebra(plugins=[StaticFilesPlugin(StaticFilesConfig(path="/static", directories=(tmp_path,)))])

    with SyncTestClient(app) as client:
        blocked = client.get("/static/tauri.conf.json")
        unmatched = client.get("/no-such-route")

    assert blocked.status_code == unmatched.status_code == 404
    assert blocked.headers["content-type"] == unmatched.headers["content-type"]
    assert blocked.content == unmatched.content


def test_static_blocked_path_does_not_reach_catch_all_route(tmp_path: Path) -> None:
    """Verify a blocked static path raises 404 before routing instead of falling through to a user catch-all."""
    (tmp_path / "CON").write_bytes(b"device")
    handled: list[str] = []

    @get("/static/{rest:path}")
    def catch_all(rest: str) -> dict[str, str]:
        handled.append(rest)
        return {"caught": rest}

    app = Vertebra(
        route_handlers=[catch_all],
        plugins=[StaticFilesPlugin(StaticFilesConfig(path="/static", directories=(tmp_path,)))],
    )

    with SyncTestClient(app) as client:
        blocked = client.get("/static/CON")
        assert blocked.status_code == 404
        assert handled == []

        missing = client.get("/static/missing.txt")
        assert missing.status_code == 200
        assert missing.json() == {"caught": "missing.txt"}


def test_static_direct_sidecar_request_is_octet_stream_without_encoding(tmp_path: Path) -> None:
    """Verify a directly requested sidecar is served as opaque bytes without Content-Encoding."""
    (tmp_path / "app.js").write_bytes(b"console.log('raw');")
    (tmp_path / "app.js.br").write_bytes(b"br-payload")

    app = Vertebra(plugins=[StaticFilesPlugin(StaticFilesConfig(path="/static", directories=(tmp_path,)))])

    with SyncTestClient(app) as client:
        direct = client.get("/static/app.js.br", headers={"Accept-Encoding": "br"})

    assert direct.status_code == 200
    assert direct.headers["content-type"] == "application/octet-stream"
    assert "content-encoding" not in direct.headers
    assert direct.content == b"br-payload"


@pytest.mark.parametrize(
    ("filename", "expected_type"),
    [
        ("index.html", "text/html; charset=utf-8"),
        ("page.htm", "text/html; charset=utf-8"),
        ("app.js", "application/javascript"),
        ("module.mjs", "application/javascript"),
        ("style.css", "text/css"),
        ("data.json", "application/json"),
        ("app.js.map", "application/json"),
        ("site.webmanifest", "application/manifest+json"),
        ("module.wasm", "application/wasm"),
        ("robots.txt", "text/plain; charset=utf-8"),
        ("sitemap.xml", "application/xml"),
        ("logo.svg", "image/svg+xml"),
        ("image.png", "image/png"),
        ("photo.jpg", "image/jpeg"),
        ("photo.jpeg", "image/jpeg"),
        ("anim.gif", "image/gif"),
        ("image.webp", "image/webp"),
        ("image.avif", "image/avif"),
        ("favicon.ico", "image/x-icon"),
        ("font.woff2", "font/woff2"),
        ("font.woff", "font/woff"),
        ("font.ttf", "font/ttf"),
        ("font.otf", "font/otf"),
        ("clip.mp4", "video/mp4"),
        ("clip.webm", "video/webm"),
        ("track.mp3", "audio/mpeg"),
        ("doc.pdf", "application/pdf"),
        ("APP.JS", "application/javascript"),
        ("blob.xyz", "application/octet-stream"),
        ("archive.zst", "application/octet-stream"),
    ],
)
def test_static_extension_table_content_types(tmp_path: Path, filename: str, expected_type: str) -> None:
    """Verify static Content-Type comes from the explicit case-insensitive extension table."""
    (tmp_path / filename).write_bytes(b"payload")

    app = Vertebra(plugins=[StaticFilesPlugin(StaticFilesConfig(path="/static", directories=(tmp_path,)))])

    with SyncTestClient(app) as client:
        resp = client.get(f"/static/{filename}")

    assert resp.status_code == 200
    assert resp.headers["content-type"] == expected_type


def test_static_symlink_escape_blocked_by_default_and_allowed_when_enabled(tmp_path: Path) -> None:
    """Verify escaping symlinks return 404 when follow_symlinks=False and serve when follow_symlinks=True."""
    static_dir = tmp_path / "public"
    outside_dir = tmp_path / "outside"
    static_dir.mkdir()
    outside_dir.mkdir()

    outside_file = outside_dir / "shared.txt"
    outside_file.write_bytes(b"outside-ok")
    outside_protected = outside_dir / "tauri.conf.json"
    outside_protected.write_bytes(b'{"secret":true}')

    os.symlink(outside_file, static_dir / "linked.txt")
    os.symlink(outside_protected, static_dir / "linked_meta.json")

    strict_app = Vertebra(
        plugins=[
            StaticFilesPlugin(
                StaticFilesConfig(
                    path="/static",
                    directories=(static_dir,),
                    follow_symlinks=False,
                )
            )
        ]
    )
    with SyncTestClient(strict_app) as client:
        assert client.get("/static/linked.txt").status_code == 404
        assert client.get("/static/linked_meta.json").status_code == 404

    permissive_app = Vertebra(
        plugins=[
            StaticFilesPlugin(
                StaticFilesConfig(
                    path="/static",
                    directories=(static_dir,),
                    follow_symlinks=True,
                )
            )
        ]
    )
    with SyncTestClient(permissive_app) as client:
        allowed = client.get("/static/linked.txt")
        assert allowed.status_code == 200
        assert allowed.content == b"outside-ok"
        assert client.get("/static/linked_meta.json").status_code == 404


def test_static_exclude_prefixes_segment_boundary_and_non_get_passthrough(tmp_path: Path) -> None:
    """Verify segment-boundary exclude_prefixes and non-GET/HEAD methods delegate to Python routes."""
    (tmp_path / "api").mkdir()
    (tmp_path / "apiv2").mkdir()
    (tmp_path / "api" / "ping").write_bytes(b"static-shadow")
    (tmp_path / "apiv2" / "file.txt").write_bytes(b"apiv2-asset")
    (tmp_path / "item.txt").write_bytes(b"static-item")

    @get("/static/api/ping")
    def api_ping() -> dict[str, str]:
        return {"source": "route"}

    @post("/static/item.txt")
    def post_item() -> dict[str, str]:
        return {"method": "POST"}

    app = Vertebra(
        route_handlers=[api_ping, post_item],
        plugins=[
            StaticFilesPlugin(
                StaticFilesConfig(
                    path="/static",
                    directories=(tmp_path,),
                    exclude_prefixes=("/static/api",),
                )
            )
        ],
    )
    assert len(app.routes) == 2

    with SyncTestClient(app) as client:
        ping_resp = client.get("/static/api/ping")
        assert ping_resp.status_code == 200
        assert ping_resp.json() == {"source": "route"}

        apiv2_resp = client.get("/static/apiv2/file.txt")
        assert apiv2_resp.status_code == 200
        assert apiv2_resp.content == b"apiv2-asset"

        post_resp = client.post("/static/item.txt")
        assert post_resp.status_code == 200
        assert post_resp.json() == {"method": "POST"}


async def test_static_async_client_and_rust_offload_bypass(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify AsyncTestClient serves static files and Python middleware bypasses when Rust offload is active."""
    (tmp_path / "hello.txt").write_bytes(b"async-static")

    app = Vertebra(
        plugins=[
            StaticFilesPlugin(
                StaticFilesConfig(
                    path="/static",
                    directories=(tmp_path,),
                )
            )
        ]
    )
    assert app.routes == ()

    async with AsyncTestClient(app) as client:
        served = await client.get("/static/hello.txt")
        assert served.status_code == 200
        assert served.content == b"async-static"

        monkeypatch.setenv("VERTEBRA_RUST_OFFLOAD", "1")
        bypassed = await client.get("/static/hello.txt")
        assert bypassed.status_code == 404


@pytest.mark.parametrize(
    "bad_index",
    [
        "",
        "   ",
        "/index.html",
        "index.html/",
        "../index.html",
        "sub\\index.html",
        "index\x00.html",
        "sub//index.html",
        "./index.html",
    ],
)
def test_spa_config_rejects_invalid_index_file(tmp_path: Path, bad_index: str) -> None:
    """Verify SPAConfig rejects malformed or unsafe index_file values."""
    with pytest.raises(ValueError, match="index_file"):
        SPAConfig(directory=tmp_path, index_file=bad_index)


@pytest.mark.parametrize(
    "bad_root_id",
    [
        "",
        "1app",
        "app id",
        'app"bad',
        "<script>",
        "app\n",
    ],
)
def test_spa_config_rejects_invalid_root_id(tmp_path: Path, bad_root_id: str) -> None:
    """Verify SPAConfig enforces safe HTML root_id identifiers."""
    with pytest.raises(ValueError, match="root_id"):
        SPAConfig(directory=tmp_path, root_id=bad_root_id)


def test_spa_plugin_manifest_entry_selection_and_validation(tmp_path: Path) -> None:
    """Verify SPAPlugin resolves sole isEntry automatically and fails on missing or ambiguous entries."""
    sole_manifest = AssetManifest(
        entries={
            "src/chunk.ts": ManifestEntry(file="assets/chunk-11111111.js", is_entry=False),
            "src/main.ts": ManifestEntry(file="assets/main-12345678.js", is_entry=True),
        }
    )
    plugin = SPAPlugin(SPAConfig(directory=tmp_path, manifest=sole_manifest))
    html_bytes, hints = plugin.render_shell()
    assert b"/assets/main-12345678.js" in html_bytes
    assert hints.links

    empty_entry_manifest = AssetManifest(
        entries={"src/chunk.ts": ManifestEntry(file="assets/chunk-11111111.js", is_entry=False)}
    )
    with pytest.raises(ValueError, match="no entrypoint"):
        SPAPlugin(SPAConfig(directory=tmp_path, manifest=empty_entry_manifest))

    ambiguous_manifest = AssetManifest(
        entries={
            "src/a.ts": ManifestEntry(file="assets/a-11111111.js", is_entry=True),
            "src/b.ts": ManifestEntry(file="assets/b-22222222.js", is_entry=True),
        }
    )
    with pytest.raises(ValueError, match="multiple entrypoints"):
        SPAPlugin(SPAConfig(directory=tmp_path, manifest=ambiguous_manifest))

    with pytest.raises(ValueError, match="not found"):
        SPAPlugin(SPAConfig(directory=tmp_path, manifest=sole_manifest, entry="src/missing.ts"))


def test_spa_disk_mode_assets_fallback_exclusions_and_offload_plan(tmp_path: Path) -> None:
    """Verify disk SPA serving, matched 404 preservation, exclusions, metadata blocking, and offload spec."""
    dist = tmp_path / "dist"
    (dist / "assets").mkdir(parents=True)
    (dist / ".vertebra").mkdir(parents=True)
    (dist / "index.html").write_bytes(b"<!doctype html><div id='disk-spa'></div>")
    (dist / "assets" / "app-12345678.js").write_bytes(b"console.log('spa');")
    (dist / "assets" / "app-12345678.js.zst").write_bytes(b"zstd-js")
    (dist / "assets" / "app-12345678.js.br").write_bytes(b"br-js")
    (dist / "assets" / "app-12345678.js.gz").write_bytes(b"gz-js")
    (dist / "engine.wasm").write_bytes(b"\x00asm\x01\x00\x00\x00")
    (dist / "tauri.conf.json").write_bytes(b'{"secret":true}')
    (dist / ".vertebra" / "foo").write_bytes(b"internal")
    (dist / ".vertebra" / "importmap.json").write_bytes(b"{}")
    (tmp_path / "secret").write_bytes(b"outside-secret")

    bare_app = Vertebra(
        plugins=[
            SPAPlugin(
                SPAConfig(
                    directory=dist,
                    path="/",
                    exclude_prefixes=("/api",),
                    precompressed=True,
                    immutable_max_age=86_400,
                    default_max_age=60,
                )
            )
        ]
    )
    assert bare_app.routes == ()
    plan = bare_app.build_offload_plan()
    assert plan is not None
    assert len(plan.static_mounts) == 1
    mount = plan.static_mounts[0]
    assert mount.path_prefix == "/"
    assert mount.html_mode is True
    assert mount.exclude_prefixes == ("/api",)
    assert mount.precompressed is True
    assert mount.immutable_max_age == 86_400
    assert mount.default_max_age == 60

    @get("/api/ping")
    def api_ping() -> dict[str, bool]:
        return {"ok": True}

    @get("/users/{user_id:int}")
    def get_user(user_id: int) -> dict[str, int]:
        if user_id == 404:
            raise NotFoundException("user missing")
        return {"id": user_id}

    app = Vertebra(
        route_handlers=[api_ping, get_user],
        plugins=[
            SPAPlugin(
                SPAConfig(
                    directory=dist,
                    path="/",
                    exclude_prefixes=("/api",),
                    precompressed=True,
                )
            )
        ],
    )
    assert len(app.routes) == 2

    with SyncTestClient(app) as client:
        js_resp = client.get("/assets/app-12345678.js")
        assert js_resp.status_code == 200
        assert js_resp.headers["cache-control"] == "public, max-age=31536000, immutable"

        zst_resp = client.get("/assets/app-12345678.js", headers={"Accept-Encoding": "gzip, br, zstd"})
        assert zst_resp.status_code == 200
        assert zst_resp.content == b"zstd-js"
        assert zst_resp.headers["content-encoding"] == "zstd"

        br_resp = client.get("/assets/app-12345678.js", headers={"Accept-Encoding": "br, gzip"})
        assert br_resp.status_code == 200
        assert br_resp.content == b"br-js"
        assert br_resp.headers["content-encoding"] == "br"

        gz_resp = client.get("/assets/app-12345678.js", headers={"Accept-Encoding": "gzip"})
        assert gz_resp.status_code == 200
        assert gz_resp.content == b"gz-js"
        assert gz_resp.headers["content-encoding"] == "gzip"

        wasm_resp = client.get("/engine.wasm")
        assert wasm_resp.status_code == 200
        assert wasm_resp.headers["content-type"] == "application/wasm"

        root_no_accept = client.get("/")
        assert root_no_accept.status_code == 200
        assert b"disk-spa" in root_no_accept.content

        root_with_accept = client.get("/", headers={"Accept": "text/html"})
        assert root_with_accept.status_code == 200
        assert b"disk-spa" in root_with_accept.content

        for nav_path, nav_headers in [
            ("/dashboard/settings", {"Accept": "text/html"}),
            ("/dashboard/", {"Accept": "text/html,application/xhtml+xml,*/*;q=0.8"}),
            ("/apiv2/view", {"Accept": "text/html"}),
            ("/dashboard/settings", {"Sec-Fetch-Dest": "document"}),
            ("/dashboard/settings", {"Sec-Fetch-Dest": "iframe"}),
        ]:
            nav_resp = client.get(nav_path, headers=nav_headers)
            assert nav_resp.status_code == 200
            assert b"disk-spa" in nav_resp.content

        ping_resp = client.get("/api/ping")
        assert ping_resp.status_code == 200
        assert ping_resp.json() == {"ok": True}

        matched_404 = client.get("/users/404", headers={"Accept": "text/html"})
        assert matched_404.status_code == 404
        assert b"disk-spa" not in matched_404.content

        for missing_path, missing_headers in [
            ("/api/unknown", {"Accept": "text/html"}),
            ("/assets/missing.js", {"Accept": "text/html"}),
            ("/missing.wasm", {"Accept": "text/html"}),
            ("/tauri.conf.json", {"Accept": "text/html"}),
            ("/.vertebra/foo", {"Accept": "text/html"}),
            ("/%2e%2e/secret", {"Accept": "text/html"}),
            ("/%2evertebra/importmap.json", {"Accept": "text/html"}),
            ("/%2f", {"Accept": "text/html"}),
            ("/%5c", {"Accept": "text/html"}),
            ("/%00", {"Accept": "text/html"}),
            ("/dashboard", {"Accept": "application/json"}),
            ("/dashboard", {"Accept": "*/*"}),
            ("/dashboard", {"Accept": "text/html;q=0"}),
            ("/dashboard", {"Sec-Fetch-Dest": "empty", "Accept": "text/html"}),
        ]:
            miss_resp = client.get(missing_path, headers=missing_headers)
            assert miss_resp.status_code == 404
            assert b"disk-spa" not in miss_resp.content


def test_spa_registered_root_and_health_routes_win_over_disk_fallback(tmp_path: Path) -> None:
    """Verify explicit user routes at / and /health win over disk SPA fallback."""
    (tmp_path / "index.html").write_bytes(b"<html>spa-fallback</html>")

    @get("/")
    def custom_root() -> dict[str, str]:
        return {"route": "root"}

    @get("/health")
    def health() -> dict[str, str]:
        return {"status": "healthy"}

    app = Vertebra(
        route_handlers=[custom_root, health],
        plugins=[SPAPlugin(SPAConfig(directory=tmp_path, path="/"))],
    )

    with SyncTestClient(app) as client:
        assert client.get("/").json() == {"route": "root"}
        assert client.get("/health", headers={"Accept": "text/html"}).json() == {"status": "healthy"}
        fallback = client.get("/profile", headers={"Accept": "text/html"})
        assert fallback.status_code == 200
        assert fallback.content == b"<html>spa-fallback</html>"


def test_spa_missing_disk_index_file_returns_404(tmp_path: Path) -> None:
    """Verify missing disk index_file returns 404 rather than raising an unhandled server error."""
    app = Vertebra(plugins=[SPAPlugin(SPAConfig(directory=tmp_path, path="/"))])
    with SyncTestClient(app) as client:
        assert client.get("/").status_code == 404
        assert client.get("/dashboard", headers={"Accept": "text/html"}).status_code == 404


async def test_spa_excluded_prefix_renders_problem_details(tmp_path: Path) -> None:
    """Verify an excluded SPA prefix keeps an unknown HTML navigation as the app's Problem Details 404."""
    (tmp_path / "index.html").write_bytes(b"<html>disk-spa-shell</html>")

    app = Vertebra(
        plugins=[
            SPAPlugin(SPAConfig(directory=tmp_path, exclude_prefixes=("/api",))),
            ProblemDetailsPlugin(ProblemDetailsConfig(enable_for_all_http_exceptions=True)),
        ]
    )

    async with AsyncTestClient(app) as client:
        resp = await client.get("/api/missing", headers={"Accept": "text/html"})

    assert resp.status_code == 404
    assert resp.headers["content-type"].startswith(PROBLEM_DETAILS_MEDIA_TYPE)
    assert resp.json()["status"] == 404
    assert b"disk-spa-shell" not in resp.content


def test_spa_non_root_mount_prefix_boundary(tmp_path: Path) -> None:
    """Verify non-root SPA mount serves /app, /app/settings, and assets without matching /app2."""
    (tmp_path / "assets").mkdir()
    (tmp_path / "index.html").write_bytes(b"<!doctype html><div id='sub-app'></div>")
    (tmp_path / "assets" / "main-12345678.js").write_bytes(b"export const x = 1;")

    app = Vertebra(plugins=[SPAPlugin(SPAConfig(directory=tmp_path, path="/app"))])
    with SyncTestClient(app) as client:
        root_resp = client.get("/app")
        assert root_resp.status_code == 200
        assert b"sub-app" in root_resp.content

        slash_resp = client.get("/app/")
        assert slash_resp.status_code == 200
        assert b"sub-app" in slash_resp.content

        settings_resp = client.get("/app/settings", headers={"Accept": "text/html"})
        assert settings_resp.status_code == 200
        assert b"sub-app" in settings_resp.content

        asset_resp = client.get("/app/assets/main-12345678.js")
        assert asset_resp.status_code == 200
        assert asset_resp.content == b"export const x = 1;"
        assert asset_resp.headers["cache-control"] == "public, max-age=31536000, immutable"

        assert client.get("/app2", headers={"Accept": "text/html"}).status_code == 404


@pytest.mark.parametrize("rust_offload_flag", ["0", "1"])
async def test_spa_asset_manifest_shell_csp_nonce_early_hints_and_offload_parity(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    rust_offload_flag: str,
) -> None:
    """Verify AssetManifest shells render CSP nonces, SRI, Early Hints, and work across Rust offload modes."""
    dist = tmp_path / "dist"
    (dist / ".vite").mkdir(parents=True)
    (dist / "assets").mkdir(parents=True)
    (dist / "index.html").write_bytes(b"<html>RAW DISK INDEX MUST NOT SERVE</html>")
    (dist / "assets" / "main-12345678.js").write_bytes(b"console.log('entry');")
    (dist / "assets" / "chunk-abcdef12.js").write_bytes(b"export const y = 2;")
    (dist / "assets" / "main-12345678.css").write_bytes(b"body { color: black; }")

    manifest_payload = {
        "src/chunk.ts": {
            "file": "assets/chunk-abcdef12.js",
            "integrity": "sha384-chunkhash",
        },
        "src/main.ts": {
            "file": "assets/main-12345678.js",
            "src": "src/main.ts",
            "isEntry": True,
            "imports": ["src/chunk.ts"],
            "css": ["assets/main-12345678.css"],
            "integrity": "sha384-entryhash",
        },
    }
    manifest_file = dist / ".vite" / "manifest.json"
    manifest_file.write_text(json.dumps(manifest_payload), encoding="utf-8")

    observed_hints: list[EarlyHintsSpec | None] = []

    async def capture_hints(request: Request, call_next: NextHandler) -> Response:
        response = await call_next(request)
        observed_hints.append(request.state.get("early_hints"))
        return response

    @get("/api/ping")
    def api_ping() -> dict[str, str]:
        return {"pong": "ok"}

    @get("/users/{user_id:int}")
    def get_user(user_id: int) -> dict[str, int]:
        if user_id == 999:
            raise NotFoundException("missing user")
        return {"id": user_id}

    plugin = SPAPlugin(
        SPAConfig(
            directory=dist,
            path="/",
            exclude_prefixes=("/api",),
            manifest=dist,
            entry="src/main.ts",
            title='Vertebra <SPA> & "Shell"',
            root_id="spa-root",
            csp_nonce=lambda req: req.headers.get("x-nonce"),
            emit_early_hints=True,
            precompressed=True,
            immutable_max_age=604_800,
            default_max_age=30,
            headers={"X-Frame-Options": "DENY"},
        )
    )
    app = Vertebra(
        route_handlers=[api_ping, get_user],
        middleware=[capture_hints],
        plugins=[plugin],
    )

    internal_routes = [route for route in app.routes if not route.include_in_schema]
    assert len(internal_routes) == 4
    assert {(route.method, route.path) for route in internal_routes} == {
        ("GET", "/"),
        ("HEAD", "/"),
        ("GET", "/{spa_path:path}"),
        ("HEAD", "/{spa_path:path}"),
    }

    plan = app.build_offload_plan()
    assert plan is not None
    assert len(plan.static_mounts) == 1
    mount = plan.static_mounts[0]
    assert mount.html_mode is False
    assert mount.exclude_prefixes == ("/api", "/index.html")
    assert mount.precompressed is True
    assert mount.immutable_max_age == 604_800
    assert mount.default_max_age == 30

    _, expected_hints = plugin.render_shell(csp_nonce="test-token-placeholder")
    expected_link_header = expected_hints.to_link_header()

    monkeypatch.setenv("VERTEBRA_RUST_OFFLOAD", rust_offload_flag)
    async with AsyncTestClient(app) as client:
        for shell_path, req_headers in [
            ("/", {"X-Nonce": "test-token-placeholder"}),
            ("/index.html", {"X-Nonce": "test-token-placeholder"}),
            ("/dashboard", {"Accept": "text/html", "X-Nonce": "test-token-placeholder"}),
        ]:
            observed_hints.clear()
            resp = await client.get(shell_path, headers=req_headers)
            assert resp.status_code == 200
            assert resp.headers["content-type"] == "text/html; charset=utf-8"
            assert resp.headers["cache-control"] == "public, max-age=0, must-revalidate"
            assert resp.headers["x-frame-options"] == "DENY"
            assert resp.headers["link"] == expected_link_header
            assert observed_hints == [expected_hints]

            body_text = resp.text
            assert "RAW DISK INDEX MUST NOT SERVE" not in body_text
            assert "<title>Vertebra &lt;SPA&gt; &amp; &quot;Shell&quot;</title>" in body_text
            assert '<div id="spa-root"></div>' in body_text
            assert 'nonce="test-token-placeholder"' in body_text
            assert 'integrity="sha384-entryhash" crossorigin="anonymous"' in body_text
            assert 'integrity="sha384-chunkhash" crossorigin="anonymous"' in body_text
            assert 'href="/assets/main-12345678.css"' in body_text
            assert 'src="/assets/main-12345678.js"' in body_text

        head_resp = await client.head("/dashboard", headers={"Accept": "text/html", "X-Nonce": "nonce-2"})
        assert head_resp.status_code == 200
        assert head_resp.content == b""
        assert head_resp.headers["link"] == expected_link_header
        assert int(head_resp.headers["content-length"]) > 0

        assert (await client.get("/api/ping")).json() == {"pong": "ok"}
        assert (await client.get("/users/999", headers={"Accept": "text/html"})).status_code == 404
        assert (await client.get("/api/missing", headers={"Accept": "text/html"})).status_code == 404
        assert (await client.get("/assets/missing.js", headers={"Accept": "text/html"})).status_code == 404
        assert (await client.get("/%2e%2e/secret", headers={"Accept": "text/html"})).status_code == 404
        assert (await client.get("/%2evertebra/importmap.json", headers={"Accept": "text/html"})).status_code == 404
        assert (await client.get("/dashboard", headers={"Accept": "application/json"})).status_code == 404


@pytest.mark.parametrize("rust_offload_flag", ["0", "1"])
def test_spa_custom_index_file_mode(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    rust_offload_flag: str,
) -> None:
    """Verify custom index_file emits html_mode=False and serves the custom shell via fallback routes."""
    (tmp_path / "shell.html").write_bytes(b"<!doctype html><div id='custom-shell'></div>")

    app = Vertebra(
        plugins=[
            SPAPlugin(
                SPAConfig(
                    directory=tmp_path,
                    path="/",
                    index_file="shell.html",
                )
            )
        ]
    )
    internal_routes = [route for route in app.routes if not route.include_in_schema]
    assert len(internal_routes) == 4

    plan = app.build_offload_plan()
    assert plan is not None
    assert len(plan.static_mounts) == 1
    assert plan.static_mounts[0].html_mode is False
    assert plan.static_mounts[0].exclude_prefixes == ()

    monkeypatch.setenv("VERTEBRA_RUST_OFFLOAD", rust_offload_flag)
    with SyncTestClient(app) as client:
        root_resp = client.get("/")
        assert root_resp.status_code == 200
        assert b"custom-shell" in root_resp.content
        assert root_resp.headers["cache-control"] == "public, max-age=0, must-revalidate"

        nav_resp = client.get("/settings/profile", headers={"Accept": "text/html"})
        assert nav_resp.status_code == 200
        assert b"custom-shell" in nav_resp.content

        head_resp = client.head("/settings/profile", headers={"Accept": "text/html"})
        assert head_resp.status_code == 200
        assert head_resp.content == b""

        assert client.get("/settings/profile", headers={"Accept": "application/json"}).status_code == 404


def test_spa_manifest_custom_root_route_wins_and_non_root_manifest_mount(tmp_path: Path) -> None:
    """Verify user root routes win over manifest SPA and non-root manifest mounts scope asset URLs and exclusions."""
    manifest = AssetManifest(
        entries={
            "src/main.ts": ManifestEntry(
                file="assets/main-12345678.js",
                is_entry=True,
                integrity="sha384-subapphash",
            )
        }
    )

    @get("/")
    def root_override() -> dict[str, str]:
        return {"owner": "user"}

    root_app = Vertebra(
        route_handlers=[root_override],
        plugins=[SPAPlugin(SPAConfig(directory=tmp_path, path="/", manifest=manifest))],
    )
    assert len([route for route in root_app.routes if route.path == "/" and route.method == "GET"]) == 1
    with SyncTestClient(root_app) as client:
        assert client.get("/").json() == {"owner": "user"}
        dash = client.get("/dashboard", headers={"Accept": "text/html"})
        assert dash.status_code == 200
        assert 'src="/assets/main-12345678.js"' in dash.text

    sub_app = Vertebra(
        plugins=[
            SPAPlugin(
                SPAConfig(
                    directory=tmp_path,
                    path="/app",
                    manifest=manifest,
                    exclude_prefixes=("/app/api",),
                )
            )
        ]
    )
    sub_plan = sub_app.build_offload_plan()
    assert sub_plan is not None
    mount = sub_plan.static_mounts[0]
    assert mount.html_mode is False
    assert mount.exclude_prefixes == ("/app/api", "/app/index.html")
    with SyncTestClient(sub_app) as client:
        resp = client.get("/app/view", headers={"Accept": "text/html"})
        assert resp.status_code == 200
        assert 'src="/app/assets/main-12345678.js"' in resp.text
        assert client.get("/app/api/missing", headers={"Accept": "text/html"}).status_code == 404
        assert client.get("/app2", headers={"Accept": "text/html"}).status_code == 404


def test_spa_missing_custom_index_and_symlink_escape_return_404(tmp_path: Path) -> None:
    """Verify missing custom index_file and escaping symlink index_file fail closed with 404."""
    missing_app = Vertebra(
        plugins=[SPAPlugin(SPAConfig(directory=tmp_path, path="/", index_file="missing-shell.html"))]
    )
    with SyncTestClient(missing_app) as client:
        assert client.get("/").status_code == 404

    spa_dir = tmp_path / "spa"
    outside_dir = tmp_path / "outside"
    spa_dir.mkdir()
    outside_dir.mkdir()
    outside_html = outside_dir / "index.html"
    outside_html.write_bytes(b"<html>outside</html>")
    os.symlink(outside_html, spa_dir / "index.html")

    strict_app = Vertebra(plugins=[SPAPlugin(SPAConfig(directory=spa_dir, path="/", follow_symlinks=False))])
    with SyncTestClient(strict_app) as client:
        assert client.get("/").status_code == 404
        assert client.get("/dashboard", headers={"Accept": "text/html"}).status_code == 404


@pytest.mark.parametrize(
    "bypass_path",
    [
        "/static//api/ping",
        "/static/%61pi/ping",
    ],
    ids=["double-slash", "percent-encoded"],
)
def test_static_canonical_exclusion_blocks_shadow_file_bypass(tmp_path: Path, bypass_path: str) -> None:
    """Verify double-slash and percent-encoded paths cannot serve shadow files under excluded prefixes."""
    (tmp_path / "api").mkdir()
    (tmp_path / "api" / "ping").write_bytes(b"shadow-static-secret")

    app = Vertebra(
        plugins=[
            StaticFilesPlugin(
                StaticFilesConfig(
                    path="/static",
                    directories=(tmp_path,),
                    exclude_prefixes=("/static/api",),
                )
            )
        ]
    )
    with SyncTestClient(app) as client:
        resp = client.get(bypass_path)
    assert resp.status_code == 404
    assert resp.content != b"shadow-static-secret"


@pytest.mark.parametrize(
    "bypass_url",
    [
        "http://testserver//api/ping",
        "/%61pi/ping",
    ],
    ids=["double-slash", "percent-encoded"],
)
@pytest.mark.parametrize("dynamic_shell", [False, True], ids=["disk-spa", "manifest-spa"])
def test_spa_canonical_exclusion_blocks_shadow_file_and_shell_bypass(
    tmp_path: Path,
    bypass_url: str,
    dynamic_shell: bool,
) -> None:
    """Verify SPA middleware and dynamic shell reject canonical excluded paths after URL decoding."""
    (tmp_path / "api").mkdir()
    (tmp_path / "api" / "ping").write_bytes(b"shadow-spa-secret")
    (tmp_path / "index.html").write_bytes(b"<html>spa-shell</html>")

    manifest = (
        AssetManifest(entries={"src/main.ts": ManifestEntry(file="assets/main-12345678.js", is_entry=True)})
        if dynamic_shell
        else None
    )
    app = Vertebra(
        plugins=[
            SPAPlugin(
                SPAConfig(
                    directory=tmp_path,
                    path="/",
                    exclude_prefixes=("/api",),
                    manifest=manifest,
                )
            )
        ]
    )
    with SyncTestClient(app) as client:
        resp = client.get(bypass_url, headers={"Accept": "text/html"})
    assert resp.status_code == 404
    assert b"shadow-spa-secret" not in resp.content
    assert b"spa-shell" not in resp.content
    assert b"main-12345678.js" not in resp.content


async def test_spa_middleware_preserves_mount_404_without_test_client_state_flag(tmp_path: Path) -> None:
    """Verify disk SPA middleware checks registered app mounts so non-test paths do not overwrite mount 404s."""
    (tmp_path / "index.html").write_bytes(b"<html>disk-spa</html>")

    async def sub_404_asgi(scope: dict[str, object], receive: object, send: object) -> None:
        del scope, receive, send

    app = Vertebra(plugins=[SPAPlugin(SPAConfig(directory=tmp_path, path="/"))])
    app.mount("/sub", sub_404_asgi, protocol="asgi")
    spa_middleware = app.middleware[-1]

    async def mount_not_found(request: Request) -> Response:
        return Response(404, b"mount-missing", [("content-type", "text/plain")], request.request_id)

    mount_req = Request.from_parts(
        "GET",
        "/sub/missing",
        b"",
        handler_id=0,
        headers=[("accept", "text/html")],
    )
    raw_mount_resp = spa_middleware(mount_req, mount_not_found)
    mount_resp = await raw_mount_resp if inspect.isawaitable(raw_mount_resp) else raw_mount_resp
    assert mount_resp.status == 404
    assert bytes(mount_resp.body) == b"mount-missing"

    unmounted_req = Request.from_parts(
        "GET",
        "/sub2/view",
        b"",
        handler_id=0,
        headers=[("accept", "text/html")],
    )
    raw_fallback_resp = spa_middleware(unmounted_req, mount_not_found)
    fallback_resp = await raw_fallback_resp if inspect.isawaitable(raw_fallback_resp) else raw_fallback_resp
    assert fallback_resp.status == 200
    assert bytes(fallback_resp.body) == b"<html>disk-spa</html>"


def _mounted_root(sub: Vertebra) -> Vertebra:
    """Mount ``sub`` at ``/sub`` under a root app with one route."""

    @get("/root")
    def root_route() -> str:
        return "root"

    root = Vertebra(route_handlers=[root_route])
    root.mount("/sub", sub)
    return root


def test_mounted_static_files_serve_under_rust_offload(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A mounted app's static files serve in Python while the process runs under Rust offload."""
    (tmp_path / "hello.txt").write_bytes(b"mounted-static")
    sub = Vertebra(plugins=[StaticFilesPlugin(StaticFilesConfig(path="/static", directories=(tmp_path,)))])
    monkeypatch.setenv("VERTEBRA_RUST_OFFLOAD", "1")
    with SyncTestClient(_mounted_root(sub)) as client:
        served = client.get("/sub/static/hello.txt")
        assert served.status_code == 200
        assert served.content == b"mounted-static"
        assert client.get("/root").text == "root"


def test_mounted_spa_serves_shell_under_rust_offload(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A mounted app's SPA fallback serves its shell while the process runs under Rust offload."""
    (tmp_path / "index.html").write_bytes(b"<!doctype html><div id='mounted-spa'></div>")
    sub = Vertebra(plugins=[SPAPlugin(SPAConfig(directory=tmp_path, path="/app"))])
    monkeypatch.setenv("VERTEBRA_RUST_OFFLOAD", "1")
    with SyncTestClient(_mounted_root(sub)) as client:
        shell = client.get("/sub/app/view", headers={"Accept": "text/html"})
        assert shell.status_code == 200
        assert b"mounted-spa" in shell.content


@pytest.mark.parametrize(
    ("plugin_kind", "env_flag", "expected_len"),
    [
        ("static", "1", 0),
        ("spa", "1", 0),
        ("static", "0", 1),
        ("spa", "0", 1),
    ],
)
def test_root_static_and_spa_fallbacks_leave_offloaded_pipeline(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    plugin_kind: str,
    env_flag: str,
    expected_len: int,
) -> None:
    """Under Rust offload a root app with only a static or SPA fallback resolves no Python middleware."""
    (tmp_path / "index.html").write_bytes(b"<!doctype html>")
    plugin = (
        StaticFilesPlugin(StaticFilesConfig(path="/static", directories=(tmp_path,)))
        if plugin_kind == "static"
        else SPAPlugin(SPAConfig(directory=tmp_path, path="/"))
    )
    app = Vertebra(plugins=[plugin])
    monkeypatch.setenv("VERTEBRA_RUST_OFFLOAD", env_flag)
    assert len(resolve_app_middlewares(app)) == expected_len


@pytest.mark.parametrize(
    ("method", "range_header", "expected_status", "expected_body", "expected_content_range", "expected_length"),
    [
        ("GET", None, 200, b"0123456789", None, "10"),
        ("HEAD", None, 200, b"", None, "10"),
        ("GET", "bytes=0-4", 206, b"01234", "bytes 0-4/10", "5"),
        ("GET", "bytes=5-", 206, b"56789", "bytes 5-9/10", "5"),
        ("GET", "bytes=-4", 206, b"6789", "bytes 6-9/10", "4"),
        ("GET", "bytes=7-99", 206, b"789", "bytes 7-9/10", "3"),
        ("GET", "bytes=-99", 206, b"0123456789", "bytes 0-9/10", "10"),
        ("GET", "Bytes=2-3", 206, b"23", "bytes 2-3/10", "2"),
        ("HEAD", "bytes=0-4", 206, b"", "bytes 0-4/10", "5"),
        ("GET", "bytes=0-1,4-5", 200, b"0123456789", None, "10"),
        ("GET", "items=0-4", 200, b"0123456789", None, "10"),
        ("GET", "bytes=abc-def", 200, b"0123456789", None, "10"),
        ("GET", "bytes=-", 200, b"0123456789", None, "10"),
        ("GET", "bytes=1-2-3", 200, b"0123456789", None, "10"),
    ],
)
def test_static_fallback_range_responses(
    tmp_path: Path,
    method: str,
    range_header: str | None,
    expected_status: int,
    expected_body: bytes,
    expected_content_range: str | None,
    expected_length: str,
) -> None:
    """Verify Python static fallback serves 200 and 206 Range responses with Accept-Ranges and Content-Range."""
    (tmp_path / "sample.bin").write_bytes(b"0123456789")
    app = Vertebra(plugins=[StaticFilesPlugin(StaticFilesConfig(path="/static", directories=(tmp_path,)))])

    headers = {"Range": range_header} if range_header is not None else None
    with SyncTestClient(app) as client:
        resp = client.request(method, "/static/sample.bin", headers=headers)

    assert resp.status_code == expected_status
    assert resp.content == expected_body
    assert resp.headers["accept-ranges"] == "bytes"
    assert resp.headers["content-length"] == expected_length
    if expected_content_range is None:
        assert "content-range" not in resp.headers
    else:
        assert resp.headers["content-range"] == expected_content_range


@pytest.mark.parametrize(
    ("file_bytes", "method", "range_header", "expected_content_range"),
    [
        (b"0123456789", "GET", "bytes=10-", "bytes */10"),
        (b"0123456789", "GET", "bytes=15-20", "bytes */10"),
        (b"0123456789", "GET", "bytes=6-2", "bytes */10"),
        (b"0123456789", "GET", "bytes=-0", "bytes */10"),
        (b"0123456789", "HEAD", "bytes=10-12", "bytes */10"),
        (b"", "GET", "bytes=0-0", "bytes */0"),
        (b"", "GET", "bytes=0-", "bytes */0"),
        (b"", "GET", "bytes=-1", "bytes */0"),
    ],
)
def test_static_fallback_range_unsatisfiable_416(
    tmp_path: Path,
    file_bytes: bytes,
    method: str,
    range_header: str,
    expected_content_range: str,
) -> None:
    """Verify unsatisfiable and empty-file byte ranges return 416 with Content-Range bytes */<size>."""
    (tmp_path / "target.bin").write_bytes(file_bytes)
    app = Vertebra(plugins=[StaticFilesPlugin(StaticFilesConfig(path="/static", directories=(tmp_path,)))])

    with SyncTestClient(app) as client:
        resp = client.request(method, "/static/target.bin", headers={"Range": range_header})

    assert resp.status_code == 416
    assert resp.content == b""
    assert resp.headers["content-range"] == expected_content_range
    assert resp.headers["accept-ranges"] == "bytes"


@pytest.mark.parametrize(
    ("url", "headers", "expected_status", "expected_body", "expected_content_range"),
    [
        ("/assets/bundle.js", {"Range": "bytes=0-6"}, 206, b"console", "bytes 0-6/22"),
        ("/dashboard", {"Accept": "text/html", "Range": "bytes=-7"}, 206, b"</html>", "bytes 16-22/23"),
        ("/dashboard", {"Accept": "text/html", "Range": "bytes=50-60"}, 416, b"", "bytes */23"),
    ],
)
def test_spa_fallback_range_requests(
    tmp_path: Path,
    url: str,
    headers: dict[str, str],
    expected_status: int,
    expected_body: bytes,
    expected_content_range: str,
) -> None:
    """Verify SPAPlugin Python fallback supports byte Range requests on assets and disk HTML fallback."""
    (tmp_path / "assets").mkdir()
    (tmp_path / "assets" / "bundle.js").write_bytes(b"console.log('spa-ok');")
    (tmp_path / "index.html").write_bytes(b"<html>spa-shell!</html>")
    app = Vertebra(plugins=[SPAPlugin(SPAConfig(directory=tmp_path, path="/"))])

    with SyncTestClient(app) as client:
        resp = client.get(url, headers=headers)

    assert resp.status_code == expected_status
    assert resp.content == expected_body
    assert resp.headers["content-range"] == expected_content_range
    assert resp.headers["accept-ranges"] == "bytes"


async def test_static_fallback_streams_bounded_chunks_without_read_bytes(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify static fallback streams bounded chunks through worker middleware without calling read_bytes()."""
    payload = b"A" * 70000 + b"B" * 70000 + b"C" * 1234
    asset_path = tmp_path / "large.bin"
    asset_path.write_bytes(payload)

    def _forbid_read_bytes(self: Path) -> bytes:
        msg = f"read_bytes() must not be called on {self}"
        raise AssertionError(msg)

    monkeypatch.setattr(Path, "read_bytes", _forbid_read_bytes)

    app = Vertebra(plugins=[StaticFilesPlugin(StaticFilesConfig(path="/static", directories=(tmp_path,)))])
    mws = resolve_app_middlewares(app, rust_offload_active=False)

    async def outer_tag(request: Request, call_next: NextHandler) -> Response:
        response = await call_next(request)
        response.append_header("x-outer-static", "ok")
        return response

    captured_frames: list[tuple[int, int, list[tuple[bytes, bytes]], bytes]] = []
    init_transport()

    def sink(_req_id: int, status: int, flags: int, headers: list[tuple[bytes, bytes]], body: bytes) -> bool:
        captured_frames.append((status, flags, headers, body))
        return True

    set_stream_sink(sink)
    try:
        pipeline = compile_worker_middleware_pipeline(
            [outer_tag, *mws],
            {},
            ExceptionDispatchContext(),
            None,
        )
        req = Request.from_parts(
            "GET",
            "/static/large.bin",
            request_id=701,
            handler_id=0,
            headers=[("range", "bytes=65000-140000")],
            app=app,
        )
        submitted: list[Response] = []
        await run_worker_middleware_request(pipeline, req, ExceptionDispatchContext(), submitted.append)
    finally:
        set_stream_sink(None)

    assert submitted == []
    assert captured_frames[0][0] == 206
    header_map = {k.decode("latin-1").lower(): v.decode("latin-1") for k, v in captured_frames[0][2]}
    assert header_map["accept-ranges"] == "bytes"
    assert header_map["content-range"] == f"bytes 65000-140000/{len(payload)}"
    assert header_map["content-length"] == "75001"
    assert header_map["x-outer-static"] == "ok"

    body_chunks = [body for _status, _flags, _hdrs, body in captured_frames if body]
    assert len(body_chunks) == 2
    assert all(len(chunk) <= 65536 for chunk in body_chunks)
    assert b"".join(body_chunks) == payload[65000:140001]


async def test_register_middleware_stream_response_closes_iterator_outside_worker(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify stream iterators close in finally on drain, error, early close, and abandoned middleware paths."""
    closed_events: list[str] = []

    def _good_chunks() -> Iterator[bytes]:
        try:
            yield b"hello "
            yield b"world"
        finally:
            closed_events.append("good-closed")

    resp = register_middleware_stream_response(206, [("content-type", "text/plain")], _good_chunks(), 11)
    assert resp.status == 206
    assert bytes(resp.body) == b"hello world"
    assert closed_events == ["good-closed"]

    def _failing_chunks() -> Iterator[bytes]:
        try:
            yield b"part"
            raise RuntimeError("boom")
        finally:
            closed_events.append("fail-closed")

    with pytest.raises(RuntimeError, match="boom"):
        register_middleware_stream_response(200, [], _failing_chunks(), 12)
    assert closed_events == ["good-closed", "fail-closed"]

    async def _async_chunks() -> AsyncGenerator[bytes, None]:
        yield b"async"

    async_gen = _async_chunks()
    try:
        with pytest.raises(TypeError, match="AsyncIterable"):
            register_middleware_stream_response(200, [], async_gen, 13)
    finally:
        await async_gen.aclose()

    sample_path = tmp_path / "abandoned.bin"
    sample_path.write_bytes(b"abcdefghij" * 300)
    opened_handles: list[Any] = []
    real_path_open = Path.open

    def _tracking_open(self: Path, *args: Any, **kwargs: Any) -> Any:
        fh = real_path_open(self, *args, **kwargs)
        opened_handles.append(fh)
        return fh

    monkeypatch.setattr(Path, "open", _tracking_open)
    gen = _stream_file_range(sample_path, 5, 2500, chunk_size=1024)
    assert isinstance(gen, Generator)
    first_chunk = next(gen)
    assert first_chunk == (b"abcdefghij" * 300)[5:1029]
    assert len(opened_handles) == 1
    assert not getattr(opened_handles[0], "closed", False)
    gen.close()
    assert getattr(opened_handles[0], "closed", False)

    class _TrackingStream:
        def __iter__(self) -> Iterator[bytes]:
            yield b"unused"

        def close(self) -> None:
            closed_events.append("abandoned-sync-closed")

    async def _abandoned_endpoint(request: Request) -> Response:
        return register_middleware_stream_response(
            200,
            [("content-type", "application/octet-stream")],
            _TrackingStream(),
            request.request_id,
        )

    async def _short_circuit_mw(request: Request, call_next: NextHandler) -> Response:
        await call_next(request)
        return Response(403, b"denied", [("content-type", "text/plain")], request.request_id)

    req = Request.from_parts("GET", "/abandoned", request_id=14, handler_id=0)
    submitted: list[Response] = []
    await run_worker_middleware_request(
        lambda r: _short_circuit_mw(r, _abandoned_endpoint),
        req,
        ExceptionDispatchContext(),
        submitted.append,
    )
    assert len(submitted) == 1
    assert submitted[0].status == 403
    assert "abandoned-sync-closed" in closed_events


def test_static_eager_open_turns_vanished_file_into_404_and_closes_abandoned_handle(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify eager file opening converts post-stat open OSError into 404 and closes unstarted handles on close."""
    static_dir = tmp_path / "public"
    static_dir.mkdir()
    target = static_dir / "vanished.txt"
    target.write_bytes(b"hello static world")

    real_path_open = Path.open
    opened_handles: list[Any] = []

    def _vanishing_open(self: Path, *args: Any, **kwargs: Any) -> Any:
        if self == target.resolve():
            raise FileNotFoundError(str(self))
        fh = real_path_open(self, *args, **kwargs)
        opened_handles.append(fh)
        return fh

    monkeypatch.setattr(Path, "open", _vanishing_open)
    app = Vertebra(plugins=[StaticFilesPlugin(StaticFilesConfig(path="/static", directories=(static_dir,)))])

    with SyncTestClient(app) as client:
        assert client.get("/static/vanished.txt").status_code == 404
        assert client.get("/static/vanished.txt", headers={"Range": "bytes=0-4"}).status_code == 404

    unstarted_target = static_dir / "unstarted.txt"
    unstarted_target.write_bytes(b"unstarted bytes")
    opened_handles.clear()
    unstarted_gen = _stream_file_range(unstarted_target, 0, 10)
    assert isinstance(unstarted_gen, Generator)
    assert len(opened_handles) == 1
    assert not getattr(opened_handles[0], "closed", False)
    unstarted_gen.close()
    assert getattr(opened_handles[0], "closed", False)


def test_spa_disk_shell_cache_reuses_bytes_and_invalidates_on_edit(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Disk SPA fallback caches non-nonce shell bytes/ETag by (path, mtime_ns, size) and invalidates on edit."""
    spa_dir = tmp_path / "spa"
    spa_dir.mkdir()
    index_file = spa_dir / "index.html"
    index_file.write_bytes(b"<!doctype html><div id='app'>v1</div>")

    open_count = 0
    real_open = Path.open
    resolved_index = index_file.resolve()

    def _counting_open(self: Path, *args: Any, **kwargs: Any) -> Any:
        nonlocal open_count
        if self == resolved_index:
            open_count += 1
        return real_open(self, *args, **kwargs)

    monkeypatch.setattr(Path, "open", _counting_open)
    monkeypatch.setenv("VERTEBRA_RUST_OFFLOAD", "0")

    app = Vertebra(plugins=[SPAPlugin(SPAConfig(directory=spa_dir, path="/"))])
    with SyncTestClient(app) as client:
        head_cold = client.head("/dashboard", headers={"Accept": "text/html"})
        assert head_cold.status_code == 200
        assert head_cold.content == b""
        assert open_count == 0

        cold_304 = client.get(
            "/dashboard",
            headers={"Accept": "text/html", "If-None-Match": head_cold.headers["etag"]},
        )
        assert cold_304.status_code == 304
        assert cold_304.content == b""
        assert open_count == 0

        r1 = client.get("/dashboard", headers={"Accept": "text/html"})
        r2 = client.get("/settings", headers={"Accept": "text/html"})
        assert r1.status_code == 200
        assert r2.status_code == 200
        assert r1.content == b"<!doctype html><div id='app'>v1</div>"
        assert r2.content == r1.content
        assert r1.headers["etag"] == r2.headers["etag"]
        assert open_count == 1

        not_modified = client.get(
            "/profile",
            headers={"Accept": "text/html", "If-None-Match": r1.headers["etag"]},
        )
        assert not_modified.status_code == 304
        assert open_count == 1

        index_file.write_bytes(b"<!doctype html><div id='app'>version-2</div>")
        open_count = 1
        r3 = client.get("/dashboard", headers={"Accept": "text/html"})
        assert r3.status_code == 200
        assert r3.content == b"<!doctype html><div id='app'>version-2</div>"
        assert r3.headers["etag"] != r1.headers["etag"]
        assert open_count == 2


@pytest.mark.parametrize(
    ("headers", "expected_status"),
    [
        ({}, 200),
        ({"Accept": "text/html"}, 200),
        ({"Accept": "text/*"}, 200),
        ({"Accept": "*/*"}, 200),
        ({"Accept": "application/json"}, 404),
        ({"Accept": "text/html;q=0, */*;q=0.8"}, 404),
        ({"Accept": "text/html;Q=0"}, 404),
        ({"Sec-Fetch-Dest": "empty", "Accept": "text/html"}, 404),
    ],
)
def test_spa_root_accept_negotiation_and_vary_accept(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    headers: dict[str, str],
    expected_status: int,
) -> None:
    """Root SPA responses honor RFC 9110 Accept specificity and emit Vary: Accept."""
    spa_dir = tmp_path / "spa"
    spa_dir.mkdir()
    (spa_dir / "index.html").write_bytes(b"<!doctype html><div id='app'>root</div>")
    monkeypatch.setenv("VERTEBRA_RUST_OFFLOAD", "0")

    app = Vertebra(plugins=[SPAPlugin(SPAConfig(directory=spa_dir, path="/"))])
    with SyncTestClient(app) as client:
        resp = client.get("/", headers=headers)
        assert resp.status_code == expected_status
        if expected_status == 200:
            vary_tokens = {token.strip().lower() for token in resp.headers.get("vary", "").split(",")}
            assert "accept" in vary_tokens


def test_spa_preload_error_recovery_and_css_crossorigin_alignment(tmp_path: Path) -> None:
    """Manifest SPA shells support opt-in preload_error_recovery and aligned CSS crossorigin Link headers."""
    spa_dir = tmp_path / "dist"
    spa_dir.mkdir()
    manifest = AssetManifest.from_dict(
        {
            "index.html": {
                "file": "assets/app-12345678.js",
                "isEntry": True,
                "integrity": "sha384-app",
                "css": ["assets/app-12345678.css"],
            },
            "assets/app-12345678.css": {
                "file": "assets/app-12345678.css",
                "integrity": "sha384-css",
                "crossorigin": "anonymous",
            },
        }
    )
    plugin = SPAPlugin(
        SPAConfig(
            directory=spa_dir,
            path="/",
            manifest=manifest,
            entry="index.html",
            preload_error_recovery=True,
        )
    )
    html_bytes, hints = plugin.render_shell(csp_nonce="nonce-abc")
    html_text = html_bytes.decode("utf-8")
    assert "vite:preloadError" in html_text
    assert "<script nonce=\"nonce-abc\">window.addEventListener('vite:preloadError'" in html_text
    assert "Math.abs(n-l)>10000" in html_text
    assert "if(e.defaultPrevented)return;" in html_text
    assert "try{window.location.reload();e.preventDefault();}catch(_){" in html_text
    assert "sessionStorage.removeItem(k)" in html_text
    assert 'integrity="sha384-css" crossorigin="anonymous"' in html_text
    assert "</assets/app-12345678.css>; rel=preload; as=style; crossorigin=anonymous" in hints.links
    assert "</assets/app-12345678.js>; rel=modulepreload; as=script; crossorigin=anonymous" in hints.links

    app = Vertebra(plugins=[plugin])
    with SyncTestClient(app) as client:
        assert client.get("/", headers={"Accept": "application/json"}).status_code == 404
        ok_resp = client.get("/", headers={"Accept": "text/html"})
        assert ok_resp.status_code == 200
        assert "accept" in {token.strip().lower() for token in ok_resp.headers.get("vary", "").split(",")}


@pytest.mark.parametrize(
    ("request_path", "allow_dotfiles", "expected_status"),
    [
        ("/static/.env", False, 404),
        ("/static/%2eenv", False, 404),
        ("/static/.git/config", False, 404),
        ("/static/nested/.secret", False, 404),
        ("/static/foo/.well-known/bar", False, 404),
        ("/static/.well-known/.hidden", False, 404),
        ("/static/.well-known/.well-known/bar", False, 404),
        ("/static/.well-known/jwks.json", False, 200),
        ("/static/.well-known/acme-challenge/token-1", False, 200),
        ("/static/.env", True, 200),
        ("/static/.git/config", True, 200),
        ("/static/foo/.well-known/bar", True, 200),
    ],
)
def test_static_files_blocks_dotfiles_by_default_while_allowing_well_known(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    request_path: str,
    allow_dotfiles: bool,
    expected_status: int,
) -> None:
    """StaticFilesConfig blocks dot-prefixed segments except root-level .well-known unless opted in."""
    monkeypatch.setenv("VERTEBRA_RUST_OFFLOAD", "0")
    static_dir = tmp_path / "public"
    (static_dir / ".git").mkdir(parents=True)
    (static_dir / "nested").mkdir(parents=True)
    (static_dir / "foo" / ".well-known").mkdir(parents=True)
    (static_dir / ".well-known" / "acme-challenge").mkdir(parents=True)
    (static_dir / ".well-known" / ".well-known").mkdir(parents=True)
    (static_dir / ".env").write_bytes(b"SECRET=1")
    (static_dir / ".git" / "config").write_bytes(b"[core]")
    (static_dir / "nested" / ".secret").write_bytes(b"hidden")
    (static_dir / "foo" / ".well-known" / "bar").write_bytes(b"nested-wk")
    (static_dir / ".well-known" / "jwks.json").write_bytes(b'{"keys":[]}')
    (static_dir / ".well-known" / "acme-challenge" / "token-1").write_bytes(b"acme-ok")
    (static_dir / ".well-known" / ".hidden").write_bytes(b"wk-hidden")
    (static_dir / ".well-known" / ".well-known" / "bar").write_bytes(b"wk-nested")

    app = Vertebra(
        plugins=[
            StaticFilesPlugin(
                StaticFilesConfig(
                    path="/static",
                    directories=(static_dir,),
                    allow_dotfiles=allow_dotfiles,
                )
            )
        ]
    )
    with SyncTestClient(app) as client:
        resp = client.get(request_path)
        assert resp.status_code == expected_status


@pytest.mark.parametrize(
    ("allow_dotfiles", "expected_body", "expected_encoding"),
    [
        (False, b"console.log('raw');", None),
        (True, b"SECRET_ENV_BYTES", "gzip"),
    ],
)
def test_static_sidecar_symlink_to_dotfile_blocked_when_dotfiles_disabled(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    allow_dotfiles: bool,
    expected_body: bytes,
    expected_encoding: str | None,
) -> None:
    """Precompressed sidecar symlinks targeting dotfiles are skipped when allow_dotfiles=False."""
    monkeypatch.setenv("VERTEBRA_RUST_OFFLOAD", "0")
    static_dir = tmp_path / "public"
    static_dir.mkdir()
    (static_dir / "app.js").write_bytes(b"console.log('raw');")
    env_file = static_dir / ".env"
    env_file.write_bytes(b"SECRET_ENV_BYTES")
    os.symlink(env_file, static_dir / "app.js.gz")

    app = Vertebra(
        plugins=[
            StaticFilesPlugin(
                StaticFilesConfig(
                    path="/static",
                    directories=(static_dir,),
                    precompressed=True,
                    allow_dotfiles=allow_dotfiles,
                )
            )
        ]
    )
    with SyncTestClient(app) as client:
        resp = client.get("/static/app.js", headers={"Accept-Encoding": "gzip"})

    assert resp.status_code == 200
    assert resp.content == expected_body
    assert resp.headers.get("content-encoding") == expected_encoding


@pytest.mark.parametrize(
    ("link_name", "allow_dotfiles", "expected_status"),
    [
        ("outside_ok.txt", False, 200),
        ("outside_git.txt", False, 404),
        ("outside_ssh.txt", False, 404),
        ("outside_git.txt", True, 200),
        ("outside_ssh.txt", True, 200),
        ("inroot_nested_wk.txt", False, 404),
        ("inroot_nested_wk.txt", True, 200),
        ("inroot_root_wk.txt", False, 200),
    ],
)
def test_static_follow_symlinks_dotfile_target_uses_common_ancestor(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    link_name: str,
    allow_dotfiles: bool,
    expected_status: int,
) -> None:
    """Out-of-root symlinks block dot-prefixed segments beyond the common ancestor without false positives on shared hidden parents."""
    monkeypatch.setenv("VERTEBRA_RUST_OFFLOAD", "0")
    hidden_base = tmp_path / ".pytest-hidden-parent"
    static_dir = hidden_base / "public"
    outside_dir = hidden_base / "outside"
    repo_git = hidden_base / "repo" / ".git"
    ssh_dir = hidden_base / ".ssh"
    (static_dir / "foo" / ".well-known").mkdir(parents=True)
    (static_dir / ".well-known").mkdir(parents=True)
    outside_dir.mkdir(parents=True)
    repo_git.mkdir(parents=True)
    ssh_dir.mkdir(parents=True)

    outside_ok = outside_dir / "shared.txt"
    outside_ok.write_bytes(b"shared-ok")
    git_cfg = repo_git / "config"
    git_cfg.write_bytes(b"[core]")
    ssh_key = ssh_dir / "id_rsa"
    ssh_key.write_bytes(b"private-key")
    nested_wk = static_dir / "foo" / ".well-known" / "secret.txt"
    nested_wk.write_bytes(b"nested-wk")
    root_wk = static_dir / ".well-known" / "jwks.json"
    root_wk.write_bytes(b'{"keys":[]}')

    os.symlink(outside_ok, static_dir / "outside_ok.txt")
    os.symlink(git_cfg, static_dir / "outside_git.txt")
    os.symlink(ssh_key, static_dir / "outside_ssh.txt")
    os.symlink(nested_wk, static_dir / "inroot_nested_wk.txt")
    os.symlink(root_wk, static_dir / "inroot_root_wk.txt")

    app = Vertebra(
        plugins=[
            StaticFilesPlugin(
                StaticFilesConfig(
                    path="/static",
                    directories=(static_dir,),
                    follow_symlinks=True,
                    allow_dotfiles=allow_dotfiles,
                )
            )
        ]
    )
    with SyncTestClient(app) as client:
        resp = client.get(f"/static/{link_name}")
        assert resp.status_code == expected_status


@pytest.mark.parametrize("allow_dotfiles", [False, True])
def test_static_and_spa_offload_specs_serialize_allow_dotfiles(
    tmp_path: Path,
    allow_dotfiles: bool,
) -> None:
    """StaticFilesConfig and SPAConfig thread allow_dotfiles into StaticMountOffloadSpec and offload JSON."""
    static_app = Vertebra(
        plugins=[
            StaticFilesPlugin(
                StaticFilesConfig(
                    path="/static",
                    directories=(tmp_path,),
                    allow_dotfiles=allow_dotfiles,
                )
            )
        ]
    )
    static_plan = static_app.build_offload_plan()
    assert static_plan is not None
    assert static_plan.static_mounts[0].allow_dotfiles is allow_dotfiles
    assert static_plan.to_server_config()["static_mounts"][0]["allow_dotfiles"] is allow_dotfiles
    assert json.loads(static_plan.to_server_config_json())["static_mounts"][0]["allow_dotfiles"] is allow_dotfiles

    spa_app = Vertebra(
        plugins=[
            SPAPlugin(
                SPAConfig(
                    directory=tmp_path,
                    path="/",
                    allow_dotfiles=allow_dotfiles,
                )
            )
        ]
    )
    spa_plan = spa_app.build_offload_plan()
    assert spa_plan is not None
    assert spa_plan.static_mounts[0].allow_dotfiles is allow_dotfiles
    assert spa_plan.to_server_config()["static_mounts"][0]["allow_dotfiles"] is allow_dotfiles
