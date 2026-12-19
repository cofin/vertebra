"""Tests for BuildConfig and CodegenConfig project configuration loading."""

from pathlib import Path
from types import SimpleNamespace

import pytest

from vertebra.build.codegen.metadata import RouteCollector
from vertebra.build.codegen.plugin import CodegenConfig, CodegenPlugin
from vertebra.build.config import BuildConfig
from vertebra.framework.app import Vertebra
from vertebra.utils.serializers import decode_json


def _make_sample_app(*, with_csrf: bool = False) -> Vertebra:
    app = Vertebra()

    @app.get("/api/items")
    def list_items() -> list[str]:
        return []

    @app.get("/api/admin")
    def admin_panel() -> str:
        return "secret"

    @app.get("/health")
    def health() -> str:
        return "ok"

    if with_csrf:
        app.state["csrf_middleware"] = SimpleNamespace(
            config=SimpleNamespace(cookie_name="app_csrf", header_name="x-app-csrf")
        )
    return app


def test_codegen_config_underscore_and_hyphen_spellings_emit_identical_outputs(tmp_path: Path) -> None:
    """Both underscore and hyphenated TOML keys produce identical CodegenConfig and emitted files."""
    underscore_dir = tmp_path / "underscore"
    hyphen_dir = tmp_path / "hyphen"
    underscore_dir.mkdir()
    hyphen_dir.mkdir()

    (underscore_dir / "pyproject.toml").write_text(
        """
[tool.vertebra]
codegen = true
codegen_output = "gen"
codegen_targets = ["openapi", "protobuf"]
codegen_enable_typescript = true
codegen_enable_routes = true
codegen_enable_manifest = false
codegen_enable_zod = false
codegen_only_routes = ["/api/*"]
codegen_exclude_routes = ["*admin*"]
codegen_openapi_title = "Orders API"
codegen_openapi_version = "2.3.4"
codegen_protobuf_package = "vertebra"
codegen_protobuf_service = "OrdersService"
codegen_csrf_cookie_name = "custom_csrf"
codegen_csrf_header_name = "x-custom-csrf"
""".strip(),
        encoding="utf-8",
    )

    (hyphen_dir / "pyproject.toml").write_text(
        """
[tool.vertebra]
codegen = true
codegen-output = "gen"
codegen-targets = ["openapi", "protobuf"]
codegen-enable-typescript = true
codegen-enable-routes = true
codegen-enable-manifest = false
codegen-enable-zod = false
codegen-only-routes = ["/api/*"]
codegen-exclude-routes = ["*admin*"]
codegen-openapi-title = "Orders API"
codegen-openapi-version = "2.3.4"
codegen-protobuf-package = "vertebra"
codegen-protobuf-service = "OrdersService"
codegen-csrf-cookie-name = "custom_csrf"
codegen-csrf-header-name = "x-custom-csrf"
""".strip(),
        encoding="utf-8",
    )

    cfg_u = CodegenConfig.load(underscore_dir)
    cfg_h = CodegenConfig.load(hyphen_dir)

    assert cfg_u.enable_manifest is False
    assert cfg_u.enable_zod is False
    assert cfg_u.enable_openapi is True
    assert cfg_u.enable_protobuf is True
    assert cfg_u.protobuf_package == "vertebra"
    assert cfg_u.protobuf_service == "OrdersService"
    assert cfg_u.only_routes == ("/api/*",)
    assert cfg_u.exclude_routes == ("*admin*",)

    app = _make_sample_app()
    routes = RouteCollector().collect(app)
    written_u = CodegenPlugin(cfg_u).emit_all(routes, app=app)
    written_h = CodegenPlugin(cfg_h).emit_all(routes, app=app)

    assert sorted(written_u) == sorted(written_h) == ["openapi", "protobuf", "routes", "typescript"]
    for key in written_u:
        assert written_u[key].read_text(encoding="utf-8") == written_h[key].read_text(encoding="utf-8")

    openapi = decode_json(written_u["openapi"].read_text(encoding="utf-8"))
    assert openapi["info"] == {"title": "Orders API", "version": "2.3.4"}
    assert list(openapi["paths"]) == ["/api/items"]

    proto = written_u["protobuf"].read_text(encoding="utf-8")
    assert "package vertebra;" in proto
    assert "service OrdersService {" in proto

    routes_ts = written_u["routes"].read_text(encoding="utf-8")
    assert 'export const CSRF_COOKIE_NAME = "custom_csrf";' in routes_ts
    assert 'export const CSRF_HEADER_NAME = "x-custom-csrf";' in routes_ts


def test_build_config_defaults_and_app_csrf_precedence(tmp_path: Path) -> None:
    """All 11 codegen_enable_* fields default to None and app CSRF takes precedence over config."""
    cfg = BuildConfig()
    for field in (
        "codegen_enable_typescript",
        "codegen_enable_routes",
        "codegen_enable_manifest",
        "codegen_enable_procedures",
        "codegen_enable_inertia_types",
        "codegen_enable_asyncapi",
        "codegen_enable_channels",
        "codegen_enable_zod",
        "codegen_enable_valibot",
        "codegen_enable_openapi",
        "codegen_enable_protobuf",
    ):
        assert getattr(cfg, field) is None

    codegen_cfg = CodegenConfig.from_build(
        BuildConfig(codegen_csrf_cookie_name="cfg_csrf", codegen_csrf_header_name="x-cfg-csrf"),
        output_dir=tmp_path,
    )
    app = _make_sample_app(with_csrf=True)
    written = CodegenPlugin(codegen_cfg).emit_all(RouteCollector().collect(app), app=app)
    routes_ts = written["routes"].read_text(encoding="utf-8")
    assert 'export const CSRF_COOKIE_NAME = "app_csrf";' in routes_ts
    assert 'export const CSRF_HEADER_NAME = "x-app-csrf";' in routes_ts


def test_codegen_config_false_override_disables_target_default() -> None:
    """Explicit false overrides disable toggles otherwise enabled by from_targets."""
    cfg = BuildConfig(
        codegen_targets=("zod", "asyncapi"),
        codegen_enable_zod=False,
        codegen_enable_channels=False,
    )
    resolved = CodegenConfig.from_build(cfg)
    assert resolved.enable_zod is False
    assert resolved.enable_asyncapi is True
    assert resolved.enable_channels is False


@pytest.mark.parametrize(
    ("toml_body", "expected_key"),
    [
        ('codegen_openapi_title = "A"\ncodegen-openapi-title = "B"\n', "codegen_openapi_title"),
        ("codegen_enable_zod = true\ncodegen-enable-zod = false\n", "codegen_enable_zod"),
        ('codegen_only_routes = "not-a-list"\n', "codegen_only_routes"),
        ('codegen_exclude_routes = [""]\n', "codegen_exclude_routes"),
        ('codegen_openapi_title = "   "\n', "codegen_openapi_title"),
        ('codegen_openapi_version = ""\n', "codegen_openapi_version"),
        ('codegen_csrf_cookie_name = ""\n', "codegen_csrf_cookie_name"),
        ('codegen_csrf_header_name = " "\n', "codegen_csrf_header_name"),
        ('codegen_protobuf_package = "1bad.pkg"\n', "codegen_protobuf_package"),
        ('codegen_protobuf_service = "bad.service"\n', "codegen_protobuf_service"),
    ],
)
def test_codegen_config_rejects_conflicting_and_invalid_values(
    tmp_path: Path,
    toml_body: str,
    expected_key: str,
) -> None:
    """Invalid or conflicting TOML codegen values raise ValueError naming the bad key."""
    (tmp_path / "pyproject.toml").write_text(f"[tool.vertebra]\n{toml_body}", encoding="utf-8")
    with pytest.raises(ValueError, match=expected_key):
        BuildConfig.load(tmp_path)
