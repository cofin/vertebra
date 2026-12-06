"""Unit tests for the standalone Django Vertebra extension and native DB backends."""

from __future__ import annotations

import asyncio
import datetime as dt
import io
import subprocess
import sys
import threading
import time
import warnings
from email.message import MIMEPart
from importlib import import_module
from pathlib import Path
from types import ModuleType, SimpleNamespace
from typing import TYPE_CHECKING, Any, ClassVar, cast, get_type_hints
from urllib.parse import parse_qs, urlparse

import django
import jwt
import msgspec
import pyarrow as pa
import pydantic
import pytest
from django.apps import AppConfig, apps
from django.conf import settings
from django.core.cache.backends.base import DEFAULT_TIMEOUT
from django.core.exceptions import SuspiciousFileOperation
from django.core.files.base import ContentFile, File
from django.core.files.storage import Storage
from django.core.files.uploadedfile import UploadedFile
from django.core.mail import EmailMessage as DjangoEmailMessage
from django.core.mail import EmailMultiAlternatives
from django.core.mail.backends.base import BaseEmailBackend
from django.core.management import call_command
from django.core.management.base import BaseCommand
from django.db.backends.base.base import BaseDatabaseWrapper
from django.db.migrations.writer import MigrationWriter
from django.db.models import FileField
from django.db.models.fields.files import FieldFile
from django.http import HttpResponse, StreamingHttpResponse
from django.tasks import TaskResultStatus, task, task_backends
from django.template import Context, Engine
from django.utils import deprecation as django_deprecation

from vertebra._vertebra import AsgiProtocol, AsgiScope, Request, WsgiEnviron, run_wsgi_callable
from vertebra.agent.mcp.client import mcp_request_headers
from vertebra.agent.mcp.models import MCP_PROTOCOL_VERSION
from vertebra.agent.mcp.models import MCPConfig as CanonicalMCPConfig
from vertebra.agent.mcp.protocol import stateless_request_meta
from vertebra.agent.mcp.routes import WsgiMCPApp
from vertebra.db.dbapi import SyncDBAPIConnection
from vertebra.db.registry import DatabaseRegistry
from vertebra.extensions.django import (
    ArrowManager,
    ArrowQuerySet,
    AsyncAPIDocsConfig,
    AsyncStorageRegistry,
    CacheBackend,
    ChannelFull,
    ChannelLayer,
    DjangoStorage,
    EmailBackend,
    FastPath,
    JWKSVerifier,
    MCPConfig,
    MsgspecJSONParser,
    MsgspecJSONRenderer,
    MsgspecView,
    NinjaMsgspecParser,
    NinjaMsgspecRenderer,
    OpenAPIConfig,
    ORMBridge,
    RouteCompiler,
    SecurityBridge,
    SwaggerDocsConfig,
    SyncStorageRegistry,
    TaskBackend,
    TemplateBridge,
    VertebraAppConfig,
    VertebraConfig,
    VertebraPlugin,
    ViteBridge,
    ViteConfig,
    apply_drf_acceleration,
    apply_ninja_acceleration,
    attach_vite,
    check_vertebra_settings,
    convert_django_pattern,
    mcp_tool,
    offload_middlewares,
    vertebra_view,
)
from vertebra.extensions.django.db.backends.mysql import DatabaseWrapper as MySQLDatabaseWrapper
from vertebra.extensions.django.db.backends.mysql.base import _format_to_qmark
from vertebra.extensions.django.db.backends.oracle import DatabaseWrapper as OracleDatabaseWrapper
from vertebra.extensions.django.db.backends.oracle.base import OracleCursorWrapper, _format_to_named
from vertebra.extensions.django.db.backends.postgresql import (
    DatabaseWrapper as PostgresDatabaseWrapper,
)
from vertebra.extensions.django.db.backends.spanner.base import (
    DatabaseWrapper as SpannerDatabaseWrapper,
)
from vertebra.extensions.django.db.backends.spanner.base import (
    SpannerCursorWrapper,
    _format_to_spanner,
)
from vertebra.extensions.django.db.backends.sqlite3 import (
    DatabaseWrapper as SQLiteDatabaseWrapper,
)
from vertebra.extensions.django.fastpath import CompiledRoute as DjangoCompiledRoute
from vertebra.extensions.django.fastpath import http_status_line
from vertebra.extensions.django.mail import EmailConfig
from vertebra.extensions.django.management.commands.vertebra_worker import Command as VertebraWorkerCommand
from vertebra.extensions.django.mcp import ToolRegistry, dispatch_mcp_request
from vertebra.extensions.django.templatetags.vertebra_vite import vite_asset, vite_hmr_client
from vertebra.extensions.django.vite import clear_vite_bridges
from vertebra.extensions.sqlspec.adapters import PostgresSyncConfig, SQLiteSyncConfig
from vertebra.framework.di import DIContext, DIRegistry, NamedDependency, Provider
from vertebra.framework.security import AuthenticatedPrincipal, JWKSUnavailableError
from vertebra.framework.security import JWKSVerifier as NeutralJWKSVerifier
from vertebra.framework.storage import (
    AsyncStorageRegistry as NeutralAsyncStorageRegistry,
)
from vertebra.framework.storage import (
    SyncStorageRegistry as NeutralSyncStorageRegistry,
)
from vertebra.framework.vite import ViteBridge as NeutralViteBridge
from vertebra.framework.vite import ViteConfig as NeutralViteConfig
from vertebra.server._channels import ChannelBus
from vertebra.server._fastpath_core import CompiledRouteBase
from vertebra.storage import (
    AsyncObjectStore,
    LocalConfig,
    MemoryConfig,
    S3Config,
    SigningConfig,
    SyncObjectStore,
)
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.serializers import decode_json, encode_json_bytes

if TYPE_CHECKING:
    from collections.abc import Callable, Iterator

    _UploadedFileBase = UploadedFile[bytes]
else:
    _UploadedFileBase = UploadedFile


class _ChunkRecordingUpload(_UploadedFileBase):
    """Uploaded file with a tiny chunk size that records every chunk handed to storage."""

    DEFAULT_CHUNK_SIZE = 4

    def __init__(self, payload: bytes) -> None:
        super().__init__(io.BytesIO(payload), name="upload.bin", size=len(payload))
        self.consumed: list[bytes] = []

    def chunks(self, chunk_size: int | None = None) -> Iterator[bytes]:
        """Yield the parent chunks while recording each one."""
        for chunk in super().chunks(chunk_size):
            self.consumed.append(chunk)
            yield chunk


class OrderInput(msgspec.Struct, frozen=True, gc=False):
    """Order creation input."""

    sku: str
    qty: int


class OrderRecord(msgspec.Struct, frozen=True, gc=False):
    """Hydrated order DTO."""

    id: int
    sku: str
    qty: int


class PydanticOrderInput(pydantic.BaseModel):
    """Pydantic order creation input."""

    sku: str
    qty: int


class _MockPatternObj:
    """Minimal Django RoutePattern / RegexPattern double."""

    def __init__(self, route: str, *, regex: str | None = None) -> None:
        self._route = route
        self._regex = regex


class _MockURLPattern:
    """Minimal Django URLPattern double."""

    def __init__(
        self,
        route: str,
        callback: Callable[..., Any],
        *,
        name: str | None = None,
        regex: str | None = None,
    ) -> None:
        self.pattern = _MockPatternObj(route, regex=regex)
        self.callback = callback
        self.name = name


class _MockURLResolver:
    """Minimal Django URLResolver double."""

    def __init__(self, prefix: str, url_patterns: list[Any], *, namespace: str | None = None) -> None:
        self.pattern = _MockPatternObj(prefix)
        self.url_patterns = url_patterns
        self.namespace = namespace


class _MockDjangoSettings:
    """Minimal Django settings object double."""

    def __init__(self, static_root: str) -> None:
        self.MIDDLEWARE = [
            "django.middleware.security.SecurityMiddleware",
            "whitenoise.middleware.WhiteNoiseMiddleware",
            "corsheaders.middleware.CorsMiddleware",
            "django.middleware.gzip.GZipMiddleware",
        ]
        self.CORS_ALLOWED_ORIGINS = ["https://portal.example.com"]
        self.CORS_ALLOW_CREDENTIALS = True
        self.STATIC_URL = "/static/"
        self.STATIC_ROOT = static_root


def test_django_route_compiler_fastpath_openapi_and_mcp(tmp_path: Any) -> None:
    """Verify Django pattern conversion, nested URLResolver compilation, fastpath, OpenAPI, and MCP."""
    matchit_route, converters = convert_django_pattern("orders/<int:order_id>/<path:rest>/")
    assert matchit_route == "/orders/{order_id}/{*rest}/"
    assert converters == (("order_id", "int"), ("rest", "path"))

    re_route, re_converters = convert_django_pattern(
        r"^items/(?P<item_id>[0-9]+)/$",
        is_regex=True,
    )
    assert re_route == "/items/{item_id}/"
    assert re_converters == (("item_id", "int"),)

    @mcp_tool(name="create_django_order", description="Create an order in Django")
    def create_order_view(request: Request, order_id: int, body: OrderInput) -> dict[str, Any]:
        assert request.method == "POST"
        return {"id": order_id, "sku": body.sku, "qty": body.qty}

    vertebra_view(create_order_view, methods=("POST",), status_code=201)

    def create_pydantic_view(body: PydanticOrderInput) -> PydanticOrderInput:
        return PydanticOrderInput(sku=body.sku.upper(), qty=body.qty + 2)

    vertebra_view(create_pydantic_view, methods=("POST",))

    class DetailView(MsgspecView):
        def get(self, request: Request, item_id: int) -> OrderRecord:
            return OrderRecord(id=item_id, sku="CBV-SKU", qty=5)

    urlpatterns: list[Any] = [
        _MockURLResolver(
            "api/",
            [
                _MockURLPattern(
                    "orders/<int:order_id>/",
                    create_order_view,
                    name="create_order",
                ),
                _MockURLPattern(
                    "pydantic/",
                    create_pydantic_view,
                    name="create_pydantic",
                ),
                _MockURLPattern(
                    r"^items/(?P<item_id>[0-9]+)/$",
                    DetailView.as_view(),
                    name="item_detail",
                    regex=r"^items/(?P<item_id>[0-9]+)/$",
                ),
            ],
            namespace="api",
        )
    ]

    static_dir = tmp_path / "staticfiles"
    static_dir.mkdir()
    settings = _MockDjangoSettings(str(static_dir))

    clear_vite_bridges()
    try:
        plugin = VertebraPlugin(
            urlpatterns=urlpatterns,
            settings=settings,
            config=VertebraConfig(
                openapi=OpenAPIConfig(
                    title="Django Orders API",
                    version="2.0.0",
                    swagger=SwaggerDocsConfig(path="/swagger"),
                    asyncapi=AsyncAPIDocsConfig(path="/asyncapi"),
                    enabled_docs=("scalar", "swagger", "asyncapi"),
                ),
                mcp=MCPConfig(server_name="django-orders-mcp"),
                vite=ViteConfig(dev_mode=True, dev_server_url="http://localhost:5173"),
            ),
        )

        app_cfg = VertebraAppConfig()
        app_cfg.ready()

        post_req = Request.from_parts(
            method="POST",
            path="/api/orders/77/",
            headers=[(b"content-type", b"application/json")],
            body=b'{"sku":"WIDGET","qty":4}',
        )
        post_resp = plugin.handle_request(post_req)
        assert post_resp.status == 201
        assert decode_json(bytes(post_resp.body)) == {"id": 77, "sku": "WIDGET", "qty": 4}

        cbv_req = Request.from_parts(method="GET", path="/api/items/99/")
        cbv_resp = plugin.handle_request(cbv_req)
        assert cbv_resp.status == 200
        assert decode_json(bytes(cbv_resp.body)) == {"id": 99, "sku": "CBV-SKU", "qty": 5}

        def _fallback_wsgi(environ: Any, start_response: Callable[..., Any]) -> list[bytes]:
            start_response("404 Not Found", [("content-type", "text/plain")])
            return [b"not-found"]

        wrapped_wsgi = plugin.wrap_wsgi_application(_fallback_wsgi)
        wsgi_env = WsgiEnviron.from_parts(
            method="POST",
            path="/api/pydantic/",
            headers=[(b"content-type", b"application/json")],
            body=b'{"sku":"bolt","qty":8}',
        )
        wsgi_resp = run_wsgi_callable(wrapped_wsgi, wsgi_env)
        assert wsgi_resp.status == 200
        assert decode_json(bytes(wsgi_resp.body)) == {"sku": "BOLT", "qty": 10}

        openapi_resp = plugin.handle_request(Request.from_parts(method="GET", path="/openapi.json"))
        assert openapi_resp.status == 200
        schema_doc = decode_json(bytes(openapi_resp.body))
        assert "/api/orders/{order_id}/" in schema_doc["paths"]

        scalar_resp = plugin.handle_request(Request.from_parts(method="GET", path="/docs"))
        assert scalar_resp.status == 200
        assert b"@scalar/api-reference" in bytes(scalar_resp.body)

        swagger_resp = plugin.handle_request(Request.from_parts(method="GET", path="/swagger"))
        assert swagger_resp.status == 200
        assert b"SwaggerUIBundle" in bytes(swagger_resp.body)

        asyncapi_resp = plugin.handle_request(Request.from_parts(method="GET", path="/asyncapi"))
        assert asyncapi_resp.status == 200

        mcp_headers, mcp_body = _stateless_mcp_request("tools/list")
        mcp_req = Request.from_parts(method="POST", path="/mcp", headers=mcp_headers, body=mcp_body)
        mcp_resp = plugin.handle_request(mcp_req)
        assert mcp_resp.status == 200
        mcp_data = decode_json(bytes(mcp_resp.body))
        assert any(t["name"] == "create_django_order" for t in mcp_data["result"]["tools"])

        assert plugin.offload_bundle is not None
        assert plugin.offload_bundle.compression is not None
        assert plugin.offload_bundle.cors is not None
        assert len(plugin.offload_bundle.static_mounts) == 1
        assert "django.middleware.gzip.GZipMiddleware" in settings.MIDDLEWARE
        assert isinstance(getattr(settings, "_vertebra_offload_config_json", None), str)
    finally:
        clear_vite_bridges()


def test_django_arrow_queryset_orm_bridge_and_db_backends() -> None:
    """Verify ArrowQuerySet, ORMBridge, and all 6 native Django database backends."""
    records = [
        {"id": 1, "sku": "A-100", "qty": 10},
        {"id": 2, "sku": "B-200", "qty": 25},
    ]
    manager = ArrowManager(records)
    qs: ArrowQuerySet = manager.get_queryset()

    table = qs.to_arrow()
    assert isinstance(table, pa.Table)
    assert table.num_rows == 2
    assert table.column("sku").to_pylist() == ["A-100", "B-200"]

    dtos = qs.to_schema(OrderRecord)
    assert dtos == [
        OrderRecord(id=1, sku="A-100", qty=10),
        OrderRecord(id=2, sku="B-200", qty=25),
    ]

    reloaded_Manager = ArrowManager()
    loaded_rows = reloaded_Manager.from_arrow(table)
    assert loaded_rows == records

    single_struct = ORMBridge.to_struct(records[0], OrderRecord)
    assert single_struct == OrderRecord(id=1, sku="A-100", qty=10)
    many_structs = ORMBridge.to_structs(records, OrderRecord)
    assert len(many_structs) == 2

    pg_wrapper = PostgresDatabaseWrapper(
        {
            "HOST": "10.0.0.5",
            "PORT": 6432,
            "NAME": "appdb",
            "OPTIONS": {
                "pgbouncer": True,
                "pooler_mode": "transaction",
                "direct_host": "10.0.0.6",
                "direct_port": 5432,
                "alloydb_instance_uri": "projects/p/locations/us-central1/clusters/c/instances/i",
            },
        },
        alias="default",
    )
    assert pg_wrapper.engine == "postgresql"
    assert isinstance(pg_wrapper, BaseDatabaseWrapper)
    assert pg_wrapper.pooler_config.pgbouncer is True
    assert pg_wrapper.pooler_config.pooler_mode == "transaction"
    assert pg_wrapper.build_alloydb_dialer() is not None
    direct_settings = pg_wrapper.derive_direct_settings()
    assert direct_settings["HOST"] == "10.0.0.6"
    assert direct_settings["PORT"] == 5432
    assert direct_settings["OPTIONS"]["pooler_mode"] == "session"

    with pg_wrapper.schema_editor(atomic=False) as editor:
        assert isinstance(editor, pg_wrapper.SchemaEditorClass)
        assert pg_wrapper.settings_dict["HOST"] == "10.0.0.6"
        assert pg_wrapper.settings_dict["PORT"] == 5432
        assert pg_wrapper.pooler_config.pooler_mode == "session"
        assert pg_wrapper.pooler_config.pgbouncer is False
    assert pg_wrapper.settings_dict["HOST"] == "10.0.0.5"
    assert pg_wrapper.settings_dict["PORT"] == 6432
    assert pg_wrapper.pooler_config.pooler_mode == "transaction"
    assert pg_wrapper.pooler_config.pgbouncer is True

    lease_id = pg_wrapper.acquire_lease()
    assert lease_id >= 0
    pg_wrapper.release_lease()

    mysql_wrapper = MySQLDatabaseWrapper(
        {
            "NAME": "mydb",
            "OPTIONS": {"cloud_sql_instance": "proj:us-central1:mysql-inst"},
        }
    )
    assert mysql_wrapper.engine == "mysql"
    assert isinstance(mysql_wrapper, BaseDatabaseWrapper)
    assert mysql_wrapper.display_name == "MySQL (Vertebra)"
    assert mysql_wrapper.Database.paramstyle == "format"
    assert mysql_wrapper.build_cloud_sql_dialer() is not None

    sqlite_wrapper = SQLiteDatabaseWrapper({"NAME": ":memory:"})
    assert sqlite_wrapper.engine == "sqlite3"
    assert isinstance(sqlite_wrapper, BaseDatabaseWrapper)

    oracle_wrapper = OracleDatabaseWrapper(
        {
            "NAME": "FREEPDB1",
            "OPTIONS": {"wallet_zip": b"PK\x03\x04", "vector_dimensions": 1536},
        }
    )
    assert oracle_wrapper.engine == "oracle"
    assert isinstance(oracle_wrapper, BaseDatabaseWrapper)
    assert oracle_wrapper.display_name == "Oracle (Vertebra)"
    assert oracle_wrapper.Database.paramstyle == "named"
    assert oracle_wrapper.wallet_zip == b"PK\x03\x04"


def test_django_db_backends_never_inject_driver_shims() -> None:
    """Importing all Django DB backends leaves MySQLdb and oracledb absent from sys.modules."""
    assert "MySQLdb" not in sys.modules
    assert "oracledb" not in sys.modules
    script = (
        "import importlib, sys\n"
        "sys.modules['psycopg'] = None\n"
        "sys.modules['psycopg2'] = None\n"
        "before = set(sys.modules)\n"
        "for name in (\n"
        "    'vertebra.extensions.django.db.backends',\n"
        "    'vertebra.extensions.django.db.backends.postgresql',\n"
        "    'vertebra.extensions.django.db.backends.mysql',\n"
        "    'vertebra.extensions.django.db.backends.oracle',\n"
        "    'vertebra.extensions.django.db.backends.sqlite3',\n"
        "    'vertebra.extensions.django.db.backends.spanner.base',\n"
        "):\n"
        "    importlib.import_module(name)\n"
        "added = set(sys.modules) - before\n"
        "assert 'MySQLdb' not in sys.modules, added\n"
        "assert 'oracledb' not in sys.modules, added\n"
        "assert not any(m.startswith(('MySQLdb.', 'oracledb.', 'psycopg.', 'psycopg2.')) for m in added), added\n"
    )
    proc = subprocess.run(
        [sys.executable, "-c", script],
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, proc.stderr


@pytest.mark.parametrize(
    ("version_output", "expected"),
    [
        ("8.4.3", (8, 4, 3)),
        ("11.4.2-MariaDB", (11, 4, 2)),
    ],
)
def test_mysql_get_database_version_parses_server_strings(
    version_output: str,
    expected: tuple[int, int, int],
) -> None:
    """MySQL DatabaseWrapper.get_database_version parses MySQL and MariaDB SELECT VERSION() strings."""

    class _VersionCursor:
        def __init__(self) -> None:
            self.executed_sql = ""

        def execute(self, sql: str, params: Any = ()) -> None:
            _ = params
            self.executed_sql = sql

        def fetchone(self) -> tuple[str]:
            return (version_output,)

        def close(self) -> None:
            return None

    class _VersionConnection:
        def cursor(self) -> _VersionCursor:
            return _VersionCursor()

    wrapper = MySQLDatabaseWrapper({"NAME": "mydb"})
    wrapper.connection = cast("Any", _VersionConnection())
    assert wrapper.get_database_version() == expected


@pytest.mark.parametrize("bad_row", [("unknown-server",), ("",), (None,), ()])
def test_mysql_get_database_version_rejects_malformed_output(bad_row: tuple[Any, ...]) -> None:
    """MySQL DatabaseWrapper.get_database_version raises ValueError when SELECT VERSION() has no version tuple."""

    class _BadCursor:
        def execute(self, sql: str, params: Any = ()) -> None:
            _ = (sql, params)

        def fetchone(self) -> tuple[Any, ...]:
            return bad_row

        def close(self) -> None:
            return None

    class _BadConnection:
        def cursor(self) -> _BadCursor:
            return _BadCursor()

    wrapper = MySQLDatabaseWrapper({"NAME": "mydb"})
    wrapper.connection = cast("Any", _BadConnection())
    with pytest.raises(ValueError, match="Unable to determine MySQL version"):
        wrapper.get_database_version()


@pytest.mark.parametrize("backend", ["bigquery", "duckdb", "mssql"])
def test_unsupported_django_backends_raise_error(backend: str) -> None:
    """Deleted unsupported Django database backends fail on import and raise ImproperConfigurationError in plugin."""
    with pytest.raises(ModuleNotFoundError):
        import_module(f"vertebra.extensions.django.db.backends.{backend}")

    with pytest.raises(ImproperConfigurationError, match="is unsupported by Vertebra"):
        VertebraPlugin(
            settings={"DATABASES": {"default": {"ENGINE": f"vertebra.extensions.django.db.backends.{backend}"}}}
        )


@pytest.mark.anyio
@pytest.mark.parametrize("scheme", ["shm", "memory", "file"])
async def test_django_cache_backend_sync_and_async_matrix(scheme: str, tmp_path: Path) -> None:
    """CacheBackend executes full sync and async operations across multiple backends with L1 SHM."""
    if scheme == "file":
        location = f"file://{tmp_path / 'cache'}"
    elif scheme == "shm":
        location = f"shm://dj_test_{time.time_ns()}"
    else:
        location = "memory://"
    params = {"TIMEOUT": 60, "OPTIONS": {"L1_LOCATION": f"shm://dj_l1_{time.time_ns()}"}}
    cache = CacheBackend(location, params)
    try:
        cache.set("k_sync", "v_sync")
        assert cache.get("k_sync") == "v_sync"
        assert cache.has_key("k_sync") is True
        assert cache.add("k_sync", "v_dup") is False
        assert cache.add("k_sync2", "v_add") is True
        assert cache.get_many(["k_sync", "k_sync2"]) == {"k_sync": "v_sync", "k_sync2": "v_add"}
        cache.set_many({"k_m1": "v1", "k_m2": "v2"})
        assert cache.get("k_m1") == "v1"
        assert cache.touch("k_sync", timeout=120) is True
        cache.delete_many(["k_m1", "k_m2"])
        assert cache.get("k_m1") is None
        assert cache.delete("k_sync2") is True
        assert cache.delete("k_missing") is False

        await cache.aset("k_async", "v_async")
        assert await cache.aget("k_async") == "v_async"
        assert await cache.ahas_key("k_async") is True
        assert await cache.aadd("k_async", "v_dup") is False
        assert await cache.aadd("k_async2", "v_add") is True
        assert await cache.aget_many(["k_async", "k_async2"]) == {"k_async": "v_async", "k_async2": "v_add"}
        await cache.aset_many({"k_am1": "av1", "k_am2": "av2"})
        assert await cache.aget("k_am1") == "av1"
        assert await cache.atouch("k_async", timeout=120) is True
        await cache.adelete_many(["k_am1", "k_am2"])
        assert await cache.aget("k_am1") is None
        assert await cache.adelete("k_async2") is True

        with pytest.raises(ValueError, match="Key 'num_sync' not found"):
            cache.incr("num_sync", delta=10)
        with pytest.raises(ValueError, match="Key 'num_sync' not found"):
            cache.decr("num_sync", delta=3)
        with pytest.raises(ValueError, match="Key 'num_async' not found"):
            await cache.aincr("num_async", delta=20)
        with pytest.raises(ValueError, match="Key 'num_async' not found"):
            await cache.adecr("num_async", delta=5)

        cache.set("num_sync", 0)
        await cache.aset("num_async", 0)
        assert cache.incr("num_sync", delta=10) == 10
        assert cache.decr("num_sync", delta=3) == 7
        assert await cache.aincr("num_async", delta=20) == 20
        assert await cache.adecr("num_async", delta=5) == 15

        cache.clear()
        assert cache.get("k_sync") is None
        await cache.aclear()
        assert await cache.aget("k_async") is None
    finally:
        cache.close()
        await cache.aclose()


@pytest.mark.anyio
async def test_django_cache_storage_mail_channels_queues_security_and_templates() -> None:
    """Verify Django CacheBackend, Storage, EmailBackend, ChannelLayer, QueuesBackend, Security, and Templates."""
    cache = CacheBackend("vertebra://default", {"TIMEOUT": 120, "KEY_PREFIX": "dj"})
    cache.set("user:1", {"name": "Alice"})
    assert cache.get("user:1") == {"name": "Alice"}
    await cache.aset("user:2", {"name": "Bob"})
    assert await cache.aget("user:2") == {"name": "Bob"}
    assert await cache.aget_many(["user:1", "user:2"]) == {
        "user:1": {"name": "Alice"},
        "user:2": {"name": "Bob"},
    }
    with pytest.raises(ValueError, match="Key 'counter' not found"):
        await cache.aincr("counter", delta=5)
    await cache.aset("counter", 0)
    assert await cache.aincr("counter", delta=5) == 5
    assert await cache.adecr("counter", delta=2) == 3

    storage = DjangoStorage(MemoryConfig(), base_url="/media/")
    assert isinstance(storage.store, SyncObjectStore)
    assert isinstance(storage.async_store, AsyncObjectStore)
    saved_name = storage.save("avatars/a.txt", b"avatar-bytes")
    assert storage.exists(saved_name) is True
    with storage.open(saved_name) as handle:
        assert handle.read() == b"avatar-bytes"
    assert storage.size(saved_name) == 12
    assert storage.url(saved_name) == "/media/avatars/a.txt"
    await storage.asave("avatars/b.txt", b"async-avatar")
    with await storage.aopen("avatars/b.txt") as handle:
        assert handle.read() == b"async-avatar"
    assert await storage.aexists("avatars/b.txt") is True
    assert await storage.asize("avatars/b.txt") == 12
    assert await storage.aurl("avatars/b.txt") == "/media/avatars/b.txt"
    await storage.adelete("avatars/b.txt")
    assert await storage.aexists("avatars/b.txt") is False

    sync_reg = SyncStorageRegistry({"default": storage.store})
    assert sync_reg.get("default") is storage.store
    async_reg = AsyncStorageRegistry({"default": storage.async_store})
    assert async_reg.get("default") is storage.async_store

    email_backend = EmailBackend(suppress_send=True)
    assert email_backend.send_messages([{"subject": "S1"}]) == 1
    assert await email_backend.asend_messages([{"subject": "S2"}]) == 1
    assert len(email_backend.outbox) == 2

    layer = ChannelLayer()
    ch = await layer.new_channel("specific")
    await layer.group_add("updates", ch)
    await layer.group_send("updates", {"type": "order.updated", "id": 10})
    msg = await layer.receive(ch)
    assert msg == {"type": "order.updated", "id": 10}

    queues = TaskBackend()

    @queues.task("sum_pair")
    def sum_pair(x: int, y: int) -> int:
        return x + y

    await queues.aenqueue("sum_pair", 19, 23)
    assert queues.run_next() == 42

    sec = SecurityBridge(jwt_secret=b"super-secret-key-at-least-32-bytes-long", rate_limit_capacity=5)
    assert sec.rate_limiter is not None
    assert sec.rate_limiter.allow("client-1") is True
    assert sec.jwt_guard is not None
    assert sec.jwt_guard.verify_header(None) is None

    clear_vite_bridges()
    try:
        attach_vite(config=ViteConfig(dev_mode=True, dev_server_url="http://localhost:5173"))
        assert "@vite/client" in str(vite_hmr_client())
        assert "http://localhost:5173/src/main.ts" in str(vite_asset("src/main.ts"))

        class _MockJinjaTemplate:
            def render(self, **kwargs: Any) -> str:
                return f"<h1>{kwargs.get('title', '')}</h1>{kwargs['vite_asset']('src/app.ts')}"

        class _MockJinjaEnv:
            def get_template(self, name: str) -> _MockJinjaTemplate:
                assert name == "index.html"
                return _MockJinjaTemplate()

        tpl_bridge = TemplateBridge(jinja_env=_MockJinjaEnv(), default_context={"title": "Dashboard"})
        rendered_resp = tpl_bridge.render_to_response("index.html")
        assert rendered_resp.status == 200
        assert b"<h1>Dashboard</h1>" in bytes(rendered_resp.body)
        assert b"http://localhost:5173/src/app.ts" in bytes(rendered_resp.body)
    finally:
        clear_vite_bridges()


@pytest.mark.anyio
async def test_django_fastpath_async_views_cached_msgspec_view_wrap_asgi_and_send_raw_response() -> None:
    """Verify Django FastPath supports async def views, caches stateless MsgspecView, and uses send_raw_response."""

    async def create_async_order_view(
        request: Request,
        order_id: int,
        body: OrderInput,
    ) -> OrderRecord:
        assert request.method == "POST"
        await asyncio.sleep(0)
        return OrderRecord(id=order_id, sku=body.sku, qty=body.qty)

    vertebra_view(create_async_order_view, methods=("POST",), status_code=201)

    class CachedAsyncItemView(MsgspecView):
        stateless: ClassVar[bool] = True
        init_count: ClassVar[int] = 0

        def __init__(self, **kwargs: Any) -> None:
            type(self).init_count += 1
            for k, v in kwargs.items():
                setattr(self, k, v)

        def get(self, request: Request, item_id: int) -> OrderRecord:
            return OrderRecord(id=item_id, sku="SYNC-CBV", qty=1)

        async def post(self, request: Request, item_id: int, body: OrderInput) -> OrderRecord:
            return OrderRecord(id=item_id, sku=body.sku, qty=body.qty)

    cbv_fn = CachedAsyncItemView.as_view()
    assert CachedAsyncItemView.init_count == 1

    urlpatterns: list[Any] = [
        _MockURLPattern(
            "orders/<int:order_id>/",
            create_async_order_view,
            name="create_async_order",
        ),
        _MockURLPattern(
            "items/<int:item_id>/",
            cbv_fn,
            name="cached_item_view",
        ),
    ]
    compiler = RouteCompiler(urlpatterns=urlpatterns)
    fastpath = FastPath.from_app(SimpleNamespace(urlpatterns=urlpatterns))
    assert fastpath is not None
    wrapped_wsgi = fastpath.wrap_wsgi()
    attached_fastpath: Any = getattr(wrapped_wsgi, "__vertebra_fastpath__", None)
    assert attached_fastpath is fastpath
    assert not hasattr(wrapped_wsgi, "_vertebra_fastpath")
    assert len(compiler.entries) == len(fastpath.routes)

    get_req_1 = Request.from_parts(method="GET", path="/items/10/")
    get_req_2 = Request.from_parts(method="GET", path="/items/20/")
    resp_1 = fastpath.dispatch(get_req_1)
    resp_2 = fastpath.dispatch(get_req_2)
    assert resp_1 is not None and resp_2 is not None
    assert CachedAsyncItemView.init_count == 1

    post_cbv_req = Request.from_parts(
        method="POST",
        path="/items/30/",
        headers=[(b"content-type", b"application/json")],
        body=b'{"sku":"ASYNC-CBV","qty":4}',
    )
    post_cbv_resp = fastpath.dispatch(post_cbv_req)
    assert post_cbv_resp is not None
    assert decode_json(bytes(post_cbv_resp.body)) == {"id": 30, "sku": "ASYNC-CBV", "qty": 4}
    assert CachedAsyncItemView.init_count == 1

    raw_wsgi_calls: list[tuple[int, Any, bytes]] = []

    class _RawWsgiStartResponse:
        def __call__(self, _status_line: str, _headers: Any) -> None:
            raise AssertionError("Standard start_response must not be called when send_raw_response is present")

        def send_raw_response(self, status: int, headers: Any, body: bytes) -> list[bytes]:
            raw_wsgi_calls.append((status, headers, body))
            return [body]

    wsgi_env = WsgiEnviron.from_parts(
        method="POST",
        path="/items/40/",
        headers=[(b"content-type", b"application/json")],
        body=b'{"sku":"WSGI-RAW","qty":6}',
    )
    wsgi_chunks = fastpath.dispatch_wsgi(wsgi_env, _RawWsgiStartResponse())
    assert wsgi_chunks is not None
    assert len(raw_wsgi_calls) == 1
    assert raw_wsgi_calls[0][0] == 200
    assert decode_json(raw_wsgi_calls[0][2]) == {"id": 40, "sku": "WSGI-RAW", "qty": 6}

    asgi_app = fastpath.wrap_asgi()
    proto = AsgiProtocol(b'{"sku":"ASGI-DJ","qty":9}')
    scope = AsgiScope.from_parts(
        method="POST",
        path="/django/orders/55/",
        headers=[(b"content-type", b"application/json")],
        body=b'{"sku":"ASGI-DJ","qty":9}',
    )
    scope["root_path"] = "/django"
    await asgi_app(scope, proto.receive, proto.send)
    assert proto.complete is True
    assert proto.status == 201
    assert decode_json(proto.take_response().body) == {"id": 55, "sku": "ASGI-DJ", "qty": 9}


def test_cross_framework_shared_native_pool_and_lease_broker(tmp_path: Any) -> None:
    """Verify Django, SQLSpec, and SQLAlchemy (+vtb) share the same native driver pool, Cloud Dialer, and LeaseBroker."""
    alloy_uri = "projects/p/locations/us-central1/clusters/c/instances/i"
    dj_pg = PostgresDatabaseWrapper(
        {
            "HOST": "10.0.0.5",
            "PORT": 6432,
            "NAME": "appdb",
            "USER": "postgres",
            "OPTIONS": {
                "pgbouncer": True,
                "pooler_mode": "transaction",
                "alloydb_instance_uri": alloy_uri,
            },
        },
        alias="default",
    )
    sqlspec_pg = PostgresSyncConfig(
        dsn="postgresql://postgres@10.0.0.5:6432/appdb",
        pgbouncer=True,
        pooler_mode="transaction",
        alloydb_instance_uri=alloy_uri,
    )
    sa_pg = SyncDBAPIConnection(
        f"postgresql+vtb://postgres@10.0.0.5:6432/appdb?pgbouncer=true&pooler_mode=transaction&alloydb_instance_uri={alloy_uri}"
    )

    assert dj_pg.native_driver is sqlspec_pg.create_driver().native_driver
    assert dj_pg.native_driver is sa_pg.driver
    assert dj_pg.broker is DatabaseRegistry.default_broker()
    assert sa_pg.broker is DatabaseRegistry.default_broker()
    assert dj_pg.native_driver is not None
    assert getattr(dj_pg.native_driver, "_dialer", None) is not None

    db_file = tmp_path / "shared_cross_fw.db"
    dj_sqlite = SQLiteDatabaseWrapper({"NAME": str(db_file)})
    sqlspec_sqlite = SQLiteSyncConfig(path=str(db_file))
    sa_sqlite = SyncDBAPIConnection(f"sqlite+vtb:///{db_file}")

    assert dj_sqlite.native_driver is sqlspec_sqlite.create_driver().native_driver
    assert dj_sqlite.native_driver is sa_sqlite.driver
    assert dj_sqlite.broker is DatabaseRegistry.default_broker()

    isolated_dj = SQLiteDatabaseWrapper(
        {
            "NAME": str(db_file),
            "OPTIONS": {"share_pool": False},
        }
    )
    isolated_sqlspec = SQLiteSyncConfig(path=str(db_file), share_pool=False)
    isolated_sa = SyncDBAPIConnection(f"sqlite+vtb:///{db_file}", share_pool=False)

    assert isolated_dj.native_driver is not dj_sqlite.native_driver
    assert isolated_dj.broker is not DatabaseRegistry.default_broker()
    assert isolated_sqlspec.create_driver().native_driver is not dj_sqlite.native_driver
    assert isolated_sa.driver is not dj_sqlite.native_driver


def _stateless_mcp_request(
    method: str,
    *,
    request_id: int | None = 1,
    params: dict[str, Any] | None = None,
    extra_headers: dict[str, str] | None = None,
) -> tuple[list[tuple[bytes, bytes]], bytes]:
    frame: dict[str, Any] = {
        "jsonrpc": "2.0",
        "method": method,
        "params": {**(params or {}), "_meta": stateless_request_meta()},
    }
    if request_id is not None:
        frame["id"] = request_id
    headers = {**mcp_request_headers(frame), **(extra_headers or {})}
    return [(key.lower().encode(), value.encode()) for key, value in headers.items()], encode_json_bytes(frame)


@pytest.mark.parametrize(
    ("method", "packet", "expected_status", "check_kind", "expected_value"),
    [
        ("POST", _stateless_mcp_request("server/discover"), 200, "supportedVersions", MCP_PROTOCOL_VERSION),
        ("GET", ([], b""), 405, None, None),
        (
            "POST",
            _stateless_mcp_request(
                "tools/list",
                request_id=3,
                extra_headers={"host": "api.example.com", "origin": "https://evil.example.com"},
            ),
            403,
            None,
            None,
        ),
        (
            "POST",
            _stateless_mcp_request("notifications/cancelled", request_id=None, params={"requestId": 1}),
            202,
            "empty_body",
            b"",
        ),
    ],
    ids=["discover", "get-405", "forbidden-origin", "notification-202"],
)
def test_django_mcp_protocol_request_cases(
    method: str,
    packet: tuple[list[tuple[bytes, bytes]], bytes],
    expected_status: int,
    check_kind: str | None,
    expected_value: Any,
) -> None:
    """Django MCP endpoint handles discovery, method checks, origin validation, and notifications."""
    plugin = VertebraPlugin(
        urlpatterns=[],
        config=VertebraConfig(mcp=MCPConfig(server_name="django-mcp")),
    )
    headers, body = packet
    resp = plugin.handle_request(Request.from_parts(method=method, path="/mcp", headers=headers, body=body))
    assert resp.status == expected_status
    if check_kind == "supportedVersions":
        assert expected_value in decode_json(bytes(resp.body))["result"]["supportedVersions"]
    elif check_kind == "empty_body":
        assert bytes(resp.body) == expected_value


def test_django_mcp_shares_wsgi_mcp_app_and_reuses_persistent_portal() -> None:
    """Django MCP uses canonical MCPConfig, WsgiMCPApp over MCPCore, and reuses the persistent Portal loop."""
    assert MCPConfig is CanonicalMCPConfig

    observed_loops: list[tuple[int, int]] = []

    @mcp_tool(name="django_probe_loop", description="Probe active event loop in Django")
    async def django_probe_loop(seq: int) -> dict[str, int]:
        loop = asyncio.get_running_loop()
        observed_loops.append((id(loop), threading.get_ident()))
        return {"seq": seq}

    vertebra_view(django_probe_loop, methods=("POST",), status_code=200)

    urlpatterns: list[Any] = [
        _MockURLPattern(
            "probe/<int:seq>/",
            django_probe_loop,
            name="django_probe_loop",
        )
    ]
    plugin = VertebraPlugin(
        urlpatterns=urlpatterns,
        config=VertebraConfig(mcp=MCPConfig(server_name="django-mcp")),
    )
    assert isinstance(getattr(plugin, "_mcp_app", None), WsgiMCPApp)

    wrapped_wsgi = plugin.wrap_wsgi_application(lambda _e, sr: (sr("404 Not Found", []), [b""])[1])
    wsgi_get = run_wsgi_callable(wrapped_wsgi, WsgiEnviron.from_parts(method="GET", path="/mcp"))
    assert wsgi_get.status == 405

    def _call_tool(seq: int) -> None:
        headers, body = _stateless_mcp_request(
            "tools/call", request_id=seq, params={"name": "django_probe_loop", "arguments": {"seq": seq}}
        )
        wsgi_call = run_wsgi_callable(
            wrapped_wsgi,
            WsgiEnviron.from_parts(
                method="POST",
                path="/mcp",
                headers=headers,
                body=body,
            ),
        )
        assert wsgi_call.status == 200

    _call_tool(1)
    _call_tool(2)

    assert len(observed_loops) == 2
    assert observed_loops[0] == observed_loops[1]


def test_django_storage_deconstructs_and_requires_configuration(tmp_path: Path) -> None:
    """Django storage reconstructs through its public migration constructor."""
    with pytest.raises(ImproperConfigurationError):
        DjangoStorage()
    storage = DjangoStorage(LocalConfig(root=tmp_path), base_url="/media/")
    assert isinstance(storage, Storage)
    path, args, kwargs = cast("Any", storage).deconstruct()
    module, _, name = path.rpartition(".")
    restored = getattr(import_module(module), name)(*args, **kwargs)
    saved = restored.save("readme.txt", ContentFile(b"hello"))
    with restored.open(saved) as handle:
        assert isinstance(handle, File)
        assert handle.read() == b"hello"


@pytest.mark.parametrize("method", [DjangoStorage.aopen, DjangoStorage._open])
def test_django_storage_file_annotations_support_runtime_introspection(method: Any) -> None:
    """Runtime annotation resolution uses Django's concrete unsubscriptable File."""
    assert get_type_hints(method)["return"] is File


@pytest.mark.anyio
@pytest.mark.parametrize("backend", ["memory", "local"])
@pytest.mark.parametrize("consumer", ["field", "async"])
@pytest.mark.parametrize("name", ["pyproject.toml", "missing-from-cwd.txt"])
async def test_django_storage_reopens_through_native_store(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, backend: str, consumer: str, name: str
) -> None:
    """Closed Django files reopen their native key, including cwd name collisions."""
    directory = tmp_path / "cwd"
    directory.mkdir()
    (directory / "pyproject.toml").write_bytes(b"unrelated local file")
    monkeypatch.chdir(directory)
    config = MemoryConfig(namespace="field-reopen") if backend == "memory" else LocalConfig(root=tmp_path / "objects")
    storage = DjangoStorage(config, location="uploads")
    storage.save(name, b"native payload")
    handle = (
        FieldFile(cast("Any", None), FileField(storage=storage), name)
        if consumer == "field"
        else await storage.aopen(name)
    )
    handle.open("rb")
    assert handle.read() == b"native payload"
    handle.close()
    handle.open("rb")
    assert handle.read() == b"native payload"
    handle.close()


@pytest.mark.parametrize("backend", ["memory", "local"])
def test_django_storage_migration_writer_round_trips_configuration(tmp_path: Path, backend: str) -> None:
    """Django's migration serializer preserves config fields and storage options."""
    config = (
        MemoryConfig(namespace="migration-namespace")
        if backend == "memory"
        else LocalConfig(root=tmp_path, create_dirs=False)
    )
    storage = DjangoStorage(config, location="uploads", base_url="/media/", file_overwrite=True, expires_in=71)
    expression, imports = MigrationWriter.serialize(storage)
    namespace: dict[str, Any] = {}
    exec("\n".join(sorted(imports)), namespace)
    restored = eval(expression, namespace)
    assert isinstance(restored, Storage)
    assert isinstance(restored, DjangoStorage)
    _, args, kwargs = cast("Any", restored).deconstruct()
    assert args == (config,)
    assert kwargs == {"location": "uploads", "base_url": "/media/", "file_overwrite": True, "expires_in": 71}
    assert restored.store.options == storage.store.options
    saved = restored.save("migration.txt", ContentFile(b"migrated"))
    with restored.open(saved) as handle:
        assert handle.read() == b"migrated"
    assert restored.url(saved) == "/media/uploads/migration.txt"


def test_django_storage_migration_writer_preserves_provider_options() -> None:
    """Public config serialization retains provider options without contacting a cloud."""
    config = S3Config(
        bucket="migration-tests",
        region="eu-west-2",
        endpoint="http://storage.test:9000",
        access_key_id="fixture-access-key",
        secret_access_key="fixture-secret-key",
        session_token="fixture-session-token",
        virtual_hosted_style=True,
        allow_http=True,
    )
    expression, imports = MigrationWriter.serialize(config)
    namespace: dict[str, Any] = {}
    exec("\n".join(sorted(imports)), namespace)
    restored = eval(expression, namespace)
    assert restored == config
    assert restored.to_url_and_options() == config.to_url_and_options()


@pytest.mark.parametrize("config", [None, "", "   "])
def test_django_storage_rejects_empty_configuration(config: str | None) -> None:
    """Missing or blank configuration never creates an implicit memory store."""
    with pytest.raises(ImproperConfigurationError):
        DjangoStorage(config)


@pytest.mark.parametrize("target", ["uri", "sync", "async", "async_keyword", "precedence"])
def test_django_storage_explicit_targets_share_native_data(tmp_path: Path, target: str) -> None:
    """URI and explicit handle constructor forms use the selected native engine."""
    native = SyncObjectStore.from_local(tmp_path)
    if target == "uri":
        storage = DjangoStorage(native.url)
    elif target == "sync":
        storage = DjangoStorage(native)
    elif target == "async":
        storage = DjangoStorage(native.to_async())
    elif target == "async_keyword":
        storage = DjangoStorage(async_store=native.to_async())
    else:
        storage = DjangoStorage("", store=native, async_store=SyncObjectStore("memory://").to_async())
    assert storage.save("empty.bin", b"") == "empty.bin"
    assert native.exists("empty.bin")
    with storage.open("empty.bin") as handle:
        assert handle.read() == b""


def test_django_storage_named_text_content_file() -> None:
    """Django text files retain named-content saving and UTF-8 payloads."""
    storage = DjangoStorage(MemoryConfig())
    name = storage.save(None, ContentFile("héllo", name="named.txt"))
    assert name == "named.txt"
    with storage.open(name) as handle:
        assert handle.read() == "héllo".encode()


@pytest.mark.parametrize("module_name", ["vertebra.extensions.django", "vertebra.extensions.django.storage"])
def test_django_extension_modules_export_storage_adapter(module_name: str) -> None:
    """Django extension modules export the storage adapter and its registries."""
    exported = set(import_module(module_name).__all__)
    assert {"DjangoStorage", "SyncStorageRegistry", "AsyncStorageRegistry"} <= exported


@pytest.mark.parametrize(
    ("content", "expected"),
    [
        (b"raw-bytes", b"raw-bytes"),
        (bytearray(b"mutable-buffer"), b"mutable-buffer"),
        (memoryview(b"zero-copy-view"), b"zero-copy-view"),
        ("text-é", "text-é".encode()),
    ],
    ids=["bytes", "bytearray", "memoryview", "str"],
)
def test_django_storage_save_writes_buffers_and_text_directly(content: Any, expected: bytes) -> None:
    """Buffer and text payloads allocate a Django name and land in the store byte-for-byte."""
    storage = DjangoStorage(MemoryConfig(), location="uploads")
    first = storage.save("payload.bin", content)
    second = storage.save("payload.bin", content)
    assert first == "payload.bin"
    assert second != first
    assert storage.store.get("uploads/payload.bin") == expected
    with storage.open(second) as handle:
        assert handle.read() == expected


def test_django_storage_save_requires_name_for_buffer_payloads() -> None:
    """Anonymous buffer payloads fail before touching the store."""
    storage = DjangoStorage(MemoryConfig())
    with pytest.raises(ValueError, match="file name is required"):
        storage.save(None, b"anonymous")


@pytest.mark.anyio
@pytest.mark.parametrize(
    "payload", [b"anonymous", bytearray(b"anonymous"), "anonymous"], ids=["bytes", "bytearray", "str"]
)
async def test_django_storage_asave_requires_name_for_buffer_payloads(payload: bytes | bytearray | str) -> None:
    """Async anonymous buffer and text payloads fail with the same error as the sync path and write nothing."""
    store = SyncObjectStore("memory://")
    storage = DjangoStorage(store)
    with pytest.raises(ValueError, match="file name is required"):
        await storage.asave(None, payload)
    assert store.list() == []


def test_django_storage_save_streams_multi_chunk_uploads() -> None:
    """Multi-chunk uploads stream chunk by chunk and read back the exact concatenated bytes."""
    upload = _ChunkRecordingUpload(b"abcdefghijkl")
    assert upload.multiple_chunks() is True
    storage = DjangoStorage(MemoryConfig(), location="uploads")
    name = storage.save(None, upload)
    assert name == "upload.bin"
    assert upload.consumed == [b"abcd", b"efgh", b"ijkl"]
    with storage.open(name) as handle:
        assert handle.read() == b"abcdefghijkl"


def test_django_storage_naming_files_and_metadata(tmp_path: Path) -> None:
    """Native-backed files honor Django collision, namespace, and metadata contracts."""
    storage = DjangoStorage(LocalConfig(root=tmp_path), location="uploads", base_url="/media/")
    first = storage.save("sub/readme.txt", ContentFile(b"hello"))
    second = storage.save("sub/readme.txt", b"another")
    assert first != second
    with storage.open(first) as handle:
        assert isinstance(handle, File)
        assert handle.size == 5
        assert handle.read(2) == b"he"
        assert handle.seek(0) == 0
        assert handle.read() == b"hello"
    storage.save("root.txt", ContentFile(b"root"))
    storage.store.put("uploads-neighbor/outside.txt", b"outside")
    assert storage.listdir("") == (["sub"], ["root.txt"])
    assert storage.listdir("sub")[0] == []
    assert sorted(storage.listdir("sub")[1]) == sorted([Path(first).name, Path(second).name])
    assert storage.path("root.txt") == str(tmp_path / "uploads" / "root.txt")
    modified = storage.get_modified_time("root.txt")
    assert modified.tzinfo is not None
    offset = modified.utcoffset()
    assert offset is not None
    assert offset.total_seconds() == 0
    with pytest.raises(NotImplementedError):
        storage.get_created_time("root.txt")
    with pytest.raises(NotImplementedError):
        storage.get_accessed_time("root.txt")
    assert storage.url("a b.txt") == "/media/uploads/a%20b.txt"
    short = storage.save("a-very-long-filename.txt", b"short", max_length=18)
    assert len(short) <= 18
    with pytest.raises(SuspiciousFileOperation):
        storage.save("long.txt", b"short", max_length=2)
    overwrite = DjangoStorage(store=storage.store, location="uploads", file_overwrite=True)
    assert overwrite.save(first, ContentFile(b"new")) == first
    with overwrite.open(first) as handle:
        assert handle.read() == b"new"
    with pytest.raises(ValueError):
        storage.open(first, "wb")
    with pytest.raises(NotImplementedError):
        DjangoStorage(MemoryConfig()).path("root.txt")
    with pytest.raises(ValueError):
        DjangoStorage(MemoryConfig()).url("root.txt")


@pytest.mark.parametrize("name", ["../outside.txt", "sub/../../outside.txt", "/absolute.txt", r"..\outside.txt"])
@pytest.mark.parametrize("operation", ["open", "save", "delete", "exists", "size", "url", "path", "listdir"])
def test_django_storage_rejects_namespace_escape(tmp_path: Path, name: str, operation: str) -> None:
    """Every public file operation rejects traversal before adding its location."""
    storage = DjangoStorage(LocalConfig(root=tmp_path), location="uploads", base_url="/media/")
    args = (name, b"payload") if operation == "save" else (name,)
    with pytest.raises(SuspiciousFileOperation):
        getattr(storage, operation)(*args)


@pytest.mark.anyio
async def test_django_storage_async_files_collisions_streams_and_urls(tmp_path: Path) -> None:
    """Async operations preserve native writes and return seekable Django handles."""
    storage = DjangoStorage(LocalConfig(root=tmp_path), location="uploads", base_url="/media/")
    first = await storage.asave("async.bin", ContentFile(b"xyz"))
    second = await storage.asave("async.bin", b"second")
    assert first != second
    with await storage.aopen(first) as handle:
        assert isinstance(handle, File)
        assert handle.read() == b"xyz"
    assert await storage.aexists(first)
    assert await storage.asize(first) == 3
    assert await storage.aurl("a b.txt") == "/media/uploads/a%20b.txt"
    await storage.adelete(first)
    assert not await storage.aexists(first)
    short = await storage.asave("very-long-filename.txt", b"short", max_length=18)
    assert len(short) <= 18
    with pytest.raises(SuspiciousFileOperation):
        await storage.asave("long.txt", b"short", max_length=2)
    with pytest.raises(SuspiciousFileOperation):
        await storage.asave("../outside", b"bad")
    with pytest.raises(ValueError):
        await storage.aopen(second, "wb")

    async def chunks() -> Any:
        yield b"one"
        yield b"two"

    streamed = await storage.asave("stream.bin", chunks())
    with storage.open(streamed) as handle:
        assert handle.read() == b"onetwo"
    overwrite = DjangoStorage(async_store=storage.async_store, location="uploads", file_overwrite=True)
    assert await overwrite.asave(second, b"replaced") == second
    with await overwrite.aopen(second) as handle:
        assert handle.read() == b"replaced"
    text_name = await storage.asave(None, ContentFile("héllo", name="named.txt"))
    with await storage.aopen(text_name) as handle:
        assert handle.read() == "héllo".encode()


@pytest.mark.anyio
@pytest.mark.parametrize("operation", ["aopen", "asave", "adelete", "aexists", "asize", "aurl"])
async def test_django_storage_async_rejects_namespace_escape(operation: str) -> None:
    """Async file operations reject traversal without uploading or probing it."""
    storage = DjangoStorage(MemoryConfig(), location="uploads", base_url="/media/")
    args = ("../outside", b"bad") if operation == "asave" else ("../outside",)
    with pytest.raises(SuspiciousFileOperation):
        await getattr(storage, operation)(*args)


@pytest.mark.anyio
async def test_django_storage_signs_qualified_keys() -> None:
    """Configured native signing takes precedence and honors URL expiry."""
    store = SyncObjectStore(
        "memory://", signing=SigningConfig(hmac_secret="django-secret", endpoint="https://files.test")
    )
    storage = DjangoStorage(store=store, location="uploads", expires_in=37)
    before = int(time.time())
    signed = storage.url("a b.txt")
    assert store.verify_presigned_url(signed)
    assert "/uploads/a%20b.txt" in signed
    expiry = int(parse_qs(urlparse(signed).query)["X-Vtb-Expires"][0])
    assert before + 37 <= expiry <= int(time.time()) + 37
    before = int(time.time())
    async_signed = await storage.aurl("a b.txt", expire=71)
    assert store.verify_presigned_url(async_signed)
    expiry = int(parse_qs(urlparse(async_signed).query)["X-Vtb-Expires"][0])
    assert before + 71 <= expiry <= int(time.time()) + 71
    assert signed != async_signed


def test_django_storage_import_without_optional_django() -> None:
    """A missing optional Django dependency fails only when constructing storage."""
    script = """
import sys
sys.modules['django'] = None
from vertebra.extensions.django.storage import DjangoStorage
from vertebra.typing import MissingDependencyError
try:
    DjangoStorage('memory://')
except MissingDependencyError as exc:
    assert 'django' in str(exc)
else:
    raise AssertionError('missing Django accepted')
"""
    result = subprocess.run([sys.executable, "-c", script], capture_output=True, text=True, check=False)
    assert result.returncode == 0, result.stderr


def test_django_compiled_route_inherits_compiled_route_base() -> None:
    """Django CompiledRoute subclasses CompiledRouteBase."""
    assert issubclass(DjangoCompiledRoute, CompiledRouteBase)


if not settings.configured:
    settings.configure(
        INSTALLED_APPS=[
            "vertebra.extensions.django",
        ],
        TASKS={
            "default": {
                "BACKEND": "vertebra.extensions.django.tasks.TaskBackend",
            }
        },
    )
    django.setup()


class MultiplierService:
    def calc(self, x: int, y: int) -> int:
        return x * y


@task
def compute_sum_task(a: int, b: int) -> int:
    return a + b


_UNSET_MULTIPLIER_SERVICE: MultiplierService = cast("MultiplierService", None)


@task
async def async_mult_task(
    a: int,
    b: int,
    service: NamedDependency[MultiplierService] = _UNSET_MULTIPLIER_SERVICE,
) -> int:
    return service.calc(a, b)


def test_django_tasks_backend_and_worker_command() -> None:
    """Verify Django 6.0+ TaskBackend and vertebra_worker management command."""
    res = compute_sum_task.enqueue(15, 25)
    assert res.status == TaskResultStatus.READY

    call_command("vertebra_worker", "--once")

    updated = compute_sum_task.get_result(res.id)
    assert updated.status == TaskResultStatus.SUCCESSFUL
    assert updated.return_value == 40

    default_backend = cast(TaskBackend, task_backends["default"])
    previous_registry = default_backend._di_registry
    di_registry = DIRegistry([Provider.value(MultiplierService(), key="service")])
    default_backend._di_registry = di_registry
    try:
        res_async = asyncio.run(async_mult_task.aenqueue(6, 7))
        assert res_async.status == TaskResultStatus.READY

        call_command("vertebra_worker", "--once")

        updated_async = async_mult_task.get_result(res_async.id)
        assert updated_async.status == TaskResultStatus.SUCCESSFUL
        assert cast(Any, updated_async.return_value) == 42
    finally:
        default_backend._di_registry = previous_registry


@pytest.mark.anyio
@pytest.mark.parametrize("provide_app_context", [False, True])
async def test_django_task_backend_di_options_and_arun_next(provide_app_context: bool) -> None:
    """TaskBackend forwards di_registry and app_di_context options to QueueService and resolves task DI."""
    registry = DIRegistry([Provider.value(MultiplierService(), key="service")])
    registry.freeze()
    app_ctx = DIContext(registry, "app") if provide_app_context else None
    options: dict[str, Any] = {"di_registry": registry}
    if app_ctx is not None:
        options["app_di_context"] = app_ctx

    backend = TaskBackend(alias=f"di-test-{provide_app_context}", params={"OPTIONS": options})
    assert backend.di_registry is registry
    assert backend.app_di_context is app_ctx
    assert backend.queue_service.di_registry is registry
    assert backend.queue_service.app_di_context is app_ctx

    @backend.task("multiply_di")
    async def multiply_di(x: int, y: int, service: NamedDependency[MultiplierService]) -> int:
        return service.calc(x, y)

    if app_ctx is not None:
        async with app_ctx:
            await backend.aenqueue("multiply_di", 5, 9)
            result = await backend.arun_next()
            assert result == 45
    else:
        await backend.aenqueue("multiply_di", 5, 9)
        result = await backend.arun_next()
        assert result == 45
        await backend.queue_service.close()


@pytest.mark.anyio
async def test_django_cache_relative_ttl_and_zero_timeout_semantics() -> None:
    """CacheBackend passes relative TTL durations rather than epoch timestamps and honors <=0/None timeouts."""
    cache = CacheBackend("memory://", {"TIMEOUT": 60, "KEY_PREFIX": "ttltest"})
    recorded_ttls: list[float | None] = []
    orig_sync_store = cache._sync_store

    class _ProxySyncStore:
        def __init__(self, inner: Any) -> None:
            self._inner = inner

        def set(self, key: str, value: bytes, *, ttl: float | None = None) -> None:
            recorded_ttls.append(ttl)
            self._inner.set(key, value, ttl=ttl)

        def __getattr__(self, name: str) -> Any:
            return getattr(self._inner, name)

    cast(Any, cache)._sync_store = _ProxySyncStore(orig_sync_store)
    try:
        cache.set("default_ttl", "v1", timeout=DEFAULT_TIMEOUT)
        cache.set("explicit_ttl", "v2", timeout=30)
        cache.set("delta_ttl", "v3", timeout=dt.timedelta(seconds=45))
        cache.set("forever_ttl", "v4", timeout=None)

        assert recorded_ttls == [60.0, 30.0, 45.0, None]
        assert cache.get("forever_ttl") == "v4"

        cache.set("default_ttl", "expired", timeout=0)
        assert cache.get("default_ttl") is None

        cache.set("explicit_ttl", "expired", timeout=-5)
        assert cache.get("explicit_ttl") is None

        assert cache.add("forever_ttl", "dup", timeout=0) is False
        assert cache.get("forever_ttl") == "v4"
        assert cache.add("never_stored", "skip", timeout=0) is True
        assert cache.get("never_stored") is None

        assert cache.touch("forever_ttl", timeout=0) is True
        assert cache.get("forever_ttl") is None
        assert cache.touch("forever_ttl", timeout=0) is False

        cache.set_many({"m1": 1, "m2": 2}, timeout=30)
        assert cache.get("m1") == 1
        cache.set_many({"m1": 10, "m2": 20}, timeout=0)
        assert cache.get("m1") is None
        assert cache.get("m2") is None

        await cache.aset("async_forever", "av", timeout=None)
        assert await cache.aget("async_forever") == "av"
        assert await cache.aadd("async_forever", "dup", timeout=0) is False
        assert await cache.aadd("async_skip", "skip", timeout=-1) is True
        assert await cache.aget("async_skip") is None
        assert await cache.atouch("async_forever", timeout=0) is True
        assert await cache.aget("async_forever") is None
        assert await cache.atouch("async_forever", timeout=0) is False
    finally:
        cache.close()
        await cache.aclose()


def test_django_database_wrapper_cursor_select_to_arrow_and_schema(tmp_path: Path) -> None:
    """select_to_arrow and select_to_schema execute SQL via self.cursor() when rows is None."""
    sqlite_wrapper = SQLiteDatabaseWrapper({"NAME": str(tmp_path / "django_select_cursor.db")})
    try:
        with sqlite_wrapper.cursor() as cur:
            cur.execute("CREATE TABLE orders (id INTEGER PRIMARY KEY, sku TEXT NOT NULL, qty INTEGER NOT NULL)")
            cur.execute("INSERT INTO orders (id, sku, qty) VALUES (?, ?, ?)", [1, "A-100", 10])
            cur.execute("INSERT INTO orders (id, sku, qty) VALUES (?, ?, ?)", [2, "B-200", 5])
            cur.execute("INSERT INTO orders (id, sku, qty) VALUES (?, ?, ?)", [3, "C-300", 1])

        arrow_tbl = sqlite_wrapper.select_to_arrow(
            "SELECT id, sku, qty FROM orders WHERE qty >= ? ORDER BY id",
            [5],
        )
        assert isinstance(arrow_tbl, pa.Table)
        assert arrow_tbl.num_rows == 2
        assert arrow_tbl.column_names == ["id", "sku", "qty"]
        assert arrow_tbl.to_pylist() == [
            {"id": 1, "sku": "A-100", "qty": 10},
            {"id": 2, "sku": "B-200", "qty": 5},
        ]

        empty_tbl = sqlite_wrapper.select_to_arrow(
            "SELECT id, sku, qty FROM orders WHERE qty > ?",
            [999],
        )
        assert isinstance(empty_tbl, pa.Table)
        assert empty_tbl.num_rows == 0
        assert empty_tbl.column_names == ["id", "sku", "qty"]

        structs = sqlite_wrapper.select_to_schema(
            "SELECT id, sku, qty FROM orders WHERE qty >= ? ORDER BY id",
            [5],
            schema_type=OrderRecord,
        )
        assert structs == [
            OrderRecord(id=1, sku="A-100", qty=10),
            OrderRecord(id=2, sku="B-200", qty=5),
        ]
    finally:
        sqlite_wrapper.close()


def test_django_app_config_create_setup_and_root_urlconf_dispatch(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify AppConfig.create, django.setup registry entry, zero-arg init, and ROOT_URLCONF plugin dispatch."""
    live_cfg = cast("VertebraAppConfig", apps.get_app_config("vertebra_django"))
    assert isinstance(live_cfg, AppConfig)
    assert live_cfg.label == "vertebra_django"
    assert isinstance(live_cfg.plugin, VertebraPlugin)

    direct_cfg = VertebraAppConfig()
    assert isinstance(direct_cfg, AppConfig)
    assert direct_cfg.name == "vertebra.extensions.django"
    assert direct_cfg.label == "vertebra_django"

    def ping_view(request: Request) -> dict[str, str]:
        _ = request
        return {"status": "ok"}

    vertebra_view(ping_view, methods=("GET",))

    urlconf_mod = ModuleType("test_vertebra_root_urlconf")
    cast("Any", urlconf_mod).urlpatterns = [_MockURLPattern("health/", ping_view, name="health")]
    monkeypatch.setitem(sys.modules, "test_vertebra_root_urlconf", urlconf_mod)
    monkeypatch.setattr(settings, "ROOT_URLCONF", "test_vertebra_root_urlconf", raising=False)
    monkeypatch.setattr(settings, "VERTEBRA", {"compile_routes": True, "enable_fastpath": True}, raising=False)

    created_cfg = cast("VertebraAppConfig", AppConfig.create("vertebra.extensions.django.apps.VertebraAppConfig"))
    assert isinstance(created_cfg, AppConfig)
    assert created_cfg.label == "vertebra_django"
    created_cfg.ready()
    assert created_cfg.plugin is not None
    resp = created_cfg.plugin.handle_request(Request.from_parts(method="GET", path="/health/"))
    assert resp.status == 200
    assert decode_json(bytes(resp.body)) == {"status": "ok"}


def test_django_email_backend_base_class_open_close_and_zero_deprecation_warnings() -> None:
    """Verify EmailBackend subclasses BaseEmailBackend with suppress_send=False default and zero 2028 warnings."""
    default_backend = EmailBackend()
    assert isinstance(default_backend, BaseEmailBackend)
    assert default_backend.suppress_send is False

    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        backend = EmailBackend(
            host="localhost",
            port=25,
            username="test-user",
            password="test-token-placeholder",
            use_tls=False,
            fail_silently=False,
            suppress_send=True,
            alias="default",
        )
        assert backend.open() is False
        django_msg = DjangoEmailMessage(
            subject="Order Ready",
            body="Dispatched",
            from_email="noreply@example.com",
            to=["customer@example.com"],
        )
        assert backend.send_messages([django_msg]) == 1
        assert len(backend.outbox) == 1
        assert backend.outbox[0].subject == "Order Ready"
        assert backend.outbox[0].to == ("customer@example.com",)
        backend.close()

    warning_cls = cast("type[Warning]", getattr(django_deprecation, "RemovedInDjango2028Warning", DeprecationWarning))
    deprecations = [w for w in caught if issubclass(w.category, warning_cls)]
    assert deprecations == []

    live_backend = EmailBackend(
        suppress_send=False,
        config=EmailConfig(backend="resend", api_key="test-token-placeholder"),
    )
    assert live_backend.open() is True
    assert live_backend.open() is False
    live_backend.close()
    assert live_backend.open() is True
    live_backend.close()


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("timeout", "expected_present"),
    [
        (0.5, True),
        (30, True),
        (dt.timedelta(seconds=45), True),
        (None, True),
        (0, False),
        (-1, False),
    ],
    ids=["float", "int", "timedelta", "none", "zero", "negative"],
)
async def test_django_cache_backend_ttl_variants_and_shared_memory_consistency(
    timeout: float | int | dt.timedelta | None,
    expected_present: bool,
) -> None:
    """Verify CacheBackend accepts float, int, timedelta, and None TTLs and shares memory:// state."""
    cache = CacheBackend("memory://", {"TIMEOUT": 0.5, "KEY_PREFIX": "ttl_variant"})
    try:
        assert cache.default_timeout == 0.5
        cache.set("sync_key", {"ok": True}, timeout=timeout)
        assert (await cache.aget("sync_key") is not None) is expected_present
        await cache.aset("async_key", {"ok": "async"}, timeout=timeout)
        assert (cache.get("async_key") is not None) is expected_present
    finally:
        cache.close()
        await cache.aclose()


@pytest.mark.anyio
async def test_django_adapters_delegate_to_neutral_framework_modules_and_security_middleware() -> None:
    """Verify Django adapters re-export neutral modules and enforce SecurityBridge middleware."""
    assert JWKSVerifier is NeutralJWKSVerifier
    assert SyncStorageRegistry is NeutralSyncStorageRegistry
    assert AsyncStorageRegistry is NeutralAsyncStorageRegistry
    assert ViteBridge is NeutralViteBridge
    assert ViteConfig is NeutralViteConfig

    secret = "test-token-placeholder-32-bytes-minimum"
    token = jwt.encode(
        {"sub": "django-user", "exp": int(time.time()) + 300},
        secret,
        algorithm="HS256",
    )
    sec = SecurityBridge(jwt_secret=secret, rate_limit_capacity=2, rate_limit_refill=0.0)
    middleware = sec.create_middleware(lambda req: SimpleNamespace(status_code=200, principal=req.vertebra_principal))

    authed_req = SimpleNamespace(META={"REMOTE_ADDR": "10.0.0.1", "HTTP_AUTHORIZATION": f"Bearer {token}"})
    ok_resp = middleware(authed_req)
    assert ok_resp.status_code == 200
    assert ok_resp.principal.sub == "django-user"

    unauth_req = SimpleNamespace(META={"REMOTE_ADDR": "10.0.0.1"})
    unauth_resp = middleware(unauth_req)
    assert unauth_resp.status_code == 401

    limited_resp = middleware(authed_req)
    assert limited_resp.status_code == 429

    layer = ChannelLayer()
    await layer.send("orders.events", {"type": "created", "id": 1})
    assert await layer.receive("orders.events") == {"type": "created", "id": 1}
    await layer.aclose()

    clear_vite_bridges()
    try:
        bridge = attach_vite(config=ViteConfig(dev_mode=True, dev_server_url="http://localhost:5173"))
        assert "@vite/client" in bridge.hmr_client_tag()
        assert "http://localhost:5173/src/main.ts" in bridge.asset_tags("src/main.ts")
    finally:
        clear_vite_bridges()


def test_django_extension_subprocess_isolation_without_cross_imports() -> None:
    """All non-DB Django modules import cleanly when django, litestar, flask, and alchemy are blocked."""
    script = """
import importlib
import sys

for blocked in (
    "django",
    "litestar",
    "flask",
    "alchemy",
    "vertebra.extensions.litestar",
    "vertebra.extensions.flask",
    "vertebra.extensions.alchemy",
):
    sys.modules[blocked] = None

modules = (
    "vertebra.extensions.django",
    "vertebra.extensions.django.apps",
    "vertebra.extensions.django.cache",
    "vertebra.extensions.django.channels",
    "vertebra.extensions.django.checks",
    "vertebra.extensions.django.config",
    "vertebra.extensions.django.drf",
    "vertebra.extensions.django.fastpath",
    "vertebra.extensions.django.mail",
    "vertebra.extensions.django.mcp",
    "vertebra.extensions.django.ninja",
    "vertebra.extensions.django.offload",
    "vertebra.extensions.django.openapi",
    "vertebra.extensions.django.orm",
    "vertebra.extensions.django.plugin",
    "vertebra.extensions.django.router",
    "vertebra.extensions.django.security",
    "vertebra.extensions.django.storage",
    "vertebra.extensions.django.tasks",
    "vertebra.extensions.django.templates",
    "vertebra.extensions.django.templatetags.vertebra_vite",
    "vertebra.extensions.django.vite",
    "vertebra.extensions.django.management.commands.vertebra_worker",
)
for mod_name in modules:
    importlib.import_module(mod_name)

from vertebra.extensions.django.management.commands.vertebra_worker import Command
from vertebra.typing import MissingDependencyError

try:
    Command()
except MissingDependencyError as exc:
    assert "django" in str(exc)
else:
    raise AssertionError("Expected MissingDependencyError when invoking Command without django")
"""
    result = subprocess.run([sys.executable, "-c", script], capture_output=True, text=True, check=False)
    assert result.returncode == 0, result.stderr


def test_django_worker_command_inherits_base_command() -> None:
    """Vertebra worker Command inherits from Django BaseCommand when Django is installed."""
    assert issubclass(VertebraWorkerCommand, BaseCommand)
    cmd = VertebraWorkerCommand()
    assert isinstance(cmd, BaseCommand)


@pytest.mark.parametrize(
    ("bridge_kwargs", "claims", "expected_status"),
    [
        pytest.param(
            {"issuer": "https://auth.example.test", "audience": "orders-api"},
            {"iss": "https://auth.example.test", "aud": "orders-api"},
            200,
            id="expected-issuer-and-audience",
        ),
        pytest.param({"audience": "orders-api"}, {"aud": "billing-api"}, 401, id="another-audience"),
        pytest.param(
            {"issuer": "https://auth.example.test"},
            {"iss": "https://evil.example.test"},
            401,
            id="another-issuer",
        ),
        pytest.param({}, {"aud": "billing-api"}, 401, id="audience-carried-but-none-expected"),
    ],
)
def test_django_security_bridge_checks_jwt_issuer_and_audience(
    bridge_kwargs: dict[str, Any], claims: dict[str, Any], expected_status: int
) -> None:
    """SecurityBridge passes issuer and audience to JWTAuthGuard and answers 401 for another issuer or audience."""
    secret = "test-token-placeholder-32-bytes-minimum"
    token = jwt.encode({"sub": "django-user", "exp": int(time.time()) + 300, **claims}, secret, algorithm="HS256")
    bridge = SecurityBridge(jwt_secret=secret, **bridge_kwargs)
    middleware = bridge.create_middleware(lambda _request: SimpleNamespace(status_code=200))
    request = SimpleNamespace(META={"REMOTE_ADDR": "10.0.0.1", "HTTP_AUTHORIZATION": f"Bearer {token}"})
    assert middleware(request).status_code == expected_status


@pytest.mark.parametrize("bridge_kwargs", [{"issuer": "https://auth.example.test"}, {"audience": "orders-api"}])
def test_django_security_bridge_rejects_issuer_or_audience_without_jwt_secret(bridge_kwargs: dict[str, Any]) -> None:
    """SecurityBridge refuses issuer or audience when no jwt_secret builds the guard that would check them."""
    with pytest.raises(ValueError, match="require jwt_secret"):
        SecurityBridge(**bridge_kwargs)


def test_django_extension_omits_deprecated_default_app_config() -> None:
    """The Django extension package omits deprecated default_app_config."""
    django_ext = import_module("vertebra.extensions.django")
    assert not hasattr(django_ext, "default_app_config")
    assert "default_app_config" not in django_ext.__all__


@pytest.mark.anyio
async def test_django_fastpath_is_strictly_opt_in_and_returns_none_without_opt_in_routes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Regular Django views never bypass middleware and FastPath.from_app returns None when none opt in."""

    def regular_view(request: Request) -> dict[str, str]:
        _ = request
        return {"bypassed": "should-not-run"}

    plain_patterns = [_MockURLPattern("secret/", regular_view, name="secret")]
    assert FastPath.from_app(SimpleNamespace(urlpatterns=plain_patterns)) is None

    compiler = RouteCompiler(urlpatterns=plain_patterns)
    fp = FastPath(compiler)
    assert fp.dispatch(Request.from_parts(method="GET", path="/secret/")) is None
    assert fp.dispatch_wsgi({"REQUEST_METHOD": "GET", "PATH_INFO": "/secret/"}, lambda _s, _h: None) is None
    assert await fp.dispatch_async({"type": "http", "method": "GET", "path": "/secret/"}, None, None) is None

    @vertebra_view(methods=("GET",))
    def opted_in(request: Request) -> dict[str, str]:
        _ = request
        return {"ok": "yes"}

    urlconf_mod = ModuleType("test_fp_root_urlconf")
    cast("Any", urlconf_mod).urlpatterns = [_MockURLPattern("ping/", opted_in, name="ping")]
    monkeypatch.setitem(sys.modules, "test_fp_root_urlconf", urlconf_mod)
    monkeypatch.setattr(settings, "ROOT_URLCONF", "test_fp_root_urlconf", raising=False)
    from_settings = FastPath.from_app(SimpleNamespace(urlconf=None))
    assert from_settings is not None
    resp = from_settings.dispatch(Request.from_parts(method="GET", path="/ping/"))
    assert resp is not None
    assert decode_json(bytes(resp.body)) == {"ok": "yes"}


@pytest.mark.anyio
async def test_django_fastpath_dispatch_async_preserves_headers_query_and_scheme() -> None:
    """ASGI fastpath populates headers, query string, TLS scheme, and path params on Request."""
    captured: dict[str, Any] = {}

    @vertebra_view(methods=("GET",))
    async def inspect_view(request: Request, item_id: int) -> dict[str, Any]:
        captured["headers"] = request.headers_dict()
        captured["query"] = request.query
        captured["item_id"] = item_id
        captured["path"] = request.path
        return {"ok": True}

    fp = FastPath.from_app(SimpleNamespace(urlpatterns=[_MockURLPattern("items/<int:item_id>/", inspect_view)]))
    assert fp is not None
    scope = {
        "type": "http",
        "method": "GET",
        "scheme": "https",
        "path": "/items/42/",
        "query_string": b"page=2&sort=asc",
        "headers": [(b"x-trace-id", b"abc-123"), (b"host", b"api.example.test")],
    }
    outcome = await fp.dispatch_async(scope, None, None, body=b"")
    assert outcome is not None
    status, _headers, _body = outcome
    assert status == 200
    assert captured["item_id"] == 42
    assert captured["path"] == "/items/42/"
    assert captured["query"] == "page=2&sort=asc"
    assert captured["headers"]["x-trace-id"] == "abc-123"


def test_msgspec_view_instantiates_per_request_by_default() -> None:
    """MsgspecView creates a fresh instance per request unless stateless=True is set."""

    class StatefulView(MsgspecView):
        instances: ClassVar[list[StatefulView]] = []

        def get(self, request: Request) -> dict[str, int]:
            _ = request
            type(self).instances.append(self)
            return {"count": len(type(self).instances)}

    fp = FastPath.from_app(SimpleNamespace(urlpatterns=[_MockURLPattern("stateful/", StatefulView.as_view())]))
    assert fp is not None
    assert fp.dispatch(Request.from_parts(method="GET", path="/stateful/")) is not None
    assert fp.dispatch(Request.from_parts(method="GET", path="/stateful/")) is not None
    assert len(StatefulView.instances) == 2
    assert StatefulView.instances[0] is not StatefulView.instances[1]


def test_django_fastpath_preserves_set_cookie_skips_streaming_and_maps_decode_errors() -> None:
    """FastPath emits all Set-Cookie headers, falls back on StreamingHttpResponse, and maps bad JSON to 400."""

    @vertebra_view(methods=("GET",))
    def cookie_view(request: Request) -> HttpResponse:
        _ = request
        response = HttpResponse("ok", status=201)
        response.set_cookie("sessionid", "abc")
        response.set_cookie("csrftoken", "xyz")
        return response

    @vertebra_view(methods=("GET",))
    def stream_view(request: Request) -> StreamingHttpResponse:
        _ = request
        return StreamingHttpResponse(iter([b"chunk-1", b"chunk-2"]))

    @vertebra_view(methods=("POST",))
    def create_view(body: OrderInput) -> dict[str, Any]:
        return {"sku": body.sku}

    patterns = [
        _MockURLPattern("cookies/", cookie_view),
        _MockURLPattern("stream/", stream_view),
        _MockURLPattern("create/", create_view),
    ]
    fp = FastPath.from_app(SimpleNamespace(urlpatterns=patterns))
    assert fp is not None

    recorded_status: list[str] = []
    recorded_headers: list[list[tuple[str, str]]] = []

    def _sr(status: str, headers: list[tuple[str, str]]) -> None:
        recorded_status.append(status)
        recorded_headers.append(headers)

    chunks = fp.dispatch_wsgi({"REQUEST_METHOD": "GET", "PATH_INFO": "/cookies/"}, _sr)
    assert chunks == [b"ok"]
    assert recorded_status[0] == "201 Created"
    cookie_vals = [v for k, v in recorded_headers[0] if k == "set-cookie"]
    assert len(cookie_vals) == 2
    assert any("sessionid=abc" in c for c in cookie_vals)
    assert any("csrftoken=xyz" in c for c in cookie_vals)

    assert fp.dispatch(Request.from_parts(method="GET", path="/stream/")) is None

    bad_req = Request.from_parts(method="POST", path="/create/", body=b"{not-json")
    bad_resp = fp.dispatch(bad_req)
    assert bad_resp is not None
    assert bad_resp.status == 400

    oversized_env = {
        "REQUEST_METHOD": "POST",
        "PATH_INFO": "/create/",
        "CONTENT_LENGTH": str(20 * 1024 * 1024),
        "wsgi.input": io.BytesIO(b"{}"),
    }
    status_lines: list[str] = []
    fp.dispatch_wsgi(oversized_env, lambda s, _h: status_lines.append(s))
    assert status_lines == [http_status_line(413)]
    assert status_lines[0].startswith("413 ")
    assert not status_lines[0].endswith("ERROR")
    assert http_status_line(404) == "404 Not Found"
    assert http_status_line(599) == "599 ERROR"


@pytest.mark.parametrize(
    ("path", "expected_name", "expected_params"),
    [
        ("/items/123/", "by_int", {"id": "123"}),
        ("/items/my-slug/", "by_slug", {"slug": "my-slug"}),
        ("/items/550e8400-e29b-41d4-a716-446655440000/", "by_uuid", {"uid": "550e8400-e29b-41d4-a716-446655440000"}),
        ("/files/report-77.json", "inline", {"num": "77"}),
    ],
    ids=["int", "slug", "uuid", "inline-param"],
)
def test_django_route_compiler_typed_and_inline_patterns(
    path: str,
    expected_name: str,
    expected_params: dict[str, str],
) -> None:
    """RouteCompiler enforces typed converters so int does not shadow uuid or slug and supports inline params."""

    def _noop() -> None:
        return None

    patterns = [
        _MockURLPattern("items/<int:id>/", _noop, name="by_int"),
        _MockURLPattern("items/<uuid:uid>/", _noop, name="by_uuid"),
        _MockURLPattern("items/<slug:slug>/", _noop, name="by_slug"),
        _MockURLPattern("files/report-<int:num>.json", _noop, name="inline"),
    ]
    compiler = RouteCompiler(urlpatterns=patterns)
    matched = compiler.router.match_route("GET", path)
    assert matched is not None
    handler_id, params = matched
    assert compiler.entries_by_id[handler_id].name == expected_name
    assert params == expected_params
    assert compiler.router.match_route("HEAD", path) is not None
    assert compiler.router.match_route("OPTIONS", path) is not None


def test_django_offload_middlewares_safety_cors_static_and_compression(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """offload_middlewares supports tuple STATICFILES_DIRS, CDN URLs, full CORS, WhiteNoise, and gated stripping."""
    static_root = tmp_path / "static_root"
    extra_dir = tmp_path / "extra"
    prefixed_dir = tmp_path / "vendor"
    wn_root = tmp_path / "wn_root"
    static_root.mkdir()
    extra_dir.mkdir()
    prefixed_dir.mkdir()
    wn_root.mkdir()

    cfg = SimpleNamespace(
        MIDDLEWARE=[
            "django.middleware.security.SecurityMiddleware",
            "django_compression_middleware.middleware.CompressionMiddleware",
            "corsheaders.middleware.CorsMiddleware",
            "whitenoise.middleware.WhiteNoiseMiddleware",
        ],
        STATIC_URL="/static/",
        STATIC_ROOT=str(static_root),
        STATICFILES_DIRS=[str(extra_dir), ("vendor", str(prefixed_dir))],
        WHITENOISE_MAX_AGE=31536000,
        WHITENOISE_ROOT=str(wn_root),
        WHITENOISE_INDEX_FILE=True,
        CORS_ALLOWED_ORIGINS=["https://app.example.test"],
        CORS_ALLOWED_ORIGIN_REGEXES=[r"^https://.*\.example\.test$", r"^https://partner\.test$"],
        CORS_ALLOW_METHODS=["GET", "POST"],
        CORS_ALLOW_HEADERS=["Authorization", "Content-Type"],
        CORS_EXPOSE_HEADERS=["X-Request-Id"],
        CORS_ALLOW_CREDENTIALS=True,
    )
    monkeypatch.delenv("VERTEBRA_SERVER_ACTIVE", raising=False)
    monkeypatch.delenv("VERTEBRA_RUST_OFFLOAD", raising=False)
    plan_inactive = offload_middlewares(cfg)
    assert plan_inactive.compression is not None
    assert plan_inactive.compression.backend == "zstd"
    assert plan_inactive.cors is not None
    assert plan_inactive.cors.allow_methods == ("GET", "POST")
    assert plan_inactive.cors.allow_headers == ("Authorization", "Content-Type")
    assert plan_inactive.cors.expose_headers == ("X-Request-Id",)
    assert plan_inactive.cors.allow_origin_regex == r"(?:^https://.*\.example\.test$)|(?:^https://partner\.test$)"
    prefixes = {m.path_prefix: m for m in plan_inactive.static_mounts}
    assert set(prefixes) == {"/static", "/static/vendor", "/"}
    assert prefixes["/"].html_mode is True
    assert prefixes["/static"].headers == {"cache-control": "public, max-age=31536000"}
    assert len(cfg.MIDDLEWARE) == 4

    monkeypatch.setenv("VERTEBRA_SERVER_ACTIVE", "1")
    offload_middlewares(cfg)
    assert cfg.MIDDLEWARE == ["django.middleware.security.SecurityMiddleware"]

    unsafe_cors = SimpleNamespace(
        MIDDLEWARE=["corsheaders.middleware.CorsMiddleware"],
        CORS_ALLOW_ALL_ORIGINS=True,
        CORS_ALLOW_CREDENTIALS=True,
        STATIC_URL="https://cdn.example.test/static/",
        STATIC_ROOT=str(static_root),
    )
    unsafe_plan = offload_middlewares(unsafe_cors, rust_offload_active=True)
    assert unsafe_plan.cors is None
    assert unsafe_plan.static_mounts == ()
    assert unsafe_cors.MIDDLEWARE == ["corsheaders.middleware.CorsMiddleware"]


@pytest.mark.parametrize(
    "engine",
    ["mssql", "django_duckdb.backend", "django_bigquery.backend"],
)
def test_django_plugin_allows_third_party_non_vertebra_db_backends(engine: str) -> None:
    """Non-Vertebra third-party DB backends are not rejected when Vertebra acts as the HTTP server."""
    plugin = VertebraPlugin(settings={"DATABASES": {"default": {"ENGINE": engine}}})
    assert plugin.config is not None


def test_django_system_checks_warn_on_threads_and_unsafe_cors(monkeypatch: pytest.MonkeyPatch) -> None:
    """check_vertebra_settings emits W001 for high WSGI threads with persistent CONN_MAX_AGE and W002 for CORS."""
    monkeypatch.setattr(settings, "VERTEBRA_WSGI_THREADS", 32, raising=False)
    monkeypatch.setattr(
        settings, "DATABASES", {"default": {"ENGINE": "django.db.backends.sqlite3", "CONN_MAX_AGE": 60}}, raising=False
    )
    monkeypatch.setattr(settings, "CORS_ALLOW_ALL_ORIGINS", True, raising=False)
    monkeypatch.setattr(settings, "CORS_ALLOW_CREDENTIALS", True, raising=False)
    ids = {w.id for w in check_vertebra_settings()}
    assert {"vertebra.W001", "vertebra.W002"} <= ids


@pytest.mark.anyio
async def test_django_security_bridge_enforces_jwks_verifier() -> None:
    """SecurityBridge middleware enforces jwks_verifier when configured for both sync and async views."""

    class _FakeJWKS:
        def __init__(self, *, mode: str = "ok") -> None:
            self.mode = mode

        def verify_token_sync(self, token: str) -> AuthenticatedPrincipal:
            if self.mode == "unavailable":
                raise JWKSUnavailableError("jwks offline")
            if token != "good-token":
                raise ValueError("bad signature")
            return AuthenticatedPrincipal(sub="jwks-user", scopes=("read",))

        async def verify_header(self, header: str | None) -> AuthenticatedPrincipal | None:
            if not header or not header.startswith("Bearer "):
                return None
            return self.verify_token_sync(header.split(" ", 1)[1])

    bridge = SecurityBridge(jwks_verifier=cast("Any", _FakeJWKS()), rate_limit_capacity=20)
    sync_mw = bridge.create_middleware(lambda req: SimpleNamespace(status_code=200, sub=req.vertebra_principal.sub))
    assert sync_mw(SimpleNamespace(META={"REMOTE_ADDR": "1.1.1.1"})).status_code == 401
    assert (
        sync_mw(SimpleNamespace(META={"REMOTE_ADDR": "1.1.1.1", "HTTP_AUTHORIZATION": "Bearer bad"})).status_code == 401
    )
    ok = sync_mw(SimpleNamespace(META={"REMOTE_ADDR": "1.1.1.1", "HTTP_AUTHORIZATION": "Bearer good-token"}))
    assert ok.status_code == 200
    assert ok.sub == "jwks-user"

    down_bridge = SecurityBridge(jwks_verifier=cast("Any", _FakeJWKS(mode="unavailable")), rate_limit_capacity=10)
    down_mw = down_bridge.create_middleware(lambda _req: SimpleNamespace(status_code=200))
    assert (
        down_mw(SimpleNamespace(META={"REMOTE_ADDR": "1.1.1.2", "HTTP_AUTHORIZATION": "Bearer good-token"})).status_code
        == 503
    )

    async def _async_view(req: Any) -> Any:
        return SimpleNamespace(status_code=200, sub=req.vertebra_principal.sub)

    async_mw = bridge.create_middleware(_async_view)
    assert (await async_mw(SimpleNamespace(META={"REMOTE_ADDR": "1.1.1.3"}))).status_code == 401
    async_ok = await async_mw(
        SimpleNamespace(META={"REMOTE_ADDR": "1.1.1.3", "HTTP_AUTHORIZATION": "Bearer good-token"})
    )
    assert async_ok.status_code == 200
    assert async_ok.sub == "jwks-user"


def test_django_db_backends_escape_credentials_unix_sockets_and_options() -> None:
    """PostgreSQL, MySQL, Oracle, and Spanner backends escape DSN credentials, handle sockets, and apply options."""
    pg = PostgresDatabaseWrapper(
        {
            "USER": "app@user",
            "PASSWORD": "p:a/s#s%w",
            "HOST": "/var/run/postgresql",
            "PORT": 5432,
            "NAME": "my db",
            "TIME_ZONE": "UTC",
            "OPTIONS": {"sslmode": "require", "connect_timeout": 5, "application_name": "dj-app"},
        }
    )
    pg_cfg = pg.get_connection_params()["config"]
    assert "app%40user:p%3Aa%2Fs%23s%25w@" in pg_cfg.dsn
    assert "host=%2Fvar%2Frun%2Fpostgresql" in pg_cfg.dsn
    assert "sslmode=require" in pg_cfg.dsn
    assert "connect_timeout=5" in pg_cfg.dsn
    assert pg_cfg.application_name == "dj-app"
    assert pg_cfg.session_gucs["TimeZone"] == "UTC"

    pg_direct = PostgresDatabaseWrapper(
        {
            "HOST": "ignored-host",
            "OPTIONS": {"dsn": "postgresql://direct-user@10.9.8.7:5432/directdb"},
        }
    )
    assert pg_direct.get_connection_params()["config"].dsn == "postgresql://direct-user@10.9.8.7:5432/directdb"

    my = MySQLDatabaseWrapper(
        {
            "USER": "u@1",
            "PASSWORD": "p:2/3",
            "HOST": "/tmp/mysql.sock",
            "NAME": "shop",
            "OPTIONS": {"sslmode": "require", "connect_timeout": 7},
        }
    )
    my_cfg = my.get_connection_params()["config"]
    assert "u%401:p%3A2%2F3@" in my_cfg.dsn
    assert my_cfg.unix_socket == "/tmp/mysql.sock"
    assert my_cfg.ssl_mode == "require"
    assert my_cfg.connect_timeout == 7.0

    ora = OracleDatabaseWrapper(
        {"USER": "o@user", "PASSWORD": "s:e/c#r", "HOST": "ora.test", "PORT": 1521, "NAME": "PDB1"}
    )
    ora_cfg = ora.get_connection_params()["config"]
    assert "o%40user:s%3Ae%2Fc%23r@" in ora_cfg.dsn
    assert ora.ops.max_name_length() == 128

    spanner = object.__new__(SpannerDatabaseWrapper)
    spanner.settings_dict = {"NAME": "projects/p1/instances/i1/databases/d1", "OPTIONS": {}}
    spanner._share_pool = True
    sentinel_broker = object()
    spanner._broker = sentinel_broker
    assert spanner.get_connection_params()["config"].broker is sentinel_broker


@pytest.mark.parametrize(
    ("raw_sql", "expected"),
    [
        ("SELECT %s, 10 %% 3", "SELECT ?, 10 % 3"),
        ("SELECT CONCAT('%%', %s, '%%')", "SELECT CONCAT('%', ?, '%')"),
        ("SELECT 'literal %s', %s", "SELECT 'literal %s', ?"),
        ("SELECT %s -- comment %s\n# hash %s\n/* block %s */", "SELECT ? -- comment %s\n# hash %s\n/* block %s */"),
    ],
    ids=["mod-unescape", "like-concat", "quoted-literal", "comments"],
)
def test_mysql_format_to_qmark_escaping_and_comments(raw_sql: str, expected: str) -> None:
    """MySQL _format_to_qmark translates unquoted %s, unescapes %%, and preserves comments and literals."""
    assert _format_to_qmark(raw_sql) == expected
    assert _format_to_qmark.cache_info().maxsize == 2048


def test_oracle_and_spanner_placeholder_cursor_wrappers() -> None:
    """Oracle (:arg0) and Spanner (@p0) cursor wrappers translate positional %s binds with LRU caching."""
    ora_sql, ora_count = _format_to_named("SELECT * FROM t WHERE a = %s AND b = %s -- %s\nAND c LIKE '%%x'")
    assert ora_sql == "SELECT * FROM t WHERE a = :arg0 AND b = :arg1 -- %s\nAND c LIKE '%x'"
    assert ora_count == 2

    recorded_ora: list[tuple[str, Any]] = []

    class _RecCursor:
        def execute(self, sql: str, params: Any = ()) -> None:
            recorded_ora.append((sql, params))

        def executemany(self, sql: str, params: Any) -> None:
            recorded_ora.append((sql, params))

        def close(self) -> None:
            return None

    OracleCursorWrapper(_RecCursor()).execute("SELECT %s, %s", [10, "hi"])
    assert recorded_ora[-1] == ("SELECT :arg0, :arg1", {"arg0": 10, "arg1": "hi"})

    sp_sql, sp_count = _format_to_spanner("SELECT * FROM t WHERE a = %s # %s\nAND b = %s")
    assert sp_sql == "SELECT * FROM t WHERE a = @p0 # %s\nAND b = @p1"
    assert sp_count == 2
    SpannerCursorWrapper(_RecCursor()).execute("SELECT %s, %s", [1, 2])
    assert recorded_ora[-1] == ("SELECT @p0, @p1", {"p0": 1, "p1": 2})


def test_django_select_to_arrow_uses_native_driver_when_available() -> None:
    """DatabaseWrapperMixin.select_to_arrow delegates directly to native driver select_to_arrow()."""
    expected_table = pa.table({"id": [1, 2], "name": ["a", "b"]})
    calls: list[tuple[str, Any]] = []

    class _NativeArrowDriver:
        def select_to_arrow(self, sql: str, params: Any = None) -> pa.Table:
            calls.append((sql, params))
            return expected_table

    wrapper = PostgresDatabaseWrapper({"NAME": "appdb"})
    wrapper.connection = cast("Any", SimpleNamespace(driver=_NativeArrowDriver()))
    result = wrapper.select_to_arrow("SELECT id, name FROM items WHERE id > %s", [0])
    assert result is expected_table
    assert calls == [("SELECT id, name FROM items WHERE id > %s", [0])]


@pytest.mark.anyio
async def test_django_cache_batching_serializers_list_location_and_atomic_add() -> None:
    """CacheBackend supports batched *_many, list LOCATION, configurable SERIALIZER, and single-RTT add()."""
    cache_list = CacheBackend(["memory://", "memory://secondary"], {"KEY_PREFIX": "batch"})
    batch_calls: list[str] = []
    orig_sync = cache_list._sync_store
    has_calls = 0

    class _SpySyncStore:
        def get_many(self, keys: Any) -> dict[str, bytes]:
            batch_calls.append("get_many")
            return orig_sync.get_many(keys)

        def set_many(self, entries: Any, *, ttl: float | None = None) -> None:
            batch_calls.append("set_many")
            orig_sync.set_many(entries, ttl=ttl)

        def delete_many(self, keys: Any) -> int:
            batch_calls.append("delete_many")
            return orig_sync.delete_many(keys)

        def has(self, key: str) -> bool:
            nonlocal has_calls
            has_calls += 1
            return orig_sync.has(key)

        def __getattr__(self, name: str) -> Any:
            return getattr(orig_sync, name)

    cast("Any", cache_list)._sync_store = _SpySyncStore()
    cache_list.set_many({"a": 1, "b": "two"})
    assert cache_list.get_many(["a", "b"]) == {"a": 1, "b": "two"}
    cache_list.delete_many(["a", "b"])
    assert batch_calls == ["set_many", "get_many", "delete_many"]

    assert cache_list.add("once", "val", timeout=60) is True
    assert cache_list.add("once", "dup", timeout=60) is False
    assert has_calls == 0
    cache_list.close()

    json_cache = CacheBackend("memory://", {"OPTIONS": {"SERIALIZER": "json"}})
    json_cache.set("doc", {"k": [1, 2]})
    assert json_cache.get("doc") == {"k": [1, 2]}
    json_cache.close()

    pickle_cache = CacheBackend("memory://", {"OPTIONS": {"SERIALIZER": "pickle"}})
    payload = {"tags": {"alpha", "beta"}, "pair": (1, 2)}
    pickle_cache.set("obj", payload)
    assert pickle_cache.get("obj") == payload
    pickle_cache.close()

    with pytest.raises(ImproperConfigurationError, match="Unsupported cache serializer"):
        CacheBackend("memory://", {"OPTIONS": {"SERIALIZER": "yaml"}})


def test_django_email_backend_settings_tls_attachments_and_single_loop(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """EmailBackend reads EMAIL_* without deprecation warnings, fixes TLS/STARTTLS, keeps attachments, and batches."""
    wrapped = getattr(settings, "_wrapped", settings)
    monkeypatch.setitem(vars(wrapped), "EMAIL_HOST", "smtp.settings.test")
    monkeypatch.setitem(vars(wrapped), "EMAIL_PORT", 587)
    monkeypatch.setitem(vars(wrapped), "EMAIL_USE_TLS", True)
    monkeypatch.setitem(vars(wrapped), "EMAIL_USE_SSL", False)
    monkeypatch.setitem(vars(wrapped), "EMAIL_TIMEOUT", 15)

    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        backend = EmailBackend()
    warning_cls = cast("type[Warning]", getattr(django_deprecation, "RemovedInDjango2028Warning", DeprecationWarning))
    assert [w for w in caught if issubclass(w.category, warning_cls)] == []
    assert backend.host == "smtp.settings.test"
    assert backend.port == 587
    assert backend._service.config.use_starttls is True
    assert backend._service.config.use_tls is False
    assert backend._service.config.timeout_seconds == 15.0

    ssl_backend = EmailBackend(host="smtp.ssl.test", port=465, use_tls=False, use_ssl=True)
    assert ssl_backend._service.config.use_tls is True
    assert ssl_backend._service.config.use_starttls is False

    with pytest.raises(ValueError, match="mutually exclusive"):
        EmailBackend(use_tls=True, use_ssl=True)

    mem_backend = EmailBackend(use_tls=False, use_ssl=False, suppress_send=True)
    mime_part = MIMEPart()
    mime_part.set_content("hello mime", subtype="plain", disposition="attachment", filename="note.txt")
    multi = EmailMultiAlternatives(
        subject="Invoice",
        body="Plain text",
        from_email="billing@example.test",
        to=["buyer@example.test"],
    )
    multi.attach("invoice.pdf", b"%PDF-1.4", "application/pdf")
    multi.attach(mime_part)
    multi.attach_alternative("<b>HTML</b>", "text/html")
    multi.attach_alternative("BEGIN:VCALENDAR", "text/calendar")

    run_calls = 0
    orig_run = asyncio.run

    def _counting_run(coro: Any) -> Any:
        nonlocal run_calls
        run_calls += 1
        return orig_run(coro)

    monkeypatch.setattr("vertebra.extensions.django.mail.asyncio.run", _counting_run)
    sent = mem_backend.send_messages([multi, {"subject": "Second", "to": ["a@example.test"]}])
    assert sent == 2
    assert run_calls == 1
    captured = mem_backend.outbox[0]
    assert captured.html_body == "<b>HTML</b>"
    filenames = [a.filename for a in captured.attachments]
    assert "invoice.pdf" in filenames
    assert "note.txt" in filenames
    assert any(a.content_type == "text/calendar" for a in captured.attachments)


@pytest.mark.anyio
async def test_django_channel_layer_capacity_binary_separator_subscribe_and_flush() -> None:
    """ChannelLayer raises ChannelFull, preserves bytes via msgpack, uses '!' names, avoids resubscribe, and flushes cleanly."""
    sub_calls = 0

    class _SpyChannelBus(ChannelBus):
        async def subscribe(self, channels: Any) -> None:
            nonlocal sub_calls
            sub_calls += 1
            await super().subscribe(channels)

    layer = ChannelLayer(capacity=1, expiry=60, bus=_SpyChannelBus(maxsize=1))
    try:
        ch = await layer.new_channel("worker")
        assert ch.startswith("specific.worker!")
        sub_calls = 0
        await layer.send(ch, {"type": "ws.bin", "bytes": b"\x00\x01\xff"})
        with pytest.raises(ChannelFull):
            await layer.send(ch, {"type": "ws.overflow"})
        received = await layer.receive(ch)
        assert received == {"type": "ws.bin", "bytes": b"\x00\x01\xff"}
        assert sub_calls == 0

        await layer.send("room.1", {"type": "m1"})
        assert (await layer.receive("room.1"))["type"] == "m1"
        await layer.send("room.1", {"type": "m2"})
        assert (await layer.receive("room.1"))["type"] == "m2"
        assert sub_calls == 1

        err_box: list[BaseException] = []

        def _bg_publish() -> None:
            try:
                layer.publish_sync("room.1", {"type": "from.thread", "raw": b"\xab\xcd"})
            except BaseException as exc:
                err_box.append(exc)

        thread = threading.Thread(target=_bg_publish)
        thread.start()
        thread.join(timeout=5)
        assert err_box == []
        thread_msg = await asyncio.wait_for(layer.receive("room.1"), timeout=2.0)
        assert thread_msg == {"type": "from.thread", "raw": b"\xab\xcd"}

        await layer.flush()
        await layer.send("room.after", {"type": "alive"})
        assert await layer.receive("room.after") == {"type": "alive"}
    finally:
        await layer.aclose()


def _module_level_burst_job(tag: str) -> str:
    return f"done:{tag}"


def test_django_task_backend_lru_cap_persistence_and_burst_queue_filtering() -> None:
    """TaskBackend bounds in-memory results with LRU, persists to result_store, and --burst skips mismatched queues."""
    persisted: dict[str, Any] = {}

    class _ResultStore:
        def store_result(self, task_id: str, record: Any) -> None:
            persisted[task_id] = record

        def get_result(self, task_id: str) -> Any:
            return persisted.get(task_id)

    backend = TaskBackend(
        alias="lru-burst-test",
        params={"OPTIONS": {"MAX_RESULTS": 2, "result_store": _ResultStore()}},
    )

    @backend.task("echo")
    def echo(val: str) -> str:
        return val

    r1 = backend.enqueue("echo", "one")
    r2 = backend.enqueue("echo", "two")
    r3 = backend.enqueue("echo", "three")
    assert len(backend._results) == 2
    assert r1.id not in backend._results
    assert backend.get_result(r1.id).id == r1.id
    assert {r2.id, r3.id} <= set(backend._results)

    burst_backend = TaskBackend(alias="burst-filter-test", params={"QUEUES": ["emails", "billing"]})
    burst_backend.task("job")(_module_level_burst_job)

    other_task = SimpleNamespace(
        module_path="job",
        func=_module_level_burst_job,
        queue_name="billing",
        priority=1,
        run_after=None,
        takes_context=False,
    )
    target_task = SimpleNamespace(
        module_path="job",
        func=_module_level_burst_job,
        queue_name="emails",
        priority=9,
        run_after=None,
        takes_context=False,
    )
    res_other = burst_backend.enqueue(other_task, "bill-1")
    res_target = burst_backend.enqueue(target_task, "mail-1")
    assert burst_backend.get_task_priority(res_target.id) == 9
    assert burst_backend.get_task_queue_name(res_target.id) == "emails"

    cmd = VertebraWorkerCommand()
    asyncio.run(
        cmd._run_async(
            backend=burst_backend,
            queues=["emails"],
            explicit_queues=True,
            concurrency=1,
            once=False,
            burst=True,
            di_registry=DIRegistry(),
        )
    )
    assert burst_backend.get_result(res_target.id).status == TaskResultStatus.SUCCESSFUL
    assert burst_backend.get_result(res_target.id).return_value == "done:mail-1"
    assert burst_backend.get_result(res_other.id).status == TaskResultStatus.READY


@pytest.mark.anyio
async def test_django_storage_text_mode_and_querystring_auth_false() -> None:
    """DjangoStorage decodes UTF-8 in text mode 'r' and honors querystring_auth=False for CDN URLs."""
    store = SyncObjectStore(
        "memory://",
        signing=SigningConfig(hmac_secret="cdn-secret", endpoint="https://files.test"),
    )
    storage = DjangoStorage(
        store=store,
        base_url="https://cdn.example.test/media",
        location="docs",
        querystring_auth=False,
    )
    saved = storage.save("hello.txt", "héllo world")
    assert storage.url(saved) == "https://cdn.example.test/media/docs/hello.txt"
    assert await storage.aurl(saved) == "https://cdn.example.test/media/docs/hello.txt"
    with storage.open(saved, "r") as handle:
        text = handle.read()
        assert isinstance(text, str)
        assert text == "héllo world"
        handle.open("rb")
        assert handle.read() == "héllo world".encode()


def test_django_vite_template_tags_propagate_csp_nonce() -> None:
    """vertebra_vite template tags propagate Django 6.0 request.csp_nonce onto rendered tags."""
    clear_vite_bridges()
    try:
        attach_vite(config=ViteConfig(dev_mode=True, dev_server_url="http://localhost:5173"))
        engine = Engine(libraries={"vertebra_vite": "vertebra.extensions.django.templatetags.vertebra_vite"})
        tpl = engine.from_string("{% load vertebra_vite %}{% vite_hmr_client %}{% vite_asset 'src/app.ts' %}")
        rendered = tpl.render(Context({"request": SimpleNamespace(csp_nonce="nonce-abc-123")}))
        assert 'nonce="nonce-abc-123"' in rendered
        assert rendered.count('nonce="nonce-abc-123"') >= 2
    finally:
        clear_vite_bridges()


def test_django_mcp_lazy_app_init_is_thread_safe() -> None:
    """Concurrent dispatch_mcp_request calls share one WsgiMCPApp instance per ToolRegistry."""
    registry = ToolRegistry()
    cfg = MCPConfig(server_name="threaded-mcp")
    headers, body = _stateless_mcp_request("server/discover")
    req = Request.from_parts(method="POST", path="/mcp", headers=headers, body=body)
    apps_seen: list[int] = []
    barrier = threading.Barrier(4)

    def _worker() -> None:
        barrier.wait()
        resp = dispatch_mcp_request(registry, req, cfg)
        assert resp.status == 200
        apps_seen.append(id(getattr(registry, "_mcp_app", None)))

    threads = [threading.Thread(target=_worker) for _ in range(4)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=5)
    assert len(apps_seen) == 4
    assert len(set(apps_seen)) == 1


def test_django_drf_and_ninja_msgspec_adapters(monkeypatch: pytest.MonkeyPatch) -> None:
    """DRF and django-ninja msgspec renderers/parsers encode, decode, and activate cleanly without deps."""
    renderer = MsgspecJSONRenderer()
    parser = MsgspecJSONParser()
    assert renderer.render(None) == b""
    encoded = renderer.render({"sku": "X", "qty": 3})
    assert decode_json(encoded) == {"sku": "X", "qty": 3}
    pretty = renderer.render({"a": 1}, renderer_context={"indent": 2})
    assert b"\n" in pretty
    assert parser.parse(io.BytesIO(encoded)) == {"sku": "X", "qty": 3}
    assert parser.parse(io.BytesIO(b"")) == {}
    with pytest.raises(ValueError, match="JSON parse error"):
        parser.parse(io.BytesIO(b"{bad"))

    monkeypatch.setitem(sys.modules, "rest_framework", ModuleType("rest_framework"))
    drf_settings: dict[str, Any] = {
        "REST_FRAMEWORK": {
            "DEFAULT_RENDERER_CLASSES": ["rest_framework.renderers.JSONRenderer"],
            "DEFAULT_PARSER_CLASSES": ["rest_framework.parsers.JSONParser"],
        }
    }
    assert apply_drf_acceleration(drf_settings) is True
    assert drf_settings["REST_FRAMEWORK"]["DEFAULT_RENDERER_CLASSES"] == [
        "vertebra.extensions.django.drf.MsgspecJSONRenderer"
    ]
    assert drf_settings["REST_FRAMEWORK"]["DEFAULT_PARSER_CLASSES"] == [
        "vertebra.extensions.django.drf.MsgspecJSONParser"
    ]

    ninja_renderer = NinjaMsgspecRenderer()
    ninja_parser = NinjaMsgspecParser()
    ninja_bytes = ninja_renderer.render(None, {"ok": True}, response_status=200)
    assert decode_json(ninja_bytes) == {"ok": True}
    assert ninja_parser.parse_body(SimpleNamespace(body=ninja_bytes)) == {"ok": True}
    with pytest.raises(ValueError, match="Cannot parse request body"):
        ninja_parser.parse_body(SimpleNamespace(body=b"{bad"))

    class JSONRenderer:
        pass

    class Parser:
        pass

    class NinjaAPI:
        def __init__(self) -> None:
            self.renderer: Any = JSONRenderer()
            self.parser: Any = Parser()

    fake_api = NinjaAPI()
    assert apply_ninja_acceleration(api=fake_api) is True
    assert isinstance(fake_api.renderer, NinjaMsgspecRenderer)
    assert isinstance(fake_api.parser, NinjaMsgspecParser)


@pytest.mark.parametrize(
    ("wrapper_cls", "expected_ping_sql"),
    [
        (PostgresDatabaseWrapper, "SELECT 1"),
        (MySQLDatabaseWrapper, "SELECT 1"),
        (OracleDatabaseWrapper, "SELECT 1 FROM DUAL"),
        (SQLiteDatabaseWrapper, "SELECT 1"),
        (SpannerDatabaseWrapper, "SELECT 1"),
    ],
    ids=["postgresql", "mysql", "oracle", "sqlite3", "spanner"],
)
def test_django_db_wrapper_is_usable_and_set_autocommit(
    monkeypatch: pytest.MonkeyPatch,
    wrapper_cls: type[Any],
    expected_ping_sql: str,
) -> None:
    """Verify is_usable ping SQL, closed/missing/failing guards, and _set_autocommit across all five Django wrappers."""
    if wrapper_cls is SpannerDatabaseWrapper:
        monkeypatch.setitem(sys.modules, "django_spanner", ModuleType("django_spanner"))
        monkeypatch.setitem(sys.modules, "django_spanner.base", ModuleType("django_spanner.base"))

    executed_sql: list[str] = []
    cursor_calls = 0
    raise_on_execute = False

    class _FakeCursor:
        def __enter__(self) -> _FakeCursor:
            return self

        def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
            return None

        def execute(self, sql: str) -> None:
            executed_sql.append(sql)
            if raise_on_execute:
                msg = "ping failed"
                raise RuntimeError(msg)

    class _FakeConnection:
        def __init__(self, *, closed: bool = False) -> None:
            self.closed = closed
            self.autocommit = True

        def cursor(self) -> _FakeCursor:
            nonlocal cursor_calls
            cursor_calls += 1
            return _FakeCursor()

    wrapper = wrapper_cls({"NAME": ":memory:" if wrapper_cls is SQLiteDatabaseWrapper else "testdb"})

    wrapper.connection = None
    assert wrapper.is_usable() is False
    assert cursor_calls == 0

    wrapper.connection = cast("Any", _FakeConnection(closed=True))
    assert wrapper.is_usable() is False
    assert cursor_calls == 0

    conn = _FakeConnection(closed=False)
    wrapper.connection = cast("Any", conn)
    assert wrapper.is_usable() is True
    assert cursor_calls == 1
    assert executed_sql == [expected_ping_sql]

    raise_on_execute = True
    assert wrapper.is_usable() is False
    assert cursor_calls == 2
    assert executed_sql == [expected_ping_sql, expected_ping_sql]

    wrapper._set_autocommit(False)
    assert conn.autocommit is False
    wrapper._set_autocommit(True)
    assert conn.autocommit is True
