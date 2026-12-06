"""Unit tests for vertebra.framework.* subdomains, Wasm host, and Litestar ecosystem bridges."""

from __future__ import annotations

import hashlib
import hmac
import importlib
import json
import sys
import threading
import time
import uuid
from collections.abc import AsyncIterator, Iterator
from datetime import timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import TYPE_CHECKING, Annotated, Any, cast

import jwt as pyjwt
import msgspec
import pytest
from cryptography.hazmat.primitives.asymmetric import ec, rsa

import vertebra.framework as framework_pkg
from tests.unit._wire import StubRequester
from vertebra._vertebra import HttpResponse, Request, Response
from vertebra.agent.core.context import CallerIdentity
from vertebra.db.adapters.redis import AsyncRedisDriver, RedisConfig
from vertebra.extensions.litestar import VertebraConfig, VertebraPlugin
from vertebra.framework import NotAuthorizedException, TooManyRequestsException
from vertebra.framework._app import Vertebra, _make_handler_id
from vertebra.framework.asyncapi import AsyncAPISpecBuilder, AsyncChannelDef
from vertebra.framework.autowire import AutowireConfig, AutowireLoader, AutowirePlugin
from vertebra.framework.channels import ChannelBus, ChannelsBackend, ChannelsPlugin
from vertebra.framework.di import (
    CircularDependencyError,
    Dependency,
    DIContext,
    DIRegistry,
    NamedDependency,
    Provider,
    TypeDependency,
)
from vertebra.framework.email import EmailConfig, EmailMessage, EmailService
from vertebra.framework.htmx import HTMXPlugin, HTMXRequest, HTMXResponse
from vertebra.framework.openapi import OpenAPIConfig, OpenAPISpecBuilder
from vertebra.framework.procedures import Procedure, ProcedureRouter, mutation, query
from vertebra.framework.queues import (
    CronSchedule,
    QueueBackendSettings,
    QueueConfig,
    QueueService,
    SHMQueueBackend,
    TaskRetryPolicy,
    task,
)
from vertebra.framework.security import (
    CsrfConfig,
    CsrfMiddleware,
    Guard,
    IapConfig,
    JWKSConfig,
    JWKSVerifier,
    JWTAuthGuard,
    PermissionDeniedError,
    Principal,
    RateLimitConfig,
    RateLimiter,
    SecurityConfig,
    SecurityContext,
    SecurityPlugin,
    requires_capability,
    requires_role,
    requires_scope,
    requires_tenant,
)
from vertebra.framework.ssr import SSRFrame
from vertebra.framework.storage import AsyncStorageRegistry, MemoryConfig, StoragePlugin, SyncStorageRegistry
from vertebra.framework.stores import BaseKeyValueStore, KeyValueStore, MemoryStore, NamespacedStore, StoresPlugin
from vertebra.server._handler_spec import compile_handler_spec
from vertebra.server._responses import _materialize_response
from vertebra.storage import AsyncObjectStore, SyncObjectStore
from vertebra.typing import MissingDependencyError, UnsupportedBackendError
from vertebra.utils.serializers import encode_json_bytes
from vertebra.wasm import WASM_MAGIC_HEADER, WASMModuleConfig, WASMSandboxPolicy

if TYPE_CHECKING:
    from tests.unit.conftest import Resp3FakeServer


class ItemSchema(msgspec.Struct, frozen=True, gc=False):
    """Sample msgspec schema for OpenAPI 3.1.0 generation."""

    id: int
    name: str


@pytest.mark.anyio
async def test_di_container_topological_resolution_and_cycle_detection() -> None:
    """Verify DIRegistry topological compilation, app/request scopes, and cycle detection."""
    calls = 0

    def provide_config() -> dict[str, str]:
        nonlocal calls
        calls += 1
        return {"env": "prod"}

    async def provide_service(config: NamedDependency[dict[str, str]]) -> str:
        return f"svc:{config['env']}"

    registry = DIRegistry(
        {
            "config": Provider(provide_config, key="config", scope="app"),
            "service": Provider(provide_service, key="service", scope="request"),
        }
    ).freeze()
    assert registry.topological_order == ("config", "service")
    async with (
        DIContext(registry, "app") as app_ctx,
        DIContext(registry, "request", parent=app_ctx) as req_ctx,
    ):
        assert await req_ctx.solve("service") == "svc:prod"
        assert await req_ctx.solve("service") == "svc:prod"
    assert calls == 1

    def provide_a(b: NamedDependency[Any]) -> Any:
        return b

    def provide_b(a: NamedDependency[Any]) -> Any:
        return a

    cycle_registry = DIRegistry()
    cycle_registry.register(Provider(provide_a, key="a", scope="handler"))
    cycle_registry.register(Provider(provide_b, key="b", scope="handler"))
    with pytest.raises(CircularDependencyError, match="Circular dependency"):
        cycle_registry.freeze()


@pytest.mark.anyio
async def test_di_type_resolution_generators_inject_markers_and_scopes() -> None:
    """Verify type-indexed DI resolution, Dependency markers, sync/async generator teardown, and uncached providers."""
    events: list[str] = []

    class DbConfig(msgspec.Struct, frozen=True, gc=False):
        dsn: str = "sqlite:///:memory:"

    class SyncSession:
        def __init__(self, dsn: str) -> None:
            self.dsn = dsn

    class AsyncSession:
        def __init__(self, dsn: str) -> None:
            self.dsn = dsn

    def provide_sync_session(cfg: Annotated[DbConfig, Dependency("replica_cfg")]) -> Iterator[SyncSession]:
        events.append("sync_enter")
        try:
            yield SyncSession(cfg.dsn)
        finally:
            events.append("sync_exit")

    async def provide_async_session(cfg: TypeDependency[DbConfig]) -> AsyncIterator[AsyncSession]:
        events.append("async_enter")
        try:
            yield AsyncSession(cfg.dsn)
        finally:
            events.append("async_exit")

    counter = 0

    def provide_uncached_id() -> int:
        nonlocal counter
        counter += 1
        return counter

    registry = DIRegistry(
        [
            Provider.value(DbConfig(dsn="postgres://primary"), key=DbConfig, scope="app"),
            Provider.value(DbConfig(dsn="postgres://replica"), key="replica_cfg", scope="app"),
            Provider(provide_sync_session, key=SyncSession, kind="type", scope="request"),
            Provider(provide_async_session, key=AsyncSession, kind="type", scope="request"),
            Provider(provide_uncached_id, key="uncached_id", scope="handler"),
        ]
    ).freeze()

    with (
        DIContext(registry, "app") as app_ctx,
        DIContext(registry, "request", parent=app_ctx) as sync_scope,
    ):
        s1 = sync_scope.solve_sync(SyncSession)
        s2 = sync_scope.solve_sync(SyncSession)
        assert s1 is s2
        assert s1.dsn == "postgres://replica"
        with DIContext(registry, "handler", parent=sync_scope) as h1:
            t1 = h1.solve_sync("uncached_id")
            assert h1.solve_sync("uncached_id") == t1
        with DIContext(registry, "handler", parent=sync_scope) as h2:
            t2 = h2.solve_sync("uncached_id")
        assert (t1, t2) == (1, 2)
        assert "sync_exit" not in events
    assert events == ["sync_enter", "sync_exit"]

    events.clear()
    async with (
        DIContext(registry, "app") as app_ctx,
        DIContext(registry, "request", parent=app_ctx) as async_scope,
    ):
        a1 = await async_scope.solve(AsyncSession)
        a2 = await async_scope.solve(AsyncSession)
        assert a1 is a2
        assert a1.dsn == "postgres://primary"
        assert "async_exit" not in events
    assert events == ["async_enter", "async_exit"]

    rpc = ProcedureRouter(
        dependencies={
            "primary": Provider.value(DbConfig(dsn="postgres://rpc-primary"), key="primary", scope="request")
        },
        di_registry=registry,
    )

    @rpc.query()
    async def read_dsn(cfg: Annotated[DbConfig, Dependency("primary")]) -> str:
        return cfg.dsn

    assert isinstance(read_dsn, Procedure)
    assert await rpc.call("read_dsn") == "postgres://rpc-primary"
    await rpc.aclose()


def test_security_principal_and_guards() -> None:
    """Verify Principal and RBAC/ABAC guards (requires_role, requires_scope, requires_tenant, requires_capability)."""
    principal = Principal(
        subject="user-1",
        tenant_id="org-acme",
        roles=frozenset({"admin", "editor"}),
        scopes=frozenset({"items:read", "items:write"}),
        capabilities=frozenset({"approve_po"}),
    )
    ctx = SecurityContext(principal=principal)
    verified = ctx.enforce(
        requires_role("admin"),
        requires_scope("items:write"),
        requires_tenant("org-acme"),
        requires_capability("approve_po"),
    )
    assert verified.subject == "user-1"

    with pytest.raises(PermissionDeniedError):
        ctx.enforce(requires_role("superadmin"))


@pytest.mark.anyio
async def test_queues_channels_stores_email_and_procedures() -> None:
    """Verify QueueService, ChannelsBackend, NamespacedStore, EmailService, and ProcedureRouter."""
    qsvc = QueueService(QueueBackendSettings(kind="shm", dsn=f"shm://vtb-q-{uuid.uuid4().hex[:12]}"))
    queue_backend = cast("SHMQueueBackend", qsvc.backend)

    async def compute_square(n: int) -> int:
        return n * n

    try:
        qsvc.register(task(lane="cpu")(compute_square))
        env = await qsvc.enqueue("compute_square", 9)
        assert env.lane == "cpu"
        assert await qsvc.drain_once() == [81]
    finally:
        await queue_backend.close()
        queue_backend.unlink()

    bus = ChannelBus(history=5)
    await bus.on_startup()
    await bus.publish(b"evt", ["orders"])
    assert await bus.get_history("orders") == [b"evt"]
    await bus.on_shutdown()

    kv = KeyValueStore()
    ns = NamespacedStore(kv, "tenant-a")
    await ns.set("token", b"xyz")
    assert await ns.get("token") == b"xyz"

    esvc = EmailService()
    receipt = await esvc.send(
        EmailMessage(subject="Welcome", to=("user@example.com",), from_email="noreply@example.com", text_body="Hello")
    )
    assert receipt == "msg-1"
    assert len(esvc.outbox) == 1

    router = ProcedureRouter()

    @query()
    async def get_version() -> str:
        return "0.1.0"

    @mutation()
    def double_value(val: int) -> int:
        return val * 2

    router.register(get_version)
    router.register(double_value)
    assert await router.call("get_version") == "0.1.0"
    assert await router.call("double_value", 21) == 42


def test_htmx_ssr_openapi_and_asyncapi() -> None:
    """Verify HTMXRequest/HTMXResponse, SSRFrame, OpenAPI 3.1.0, and AsyncAPI 3.0.0 builders."""
    hx_req = HTMXRequest.from_headers({"HX-Request": "true", "HX-Target": "main-panel"})
    assert hx_req.is_htmx is True
    assert hx_req.target == "main-panel"

    hx_resp = HTMXResponse(html="<div>Updated</div>", reswap="outerHTML", trigger={"saved": True})
    headers = hx_resp.to_headers()
    assert headers["HX-Reswap"] == "outerHTML"
    assert headers["HX-Trigger"] == '{"saved":true}'

    ssr_frame = SSRFrame.encode("Dashboard", {"count": 3})
    assert int.from_bytes(ssr_frame[:4], "big") == len(ssr_frame) - 4

    oa = OpenAPISpecBuilder()
    oa.add_operation("/items", "GET", summary="List items", response_schema=ItemSchema, tags=("items",))
    oa_doc = oa.build()
    assert oa_doc["openapi"] == "3.1.0"
    assert "ItemSchema" in oa_doc["components"]["schemas"]

    aa = AsyncAPISpecBuilder()
    aa.add_channel("orders", AsyncChannelDef(address="/ws/orders", protocol="ws"))
    aa_doc = aa.build()
    assert aa_doc["asyncapi"] == "3.0.0"
    assert aa_doc["channels"]["orders"]["address"] == "/ws/orders"


def test_wasm_module_config_and_litestar_mcp_optional_dependency(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """Verify WASM validation and the missing optional Litestar MCP dependency."""
    with pytest.raises(ValueError, match="max_memory_bytes must be > 0"):
        WASMSandboxPolicy(max_memory_bytes=0)
    with pytest.raises(ValueError, match="max_fuel must be > 0"):
        WASMSandboxPolicy(max_fuel=0)
    with pytest.raises(ValueError, match="epoch_timeout_ms must be > 0"):
        WASMSandboxPolicy(epoch_timeout_ms=0)

    wasm_bytes = WASM_MAGIC_HEADER + b"\x00\x00\x00\x00"
    wasm_file = tmp_path / "validator.wasm"
    wasm_file.write_bytes(wasm_bytes)
    cfg = WASMModuleConfig(name="validator", wasm_source=str(wasm_file), policy=WASMSandboxPolicy(max_fuel=500))
    assert isinstance(cfg.wasm_source, Path)
    assert cfg.load_and_validate() == wasm_bytes

    bad_cfg = WASMModuleConfig(name="broken", wasm_source=b"not-wasm")
    with pytest.raises(ValueError, match="Invalid WebAssembly binary header"):
        bad_cfg.load_and_validate()

    monkeypatch.setattr("vertebra.extensions.litestar.plugin.import_optional", lambda _mod: None)
    plugin = VertebraPlugin(VertebraConfig(mcp_config={"name": "demo"}))
    fake_app_config = SimpleNamespace(
        state={},
        compression_config=None,
        cors_config=None,
        before_send=[],
        route_handlers=[],
        on_app_init=[],
        plugins=[],
    )
    with pytest.raises(MissingDependencyError, match="litestar-mcp") as mcp_exc:
        plugin.on_app_init(fake_app_config)
    assert mcp_exc.value.package == "litestar-mcp"
    assert mcp_exc.value.install_package == "litestar-mcp"


def test_guard_requires_and_security_middleware() -> None:
    """Verify compiled Guard.requires, CsrfMiddleware signed token validation, and RateLimiter token bucket."""
    principal = Principal(
        subject="admin-42",
        tenant_id="tenant-corp",
        roles=frozenset({"admin", "billing"}),
        scopes=frozenset({"finance:write"}),
        capabilities=frozenset({"reconcile"}),
    )
    ctx = SecurityContext(principal=principal)

    guard = Guard.requires(
        roles=("admin", "billing"),
        scopes=("finance:write",),
        capabilities=("reconcile",),
        tenants=("tenant-corp",),
    )
    assert ctx.enforce(guard).subject == "admin-42"

    failing_guard = Guard.requires(roles=("superadmin",))
    with pytest.raises(PermissionDeniedError):
        ctx.enforce(failing_guard)

    csrf = CsrfMiddleware(CsrfConfig(secret="test-secret"))
    token = csrf.generate_token()
    nonce, _, signature = token.rpartition(".")
    assert nonce
    assert signature == hmac.new(b"test-secret", nonce.encode("ascii"), hashlib.sha256).hexdigest()
    assert csrf.generate_token() != token
    assert csrf.verify_request("GET", {}, {}) is True
    assert csrf.verify_request("POST", {"x-csrf-token": token}, {"vtb_csrf": token}) is True
    assert csrf.verify_request("POST", {"x-csrf-token": "bad"}, {"vtb_csrf": token}) is False
    assert csrf.verify_request("POST", {}, {"vtb_csrf": token}) is False

    limiter = RateLimiter(RateLimitConfig(requests_per_window=2, window_seconds=60))
    assert limiter.allow("client-1") is True
    assert limiter.allow("client-1") is True
    assert limiter.allow("client-1") is False
    assert limiter.allow("client-2") is True


@pytest.mark.parametrize("docs_path", ["/docs", "/swagger"])
def test_openapi_spec_builder_from_app_and_enable_docs(docs_path: str) -> None:
    """Verify OpenAPISpecBuilder.from_app route inspection and Vertebra.enable_docs route handlers."""
    app = Vertebra()

    @app.get("/items")
    def list_items() -> ItemSchema:
        """List all available items."""
        return ItemSchema(id=1, name="first")

    builder = OpenAPISpecBuilder.from_app(app)
    spec = builder.build()
    assert "/items" in spec["paths"]
    assert "get" in spec["paths"]["/items"]
    assert spec["paths"]["/items"]["get"]["summary"] == "List all available items."
    assert "ItemSchema" in spec["components"]["schemas"]

    app.enable_docs(OpenAPIConfig(title="Store API", schema_path="/custom-openapi.json"))
    route_paths = [r.path for r in app.routes]
    assert "/custom-openapi.json" in route_paths
    assert "/docs" in route_paths

    docs_id = _make_handler_id("GET", docs_path)
    docs_resp = app._handlers[docs_id]()
    assert isinstance(docs_resp, Response)
    assert docs_resp.status == 200
    assert (b"content-type", b"text/html; charset=utf-8") in docs_resp.headers
    assert b"<!DOCTYPE html>" in bytes(docs_resp.body) or b"<!doctype html>" in bytes(docs_resp.body).lower()


def test_asyncapi_spec_builder_from_channels() -> None:
    """Verify AsyncAPISpecBuilder.from_channels constructs valid AsyncAPI 3.0.0 documents."""
    bus = ChannelBus()
    bus._subscribed_channels.add("telemetry")
    bus._subscribed_channels.add("alerts")

    builder = AsyncAPISpecBuilder.from_channels(bus)
    doc = builder.build()
    assert doc["asyncapi"] == "3.0.0"
    assert "telemetry" in doc["channels"]
    assert "alerts" in doc["channels"]
    assert doc["channels"]["telemetry"]["address"] == "/channels/telemetry"


@pytest.mark.anyio
async def test_queue_and_email_backend_validation_and_policies(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify UnsupportedBackendError enforcement, QueueService retries/cron, and EmailService dispatch."""
    with pytest.raises(UnsupportedBackendError, match="Unsupported queue backend URL scheme"):
        QueueService(QueueConfig(backend_url="amqp://localhost:5672"))

    qsvc = QueueService(QueueBackendSettings(kind="shm", dsn=f"shm://vtb-q-{uuid.uuid4().hex[:12]}"))
    backend = cast("SHMQueueBackend", qsvc.backend)
    try:
        attempts = 0

        async def flaky_task() -> str:
            nonlocal attempts
            attempts += 1
            if attempts < 2:
                msg = "transient failure"
                raise RuntimeError(msg)
            return "success"

        qsvc.register(task(retry=TaskRetryPolicy(max_retries=2, initial_backoff_seconds=0.0))(flaky_task))
        await qsvc.enqueue("flaky_task")
        assert await qsvc.run_next() == "success"
        assert attempts == 2

        cron_ran = False

        def daily_report() -> str:
            nonlocal cron_ran
            cron_ran = True
            return "report_done"

        qsvc.register(task(cron=CronSchedule(expression="15 10 * * *"))(daily_report))
        due_results = await qsvc.run_due_schedules(minute=15, hour=10)
        assert due_results == ["report_done"]
        assert cron_ran is True

        not_due_results = await qsvc.run_due_schedules(minute=16, hour=10)
        assert not_due_results == []
    finally:
        await backend.close()
        backend.unlink()

    with pytest.raises(UnsupportedBackendError, match="Unsupported email backend"):
        EmailService(EmailConfig(backend=cast("Any", "postmark")))

    mem_svc = EmailService(EmailConfig(backend="memory"))
    receipt = await mem_svc.send(
        EmailMessage(subject="Test", to=("user@example.com",), from_email="bot@example.com", text_body="Hello")
    )
    assert receipt == "msg-1"
    assert len(mem_svc.outbox) == 1

    sent_messages: list[Any] = []

    class MockSMTP:
        def __init__(self, host: str, port: int, timeout: float = 10.0) -> None:
            self.host = host
            self.port = port
            self.timeout = timeout

        def __enter__(self) -> MockSMTP:
            return self

        def __exit__(self, *args: Any) -> None:
            pass

        def ehlo(self) -> None:
            pass

        def noop(self) -> tuple[int, bytes]:
            return (250, b"ok")

        def quit(self) -> None:
            pass

        def send_message(self, msg: Any, **_kwargs: Any) -> dict[str, Any]:
            sent_messages.append(msg)
            return {}

    monkeypatch.setattr("smtplib.SMTP", MockSMTP)
    smtp_svc = EmailService(EmailConfig(backend="smtp", smtp_host="127.0.0.1", smtp_port=2525, use_starttls=False))
    smtp_receipt = await smtp_svc.send(
        EmailMessage(
            subject="Invoice",
            to=("client@example.com",),
            from_email="billing@example.com",
            text_body="Here is invoice",
            html_body="<p>Invoice</p>",
        )
    )
    assert smtp_receipt.startswith("<") and smtp_receipt.endswith(">")
    assert len(sent_messages) == 1
    assert sent_messages[0]["Subject"] == "Invoice"


@pytest.mark.anyio
async def test_key_value_store_redis_invalidation_read_through_and_ttl_renewal(
    resp3_server: Resp3FakeServer,
) -> None:
    """KeyValueStore attaches AsyncRedisDriver invalidation, populates read-through pttl, and renews driver px TTL."""
    driver = AsyncRedisDriver(RedisConfig(url=resp3_server.redis_url))
    store = KeyValueStore(driver=driver)
    try:
        await store.set("session-1", b"tok", expires_in=10)
        assert "vertebra:session-1" in store._entries
        driver.handle_invalidation_push(["vertebra:session-1"])
        assert "vertebra:session-1" not in store._entries

        await driver.set("vertebra:warm", b"cached-payload", px=3000)
        assert "vertebra:warm" not in store._entries
        loaded = await store.get("warm")
        assert loaded == b"cached-payload"
        assert "vertebra:warm" in store._entries
        cached_val, cached_exp = store._entries["vertebra:warm"]
        assert cached_val == b"cached-payload"
        assert cached_exp is not None

        hit_renewed = await store.get("warm", renew_for=timedelta(seconds=20))
        assert hit_renewed == b"cached-payload"
        assert 5000 < await driver.pttl("vertebra:warm") <= 20000

        await driver.set("vertebra:miss-renew", b"fresh-payload", px=1500)
        miss_renewed = await store.get("miss-renew", renew_for=timedelta(seconds=25))
        assert miss_renewed == b"fresh-payload"
        assert 5000 < await driver.pttl("vertebra:miss-renew") <= 25000
    finally:
        await store.close()


@pytest.mark.parametrize("store_cls", [BaseKeyValueStore, MemoryStore])
@pytest.mark.parametrize("bad_limit", [-1, -100])
def test_base_native_kv_store_rejects_negative_max_l1_entries(
    store_cls: type[BaseKeyValueStore],
    bad_limit: int,
) -> None:
    """BaseKeyValueStore and subclasses raise ValueError for negative max_l1_entries."""
    with pytest.raises(ValueError, match="max_l1_entries must be >= 0"):
        store_cls(max_l1_entries=bad_limit)


@pytest.mark.anyio
async def test_base_native_kv_store_l1_lru_eviction_and_zero_disable() -> None:
    """BaseKeyValueStore bounds _l1_cache with LRU eviction, promotes hits, and disables L1 at 0."""
    store = BaseKeyValueStore(max_l1_entries=4)
    for idx in range(4):
        await store.set(f"k{idx}", f"v{idx}".encode())
    assert await store.get("k0") == b"v0"
    for idx in range(4, 6):
        await store.set(f"k{idx}", f"v{idx}".encode())
        assert len(store._l1_cache) <= 4
    assert list(store._l1_cache.keys()) == ["vertebra:k3", "vertebra:k0", "vertebra:k4", "vertebra:k5"]

    for idx in range(6, 9):
        await store.set(f"k{idx}", f"v{idx}".encode())
        assert len(store._l1_cache) == 4
    assert await store.get("k6") == b"v6"
    await store.set("k9", b"v9")
    assert len(store._l1_cache) == 4
    assert "vertebra:k6" in store._l1_cache
    assert list(store._l1_cache.keys()) == ["vertebra:k7", "vertebra:k8", "vertebra:k6", "vertebra:k9"]

    disabled = BaseKeyValueStore(max_l1_entries=0)
    await disabled.set("ephemeral", b"123")
    assert len(disabled._l1_cache) == 0
    assert await disabled.get("ephemeral") is None
    assert len(disabled._l1_cache) == 0


@pytest.mark.anyio
async def test_autowire_plugin_discovers_controllers_and_services(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify AutowirePlugin scans domain packages, mounts controllers, and registers snake_case services."""
    pkg_name = f"aw_domain_{uuid.uuid4().hex[:8]}"
    pkg_dir = tmp_path / pkg_name
    pkg_dir.mkdir()
    (pkg_dir / "__init__.py").write_text("", encoding="utf-8")
    (pkg_dir / "items.py").write_text(
        "\n".join(
            [
                "from vertebra.framework._router import Controller, get",
                "",
                "class SampleService:",
                "    def label(self) -> str:",
                "        return 'sample-ok'",
                "",
                "class SampleController(Controller):",
                "    path = '/sample'",
                "",
                "    @get('/items')",
                "    def list_items(self) -> list[str]:",
                "        return ['a', 'b']",
            ]
        )
        + "\n",
        encoding="utf-8",
    )

    monkeypatch.syspath_prepend(str(tmp_path))
    try:
        plugin = AutowirePlugin(AutowireConfig(domain_packages=(pkg_name,)))
        app = Vertebra(plugins=[plugin])

        assert plugin in app.plugins.init
        assert app.plugins.get(AutowirePlugin) is plugin
        assert app.state["autowire_loader"] is plugin.loader
        assert isinstance(app.state["autowire_loader"], AutowireLoader)
        assert "/sample/items" in [route.path for route in app.routes]
        assert len(plugin.loader.services) == 1
        sample_service_cls = plugin.loader.services[0]
        assert sample_service_cls in app.dependencies
        assert app.dependencies[sample_service_cls].scope == "app"
        assert app.dependency_context is not None

        resolved_service = await app.dependency_context.solve(sample_service_cls)
        assert resolved_service.label() == "sample-ok"

        custom_sentinel = object()
        preserved_app = Vertebra(
            dependencies={sample_service_cls: Provider.value(custom_sentinel, key=sample_service_cls, scope="app")},
            plugins=[AutowirePlugin(AutowireConfig(domain_packages=(pkg_name,)))],
        )
        assert preserved_app.dependency_context is not None
        assert await preserved_app.dependency_context.solve(sample_service_cls) is custom_sentinel
    finally:
        for mod_name in [name for name in sys.modules if name == pkg_name or name.startswith(f"{pkg_name}.")]:
            sys.modules.pop(mod_name, None)


@pytest.mark.parametrize("state_key", ["autowire_loader", "custom_loader"])
def test_autowire_plugin_empty_domain_packages(state_key: str) -> None:
    """Verify AutowirePlugin with empty domain_packages initializes cleanly with zero discoveries."""
    plugin = AutowirePlugin(AutowireConfig(domain_packages=()), state_key=state_key)
    app = Vertebra(plugins=[plugin])

    assert plugin.config.domain_packages == ()
    assert plugin.loader.controllers == ()
    assert plugin.loader.services == ()
    assert app.state[state_key] is plugin.loader
    assert plugin in app.plugins.init
    assert app.plugins.get(AutowirePlugin) is plugin


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("state_key", "dependency_key"),
    [
        ("channels", "channels"),
        ("event_bus", "event_bus"),
    ],
)
async def test_channels_plugin_setup_and_shutdown(state_key: str, dependency_key: str) -> None:
    """Verify ChannelsPlugin wires ChannelsBackend into state, DI, plugin registry, and shutdown hooks."""
    plugin = ChannelsPlugin(
        backend="memory",
        history=10,
        state_key=state_key,
        dependency_key=dependency_key,
    )
    app = Vertebra(plugins=[plugin])

    assert plugin in app.plugins.init
    assert app.plugins.get(ChannelsPlugin) is plugin
    assert isinstance(app.state[state_key], ChannelsBackend)
    assert app.state[state_key] is plugin.backend
    assert dependency_key in app.dependencies
    assert app.dependencies[dependency_key].scope == "app"
    assert app.dependency_context is not None
    assert await app.dependency_context.solve(dependency_key) is plugin.backend

    await plugin.backend.on_startup()
    await plugin.backend.publish(b"hello", ["orders"])
    assert await plugin.backend.get_history("orders") == [b"hello"]

    await app.shutdown()
    assert plugin.backend._running is False


@pytest.mark.anyio
async def test_channels_plugin_preserves_existing_dependency() -> None:
    """Verify ChannelsPlugin preserves an existing user-defined channels dependency via setdefault."""
    custom_bus = ChannelBus(history=2)
    plugin = ChannelsPlugin(backend="memory", history=5)
    app = Vertebra(
        dependencies={"channels": Provider.value(custom_bus, key="channels", scope="app")},
        plugins=[plugin],
    )

    assert app.dependency_context is not None
    assert await app.dependency_context.solve("channels") is custom_bus
    assert app.state["channels"] is plugin.backend
    await app.shutdown()


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("enable_csrf", "enable_rate_limit"),
    [
        (True, True),
        (False, False),
        (True, False),
        (False, True),
    ],
)
async def test_security_plugin_guards_csrf_and_rate_limit(
    enable_csrf: bool,
    enable_rate_limit: bool,
) -> None:
    """Verify SecurityPlugin attaches guards, optional CSRF/rate-limit primitives, and security_context DI."""
    admin_guard = requires_role("admin")
    cfg = SecurityConfig(
        csrf=CsrfConfig(secret="test-token-placeholder") if enable_csrf else None,
        rate_limit=RateLimitConfig() if enable_rate_limit else None,
    )
    plugin = SecurityPlugin(cfg, guards=[admin_guard])
    app = Vertebra(plugins=[plugin])

    assert plugin in app.plugins.init
    assert app.plugins.get(SecurityPlugin) is plugin
    assert plugin.config is cfg
    assert app.state["security_config"] is cfg
    assert app.state["security_plugin"] is plugin
    assert admin_guard in app.guards
    assert "security_context" in app.dependencies
    assert app.dependencies["security_context"].scope == "request"

    async with DIContext(
        app.dependency_registry,
        "request",
        parent=app.dependency_context,
        allow_lazy_seeds=True,
    ) as req_ctx:
        resolved_ctx = await req_ctx.solve("security_context")
        resolved_ctx_again = await req_ctx.solve("security_context")
        assert isinstance(resolved_ctx, SecurityContext)
        assert resolved_ctx is resolved_ctx_again
        assert resolved_ctx.is_authenticated is False

    if enable_csrf:
        assert isinstance(plugin.csrf_middleware, CsrfMiddleware)
        assert app.state["csrf_middleware"] is plugin.csrf_middleware
    else:
        assert plugin.csrf_middleware is None
        assert "csrf_middleware" not in app.state

    if enable_rate_limit:
        assert isinstance(plugin.rate_limiter, RateLimiter)
        assert app.state["rate_limiter"] is plugin.rate_limiter
    else:
        assert plugin.rate_limiter is None
        assert "rate_limiter" not in app.state


@pytest.mark.anyio
async def test_security_plugin_custom_and_preserved_context_provider() -> None:
    """Verify SecurityPlugin supports custom security_context_provider and respects existing app dependencies."""
    custom_ctx = SecurityContext(principal=Principal(subject="svc-user", roles=frozenset({"admin"})))
    plugin_with_provider = SecurityPlugin(security_context_provider=lambda: custom_ctx)
    app = Vertebra(plugins=[plugin_with_provider])
    async with DIContext(
        app.dependency_registry,
        "request",
        parent=app.dependency_context,
        allow_lazy_seeds=True,
    ) as req_ctx:
        assert await req_ctx.solve("security_context") is custom_ctx

    override_ctx = SecurityContext(principal=Principal(subject="override-user"))
    preserved_app = Vertebra(
        dependencies={"security_context": Provider(lambda: override_ctx, key="security_context", scope="request")},
        plugins=[SecurityPlugin()],
    )
    async with DIContext(
        preserved_app.dependency_registry,
        "request",
        parent=preserved_app.dependency_context,
        allow_lazy_seeds=True,
    ) as req_ctx:
        assert await req_ctx.solve("security_context") is override_ctx


@pytest.mark.anyio
async def test_security_plugin_enforces_csrf_rate_limit_and_procedure_calls() -> None:
    """SecurityPlugin enforces CSRF and rate-limit guards on HTTP routes while letting non-HTTP procedures run."""
    cfg = SecurityConfig(
        csrf=CsrfConfig(secret="csrf-secret", exclude_paths=("/webhook",)),
        rate_limit=RateLimitConfig(requests_per_window=2, window_seconds=60),
    )
    plugin = SecurityPlugin(cfg)
    app = Vertebra(plugins=[plugin])

    @app.get("/token")
    def issue_token(csrf: TypeDependency[CsrfMiddleware]) -> dict[str, str]:
        return {"token": csrf.generate_token()}

    @app.post("/submit")
    def submit_form() -> dict[str, str]:
        return {"status": "submitted"}

    @app.post("/webhook")
    def webhook() -> dict[str, str]:
        return {"status": "webhook-ok"}

    @query()
    def internal_ping() -> str:
        return "pong"

    app.register(internal_ping)
    assert await app.call_procedure("internal_ping") == "pong"

    token_spec = compile_handler_spec(app._handlers[_make_handler_id("GET", "/token")])
    csrf_token = token_spec.invoker(Request.from_parts("GET", "/token", b""))["token"]

    submit_spec = compile_handler_spec(app._handlers[_make_handler_id("POST", "/submit")])
    with pytest.raises(PermissionDeniedError):
        submit_spec.invoker(Request.from_parts("POST", "/submit", b"{}", headers=[("x-forwarded-for", "10.0.0.10")]))

    ok_headers = [
        ("x-csrf-token", csrf_token),
        ("cookie", f"vtb_csrf={csrf_token}"),
        ("x-forwarded-for", "10.0.0.20"),
    ]
    assert submit_spec.invoker(Request.from_parts("POST", "/submit", b"{}", headers=ok_headers)) == {
        "status": "submitted"
    }
    assert submit_spec.invoker(Request.from_parts("POST", "/submit", b"{}", headers=ok_headers)) == {
        "status": "submitted"
    }

    with pytest.raises(TooManyRequestsException) as rl_exc:
        submit_spec.invoker(Request.from_parts("POST", "/submit", b"{}", headers=ok_headers))
    assert rl_exc.value.status_code == 429
    assert rl_exc.value.headers == {"Retry-After": "30"}

    webhook_spec = compile_handler_spec(app._handlers[_make_handler_id("POST", "/webhook")])
    assert webhook_spec.invoker(
        Request.from_parts("POST", "/webhook", b"{}", headers=[("x-forwarded-for", "10.0.0.30")])
    ) == {"status": "webhook-ok"}


_JWT_SECRET = "super-secret-hmac-key-32-bytes-minimum"
_JWT_FORGING_SECRET = "wrong-secret-hmac-key-32-bytes-minimum"
_JWT_ISSUER = "https://auth.example.test"
_JWT_CLAIMS: dict[str, Any] = {"sub": "alice", "iss": _JWT_ISSUER, "aud": "orders-api"}


def _hs256_token(claims: dict[str, Any], secret: str = _JWT_SECRET, *, exp_delta: int = 300) -> str:
    """Return an HS256 token carrying claims and an expiry exp_delta seconds from now."""
    return pyjwt.encode({**claims, "exp": int(time.time()) + exp_delta}, secret, algorithm="HS256")


@pytest.mark.parametrize(
    ("claims", "exp_delta", "signing_secret"),
    [
        pytest.param(_JWT_CLAIMS, -3600, _JWT_SECRET, id="expired"),
        pytest.param({**_JWT_CLAIMS, "nbf": 4_102_444_800}, 300, _JWT_SECRET, id="not-yet-valid"),
        pytest.param({**_JWT_CLAIMS, "iss": "https://evil.example.test"}, 300, _JWT_SECRET, id="wrong-issuer"),
        pytest.param({"sub": "alice", "aud": "orders-api"}, 300, _JWT_SECRET, id="missing-issuer"),
        pytest.param({**_JWT_CLAIMS, "aud": "other-api"}, 300, _JWT_SECRET, id="wrong-audience"),
        pytest.param(
            {**_JWT_CLAIMS, "aud": ["other-api", "third-api"]}, 300, _JWT_SECRET, id="audience-list-without-match"
        ),
        pytest.param({"sub": "alice", "iss": _JWT_ISSUER}, 300, _JWT_SECRET, id="missing-audience"),
        pytest.param({**_JWT_CLAIMS, "aud": {"orders-api": True}}, 300, _JWT_SECRET, id="audience-of-another-type"),
        pytest.param(_JWT_CLAIMS, 300, _JWT_FORGING_SECRET, id="forged-signature"),
    ],
)
def test_security_plugin_jwt_auth_rejects_invalid_token_with_bearer_challenge(
    claims: dict[str, Any], exp_delta: int, signing_secret: str
) -> None:
    """Expired, mis-issued, mis-addressed, and forged HMAC tokens get a 401 with a Bearer challenge."""
    cfg = SecurityConfig(jwt_issuer=_JWT_ISSUER, jwt_audience="orders-api")
    app = Vertebra(plugins=[SecurityPlugin(cfg, jwt_auth=JWTAuthGuard(secret=_JWT_SECRET))])

    @app.get("/whoami")
    def whoami(sec_ctx: TypeDependency[SecurityContext]) -> dict[str, bool]:
        return {"authenticated": sec_ctx.is_authenticated}

    token = _hs256_token(claims, signing_secret, exp_delta=exp_delta)
    spec = compile_handler_spec(app._handlers[_make_handler_id("GET", "/whoami")])
    with pytest.raises(NotAuthorizedException) as exc_info:
        spec.invoker(Request.from_parts("GET", "/whoami", b"", headers=[("authorization", f"Bearer {token}")]))
    assert exc_info.value.status_code == 401
    assert exc_info.value.headers == {"WWW-Authenticate": "Bearer"}


_ANONYMOUS_IDENTITY: dict[str, Any] = {"subject": None, "roles": [], "scopes": [], "tenant": None}


@pytest.mark.parametrize(
    ("path", "signing_secret", "expected"),
    [
        pytest.param(
            "/whoami",
            _JWT_SECRET,
            {"subject": "alice", "roles": ["admin"], "scopes": ["orders:read"], "tenant": "acme"},
            id="valid-token-maps-claims",
        ),
        pytest.param("/whoami", None, _ANONYMOUS_IDENTITY, id="no-token-is-anonymous"),
        pytest.param("/health", _JWT_FORGING_SECRET, _ANONYMOUS_IDENTITY, id="forged-token-on-excluded-path"),
    ],
)
def test_security_plugin_jwt_auth_maps_claims_and_downgrades_on_excluded_path(
    path: str, signing_secret: str | None, expected: dict[str, Any]
) -> None:
    """Verified claims populate Principal; a missing token or a bad token on an excluded path is anonymous."""
    cfg = SecurityConfig(jwt_issuer=_JWT_ISSUER, jwt_audience="orders-api", exclude_paths=("/health",))
    app = Vertebra(plugins=[SecurityPlugin(cfg, jwt_auth=JWTAuthGuard(secret=_JWT_SECRET))])

    @app.get(path)
    def whoami(principal: TypeDependency[Principal | None]) -> dict[str, Any]:
        return {
            "subject": principal.subject if principal is not None else None,
            "roles": sorted(principal.roles) if principal is not None else [],
            "scopes": sorted(principal.scopes) if principal is not None else [],
            "tenant": principal.tenant_id if principal is not None else None,
        }

    claims = {**_JWT_CLAIMS, "roles": ["admin"], "scope": "orders:read", "tenant_id": "acme"}
    headers = [("authorization", f"Bearer {_hs256_token(claims, signing_secret)}")] if signing_secret else []
    spec = compile_handler_spec(app._handlers[_make_handler_id("GET", path)])
    assert spec.invoker(Request.from_parts("GET", path, b"", headers=headers)) == expected


@pytest.mark.anyio
async def test_security_plugin_jwks_and_non_shadowing_user_principal_provider() -> None:
    """SecurityPlugin verifies async JWKS tokens and composes a user-registered Principal provider."""
    rsa_priv = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    jwk_doc = json.loads(pyjwt.algorithms.RSAAlgorithm.to_jwk(rsa_priv.public_key()))
    jwk_doc["kid"] = "sec-rsa-1"
    jwk_doc["alg"] = "RS256"
    jwk_doc["use"] = "sig"

    requester = StubRequester(lambda *_: HttpResponse(200, content=encode_json_bytes({"keys": [jwk_doc]})))
    verifier = JWKSVerifier(
        JWKSConfig(
            jwks_url="https://idp.example.test/.well-known/jwks.json",
            issuer="https://idp.example.test",
            audience="app-api",
        ),
        async_client=requester,
    )
    jwks_app = Vertebra(plugins=[SecurityPlugin(jwks=verifier)])

    @jwks_app.get("/jwks-me")
    async def jwks_me(sec_ctx: TypeDependency[SecurityContext]) -> dict[str, str | None]:
        return {"sub": sec_ctx.principal.subject if sec_ctx.principal else None}

    tok = pyjwt.encode(
        {
            "sub": "jwks-user",
            "iss": "https://idp.example.test",
            "aud": "app-api",
            "exp": int(time.time()) + 300,
        },
        rsa_priv,
        algorithm="RS256",
        headers={"kid": "sec-rsa-1"},
    )
    jwks_spec = compile_handler_spec(jwks_app._handlers[_make_handler_id("GET", "/jwks-me")])
    jwks_payload = await jwks_spec.invoker(
        Request.from_parts("GET", "/jwks-me", b"", headers=[("authorization", f"Bearer {tok}")])
    )
    assert jwks_payload == {"sub": "jwks-user"}
    await jwks_app.shutdown()

    custom_principal = Principal(subject="custom-admin", roles=frozenset({"admin"}))
    composed_app = Vertebra(
        dependencies={Principal: Provider(lambda: custom_principal, key=Principal, kind="type", scope="request")},
        plugins=[SecurityPlugin()],
    )

    @composed_app.get("/admin-only", guards=[requires_role("admin")])
    def admin_only(sec_ctx: TypeDependency[SecurityContext]) -> dict[str, str]:
        assert sec_ctx.principal is custom_principal
        return {"subject": sec_ctx.principal.subject}

    admin_spec = compile_handler_spec(composed_app._handlers[_make_handler_id("GET", "/admin-only")])
    assert admin_spec.invoker(Request.from_parts("GET", "/admin-only", b"")) == {"subject": "custom-admin"}


def _status_route(app: Vertebra, method: str, path: str) -> Any:
    """Register a route answering ``{"status": "ok"}`` and return its compiled handler spec."""

    def respond() -> dict[str, str]:
        return {"status": "ok"}

    register = app.post if method == "POST" else app.get
    register(path)(respond)
    return compile_handler_spec(app._handlers[_make_handler_id(method, path)])


def _subject_route(plugin: SecurityPlugin, path: str = "/whoami") -> Any:
    """Return the compiled spec of an async GET route reporting the request Principal subject."""
    app = Vertebra(plugins=[plugin])

    @app.get(path)
    async def whoami(principal: TypeDependency[Principal | None]) -> dict[str, str | None]:
        return {"subject": principal.subject if principal is not None else None}

    return compile_handler_spec(app._handlers[_make_handler_id("GET", path)])


@pytest.mark.parametrize(
    ("guard_kwargs", "call_kwargs", "claims"),
    [
        pytest.param({}, {}, {"sub": "alice"}, id="no-audience-expected-or-carried"),
        pytest.param({"audience": "orders-api"}, {}, {"sub": "alice", "aud": "orders-api"}, id="configured-audience"),
        pytest.param(
            {"audience": ("orders-api", "billing-api")},
            {},
            {"sub": "alice", "aud": ["reports-api", "billing-api"]},
            id="audience-list-with-one-match",
        ),
        pytest.param({}, {"audience": "orders-api"}, {"sub": "alice", "aud": "orders-api"}, id="per-call-audience"),
        pytest.param(
            {"audience": "orders-api"},
            {"audience": "billing-api"},
            {"sub": "alice", "aud": "billing-api"},
            id="per-call-audience-replaces-configured",
        ),
        pytest.param({"issuer": _JWT_ISSUER}, {}, {"sub": "alice", "iss": _JWT_ISSUER}, id="configured-issuer"),
        pytest.param({}, {"issuer": _JWT_ISSUER}, {"sub": "alice", "iss": _JWT_ISSUER}, id="per-call-issuer"),
    ],
)
def test_jwt_auth_guard_accepts_token_with_expected_issuer_and_audience(
    guard_kwargs: dict[str, Any], call_kwargs: dict[str, Any], claims: dict[str, Any]
) -> None:
    """JWTAuthGuard accepts tokens matching its configured issuer and audience or the per-call ones."""
    guard = JWTAuthGuard(_JWT_SECRET, **guard_kwargs)
    assert (guard.issuer, guard.audience) == (guard_kwargs.get("issuer"), guard_kwargs.get("audience"))
    principal = guard.verify_header(f"Bearer {_hs256_token(claims)}", **call_kwargs)
    assert principal is not None
    assert principal.sub == "alice"
    assert guard.verify_token(_hs256_token(claims), **call_kwargs).sub == "alice"


@pytest.mark.parametrize(
    ("guard_kwargs", "call_kwargs", "claims", "message"),
    [
        pytest.param(
            {}, {}, {"sub": "mallory", "aud": "billing-api"}, "Invalid JWT audience", id="audience-not-expected"
        ),
        pytest.param({}, {}, {"sub": "mallory", "aud": 5}, "Invalid JWT audience", id="numeric-audience-not-expected"),
        pytest.param(
            {}, {}, {"sub": "mallory", "aud": []}, "Invalid JWT audience", id="empty-audience-list-not-expected"
        ),
        pytest.param(
            {"audience": "orders-api"}, {}, {"sub": "mallory"}, "Invalid JWT audience", id="configured-audience-missing"
        ),
        pytest.param(
            {"audience": "orders-api"},
            {},
            {"sub": "mallory", "aud": {"orders-api": True}},
            "Invalid JWT audience",
            id="audience-of-another-type",
        ),
        pytest.param(
            {},
            {"audience": "orders-api"},
            {"sub": "mallory", "aud": "billing-api"},
            "Invalid JWT audience",
            id="per-call-audience-mismatch",
        ),
        pytest.param(
            {"audience": "orders-api"},
            {"audience": "billing-api"},
            {"sub": "mallory", "aud": "orders-api"},
            "Invalid JWT audience",
            id="configured-audience-replaced-per-call",
        ),
        pytest.param(
            {"issuer": _JWT_ISSUER},
            {},
            {"sub": "mallory", "iss": "https://evil.example.test"},
            "Invalid JWT issuer",
            id="configured-issuer-mismatch",
        ),
        pytest.param(
            {}, {"issuer": _JWT_ISSUER}, {"sub": "mallory"}, "Invalid JWT issuer", id="per-call-issuer-missing"
        ),
    ],
)
def test_jwt_auth_guard_rejects_token_with_other_issuer_or_audience(
    guard_kwargs: dict[str, Any], call_kwargs: dict[str, Any], claims: dict[str, Any], message: str
) -> None:
    """JWTAuthGuard rejects a token carrying an audience it does not expect, or lacking the expected claims."""
    guard = JWTAuthGuard(_JWT_SECRET, **guard_kwargs)
    with pytest.raises(ValueError, match=message):
        guard.verify_header(f"Bearer {_hs256_token(claims)}", **call_kwargs)
    with pytest.raises(ValueError, match=message):
        guard.verify_token(_hs256_token(claims), **call_kwargs)


@pytest.mark.parametrize(
    ("config_audience", "guard_audience", "token_claims"),
    [
        pytest.param("orders-api", None, {"aud": "orders-api"}, id="config-audience-applies-to-bare-guard"),
        pytest.param("config-api", "guard-api", {"aud": "guard-api"}, id="guard-audience-takes-precedence"),
        pytest.param(None, "guard-api", {"aud": "guard-api"}, id="guard-audience-only"),
        pytest.param(None, None, {}, id="no-audience-anywhere"),
    ],
)
@pytest.mark.anyio
async def test_security_plugin_jwt_auth_accepts_token_for_the_expected_audience(
    config_audience: str | None, guard_audience: str | None, token_claims: dict[str, Any]
) -> None:
    """SecurityConfig.jwt_audience is the expected audience unless the JWTAuthGuard carries its own."""
    plugin = SecurityPlugin(
        SecurityConfig(jwt_audience=config_audience),
        jwt_auth=JWTAuthGuard(_JWT_SECRET, audience=guard_audience),
    )
    token = _hs256_token({"sub": "alice", **token_claims})
    request = Request.from_parts("GET", "/whoami", b"", headers=[("authorization", f"Bearer {token}")])
    assert await _subject_route(plugin).invoker(request) == {"subject": "alice"}


@pytest.mark.parametrize(
    ("config_audience", "guard_audience", "token_claims"),
    [
        pytest.param("orders-api", None, {"aud": "billing-api"}, id="config-audience-mismatch"),
        pytest.param("orders-api", None, {}, id="config-audience-missing-from-token"),
        pytest.param("config-api", "guard-api", {"aud": "config-api"}, id="guard-audience-not-replaced-by-config"),
        pytest.param(None, None, {"aud": "billing-api"}, id="audience-carried-but-none-expected"),
    ],
)
@pytest.mark.anyio
async def test_security_plugin_jwt_auth_rejects_token_for_another_audience(
    config_audience: str | None, guard_audience: str | None, token_claims: dict[str, Any]
) -> None:
    """A token addressed to another audience, or to any audience when none is expected, gets a 401."""
    plugin = SecurityPlugin(
        SecurityConfig(jwt_audience=config_audience),
        jwt_auth=JWTAuthGuard(_JWT_SECRET, audience=guard_audience),
    )
    token = _hs256_token({"sub": "mallory", **token_claims})
    request = Request.from_parts("GET", "/whoami", b"", headers=[("authorization", f"Bearer {token}")])
    with pytest.raises(NotAuthorizedException) as exc_info:
        await _subject_route(plugin).invoker(request)
    assert exc_info.value.status_code == 401
    assert exc_info.value.headers == {"WWW-Authenticate": "Bearer"}


_JWKS_KEY_ID = "sec-ec-1"


def _es256_jwks_verifier(
    issuer: str | None = _JWT_ISSUER, audience: str | None = "orders-api"
) -> tuple[JWKSVerifier, ec.EllipticCurvePrivateKey]:
    """Return a JWKSVerifier answering from an in-process key set, with the matching ES256 private key."""
    private_key = ec.generate_private_key(ec.SECP256R1())
    jwk_doc = json.loads(pyjwt.algorithms.ECAlgorithm.to_jwk(private_key.public_key()))
    jwk_doc.update(kid=_JWKS_KEY_ID, alg="ES256", use="sig")
    requester = StubRequester(lambda *_: HttpResponse(200, content=encode_json_bytes({"keys": [jwk_doc]})))
    config = JWKSConfig(
        jwks_url="https://idp.example.test/.well-known/jwks.json",
        issuer=issuer,
        audience=audience,
    )
    return JWKSVerifier(config, async_client=requester), private_key


def _es256_token(claims: dict[str, Any], private_key: ec.EllipticCurvePrivateKey) -> str:
    """Return an unexpired ES256 token signed by private_key under the stub key id."""
    payload = {**claims, "exp": int(time.time()) + 300}
    return pyjwt.encode(payload, private_key, algorithm="ES256", headers={"kid": _JWKS_KEY_ID})


def _hmac_token_for_alice(_jwks_key: ec.EllipticCurvePrivateKey) -> str:
    return _hs256_token(_JWT_CLAIMS)


def _jwks_token_for_alice(jwks_key: ec.EllipticCurvePrivateKey) -> str:
    return _es256_token(_JWT_CLAIMS, jwks_key)


def _hmac_token_under_another_secret(_jwks_key: ec.EllipticCurvePrivateKey) -> str:
    return _hs256_token(_JWT_CLAIMS, _JWT_FORGING_SECRET)


def _jwks_token_under_another_key(_jwks_key: ec.EllipticCurvePrivateKey) -> str:
    return _es256_token(_JWT_CLAIMS, ec.generate_private_key(ec.SECP256R1()))


def _jwks_token_for_another_audience(jwks_key: ec.EllipticCurvePrivateKey) -> str:
    return _es256_token({**_JWT_CLAIMS, "aud": "billing-api"}, jwks_key)


def _jwks_and_hmac_plugin(
    exclude_paths: tuple[str, ...] = (), hmac_scheme: str = "Bearer"
) -> tuple[SecurityPlugin, ec.EllipticCurvePrivateKey]:
    """Return a SecurityPlugin verifying both JWKS and HMAC bearer tokens, with the JWKS private key."""
    verifier, jwks_key = _es256_jwks_verifier()
    config = SecurityConfig(jwt_issuer=_JWT_ISSUER, jwt_audience="orders-api", exclude_paths=exclude_paths)
    hmac_guard = JWTAuthGuard(_JWT_SECRET, scheme=hmac_scheme)
    return SecurityPlugin(config, jwks=verifier, jwt_auth=hmac_guard), jwks_key


@pytest.mark.parametrize(
    "build_token",
    [
        pytest.param(_hmac_token_for_alice, id="hs256-token-verified-by-hmac-guard"),
        pytest.param(_jwks_token_for_alice, id="es256-token-verified-by-jwks"),
    ],
)
@pytest.mark.anyio
async def test_security_plugin_jwks_with_hmac_guard_accepts_tokens_from_either_source(build_token: Any) -> None:
    """With jwks and jwt_auth both configured, a token the JWKS verifier rejects is tried against the HMAC guard."""
    plugin, jwks_key = _jwks_and_hmac_plugin()
    headers = [("authorization", f"Bearer {build_token(jwks_key)}")]
    request = Request.from_parts("GET", "/whoami", b"", headers=headers)
    assert await _subject_route(plugin).invoker(request) == {"subject": "alice"}


@pytest.mark.parametrize(
    "build_token",
    [
        pytest.param(_hmac_token_under_another_secret, id="hs256-token-under-another-secret"),
        pytest.param(_jwks_token_under_another_key, id="es256-token-under-another-key"),
        pytest.param(_jwks_token_for_another_audience, id="es256-token-for-another-audience"),
    ],
)
@pytest.mark.anyio
async def test_security_plugin_jwks_with_hmac_guard_rejects_token_neither_source_verifies(build_token: Any) -> None:
    """A bearer token rejected by both the JWKS verifier and the HMAC guard gets a 401 with a Bearer challenge."""
    plugin, jwks_key = _jwks_and_hmac_plugin()
    headers = [("authorization", f"Bearer {build_token(jwks_key)}")]
    request = Request.from_parts("GET", "/whoami", b"", headers=headers)
    with pytest.raises(NotAuthorizedException) as exc_info:
        await _subject_route(plugin).invoker(request)
    assert exc_info.value.status_code == 401
    assert exc_info.value.headers == {"WWW-Authenticate": "Bearer"}


@pytest.mark.anyio
async def test_security_plugin_jwks_rejection_stands_when_hmac_guard_reads_another_scheme() -> None:
    """A bearer token the JWKS verifier rejects stays a 401 when the HMAC guard only reads another scheme."""
    plugin, jwks_key = _jwks_and_hmac_plugin(hmac_scheme="Token")
    headers = [("authorization", f"Bearer {_jwks_token_for_another_audience(jwks_key)}")]
    request = Request.from_parts("GET", "/whoami", b"", headers=headers)
    with pytest.raises(NotAuthorizedException) as exc_info:
        await _subject_route(plugin).invoker(request)
    assert exc_info.value.status_code == 401
    assert exc_info.value.headers == {"WWW-Authenticate": "Bearer"}


@pytest.mark.anyio
async def test_security_plugin_jwks_with_hmac_guard_is_anonymous_for_bad_token_on_excluded_path() -> None:
    """On an excluded path a token neither source verifies downgrades the request to anonymous."""
    plugin, jwks_key = _jwks_and_hmac_plugin(exclude_paths=("/health",))
    headers = [("authorization", f"Bearer {_hmac_token_under_another_secret(jwks_key)}")]
    request = Request.from_parts("GET", "/health", b"", headers=headers)
    assert await _subject_route(plugin, "/health").invoker(request) == {"subject": None}


@pytest.mark.parametrize(
    "claims",
    [
        pytest.param(_JWT_CLAIMS, id="configured-issuer-and-audience"),
        pytest.param({**_JWT_CLAIMS, "aud": ["reports-api", "orders-api"]}, id="audience-list-with-match"),
    ],
)
@pytest.mark.anyio
async def test_security_plugin_applies_config_issuer_and_audience_to_caller_supplied_jwks_verifier(
    claims: dict[str, Any],
) -> None:
    """SecurityConfig issuer and audience admit matching tokens from a JWKS verifier that checks neither itself."""
    verifier, jwks_key = _es256_jwks_verifier(issuer=None, audience=None)
    plugin = SecurityPlugin(SecurityConfig(jwt_issuer=_JWT_ISSUER, jwt_audience="orders-api"), jwks=verifier)
    headers = [("authorization", f"Bearer {_es256_token(claims, jwks_key)}")]
    request = Request.from_parts("GET", "/whoami", b"", headers=headers)
    assert await _subject_route(plugin).invoker(request) == {"subject": "alice"}


@pytest.mark.parametrize(
    "claims",
    [
        pytest.param({**_JWT_CLAIMS, "aud": "billing-api"}, id="another-audience"),
        pytest.param({"sub": "alice", "iss": _JWT_ISSUER}, id="missing-audience"),
        pytest.param({**_JWT_CLAIMS, "iss": "https://evil.example.test"}, id="another-issuer"),
        pytest.param({"sub": "alice", "aud": "orders-api"}, id="missing-issuer"),
    ],
)
@pytest.mark.anyio
async def test_security_plugin_rejects_jwks_token_outside_config_issuer_and_audience(claims: dict[str, Any]) -> None:
    """A validly signed JWKS token for another issuer or audience than SecurityConfig names gets a 401."""
    verifier, jwks_key = _es256_jwks_verifier(issuer=None, audience=None)
    plugin = SecurityPlugin(SecurityConfig(jwt_issuer=_JWT_ISSUER, jwt_audience="orders-api"), jwks=verifier)
    headers = [("authorization", f"Bearer {_es256_token(claims, jwks_key)}")]
    request = Request.from_parts("GET", "/whoami", b"", headers=headers)
    with pytest.raises(NotAuthorizedException) as exc_info:
        await _subject_route(plugin).invoker(request)
    assert exc_info.value.status_code == 401
    assert exc_info.value.headers == {"WWW-Authenticate": "Bearer"}


@pytest.mark.parametrize(
    ("plugin_owned", "expected_closes"),
    [pytest.param(True, 1, id="built-from-jwks-config"), pytest.param(False, 0, id="caller-supplied-verifier")],
)
@pytest.mark.anyio
async def test_security_plugin_closes_only_the_jwks_verifier_it_built(
    plugin_owned: bool, expected_closes: int, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Shutdown closes a JWKSVerifier built from JWKSConfig and leaves a caller-supplied verifier open."""
    closed: list[JWKSVerifier] = []

    async def record_aclose(verifier: JWKSVerifier) -> None:
        closed.append(verifier)

    monkeypatch.setattr(JWKSVerifier, "aclose", record_aclose)
    jwks_config = JWKSConfig(jwks_url="https://idp.example.test/.well-known/jwks.json")
    plugin = SecurityPlugin(jwks=jwks_config if plugin_owned else JWKSVerifier(jwks_config))
    app = Vertebra(plugins=[plugin])
    await app.shutdown()
    assert closed == [plugin.jwks_verifier] * expected_closes


_CSRF_SECRET = "csrf-secret"
_CSRF_EXCLUDES = ("/webhook", "/hooks/*")


def _csrf_route(path: str = "/submit") -> tuple[CsrfMiddleware, Any]:
    """Return the CSRF middleware of a SecurityPlugin app and the compiled spec of its POST route at path."""
    plugin = SecurityPlugin(SecurityConfig(csrf=CsrfConfig(secret=_CSRF_SECRET, exclude_paths=_CSRF_EXCLUDES)))
    spec = _status_route(Vertebra(plugins=[plugin]), "POST", path)
    assert plugin.csrf_middleware is not None
    return plugin.csrf_middleware, spec


def _csrf_headers(middleware: CsrfMiddleware, templates: list[tuple[str, str]]) -> list[tuple[str, str]]:
    """Fill ``{token}``, ``{other}``, and ``{foreign}`` in header templates.

    ``token`` and ``other`` are two tokens issued by middleware; ``foreign`` is
    a token signed under another secret.
    """
    values = {
        "token": middleware.generate_token(),
        "other": middleware.generate_token(),
        "foreign": CsrfMiddleware(CsrfConfig(secret="another-secret")).generate_token(),
    }
    return [(name, template.format(**values)) for name, template in templates]


@pytest.mark.parametrize(
    "templates",
    [
        pytest.param([("x-csrf-token", "{token}"), ("cookie", "vtb_csrf={token}")], id="matching-pair"),
        pytest.param([("X-CSRF-Token", "{token}"), ("Cookie", "vtb_csrf={token}")], id="mixed-case-header-names"),
        pytest.param(
            [("x-csrf-token", "{token}"), ("cookie", "theme=dark; vtb_csrf={token}; lang=en")],
            id="cookie-among-others",
        ),
        pytest.param([("x-csrf-token", "{token}"), ("cookie", 'vtb_csrf="{token}"')], id="quoted-cookie-value"),
        pytest.param(
            [("x-csrf-token", "{token}"), ("cookie", "theme=dark"), ("cookie", "vtb_csrf={token}")],
            id="cookie-on-a-second-field-line",
        ),
        pytest.param(
            [("x-csrf-token", "{token}"), ("cookie", "no-separator; =orphan; vtb_csrf={token}")],
            id="cookie-after-malformed-pairs",
        ),
    ],
)
def test_security_plugin_csrf_accepts_signed_matching_header_and_cookie(templates: list[tuple[str, str]]) -> None:
    """The CSRF guard admits an unsafe request whose header and vtb_csrf cookie carry the same issued token."""
    middleware, spec = _csrf_route()
    request = Request.from_parts("POST", "/submit", b"{}", headers=_csrf_headers(middleware, templates))
    assert spec.invoker(request) == {"status": "ok"}


@pytest.mark.parametrize(
    "templates",
    [
        pytest.param([], id="no-tokens"),
        pytest.param([("x-csrf-token", "{token}"), ("cookie", "vtb_csrf={other}")], id="mismatch"),
        pytest.param([("x-csrf-token", "{token}")], id="header-without-cookie"),
        pytest.param([("cookie", "vtb_csrf={token}")], id="cookie-without-header"),
        pytest.param([("x-csrf-token", "{token}"), ("cookie", "csrf={token}")], id="cookie-under-another-name"),
        pytest.param([("x-csrf-token", "{token}"), ("cookie", "vtb_csrf_old={token}")], id="cookie-name-with-suffix"),
        pytest.param([("x-csrf-token", "token-a"), ("cookie", "vtb_csrf=token-a")], id="unsigned-pair"),
        pytest.param(
            [("x-csrf-token", "nonce.signature"), ("cookie", "vtb_csrf=nonce.signature")],
            id="unsigned-pair-with-separator",
        ),
        pytest.param(
            [("x-csrf-token", "{foreign}"), ("cookie", "vtb_csrf={foreign}")], id="signed-under-another-secret"
        ),
        pytest.param([("x-csrf-token", "x{token}"), ("cookie", "vtb_csrf=x{token}")], id="altered-nonce"),
        pytest.param([("x-csrf-token", "{token}0"), ("cookie", "vtb_csrf={token}0")], id="extended-signature"),
        pytest.param([("x-csrf-token", "té"), ("cookie", "vtb_csrf=té")], id="non-ascii-pair"),
        pytest.param([("x-csrf-token", "{token}é"), ("cookie", "vtb_csrf={token}é")], id="non-ascii-suffix"),
        pytest.param([("x-csrf-token", "{token}"), ("cookie", ";;;")], id="cookie-header-without-pairs"),
        pytest.param([("x-csrf-token", "{token}"), ("cookie", "vtb_csrf")], id="cookie-name-without-value"),
        pytest.param([("x-csrf-token", "{token}"), ("cookie", "={token}")], id="cookie-value-without-name"),
    ],
)
def test_security_plugin_csrf_rejects_unpaired_unsigned_or_malformed_tokens(templates: list[tuple[str, str]]) -> None:
    """The CSRF guard answers 403 unless header and cookie carry the same token signed under the secret."""
    middleware, spec = _csrf_route()
    request = Request.from_parts("POST", "/submit", b"{}", headers=_csrf_headers(middleware, templates))
    with pytest.raises(PermissionDeniedError) as exc_info:
        spec.invoker(request)
    assert exc_info.value.status_code == 403


@pytest.mark.parametrize(
    "path",
    [
        pytest.param("/webhook", id="exact"),
        pytest.param("/hooks/github", id="wildcard-child"),
        pytest.param("/healthz", id="default-probe"),
    ],
)
def test_security_plugin_csrf_skips_excluded_paths(path: str) -> None:
    """Exact, wildcard, and SecurityConfig default exclusions bypass the CSRF guard."""
    _, spec = _csrf_route(path)
    assert spec.invoker(Request.from_parts("POST", path, b"{}")) == {"status": "ok"}


@pytest.mark.parametrize(
    "path",
    [
        pytest.param("/webhooks", id="sibling-of-exact"),
        pytest.param("/webhook/admin", id="child-of-exact"),
        pytest.param("/hooksmith", id="sibling-of-wildcard"),
        pytest.param("/healthz-admin", id="sibling-of-default-probe"),
    ],
)
def test_security_plugin_csrf_enforces_paths_sharing_a_prefix_with_exclusions(path: str) -> None:
    """Paths that only share a prefix with an exclusion stay CSRF protected."""
    _, spec = _csrf_route(path)
    with pytest.raises(PermissionDeniedError):
        spec.invoker(Request.from_parts("POST", path, b"{}"))


@pytest.mark.parametrize(
    ("header_token", "cookie_token"),
    [
        pytest.param("plain", "plain", id="unsigned-pair"),
        pytest.param("té", "té", id="non-ascii-pair"),
        pytest.param("\udc80", "\udc80", id="lone-surrogate-pair"),
        pytest.param("", "", id="empty-pair"),
    ],
)
def test_csrf_middleware_verify_request_refuses_tokens_it_did_not_issue(header_token: str, cookie_token: str) -> None:
    """CsrfMiddleware.verify_request returns False for equal header and cookie values that carry no valid signature."""
    csrf = CsrfMiddleware(CsrfConfig(secret=_CSRF_SECRET))
    assert csrf.verify_request("POST", {"x-csrf-token": header_token}, {"vtb_csrf": cookie_token}) is False


@pytest.mark.parametrize(
    "build",
    [
        pytest.param(CsrfMiddleware, id="middleware"),
        pytest.param(lambda csrf: SecurityPlugin(SecurityConfig(csrf=csrf)), id="plugin"),
    ],
)
def test_csrf_config_with_empty_secret_is_rejected(build: Any) -> None:
    """An empty CsrfConfig.secret cannot sign tokens, so building the middleware or the plugin fails."""
    with pytest.raises(ValueError, match=r"CsrfConfig\.secret must be a non-empty string"):
        build(CsrfConfig(secret=""))


@pytest.mark.parametrize(
    ("elapsed_seconds", "expected"),
    [
        pytest.param(0.0, [False, False, False], id="no-time-no-refill"),
        pytest.param(29.0, [False, False, False], id="partial-token"),
        pytest.param(31.0, [True, False, False], id="one-token"),
        pytest.param(3600.0, [True, True, False], id="refill-capped-at-capacity"),
    ],
)
def test_rate_limiter_refills_at_configured_rate_up_to_capacity(elapsed_seconds: float, expected: list[bool]) -> None:
    """RateLimiter refills requests_per_window tokens per window_seconds and never exceeds capacity."""
    limiter = RateLimiter(RateLimitConfig(requests_per_window=2, window_seconds=60))
    assert [limiter.allow("client", now=100.0) for _ in range(3)] == [True, True, False]
    later = 100.0 + elapsed_seconds
    assert [limiter.allow("client", now=later) for _ in range(3)] == expected


def test_rate_limiter_shares_one_overflow_bucket_at_max_keys_and_drops_idle_keys() -> None:
    """At max_keys, untracked keys draw from one shared bucket until a window passes and idle keys are dropped."""
    limiter = RateLimiter(RateLimitConfig(requests_per_window=1, window_seconds=60, max_keys=2))
    assert [limiter.allow(key, now=0.0) for key in ("a", "b")] == [True, True]
    assert [limiter.allow(key, now=1.0) for key in ("c", "d", "a")] == [True, False, False]
    assert [limiter.allow(key, now=61.5) for key in ("c", "d")] == [True, True]
    assert [limiter.allow(key, now=61.5) for key in ("e", "f")] == [True, False]
    limiter.reset()
    assert limiter.allow("f", now=61.5) is True


@pytest.mark.parametrize("field_name", ["requests_per_window", "window_seconds", "trusted_proxy_hops", "max_keys"])
@pytest.mark.parametrize(
    "build",
    [
        pytest.param(RateLimiter, id="limiter"),
        pytest.param(lambda rate_limit: SecurityPlugin(SecurityConfig(rate_limit=rate_limit)), id="plugin"),
    ],
)
def test_rate_limit_config_values_below_one_are_rejected(field_name: str, build: Any) -> None:
    """Building a limiter, directly or through the plugin, fails for a non-positive limit, window, hop count, or key bound."""
    config = msgspec.structs.replace(RateLimitConfig(), **{field_name: 0})
    with pytest.raises(ValueError, match=rf"RateLimitConfig\.{field_name} must be at least 1"):
        build(config)


def _limited_route(rate_limit: RateLimitConfig, path: str = "/limited") -> Any:
    """Return the compiled spec of a GET route behind a SecurityPlugin rate limit with no plugin-level exclusions."""
    plugin = SecurityPlugin(SecurityConfig(rate_limit=rate_limit, exclude_paths=()))
    return _status_route(Vertebra(plugins=[plugin]), "GET", path)


def test_security_plugin_rate_limit_reports_seconds_until_next_token_and_keys_by_proxy_hop() -> None:
    """Exhaustion raises 429 with Retry-After set to the refill time of one token; another client is unaffected."""
    spec = _limited_route(RateLimitConfig(requests_per_window=2, window_seconds=45))
    first_client = Request.from_parts("GET", "/limited", b"", headers=[("x-forwarded-for", "203.0.113.7")])
    second_client = Request.from_parts("GET", "/limited", b"", headers=[("x-forwarded-for", "203.0.113.8")])
    assert [spec.invoker(first_client) for _ in range(2)] == [{"status": "ok"}] * 2
    with pytest.raises(TooManyRequestsException) as exc_info:
        spec.invoker(first_client)
    assert exc_info.value.status_code == 429
    assert exc_info.value.headers == {"Retry-After": "23"}
    assert spec.invoker(second_client) == {"status": "ok"}


def test_security_plugin_rate_limit_skips_limiter_excluded_paths() -> None:
    """Paths listed in RateLimitConfig.exclude_paths are never counted against the client."""
    rate_limit = RateLimitConfig(requests_per_window=1, window_seconds=60, exclude_paths=("/metrics",))
    spec = _limited_route(rate_limit, "/metrics")
    request = Request.from_parts("GET", "/metrics", b"", headers=[("x-forwarded-for", "203.0.113.7")])
    assert [spec.invoker(request) for _ in range(3)] == [{"status": "ok"}] * 3


@pytest.mark.parametrize(
    ("trusted_proxy_hops", "templates"),
    [
        pytest.param(1, [("x-forwarded-for", "198.51.100.{n}, 203.0.113.7")], id="leading-hop-rotated"),
        pytest.param(
            1,
            [("x-forwarded-for", "198.51.100.{n}"), ("x-forwarded-for", "203.0.113.7")],
            id="leading-field-line-rotated",
        ),
        pytest.param(2, [("x-forwarded-for", "198.51.100.{n}, 203.0.113.7, 10.0.0.1")], id="two-trusted-hops"),
        pytest.param(1, [("x-forwarded-for", "198.51.100.{n},, 203.0.113.7, ")], id="empty-hops-dropped"),
    ],
)
def test_security_plugin_rate_limit_ignores_hops_supplied_by_the_client(
    trusted_proxy_hops: int, templates: list[tuple[str, str]]
) -> None:
    """Rotating the forwarded-for entries a client prepends does not move its requests to another bucket."""
    rate_limit = RateLimitConfig(requests_per_window=2, window_seconds=60, trusted_proxy_hops=trusted_proxy_hops)
    spec = _limited_route(rate_limit)
    requests = [
        Request.from_parts("GET", "/limited", b"", headers=[(name, value.format(n=n)) for name, value in templates])
        for n in range(3)
    ]
    assert [spec.invoker(request) for request in requests[:2]] == [{"status": "ok"}] * 2
    with pytest.raises(TooManyRequestsException):
        spec.invoker(requests[2])


@pytest.mark.parametrize(
    ("rate_limit_kwargs", "templates"),
    [
        pytest.param({}, [], id="header-absent"),
        pytest.param({"key_header": None}, [("x-forwarded-for", "203.0.113.{n}")], id="key-header-disabled"),
        pytest.param({"trusted_proxy_hops": 2}, [("x-forwarded-for", "203.0.113.{n}")], id="fewer-hops-than-trusted"),
        pytest.param({}, [("x-forwarded-for", " , ")], id="only-empty-hops"),
    ],
)
def test_security_plugin_rate_limit_shares_one_bucket_without_a_usable_client_key(
    rate_limit_kwargs: dict[str, Any], templates: list[tuple[str, str]]
) -> None:
    """Requests with no trusted forwarded-for hop are all counted against a single bucket."""
    spec = _limited_route(RateLimitConfig(requests_per_window=2, window_seconds=60, **rate_limit_kwargs))
    requests = [
        Request.from_parts("GET", "/limited", b"", headers=[(name, value.format(n=n)) for name, value in templates])
        for n in range(3)
    ]
    assert [spec.invoker(request) for request in requests[:2]] == [{"status": "ok"}] * 2
    with pytest.raises(TooManyRequestsException):
        spec.invoker(requests[2])


def _context_route(plugin: SecurityPlugin) -> Any:
    """Return the compiled spec of a GET route reporting the request SecurityContext."""
    app = Vertebra(plugins=[plugin])

    @app.get("/context")
    def read_context(sec_ctx: TypeDependency[SecurityContext]) -> dict[str, Any]:
        return {
            "subject": sec_ctx.principal.subject if sec_ctx.principal is not None else None,
            "client_ip": sec_ctx.client_ip,
            "headers": sec_ctx.headers,
        }

    return compile_handler_spec(app._handlers[_make_handler_id("GET", "/context")])


def test_security_plugin_without_auth_source_builds_context_without_reading_the_request() -> None:
    """With no authentication source the SecurityContext carries no request headers and no forwarded address."""
    headers = [("x-forwarded-for", "203.0.113.7"), ("authorization", "Bearer opaque")]
    request = Request.from_parts("GET", "/context", b"", headers=headers)
    assert _context_route(SecurityPlugin()).invoker(request) == {
        "subject": None,
        "client_ip": "127.0.0.1",
        "headers": {},
    }


@pytest.mark.parametrize(
    ("rate_limit", "forwarded", "expected_ip"),
    [
        pytest.param(None, ["198.51.100.9, 203.0.113.7"], "203.0.113.7", id="nearest-proxy-hop-by-default"),
        pytest.param(None, ["198.51.100.9", "203.0.113.7"], "203.0.113.7", id="hop-on-a-second-field-line"),
        pytest.param(
            RateLimitConfig(trusted_proxy_hops=2),
            ["198.51.100.9, 203.0.113.7, 10.0.0.1"],
            "203.0.113.7",
            id="rate-limit-trusted-hops",
        ),
        pytest.param(RateLimitConfig(trusted_proxy_hops=2), ["203.0.113.7"], "127.0.0.1", id="fewer-hops-than-trusted"),
        pytest.param(None, [], "127.0.0.1", id="header-absent"),
    ],
)
def test_security_plugin_with_auth_source_puts_headers_and_trusted_client_address_on_context(
    rate_limit: RateLimitConfig | None, forwarded: list[str], expected_ip: str
) -> None:
    """With an authentication source the SecurityContext holds lowercase headers and the trusted forwarded hop."""
    plugin = SecurityPlugin(SecurityConfig(rate_limit=rate_limit), jwt_auth=JWTAuthGuard(_JWT_SECRET))
    authorization = f"Bearer {_hs256_token({'sub': 'alice'})}"
    headers = [("Authorization", authorization), *(("X-Forwarded-For", value) for value in forwarded)]
    payload = _context_route(plugin).invoker(Request.from_parts("GET", "/context", b"", headers=headers))
    assert payload["subject"] == "alice"
    assert payload["client_ip"] == expected_ip
    assert payload["headers"]["authorization"] == authorization
    assert sorted(payload["headers"]) == (["authorization", "x-forwarded-for"] if forwarded else ["authorization"])


class _StubIapSource:
    """IAP identity source accepting exactly one assertion value and recording the threads that call it."""

    def __init__(self) -> None:
        self.resolve_threads: list[int] = []

    def resolve(self, request: Any) -> CallerIdentity | None:
        self.resolve_threads.append(threading.get_ident())
        if request.headers.get("x-goog-iap-jwt-assertion") != "good-assertion":
            return None
        return CallerIdentity(user_id="user-1", email="user@example.test", roles=("viewer",), auth_scheme="iap")


def _iap_route(plugin: SecurityPlugin) -> Any:
    """Return the compiled spec of a GET route reporting the IAP-derived Principal."""
    app = Vertebra(plugins=[plugin])

    @app.get("/iap-me")
    def iap_me(principal: TypeDependency[Principal | None]) -> dict[str, Any]:
        return {
            "subject": principal.subject if principal is not None else None,
            "email": principal.email if principal is not None else None,
            "roles": sorted(principal.roles) if principal is not None else [],
        }

    return compile_handler_spec(app._handlers[_make_handler_id("GET", "/iap-me")])


@pytest.mark.parametrize(
    ("headers", "expected"),
    [
        pytest.param(
            [("x-goog-iap-jwt-assertion", "good-assertion")],
            {"subject": "user-1", "email": "user@example.test", "roles": ["viewer"]},
            id="valid-assertion",
        ),
        pytest.param([], {"subject": None, "email": None, "roles": []}, id="no-assertion-is-anonymous"),
    ],
)
def test_security_plugin_iap_source_populates_principal(
    headers: list[tuple[str, str]], expected: dict[str, Any]
) -> None:
    """A verified IAP assertion becomes the request Principal; a request without the header stays anonymous."""
    spec = _iap_route(SecurityPlugin(iap_source=_StubIapSource()))
    assert spec.invoker(Request.from_parts("GET", "/iap-me", b"", headers=headers)) == expected


def test_security_plugin_iap_rejects_invalid_assertion_and_configures_iap() -> None:
    """An unverifiable IAP assertion is a 401, and SecurityConfig.iap wires an IAP identity source."""
    spec = _iap_route(SecurityPlugin(iap_source=_StubIapSource()))
    forged = Request.from_parts("GET", "/iap-me", b"", headers=[("x-goog-iap-jwt-assertion", "forged")])
    with pytest.raises(NotAuthorizedException) as exc_info:
        spec.invoker(forged)
    assert exc_info.value.status_code == 401
    configured = SecurityPlugin(SecurityConfig(iap=IapConfig(audience="/projects/12345/global/backendServices/67890")))
    assert configured.iap_source is not None
    configured_spec = _iap_route(configured)
    with pytest.raises(NotAuthorizedException) as configured_exc:
        configured_spec.invoker(forged)
    assert configured_exc.value.status_code == 401


@pytest.mark.anyio
async def test_security_plugin_async_context_verifies_iap_assertion_on_a_worker_thread() -> None:
    """With a JWKS verifier configured, the IAP source runs on a worker thread instead of the event loop thread."""
    source = _StubIapSource()
    verifier, _ = _es256_jwks_verifier()
    spec = _subject_route(SecurityPlugin(jwks=verifier, iap_source=source))
    headers = [("x-goog-iap-jwt-assertion", "good-assertion")]
    assert await spec.invoker(Request.from_parts("GET", "/whoami", b"", headers=headers)) == {"subject": "user-1"}
    assert len(source.resolve_threads) == 1
    assert source.resolve_threads[0] != threading.get_ident()


def test_security_plugin_instance_on_two_apps_enforces_one_limiter_and_csrf_middleware() -> None:
    """A SecurityPlugin registered on two apps exposes and enforces the same RateLimiter and CsrfMiddleware on both."""
    plugin = SecurityPlugin(
        SecurityConfig(
            csrf=CsrfConfig(secret=_CSRF_SECRET),
            rate_limit=RateLimitConfig(requests_per_window=2, window_seconds=60),
        )
    )
    first_app = Vertebra(plugins=[plugin])
    second_app = Vertebra(plugins=[plugin])
    first_spec = _status_route(first_app, "POST", "/submit")
    second_spec = _status_route(second_app, "POST", "/submit")

    assert plugin.rate_limiter is not None
    assert plugin.csrf_middleware is not None
    assert first_app.state["rate_limiter"] is plugin.rate_limiter
    assert second_app.state["rate_limiter"] is plugin.rate_limiter
    assert first_app.state["csrf_middleware"] is plugin.csrf_middleware
    assert second_app.state["csrf_middleware"] is plugin.csrf_middleware

    token = plugin.csrf_middleware.generate_token()
    headers = [("x-csrf-token", token), ("cookie", f"vtb_csrf={token}"), ("x-forwarded-for", "203.0.113.7")]
    request = Request.from_parts("POST", "/submit", b"{}", headers=headers)
    assert first_spec.invoker(request) == {"status": "ok"}
    assert second_spec.invoker(request) == {"status": "ok"}
    with pytest.raises(TooManyRequestsException):
        first_spec.invoker(request)


@pytest.mark.parametrize("submodule_name", ["auth", "database", "realtime_auth", "storage", "vite"])
def test_framework_package_lazy_submodule_exports(submodule_name: str, monkeypatch: pytest.MonkeyPatch) -> None:
    """vertebra.framework resolves each lazy submodule name to that submodule through its module __getattr__."""
    monkeypatch.delitem(vars(framework_pkg), submodule_name, raising=False)
    assert submodule_name in framework_pkg.__all__
    assert getattr(framework_pkg, submodule_name) is importlib.import_module(f"vertebra.framework.{submodule_name}")


def test_htmx_plugin_injects_request_and_materializes_response() -> None:
    """A handler receives HTMXRequest from DI and its HTMXResponse becomes a native response with HX headers."""
    app = Vertebra(plugins=[HTMXPlugin()])

    @app.post("/hx-save")
    def hx_save(hx: TypeDependency[HTMXRequest]) -> HTMXResponse:
        label = hx.target or "none"
        return HTMXResponse(
            html=f"<div>saved:{label}</div>",
            status_code=201,
            reswap="outerHTML",
            trigger={"saved": True},
        )

    hx_spec = compile_handler_spec(app._handlers[_make_handler_id("POST", "/hx-save")])
    hx_raw = hx_spec.invoker(
        Request.from_parts(
            "POST",
            "/hx-save",
            b"",
            headers=[("hx-request", "true"), ("hx-target", "card-7")],
        )
    )
    hx_resp = _materialize_response(hx_raw, 1, hx_spec.status_code)
    header_map = {k.decode("latin-1").lower(): v.decode("latin-1") for k, v in hx_resp.headers}
    assert hx_resp.status == 201
    assert header_map["content-type"] == "text/html; charset=utf-8"
    assert header_map["hx-reswap"] == "outerHTML"
    assert header_map["hx-trigger"] == '{"saved":true}'
    assert bytes(hx_resp.body) == b"<div>saved:card-7</div>"


def test_storage_plugin_registers_registries_and_named_object_stores() -> None:
    """StoragePlugin exposes both registries, the default object stores, and one named key per alias."""
    app = Vertebra(plugins=[StoragePlugin({"uploads": MemoryConfig(), "avatars": "memory://"}, default_name="uploads")])
    assert app.dependency_context is not None
    solve = app.dependency_context.solve_sync
    async_registry = solve(AsyncStorageRegistry)
    sync_registry = solve(SyncStorageRegistry)
    assert async_registry is app.state["storage_registry"]
    assert sync_registry is app.state["sync_storage_registry"]
    assert solve(AsyncObjectStore) is async_registry["uploads"]
    assert solve(SyncObjectStore) is sync_registry["uploads"]
    assert solve("storage") is async_registry["uploads"]
    assert solve("sync_storage") is sync_registry["uploads"]
    assert solve("avatars_storage") is async_registry["avatars"]
    assert solve("avatars_sync_storage") is sync_registry["avatars"]


class _RecordingDriver:
    """Key-value driver that keeps writes and counts close calls."""

    def __init__(self) -> None:
        self.data: dict[str, tuple[bytes, int | None]] = {}
        self.closes = 0

    async def set(self, key: str, value: bytes, *, px: int | None = None) -> None:
        self.data[key] = (value, px)

    async def get(self, key: str) -> bytes | None:
        entry = self.data.get(key)
        return entry[0] if entry is not None else None

    async def close(self) -> None:
        self.closes += 1


@pytest.mark.anyio
async def test_stores_plugin_injected_store_writes_through_driver_and_closes_once_on_shutdown() -> None:
    """The DI-resolved store writes to its driver, and application shutdown closes that driver once."""
    driver = _RecordingDriver()
    mem_store = MemoryStore(driver=driver, key_prefix="t")
    app = Vertebra(plugins=[StoresPlugin({"cache": mem_store})])
    assert app.dependency_context is not None
    solve = app.dependency_context.solve_sync
    assert solve(BaseKeyValueStore) is mem_store
    assert solve(MemoryStore) is mem_store
    assert solve("store") is mem_store
    assert app.stores["cache"] is mem_store
    store = solve("cache_store")
    await store.set("k1", b"v1", expires_in=5)
    assert driver.data == {"t:k1": (b"v1", 5000)}
    assert await store.get("k1") == b"v1"
    assert driver.closes == 0
    await app.shutdown()
    assert driver.closes == 1


@pytest.mark.parametrize("storage_first", [True, False], ids=["storage-then-stores", "stores-then-storage"])
def test_storage_and_stores_plugins_keep_separate_keys_for_one_alias(storage_first: bool) -> None:
    """An object store and a key-value store sharing the alias `cache` resolve under different names."""
    mem_store = MemoryStore(driver=_RecordingDriver())
    storage_plugin = StoragePlugin({"default": MemoryConfig(), "cache": MemoryConfig()})
    stores_plugin = StoresPlugin({"cache": mem_store})
    plugins = [storage_plugin, stores_plugin] if storage_first else [stores_plugin, storage_plugin]
    app = Vertebra(plugins=plugins)
    assert app.dependency_context is not None
    assert app.dependency_context.solve_sync("cache_store") is mem_store
    assert app.dependency_context.solve_sync("cache_storage") is storage_plugin.async_registry["cache"]


@pytest.mark.anyio
async def test_channels_plugin_registers_typed_backend_and_bus() -> None:
    """ChannelsPlugin exposes its backend and bus by type."""
    app = Vertebra(plugins=[ChannelsPlugin(backend="memory", history=4)])
    assert app.dependency_context is not None
    assert isinstance(app.dependency_context.solve_sync(ChannelsBackend), ChannelsBackend)
    assert isinstance(app.dependency_context.solve_sync(ChannelBus), ChannelBus)
    await app.shutdown()


def _htmx_native_headers(response: HTMXResponse) -> dict[str, str]:
    """Materialize an HTMXResponse into a native response and return its headers by lowercase name."""
    native = _materialize_response(response, 1, 200)
    return {name.decode("latin-1").lower(): value.decode("latin-1") for name, value in native.headers}


@pytest.mark.parametrize(
    ("field", "header"),
    [
        pytest.param("trigger", "hx-trigger", id="trigger"),
        pytest.param("trigger_after_settle", "hx-trigger-after-settle", id="after-settle"),
        pytest.param("trigger_after_swap", "hx-trigger-after-swap", id="after-swap"),
    ],
)
def test_htmx_response_sends_non_ascii_trigger_payload_as_ascii_json(field: str, header: str) -> None:
    """A dict trigger payload reaches the native response as JSON with unicode escapes and surrogate pairs."""
    response = msgspec.structs.replace(HTMXResponse(html="<p>ok</p>"), **{field: {"toast": "saved \u2713 \U0001f600"}})
    assert _htmx_native_headers(response)[header] == '{"toast":"saved \\u2713 \\ud83d\\ude00"}'


@pytest.mark.parametrize(
    ("field", "header"),
    [
        pytest.param("push_url", "hx-push-url", id="push-url"),
        pytest.param("replace_url", "hx-replace-url", id="replace-url"),
        pytest.param("redirect", "hx-redirect", id="redirect"),
    ],
)
def test_htmx_response_percent_encodes_non_ascii_url_headers(field: str, header: str) -> None:
    """URL-valued HX headers percent-encode non-ASCII characters and keep reserved and other ASCII characters."""
    response = msgspec.structs.replace(HTMXResponse(html=""), **{field: "/caf\u00e9/\u4e2d?q=1&tab=a b#top"})
    assert _htmx_native_headers(response)[header] == "/caf%C3%A9/%E4%B8%AD?q=1&tab=a b#top"


@pytest.mark.parametrize(
    ("location", "expected"),
    [
        pytest.param("/caf\u00e9", "/caf%C3%A9", id="url"),
        pytest.param(
            '{"path": "/caf\u00e9", "target": "#main"}', '{"path": "/caf\\u00e9", "target": "#main"}', id="json-object"
        ),
    ],
)
def test_htmx_response_encodes_hx_location_from_extra_headers(location: str, expected: str) -> None:
    """An HX-Location extra header is percent-encoded as a URL or unicode-escaped as a JSON object."""
    response = HTMXResponse(html="", extra_headers={"HX-Location": location})
    assert _htmx_native_headers(response)["hx-location"] == expected


@pytest.mark.parametrize(
    ("trigger", "expected"),
    [
        pytest.param('{"toast": "saved \u2713"}', '{"toast": "saved \\u2713"}', id="json-object"),
        pytest.param("caf\u00e9-saved", "caf\u00e9-saved", id="latin-1-event-name"),
        pytest.param("item-saved, list-changed", "item-saved, list-changed", id="ascii-event-names"),
    ],
)
def test_htmx_response_escapes_string_trigger_only_when_it_is_json(trigger: str, expected: str) -> None:
    """A string trigger is unicode-escaped when it is a JSON object and otherwise sent unchanged."""
    assert HTMXResponse(html="", trigger=trigger).to_headers()["HX-Trigger"] == expected


@pytest.mark.parametrize(
    ("changes", "header"),
    [
        pytest.param({"trigger": "saved \u2713"}, "HX-Trigger", id="non-json-trigger"),
        pytest.param({"trigger_after_swap": '{"toast": "\u2713'}, "HX-Trigger-After-Swap", id="malformed-json-trigger"),
        pytest.param({"retarget": "#\u2713"}, "HX-Retarget", id="retarget"),
        pytest.param({"reselect": "#\u4e2d"}, "HX-Reselect", id="reselect"),
        pytest.param({"extra_headers": {"X-Note": "\u2713"}}, "X-Note", id="extra-header"),
    ],
)
def test_htmx_response_rejects_header_values_outside_latin_1(changes: dict[str, Any], header: str) -> None:
    """A header value that cannot be encoded raises ValueError naming the header when headers are built."""
    response = msgspec.structs.replace(HTMXResponse(html=""), **changes)
    with pytest.raises(ValueError, match=f"^{header} header value must be latin-1 encodable"):
        response.to_headers()


@pytest.mark.parametrize(
    ("response", "expected_headers"),
    [
        pytest.param(
            HTMXResponse(html="x"),
            [(b"content-type", b"text/html; charset=utf-8")],
            id="default-content-type",
        ),
        pytest.param(
            HTMXResponse(html="x", extra_headers={"Content-Type": "text/plain"}),
            [(b"Content-Type", b"text/plain")],
            id="extra-header-replaces-content-type",
        ),
        pytest.param(
            HTMXResponse(html="x", redirect="/typed", extra_headers={"hx-redirect": "/extra"}),
            [(b"content-type", b"text/html; charset=utf-8"), (b"HX-Redirect", b"/typed")],
            id="typed-field-replaces-extra-header",
        ),
    ],
)
def test_htmx_response_merges_headers_by_case_insensitive_name(
    response: HTMXResponse, expected_headers: list[tuple[bytes, bytes]]
) -> None:
    """Headers that differ only in case are sent once: extras replace the default and typed fields replace extras."""
    assert response.to_fastpath_tuple() == (200, expected_headers, b"x")


@pytest.mark.parametrize(
    ("headers", "expected"),
    [
        pytest.param(
            [
                ("HX-Request", "true"),
                ("HX-Target", "card-7"),
                ("HX-Trigger", "save-btn"),
                ("HX-Trigger-Name", "save"),
                ("HX-Current-URL", "https://app.test/items"),
                ("HX-Prompt", "yes"),
            ],
            HTMXRequest(
                is_htmx=True,
                current_url="https://app.test/items",
                prompt="yes",
                target="card-7",
                trigger="save-btn",
                trigger_name="save",
            ),
            id="htmx-request",
        ),
        pytest.param(
            [("hx-request", "true"), ("hx-boosted", "true"), ("hx-history-restore-request", "true")],
            HTMXRequest(is_htmx=True, is_boosted=True, is_history_restore_request=True),
            id="boosted-request",
        ),
        pytest.param(
            [("hx-boosted", "true"), ("hx-target", "card-7")],
            HTMXRequest(),
            id="non-htmx-request",
        ),
    ],
)
def test_htmx_plugin_provides_request_details_only_for_htmx_requests(
    headers: list[tuple[str, str]], expected: HTMXRequest
) -> None:
    """The injected HTMXRequest carries HX-* details for an HTMX request and is empty for any other request."""
    app = Vertebra(plugins=[HTMXPlugin()])

    @app.get("/hx-probe")
    def hx_probe(hx: TypeDependency[HTMXRequest]) -> HTMXRequest:
        return hx

    spec = compile_handler_spec(app._handlers[_make_handler_id("GET", "/hx-probe")])
    assert spec.invoker(Request.from_parts("GET", "/hx-probe", b"", headers=headers)) == expected
