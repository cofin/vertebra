"""Unit tests for vertebra.framework.* subdomains, Wasm host, and Litestar ecosystem bridges."""

from __future__ import annotations

import json
import sys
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
from cryptography.hazmat.primitives.asymmetric import rsa

import vertebra.framework as framework_pkg
from tests.unit._wire import StubRequester
from vertebra._vertebra import HttpResponse, Request, Response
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
from vertebra.server._dispatch import _materialize_response, compile_handler_spec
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
            Provider(provide_uncached_id, key="uncached_id", scope="request", use_cache=False),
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
        t1 = sync_scope.solve_sync("uncached_id")
        t2 = sync_scope.solve_sync("uncached_id")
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
    """Verify compiled Guard.requires, CsrfMiddleware token validation, and RateLimiter token bucket."""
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
        assert app.app_di_context is not None

        resolved_service = await app.app_di_context.solve(sample_service_cls)
        assert resolved_service.label() == "sample-ok"

        custom_sentinel = object()
        preserved_app = Vertebra(
            dependencies={sample_service_cls: Provider.value(custom_sentinel, key=sample_service_cls, scope="app")},
            plugins=[AutowirePlugin(AutowireConfig(domain_packages=(pkg_name,)))],
        )
        assert preserved_app.app_di_context is not None
        assert await preserved_app.app_di_context.solve(sample_service_cls) is custom_sentinel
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
    assert app.app_di_context is not None
    assert await app.app_di_context.solve(dependency_key) is plugin.backend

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

    assert app.app_di_context is not None
    assert await app.app_di_context.solve("channels") is custom_bus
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

    async with DIContext(app.di_registry, "request", parent=app.app_di_context) as req_ctx:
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
    async with DIContext(app.di_registry, "request", parent=app.app_di_context) as req_ctx:
        assert await req_ctx.solve("security_context") is custom_ctx

    override_ctx = SecurityContext(principal=Principal(subject="override-user"))
    preserved_app = Vertebra(
        dependencies={"security_context": Provider(lambda: override_ctx, key="security_context", scope="request")},
        plugins=[SecurityPlugin()],
    )
    async with DIContext(preserved_app.di_registry, "request", parent=preserved_app.app_di_context) as req_ctx:
        assert await req_ctx.solve("security_context") is override_ctx


@pytest.mark.anyio
async def test_security_plugin_enforces_csrf_rate_limit_and_procedure_calls() -> None:
    """SecurityPlugin enforces CSRF and rate-limit guards on HTTP routes while letting non-HTTP procedures run."""
    cfg = SecurityConfig(
        csrf=CsrfConfig(secret="csrf-secret", exclude_paths=("/webhook",)),
        rate_limit=RateLimitConfig(requests_per_window=2, window_seconds=60, exclude_paths=("/health",)),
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

    @app.get("/health")
    def health() -> dict[str, str]:
        return {"status": "healthy"}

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
    assert rl_exc.value.headers is not None
    assert "Retry-After" in rl_exc.value.headers

    webhook_spec = compile_handler_spec(app._handlers[_make_handler_id("POST", "/webhook")])
    assert webhook_spec.invoker(
        Request.from_parts("POST", "/webhook", b"{}", headers=[("x-forwarded-for", "10.0.0.30")])
    ) == {"status": "webhook-ok"}

    health_spec = compile_handler_spec(app._handlers[_make_handler_id("GET", "/health")])
    health_req = Request.from_parts("GET", "/health", b"", headers=[("x-forwarded-for", "10.0.0.20")])
    assert health_spec.invoker(health_req) == {"status": "healthy"}
    assert health_spec.invoker(health_req) == {"status": "healthy"}
    assert health_spec.invoker(health_req) == {"status": "healthy"}


@pytest.mark.parametrize(
    ("auth_case", "expected_status", "expected_subject"),
    [
        ("valid", 200, "alice"),
        ("anonymous", 200, None),
        ("invalid_signature", 401, None),
        ("wrong_audience", 401, None),
    ],
)
def test_security_plugin_jwt_auth_populates_principal_and_rejects_bad_bearer(
    auth_case: str,
    expected_status: int,
    expected_subject: str | None,
) -> None:
    """SecurityPlugin with jwt_auth verifies Bearer tokens into Principal/SecurityContext and rejects bad tokens."""
    secret = "super-secret-hmac-key-32-bytes-minimum"
    cfg = SecurityConfig(jwt_issuer="https://auth.example.test", jwt_audience="orders-api")
    app = Vertebra(plugins=[SecurityPlugin(cfg, jwt_auth=JWTAuthGuard(secret=secret))])

    @app.get("/whoami")
    def whoami(
        principal: TypeDependency[Principal | None],
        sec_ctx: TypeDependency[SecurityContext],
    ) -> dict[str, Any]:
        return {
            "subject": principal.subject if principal is not None else None,
            "authenticated": sec_ctx.is_authenticated,
            "roles": sorted(principal.roles) if principal is not None else [],
        }

    headers: list[tuple[str, str]] = []
    now = int(time.time())
    if auth_case == "valid":
        tok = pyjwt.encode(
            {
                "sub": "alice",
                "roles": ["admin"],
                "iss": "https://auth.example.test",
                "aud": "orders-api",
                "exp": now + 300,
            },
            secret,
            algorithm="HS256",
        )
        headers.append(("authorization", f"Bearer {tok}"))
    elif auth_case == "invalid_signature":
        tok = pyjwt.encode(
            {"sub": "alice", "iss": "https://auth.example.test", "aud": "orders-api", "exp": now + 300},
            "wrong-secret-hmac-key-32-bytes-minimum",
            algorithm="HS256",
        )
        headers.append(("authorization", f"Bearer {tok}"))
    elif auth_case == "wrong_audience":
        tok = pyjwt.encode(
            {"sub": "alice", "iss": "https://auth.example.test", "aud": "other-api", "exp": now + 300},
            secret,
            algorithm="HS256",
        )
        headers.append(("authorization", f"Bearer {tok}"))

    spec = compile_handler_spec(app._handlers[_make_handler_id("GET", "/whoami")])
    if expected_status == 401:
        with pytest.raises(NotAuthorizedException):
            spec.invoker(Request.from_parts("GET", "/whoami", b"", headers=headers))
    else:
        payload = spec.invoker(Request.from_parts("GET", "/whoami", b"", headers=headers))
        assert payload["subject"] == expected_subject
        assert payload["authenticated"] is (expected_subject is not None)


@pytest.mark.anyio
async def test_security_plugin_jwks_and_non_shadowing_user_principal_provider() -> None:
    """SecurityPlugin verifies async JWKS tokens, closes owned JWKSVerifier, and honors user Principal providers."""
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


@pytest.mark.parametrize("submodule_name", ["auth", "database", "realtime_auth", "storage", "vite"])
def test_framework_package_lazy_submodule_exports(submodule_name: str) -> None:
    """Verify vertebra.framework lazily exports auth, database, realtime_auth, storage, and vite submodules."""
    assert submodule_name in framework_pkg.__all__
    assert getattr(framework_pkg, submodule_name) is not None


@pytest.mark.anyio
async def test_htmx_storage_stores_channels_plugins_and_native_htmx_dispatch() -> None:
    """Verify HTMXPlugin native HTMXResponse dispatch, StoragePlugin, StoresPlugin, and ChannelsPlugin TypeDependency."""
    closed: list[bool] = []

    class _StubDriver:
        async def set(self, _key: str, _value: bytes, *, px: int | None = None) -> None:
            _ = px

        async def get(self, _key: str) -> bytes | None:
            return None

        async def close(self) -> None:
            closed.append(True)

    mem_store = MemoryStore(driver=_StubDriver())
    app = Vertebra(
        plugins=[
            HTMXPlugin(),
            StoragePlugin({"uploads": MemoryConfig(), "avatars": "memory://"}),
            StoresPlugin({"cache": mem_store}),
            ChannelsPlugin(backend="memory", history=4),
        ]
    )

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
    hx_resp = _materialize_response(hx_raw, 1, Response, hx_spec.status_code)
    header_map = {k.decode("latin-1").lower(): v.decode("latin-1") for k, v in hx_resp.headers}
    assert hx_resp.status == 201
    assert header_map["content-type"] == "text/html; charset=utf-8"
    assert header_map["hx-reswap"] == "outerHTML"
    assert header_map["hx-trigger"] == '{"saved":true}'
    assert bytes(hx_resp.body) == b"<div>saved:card-7</div>"

    assert app.app_di_context is not None
    assert isinstance(app.app_di_context.solve_sync(AsyncStorageRegistry), AsyncStorageRegistry)
    assert isinstance(app.app_di_context.solve_sync(SyncStorageRegistry), SyncStorageRegistry)
    assert isinstance(app.app_di_context.solve_sync(AsyncObjectStore), AsyncObjectStore)
    assert isinstance(app.app_di_context.solve_sync(SyncObjectStore), SyncObjectStore)
    assert app.app_di_context.solve_sync("uploads_store") is app.state["storage_registry"]["uploads"]
    assert app.app_di_context.solve_sync("avatars_sync_store") is app.state["sync_storage_registry"]["avatars"]

    assert app.app_di_context.solve_sync(BaseKeyValueStore) is mem_store
    assert app.app_di_context.solve_sync(MemoryStore) is mem_store
    assert app.app_di_context.solve_sync("store") is mem_store
    assert app.app_di_context.solve_sync("cache_store") is mem_store
    assert app.stores["cache"] is mem_store

    assert isinstance(app.app_di_context.solve_sync(ChannelsBackend), ChannelsBackend)
    assert isinstance(app.app_di_context.solve_sync(ChannelBus), ChannelBus)

    await mem_store.set("k1", b"v1")
    assert await mem_store.get("k1") == b"v1"
    await app.shutdown()
    assert closed == [True]
