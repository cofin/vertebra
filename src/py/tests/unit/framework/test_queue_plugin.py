"""Unit and composition tests for QueuePlugin and EmailPlugin initialization."""

import uuid
from typing import Any, cast

import pytest

from vertebra import Vertebra
from vertebra.di import DIContext, Provider, TypeDependency
from vertebra.framework.email import EmailConfig, EmailMessage, EmailPlugin, EmailReceipt, EmailService
from vertebra.framework.queues import (
    CronSchedule,
    MemoryQueueBackend,
    QueueBackendSettings,
    QueueConfig,
    QueuePlugin,
    QueueService,
    TaskRetryPolicy,
    task,
)
from vertebra.framework.queues.backends.core import SharedQueueBackend
from vertebra.framework.queues.backends.oracle import OracleQueueBackend
from vertebra.framework.queues.backends.postgres import PostgreSQLQueueBackend
from vertebra.framework.queues.backends.redis import RedisQueueBackend
from vertebra.framework.queues.backends.spanner import SpannerQueueBackend
from vertebra.framework.queues.backends.valkey import ValkeyQueueBackend
from vertebra.framework.queues.service import core as queue_service_core
from vertebra.framework.realtime.channels import ChannelBus
from vertebra.framework.routing.procedures import ProcedureRouter, mutation, query
from vertebra.framework.stores import KeyValueStore, NamespacedStore
from vertebra.server.lanes import QUEUE_SERVICE_STATE_KEY
from vertebra.typing import ImproperConfigurationError, UnsupportedBackendError
from vertebra.utils.module_loader import import_string as real_import_string


class _RecordingMemoryQueueBackend(MemoryQueueBackend):
    """Memory queue backend subclass that records close calls."""

    def __init__(self, config: QueueConfig | None = None) -> None:
        super().__init__(config)
        self.close_calls = 0

    async def close(self) -> None:
        self.close_calls += 1
        await super().close()


@pytest.mark.parametrize(
    ("config", "state_key", "dependency_key"),
    [
        (None, QUEUE_SERVICE_STATE_KEY, "queue_service"),
        (QueueConfig(backend_url="memory://"), QUEUE_SERVICE_STATE_KEY, "queue_service"),
        (QueueBackendSettings(kind="memory"), "custom_queue_state", "custom_queue_dep"),
    ],
)
async def test_queue_plugin_registers_state_dependency_and_registry(
    config: QueueConfig | QueueBackendSettings | None,
    state_key: str,
    dependency_key: str,
) -> None:
    """QueuePlugin binds a memory QueueService by default and registers state, DI, and plugin lookup."""
    plugin = QueuePlugin(config, state_key=state_key, dependency_key=dependency_key)
    app = Vertebra(plugins=[plugin])

    service = app.state[state_key]
    assert service is plugin.service
    assert isinstance(service, QueueService)
    assert isinstance(service.backend, MemoryQueueBackend)
    assert dependency_key in app.dependencies
    assert dependency_key in app.dependency_registry.providers

    provider = app.dependency_registry.providers[dependency_key]
    assert isinstance(provider, Provider)
    assert provider.scope == "app"
    assert app.dependency_context is not None
    assert app.dependency_context.solve_sync(dependency_key) is service
    assert app.plugins.get(QueuePlugin) is plugin

    await app.shutdown()


async def test_queue_plugin_reuses_prebuilt_service_and_respects_existing_dependency() -> None:
    """QueuePlugin reuses a pre-built QueueService verbatim and preserves explicit dependency overrides."""
    prebuilt = QueueService(QueueConfig(backend_url="memory://"))
    override_service = QueueService(QueueConfig(backend_url="memory://"))

    def _override_queue() -> QueueService:
        return override_service

    plugin = QueuePlugin(queue_service=prebuilt)
    app = Vertebra(
        dependencies={"queue_service": Provider(_override_queue, sync_to_thread=False)},
        plugins=[plugin],
    )

    assert plugin.service is prebuilt
    assert app.state[QUEUE_SERVICE_STATE_KEY] is prebuilt
    assert app.dependencies["queue_service"].fn is _override_queue
    assert app.dependency_registry.providers["queue_service"].fn is _override_queue
    with (
        DIContext(app.dependency_registry, "request", parent=app.dependency_context, allow_lazy_seeds=True) as req_ctx,
        DIContext(app.dependency_registry, "handler", parent=req_ctx, allow_lazy_seeds=True) as ctx,
    ):
        assert ctx.solve_sync("queue_service") is override_service

    await app.shutdown()
    await override_service.close()


async def test_queue_plugin_shutdown_awaits_queue_service_close() -> None:
    """Application shutdown awaits QueueService.close registered by QueuePlugin."""
    backend = _RecordingMemoryQueueBackend(QueueConfig(backend_url="memory://"))
    service = QueueService(QueueConfig(backend_url="memory://"), backend=backend)
    app = Vertebra(plugins=[QueuePlugin(queue_service=service)])

    assert backend.close_calls == 0
    await app.shutdown()
    assert backend.close_calls == 1


async def test_queue_and_email_plugin_composition_enqueues_and_drains() -> None:
    """EmailPlugin automatically binds to QueuePlugin's QueueService and delivers queued emails."""
    queue_plugin = QueuePlugin()
    email_plugin = EmailPlugin(EmailConfig(default_from="noreply@vertebra.test"))
    app = Vertebra(plugins=[queue_plugin, email_plugin])

    queue_service = app.state[QUEUE_SERVICE_STATE_KEY]
    email_service = app.state["email_service"]

    assert isinstance(queue_service, QueueService)
    assert isinstance(email_service, EmailService)
    assert email_service.queue_service is queue_service
    assert app.dependency_context is not None
    assert app.dependency_context.solve_sync("queue_service") is queue_service
    assert app.dependency_context.solve_sync(QueueService) is queue_service
    assert app.dependency_context.solve_sync("email_service") is email_service
    assert app.dependency_context.solve_sync(EmailService) is email_service
    assert app.plugins.get(QueuePlugin) is queue_plugin
    assert app.plugins.get(EmailPlugin) is email_plugin

    envelope = await email_service.enqueue(
        EmailMessage(
            subject="Plugin Composed Email",
            to=("recipient@vertebra.test",),
            text_body="Delivered via QueuePlugin",
        )
    )
    assert envelope.task_name == "vertebra.email.send"
    assert len(email_service.outbox) == 0

    drained = await queue_service.drain_once(lanes=("io",))
    assert len(drained) == 1
    assert len(email_service.outbox) == 1
    assert email_service.outbox[0].subject == "Plugin Composed Email"
    assert email_service.outbox[0].from_email == "noreply@vertebra.test"

    await app.shutdown()


class _GreetingPrefix:
    def __init__(self, prefix: str) -> None:
        self.prefix = prefix


async def test_queue_plugin_declarative_tasks_inject_app_dependencies() -> None:
    """QueuePlugin(tasks=[...]) registers @task functions and binds app DI for task execution."""
    observed: list[str] = []

    @task(lane="io")
    async def format_greeting(user: str, cfg: TypeDependency[_GreetingPrefix]) -> str:
        rendered = f"{cfg.prefix}:{user}"
        observed.append(rendered)
        return rendered

    plugin = QueuePlugin(tasks=[format_greeting])
    app = Vertebra(
        dependencies={_GreetingPrefix: Provider.value(_GreetingPrefix("hello"), key=_GreetingPrefix, scope="app")},
        plugins=[plugin],
    )

    await plugin.service.enqueue("format_greeting", "alice")
    results = await plugin.service.drain_once(lanes=("io",))
    assert results == ["hello:alice"]
    assert observed == ["hello:alice"]
    await app.shutdown()


def test_queue_plugin_refuses_a_second_application() -> None:
    """A plugin that bound its service to one application's dependencies cannot be registered on another."""
    plugin = QueuePlugin()
    first = Vertebra(plugins=[plugin])
    assert plugin.service.di_registry is first.dependency_registry
    with pytest.raises(ImproperConfigurationError, match="one plugin per application"):
        Vertebra(plugins=[plugin])
    assert plugin.service.di_registry is first.dependency_registry


def test_queue_plugin_keeps_a_caller_bound_service() -> None:
    """A QueueService the caller bound to its own registry keeps that binding."""
    owner = Vertebra()
    service = QueueService(config=QueueConfig())
    service.bind_di(owner.dependency_registry, owner.dependency_context)
    Vertebra(plugins=[QueuePlugin(queue_service=service)])
    assert service.di_registry is owner.dependency_registry


@pytest.mark.parametrize(
    "config",
    [
        QueueBackendSettings(kind="memory"),
        QueueBackendSettings(kind=cast("Any", "MEMORY")),
        QueueConfig(backend_url=""),
        QueueConfig(backend_url="memory://"),
        QueueConfig(backend_url="MEMORY://"),
    ],
)
def test_queue_service_build_backend_memory_variants(
    config: QueueConfig | QueueBackendSettings,
) -> None:
    """QueueService._build_backend constructs MemoryQueueBackend for memory kind and empty or memory URLs."""
    backend = QueueService._build_backend(config)
    assert type(backend) is MemoryQueueBackend


@pytest.mark.parametrize(
    ("kind", "expected_cls", "expects_kwarg"),
    [
        ("shm", SharedQueueBackend, True),
        ("SHM", SharedQueueBackend, True),
        ("redis", RedisQueueBackend, False),
        ("valkey", ValkeyQueueBackend, False),
        ("postgres", PostgreSQLQueueBackend, False),
        ("postgresql", PostgreSQLQueueBackend, False),
        ("PostgreSQL", PostgreSQLQueueBackend, False),
        ("oracle", OracleQueueBackend, False),
        ("spanner", SpannerQueueBackend, False),
        ("spanner+googlesql", SpannerQueueBackend, False),
        ("spangres", SpannerQueueBackend, False),
        ("spanner+spangres", SpannerQueueBackend, False),
        ("Spanner+Spangres", SpannerQueueBackend, False),
    ],
)
def test_queue_service_build_backend_resolves_kind_aliases(
    monkeypatch: pytest.MonkeyPatch,
    kind: str,
    expected_cls: type[Any],
    expects_kwarg: bool,
) -> None:
    """QueueService._build_backend resolves every QueueBackendSettings.kind alias case-insensitively."""
    captured: list[tuple[type[Any], tuple[Any, ...], dict[str, Any]]] = []
    sentinel = object()

    def _recording_import(dotted_path: str) -> Any:
        resolved = real_import_string(dotted_path)

        def _factory(*args: Any, **kwargs: Any) -> Any:
            captured.append((resolved, args, kwargs))
            return sentinel

        return _factory

    monkeypatch.setattr(queue_service_core, "import_string", _recording_import)
    config = QueueBackendSettings(kind=cast("Any", kind))
    result = QueueService._build_backend(config)

    assert result is sentinel
    assert len(captured) == 1
    resolved_cls, args, kwargs = captured[0]
    assert resolved_cls is expected_cls
    if expects_kwarg:
        assert args == ()
        assert kwargs == {"config": config}
    else:
        assert args == (config,)
        assert kwargs == {}


@pytest.mark.parametrize(
    ("backend_url", "expected_cls", "expects_kwarg"),
    [
        ("shm://test-ring", SharedQueueBackend, True),
        ("SHM://test-ring", SharedQueueBackend, True),
        ("redis://localhost:6379/0", RedisQueueBackend, False),
        ("rediss://localhost:6379/0", RedisQueueBackend, False),
        ("valkey://localhost:6379/0", ValkeyQueueBackend, False),
        ("valkeys://localhost:6379/0", ValkeyQueueBackend, False),
        ("postgres://user:pass@localhost/db", PostgreSQLQueueBackend, False),
        ("postgresql://user:pass@localhost/db", PostgreSQLQueueBackend, False),
        ("POSTGRESQL://user:pass@localhost/db", PostgreSQLQueueBackend, False),
        ("oracle://user:pass@localhost:1521/orcl", OracleQueueBackend, False),
        ("spanner://projects/p/instances/i/databases/d", SpannerQueueBackend, False),
        ("spanner+googlesql://projects/p/instances/i/databases/d", SpannerQueueBackend, False),
        ("spangres://projects/p/instances/i/databases/d", SpannerQueueBackend, False),
        ("spanner+spangres://projects/p/instances/i/databases/d", SpannerQueueBackend, False),
    ],
)
def test_queue_service_build_backend_resolves_scheme_aliases(
    monkeypatch: pytest.MonkeyPatch,
    backend_url: str,
    expected_cls: type[Any],
    expects_kwarg: bool,
) -> None:
    """QueueService._build_backend resolves every QueueConfig URL scheme alias."""
    captured: list[tuple[type[Any], tuple[Any, ...], dict[str, Any]]] = []
    sentinel = object()

    def _recording_import(dotted_path: str) -> Any:
        resolved = real_import_string(dotted_path)

        def _factory(*args: Any, **kwargs: Any) -> Any:
            captured.append((resolved, args, kwargs))
            return sentinel

        return _factory

    monkeypatch.setattr(queue_service_core, "import_string", _recording_import)
    config = QueueConfig(backend_url=backend_url)
    result = QueueService._build_backend(config)

    assert result is sentinel
    assert len(captured) == 1
    resolved_cls, args, kwargs = captured[0]
    assert resolved_cls is expected_cls
    if expects_kwarg:
        assert args == ()
        assert kwargs == {"config": config}
    else:
        assert args == (config,)
        assert kwargs == {}


@pytest.mark.parametrize(
    ("config", "expected_message"),
    [
        (QueueBackendSettings(kind=cast("Any", "kafka")), "Unsupported queue backend kind: 'kafka'"),
        (QueueBackendSettings(kind=cast("Any", "KAFKA")), "Unsupported queue backend kind: 'kafka'"),
        (QueueBackendSettings(kind=cast("Any", "rediss")), "Unsupported queue backend kind: 'rediss'"),
        (QueueConfig(backend_url="kafka://localhost:9092"), "Unsupported queue backend URL scheme: 'kafka'"),
        (QueueConfig(backend_url="KAFKA://localhost:9092"), "Unsupported queue backend URL scheme: 'kafka'"),
    ],
)
def test_queue_service_build_backend_rejects_unknown_kind_and_scheme(
    config: QueueConfig | QueueBackendSettings,
    expected_message: str,
) -> None:
    """QueueService._build_backend raises UnsupportedBackendError with exact text for unknown kinds and schemes."""
    with pytest.raises(UnsupportedBackendError) as exc_info:
        QueueService._build_backend(config)
    assert str(exc_info.value) == expected_message


async def test_queues_channels_stores_email_and_procedures() -> None:
    """Verify QueueService, ChannelsBackend, NamespacedStore, EmailService, and ProcedureRouter."""
    qsvc = QueueService(QueueBackendSettings(kind="shm", dsn=f"shm://vtb-q-{uuid.uuid4().hex[:12]}"))
    queue_backend = cast("SharedQueueBackend", qsvc.backend)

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
    assert isinstance(receipt, EmailReceipt)
    assert receipt.message_id == "msg-1"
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


async def test_run_due_schedules_uses_the_calendar_for_weekdays() -> None:
    """Use an actual leap day and accept both cron spellings of Sunday."""
    service = QueueService(backend=MemoryQueueBackend())

    @task(cron=CronSchedule(expression="0 0 29 2 4"))
    async def leap_day() -> str:
        return "Thursday"

    @task(cron=CronSchedule(expression="@weekly"))
    async def weekly() -> str:
        return "Sunday"

    try:
        service.register(leap_day)
        service.register(weekly)
        with pytest.raises(ValueError, match="does not match"):
            await service.run_due_schedules(year=2024, month=2, day_of_month=29, day_of_week=3)
        with pytest.raises(ValueError, match="between 0 and 7"):
            await service.run_due_schedules(year=2024, month=2, day_of_month=29, day_of_week=11)
        assert await service.run_due_schedules(year=2024, month=2, day_of_month=29) == ["Thursday"]
        assert await service.run_due_schedules(year=2024, month=3, day_of_month=3, day_of_week=0) == ["Sunday"]
        assert await service.run_due_schedules(year=2024, month=3, day_of_month=10, day_of_week=7) == ["Sunday"]
    finally:
        await service.close()


async def test_queue_and_email_backend_validation_and_policies(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify UnsupportedBackendError enforcement, QueueService retries/cron, and EmailService dispatch."""
    with pytest.raises(UnsupportedBackendError, match="Unsupported queue backend URL scheme"):
        QueueService(QueueConfig(backend_url="amqp://localhost:5672"))

    qsvc = QueueService(QueueBackendSettings(kind="shm", dsn=f"shm://vtb-q-{uuid.uuid4().hex[:12]}"))
    backend = cast("SharedQueueBackend", qsvc.backend)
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
        EmailService(EmailConfig(backend=cast("Any", "unknown-provider")))

    mem_svc = EmailService(EmailConfig(backend="memory"))
    receipt = await mem_svc.send(
        EmailMessage(subject="Test", to=("user@example.com",), from_email="bot@example.com", text_body="Hello")
    )
    assert isinstance(receipt, EmailReceipt)
    assert receipt.message_id == "msg-1"
    assert len(mem_svc.outbox) == 1

    sent_messages: list[Any] = []

    class MockSMTP:
        def __init__(self, host: str, port: int, timeout: float = 10.0) -> None:
            self.host = host
            self.port = port
            self.timeout = timeout

        def __enter__(self) -> "MockSMTP":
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
    assert isinstance(smtp_receipt, EmailReceipt)
    assert smtp_receipt.message_id.startswith("<") and smtp_receipt.message_id.endswith(">")
    assert len(sent_messages) == 1
    assert sent_messages[0]["Subject"] == "Invoice"
