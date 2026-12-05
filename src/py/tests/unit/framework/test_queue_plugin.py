"""Unit and composition tests for QueuePlugin and EmailPlugin initialization."""

from __future__ import annotations

import pytest

from vertebra import Vertebra
from vertebra.framework.di import DIContext, Provider, TypeDependency
from vertebra.framework.email import EmailConfig, EmailMessage, EmailPlugin, EmailService
from vertebra.framework.queues import (
    MemoryQueueBackend,
    QueueBackendSettings,
    QueueConfig,
    QueuePlugin,
    QueueService,
    task,
)
from vertebra.server.lanes import QUEUE_SERVICE_STATE_KEY
from vertebra.typing import ImproperConfigurationError


class _RecordingMemoryQueueBackend(MemoryQueueBackend):
    """Memory queue backend subclass that records close calls."""

    def __init__(self, config: QueueConfig | None = None) -> None:
        super().__init__(config)
        self.close_calls = 0

    async def close(self) -> None:
        self.close_calls += 1
        await super().close()


@pytest.mark.anyio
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


@pytest.mark.anyio
async def test_queue_plugin_reuses_prebuilt_service_and_respects_existing_dependency() -> None:
    """QueuePlugin reuses a pre-built QueueService verbatim and preserves explicit dependency overrides."""
    prebuilt = QueueService(QueueConfig(backend_url="memory://"))
    override_service = QueueService(QueueConfig(backend_url="memory://"))

    def _override_queue() -> QueueService:
        return override_service

    plugin = QueuePlugin(queue_service=prebuilt)
    app = Vertebra(
        dependencies={"queue_service": _override_queue},
        plugins=[plugin],
    )

    assert plugin.service is prebuilt
    assert app.state[QUEUE_SERVICE_STATE_KEY] is prebuilt
    assert app.dependencies["queue_service"].fn is _override_queue
    assert app.dependency_registry.providers["queue_service"].fn is _override_queue
    with DIContext(app.dependency_registry, "handler", parent=app.dependency_context) as ctx:
        assert ctx.solve_sync("queue_service") is override_service

    await app.shutdown()
    await override_service.close()


@pytest.mark.anyio
async def test_queue_plugin_shutdown_awaits_queue_service_close() -> None:
    """Application shutdown awaits QueueService.close registered by QueuePlugin."""
    backend = _RecordingMemoryQueueBackend(QueueConfig(backend_url="memory://"))
    service = QueueService(QueueConfig(backend_url="memory://"), backend=backend)
    app = Vertebra(plugins=[QueuePlugin(queue_service=service)])

    assert backend.close_calls == 0
    await app.shutdown()
    assert backend.close_calls == 1


@pytest.mark.anyio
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


@pytest.mark.anyio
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
