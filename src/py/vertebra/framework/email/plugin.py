"""Application initialization plugin for Vertebra transactional email delivery."""

from __future__ import annotations

from typing import TYPE_CHECKING

from vertebra.framework._plugins import InitPlugin
from vertebra.framework.di import Provider
from vertebra.framework.email.base import EmailService
from vertebra.framework.queues.service import QueueService
from vertebra.server.lanes import QUEUE_SERVICE_STATE_KEY

if TYPE_CHECKING:
    from vertebra.framework._config import AppConfig
    from vertebra.framework.email.base import EmailConfig, EmailTransport

__all__ = ("EmailPlugin",)


class EmailPlugin(InitPlugin):
    """Init plugin wiring an EmailService into application state, DI, and shutdown hooks."""

    __slots__ = ("_config", "_dependency_key", "_service", "_state_key", "_transport")

    def __init__(
        self,
        config: EmailConfig | None = None,
        *,
        service: EmailService | None = None,
        transport: EmailTransport | None = None,
        state_key: str = "email_service",
        dependency_key: str = "email_service",
    ) -> None:
        """Initialize the email plugin with config, transport, or a pre-built EmailService."""
        self._config = config
        self._transport = transport
        self._service = service
        self._state_key = state_key
        self._dependency_key = dependency_key

    @property
    def service(self) -> EmailService:
        """Return the managed EmailService instance, constructing it lazily if needed."""
        if self._service is None:
            self._service = EmailService(self._config, transport=self._transport)
        return self._service

    def on_app_init(self, app_config: AppConfig) -> AppConfig:
        """Attach the email service to app state, dependencies, and shutdown lifecycle."""
        if self._service is None:
            candidate = app_config.state.get(QUEUE_SERVICE_STATE_KEY)
            queue_service = candidate if isinstance(candidate, QueueService) else None
            self._service = EmailService(
                self._config,
                transport=self._transport,
                queue_service=queue_service,
            )
        service = self._service
        app_config.state[self._state_key] = service
        app_config.dependencies.setdefault(
            EmailService,
            Provider.value(service, key=EmailService, scope="app"),
        )
        app_config.dependencies.setdefault(
            self._dependency_key,
            Provider.value(service, key=self._dependency_key, scope="app"),
        )
        app_config.on_shutdown.append(service.close)
        return app_config
