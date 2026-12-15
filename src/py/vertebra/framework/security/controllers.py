"""Controller base classes declaring layered authentication policies."""

from typing import ClassVar

from vertebra.framework.routing.router import Controller
from vertebra.framework.security.policy import AuthenticationPolicy, public, required

__all__ = (
    "PublicController",
    "SecureController",
)


class SecureController(Controller):
    """Controller subclass defaulting all owned routes to ``required()`` authentication."""

    auth: ClassVar[AuthenticationPolicy | None] = required()


class PublicController(SecureController):
    """Controller subclass defaulting all owned routes to ``public()`` unauthenticated access."""

    auth: ClassVar[AuthenticationPolicy | None] = public()
