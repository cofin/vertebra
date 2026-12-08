"""Controller base classes declaring layered authentication policies."""

from __future__ import annotations

from typing import ClassVar

from vertebra.framework._router import Controller
from vertebra.framework.security._policy import AuthenticationPolicy, public, required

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
