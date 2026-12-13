"""Security plugin and guard dependency lookup."""

from vertebra.framework.security._plugin.cli import collect_guard_security_keys
from vertebra.framework.security._plugin.core import _SECURITY_CONTEXT_STATE_KEY as _SECURITY_CONTEXT_STATE_KEY
from vertebra.framework.security._plugin.core import SecurityPlugin

__all__ = ("SecurityPlugin", "collect_guard_security_keys")
