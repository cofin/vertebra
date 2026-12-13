"""Application container and route metadata."""

from vertebra.framework._config import CrossOriginIsolationPolicy
from vertebra.framework._router import _make_handler_id
from vertebra.framework.app.core import FlattenedMountRoute, HandlerInfo, MountAncestor, State, Vertebra
from vertebra.typing import LifecycleHook

__all__ = (
    "CrossOriginIsolationPolicy",
    "FlattenedMountRoute",
    "HandlerInfo",
    "LifecycleHook",
    "MountAncestor",
    "State",
    "Vertebra",
    "_make_handler_id",
)
