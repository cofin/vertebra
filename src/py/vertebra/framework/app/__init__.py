"""Application container and route metadata."""

from vertebra.framework.app.core import FlattenedMountRoute, HandlerInfo, MountAncestor, State, Vertebra
from vertebra.framework.config import CrossOriginIsolationPolicy
from vertebra.framework.routing.router import _make_handler_id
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
