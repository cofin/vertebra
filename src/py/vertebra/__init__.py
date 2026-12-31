"""HTTP/gRPC server, web framework, database drivers, object storage, and asset bundler for Python.

Example::

    from vertebra import Vertebra, get


    @get("/hello")
    async def hello() -> str:
        return "world"


    app = Vertebra(route_handlers=[hello])
"""

import sys
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from vertebra._vertebra import Request, Response
    from vertebra.di import Dependency, NamedDependency, Provider, provide
    from vertebra.framework.app import State, Vertebra
    from vertebra.framework.config import AppConfig
    from vertebra.framework.exceptions import (
        HTTPException,
        NotFoundException,
        ValidationException,
    )
    from vertebra.framework.params import (
        Body,
        FromCookie,
        FromHeader,
        FromPath,
        FromQuery,
        UploadFile,
    )
    from vertebra.framework.routing.router import (
        Controller,
        Route,
        Router,
        delete,
        get,
        head,
        options,
        patch,
        post,
        put,
        route,
        websocket,
    )
    from vertebra.framework.routing.websocket import WebSocket

__all__ = (
    "AppConfig",
    "Body",
    "Controller",
    "Dependency",
    "FromCookie",
    "FromHeader",
    "FromPath",
    "FromQuery",
    "HTTPException",
    "NamedDependency",
    "NotFoundException",
    "Provider",
    "Request",
    "Response",
    "Route",
    "Router",
    "State",
    "UploadFile",
    "ValidationException",
    "Vertebra",
    "WebSocket",
    "__version__",
    "delete",
    "get",
    "head",
    "options",
    "patch",
    "post",
    "provide",
    "put",
    "route",
    "websocket",
)

__version__ = "0.14.0"

__lazy_modules__ = [
    "vertebra.agent",
    "vertebra.build",
    "vertebra.cache",
    "vertebra.cli",
    "vertebra.db",
    "vertebra.di",
    "vertebra.embeddings",
    "vertebra.extensions",
    "vertebra.framework",
    "vertebra.server",
    "vertebra.storage",
    "vertebra.supervisor",
    "vertebra.telemetry",
    "vertebra.testing",
    "vertebra.typing",
    "vertebra.utils",
    "vertebra.wasm",
]

_LAZY_EXPORT_MANIFEST: tuple[tuple[str, bool, tuple[str, ...]], ...] = (
    ("vertebra._vertebra", False, ("Request", "Response")),
    ("vertebra.framework.app", True, ("State", "Vertebra")),
    ("vertebra.framework.config", True, ("AppConfig",)),
    ("vertebra.framework.exceptions", True, ("HTTPException", "NotFoundException", "ValidationException")),
    (
        "vertebra.framework.routing.router",
        True,
        (
            "Controller",
            "Route",
            "Router",
            "delete",
            "get",
            "head",
            "options",
            "patch",
            "post",
            "put",
            "route",
            "websocket",
        ),
    ),
    ("vertebra.framework.routing.websocket", True, ("WebSocket",)),
    ("vertebra.di", False, ("Dependency", "NamedDependency", "Provider", "provide")),
    (
        "vertebra.framework.params",
        True,
        ("Body", "FromCookie", "FromHeader", "FromPath", "FromQuery", "UploadFile"),
    ),
)

_LAZY_EXPORTS: dict[str, tuple[str, bool]] = {
    symbol: (module_name, is_server_only)
    for module_name, is_server_only, symbols in _LAZY_EXPORT_MANIFEST
    for symbol in symbols
}


def __getattr__(name: str) -> Any:
    """Lazy-load package exports on first attribute access."""
    entry = _LAZY_EXPORTS.get(name)
    if entry is None:
        msg = f"module {__name__!r} has no attribute {name!r}"
        raise AttributeError(msg)
    module_name, is_server_only = entry
    from vertebra.utils.module_loader import import_module

    try:
        module = import_module(module_name)
    except ModuleNotFoundError as exc:
        if (
            is_server_only
            and exc.name
            and (exc.name == "vertebra.framework" or exc.name.startswith("vertebra.framework."))
        ):
            msg = (
                f"'{name}' requires 'vertebra-server' (not included in slim 'vertebra-core'). "
                "Install it with: uv add vertebra-server"
            )
            raise ModuleNotFoundError(msg, name=exc.name) from exc
        raise
    value = getattr(module, name)
    globals()[name] = value
    return value


def main_cli() -> None:
    """Invoke the ``vtb`` CLI or fail loudly when ``vertebra-server`` is not installed."""
    try:
        from vertebra.cli import cli
    except ModuleNotFoundError as exc:
        missing_root = exc.name.split(".", 1)[0] if exc.name else None
        if missing_root in {None, "vertebra", "click"}:
            sys.stderr.write(
                "The 'vtb' CLI requires 'vertebra-server'. Install it with: uv add vertebra-server (or pip install vertebra-server)\n"
            )
            raise SystemExit(1) from exc
        raise
    cli()


def __dir__() -> list[str]:
    """Return public export symbols and module globals for dir()."""
    return sorted(set(__all__) | set(globals().keys()))
