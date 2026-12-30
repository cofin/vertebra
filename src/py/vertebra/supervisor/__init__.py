"""Vertebra process supervisor — manages Rust server lifecycle and Python workers."""

from typing import TYPE_CHECKING

from vertebra.utils.module_loader import lazy_exports

if TYPE_CHECKING:
    from vertebra.supervisor._supervisor import (
        EmbeddedPythonRuntime,
        build_server_command,
        find_repo_root,
        find_server_binary,
        is_packaged_server_binary,
        resolve_shutdown_timeout_ms,
        run_supervisor,
    )
    from vertebra.supervisor._worker import main as worker_main

__all__ = (
    "EXIT_STARTUP_FAILURE",
    "EmbeddedPythonRuntime",
    "build_server_command",
    "find_repo_root",
    "find_server_binary",
    "is_packaged_server_binary",
    "resolve_shutdown_timeout_ms",
    "run_supervisor",
    "worker_main",
)

EXIT_STARTUP_FAILURE = 78

__lazy_modules__ = [
    "vertebra.supervisor._supervisor",
    "vertebra.supervisor._worker",
]

_EXPORT_MAP: dict[str, tuple[str, str]] = {
    "EmbeddedPythonRuntime": ("vertebra.supervisor._supervisor", "EmbeddedPythonRuntime"),
    "build_server_command": ("vertebra.supervisor._supervisor", "build_server_command"),
    "find_repo_root": ("vertebra.supervisor._supervisor", "find_repo_root"),
    "find_server_binary": ("vertebra.supervisor._supervisor", "find_server_binary"),
    "is_packaged_server_binary": ("vertebra.supervisor._supervisor", "is_packaged_server_binary"),
    "resolve_shutdown_timeout_ms": ("vertebra.supervisor._supervisor", "resolve_shutdown_timeout_ms"),
    "run_supervisor": ("vertebra.supervisor._supervisor", "run_supervisor"),
    "worker_main": ("vertebra.supervisor._worker", "main"),
}

__getattr__, __dir__ = lazy_exports(__name__, __all__, _EXPORT_MAP)
