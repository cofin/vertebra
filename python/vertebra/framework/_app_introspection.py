"""Lightweight application state and plugin introspection helpers."""

from collections.abc import Mapping, Sequence
from typing import Any

__all__ = ("get_state_attr", "iter_app_plugins")


def get_state_attr(state_or_app: Any, key: str, *, unwrap_app: bool = False) -> Any:
    """Read ``key`` from a mapping or attribute-based state container without swallowing errors.

    When ``unwrap_app`` is ``True``, reads ``getattr(state_or_app, "state", None)`` first.
    Catches only ``TypeError`` when invoking a custom ``get(key)`` method whose signature
    does not accept a single key argument.
    """
    state = getattr(state_or_app, "state", None) if unwrap_app else state_or_app
    if state is None:
        return None
    if isinstance(state, Mapping):
        return state.get(key)
    getter = getattr(state, "get", None)
    if callable(getter):
        try:
            value = getter(key)
        except TypeError:
            value = None
        if value is not None:
            return value
    return getattr(state, key, None)


def iter_app_plugins(app: Any, *, include_state_plugin: bool = False, recurse_mounts: bool = False) -> list[Any]:
    """Return deduplicated plugin instances attached to ``app`` in discovery order."""
    collected: list[Any] = []
    seen_ids: set[int] = set()

    def _append_unique(entry: Any) -> None:
        if entry is None:
            return
        entry_id = id(entry)
        if entry_id not in seen_ids:
            seen_ids.add(entry_id)
            collected.append(entry)

    def _collect(target: Any) -> None:
        plugins_attr = getattr(target, "plugins", None)
        if plugins_attr is not None:
            inner = getattr(plugins_attr, "plugins", None)
            if isinstance(inner, Sequence | set | frozenset) and not isinstance(inner, str | bytes):
                for entry in inner:
                    _append_unique(entry)
            else:
                cli_plugins = getattr(plugins_attr, "cli", None)
                if isinstance(cli_plugins, Sequence | set | frozenset) and not isinstance(cli_plugins, str | bytes):
                    for entry in cli_plugins:
                        _append_unique(entry)
                elif isinstance(plugins_attr, Sequence | set | frozenset) and not isinstance(plugins_attr, str | bytes):
                    for entry in plugins_attr:
                        _append_unique(entry)

        if include_state_plugin:
            state_plugin = get_state_attr(target, "vertebra_plugin", unwrap_app=True)
            if state_plugin is not None:
                _append_unique(state_plugin)

        if recurse_mounts:
            mounts = getattr(target, "mounts", None)
            if isinstance(mounts, list | tuple):
                for entry in mounts:
                    if isinstance(entry, tuple) and len(entry) >= 2 and not isinstance(entry[1], str):
                        _collect(entry[1])

    _collect(app)
    return collected
