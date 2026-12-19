"""Host-framework integration and server lifespan hooks for workers and supervisors.

This module sits below ``vertebra.cli`` so worker processes and supervisors can
resolve applications, attach framework plugins, and enter server lifespans
without importing ``click`` or ``vertebra.cli``.
"""

import contextlib
import importlib.util
import inspect
import logging
import os
import re
import sys
from collections.abc import Callable, Generator, Mapping
from pathlib import Path
from typing import Any, cast

import msgspec

from vertebra.framework.app import Vertebra
from vertebra.server.realtime.sessions import collect_realtime_mounts, ingress_eligible_mounts
from vertebra.server.routing.compiled import _is_loaded_instance
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.module_loader import (
    import_module,
    import_optional,
    parse_factory_expression,
    resolve_app,
)
from vertebra.utils.serializers import decode_json, encode_json
from vertebra.utils.type_guards import is_coroutine_callable

__all__ = (
    "EXIT_STARTUP_FAILURE",
    "_extract_offload_config_json",
    "ensure_vertebra_integration",
    "enter_app_server_lifespan",
)

EXIT_STARTUP_FAILURE = 78

logger = logging.getLogger(__name__)

_APP_SPLIT_RE = re.compile(r":(?![\\/])")
_INSTANCE_ATTRS: tuple[str, ...] = ("app", "application")
_FACTORY_ATTRS: tuple[str, ...] = ("create_app", "make_app")


def ensure_vertebra_integration(app: Any, *, native: bool = True) -> Any:
    """Automatically attach and finalize ``VertebraPlugin`` on supported host-framework applications."""
    if app is None:
        return None

    if isinstance(app, Vertebra):
        for _prefix, mounted_app, _protocol in app.mounts:
            if isinstance(mounted_app, str):
                continue
            ensure_vertebra_integration(mounted_app, native=native)
        return app

    cls_name = type(app).__name__
    mod_name = getattr(type(app), "__module__", "") or ""

    if cls_name == "Litestar" or mod_name.startswith("litestar"):
        _ensure_litestar_integration(app, native=native)
    elif (
        cls_name == "FastAPI"
        or mod_name.startswith("fastapi")
        or (hasattr(app, "dependency_overrides") and hasattr(app, "routes") and hasattr(app, "router"))
    ):
        _ensure_fastapi_integration(app, native=native)
    elif (
        cls_name == "Starlette"
        or mod_name.startswith("starlette")
        or (hasattr(app, "user_middleware") and hasattr(app, "routes") and hasattr(app, "state"))
    ):
        _ensure_starlette_integration(app, native=native)
    elif _is_django_app(app, cls_name, mod_name):
        _ensure_django_integration(app, native=native)
    elif not _is_quart_app(app, cls_name, mod_name) and (
        cls_name == "Flask"
        or mod_name == "flask"
        or mod_name.startswith("flask.")
        or (hasattr(app, "url_map") and hasattr(app, "view_functions"))
    ):
        _ensure_flask_integration(app, native=native)

    return app


@contextlib.contextmanager
def enter_app_server_lifespan(
    app_or_path: Any,
    *,
    app_path: str | None = None,
    app_dir: Path | None = None,
    native: bool = True,
    on_app_resolved: Callable[[Any], None] | None = None,
) -> Generator[str | None]:
    """Enter registered ``server_lifespan`` context managers and yield ``VERTEBRA_OFFLOAD_CONFIG`` JSON.

    ``on_app_resolved`` receives the resolved application once its framework lifespans are entered,
    immediately before the offload JSON is yielded.
    """
    resolved_app: Any = None
    resolved_path: str | None = app_path
    if isinstance(app_or_path, str):
        base_dir = (app_dir or Path.cwd()).resolve()
        base_dir_str = str(base_dir)
        if base_dir_str not in sys.path:
            sys.path.insert(0, base_dir_str)
        resolved_app, resolved_path, _ = _load_env_app(app_or_path, base_dir)
    else:
        resolved_app = app_or_path

    if resolved_app is None:
        yield os.environ.get("VERTEBRA_OFFLOAD_CONFIG")
        return

    ensure_vertebra_integration(resolved_app, native=native)

    with contextlib.ExitStack() as stack:
        _enter_framework_lifespans(stack, resolved_app, app_path=resolved_path)
        offload_json = _extract_offload_config_json(resolved_app) or os.environ.get("VERTEBRA_OFFLOAD_CONFIG")
        if isinstance(resolved_app, Vertebra):
            offload_json = _attach_frontend_policy(resolved_app, offload_json)
            offload_json = _attach_realtime_mounts(resolved_app, offload_json)
        prev_offload = os.environ.get("VERTEBRA_OFFLOAD_CONFIG")
        if isinstance(offload_json, str) and offload_json:
            os.environ["VERTEBRA_OFFLOAD_CONFIG"] = offload_json
        try:
            if on_app_resolved is not None:
                on_app_resolved(resolved_app)
            yield offload_json if isinstance(offload_json, str) and offload_json else None
        finally:
            if prev_offload is None:
                os.environ.pop("VERTEBRA_OFFLOAD_CONFIG", None)
            else:
                os.environ["VERTEBRA_OFFLOAD_CONFIG"] = prev_offload


def _collect_app_plugins(app: Any) -> list[Any]:
    collected: list[Any] = []
    plugins_attr = getattr(app, "plugins", None)
    if plugins_attr is not None:
        cli_plugins = getattr(plugins_attr, "cli", None)
        if cli_plugins is not None:
            collected.extend(cli_plugins)
        else:
            raw = getattr(plugins_attr, "plugins", plugins_attr)
            if isinstance(raw, (list, tuple, set, frozenset)):
                collected.extend(raw)

    state = getattr(app, "state", None)
    state_plugin = _get_state_attr(state, "vertebra_plugin")
    if state_plugin is not None and state_plugin not in collected:
        collected.append(state_plugin)

    mounts = getattr(app, "mounts", None)
    if isinstance(mounts, (list, tuple)):
        for entry in mounts:
            if isinstance(entry, tuple) and len(entry) >= 2 and not isinstance(entry[1], str):
                collected.extend(_collect_app_plugins(entry[1]))

    return collected


def _ensure_litestar_integration(app: Any, *, native: bool) -> None:
    plugin_mod = import_optional("vertebra.extensions.litestar.plugin")
    if plugin_mod is None:
        return
    plugin_cls = plugin_mod.VertebraPlugin

    state = getattr(app, "state", None)
    plugin = _get_state_attr(state, "vertebra_plugin")
    if not isinstance(plugin, plugin_cls):
        for candidate in _collect_app_plugins(app):
            if isinstance(candidate, plugin_cls):
                plugin = candidate
                break
    if not isinstance(plugin, plugin_cls) and native:
        plugin = plugin_cls()
        if state is not None:
            _set_state_attr(state, "vertebra_config", plugin.config)
            _set_state_attr(state, "vertebra_plugin", plugin)
    if isinstance(plugin, plugin_cls) and native:
        plugin.ensure_finalized(app)


def _ensure_fastapi_integration(app: Any, *, native: bool) -> None:
    plugin_mod = import_optional("vertebra.extensions.fastapi.plugin")
    if plugin_mod is None:
        return
    plugin_cls = plugin_mod.VertebraPlugin

    state = getattr(app, "state", None)
    plugin = _get_state_attr(state, "vertebra_plugin")
    if not isinstance(plugin, plugin_cls) and native:
        plugin = plugin_cls(app)
    elif isinstance(plugin, plugin_cls) and native:
        plugin.ensure_finalized(app)


def _ensure_starlette_integration(app: Any, *, native: bool) -> None:
    plugin_mod = import_optional("vertebra.extensions.starlette.plugin")
    if plugin_mod is None:
        return
    plugin_cls = plugin_mod.VertebraPlugin

    state = getattr(app, "state", None)
    plugin = _get_state_attr(state, "vertebra_plugin")
    if not isinstance(plugin, plugin_cls) and native:
        plugin = plugin_cls(app)
    elif isinstance(plugin, plugin_cls) and native:
        plugin.ensure_finalized(app)


def _is_quart_app(app: Any, cls_name: str, mod_name: str) -> bool:
    """Return True when ``app`` is a Quart ASGI application rather than a Flask WSGI app."""
    if cls_name == "Quart" or mod_name == "quart" or mod_name.startswith("quart."):
        return True
    if _is_loaded_instance(app, "quart", "Quart"):
        return True
    return bool(
        hasattr(app, "url_map")
        and hasattr(app, "view_functions")
        and (is_coroutine_callable(app) or is_coroutine_callable(getattr(app, "asgi_app", None)))
    )


def _is_django_app(app: Any, cls_name: str, mod_name: str) -> bool:
    """Return True when ``app`` is a Django WSGIHandler, ASGIHandler, or Vertebra-wrapped Django handler."""
    if getattr(app, "__vertebra_django_plugin__", None) is not None:
        return True
    if cls_name in {"WSGIHandler", "ASGIHandler"} and (not mod_name or mod_name.startswith("django.")):
        return True
    if mod_name.startswith("django.core.handlers."):
        return True
    return _is_loaded_instance(app, "django.core.handlers.wsgi", "WSGIHandler") or _is_loaded_instance(
        app, "django.core.handlers.asgi", "ASGIHandler"
    )


def _ensure_django_integration(app: Any, *, native: bool) -> None:
    """Attach or reuse a Django ``VertebraPlugin`` so middleware offloads export for ``vtb run``."""
    config_mod = import_optional("vertebra.extensions.django.config")
    plugin_mod = import_optional("vertebra.extensions.django.plugin")
    if config_mod is None or plugin_mod is None:
        return
    config_cls = config_mod.VertebraConfig
    plugin_cls = plugin_mod.VertebraPlugin

    plugin = getattr(app, "__vertebra_django_plugin__", None)
    if not isinstance(plugin, plugin_cls):
        django_apps_mod = sys.modules.get("django.apps")
        apps_registry = getattr(django_apps_mod, "apps", None) if django_apps_mod is not None else None
        if apps_registry is not None and getattr(apps_registry, "ready", False):
            with contextlib.suppress(LookupError, Exception):
                app_cfg = apps_registry.get_app_config("vertebra_django")
                candidate = getattr(app_cfg, "plugin", None)
                if isinstance(candidate, plugin_cls):
                    plugin = candidate

    django_conf_mod = sys.modules.get("django.conf")
    django_settings = getattr(django_conf_mod, "settings", None) if django_conf_mod is not None else None
    settings_configured = django_settings is not None and bool(getattr(django_settings, "configured", False))

    if not isinstance(plugin, plugin_cls) and settings_configured:
        candidate = getattr(django_settings, "_vertebra_plugin", None)
        if isinstance(candidate, plugin_cls):
            plugin = candidate

    if not isinstance(plugin, plugin_cls) and native and settings_configured:
        raw_cfg = getattr(django_settings, "VERTEBRA", None)
        cfg: Any
        if raw_cfg is not None and isinstance(raw_cfg, config_cls):
            cfg = raw_cfg
        elif raw_cfg is not None:
            cfg = config_cls(**dict(raw_cfg))
        else:
            cfg = config_cls()
        root_urlconf = getattr(django_settings, "ROOT_URLCONF", None)
        if cfg.root_urlconf is None and isinstance(root_urlconf, str) and root_urlconf:
            cfg = msgspec.structs.replace(cfg, root_urlconf=root_urlconf)
        plugin = plugin_cls(settings=django_settings, config=cfg)

    if isinstance(plugin, plugin_cls):
        with contextlib.suppress(AttributeError, TypeError):
            app.__vertebra_django_plugin__ = plugin


def _ensure_flask_integration(app: Any, *, native: bool) -> None:
    flask_ext = import_optional("vertebra.extensions.flask")
    if flask_ext is None:
        return
    if native:
        ensure_fn = getattr(flask_ext, "ensure_vertebra_integration", None)
        if callable(ensure_fn):
            ensure_fn(app)
            return
    plugin_cls = getattr(flask_ext, "VertebraPlugin", None)
    state_cls = getattr(flask_ext, "FlaskPluginState", None)
    extensions = getattr(app, "extensions", None)
    existing_state = extensions.get("vertebra") if isinstance(extensions, Mapping) else None
    existing_plugin = getattr(app, "vertebra", None)
    already_attached = (
        (isinstance(state_cls, type) and isinstance(existing_state, state_cls))
        or (isinstance(plugin_cls, type) and isinstance(existing_state, plugin_cls))
        or (isinstance(plugin_cls, type) and isinstance(existing_plugin, plugin_cls))
    )
    if not already_attached and native and isinstance(plugin_cls, type):
        plugin_cls(app)


def _enter_framework_lifespans(
    stack: contextlib.ExitStack,
    app: Any,
    *,
    app_path: str | None = None,
) -> None:
    if isinstance(app, Vertebra):
        stack.enter_context(app.lifespan())
        for _prefix, mounted_app, _protocol in app.mounts:
            if isinstance(mounted_app, str):
                continue
            _enter_framework_lifespans(stack, mounted_app, app_path=app_path)
        return

    cls_name = type(app).__name__
    mod_name = getattr(type(app), "__module__", "") or ""
    if cls_name == "Litestar" or mod_name.startswith("litestar"):
        plugin_mod = import_optional("vertebra.extensions.litestar.plugin")
        if plugin_mod is not None:
            stack.enter_context(plugin_mod.enter_litestar_server_lifespan(app, app_path=app_path))
        return
    if cls_name == "FastAPI" or mod_name.startswith("fastapi"):
        plugin_mod = import_optional("vertebra.extensions.fastapi.plugin")
        if plugin_mod is not None:
            stack.enter_context(plugin_mod.enter_fastapi_server_lifespan(app))
        return
    if cls_name == "Starlette" or mod_name.startswith("starlette"):
        plugin_mod = import_optional("vertebra.extensions.starlette.plugin")
        if plugin_mod is not None:
            stack.enter_context(plugin_mod.enter_starlette_server_lifespan(app))
        return

    lifespan_fn = getattr(app, "lifespan", None)
    if callable(lifespan_fn):
        with contextlib.suppress(TypeError):
            cm = lifespan_fn()
            if hasattr(cm, "__enter__"):
                stack.enter_context(cast("contextlib.AbstractContextManager[Any]", cm))


def _attach_frontend_policy(app: Vertebra, raw: str | None) -> str | None:
    policy = app.cross_origin_isolation
    key = "cross_origin_isolation"
    if policy.mode == "off" and (raw is None or key not in raw):
        return raw
    config = decode_json(raw) if raw else {}
    if not isinstance(config, dict):
        msg = "Vertebra offload configuration must be a JSON object"
        raise ValueError(msg)
    if policy.mode == "off":
        config.pop(key, None)
    else:
        config[key] = policy
    return encode_json(config)


def _attach_realtime_mounts(app: Vertebra, raw: str | None) -> str | None:
    """Add one ``realtime_mounts`` entry per mounted ``LiveStateTicketMount`` to the offload JSON.

    A mount at the root prefix ``/`` gets no entry and keeps serving its tickets and sockets over ASGI.

    Raises:
        ValueError: When the offload configuration is not a JSON object or two mounts share a prefix.
    """
    collected = collect_realtime_mounts(app.mounts)
    found = ingress_eligible_mounts(collected)
    if len(found) < len(collected):
        logger.info(
            "LiveState mount at the root prefix '/' is served over ASGI, not the Vertebra ingress, "
            "because the ingress routes realtime sockets by a non-root path prefix"
        )
    if not found:
        return raw
    prefixes = [prefix for prefix, _mount in found]
    duplicate = next((prefix for prefix in prefixes if prefixes.count(prefix) > 1), None)
    if duplicate is not None:
        msg = f"Two LiveState mounts use the prefix {duplicate}"
        raise ValueError(msg)
    config = decode_json(raw) if raw else {}
    if not isinstance(config, dict):
        msg = "Vertebra offload configuration must be a JSON object"
        raise ValueError(msg)
    config["realtime_mounts"] = [mount.ingress_config(prefix) for prefix, mount in found]
    return encode_json(config)


def _extract_offload_config_json(app: Any) -> str | None:
    if isinstance(app, Vertebra):
        native_offload = app._vertebra_offload_config_json
        if isinstance(native_offload, str) and native_offload:
            return native_offload
        for _prefix, mounted_app, _protocol in app.mounts:
            if isinstance(mounted_app, str):
                continue
            nested = _extract_offload_config_json(mounted_app)
            if nested:
                return nested
        return None

    state = getattr(app, "state", None)
    offload_json = _get_state_attr(state, "vertebra_offload_config_json")
    if isinstance(offload_json, str) and offload_json:
        return offload_json

    extensions = getattr(app, "extensions", None)
    flask_plugin = extensions.get("vertebra") if isinstance(extensions, dict) else getattr(app, "vertebra", None)
    if flask_plugin is not None:
        bundle = getattr(flask_plugin, "offload_bundle", None)
        to_json_fn = getattr(bundle, "to_server_config_json", None)
        if callable(to_json_fn):
            rendered = to_json_fn()
            if isinstance(rendered, str) and rendered:
                return rendered

    django_plugin = getattr(app, "__vertebra_django_plugin__", None)
    if django_plugin is not None:
        bundle = getattr(django_plugin, "offload_bundle", None)
        to_json_fn = getattr(bundle, "to_server_config_json", None)
        if callable(to_json_fn):
            rendered = to_json_fn()
            if isinstance(rendered, str) and rendered:
                return rendered

    direct_offload = getattr(app, "__vertebra_offload_config_json__", None)
    if isinstance(direct_offload, str) and direct_offload:
        return direct_offload

    cls_name = type(app).__name__
    mod_name = getattr(type(app), "__module__", "") or ""
    if _is_django_app(app, cls_name, mod_name):
        django_conf_mod = sys.modules.get("django.conf")
        django_settings = getattr(django_conf_mod, "settings", None) if django_conf_mod is not None else None
        if django_settings is not None and getattr(django_settings, "configured", False):
            settings_offload = getattr(django_settings, "_vertebra_offload_config_json", None)
            if isinstance(settings_offload, str) and settings_offload:
                return settings_offload
        django_apps_mod = sys.modules.get("django.apps")
        apps_registry = getattr(django_apps_mod, "apps", None) if django_apps_mod is not None else None
        if apps_registry is not None and getattr(apps_registry, "ready", False):
            with contextlib.suppress(LookupError, Exception):
                app_cfg = apps_registry.get_app_config("vertebra_django")
                cfg_plugin = getattr(app_cfg, "plugin", None)
                bundle = getattr(cfg_plugin, "offload_bundle", None)
                to_json_fn = getattr(bundle, "to_server_config_json", None)
                if callable(to_json_fn):
                    rendered = to_json_fn()
                    if isinstance(rendered, str) and rendered:
                        return rendered

    return None


def _get_state_attr(state: Any, key: str) -> Any:
    if state is None:
        return None
    if isinstance(state, dict):
        return state.get(key)
    if hasattr(state, "get"):
        with contextlib.suppress(Exception):
            val = state.get(key)
            if val is not None:
                return val
    return getattr(state, key, None)


def _set_state_attr(state: Any, key: str, value: Any) -> None:
    if isinstance(state, dict):
        state[key] = value
        return
    try:
        setattr(state, key, value)
    except (AttributeError, TypeError):
        if hasattr(state, "__setitem__"):
            state[key] = value


def _is_flask_app(candidate: Any) -> bool:
    """Return True when ``candidate`` is a Flask WSGI application rather than a Quart ASGI app."""
    if candidate is None or isinstance(candidate, type):
        return False
    cls_name = type(candidate).__name__
    mod_name = getattr(type(candidate), "__module__", "") or ""
    if _is_quart_app(candidate, cls_name, mod_name):
        return False
    return bool(
        cls_name == "Flask"
        or mod_name == "flask"
        or mod_name.startswith("flask.")
        or (hasattr(candidate, "url_map") and hasattr(candidate, "view_functions"))
    )


def _load_module_from_file(file_path: Path) -> Any:
    """Load a Python module from ``file_path``, restoring ``sys.modules`` cleanly on execution failure."""
    resolved_file = file_path.resolve()
    flask_cli_mod = import_optional("flask.cli")
    prepare_import = getattr(flask_cli_mod, "prepare_import", None)
    module_name = str(prepare_import(str(resolved_file))) if callable(prepare_import) else resolved_file.stem
    existing = sys.modules.get(module_name)
    if existing is not None:
        existing_file = getattr(existing, "__file__", None)
        if existing_file is not None and Path(existing_file).resolve() == resolved_file:
            return existing
        spec = importlib.util.spec_from_file_location(module_name, str(resolved_file))
        if spec is None or spec.loader is None:
            msg = f"Could not load application module from {resolved_file}."
            raise ImproperConfigurationError(msg)
        module = importlib.util.module_from_spec(spec)
        had_prev = module_name in sys.modules
        prev_mod = sys.modules.get(module_name)
        sys.modules[module_name] = module
        try:
            spec.loader.exec_module(module)
        except BaseException:
            if had_prev:
                sys.modules[module_name] = cast("Any", prev_mod)
            else:
                sys.modules.pop(module_name, None)
            raise
        return module
    return import_module(module_name)


def _invoke_callable_factory(
    factory: Callable[..., Any],
    *,
    args: tuple[Any, ...] = (),
    kwargs: dict[str, Any] | None = None,
    target_label: str,
) -> Any:
    """Invoke a factory supporting zero-arg, defaulted, explicit-literal, and Flask ``ScriptInfo`` signatures."""
    call_kwargs = kwargs or {}
    if args or call_kwargs:
        return factory(*args, **call_kwargs)
    try:
        return factory()
    except TypeError as zero_arg_exc:
        try:
            sig = inspect.signature(factory)
        except (TypeError, ValueError):
            sig = None
        if sig is not None:
            required = [
                param
                for param in sig.parameters.values()
                if param.default is inspect.Parameter.empty
                and param.kind in (inspect.Parameter.POSITIONAL_ONLY, inspect.Parameter.POSITIONAL_OR_KEYWORD)
            ]
            if len(required) == 1 and required[0].name in {"info", "script_info"}:
                flask_cli = import_optional("flask.cli")
                script_info_cls = getattr(flask_cli, "ScriptInfo", None)
                if callable(script_info_cls):
                    return factory(script_info_cls(app_import_path=target_label))
        msg = f"Failed to invoke application factory {target_label!r}: {zero_arg_exc}"
        raise ImproperConfigurationError(msg) from zero_arg_exc


def _is_callable_defaulted_factory(target: Any) -> bool:
    """Return True when ``target`` is a synchronous function/method whose parameters all have defaults or take ScriptInfo."""
    if not (inspect.isfunction(target) or inspect.ismethod(target)):
        return False
    unwrapped = inspect.unwrap(target)
    if (
        inspect.iscoroutinefunction(target)
        or inspect.iscoroutinefunction(unwrapped)
        or inspect.isgeneratorfunction(unwrapped)
        or inspect.isasyncgenfunction(unwrapped)
    ):
        return False
    try:
        sig = inspect.signature(target)
    except (TypeError, ValueError):
        return False
    required = [
        param
        for param in sig.parameters.values()
        if param.default is inspect.Parameter.empty
        and param.kind in (inspect.Parameter.POSITIONAL_ONLY, inspect.Parameter.POSITIONAL_OR_KEYWORD)
    ]
    if not required:
        return True
    return len(required) == 1 and required[0].name in {"info", "script_info"}


def _resolve_from_loaded_module(module: Any, attr_expr: str | None, *, raw_target: str) -> tuple[Any, str, bool]:
    """Resolve an application instance or factory from an already-loaded module."""
    mod_name = str(getattr(module, "__name__", raw_target))
    if attr_expr is None:
        for attr_name in _INSTANCE_ATTRS:
            candidate = getattr(module, attr_name, None)
            if candidate is not None and not isinstance(candidate, type) and not inspect.isfunction(candidate):
                return candidate, f"{mod_name}:{attr_name}", False
        flask_matches = [
            (key, val) for key, val in vars(module).items() if not key.startswith("_") and _is_flask_app(val)
        ]
        if len(flask_matches) == 1:
            attr_name, app_obj = flask_matches[0]
            return app_obj, f"{mod_name}:{attr_name}", False
        if len(flask_matches) > 1:
            msg = f"Detected multiple Flask applications in module {mod_name!r}."
            raise ImproperConfigurationError(msg)
        for attr_name in _FACTORY_ATTRS:
            factory = getattr(module, attr_name, None)
            if callable(factory) and not isinstance(factory, type):
                label = f"{mod_name}:{attr_name}"
                return _invoke_callable_factory(factory, target_label=label), label, True
        msg = f"Failed to find an application or factory in module {mod_name!r}."
        raise ImproperConfigurationError(msg)

    attr_name, explicit_call, call_args, call_kwargs = parse_factory_expression(attr_expr)
    if not hasattr(module, attr_name):
        msg = f"module {mod_name!r} has no attribute {attr_name!r}"
        raise AttributeError(msg)
    target = getattr(module, attr_name)
    resolved_label = f"{mod_name}:{attr_expr}"
    if explicit_call:
        if not callable(target):
            msg = f"Application factory target is not callable: {resolved_label!r}"
            raise ImproperConfigurationError(msg)
        return (
            _invoke_callable_factory(target, args=call_args, kwargs=call_kwargs, target_label=resolved_label),
            resolved_label,
            True,
        )
    if _is_callable_defaulted_factory(target):
        return _invoke_callable_factory(target, target_label=resolved_label), resolved_label, True
    return target, resolved_label, False


def _load_env_app(raw_target: str, base_dir: Path) -> tuple[Any, str, bool]:
    """Load an application from a dotted import target, bare module name, or ``.py`` file path."""
    parts = _APP_SPLIT_RE.split(raw_target, maxsplit=1)
    module_target = parts[0].strip()
    attr_expr = parts[1].strip() if len(parts) > 1 and parts[1].strip() else None

    candidate_file = Path(module_target)
    if not candidate_file.is_absolute():
        candidate_file = base_dir / candidate_file
    is_file_target = (module_target.endswith(".py") or "/" in module_target or "\\" in module_target) and (
        candidate_file.is_file()
    )
    if is_file_target:
        module = _load_module_from_file(candidate_file)
        return _resolve_from_loaded_module(module, attr_expr, raw_target=raw_target)

    if attr_expr is None:
        if (
            (base_dir / f"{module_target}.py").is_file()
            and "." not in module_target
            and module_target not in sys.modules
        ):
            module = _load_module_from_file(base_dir / f"{module_target}.py")
        else:
            module = import_module(module_target)
        return _resolve_from_loaded_module(module, None, raw_target=raw_target)

    local_py = base_dir / f"{module_target}.py"
    if "." not in module_target and local_py.is_file():
        existing = sys.modules.get(module_target)
        existing_file = getattr(existing, "__file__", None) if existing is not None else None
        if existing is None or (existing_file is not None and Path(existing_file).resolve() != local_py.resolve()):
            module = _load_module_from_file(local_py)
            return _resolve_from_loaded_module(module, attr_expr, raw_target=raw_target)

    app, is_factory = resolve_app(raw_target)
    if not is_factory and _is_callable_defaulted_factory(app):
        app = _invoke_callable_factory(app, target_label=raw_target)
        is_factory = True
    return app, raw_target, is_factory
