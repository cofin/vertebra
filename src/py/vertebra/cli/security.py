"""Security inspection CLI commands: ``vtb security routes``."""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from typing import Any

import click
import msgspec

from vertebra.cli.plugin_registry import VertebraEnv, resolve_cli_app_path
from vertebra.framework._router import Route
from vertebra.framework.security._policy import RUNTIME_PLAN_OPT_KEY, SecurityRuntimePlan
from vertebra.framework.security._principal import AuthorizationPredicate
from vertebra.utils.serializers import format_json

__all__ = ("register_security_cli", "routes", "security")


@click.group("security", help="Inspect application security policies and route posture.", no_args_is_help=True)
def security() -> None:
    """Security posture and route inspection commands."""


@security.command("routes")
@click.argument("app_path", metavar="APP", required=False, default=None)
@click.option("--json", "as_json", is_flag=True, default=False, help="Emit route security posture as JSON.")
def routes(
    app_path: str | None = None,
    as_json: bool = False,
) -> None:
    """Display the compiled security posture of every registered application route."""
    ctx = click.get_current_context()
    app = _resolve_app(ctx, app_path)
    mechanism_transports = _resolve_mechanism_transports(app)
    report = _build_security_routes_report(app, mechanism_transports=mechanism_transports)
    if as_json:
        click.echo(format_json(report))
        return
    click.echo(_format_report_text(report, mechanism_transports=mechanism_transports))


def register_security_cli(cli: click.Group) -> None:
    """Attach the ``security`` command group to ``cli`` if not already registered."""
    if security.name is not None and security.name not in cli.commands:
        cli.add_command(security)


class _SecurityRouteEntry(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Compiled security posture summary for a single HTTP route."""

    path: str
    method: str
    policy: str
    auth: bool
    auth_modes: tuple[str, ...] = ()
    transports: tuple[str, ...] = ()
    csrf: str
    guards: tuple[str, ...] = ()
    excluded_with_guards: bool = False


class _SecurityRoutesReport(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Aggregate security route report emitted by ``vtb security routes``."""

    routes: tuple[_SecurityRouteEntry, ...] = ()
    total: int = 0
    excluded: int = 0
    excluded_with_guards: int = 0


def _resolve_app(ctx: click.Context, app_path: str | None) -> Any:
    if app_path is not None and app_path.strip():
        return VertebraEnv.from_env(app_path.strip()).app
    for candidate_ctx in (ctx, ctx.find_root()):
        obj = candidate_ctx.obj
        if isinstance(obj, VertebraEnv):
            return obj.app
        if obj is not None and hasattr(obj, "routes"):
            return obj
    resolved = resolve_cli_app_path(None, ctx=ctx)
    return VertebraEnv.from_env(resolved).app


def _policy_label(plan: SecurityRuntimePlan | None) -> str:
    if plan is None:
        return "unknown"
    if plan.is_excluded:
        return "exclude"
    if plan.is_public:
        return "public"
    if plan.is_optional:
        return "optional"
    return "required"


def _csrf_label(plan: SecurityRuntimePlan | None) -> str:
    if plan is None:
        return "-"
    if plan.issue_csrf_cookie:
        return "issue-cookie"
    if plan.csrf_required and plan.csrf_exempt_header_credentials:
        return "required (header-exempt)"
    if plan.csrf_required:
        return "required"
    return "-"


def _format_guard_name(guard: Any) -> str:
    if isinstance(guard, AuthorizationPredicate):
        name = getattr(guard, "__name__", None)
        if isinstance(name, str) and name:
            return name
        return repr(guard)
    name = getattr(guard, "__name__", None)
    if isinstance(name, str) and name:
        return name
    return type(guard).__name__


def _extract_user_guards(raw_guards: Any) -> tuple[str, ...]:
    if not isinstance(raw_guards, Iterable) or isinstance(raw_guards, (str, bytes)):
        return ()
    names: list[str] = []
    for guard in raw_guards:
        if getattr(guard, "__vertebra_internal_security_guard__", False):
            continue
        names.append(_format_guard_name(guard))
    return tuple(names)


def _mechanism_transport(mechanism: Any) -> str:
    session_capable = bool(getattr(mechanism, "session_capable", False))
    scheme_in = getattr(mechanism, "security_scheme_in", None)
    if session_capable or (isinstance(scheme_in, str) and scheme_in.strip().lower() == "cookie"):
        return "cookie"
    if bool(getattr(mechanism, "header_credential", False)):
        return "header"
    return "custom"


def _resolve_mechanism_transports(app: Any) -> dict[str, str]:
    state = getattr(app, "state", None)
    plugin = state.get("security_plugin") if isinstance(state, Mapping) else None
    if plugin is None:
        return {}
    raw_mechanisms = getattr(plugin, "mechanisms", None)
    if not isinstance(raw_mechanisms, Iterable) or isinstance(raw_mechanisms, (str, bytes)):
        return {}
    transports: dict[str, str] = {}
    for mechanism in raw_mechanisms:
        name = getattr(mechanism, "name", None)
        if isinstance(name, str) and name:
            transports[name] = _mechanism_transport(mechanism)
    return transports


def _extract_auth_modes(
    plan: SecurityRuntimePlan | None,
    mechanism_transports: Mapping[str, str],
) -> tuple[tuple[str, ...], tuple[str, ...]]:
    if plan is None or plan.is_excluded or plan.is_public:
        return (), ()
    modes: list[str] = []
    seen_modes: set[str] = set()
    for alternative in plan.alternatives:
        for requirement in alternative:
            if requirement.name not in seen_modes:
                seen_modes.add(requirement.name)
                modes.append(requirement.name)
    transports: list[str] = []
    seen_transports: set[str] = set()
    for mode in modes:
        transport = mechanism_transports.get(mode)
        if transport is not None and transport not in seen_transports:
            seen_transports.add(transport)
            transports.append(transport)
    return tuple(modes), tuple(transports)


def _format_modes_cell(
    entry: _SecurityRouteEntry,
    mechanism_transports: Mapping[str, str] | None,
) -> str:
    if not entry.auth_modes:
        return "-"
    parts: list[str] = []
    for idx, mode in enumerate(entry.auth_modes):
        transport = mechanism_transports.get(mode) if mechanism_transports is not None else None
        if transport is None and mechanism_transports is None:
            if len(entry.transports) == len(entry.auth_modes):
                transport = entry.transports[idx]
            elif len(entry.transports) == 1:
                transport = entry.transports[0]
        parts.append(f"{mode} ({transport})" if transport else mode)
    return ", ".join(parts)


def _build_security_routes_report(
    app: Any,
    *,
    mechanism_transports: Mapping[str, str] | None = None,
) -> _SecurityRoutesReport:
    raw_routes = getattr(app, "routes", None)
    if not isinstance(raw_routes, Iterable) or isinstance(raw_routes, (str, bytes)):
        return _SecurityRoutesReport()

    resolved_transports = (
        mechanism_transports if mechanism_transports is not None else _resolve_mechanism_transports(app)
    )
    entries: list[_SecurityRouteEntry] = []
    excluded_count = 0
    excluded_with_guards_count = 0

    for item in raw_routes:
        if isinstance(item, Route):
            path = item.path
            method = item.method.upper()
            raw_plan = item.opt.get(RUNTIME_PLAN_OPT_KEY)
            raw_guards: Any = item.guards
        else:
            raw_path = getattr(item, "path", None)
            if not isinstance(raw_path, str):
                continue
            path = raw_path
            method = str(getattr(item, "method", "ANY")).upper()
            raw_opt = getattr(item, "opt", None)
            raw_plan = raw_opt.get(RUNTIME_PLAN_OPT_KEY) if isinstance(raw_opt, Mapping) else None
            raw_guards = getattr(item, "guards", ())

        plan = raw_plan if isinstance(raw_plan, SecurityRuntimePlan) else None
        policy = _policy_label(plan)
        user_guards = _extract_user_guards(raw_guards)
        is_excluded = policy == "exclude"
        has_excluded_guards = is_excluded and bool(user_guards)
        if is_excluded:
            excluded_count += 1
        if has_excluded_guards:
            excluded_with_guards_count += 1
        auth_modes, transports = _extract_auth_modes(plan, resolved_transports)
        entries.append(
            _SecurityRouteEntry(
                path=path,
                method=method,
                policy=policy,
                auth=plan is not None and not plan.is_excluded and not plan.is_public,
                auth_modes=auth_modes,
                transports=transports,
                csrf=_csrf_label(plan),
                guards=user_guards,
                excluded_with_guards=has_excluded_guards,
            )
        )

    entries.sort(key=lambda entry: (entry.path, entry.method))
    return _SecurityRoutesReport(
        routes=tuple(entries),
        total=len(entries),
        excluded=excluded_count,
        excluded_with_guards=excluded_with_guards_count,
    )


def _format_report_text(
    report: _SecurityRoutesReport,
    *,
    mechanism_transports: Mapping[str, str] | None = None,
) -> str:
    headers = ("Path", "Method", "Policy", "Auth", "Modes", "CSRF", "Guards")
    rows: list[tuple[str, str, str, str, str, str, str]] = []
    for entry in report.routes:
        if entry.excluded_with_guards:
            guard_text = f"{len(entry.guards)} inherited (still denied)"
        elif entry.guards:
            guard_text = ", ".join(entry.guards)
        else:
            guard_text = "-"
        rows.append(
            (
                entry.path,
                entry.method,
                entry.policy,
                "yes" if entry.auth else "no",
                _format_modes_cell(entry, mechanism_transports),
                entry.csrf,
                guard_text,
            )
        )

    widths = [
        max(len(headers[col]), *(len(row[col]) for row in rows)) if rows else len(headers[col])
        for col in range(len(headers))
    ]
    lines: list[str] = [
        "  ".join(f"{headers[col]:<{widths[col]}}" for col in range(len(headers))).rstrip(),
        "  ".join("-" * widths[col] for col in range(len(headers))).rstrip(),
    ]
    lines.extend("  ".join(f"{row[col]:<{widths[col]}}" for col in range(len(headers))).rstrip() for row in rows)
    lines.append("")
    lines.append(f"{report.total} routes, {report.excluded} excluded")
    if report.excluded_with_guards:
        plural = "s" if report.excluded_with_guards != 1 else ""
        lines.append(
            f"Warning: {report.excluded_with_guards} excluded route{plural} "
            "carries inherited guards that still deny it."
        )
    return "\n".join(lines)
