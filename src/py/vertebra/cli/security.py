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
    report = _build_security_routes_report(app)
    if as_json:
        click.echo(format_json(report))
        return
    click.echo(_format_report_text(report))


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


def _build_security_routes_report(app: Any) -> _SecurityRoutesReport:
    raw_routes = getattr(app, "routes", None)
    if not isinstance(raw_routes, Iterable) or isinstance(raw_routes, (str, bytes)):
        return _SecurityRoutesReport()

    entries: list[_SecurityRouteEntry] = []
    excluded_count = 0
    excluded_with_guards_count = 0

    for item in raw_routes:
        if isinstance(item, Route):
            raw_plan = item.opt.get(RUNTIME_PLAN_OPT_KEY)
            plan = raw_plan if isinstance(raw_plan, SecurityRuntimePlan) else None
            policy = _policy_label(plan)
            user_guards = _extract_user_guards(item.guards)
            is_excluded = policy == "exclude"
            has_excluded_guards = is_excluded and bool(user_guards)
            if is_excluded:
                excluded_count += 1
            if has_excluded_guards:
                excluded_with_guards_count += 1
            entries.append(
                _SecurityRouteEntry(
                    path=item.path,
                    method=item.method.upper(),
                    policy=policy,
                    auth=plan is not None and not plan.is_excluded and not plan.is_public,
                    csrf=_csrf_label(plan),
                    guards=user_guards,
                    excluded_with_guards=has_excluded_guards,
                )
            )
            continue

        raw_path = getattr(item, "path", None)
        if not isinstance(raw_path, str):
            continue
        raw_opt = getattr(item, "opt", None)
        raw_plan = raw_opt.get(RUNTIME_PLAN_OPT_KEY) if isinstance(raw_opt, Mapping) else None
        plan = raw_plan if isinstance(raw_plan, SecurityRuntimePlan) else None
        policy = _policy_label(plan)
        user_guards = _extract_user_guards(getattr(item, "guards", ()))
        is_excluded = policy == "exclude"
        has_excluded_guards = is_excluded and bool(user_guards)
        if is_excluded:
            excluded_count += 1
        if has_excluded_guards:
            excluded_with_guards_count += 1
        method = str(getattr(item, "method", "ANY")).upper()
        entries.append(
            _SecurityRouteEntry(
                path=raw_path,
                method=method,
                policy=policy,
                auth=plan is not None and not plan.is_excluded and not plan.is_public,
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


def _format_report_text(report: _SecurityRoutesReport) -> str:
    headers = ("Path", "Method", "Policy", "Auth", "CSRF", "Guards")
    rows: list[tuple[str, str, str, str, str, str]] = []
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
