"""Frontend, project configuration, MCP readiness, and chat bot diagnostics for ``vtb doctor``."""

import shutil
from pathlib import Path
from typing import Any, Literal

import click
import msgspec

from vertebra.build.config import BuildConfig
from vertebra.build.executor import LOCKFILE_PRIORITY, PackageManager, find_workspace_search_dirs
from vertebra.build.tauri import TauriConfig, resolve_tauri_target
from vertebra.cli.errors import EXIT_USER_ERROR
from vertebra.cli.plugin_registry import app_options, resolve_command_env
from vertebra.cli.theme import console
from vertebra.utils.concurrency import run_async
from vertebra.utils.config_tools import read_pyproject_section
from vertebra.utils.module_loader import import_module
from vertebra.utils.serializers import format_json

__all__ = (
    "DoctorIssue",
    "DoctorReport",
    "DoctorSeverity",
    "FrontendDoctor",
    "doctor",
)

type DoctorSeverity = Literal["error", "warning", "info"]

_MANAGER_BINARIES: dict[PackageManager, tuple[str, ...]] = {
    "bun": ("bun", "bunx"),
    "pnpm": ("pnpm",),
    "yarn": ("yarn",),
    "deno": ("deno",),
    "npm": ("npm", "npx"),
}
_EXPECTED_MANIFEST_PATHS: tuple[tuple[str, ...], ...] = (
    ("manifest.json",),
    (".vite", "manifest.json"),
    ("asset-manifest.json",),
)
_PROTECTED_METADATA_FILES: tuple[str, ...] = (".litestar.json", "tauri.conf.json")


class DoctorIssue(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Single diagnostic issue discovered by ``vtb doctor``."""

    check: str
    """Identifier of the diagnostic check that emitted this issue."""
    severity: DoctorSeverity
    """Severity level of the finding (``"error"``, ``"warning"``, or ``"info"``)."""
    message: str
    """Human-readable explanation of the configuration or environment issue."""
    fix_hint: str
    """Actionable remediation instruction for resolving the finding."""


class DoctorReport(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Aggregate report emitted by ``vtb doctor``."""

    project_dir: str
    """Resolved project root directory inspected by the doctor."""
    ok: bool
    """Whether the diagnostic run passed all enforced severity checks."""
    error_count: int
    """Total number of error-level issues."""
    warning_count: int
    """Total number of warning-level issues."""
    info_count: int = 0
    """Total number of info-level issues."""
    issues: tuple[DoctorIssue, ...] = ()
    """Ordered collection of diagnostic issues reported across all checks."""


class FrontendDoctor:
    """Runs static configuration and environment diagnostics for a Vertebra frontend project."""

    def __init__(self, project_dir: Path | str) -> None:
        """Initialize the doctor against *project_dir*."""
        self.project_dir = Path(project_dir).resolve()

    def run(self) -> DoctorReport:
        """Execute all configured diagnostic checks and return a ``DoctorReport``."""
        issues: list[DoctorIssue] = []
        raw_section = read_pyproject_section(start_path=self.project_dir)

        try:
            build_config = BuildConfig.load(self.project_dir)
            frontend_root = build_config.resolve_frontend_root(self.project_dir)
        except ValueError as exc:
            issues.append(
                DoctorIssue(
                    check="build_config",
                    severity="error",
                    message=f"Invalid [tool.vertebra] build configuration: {exc}",
                    fix_hint="Fix the malformed [tool.vertebra] settings in pyproject.toml.",
                )
            )
            build_config = BuildConfig()
            frontend_root = self.project_dir

        tauri_config = self._check_tauri_target(build_config, raw_section, issues)
        self._check_lockfile_runtime_alignment(frontend_root, issues)
        self._check_manifest_presence(build_config, issues)
        self._check_protected_metadata_exposure(build_config, frontend_root, tauri_config, issues)
        self._check_ssr_config(raw_section, issues)
        self._check_codegen_output_freshness(build_config, issues)

        error_count = sum(1 for item in issues if item.severity == "error")
        warning_count = sum(1 for item in issues if item.severity == "warning")
        return DoctorReport(
            project_dir=str(self.project_dir),
            ok=error_count == 0,
            error_count=error_count,
            warning_count=warning_count,
            issues=tuple(issues),
        )

    def _check_tauri_target(
        self,
        build_config: BuildConfig,
        raw_section: dict[str, object],
        issues: list[DoctorIssue],
    ) -> TauriConfig | None:
        """Validate Tauri configuration and configured ``conf_path`` when Tauri is present."""
        default_conf = self.project_dir / "src-tauri" / "tauri.conf.json"
        try:
            loaded = TauriConfig.load(self.project_dir)
        except ValueError as exc:
            issues.append(
                DoctorIssue(
                    check="tauri_target",
                    severity="error",
                    message=str(exc),
                    fix_hint="Fix [tool.vertebra.tauri] fields in pyproject.toml.",
                )
            )
            return None

        if loaded is None and not default_conf.exists():
            return None

        effective_cfg = loaded if loaded is not None else TauriConfig()
        try:
            dev_scheme, dev_host, dev_port = _extract_tauri_dev_origin(raw_section, build_config)
        except ValueError as exc:
            issues.append(
                DoctorIssue(
                    check="tauri_target",
                    severity="error",
                    message=str(exc),
                    fix_hint="Fix dev_scheme, dev_host, and dev_port in pyproject.toml.",
                )
            )
            return effective_cfg

        formatted_host = f"[{dev_host}]" if ":" in dev_host and not dev_host.startswith("[") else dev_host
        expected_origin = f"{dev_scheme}://{formatted_host}:{dev_port}"
        try:
            resolve_tauri_target(
                self.project_dir,
                effective_cfg,
                serve=True,
                scheme=dev_scheme,
                host=dev_host,
                port=dev_port,
                build_config=build_config,
            )
        except (FileNotFoundError, ValueError, OSError) as exc:
            issues.append(
                DoctorIssue(
                    check="tauri_target",
                    severity="error",
                    message=str(exc),
                    fix_hint=(
                        f"Ensure {effective_cfg.conf_path} defines a valid build.frontendDist "
                        "matching [tool.vertebra.tauri].frontend_dist and a concrete build.devUrl "
                        f"matching {expected_origin}."
                    ),
                )
            )
        return effective_cfg

    def _check_lockfile_runtime_alignment(
        self,
        frontend_root: Path,
        issues: list[DoctorIssue],
    ) -> None:
        """Detect conflicting JS lockfiles across workspace roots and verify the active runtime is installed."""
        detected: list[tuple[Path, str, PackageManager]] = []
        for directory in find_workspace_search_dirs(frontend_root):
            for filename, manager in LOCKFILE_PRIORITY:
                if (directory / filename).is_file():
                    detected.append((directory, filename, manager))
        if not detected:
            return

        if len(detected) > 1:
            names = ", ".join(
                _format_lockfile_label(directory, filename, frontend_root=frontend_root)
                for directory, filename, _ in detected
            )
            issues.append(
                DoctorIssue(
                    check="lockfile_runtime_alignment",
                    severity="warning",
                    message=f"Multiple JavaScript lockfiles found: {names}.",
                    fix_hint="Keep a single lockfile matching your intended package manager.",
                )
            )

        primary_dir, primary_file, primary_manager = detected[0]
        primary_label = _format_lockfile_label(primary_dir, primary_file, frontend_root=frontend_root)
        binaries = _MANAGER_BINARIES[primary_manager]
        if not any(shutil.which(binary) for binary in binaries):
            issues.append(
                DoctorIssue(
                    check="lockfile_runtime_alignment",
                    severity="error",
                    message=(
                        f"Lockfile {primary_label!r} expects runtime {primary_manager!r}, which was not found on PATH."
                    ),
                    fix_hint=f"Install {primary_manager} or remove {primary_label} if unused.",
                )
            )

    def _check_manifest_presence(
        self,
        build_config: BuildConfig,
        issues: list[DoctorIssue],
    ) -> None:
        """Verify that an existing frontend build output directory contains a manifest file."""
        out_dir = self.project_dir / build_config.outdir
        if not out_dir.is_dir():
            return

        has_manifest = any((out_dir.joinpath(*parts)).is_file() for parts in _EXPECTED_MANIFEST_PATHS)
        if not has_manifest:
            issues.append(
                DoctorIssue(
                    check="manifest_presence",
                    severity="warning",
                    message=(
                        f"Output directory {build_config.outdir!r} exists without a build manifest "
                        "(expected manifest.json or .vite/manifest.json)."
                    ),
                    fix_hint="Run 'vtb build' to generate production assets and a manifest.",
                )
            )

    def _check_protected_metadata_exposure(
        self,
        build_config: BuildConfig,
        frontend_root: Path,
        tauri_config: TauriConfig | None,
        issues: list[DoctorIssue],
    ) -> None:
        """Warn when internal metadata files appear inside static ``public/`` directories."""
        candidate_dirs: list[Path] = [frontend_root / "public"]
        project_public = self.project_dir / "public"
        if project_public not in candidate_dirs:
            candidate_dirs.append(project_public)
        if tauri_config is not None:
            try:
                extra_public = tauri_config.resolve_public_dir(self.project_dir, build_config)
            except ValueError as exc:
                issues.append(
                    DoctorIssue(
                        check="protected_metadata_exposure",
                        severity="warning",
                        message=f"Tauri public_dir was not scanned: {exc}",
                        fix_hint=(
                            "Set [tool.vertebra.tauri].public_dir to a dedicated directory inside the project "
                            "root, outside frontend_root/src and frontend_root/node_modules."
                        ),
                    )
                )
            else:
                if extra_public is not None and extra_public not in candidate_dirs:
                    candidate_dirs.append(extra_public)

        protected_names = list(_PROTECTED_METADATA_FILES)
        if tauri_config is not None:
            conf_name = Path(tauri_config.conf_path).name
            if conf_name and conf_name not in protected_names:
                protected_names.append(conf_name)

        seen: set[Path] = set()
        for pub_dir in candidate_dirs:
            if not pub_dir.is_dir():
                continue
            for protected_name in protected_names:
                for match in sorted(pub_dir.rglob(protected_name)):
                    if not match.is_file() or match in seen:
                        continue
                    seen.add(match)
                    rel_path = match.relative_to(self.project_dir).as_posix()
                    issues.append(
                        DoctorIssue(
                            check="protected_metadata_exposure",
                            severity="warning",
                            message=(
                                f"Protected metadata file {rel_path!r} is inside a public directory "
                                "and may be exposed over HTTP."
                            ),
                            fix_hint=f"Move {protected_name} outside public/ before deploying.",
                        )
                    )

    def _check_ssr_config(
        self,
        raw_section: dict[str, object],
        issues: list[DoctorIssue],
    ) -> None:
        """Check configured SSR bundle paths when SSR settings are declared in ``pyproject.toml``."""
        bundle_value, ssr_enabled = _extract_ssr_bundle_setting(raw_section)
        if bundle_value is not None:
            bundle_path = Path(bundle_value)
            if not bundle_path.is_absolute():
                bundle_path = self.project_dir / bundle_path
            if not bundle_path.is_file():
                issues.append(
                    DoctorIssue(
                        check="ssr_config",
                        severity="error",
                        message=f"Configured SSR bundle path does not exist: {bundle_value!r}.",
                        fix_hint="Build the SSR server bundle or update the SSR bundle path in pyproject.toml.",
                    )
                )
        elif ssr_enabled:
            issues.append(
                DoctorIssue(
                    check="ssr_config",
                    severity="warning",
                    message="SSR is enabled in pyproject.toml without a configured bundle path.",
                    fix_hint="Set bundle_path under [tool.vertebra.ssr] to your compiled SSR entry bundle.",
                )
            )

    def _check_codegen_output_freshness(
        self,
        build_config: BuildConfig,
        issues: list[DoctorIssue],
    ) -> None:
        """Warn when codegen is enabled but its generated output directory is missing or empty."""
        if not build_config.codegen:
            return

        codegen_dir = self.project_dir / build_config.codegen_output
        if not codegen_dir.is_dir() or not any(codegen_dir.iterdir()):
            issues.append(
                DoctorIssue(
                    check="codegen_output_freshness",
                    severity="warning",
                    message=(
                        f"Codegen is enabled, but generated output directory {build_config.codegen_output!r} "
                        "is missing or empty."
                    ),
                    fix_hint="Run 'vtb js generate-types' to emit generated TypeScript types and routes.",
                )
            )


@click.command("doctor")
@click.option(
    "--project-dir",
    type=click.Path(exists=True, file_okay=False, path_type=Path),
    default=None,
    help="Project directory to inspect (defaults to the current working directory).",
)
@app_options
@click.option(
    "--strict",
    is_flag=True,
    default=False,
    help="Treat warning-level findings as failures and exit non-zero.",
)
@click.option(
    "--json",
    "json_output",
    is_flag=True,
    default=False,
    help="Emit the diagnostic report as JSON.",
)
def doctor(ctx: click.Context, project_dir: Path | None, strict: bool, json_output: bool) -> None:
    """Run project, build, Tauri, SSR, and optional application MCP and chat bot diagnostics."""
    target_dir = project_dir if project_dir is not None else Path.cwd()
    frontend_report = FrontendDoctor(target_dir).run()
    issues = list(frontend_report.issues)

    if _app_option_provided(ctx):
        env = resolve_command_env(ctx)
        issues.extend(_collect_app_readiness_issues(env.app))

    error_count = sum(1 for item in issues if item.severity == "error")
    warning_count = sum(1 for item in issues if item.severity == "warning")
    info_count = sum(1 for item in issues if item.severity == "info")
    report = DoctorReport(
        project_dir=frontend_report.project_dir,
        ok=error_count == 0 and (not strict or warning_count == 0),
        error_count=error_count,
        warning_count=warning_count,
        info_count=info_count,
        issues=tuple(issues),
    )

    if json_output:
        click.echo(format_json(report))
    else:
        _render_doctor_report(report)

    if not report.ok:
        raise SystemExit(EXIT_USER_ERROR)


def _app_option_provided(ctx: click.Context) -> bool:
    """Return True when ``--app`` was supplied at command or root level."""
    if ctx.meta.get("_vertebra_cmd_app_path") is not None:
        return True
    root_ctx = ctx.find_root()
    return root_ctx.params.get("app_path") is not None


def _collect_app_readiness_issues(app: Any) -> list[DoctorIssue]:
    """Run MCP readiness and zero-network chat bot verification checks on a loaded application."""
    issues: list[DoctorIssue] = []
    ai_helpers = import_module("vertebra.cli.ai._helpers")
    mcp_target = ai_helpers.find_mcp_target(app)
    if mcp_target is not None:
        service, bindings = mcp_target
        validate_mcp_readiness = import_module("vertebra.agent.mcp.validator").validate_mcp_readiness
        mcp_report = validate_mcp_readiness(service, bindings=bindings)
        for finding in mcp_report.findings:
            message = f"{finding.subject}: {finding.message}" if finding.subject else finding.message
            issues.append(
                DoctorIssue(
                    check=f"mcp:{finding.code}",
                    severity=finding.severity,
                    message=message,
                    fix_hint=finding.hint or "Resolve this MCP readiness finding before deploying.",
                )
            )

    services = import_module("vertebra.agent.services").AgentServices.from_app(app)
    if services is not None and services.bots:
        if services.bot_router is None:
            issues.append(
                DoctorIssue(
                    check="bots:router",
                    severity="error",
                    message="Application exposes chat bots without a BotRouter.",
                    fix_hint="Configure AgentPlugin(AgentPluginConfig(bots=...)) so a BotRouter is registered.",
                )
            )
        else:
            statuses = run_async(ai_helpers.verify_bot_adapters(services.bots, services.bot_router, dry_run=True))
            issues.extend(
                DoctorIssue(
                    check=f"bots:{status.platform}",
                    severity="error",
                    message=f"{status.platform} ({status.webhook_path}): {status.detail}",
                    fix_hint=f"Fix the {status.platform} bot credentials, signing keys, or dependencies.",
                )
                for status in statuses
                if not status.ok
            )

    return issues


def _extract_tauri_dev_origin(
    raw_section: dict[str, object],
    build_config: BuildConfig,
) -> tuple[str, str, int]:
    """Extract expected ``(scheme, host, port)`` for Tauri ``devUrl`` validation from project config."""
    tauri_raw = raw_section.get("tauri")
    tauri_tbl: dict[str, object] = tauri_raw if isinstance(tauri_raw, dict) else {}

    def _pick_str(keys: tuple[str, ...], default: str) -> str:
        for table in (tauri_tbl, raw_section):
            for key in keys:
                if key in table:
                    value = table[key]
                    if not isinstance(value, str) or not value.strip():
                        msg = f"Tauri setting {key!r} must be a non-empty string"
                        raise ValueError(msg)
                    return value.strip()
        return default

    scheme = _pick_str(("dev_scheme", "dev-scheme"), "http").lower()
    host = _pick_str(("dev_host", "dev-host"), "127.0.0.1")

    port: int | None = None
    for key in ("dev_port", "dev-port"):
        if key in tauri_tbl:
            raw_port = tauri_tbl[key]
            if isinstance(raw_port, bool) or not isinstance(raw_port, int) or raw_port <= 0:
                msg = f"[tool.vertebra.tauri].{key} must be a positive integer"
                raise ValueError(msg)
            port = raw_port
            break
    if port is None:
        port = build_config.dev_port if build_config.dev_port is not None else 5173
    return scheme, host, port


def _format_lockfile_label(directory: Path, filename: str, *, frontend_root: Path) -> str:
    """Format a lockfile label relative to *frontend_root* when located in a workspace ancestor."""
    if directory == frontend_root:
        return filename
    return str(directory / filename)


def _extract_ssr_bundle_setting(raw_section: dict[str, object]) -> tuple[str | None, bool]:
    """Extract an optional SSR bundle path and enabled flag from ``[tool.vertebra]``."""
    for key in ("ssr_bundle", "ssr-bundle", "ssr_bundle_path", "ssr-bundle-path"):
        value = raw_section.get(key)
        if isinstance(value, str) and value.strip():
            return value.strip(), True

    ssr_raw = raw_section.get("ssr")
    if isinstance(ssr_raw, str) and ssr_raw.strip():
        return ssr_raw.strip(), True
    if isinstance(ssr_raw, bool):
        return None, ssr_raw
    if isinstance(ssr_raw, dict):
        enabled = bool(ssr_raw.get("enabled", True))
        for key in ("bundle_path", "bundle-path", "bundle", "entry"):
            candidate = ssr_raw.get(key)
            if isinstance(candidate, str) and candidate.strip():
                return candidate.strip(), enabled
        return None, enabled
    return None, False


def _render_doctor_report(report: DoctorReport) -> None:
    """Render a concise aligned report of ``FrontendDoctor`` findings."""
    if not report.issues:
        console.success(f"All checks passed for {report.project_dir}")
        return

    console.table(
        ["Severity", "Check", "Message", "Fix Hint"],
        [[issue.severity, issue.check, issue.message, issue.fix_hint] for issue in report.issues],
        title=f"Vertebra Doctor ({report.project_dir})",
    )

    if report.error_count > 0:
        console.error(f"Doctor found {report.error_count} error(s) and {report.warning_count} warning(s)")
    elif report.warning_count > 0:
        console.warning(f"Doctor found {report.warning_count} warning(s)")
    else:
        console.info(f"Doctor passed with {report.info_count} informational note(s)")
