"""Tauri desktop WebView SPA target resolution, validation, and static export."""

import ipaddress
from pathlib import Path
from urllib.parse import urlsplit

import msgspec

from vertebra.build.config import BuildConfig
from vertebra.build.spa import export_static_spa
from vertebra.utils.config_tools import read_pyproject_section
from vertebra.utils.serializers import decode_json, encode_json

__all__ = (
    "TAURI_TARGET_ENV",
    "TauriConfig",
    "TauriTargetPlan",
    "export_tauri_spa",
    "resolve_tauri_target",
    "validate_tauri_dev_url",
)

TAURI_TARGET_ENV: str = "VERTEBRA_TAURI_TARGET"
"""Environment variable exporting the serialized ``TauriTargetPlan`` JSON."""

_PROTECTED_TOP_LEVEL_DIRS: tuple[str, ...] = (
    "src",
    "python",
    "public",
    ".git",
    "node_modules",
    "dist",
    ".vertebra",
)
_VALID_SCHEMES: frozenset[str] = frozenset({"http", "https"})
_FORBIDDEN_DEV_URL_CHARS: str = "?#\\@"


class TauriConfig(msgspec.Struct, frozen=True, gc=False):
    """Tauri desktop build target configuration from ``[tool.vertebra.tauri]``."""

    conf_path: str = "src-tauri/tauri.conf.json"
    """Relative path to ``tauri.conf.json`` inside the project root."""

    frontend_dist: str = "native-dist"
    """Relative directory where the Tauri static SPA bundle is exported."""

    public_dir: str | None = None
    """Optional directory overriding ``public`` during Tauri exports.

    It resolves relative to ``frontend_root``, with a fallback to the project-prefixed path.
    """

    disable_service_worker: bool = True
    """Whether to emit ``disableServiceWorker: true`` in ``vertebra-config.js``."""

    @classmethod
    def load(cls, project_dir: Path | str) -> "TauriConfig | None":
        """Load ``[tool.vertebra.tauri]`` (or ``[tool.vtb.tauri]``) when declared in ``pyproject.toml``."""
        base = read_pyproject_section(start_path=project_dir)
        if not base or "tauri" not in base:
            return None
        raw = base["tauri"]
        if not isinstance(raw, dict):
            raise ValueError("[tool.vertebra.tauri] must be a TOML table")

        conf_path = raw.get("conf-path", raw.get("conf_path", "src-tauri/tauri.conf.json"))
        if not isinstance(conf_path, str) or not conf_path.strip():
            raise ValueError("[tool.vertebra.tauri].conf_path must be a non-empty string")

        frontend_dist = raw.get("frontend-dist", raw.get("frontend_dist", "native-dist"))
        if not isinstance(frontend_dist, str) or not frontend_dist.strip():
            raise ValueError("[tool.vertebra.tauri].frontend_dist must be a non-empty string")

        public_dir = raw.get("public-dir", raw.get("public_dir"))
        if public_dir is not None and (not isinstance(public_dir, str) or not public_dir.strip()):
            raise ValueError("[tool.vertebra.tauri].public_dir must be a non-empty string when set")

        disable_sw = raw.get("disable-service-worker", raw.get("disable_service_worker", True))
        if not isinstance(disable_sw, bool):
            raise ValueError("[tool.vertebra.tauri].disable_service_worker must be a boolean")

        return cls(
            conf_path=conf_path.strip(),
            frontend_dist=frontend_dist.strip(),
            public_dir=public_dir.strip() if isinstance(public_dir, str) else None,
            disable_service_worker=disable_sw,
        )

    def resolve_public_dir(self, project_dir: Path, build_config: BuildConfig) -> Path | None:
        """Resolve the configured public directory override frontend-first.

        Args:
            project_dir: Resolved project root directory.
            build_config: Build configuration that supplies ``frontend_root``.

        Returns:
            The resolved directory, or ``None`` when ``public_dir`` is unset.

        Raises:
            ValueError: If the path is invalid, escapes, traverses a symlink, contains ``frontend_root``,
                overlaps ``<frontend_root>/src`` or ``<frontend_root>/node_modules``, overlaps the Tauri
                configuration directory, or overlaps a protected top-level project directory such as
                ``src``, ``.git``, ``node_modules``, ``dist``, or ``.vertebra``. A directory inside
                ``frontend_root`` may sit below a protected directory that contains ``frontend_root``.
        """
        if self.public_dir is None:
            return None
        public_dir = build_config.resolve_frontend_path(project_dir, self.public_dir, field_name="public_dir")
        frontend_root = build_config.resolve_frontend_root(project_dir)
        if frontend_root.is_relative_to(public_dir) or any(
            _paths_overlap(public_dir, protected)
            for protected in (frontend_root / "src", frontend_root / "node_modules")
        ):
            msg = f"Tauri public_dir {self.public_dir!r} must name a dedicated directory outside frontend sources"
            raise ValueError(msg)
        inside_frontend = public_dir.is_relative_to(frontend_root)
        protected_dirs = [
            project_dir / name
            for name in _PROTECTED_TOP_LEVEL_DIRS
            if name != "public" and not (inside_frontend and frontend_root.is_relative_to(project_dir / name))
        ]
        protected_dirs.append((project_dir / self.conf_path).resolve().parent)
        for protected in protected_dirs:
            if _paths_overlap(public_dir, protected):
                msg = f"Tauri public_dir {self.public_dir!r} overlaps protected directory {protected}"
                raise ValueError(msg)
        return public_dir


class TauriTargetPlan(msgspec.Struct, frozen=True, gc=False):
    """Validated filesystem paths and runtime parameters for a Tauri target."""

    conf_path: Path
    """Resolved path to ``tauri.conf.json``."""

    frontend_dist: Path
    """Resolved output directory for the exported Tauri static SPA."""

    asset_base_url: str = "./"
    """Relative asset base URL required by the Tauri WebView."""

    disable_service_worker: bool = True
    """Whether service worker registration is disabled in ``vertebra-config.js``."""

    dev_url: str | None = None
    """Validated ``build.devUrl`` origin when resolving in serve mode."""

    public_dir: Path | None = None
    """Optional resolved public asset directory override."""

    def to_env_json(self) -> str:
        """Serialize this target plan to JSON suitable for ``VERTEBRA_TAURI_TARGET``."""
        return encode_json(
            {
                "confPath": str(self.conf_path),
                "frontendDist": str(self.frontend_dist),
                "assetBaseUrl": self.asset_base_url,
                "disableServiceWorker": self.disable_service_worker,
                "devUrl": self.dev_url,
                "publicDir": str(self.public_dir) if self.public_dir is not None else None,
            }
        )


def validate_tauri_dev_url(
    value: str,
    *,
    scheme: str = "http",
    host: str = "127.0.0.1",
    port: int = 5173,
) -> str:
    """Validate a Tauri ``build.devUrl`` against strict origin, host, port, and path constraints.

    Rejects unspecified bind addresses (``0.0.0.0``, ``::``), non-root paths, whitespace,
    control characters, query strings, fragments, backslashes, credentials (``@``), and
    scheme/host/port mismatches.

    Args:
        value: Raw ``build.devUrl`` string from ``tauri.conf.json``.
        scheme: Expected URL scheme (``"http"`` or ``"https"``).
        host: Expected concrete host or IP address.
        port: Expected TCP port number.

    Returns:
        Canonical normalized origin string ``<scheme>://<host>:<port>``.

    Raises:
        ValueError: If *value* violates any Tauri dev URL constraint.
    """
    if not value:
        raise ValueError("Tauri devUrl must be a non-empty URL string")
    if any(ch.isspace() or ord(ch) < 32 or ord(ch) == 127 for ch in value):
        raise ValueError("Tauri devUrl must not contain whitespace or control characters")
    if any(ch in value for ch in _FORBIDDEN_DEV_URL_CHARS):
        raise ValueError("Tauri devUrl must not contain query strings, fragments, backslashes, or credentials")

    expected_scheme = scheme.lower()
    if expected_scheme not in _VALID_SCHEMES:
        msg = f"Expected Tauri devUrl scheme must be http or https, got {scheme!r}"
        raise ValueError(msg)

    expected_host = _normalize_host(host)
    if _is_unspecified_host(expected_host):
        msg = f"Expected Tauri devUrl host must not be an unspecified address: {host!r}"
        raise ValueError(msg)

    try:
        parsed = urlsplit(value)
        parsed_port = parsed.port
    except ValueError as exc:
        raise ValueError(f"Invalid Tauri devUrl: {value!r}") from exc

    if parsed.username is not None or parsed.password is not None:
        raise ValueError("Tauri devUrl must not contain credentials")
    if parsed.scheme.lower() != expected_scheme:
        msg = f"Tauri devUrl scheme {parsed.scheme!r} does not match expected {expected_scheme!r}"
        raise ValueError(msg)
    if parsed.path not in ("", "/"):
        msg = f"Tauri devUrl must point to the root path, got {parsed.path!r}"
        raise ValueError(msg)

    actual_host = parsed.hostname
    if not actual_host:
        raise ValueError("Tauri devUrl must include a hostname")
    actual_host_norm = _normalize_host(actual_host)
    if _is_unspecified_host(actual_host_norm):
        msg = f"Tauri devUrl host must not be an unspecified address: {actual_host!r}"
        raise ValueError(msg)
    if not _hosts_match(actual_host_norm, expected_host):
        msg = f"Tauri devUrl host {actual_host!r} does not match expected {host!r}"
        raise ValueError(msg)

    effective_port = parsed_port if parsed_port is not None else (443 if expected_scheme == "https" else 80)
    if effective_port != port:
        msg = f"Tauri devUrl port {effective_port} does not match expected {port}"
        raise ValueError(msg)

    formatted_host = f"[{actual_host_norm}]" if ":" in actual_host_norm else actual_host_norm
    return f"{expected_scheme}://{formatted_host}:{port}"


def resolve_tauri_target(
    project_dir: Path,
    tauri_config: TauriConfig | None = None,
    *,
    serve: bool = False,
    scheme: str = "http",
    host: str = "127.0.0.1",
    port: int = 5173,
    build_config: BuildConfig | None = None,
) -> TauriTargetPlan:
    """Validate and resolve a Tauri project target against ``tauri.conf.json`` and safety guards.

    Args:
        project_dir: Project root directory.
        tauri_config: Optional explicit ``TauriConfig`` (loaded from ``pyproject.toml`` when omitted).
        serve: When True, also validate ``build.devUrl`` against *scheme*, *host*, and *port*.
        scheme: Expected dev server scheme when *serve* is True.
        host: Expected dev server host when *serve* is True.
        port: Expected dev server port when *serve* is True.
        build_config: Optional explicit ``BuildConfig`` (loaded from ``pyproject.toml`` when omitted).

    Returns:
        Validated ``TauriTargetPlan``.

    Raises:
        FileNotFoundError: If ``tauri.conf.json`` does not exist.
        ValueError: If any path uses symlinks, escapes the project, overlaps protected directories,
            or disagrees with ``tauri.conf.json``.
    """
    root = project_dir.resolve()
    cfg = tauri_config if tauri_config is not None else (TauriConfig.load(root) or TauriConfig())
    bcfg = build_config if build_config is not None else BuildConfig.load(root)
    frontend_root = bcfg.resolve_frontend_root(root)

    conf_path = _resolve_project_subpath(root, cfg.conf_path, label="conf_path")
    if not conf_path.is_file():
        msg = f"Tauri configuration file not found: {conf_path}"
        raise FileNotFoundError(msg)

    frontend_dist = _resolve_project_subpath(root, cfg.frontend_dist, label="frontend_dist")
    if frontend_dist.exists() and not frontend_dist.is_dir():
        msg = f"Tauri frontend_dist must be a directory: {frontend_dist}"
        raise ValueError(msg)

    public_dir = cfg.resolve_public_dir(root, bcfg)

    protected_paths: list[Path] = [
        *(root / name for name in _PROTECTED_TOP_LEVEL_DIRS),
        conf_path.parent,
    ]
    if frontend_root != root:
        if frontend_dist == frontend_root:
            msg = (
                f"Tauri frontend_dist {frontend_dist} must not equal frontend_root {frontend_root}. "
                "Use a dedicated output directory such as 'native-dist'."
            )
            raise ValueError(msg)
        protected_paths.extend(
            (
                frontend_root / "src",
                frontend_root / "public",
                frontend_root / "node_modules",
            )
        )
    if public_dir is not None:
        protected_paths.append(public_dir)

    for protected in protected_paths:
        if _paths_overlap(frontend_dist, protected):
            msg = (
                f"Tauri frontend_dist {frontend_dist} overlaps protected directory {protected}. "
                "Use a dedicated output directory such as 'native-dist'."
            )
            raise ValueError(msg)

    raw_conf = decode_json(conf_path.read_text(encoding="utf-8"))
    if not isinstance(raw_conf, dict):
        raise ValueError("tauri.conf.json must contain a JSON object")

    build_section = raw_conf.get("build")
    if not isinstance(build_section, dict):
        raise ValueError("tauri.conf.json must define a 'build' object")

    raw_frontend_dist = build_section.get("frontendDist")
    if not isinstance(raw_frontend_dist, str) or not raw_frontend_dist.strip():
        raise ValueError("tauri.conf.json build.frontendDist must be a non-empty path string")

    conf_dist_raw = conf_path.parent / raw_frontend_dist.strip()
    _reject_symlinks_on_relative_path(conf_path.parent, Path(raw_frontend_dist.strip()), label="build.frontendDist")
    conf_dist_resolved = conf_dist_raw.resolve()
    if not conf_dist_resolved.is_relative_to(root) or conf_dist_resolved == root:
        msg = f"tauri.conf.json build.frontendDist escapes project root: {raw_frontend_dist!r}"
        raise ValueError(msg)
    if conf_dist_resolved != frontend_dist:
        msg = (
            f"tauri.conf.json build.frontendDist resolves to {conf_dist_resolved}, "
            f"which does not match configured frontend_dist {frontend_dist}"
        )
        raise ValueError(msg)

    validated_dev_url: str | None = None
    if serve:
        raw_dev_url = build_section.get("devUrl")
        if not isinstance(raw_dev_url, str) or not raw_dev_url.strip():
            raise ValueError("tauri.conf.json build.devUrl is required when serving a Tauri target")
        validated_dev_url = validate_tauri_dev_url(raw_dev_url, scheme=scheme, host=host, port=port)

    return TauriTargetPlan(
        conf_path=conf_path,
        frontend_dist=frontend_dist,
        asset_base_url="./",
        disable_service_worker=cfg.disable_service_worker,
        dev_url=validated_dev_url,
        public_dir=public_dir,
    )


def export_tauri_spa(
    project_dir: Path,
    build_config: BuildConfig | None = None,
    *,
    tauri_config: TauriConfig | None = None,
    entry: str | None = None,
    api_base_url: str | None = None,
    development: bool = False,
    sdk_client: Path | None = None,
) -> TauriTargetPlan:
    """Validate the Tauri target and export a relative-asset static SPA into ``frontend_dist``."""
    root = project_dir.resolve()
    bcfg = build_config if build_config is not None else BuildConfig.load(root)
    tcfg = tauri_config if tauri_config is not None else (TauriConfig.load(root) or TauriConfig())
    plan = resolve_tauri_target(root, tcfg, serve=False, build_config=bcfg)

    rel_outdir = plan.frontend_dist.relative_to(root).as_posix()
    target_build_config = msgspec.structs.replace(bcfg, outdir=rel_outdir)
    export_static_spa(
        root,
        target_build_config,
        entry=entry,
        api_base_url=api_base_url,
        asset_base_url="./",
        development=development,
        sdk_client=sdk_client,
        disable_service_worker=tcfg.disable_service_worker,
        public_dir=plan.public_dir,
    )
    return plan


def _normalize_host(raw_host: str) -> str:
    """Normalize a hostname or bracketed IPv6 literal."""
    cleaned = raw_host.strip().lower()
    if cleaned.startswith("[") and cleaned.endswith("]"):
        cleaned = cleaned[1:-1]
    return cleaned


def _is_loopback_ip(host: str) -> bool:
    """Return True when *host* parses as a loopback IPv4 or IPv6 literal such as ``127.0.0.1`` or ``::1``."""
    try:
        return ipaddress.ip_address(host).is_loopback
    except ValueError:
        return False


def _hosts_match(actual: str, expected: str) -> bool:
    """Return True when normalized hosts are equal or pair ``localhost`` with a loopback IP address."""
    if actual == expected:
        return True
    if actual == "localhost" and _is_loopback_ip(expected):
        return True
    return expected == "localhost" and _is_loopback_ip(actual)


def _is_unspecified_host(host: str) -> bool:
    """Return True when *host* is an unspecified IPv4/IPv6 bind address such as 0.0.0.0 or ::."""
    if host in {"0.0.0.0", "::", "::0"}:
        return True
    try:
        return ipaddress.ip_address(host).is_unspecified
    except ValueError:
        return False


def _resolve_project_subpath(root: Path, raw_path: str, *, label: str) -> Path:
    """Resolve a non-empty relative path inside *root*, rejecting symlinks and escapes."""
    cleaned = raw_path.strip()
    if not cleaned:
        msg = f"Tauri {label} must not be empty"
        raise ValueError(msg)
    rel = Path(cleaned)
    if rel.is_absolute():
        msg = f"Tauri {label} must be relative to the project root: {raw_path!r}"
        raise ValueError(msg)
    _reject_symlinks_on_relative_path(root, rel, label=label)
    resolved = (root / rel).resolve()
    if resolved == root or not resolved.is_relative_to(root):
        msg = f"Tauri {label} escapes the project root: {raw_path!r}"
        raise ValueError(msg)
    return resolved


def _reject_symlinks_on_relative_path(base: Path, rel: Path, *, label: str) -> None:
    """Walk each component of *rel* from *base* and reject any symlink encountered."""
    cursor = base
    for part in rel.parts:
        if part in ("", "."):
            continue
        cursor = cursor / part
        if cursor.is_symlink():
            msg = f"Tauri {label} must not traverse or target a symbolic link: {cursor}"
            raise ValueError(msg)


def _paths_overlap(first: Path, second: Path) -> bool:
    """Return True if *first* and *second* are identical or one is an ancestor of the other."""
    return first == second or first.is_relative_to(second) or second.is_relative_to(first)
