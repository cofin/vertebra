"""Tests for Tauri SPA target validation/export, lockfile-aware executor, and Vite lifecycle improvements."""

import re
import shutil
import sys
import time
from pathlib import Path
from unittest.mock import patch

import pytest

from vertebra.build import (
    LOCKFILE_PRIORITY,
    TAURI_TARGET_ENV,
    BuildConfig,
    TauriConfig,
    TauriTargetPlan,
    build_exec_argv,
    build_vite_argv,
    detect_package_manager,
    export_tauri_spa,
    resolve_local_bin,
    resolve_tauri_target,
    validate_tauri_dev_url,
)
from vertebra.build._vite import DevServerProcess
from vertebra.utils.serializers import decode_json, encode_json


def _write_tauri_project(
    project: Path,
    *,
    frontend_dist_in_conf: str = "../native-dist",
    dev_url: str | None = "http://127.0.0.1:5173",
    toml_extra: str = "",
) -> None:
    (project / "src").mkdir(exist_ok=True)
    (project / "src" / "main.ts").write_text('document.body.dataset.app = "tauri";\n', encoding="utf-8")
    (project / "src-tauri").mkdir(exist_ok=True)
    build_obj: dict[str, str] = {"frontendDist": frontend_dist_in_conf}
    if dev_url is not None:
        build_obj["devUrl"] = dev_url
    (project / "src-tauri" / "tauri.conf.json").write_text(
        encode_json({"productName": "VertebraDesktop", "build": build_obj}),
        encoding="utf-8",
    )
    (project / "pyproject.toml").write_text(
        f'[tool.vertebra]\nentry = "src/main.ts"\n\n[tool.vertebra.tauri]\n{toml_extra}\n',
        encoding="utf-8",
    )


def test_tauri_config_load_absent_and_present(tmp_path: Path) -> None:
    """Verify TauriConfig.load returns None when omitted and parses kebab/snake fields when present."""
    (tmp_path / "pyproject.toml").write_text('[tool.vertebra]\nentry = "src/main.ts"\n', encoding="utf-8")
    assert TauriConfig.load(tmp_path) is None

    (tmp_path / "pyproject.toml").write_text(
        """\
[tool.vertebra.tauri]
conf-path = "desktop/tauri.conf.json"
frontend-dist = "desktop-dist"
public-dir = "desktop-public"
disable-service-worker = false
""",
        encoding="utf-8",
    )
    loaded = TauriConfig.load(tmp_path)
    assert loaded == TauriConfig(
        conf_path="desktop/tauri.conf.json",
        frontend_dist="desktop-dist",
        public_dir="desktop-public",
        disable_service_worker=False,
    )


def test_validate_tauri_dev_url_accepts_valid_and_rejects_unsafe_urls() -> None:
    """Verify validate_tauri_dev_url enforces scheme, host, port, root path, and concrete bind IP."""
    assert validate_tauri_dev_url("http://127.0.0.1:5173") == "http://127.0.0.1:5173"
    assert validate_tauri_dev_url("http://127.0.0.1:5173/") == "http://127.0.0.1:5173"
    assert validate_tauri_dev_url("https://[::1]:8443", scheme="https", host="::1", port=8443) == "https://[::1]:8443"

    for bad_url, kwargs in (
        ("http://0.0.0.0:5173", {"host": "0.0.0.0"}),
        ("http://[::]:5173", {"host": "::"}),
        ("http://127.0.0.1:5173/app", {}),
        ("http://127.0.0.1:5173?foo=bar", {}),
        ("http://127.0.0.1:5173#hash", {}),
        ("http://user@127.0.0.1:5173", {}),
        ("http://127.0.0.1:5173\\evil", {}),
        (" http://127.0.0.1:5173", {}),
        ("https://127.0.0.1:5173", {"scheme": "http"}),
        ("http://localhost:5173", {"host": "127.0.0.1"}),
        ("http://127.0.0.1:3000", {"port": 5173}),
    ):
        with pytest.raises(ValueError):
            validate_tauri_dev_url(bad_url, **kwargs)


def test_resolve_tauri_target_validates_paths_overlaps_symlinks_and_conf(tmp_path: Path) -> None:
    """Verify resolve_tauri_target validates tauri.conf.json, rejects overlaps/symlinks/escapes, and serializes env JSON."""
    _write_tauri_project(tmp_path)
    plan = resolve_tauri_target(tmp_path, serve=True, port=5173)
    assert isinstance(plan, TauriTargetPlan)
    assert TAURI_TARGET_ENV == "VERTEBRA_TAURI_TARGET"
    assert plan.frontend_dist == (tmp_path / "native-dist").resolve()
    assert plan.dev_url == "http://127.0.0.1:5173"
    env_payload = decode_json(plan.to_env_json())
    assert env_payload["frontendDist"] == str(plan.frontend_dist)
    assert env_payload["assetBaseUrl"] == "./"
    assert env_payload["disableServiceWorker"] is True
    assert env_payload["devUrl"] == "http://127.0.0.1:5173"

    for protected in ("src", "public", ".git", "node_modules", "dist", "src-tauri"):
        with pytest.raises(ValueError, match="overlaps protected directory"):
            resolve_tauri_target(tmp_path, TauriConfig(frontend_dist=protected))

    with pytest.raises(ValueError, match="escapes the project root"):
        resolve_tauri_target(tmp_path, TauriConfig(frontend_dist="../escape-dist"))

    real_dir = tmp_path / "real-target"
    real_dir.mkdir()
    link_dir = tmp_path / "link-dist"
    link_dir.symlink_to(real_dir, target_is_directory=True)
    with pytest.raises(ValueError, match="symbolic link"):
        resolve_tauri_target(tmp_path, TauriConfig(frontend_dist="link-dist"))

    mismatch_project = tmp_path / "mismatch"
    mismatch_project.mkdir()
    _write_tauri_project(mismatch_project, frontend_dist_in_conf="../other-dist")
    with pytest.raises(ValueError, match="does not match configured frontend_dist"):
        resolve_tauri_target(mismatch_project)


@pytest.mark.skipif(shutil.which("bun") is None, reason="Static SPA export uses Bun's browser bundler")
def test_export_tauri_spa_writes_relative_assets_and_disables_service_worker(tmp_path: Path) -> None:
    """Verify export_tauri_spa delegates to export_static_spa with ./ asset base and disableServiceWorker flag."""
    _write_tauri_project(tmp_path)
    plan = export_tauri_spa(tmp_path, development=True)
    assert (plan.frontend_dist / "index.html").is_file()
    index_html = (plan.frontend_dist / "index.html").read_text(encoding="utf-8")
    assert 'src="./vertebra-config.js"' in index_html
    runtime_js = (plan.frontend_dist / "vertebra-config.js").read_text(encoding="utf-8")
    assert '"disableServiceWorker":true' in runtime_js


def test_executor_detects_lockfiles_local_bin_and_builds_argv(tmp_path: Path) -> None:
    """Verify lockfile priority, local node_modules/.bin precedence, and manager-specific exec argv."""
    assert LOCKFILE_PRIORITY[0] == ("bun.lock", "bun")

    for lockfile, expected_manager, which_bin, expected_prefix in (
        ("bun.lock", "bun", "bunx", ["/bin/bunx"]),
        ("pnpm-lock.yaml", "pnpm", "pnpm", ["/bin/pnpm", "exec"]),
        ("yarn.lock", "yarn", "yarn", ["/bin/yarn", "exec"]),
        ("deno.lock", "deno", "deno", ["/bin/deno", "run", "-A"]),
        ("package-lock.json", "npm", "npx", ["/bin/npx"]),
    ):
        proj = tmp_path / expected_manager
        proj.mkdir()
        (proj / lockfile).write_text("", encoding="utf-8")
        assert detect_package_manager(proj) == expected_manager
        with patch("shutil.which", side_effect=lambda name, b=which_bin: f"/bin/{b}" if name == b else None):
            assert build_exec_argv(["vite", "build"], project_dir=proj) == [*expected_prefix, "vite", "build"]
            assert build_vite_argv("build", project_dir=proj) == [*expected_prefix, "vite", "build"]

    local_proj = tmp_path / "local-bin"
    bin_dir = local_proj / "node_modules" / ".bin"
    bin_dir.mkdir(parents=True)
    local_vite = bin_dir / "vite"
    local_vite.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
    local_vite.chmod(0o755)
    (local_proj / "pnpm-lock.yaml").write_text("", encoding="utf-8")

    assert resolve_local_bin(local_proj, "vite") == local_vite
    assert build_exec_argv(["vite", "--version"], project_dir=local_proj) == [str(local_vite), "--version"]
    assert build_vite_argv("--port", "5173", project_dir=local_proj) == [str(local_vite), "--port", "5173"]


def test_vite_dev_server_stderr_ring_buffer_and_stdin_eof_shutdown(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify DevServerProcess bounds stderr to 100 lines and stops cooperatively on stdin EOF."""
    ready_marker = tmp_path / "ready.txt"
    eof_marker = tmp_path / "eof-clean.txt"
    fake_vite = tmp_path / "node_modules" / ".bin" / "vite"
    fake_vite.parent.mkdir(parents=True)
    fake_vite.write_text(
        f"#!{sys.executable}\n"
        "import sys\n"
        "for i in range(140):\n"
        "    sys.stderr.write(f'stderr-line-{i}\\n')\n"
        "sys.stderr.flush()\n"
        f"open({str(ready_marker)!r}, 'w', encoding='utf-8').write('ready')\n"
        "sys.stdin.read()\n"
        f"open({str(eof_marker)!r}, 'w', encoding='utf-8').write('eof')\n",
        encoding="utf-8",
    )
    fake_vite.chmod(0o755)

    def _wait_marker(_self: DevServerProcess, timeout: float = 5.0) -> bool:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if ready_marker.is_file():
                return True
            time.sleep(0.02)
        return False

    monkeypatch.setattr(DevServerProcess, "_wait_for_ready", _wait_marker)

    def _running(proc: DevServerProcess) -> bool:
        return proc.is_running

    dev_server = DevServerProcess(tmp_path, 5173)
    dev_server.start()
    assert _running(dev_server) is True
    dev_server.stop()
    assert _running(dev_server) is False
    assert eof_marker.is_file()
    assert eof_marker.read_text(encoding="utf-8") == "eof"
    assert len(dev_server.stderr_lines) == 100
    assert dev_server.stderr_lines[0] == "stderr-line-40"
    assert dev_server.stderr_lines[-1] == "stderr-line-139"


@pytest.mark.parametrize(
    ("frontend_dist", "error_match"),
    [
        ("frontend", "must not equal frontend_root"),
        ("frontend/src", "overlaps protected directory"),
        ("frontend/public", "overlaps protected directory"),
        ("frontend/node_modules", "overlaps protected directory"),
    ],
)
def test_resolve_tauri_target_protects_frontend_root_directories(
    tmp_path: Path,
    frontend_dist: str,
    error_match: str,
) -> None:
    """resolve_tauri_target protects frontend_root and its src, public, and node_modules directories."""
    (tmp_path / "frontend" / "src").mkdir(parents=True)
    (tmp_path / "frontend" / "src" / "main.ts").write_text("export const ok = true;\n", encoding="utf-8")
    (tmp_path / "src-tauri").mkdir()
    (tmp_path / "src-tauri" / "tauri.conf.json").write_text(
        encode_json({"productName": "VertebraDesktop", "build": {"frontendDist": f"../{frontend_dist}"}}),
        encoding="utf-8",
    )
    (tmp_path / "pyproject.toml").write_text(
        '[tool.vertebra]\nfrontend_root = "frontend"\nentry = "src/main.ts"\n',
        encoding="utf-8",
    )

    with pytest.raises(ValueError, match=error_match):
        resolve_tauri_target(tmp_path, TauriConfig(frontend_dist=frontend_dist))


def test_resolve_tauri_target_allows_dedicated_subdir_inside_frontend_root(tmp_path: Path) -> None:
    """resolve_tauri_target allows frontend/native-dist when it does not collide with protected subdirs."""
    (tmp_path / "frontend" / "src").mkdir(parents=True)
    (tmp_path / "src-tauri").mkdir()
    (tmp_path / "src-tauri" / "tauri.conf.json").write_text(
        encode_json({"productName": "VertebraDesktop", "build": {"frontendDist": "../frontend/native-dist"}}),
        encoding="utf-8",
    )
    (tmp_path / "pyproject.toml").write_text(
        '[tool.vertebra]\nfrontend_root = "frontend"\nentry = "src/main.ts"\n',
        encoding="utf-8",
    )

    plan = resolve_tauri_target(
        tmp_path,
        TauriConfig(frontend_dist="frontend/native-dist"),
        build_config=BuildConfig(frontend_root="frontend", entry="src/main.ts"),
    )
    assert plan.frontend_dist == (tmp_path / "frontend" / "native-dist").resolve()


@pytest.mark.skipif(shutil.which("bun") is None, reason="Static SPA export uses Bun's browser bundler")
def test_export_tauri_spa_with_frontend_root_exports_sources_and_public(tmp_path: Path) -> None:
    """export_tauri_spa resolves frontend_root entries, public assets, and HTML metadata into project native-dist."""
    fe_root = tmp_path / "frontend"
    (fe_root / "src").mkdir(parents=True)
    (fe_root / "public").mkdir(parents=True)
    (fe_root / "src" / "main.ts").write_text('document.body.dataset.app = "tauri-fe";\n', encoding="utf-8")
    (fe_root / "public" / "desktop-marker.txt").write_text("from-frontend-public\n", encoding="utf-8")
    (tmp_path / "src-tauri").mkdir()
    (tmp_path / "src-tauri" / "tauri.conf.json").write_text(
        encode_json({"productName": "VertebraDesktop", "build": {"frontendDist": "../native-dist"}}),
        encoding="utf-8",
    )
    (tmp_path / "pyproject.toml").write_text(
        "[tool.vertebra]\n"
        'frontend_root = "frontend"\n'
        'entry = "src/main.ts"\n'
        'title = "Desktop App"\n'
        'root_id = "desktop-root"\n\n'
        "[tool.vertebra.tauri]\n",
        encoding="utf-8",
    )

    plan = export_tauri_spa(tmp_path, development=True)
    assert plan.frontend_dist == (tmp_path / "native-dist").resolve()
    assert (plan.frontend_dist / "index.html").is_file()
    index_html = (plan.frontend_dist / "index.html").read_text(encoding="utf-8")
    assert "<title>Desktop App</title>" in index_html
    assert 'id="desktop-root"' in index_html
    assert (plan.frontend_dist / "desktop-marker.txt").read_text(encoding="utf-8") == "from-frontend-public\n"


@pytest.mark.skipif(shutil.which("bun") is None, reason="Static SPA export uses Bun's browser bundler")
def test_export_tauri_spa_vite_template_uses_relative_bundle_tags(tmp_path: Path) -> None:
    """A Vite index.html template exports relative bundle tags for Tauri without the entry source script."""
    fe_root = tmp_path / "frontend"
    (fe_root / "src").mkdir(parents=True)
    (fe_root / "src" / "main.ts").write_text('document.body.dataset.app = "tauri-vite";\n', encoding="utf-8")
    (fe_root / "index.html").write_text(
        "<!doctype html>\n<html>\n  <head>\n    <title>Desktop</title>\n  </head>\n  <body>\n"
        '    <div id="app"></div>\n    <script type="module" src="/src/main.ts"></script>\n  </body>\n</html>\n',
        encoding="utf-8",
    )
    (tmp_path / "src-tauri").mkdir()
    (tmp_path / "src-tauri" / "tauri.conf.json").write_text(
        encode_json({"productName": "VertebraDesktop", "build": {"frontendDist": "../native-dist"}}),
        encoding="utf-8",
    )
    (tmp_path / "pyproject.toml").write_text(
        "[tool.vertebra]\n"
        'frontend_root = "frontend"\n'
        'entry = "src/main.ts"\n'
        'html_template = "index.html"\n'
        "precompress = false\n\n"
        "[tool.vertebra.tauri]\n",
        encoding="utf-8",
    )

    plan = export_tauri_spa(tmp_path)

    index_html = (plan.frontend_dist / "index.html").read_text(encoding="utf-8")
    assert '<script src="./vertebra-config.js"></script>' in index_html
    assert re.search(r'<script type="module" src="\./main-[a-z0-9]{8}\.js" integrity="sha384-', index_html)
    assert "src/main.ts" not in index_html


@pytest.mark.skipif(shutil.which("bun") is None, reason="Static SPA export uses Bun's browser bundler")
def test_export_tauri_spa_emits_worker_bundle_with_manifest_target(tmp_path: Path) -> None:
    """A Tauri export emits worker bundles with SRI and a worker target, kept out of index.html."""
    _write_tauri_project(tmp_path)
    (tmp_path / "pyproject.toml").write_text(
        '[tool.vertebra]\nentry = "src/main.ts"\nprecompress = false\n\n'
        '[[tool.vertebra.entries]]\nsrc = "src/geo.worker.ts"\ntarget = "worker"\noutput = "workers/geo.js"\n\n'
        "[tool.vertebra.tauri]\n",
        encoding="utf-8",
    )
    (tmp_path / "src" / "geo.worker.ts").write_text("self.onmessage = () => self.postMessage('geo');\n")
    (tmp_path / "src" / "main.ts").write_text(
        'globalThis.__W__ = new Worker(new URL("./geo.worker.ts", import.meta.url), { type: "module" });\n',
        encoding="utf-8",
    )

    plan = export_tauri_spa(tmp_path)

    assert (plan.frontend_dist / "workers" / "geo.js").is_file()
    manifest = decode_json((plan.frontend_dist / "manifest.json").read_bytes())
    assert manifest["workers/geo.js"]["target"] == "worker"
    assert manifest["workers/geo.js"]["integrity"].startswith("sha384-")
    assert "geo" not in (plan.frontend_dist / "index.html").read_text(encoding="utf-8")
    main_code = next(plan.frontend_dist.glob("main-*.js")).read_text(encoding="utf-8")
    assert re.search(r'new URL\("\./workers/geo\.js",\s*import\.meta\.url\)', main_code)


def _write_polyglot_tauri_project(project: Path, public_dir: str) -> None:
    (project / "src" / "js" / "src").mkdir(parents=True)
    (project / "src" / "js" / "src" / "main.ts").write_text('document.body.dataset.app = "polyglot";\n')
    (project / "src-tauri").mkdir()
    (project / "src-tauri" / "tauri.conf.json").write_text(
        encode_json({"productName": "VertebraDesktop", "build": {"frontendDist": "../native-dist"}}),
        encoding="utf-8",
    )
    (project / "pyproject.toml").write_text(
        "[tool.vertebra]\n"
        'frontend_root = "src/js"\n'
        'entry = "src/main.ts"\n'
        "precompress = false\n\n"
        "[tool.vertebra.tauri]\n"
        f'public_dir = "{public_dir}"\n',
        encoding="utf-8",
    )


@pytest.mark.parametrize(
    ("public_dir", "existing", "expected"),
    [
        ("public-desktop", ("src/js/public-desktop",), "src/js/public-desktop"),
        ("src/js/public-desktop", ("src/js/public-desktop",), "src/js/public-desktop"),
        ("public-desktop", ("src/js/public-desktop", "public-desktop"), "src/js/public-desktop"),
        ("public-desktop", ("public-desktop",), "public-desktop"),
    ],
)
def test_resolve_tauri_target_resolves_public_dir_frontend_first_with_project_fallback(
    tmp_path: Path,
    public_dir: str,
    existing: tuple[str, ...],
    expected: str,
) -> None:
    """The Tauri public_dir resolves under frontend_root first and falls back to the project-prefixed path."""
    _write_polyglot_tauri_project(tmp_path, public_dir)
    for directory in existing:
        (tmp_path / directory).mkdir(parents=True)

    plan = resolve_tauri_target(tmp_path)

    assert plan.public_dir == (tmp_path / expected).resolve()


@pytest.mark.parametrize(
    ("public_dir", "match"),
    [
        (".", None),
        ("src/js", "dedicated directory outside frontend sources"),
        ("src", "dedicated directory outside frontend sources"),
        ("assets/../desktop", None),
        ("../outside", None),
        ("linked/desktop", "symbolic link"),
        ("src/py", "overlaps protected directory"),
        (".git", "overlaps protected directory"),
        ("src-tauri", "overlaps protected directory"),
        (".vertebra", "overlaps protected directory"),
        ("node_modules", "overlaps protected directory"),
    ],
)
def test_resolve_tauri_target_rejects_public_dir_naming_roots_or_escaping(
    tmp_path: Path,
    public_dir: str,
    match: str | None,
) -> None:
    """The Tauri public_dir rejects roots, frontend sources, protected project directories, escapes, and symlinks."""
    _write_polyglot_tauri_project(tmp_path, public_dir)
    (tmp_path / "src" / "js" / "src" / "nested").mkdir()
    (tmp_path / "assets").mkdir()
    (tmp_path / "desktop").mkdir()
    real = tmp_path / "real"
    (real / "desktop").mkdir(parents=True)
    (tmp_path / "src" / "js" / "linked").symlink_to(real, target_is_directory=True)
    for protected in ("src/py", ".git", ".vertebra", "node_modules"):
        (tmp_path / protected).mkdir()

    with pytest.raises(ValueError, match=match):
        resolve_tauri_target(tmp_path)


def test_resolve_public_dir_rejects_project_ancestor_of_frontend_root(tmp_path: Path) -> None:
    """A public_dir that resolves to an ancestor of frontend_root is rejected."""
    _write_polyglot_tauri_project(tmp_path, "src")
    shutil.rmtree(tmp_path / "src" / "js" / "src")
    config = BuildConfig.load(tmp_path)

    with pytest.raises(ValueError, match="'src' must name a dedicated directory"):
        TauriConfig(public_dir="src").resolve_public_dir(tmp_path.resolve(), config)
    assert TauriConfig().resolve_public_dir(tmp_path.resolve(), config) is None


@pytest.mark.skipif(shutil.which("bun") is None, reason="Static SPA export uses Bun's browser bundler")
def test_export_tauri_spa_polyglot_src_js_layout_resolves_packages_and_public_dir(tmp_path: Path) -> None:
    """A src/py plus src/js Tauri export resolves frontend packages for project-root sources and the public_dir."""
    _write_polyglot_tauri_project(tmp_path, "public-desktop")
    (tmp_path / "src" / "py" / "app").mkdir(parents=True)
    (tmp_path / "src" / "py" / "app" / "__init__.py").write_text("")
    pkg = tmp_path / "src" / "js" / "node_modules" / "pkg"
    pkg.mkdir(parents=True)
    (pkg / "package.json").write_text('{"name":"pkg","type":"module","main":"index.js"}\n', encoding="utf-8")
    (pkg / "index.js").write_text('export const label = "from-polyglot-tauri-pkg";\n', encoding="utf-8")
    generated = tmp_path / ".vertebra" / "generated"
    generated.mkdir(parents=True)
    (generated / "schemas.ts").write_text('export { label } from "pkg";\n', encoding="utf-8")
    (tmp_path / "src" / "js" / "src" / "main.ts").write_text(
        'import { label } from "../../../.vertebra/generated/schemas.ts";\ndocument.body.dataset.label = label;\n',
        encoding="utf-8",
    )
    (tmp_path / "src" / "js" / "public-desktop").mkdir()
    (tmp_path / "src" / "js" / "public-desktop" / "marker.txt").write_text("desktop-marker\n", encoding="utf-8")

    plan = export_tauri_spa(tmp_path)

    assert plan.frontend_dist == (tmp_path / "native-dist").resolve()
    assert (plan.frontend_dist / "marker.txt").read_text(encoding="utf-8") == "desktop-marker\n"
    entry_bundle = next(plan.frontend_dist.glob("main-*.js")).read_text(encoding="utf-8")
    assert "from-polyglot-tauri-pkg" in entry_bundle


@pytest.mark.parametrize(
    ("lockfile", "expected_manager", "which_bin", "expected_prefix"),
    [
        ("pnpm-lock.yaml", "pnpm", "pnpm", ["/bin/pnpm", "exec"]),
        ("bun.lock", "bun", "bunx", ["/bin/bunx"]),
        ("yarn.lock", "yarn", "yarn", ["/bin/yarn", "exec"]),
    ],
)
@pytest.mark.parametrize("pass_frontend_root_directly", [False, True])
def test_executor_resolves_frontend_root_lockfiles_and_local_bins_idempotently(
    tmp_path: Path,
    lockfile: str,
    expected_manager: str,
    which_bin: str,
    expected_prefix: list[str],
    pass_frontend_root_directly: bool,
) -> None:
    """Executor helpers detect lockfiles and node_modules/.bin under frontend_root idempotently."""
    fe_root = tmp_path / "frontend"
    fe_root.mkdir()
    (tmp_path / "pyproject.toml").write_text('[tool.vertebra]\nfrontend_root = "frontend"\n', encoding="utf-8")
    (fe_root / lockfile).write_text("", encoding="utf-8")

    target_dir = fe_root if pass_frontend_root_directly else tmp_path
    assert detect_package_manager(target_dir) == expected_manager
    with patch("shutil.which", side_effect=lambda name, b=which_bin: f"/bin/{b}" if name == b else None):
        assert build_exec_argv(["vite", "build"], project_dir=target_dir) == [*expected_prefix, "vite", "build"]
        assert build_vite_argv("build", project_dir=target_dir) == [*expected_prefix, "vite", "build"]

    bin_dir = fe_root / "node_modules" / ".bin"
    bin_dir.mkdir(parents=True)
    local_vite = bin_dir / "vite"
    local_vite.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
    local_vite.chmod(0o755)

    assert resolve_local_bin(target_dir, "vite") == local_vite.resolve()
    assert build_exec_argv(["vite", "--version"], project_dir=target_dir) == [str(local_vite.resolve()), "--version"]
    assert build_vite_argv("--port", "5173", project_dir=target_dir) == [str(local_vite.resolve()), "--port", "5173"]


@pytest.mark.parametrize("pass_frontend_root_directly", [False, True])
def test_executor_detects_package_json_package_manager_under_frontend_root(
    tmp_path: Path,
    pass_frontend_root_directly: bool,
) -> None:
    """detect_package_manager reads package.json packageManager inside frontend_root idempotently."""
    fe_root = tmp_path / "frontend"
    fe_root.mkdir()
    (tmp_path / "pyproject.toml").write_text('[tool.vertebra]\nfrontend_root = "frontend"\n', encoding="utf-8")
    (fe_root / "package.json").write_text('{"packageManager": "pnpm@10.0.0"}\n', encoding="utf-8")

    target_dir = fe_root if pass_frontend_root_directly else tmp_path
    assert detect_package_manager(target_dir) == "pnpm"
