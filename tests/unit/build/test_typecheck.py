"""Tests for managed tsgo TypeScript typechecking in vertebra.build.typecheck."""

import hashlib
import io
import os
import stat
import sys
import tarfile
from pathlib import Path

import pytest

from vertebra.build import (
    TypecheckConfig,
    TypecheckResult,
    run_typecheck,
)
from vertebra.build.typecheck import (
    DEFAULT_TSGO_VERSION,
    TSGO_BIN_ENV,
    TSGO_CHECKSUMS,
    TSGO_PLATFORMS,
    TypecheckError,
    resolve_tsconfig_path,
    resolve_tsgo_binary,
    resolve_tsgo_cache_path,
    resolve_tsgo_platform,
    verify_sha256,
)
from vertebra.utils.serializers import decode_json


def _make_executable_script(path: Path, body: str) -> Path:
    path.write_text(f"#!{sys.executable}\n{body}", encoding="utf-8")
    path.chmod(0o755)
    return path


@pytest.mark.parametrize(
    ("system", "machine", "expected"),
    [
        ("darwin", "arm64", "darwin-arm64"),
        ("darwin", "x86_64", "darwin-x64"),
        ("linux", "x86_64", "linux-x64"),
        ("linux", "aarch64", "linux-arm64"),
        ("win32", "AMD64", "win32-x64"),
        ("win32", "arm64", "win32-arm64"),
        ("win32", "aarch64", "win32-arm64"),
    ],
)
def test_resolve_tsgo_platform_maps_supported_hosts(system: str, machine: str, expected: str) -> None:
    """Verify platform mapping covers macOS, Linux, and Windows targets."""
    assert resolve_tsgo_platform(system, machine) == expected


def test_resolve_tsgo_platform_rejects_unknown_host() -> None:
    """Verify unsupported OS/arch pairs raise RuntimeError."""
    with pytest.raises(RuntimeError, match="Unsupported platform"):
        resolve_tsgo_platform("freebsd", "sparc64")


def test_resolve_tsgo_cache_path_layout(tmp_path: Path) -> None:
    """Verify deterministic <cache_dir>/tools/tsgo/<version>/<platform>/tsgo path layout."""
    darwin_path = resolve_tsgo_cache_path("7.0.0", "darwin-arm64", cache_dir=tmp_path)
    assert darwin_path == tmp_path / "tools" / "tsgo" / "7.0.0" / "darwin-arm64" / "tsgo"

    win_path = resolve_tsgo_cache_path("7.0.0", "win32-x64", cache_dir=tmp_path)
    assert win_path == tmp_path / "tools" / "tsgo" / "7.0.0" / "win32-x64" / "tsgo.exe"

    win_arm_path = resolve_tsgo_cache_path("7.0.0", "win32-arm64", cache_dir=tmp_path)
    assert win_arm_path == tmp_path / "tools" / "tsgo" / "7.0.0" / "win32-arm64" / "tsgo.exe"


def test_resolve_tsgo_binary_honors_explicit_and_env_overrides(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify tsgo_bin and VERTEBRA_TSGO_BIN overrides resolve directly and fail when absent."""
    fake_bin = _make_executable_script(tmp_path / "custom-tsgo", "import sys\nsys.exit(0)\n")
    monkeypatch.setenv(TSGO_BIN_ENV, str(fake_bin))

    assert resolve_tsgo_binary() == fake_bin.resolve()

    explicit_bin = _make_executable_script(tmp_path / "explicit-tsgo", "import sys\nsys.exit(0)\n")
    assert resolve_tsgo_binary(TypecheckConfig(tsgo_bin=str(explicit_bin))) == explicit_bin.resolve()

    with pytest.raises(FileNotFoundError, match="does not exist"):
        resolve_tsgo_binary(TypecheckConfig(tsgo_bin=str(tmp_path / "missing-tsgo")))


def test_resolve_tsgo_binary_offline_fails_actionably_when_uncached(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify offline mode refuses download with an actionable error message."""
    monkeypatch.delenv(TSGO_BIN_ENV, raising=False)
    cfg = TypecheckConfig(cache_dir=str(tmp_path), offline=True)
    with pytest.raises(RuntimeError, match="offline mode is enabled"):
        resolve_tsgo_binary(cfg)


def test_resolve_tsgo_binary_fails_closed_when_checksum_is_unpinned(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify default release checksums are pinned while unpinned versions fail closed."""
    monkeypatch.delenv(TSGO_BIN_ENV, raising=False)
    assert DEFAULT_TSGO_VERSION in TSGO_CHECKSUMS

    called = False

    def _unexpected_download(_url: str, _dest: Path) -> None:
        nonlocal called
        called = True

    cfg = TypecheckConfig(tsgo_version="7.0.0-unpinned", cache_dir=str(tmp_path / "cache"))
    with pytest.raises(TypecheckError) as exc_info:
        resolve_tsgo_binary(cfg, downloader=_unexpected_download)

    message = str(exc_info.value)
    assert "--tsgo-bin" in message
    assert TSGO_BIN_ENV in message
    assert "SHA-256" in message
    assert called is False


@pytest.mark.parametrize(
    "platform_tag",
    ["darwin-arm64", "darwin-x64", "linux-x64", "linux-arm64", "win32-x64", "win32-arm64"],
)
def test_default_tsgo_checksums_pin_all_platforms(platform_tag: str) -> None:
    """Verify DEFAULT_TSGO_VERSION pins valid 64-char SHA-256 digests for all canonical platforms."""
    pinned = TSGO_CHECKSUMS[DEFAULT_TSGO_VERSION]
    assert set(pinned) == set(TSGO_PLATFORMS.values())
    digest = pinned[platform_tag]
    assert len(digest) == 64
    assert all(ch in "0123456789abcdef" for ch in digest)


def test_resolve_tsgo_binary_succeeds_from_default_checksums_table(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify resolve_tsgo_binary downloads and verifies against TSGO_CHECKSUMS when payload matches."""
    monkeypatch.delenv(TSGO_BIN_ENV, raising=False)
    platform_tag = resolve_tsgo_platform()
    binary_name = "tsgo.exe" if platform_tag.startswith("win32") else "tsgo"
    payload = f"#!{sys.executable}\nimport sys\nsys.exit(0)\n".encode()

    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode="w:gz") as tar:
        info = tarfile.TarInfo(name=f"package/bin/{binary_name}")
        info.size = len(payload)
        tar.addfile(info, io.BytesIO(payload))
    tgz_bytes = buf.getvalue()
    valid_sha = hashlib.sha256(tgz_bytes).hexdigest()

    monkeypatch.setitem(TSGO_CHECKSUMS[DEFAULT_TSGO_VERSION], platform_tag, valid_sha)

    def _download_tgz(_url: str, dest: Path) -> None:
        dest.write_bytes(tgz_bytes)

    cache_dir = tmp_path / "cache"
    resolved = resolve_tsgo_binary(TypecheckConfig(cache_dir=str(cache_dir)), downloader=_download_tgz)
    assert resolved == resolve_tsgo_cache_path(DEFAULT_TSGO_VERSION, platform_tag, cache_dir=cache_dir)
    assert resolved.read_bytes() == payload


def test_run_typecheck_honors_pyproject_tsgo_version_when_config_omits_version(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify [tool.vertebra.js].tsgo_version is used when TypecheckConfig(tsconfig=...) leaves tsgo_version unset."""
    monkeypatch.delenv(TSGO_BIN_ENV, raising=False)
    tsconfig = tmp_path / "tsconfig.app.json"
    tsconfig.write_text('{"compilerOptions":{"strict":true}}\n', encoding="utf-8")
    (tmp_path / "pyproject.toml").write_text(
        ('[project]\nname = "tsgo-version-test"\n\n[tool.vertebra.js]\ntsgo_version = "7.0.0-custom.1"\n'),
        encoding="utf-8",
    )

    platform_tag = resolve_tsgo_platform()
    cache_dir = tmp_path / "cache"
    pinned_bin = resolve_tsgo_cache_path("7.0.0-custom.1", platform_tag, cache_dir=cache_dir)
    pinned_bin.parent.mkdir(parents=True, exist_ok=True)
    _make_executable_script(pinned_bin, 'import sys\nprint("custom-1")\nsys.exit(0)\n')

    res = run_typecheck(
        tmp_path,
        TypecheckConfig(tsconfig="tsconfig.app.json", cache_dir=str(cache_dir)),
    )
    assert res.ok is True
    assert res.binary == str(pinned_bin)
    assert res.stdout.strip() == "custom-1"

    override_bin = resolve_tsgo_cache_path("7.0.0-override.2", platform_tag, cache_dir=cache_dir)
    override_bin.parent.mkdir(parents=True, exist_ok=True)
    _make_executable_script(override_bin, 'import sys\nprint("override-2")\nsys.exit(0)\n')

    override_res = run_typecheck(
        tmp_path,
        TypecheckConfig(
            tsconfig="tsconfig.app.json",
            tsgo_version="7.0.0-override.2",
            cache_dir=str(cache_dir),
        ),
    )
    assert override_res.ok is True
    assert override_res.binary == str(override_bin)
    assert override_res.stdout.strip() == "override-2"


def test_resolve_tsgo_binary_verifies_sha256_before_activation_and_extracts_tgz(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify SHA-256 mismatch aborts before activation, while valid .tgz extracts and activates atomically."""
    monkeypatch.delenv(TSGO_BIN_ENV, raising=False)
    platform_tag = resolve_tsgo_platform()
    binary_name = "tsgo.exe" if platform_tag.startswith("win32") else "tsgo"
    payload = f"#!{sys.executable}\nimport sys\nsys.exit(0)\n".encode()

    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode="w:gz") as tar:
        info = tarfile.TarInfo(name=f"package/bin/{binary_name}")
        info.size = len(payload)
        tar.addfile(info, io.BytesIO(payload))
    tgz_bytes = buf.getvalue()
    valid_sha = hashlib.sha256(tgz_bytes).hexdigest()

    version = "7.0.0-test"
    bad_checksums = {version: {platform_tag: "0" * 64}}
    cache_dir = tmp_path / "cache"
    expected_path = resolve_tsgo_cache_path(version, platform_tag, cache_dir=cache_dir)

    def _download_tgz(_url: str, dest: Path) -> None:
        dest.write_bytes(tgz_bytes)

    cfg = TypecheckConfig(tsgo_version=version, cache_dir=str(cache_dir))
    with pytest.raises(ValueError, match="SHA-256 verification failed"):
        resolve_tsgo_binary(cfg, downloader=_download_tgz, checksums=bad_checksums)
    assert not expected_path.exists()
    assert not list(expected_path.parent.glob(".tsgo-*"))

    good_checksums = {version: {platform_tag: valid_sha}}
    resolved = resolve_tsgo_binary(cfg, downloader=_download_tgz, checksums=good_checksums)
    assert resolved == expected_path
    assert resolved.read_bytes() == payload
    if os.name != "nt":
        assert bool(resolved.stat().st_mode & stat.S_IXUSR)

    verify_sha256(resolved, hashlib.sha256(payload).hexdigest())


def test_run_typecheck_executes_tsgo_and_fails_loudly_without_tsconfig(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify run_typecheck enforces tsconfig existence, forwards --noEmit -p <tsconfig> *extra_args, and reports status."""
    monkeypatch.delenv(TSGO_BIN_ENV, raising=False)
    with pytest.raises(FileNotFoundError, match="TypeScript configuration file not found"):
        resolve_tsconfig_path(tmp_path)

    tsconfig = tmp_path / "tsconfig.json"
    tsconfig.write_text('{"compilerOptions":{"strict":true}}\n', encoding="utf-8")

    ok_script = _make_executable_script(
        tmp_path / "fake-tsgo-ok",
        ("import json, sys\nprint(json.dumps(sys.argv[1:]))\nsys.exit(0)\n"),
    )
    ok_res = run_typecheck(
        tmp_path,
        TypecheckConfig(tsgo_bin=str(ok_script), extra_args=("--pretty", "false")),
    )
    assert isinstance(ok_res, TypecheckResult)
    assert ok_res.ok is True
    assert ok_res.exit_code == 0
    assert ok_res.tsconfig == str(tsconfig.resolve())
    assert ok_res.binary == str(ok_script.resolve())
    assert ok_res.duration_ms >= 0.0
    assert "--noEmit" in ok_res.stdout
    assert str(tsconfig.resolve()) in ok_res.stdout
    assert "--pretty" in ok_res.stdout

    err_script = _make_executable_script(
        tmp_path / "fake-tsgo-err",
        (
            "import sys\n"
            "sys.stderr.write('src/main.ts(1,1): error TS2322: Type string is not assignable to number\\n')\n"
            "sys.exit(2)\n"
        ),
    )
    err_res = run_typecheck(tmp_path, TypecheckConfig(tsgo_bin=str(err_script)))
    assert err_res.ok is False
    assert err_res.exit_code == 2
    assert "TS2322" in err_res.stderr


@pytest.mark.parametrize(
    ("js_tsconfig", "explicit_tsconfig", "create_rel_paths", "expected_rel"),
    [
        ("", None, ("frontend/tsconfig.json", "tsconfig.json"), "frontend/tsconfig.json"),
        ("", None, ("tsconfig.json",), "tsconfig.json"),
        ("tsconfig.app.json", None, ("frontend/tsconfig.app.json",), "frontend/tsconfig.app.json"),
        ("frontend/tsconfig.app.json", None, ("frontend/tsconfig.app.json",), "frontend/tsconfig.app.json"),
        ("", "tsconfig.custom.json", ("frontend/tsconfig.custom.json",), "frontend/tsconfig.custom.json"),
        ("", "frontend/tsconfig.custom.json", ("frontend/tsconfig.custom.json",), "frontend/tsconfig.custom.json"),
    ],
)
def test_resolve_tsconfig_path_with_frontend_root(
    tmp_path: Path,
    js_tsconfig: str,
    explicit_tsconfig: str | None,
    create_rel_paths: tuple[str, ...],
    expected_rel: str,
) -> None:
    """Verify resolve_tsconfig_path prefers frontend_root and falls back to project_dir."""
    js_block = f'\n[tool.vertebra.js]\ntsconfig = "{js_tsconfig}"\n' if js_tsconfig else ""
    (tmp_path / "pyproject.toml").write_text(
        f'[tool.vertebra]\nfrontend_root = "frontend"\n{js_block}',
        encoding="utf-8",
    )
    for rel in create_rel_paths:
        target = tmp_path / rel
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text('{"compilerOptions":{"strict":true}}\n', encoding="utf-8")

    resolved = resolve_tsconfig_path(tmp_path, explicit_tsconfig)
    assert resolved == (tmp_path / expected_rel).resolve()


def test_resolve_tsconfig_path_frontend_root_absolute_and_missing(tmp_path: Path) -> None:
    """Verify explicit absolute tsconfig resolves directly and missing default points to frontend_root."""
    (tmp_path / "pyproject.toml").write_text(
        '[tool.vertebra]\nfrontend_root = "frontend"\n',
        encoding="utf-8",
    )
    expected_missing = str((tmp_path / "frontend" / "tsconfig.json").resolve())
    with pytest.raises(FileNotFoundError, match="TypeScript configuration file not found") as exc_info:
        resolve_tsconfig_path(tmp_path)
    assert expected_missing in str(exc_info.value)

    abs_tsconfig = tmp_path / "elsewhere" / "tsconfig.abs.json"
    abs_tsconfig.parent.mkdir()
    abs_tsconfig.write_text('{"compilerOptions":{"strict":true}}\n', encoding="utf-8")
    assert resolve_tsconfig_path(tmp_path, str(abs_tsconfig)) == abs_tsconfig.resolve()


@pytest.mark.parametrize("create_frontend_dir", [True, False])
def test_run_typecheck_cwd_tracks_frontend_root_with_fallback(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    create_frontend_dir: bool,
) -> None:
    """Verify run_typecheck runs tsgo with cwd=frontend_root when present and project_dir when absent."""
    monkeypatch.delenv(TSGO_BIN_ENV, raising=False)
    (tmp_path / "pyproject.toml").write_text(
        '[tool.vertebra]\nfrontend_root = "frontend"\n',
        encoding="utf-8",
    )
    frontend = tmp_path / "frontend"
    if create_frontend_dir:
        frontend.mkdir()
        tsconfig = frontend / "tsconfig.json"
        expected_cwd = frontend.resolve()
    else:
        tsconfig = tmp_path / "tsconfig.json"
        expected_cwd = tmp_path.resolve()
    tsconfig.write_text('{"compilerOptions":{"strict":true}}\n', encoding="utf-8")

    probe_script = _make_executable_script(
        tmp_path / "fake-tsgo-cwd",
        "import json, os, sys\nprint(json.dumps({'cwd': os.getcwd(), 'argv': sys.argv[1:]}))\nsys.exit(0)\n",
    )
    res = run_typecheck(tmp_path, TypecheckConfig(tsgo_bin=str(probe_script)))
    assert res.ok is True
    payload = decode_json(res.stdout)
    assert Path(payload["cwd"]).resolve() == expected_cwd
    assert str(tsconfig.resolve()) in payload["argv"]


@pytest.mark.parametrize("kind", ["escaping", "symlink"])
def test_typecheck_rejects_invalid_frontend_root(tmp_path: Path, kind: str) -> None:
    """Verify escaping or symlinked frontend_root raises ValueError in typecheck helpers."""
    project = tmp_path / "proj"
    project.mkdir()
    if kind == "escaping":
        (project / "pyproject.toml").write_text(
            '[tool.vertebra]\nfrontend_root = "../outside"\n',
            encoding="utf-8",
        )
    else:
        outside = tmp_path / "outside"
        outside.mkdir()
        (project / "frontend").symlink_to(outside, target_is_directory=True)
        (project / "pyproject.toml").write_text(
            '[tool.vertebra]\nfrontend_root = "frontend"\n',
            encoding="utf-8",
        )

    with pytest.raises(ValueError):
        resolve_tsconfig_path(project)
    with pytest.raises(ValueError):
        run_typecheck(project)


@pytest.mark.parametrize(
    ("frontend_subpath", "caller_node_path"),
    [
        ("", None),
        ("", f"/custom/a{os.pathsep}/custom/b"),
        ("frontend", None),
        ("frontend", f"/custom/a{os.pathsep}/custom/b"),
    ],
)
def test_run_typecheck_injects_frontend_node_modules_into_node_path(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    frontend_subpath: str,
    caller_node_path: str | None,
) -> None:
    """Verify run_typecheck prepends <frontend_root>/node_modules to child NODE_PATH without mutating os.environ."""
    monkeypatch.delenv(TSGO_BIN_ENV, raising=False)
    if caller_node_path is None:
        monkeypatch.delenv("NODE_PATH", raising=False)
    else:
        monkeypatch.setenv("NODE_PATH", caller_node_path)

    if frontend_subpath:
        (tmp_path / "pyproject.toml").write_text(
            f'[tool.vertebra]\nfrontend_root = "{frontend_subpath}"\n',
            encoding="utf-8",
        )
        frontend_root = (tmp_path / frontend_subpath).resolve()
    else:
        frontend_root = tmp_path.resolve()

    node_modules = frontend_root / "node_modules"
    node_modules.mkdir(parents=True)
    tsconfig = frontend_root / "tsconfig.json"
    tsconfig.write_text('{"compilerOptions":{"strict":true}}\n', encoding="utf-8")

    probe_script = _make_executable_script(
        tmp_path / "fake-tsgo-env",
        "import json, os, sys\nprint(json.dumps({'node_path': os.environ.get('NODE_PATH')}))\nsys.exit(0)\n",
    )
    res = run_typecheck(tmp_path, TypecheckConfig(tsgo_bin=str(probe_script)))
    assert res.ok is True
    payload = decode_json(res.stdout)
    expected_parts = [str(node_modules)]
    if caller_node_path:
        expected_parts.extend(caller_node_path.split(os.pathsep))
    assert payload["node_path"] == os.pathsep.join(expected_parts)
    assert os.environ.get("NODE_PATH") == caller_node_path
