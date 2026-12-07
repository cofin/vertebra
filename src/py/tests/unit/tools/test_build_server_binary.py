"""Unit tests for tools.scripts server binary builder, wheel smoke checks, and CI wheel helpers."""

import json
import subprocess
import zipfile
from pathlib import Path
from types import SimpleNamespace

import pytest
import yaml
from tools.scripts import build_ci_wheels as build_ci_wheels_mod
from tools.scripts import build_server_binary as build_server_binary_mod
from tools.scripts import smoke_vtb_run as smoke_vtb_run_mod
from tools.scripts.build_server_binary import ServerBinaryBuilder, ServerBinaryTarget
from tools.scripts.smoke_vtb_run import SmokeScenario, VtbRunSmoke

_REPO_ROOT = Path(__file__).resolve().parents[5]


def test_server_binary_builder_targets_python_fallback_macos_and_repair(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify ServerBinaryTarget, shared-Python fallback, cargo/otool/repair commands, and staging."""
    mac_target = ServerBinaryTarget.from_host(
        python_version="3.14t",
        target_platform="darwin",
        archflags="-arch arm64 -arch x86_64",
    )
    assert mac_target.free_threaded is True
    assert mac_target.rust_target == "aarch64-apple-darwin"
    assert mac_target.libpython_dylib == "libpython3.14t.dylib"
    assert mac_target.delocate_archs == "arm64,x86_64"

    linux_target = ServerBinaryTarget.from_host(
        python_version="3.12",
        free_threaded=False,
        target_platform="linux",
        archflags="",
    )
    assert linux_target.libpython_soname == "libpython3.12.so.1.0"
    assert linux_target.binary_name == "vertebra-server"

    win_target = ServerBinaryTarget.from_host(
        python_version="3.14t",
        target_platform="windows",
        archflags="",
    )
    assert win_target.binary_name == "vertebra-server.exe"
    assert win_target.libpython_soname == "python314t.dll"

    builder = ServerBinaryBuilder(repo_root=tmp_path, target=linux_target)
    cargo_cmd = builder.cargo_command()
    assert "--bin" in cargo_cmd and "vertebra-server" in cargo_cmd
    assert "--release" in cargo_cmd
    assert "vertebra-http/python,vertebra-http/tls,vertebra-http/compression,vertebra-http/http3" in cargo_cmd

    assert builder.repair_command(tmp_path / "vertebra.whl", tmp_path / "repaired") == [
        "auditwheel",
        "repair",
        "-w",
        str(tmp_path / "repaired"),
        "--exclude",
        "libpython3.12.so.1.0",
        str(tmp_path / "vertebra.whl"),
    ]
    mac_builder = ServerBinaryBuilder(repo_root=tmp_path, target=mac_target)
    assert mac_builder.repair_command(tmp_path / "vertebra.whl", tmp_path / "repaired") == [
        "delocate-wheel",
        "--require-archs",
        "arm64,x86_64",
        "-w",
        str(tmp_path / "repaired"),
        "-v",
        "--exclude",
        "libpython",
        "--ignore-missing-dependencies",
        str(tmp_path / "vertebra.whl"),
    ]

    valid_server_otool = (
        "vertebra/bin/vertebra-server:\n"
        "\t/System/Library/Frameworks/CoreFoundation.framework/Versions/A/CoreFoundation (compatibility version 150.0.0)\n"
        "\t@rpath/libpython3.14t.dylib (compatibility version 3.14.0)\n"
        "\t/usr/lib/libSystem.B.dylib (compatibility version 1.0.0)\n"
    )
    assert mac_builder.verify_macos_otool_dependencies("vertebra/bin/vertebra-server", valid_server_otool) == []

    valid_ext_otool = (
        "vertebra/_vertebra.cpython-314t-darwin.so:\n"
        "\t@rpath/lib_vertebra.dylib (compatibility version 0.0.0)\n"
        "\t@loader_path/.dylibs/libfoo.dylib (compatibility version 1.0.0)\n"
        "\t/usr/lib/libSystem.B.dylib (compatibility version 1.0.0)\n"
    )
    valid_ext_id = "vertebra/_vertebra.cpython-314t-darwin.so:\n\t@rpath/lib_vertebra.dylib\n"
    assert (
        mac_builder.verify_macos_otool_dependencies(
            "vertebra/_vertebra.cpython-314t-darwin.so",
            valid_ext_otool,
            id_output=valid_ext_id,
        )
        == []
    )

    bad_homebrew_otool = (
        "vertebra/bin/vertebra-server:\n"
        "\t@rpath/libpython3.14t.dylib (compatibility version 3.14.0)\n"
        "\t/opt/homebrew/opt/openssl@3/lib/libssl.3.dylib (compatibility version 3.0.0)\n"
    )
    with pytest.raises(RuntimeError, match=r"libssl\.3\.dylib"):
        mac_builder.verify_macos_otool_dependencies("vertebra/bin/vertebra-server", bad_homebrew_otool)

    stale_framework_otool = (
        "vertebra/bin/vertebra-server:\n"
        "\t/Library/Frameworks/PythonT.framework/Versions/3.14/PythonT (compatibility version 3.14.0)\n"
    )
    with pytest.raises(RuntimeError, match="PythonT"):
        mac_builder.verify_macos_otool_dependencies("vertebra/bin/vertebra-server", stale_framework_otool)

    otool_sample = (
        f"{tmp_path / 'vertebra-server'}:\n"
        "\t/Library/Frameworks/Python.framework/Versions/3.14/lib/libpython3.14t.dylib (compatibility version 3.14.0)\n"
        "\t/usr/lib/libSystem.B.dylib (compatibility version 1.0.0)\n"
    )
    mac_cmds = mac_builder.macos_install_name_changes(tmp_path / "vertebra-server", otool_output=otool_sample)
    assert mac_cmds == [
        [
            "install_name_tool",
            "-change",
            "/Library/Frameworks/Python.framework/Versions/3.14/lib/libpython3.14t.dylib",
            "@rpath/libpython3.14t.dylib",
            str(tmp_path / "vertebra-server"),
        ],
        ["codesign", "--force", "--sign", "-", str(tmp_path / "vertebra-server")],
    ]

    framework_otool_sample = (
        f"{tmp_path / 'vertebra-server'}:\n"
        "\t/Library/Frameworks/PythonT.framework/Versions/3.14/PythonT (compatibility version 3.14.0)\n"
        "\t/usr/lib/libSystem.B.dylib (compatibility version 1.0.0)\n"
    )
    framework_cmds = mac_builder.macos_install_name_changes(
        tmp_path / "vertebra-server",
        otool_output=framework_otool_sample,
    )
    assert framework_cmds == [
        [
            "install_name_tool",
            "-change",
            "/Library/Frameworks/PythonT.framework/Versions/3.14/PythonT",
            "@rpath/libpython3.14t.dylib",
            str(tmp_path / "vertebra-server"),
        ],
        ["codesign", "--force", "--sign", "-", str(tmp_path / "vertebra-server")],
    ]

    static_py = tmp_path / "static-python"
    shared_py = tmp_path / "uv-shared-python"
    recorded_uv_cmds: list[list[str]] = []
    monkeypatch.setattr("tools.scripts.build_server_binary.shutil.which", lambda _name: "/usr/bin/uv")
    monkeypatch.setattr(
        build_server_binary_mod,
        "_probe_python_shared_info",
        lambda exe: (Path(exe) == shared_py, "/opt/py/lib", "libpython3.12.so.1.0"),
    )

    def _fake_uv_find(cmd: list[str], **_kwargs: object) -> SimpleNamespace:
        recorded_uv_cmds.append(list(cmd))
        return SimpleNamespace(
            returncode=0,
            stdout=f"{shared_py}\n" if "--managed-python" in cmd else "",
            stderr="",
        )

    monkeypatch.setattr("tools.scripts.build_server_binary.subprocess.run", _fake_uv_find)
    assert builder.select_build_python(static_py) == shared_py
    assert recorded_uv_cmds == [["/usr/bin/uv", "python", "find", "--managed-python", "cpython-3.12"]]

    monkeypatch.setattr("tools.scripts.build_server_binary.shutil.which", lambda _name: None)
    with pytest.raises(SystemExit, match="statically linked"):
        builder.select_build_python(static_py)

    recorded_cargo: dict[str, object] = {}
    built_exe = tmp_path / "src" / "rs" / "target" / linux_target.rust_target / "release" / "vertebra-server"
    built_exe.parent.mkdir(parents=True)
    built_exe.write_bytes(b"ELF-SERVER")

    monkeypatch.setattr(
        build_server_binary_mod, "_probe_python_shared_info", lambda _exe: (True, "/lib", "libpython3.12.so")
    )

    def fake_cargo_run(cmd: list[str], *, env: dict[str, str], **_kwargs: object) -> SimpleNamespace:
        recorded_cargo["cmd"] = cmd
        recorded_cargo["PYO3_PYTHON"] = env["PYO3_PYTHON"]
        return SimpleNamespace(returncode=0, stdout="", stderr="")

    monkeypatch.setattr("tools.scripts.build_server_binary.subprocess.run", fake_cargo_run)
    staged = builder.build(build_python=shared_py)
    assert staged == tmp_path / "src" / "py" / "vertebra" / "bin" / "vertebra-server"
    assert staged.read_bytes() == b"ELF-SERVER"
    assert recorded_cargo["PYO3_PYTHON"] == str(shared_py)


@pytest.mark.parametrize(
    ("enable_shared", "create_lib", "ldlibrary", "pythonframework", "platform_name", "expected_shared"),
    [
        (1, False, "libpython3.12.so", None, "linux", True),
        (None, True, "libpython3.12.so", None, "linux", True),
        (None, False, "libpython3.12.so", None, "linux", False),
        (0, True, "libpython3.12.so", None, "linux", False),
        (1, True, "libpython3.12.a", None, "linux", False),
        (0, False, "Python.framework/Versions/3.12/Python", "Python", "darwin", True),
        (0, False, "PythonT.framework/Versions/3.14/PythonT", "PythonT", "darwin", True),
        (0, False, "libpython3.12.a", "Python", "darwin", False),
    ],
)
def test_probe_python_shared_info_handles_standalone_and_static_builds(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    enable_shared: int | None,
    create_lib: bool,
    ldlibrary: str,
    pythonframework: str | None,
    platform_name: str,
    expected_shared: bool,
) -> None:
    """Verify _probe_python_shared_info detects standalone, framework, and static Python builds."""
    libdir = tmp_path / "lib"
    libdir.mkdir(parents=True)
    if create_lib:
        (libdir / ldlibrary).write_bytes(b"ELF")
    payload = {
        "enable_shared": enable_shared,
        "libdir": str(libdir),
        "ldlibrary": ldlibrary,
        "pythonframework": pythonframework,
        "platform": platform_name,
    }
    monkeypatch.setattr(
        "tools.scripts.build_server_binary.subprocess.run",
        lambda *_args, **_kwargs: SimpleNamespace(returncode=0, stdout=json.dumps(payload), stderr=""),
    )
    is_shared, probed_libdir, probed_ldlibrary = build_server_binary_mod._probe_python_shared_info(
        tmp_path / "bin" / "python"
    )
    assert is_shared is expected_shared
    assert probed_libdir == str(libdir)
    assert probed_ldlibrary == ldlibrary


def test_smoke_vtb_run_scenarios_wheel_inspection_and_early_exit(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify SmokeScenario matrix, wheel binary/libpython checks, sample app generation, and early-exit errors."""
    linux_scenarios = VtbRunSmoke.default_scenarios(platform="linux")
    assert [item.name for item in linux_scenarios] == [
        "embedded_unary",
        "progressive_sse",
        "shm_workers",
        "worker_only_healthz",
    ]
    win_scenarios = VtbRunSmoke.default_scenarios(platform="win32")
    assert [item.name for item in win_scenarios] == [
        "embedded_unary",
        "progressive_sse",
        "worker_only_healthz",
    ]

    clean_whl = tmp_path / "vertebra_core-0.3.0-cp312-cp312-manylinux_x86_64.whl"
    with zipfile.ZipFile(clean_whl, "w") as zf:
        zf.writestr("vertebra/__init__.py", "")
        zf.writestr("vertebra/bin/vertebra-server", b"ELF")
    assert VtbRunSmoke.verify_wheel_archive(clean_whl, platform="linux") == ["vertebra/bin/vertebra-server"]

    missing_bin_whl = tmp_path / "missing_bin.whl"
    with zipfile.ZipFile(missing_bin_whl, "w") as zf:
        zf.writestr("vertebra/__init__.py", "")
    with pytest.raises(ValueError, match="missing packaged server binary"):
        VtbRunSmoke.verify_wheel_archive(missing_bin_whl, platform="linux")

    bundled_libpython_whl = tmp_path / "bundled_libpython.whl"
    with zipfile.ZipFile(bundled_libpython_whl, "w") as zf:
        zf.writestr("vertebra/bin/vertebra-server", b"ELF")
        zf.writestr("vertebra_core.libs/libpython3.12.so.1.0", b"SO")
    with pytest.raises(ValueError, match="unexpectedly bundled libpython"):
        VtbRunSmoke.verify_wheel_archive(bundled_libpython_whl, platform="linux")

    smoke = VtbRunSmoke(vtb_executable=tmp_path / "vtb", workdir=tmp_path / "app")
    app_file = smoke.write_sample_app()
    assert app_file.is_file()
    assert "asgi_sse_app" in app_file.read_text(encoding="utf-8")

    class _ExitedProc:
        returncode = 2

        def poll(self) -> int:
            return self.returncode

        def communicate(self, timeout: float | None = None) -> tuple[str, str]:
            _ = timeout
            return "boot output", "missing shared libpython"

    monkeypatch.setattr("tools.scripts.smoke_vtb_run.subprocess.Popen", lambda *_a, **_kw: _ExitedProc())
    scenario = SmokeScenario(name="embedded_unary", args=("run", "smoke_app:app"), request_path="/health")
    with pytest.raises(RuntimeError, match="missing shared libpython"):
        smoke.run_scenario(scenario)

    empty_dir = tmp_path / "empty_wheelhouse"
    empty_dir.mkdir()
    with pytest.raises(FileNotFoundError, match="found 0"):
        smoke_vtb_run_mod.main(["--vtb", str(tmp_path / "vtb"), "--wheel-dir", str(empty_dir), "--verify-wheel-only"])

    multi_dir = tmp_path / "multi_wheelhouse"
    multi_dir.mkdir()
    for tag in ("cp312-cp312", "cp313-cp313", "cp314-cp314", "cp314t-cp314t", "cp315-cp315", "cp315t-cp315t"):
        whl = multi_dir / f"vertebra_core-0.3.0-{tag}-manylinux_x86_64.whl"
        with zipfile.ZipFile(whl, "w") as zf:
            zf.writestr("vertebra/__init__.py", "")
            zf.writestr("vertebra/bin/vertebra-server", b"ELF")
    assert (
        smoke_vtb_run_mod.main(["--vtb", str(tmp_path / "vtb"), "--wheel-dir", str(multi_dir), "--verify-wheel-only"])
        == 0
    )

    bad_extra_whl = multi_dir / "vertebra_core-0.3.0-cp315t-cp315t-manylinux_x86_64.whl"
    with zipfile.ZipFile(bad_extra_whl, "w") as zf:
        zf.writestr("vertebra/bin/vertebra-server", b"ELF")
        zf.writestr("vertebra_core.libs/libpython3.15t.so.1.0", b"SO")
    with pytest.raises(ValueError, match="unexpectedly bundled libpython"):
        smoke_vtb_run_mod.main(["--vtb", str(tmp_path / "vtb"), "--wheel-dir", str(multi_dir), "--verify-wheel-only"])


def test_makefile_and_ci_release_workflows_wire_core_wheel_smoke_and_arm64() -> None:
    """Verify Makefile core-wheel-check, PR core-wheel-smoke, cibuildwheel hooks, and release-binaries linux-arm64."""
    repo_root = _REPO_ROOT
    makefile_text = (repo_root / "Makefile").read_text(encoding="utf-8")
    assert ".PHONY: core-wheel-check" in makefile_text
    assert "build_server_binary.py build" in makefile_text
    assert "smoke_vtb_run.py" in makefile_text
    assert "/tmp/vtb-core-wheel" in makefile_text
    assert "/tmp/vtb-core-smoke-venv" in makefile_text

    ci_doc = yaml.safe_load((repo_root / ".github" / "workflows" / "ci.yml").read_text(encoding="utf-8"))
    ci_verify = ci_doc["jobs"]["verify-wheels"]
    assert ci_verify["runs-on"] == "ubuntu-latest"
    ci_run_cmds = "\n".join(str(step.get("run", "")) for step in ci_verify["steps"])
    assert "build_ci_wheels.py verify" in ci_run_cmds
    build_native_cmds = "\n".join(str(step.get("run", "")) for step in ci_doc["jobs"]["build-native"]["steps"])
    assert "build_ci_wheels.py build" in build_native_cmds
    assert "--with-server" in build_native_cmds

    rel_doc = yaml.safe_load((repo_root / ".github" / "workflows" / "release.yaml").read_text(encoding="utf-8"))
    build_steps = rel_doc["jobs"]["build_wheels"]["steps"]
    core_step = next(step for step in build_steps if step.get("name") == "Build core wheel")
    companion_step = next(step for step in build_steps if step.get("name") == "Build wheels")
    assert "matrix.package.name == 'core'" in core_step["if"]
    assert "build_server_binary.py build" in core_step["env"]["CIBW_BEFORE_BUILD"]
    assert "build_server_binary.py repair" in core_step["env"]["CIBW_REPAIR_WHEEL_COMMAND_LINUX"]
    assert "build_server_binary.py repair" in core_step["env"]["CIBW_REPAIR_WHEEL_COMMAND_MACOS"]
    assert "CIBW_CONTAINER_ENGINE" not in core_step["env"]
    assert core_step["env"]["CIBW_CONTAINER_ENGINE_LINUX"].startswith("docker; create_args:")
    assert "create_args=" not in core_step["env"]["CIBW_CONTAINER_ENGINE_LINUX"]
    assert "CARGO_HOME" not in core_step["env"]["CIBW_ENVIRONMENT_LINUX"]
    assert "uv python install" in core_step["env"]["CIBW_BEFORE_ALL_LINUX"]
    assert core_step["env"]["CIBW_SKIP"] == "*-musllinux_*"
    assert "matrix.package.name != 'core'" in companion_step["if"]
    assert "CIBW_BEFORE_BUILD" not in companion_step.get("env", {})
    assert "CIBW_CONTAINER_ENGINE" not in companion_step["env"]
    assert companion_step["env"]["CIBW_CONTAINER_ENGINE_LINUX"].startswith("docker; create_args:")
    assert "create_args=" not in companion_step["env"]["CIBW_CONTAINER_ENGINE_LINUX"]
    assert companion_step["env"]["CIBW_TEST_ENVIRONMENT"] == "PIP_NO_DEPS=1"
    assert companion_step["env"]["CIBW_SKIP"] == "*-musllinux_*"

    test_wheels = rel_doc["jobs"]["test_wheels"]
    assert test_wheels["strategy"]["matrix"]["os"] == [
        "ubuntu-latest",
        "ubuntu-24.04-arm",
        "macos-latest",
        "windows-latest",
    ]
    tw_cmds = "\n".join(str(step.get("run", "")) for step in test_wheels["steps"])
    assert "smoke_vtb_run.py" in tw_cmds

    rel_bin_doc = yaml.safe_load(
        (repo_root / ".github" / "workflows" / "release-binaries.yml").read_text(encoding="utf-8")
    )
    targets = {entry["target"]: entry for entry in rel_bin_doc["jobs"]["build"]["strategy"]["matrix"]["include"]}
    assert "linux-arm64" in targets
    assert targets["linux-arm64"]["os"] == "ubuntu-24.04-arm"
    assert targets["linux-arm64"]["bin_name"] == "vertebra-server-linux-arm64"
    assert targets["darwin-arm64"]["os"] == "macos-latest"


def test_build_ci_wheels_parsing_staging_and_server_profiles(tmp_path: Path) -> None:
    """Verify CI wheel helper package filtering, maturin command flags, and binary staging."""
    assert build_ci_wheels_mod.parse_packages(None) == build_ci_wheels_mod.ALL_PACKAGES
    assert build_ci_wheels_mod.parse_packages("all") == build_ci_wheels_mod.ALL_PACKAGES
    assert build_ci_wheels_mod.parse_packages("core, postgres, core") == ("core", "postgres")
    with pytest.raises(ValueError, match="Unknown package"):
        build_ci_wheels_mod.parse_packages("core,nonexistent")

    cmd = build_ci_wheels_mod._maturin_build_command(
        maturin_bin="maturin",
        repo_root=tmp_path,
        package="postgres",
        wheel_dir=tmp_path / "wheels",
        interpreter=tmp_path / "venv" / "bin" / "python",
        profile="dev",
        strip=True,
        skip_auditwheel=True,
    )
    assert "--profile" in cmd and "dev" in cmd
    assert "--strip" in cmd
    assert "--manifest-path" in cmd
    assert str(tmp_path / "src" / "rs" / "vertebra-postgres" / "Cargo.toml") in cmd

    mysql_dev_cmd = build_ci_wheels_mod._maturin_build_command(
        maturin_bin="maturin",
        repo_root=tmp_path,
        package="mysql",
        wheel_dir=tmp_path / "wheels",
        interpreter=tmp_path / "venv" / "bin" / "python",
        profile="dev",
        strip=True,
        skip_auditwheel=True,
    )
    feat_idx = mysql_dev_cmd.index("--features")
    assert mysql_dev_cmd[feat_idx + 1] == "test-server"

    mysql_release_cmd = build_ci_wheels_mod._maturin_build_command(
        maturin_bin="maturin",
        repo_root=tmp_path,
        package="mysql",
        wheel_dir=tmp_path / "wheels",
        interpreter=tmp_path / "venv" / "bin" / "python",
        profile="release",
        strip=True,
        skip_auditwheel=True,
    )
    assert "--features" not in mysql_release_cmd
    assert "test-server" not in mysql_release_cmd

    fake_wheel = tmp_path / "vertebra_core-0.3.0-cp312-cp312-linux_x86_64.whl"
    with zipfile.ZipFile(fake_wheel, "w") as archive:
        archive.writestr("vertebra/_vertebra.cpython-312-x86_64-linux-gnu.so", b"FAKE_SO")
        archive.writestr("vertebra/bin/vertebra-server", b"FAKE_BIN")
        archive.writestr("vertebra/__init__.py", b"__version__ = '0.3.0'\n")
    stage_dir = tmp_path / "pkg"
    staged = build_ci_wheels_mod.stage_wheel_binaries([fake_wheel], stage_dir)
    assert sorted(p.relative_to(stage_dir).as_posix() for p in staged) == [
        "_vertebra.cpython-312-x86_64-linux-gnu.so",
        "bin/vertebra-server",
    ]
    assert not (stage_dir / "__init__.py").exists()

    target = ServerBinaryTarget.from_host()
    builder = ServerBinaryBuilder(repo_root=tmp_path, target=target)
    rel_cmd = builder.cargo_command(profile="release", target_triple=target.rust_target)
    assert "--release" in rel_cmd and "--target" in rel_cmd
    ci_cmd = builder.cargo_command(profile="ci", target_triple="")
    assert "--profile" in ci_cmd and "ci" in ci_cmd
    assert "--target" not in ci_cmd


def test_build_ci_wheels_resolves_symlinked_interpreter_for_pyo3_python(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify build_ci_distributions resolves symlinked venv interpreters so PYO3_PYTHON stays unique per version."""
    real_py = tmp_path / "cpython-3.13" / "bin" / "python3.13"
    real_py.parent.mkdir(parents=True)
    real_py.write_text("#!/bin/sh\n", encoding="utf-8")

    venv_bin = tmp_path / ".venv" / "bin"
    venv_bin.mkdir(parents=True)
    symlink_py = venv_bin / "python"
    symlink_py.symlink_to(real_py)
    fake_maturin = venv_bin / "maturin"
    fake_maturin.write_text("#!/bin/sh\n", encoding="utf-8")

    wheel_dir = tmp_path / "dist" / "wheels"
    recorded_cmds: list[list[str]] = []
    recorded_envs: list[dict[str, str]] = []

    def _fake_run(
        cmd: list[str],
        *,
        cwd: Path | None = None,
        env: dict[str, str] | None = None,
        check: bool = False,
    ) -> subprocess.CompletedProcess[str]:
        _ = (cwd, check)
        recorded_cmds.append(list(cmd))
        recorded_envs.append(dict(env or {}))
        wheel_dir.mkdir(parents=True, exist_ok=True)
        (wheel_dir / "vertebra_core-0.3.0-cp313-cp313-linux_x86_64.whl").write_bytes(b"PK")
        return subprocess.CompletedProcess(cmd, 0)

    monkeypatch.setattr(subprocess, "run", _fake_run)

    built = build_ci_wheels_mod.build_ci_distributions(
        tmp_path,
        wheel_dir=wheel_dir,
        packages=("core",),
        interpreter=symlink_py,
    )
    assert len(built) == 1
    assert recorded_cmds[0][0] == str(fake_maturin)
    interp_idx = recorded_cmds[0].index("--interpreter") + 1
    assert recorded_cmds[0][interp_idx] == str(real_py.resolve())
    assert recorded_envs[0]["PYO3_PYTHON"] == str(real_py.resolve())
