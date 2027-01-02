"""Unit tests for tools.scripts server binary builder, wheel smoke checks, and CI wheel helpers."""

import base64
import csv
import hashlib
import io
import json
import re
import subprocess
import sys
import sysconfig
import tomllib
import zipfile
from pathlib import Path
from types import SimpleNamespace

import pytest
import yaml
from tools.docs import verify_docs_artifacts as verify_docs_artifacts_mod
from tools.scripts import build_ci_wheels as build_ci_wheels_mod
from tools.scripts import build_server_binary as build_server_binary_mod
from tools.scripts import check_package_metadata as check_package_metadata_mod
from tools.scripts import smoke_vtb_run as smoke_vtb_run_mod
from tools.scripts.build_server_binary import ServerBinaryBuilder, ServerBinaryTarget, retag_server_wheel
from tools.scripts.smoke_vtb_run import SmokeScenario, VtbRunSmoke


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
        [
            "install_name_tool",
            "-add_rpath",
            "@loader_path/../python/lib",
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
        [
            "install_name_tool",
            "-add_rpath",
            "@loader_path/../python/lib",
            str(tmp_path / "vertebra-server"),
        ],
        ["codesign", "--force", "--sign", "-", str(tmp_path / "vertebra-server")],
    ]

    already_relocated_otool = (
        f"{tmp_path / 'vertebra-server'}:\n"
        "\t@rpath/libpython3.14t.dylib (compatibility version 3.14.0)\n"
        "\t/usr/lib/libSystem.B.dylib (compatibility version 1.0.0)\n"
    )
    existing_rpath_output = (
        "Load command 20\n"
        "          cmd LC_RPATH\n"
        "      cmdsize 40\n"
        "         path @loader_path/../python/lib (offset 12)\n"
    )
    assert (
        mac_builder.macos_install_name_changes(
            tmp_path / "vertebra-server",
            otool_output=already_relocated_otool,
            rpath_output=existing_rpath_output,
        )
        == []
    )
    other_rpath_output = (
        "Load command 20\n          cmd LC_RPATH\n      cmdsize 32\n         path @executable_path/lib (offset 12)\n"
    )
    assert mac_builder.macos_install_name_changes(
        tmp_path / "vertebra-server",
        otool_output=already_relocated_otool,
        rpath_output=other_rpath_output,
    ) == [
        [
            "install_name_tool",
            "-add_rpath",
            "@loader_path/../python/lib",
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
    monkeypatch.delenv("CARGO_TARGET_DIR", raising=False)
    built_exe = tmp_path / "target" / linux_target.rust_target / "release" / "vertebra-server"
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
    assert staged == tmp_path / "python" / "vertebra" / "bin" / "vertebra-server"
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

    empty_dir = tmp_path / "empty_wheels_dir"
    empty_dir.mkdir()
    with pytest.raises(FileNotFoundError, match="found 0"):
        smoke_vtb_run_mod.main(["--vtb", str(tmp_path / "vtb"), "--wheel-dir", str(empty_dir), "--verify-wheel-only"])

    multi_dir = tmp_path / "multi_wheels_dir"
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
    assert str(tmp_path / "crates" / "vertebra-postgres" / "Cargo.toml") in cmd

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
        archive.writestr("vertebra/db/adapters/postgres/_native.cpython-312-x86_64-linux-gnu.so", b"FAKE_PG_SO")
        archive.writestr("vertebra/bin/vertebra-server", b"FAKE_BIN")
        archive.writestr("vertebra/__init__.py", b"__version__ = '0.3.0'\n")
    stage_dir = tmp_path / "pkg"
    staged = build_ci_wheels_mod.stage_wheel_binaries([fake_wheel], stage_dir)
    assert sorted(p.relative_to(stage_dir).as_posix() for p in staged) == [
        "_vertebra.cpython-312-x86_64-linux-gnu.so",
        "bin/vertebra-server",
        "db/adapters/postgres/_native.cpython-312-x86_64-linux-gnu.so",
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


def _write_server_wheel_with_record(
    wheel_path: Path,
    *,
    tag_lines: tuple[str, ...],
    extra_entries: dict[str, bytes] | None = None,
) -> Path:
    """Create a synthetic wheel archive containing WHEEL, METADATA, RECORD, and server script entries."""
    dist_info = "vertebra_server-0.12.0.dist-info"
    wheel_text = "Wheel-Version: 1.0\nGenerator: maturin (1.8.3)\nRoot-Is-Purelib: false\n" + "".join(
        f"Tag: {tag}\n" for tag in tag_lines
    )
    entries: dict[str, bytes] = {
        "vertebra/server/__init__.py": b"",
        "vertebra_server-0.12.0.data/scripts/vertebra-server": b"\x7fELF-SERVER",
        f"{dist_info}/METADATA": b"Metadata-Version: 2.4\nName: vertebra-server\nVersion: 0.12.0\n",
        f"{dist_info}/WHEEL": wheel_text.encode("utf-8"),
    }
    if extra_entries:
        entries.update(extra_entries)

    record_buf = io.StringIO()
    writer = csv.writer(record_buf, lineterminator="\n")
    for member, payload in entries.items():
        digest = base64.urlsafe_b64encode(hashlib.sha256(payload).digest()).rstrip(b"=").decode("ascii")
        writer.writerow([member, f"sha256={digest}", str(len(payload))])
    record_name = f"{dist_info}/RECORD"
    writer.writerow([record_name, "", ""])
    entries[record_name] = record_buf.getvalue().encode("utf-8")

    wheel_path.parent.mkdir(parents=True, exist_ok=True)
    with zipfile.ZipFile(wheel_path, "w") as archive:
        for member, payload in entries.items():
            info = zipfile.ZipInfo(member)
            if member.endswith("/vertebra-server"):
                info.external_attr = 0o755 << 16
            archive.writestr(info, payload)
    return wheel_path


@pytest.mark.parametrize(
    ("src_name", "tag_lines", "python_tag", "abi_tag", "expected_name", "expected_tags"),
    [
        (
            "vertebra_server-0.12.0-py3-none-manylinux_2_17_x86_64.manylinux2014_x86_64.whl",
            ("py3-none-manylinux_2_17_x86_64", "py3-none-manylinux2014_x86_64"),
            "cp312",
            "cp312",
            "vertebra_server-0.12.0-cp312-cp312-manylinux_2_17_x86_64.manylinux2014_x86_64.whl",
            ["Tag: cp312-cp312-manylinux_2_17_x86_64", "Tag: cp312-cp312-manylinux2014_x86_64"],
        ),
        (
            "vertebra_server-0.12.0-py3-none-macosx_11_0_arm64.whl",
            ("py3-none-macosx_11_0_arm64",),
            "cp314",
            "cp314t",
            "vertebra_server-0.12.0-cp314-cp314t-macosx_11_0_arm64.whl",
            ["Tag: cp314-cp314t-macosx_11_0_arm64"],
        ),
        (
            "vertebra_server-0.12.0-py3-none-win_amd64.whl",
            ("py3-none-win_amd64",),
            "cp315",
            "cp315t",
            "vertebra_server-0.12.0-cp315-cp315t-win_amd64.whl",
            ["Tag: cp315-cp315t-win_amd64"],
        ),
    ],
)
def test_retag_server_wheel_updates_filename_wheel_tags_and_record(
    tmp_path: Path,
    src_name: str,
    tag_lines: tuple[str, ...],
    python_tag: str,
    abi_tag: str,
    expected_name: str,
    expected_tags: list[str],
) -> None:
    """Verify retag_server_wheel updates wheel filename, WHEEL Tag lines, and RECORD sha256 digests."""
    src_wheel = _write_server_wheel_with_record(tmp_path / src_name, tag_lines=tag_lines)
    retagged = retag_server_wheel(src_wheel, python_tag=python_tag, abi_tag=abi_tag)

    assert retagged == tmp_path / expected_name
    assert retagged.is_file()
    assert not src_wheel.exists()

    with zipfile.ZipFile(retagged) as archive:
        wheel_bytes = archive.read("vertebra_server-0.12.0.dist-info/WHEEL")
        wheel_lines = wheel_bytes.decode("utf-8").splitlines()
        assert [line for line in wheel_lines if line.startswith("Tag:")] == expected_tags

        expected_digest = base64.urlsafe_b64encode(hashlib.sha256(wheel_bytes).digest()).rstrip(b"=").decode("ascii")
        record_rows = list(
            csv.reader(io.StringIO(archive.read("vertebra_server-0.12.0.dist-info/RECORD").decode("utf-8")))
        )
        wheel_row = next(row for row in record_rows if row[0] == "vertebra_server-0.12.0.dist-info/WHEEL")
        assert wheel_row == [
            "vertebra_server-0.12.0.dist-info/WHEEL",
            f"sha256={expected_digest}",
            str(len(wheel_bytes)),
        ]
        assert record_rows[-1] == ["vertebra_server-0.12.0.dist-info/RECORD", "", ""]


def test_verify_macos_wheel_dependencies_inspects_data_scripts_server_binary(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify verify_macos_wheel_dependencies inspects .data/scripts/vertebra-server binaries."""
    mac_target = ServerBinaryTarget.from_host(python_version="3.14t", target_platform="darwin", archflags="-arch arm64")
    builder = ServerBinaryBuilder(repo_root=tmp_path, target=mac_target)
    wheel = _write_server_wheel_with_record(
        tmp_path / "vertebra_server-0.12.0-cp314-cp314t-macosx_11_0_arm64.whl",
        tag_lines=("cp314-cp314t-macosx_11_0_arm64",),
    )

    inspected_members: list[str] = []

    def _fake_otool_ok(cmd: list[str], **_kwargs: object) -> SimpleNamespace:
        inspected_members.append(Path(cmd[2]).as_posix())
        if cmd[:2] == ["otool", "-L"]:
            return SimpleNamespace(
                returncode=0,
                stdout="vertebra-server:\n\t@rpath/libpython3.14t.dylib (compatibility version 3.14.0)\n\t/usr/lib/libSystem.B.dylib\n",
                stderr="",
            )
        return SimpleNamespace(returncode=0, stdout="vertebra-server:\n", stderr="")

    monkeypatch.setattr("tools.scripts.build_server_binary.subprocess.run", _fake_otool_ok)
    builder.verify_macos_wheel_dependencies(wheel)
    assert any(item.endswith(".data/scripts/vertebra-server") for item in inspected_members)

    def _fake_otool_bad(cmd: list[str], **_kwargs: object) -> SimpleNamespace:
        if cmd[:2] == ["otool", "-L"]:
            return SimpleNamespace(
                returncode=0,
                stdout="vertebra-server:\n\t/opt/homebrew/opt/openssl@3/lib/libssl.3.dylib\n",
                stderr="",
            )
        return SimpleNamespace(returncode=0, stdout="vertebra-server:\n", stderr="")

    monkeypatch.setattr("tools.scripts.build_server_binary.subprocess.run", _fake_otool_bad)
    with pytest.raises(RuntimeError, match=r"libssl\.3\.dylib"):
        builder.verify_macos_wheel_dependencies(wheel)


def test_repair_server_wheel_platform_paths_and_cli(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify repair-server-wheel handles Linux, macOS @rpath patching, and Windows with/without .pyd."""
    linux_in = _write_server_wheel_with_record(
        tmp_path / "in_linux" / "vertebra_server-0.12.0-py3-none-linux_x86_64.whl",
        tag_lines=("py3-none-linux_x86_64",),
    )
    linux_out = tmp_path / "out_linux"
    linux_cmds: list[list[str]] = []

    def _fake_linux_run(cmd: list[str], **_kwargs: object) -> SimpleNamespace:
        linux_cmds.append(list(cmd))
        dest_dir = Path(cmd[cmd.index("-w") + 1])
        repaired_whl = dest_dir / "vertebra_server-0.12.0-py3-none-manylinux_2_17_x86_64.whl"
        _write_server_wheel_with_record(repaired_whl, tag_lines=("py3-none-manylinux_2_17_x86_64",))
        return SimpleNamespace(returncode=0, stdout="", stderr="")

    monkeypatch.setattr("tools.scripts.build_server_binary.subprocess.run", _fake_linux_run)
    rc = build_server_binary_mod.main(
        [
            "repair-server-wheel",
            "--repo-root",
            str(tmp_path),
            "--python-version",
            "3.12",
            "--platform",
            "linux",
            "-w",
            str(linux_out),
            str(linux_in),
        ]
    )
    assert rc == 0
    assert linux_cmds[0][:2] == ["auditwheel", "repair"]
    assert (linux_out / "vertebra_server-0.12.0-cp312-cp312-manylinux_2_17_x86_64.whl").is_file()

    mac_in = _write_server_wheel_with_record(
        tmp_path / "in_mac" / "vertebra_server-0.12.0-py3-none-macosx_11_0_arm64.whl",
        tag_lines=("py3-none-macosx_11_0_arm64",),
    )
    mac_out = tmp_path / "out_mac"
    mac_cmds: list[list[str]] = []

    def _fake_mac_run(cmd: list[str], **_kwargs: object) -> SimpleNamespace:
        mac_cmds.append(list(cmd))
        if cmd[0] == "otool" and cmd[1] == "-L":
            if Path(cmd[2]).read_bytes() == b"MACH-O-PATCHED":
                stdout = "vertebra-server:\n\t@rpath/libpython3.14t.dylib\n\t/usr/lib/libSystem.B.dylib\n"
            else:
                stdout = "vertebra-server:\n\t/Library/Frameworks/PythonT.framework/Versions/3.14/PythonT\n"
            return SimpleNamespace(returncode=0, stdout=stdout, stderr="")
        if cmd[0] == "otool" and cmd[1] == "-D":
            return SimpleNamespace(returncode=0, stdout="vertebra-server:\n", stderr="")
        if cmd[0] == "otool" and cmd[1] == "-l":
            return SimpleNamespace(returncode=0, stdout="", stderr="")
        if cmd[0] == "install_name_tool":
            Path(cmd[-1]).write_bytes(b"MACH-O-PATCHED")
            return SimpleNamespace(returncode=0, stdout="", stderr="")
        if cmd[0] == "codesign":
            return SimpleNamespace(returncode=0, stdout="", stderr="")
        if cmd[0] == "delocate-wheel":
            input_whl = Path(cmd[-1])
            dest_dir = Path(cmd[cmd.index("-w") + 1])
            with zipfile.ZipFile(input_whl) as archive:
                assert archive.read("vertebra_server-0.12.0.data/scripts/vertebra-server") == b"MACH-O-PATCHED"
            (dest_dir / input_whl.name).write_bytes(input_whl.read_bytes())
            return SimpleNamespace(returncode=0, stdout="", stderr="")
        raise AssertionError(f"Unexpected macOS command: {cmd}")

    monkeypatch.setattr("tools.scripts.build_server_binary.subprocess.run", _fake_mac_run)
    mac_target = ServerBinaryTarget.from_host(python_version="3.14t", target_platform="darwin", archflags="-arch arm64")
    mac_retagged = ServerBinaryBuilder(repo_root=tmp_path, target=mac_target).repair_server_wheel(
        mac_in,
        mac_out,
        delocate_archs="arm64",
    )
    assert mac_retagged == mac_out / "vertebra_server-0.12.0-cp314-cp314t-macosx_11_0_arm64.whl"
    assert mac_retagged.is_file()
    assert any(cmd[0] == "install_name_tool" and "@rpath/libpython3.14t.dylib" in cmd for cmd in mac_cmds)
    assert any(
        cmd[0] == "install_name_tool" and "-add_rpath" in cmd and "@loader_path/../python/lib" in cmd
        for cmd in mac_cmds
    )
    assert any(cmd[0] == "codesign" for cmd in mac_cmds)
    assert any(cmd[0] == "delocate-wheel" and "--require-archs" in cmd and "arm64" in cmd for cmd in mac_cmds)

    win_no_pyd = _write_server_wheel_with_record(
        tmp_path / "in_win" / "vertebra_server-0.12.0-py3-none-win_amd64.whl",
        tag_lines=("py3-none-win_amd64",),
    )
    win_out_no_pyd = tmp_path / "out_win_no_pyd"
    win_cmds: list[list[str]] = []

    def _record_win_cmd(cmd: list[str], **_kw: object) -> SimpleNamespace:
        win_cmds.append(list(cmd))
        return SimpleNamespace(returncode=0, stdout="", stderr="")

    monkeypatch.setattr("tools.scripts.build_server_binary.subprocess.run", _record_win_cmd)
    win_target = ServerBinaryTarget.from_host(python_version="3.13", target_platform="windows", archflags="")
    win_retagged = ServerBinaryBuilder(repo_root=tmp_path, target=win_target).repair_server_wheel(
        win_no_pyd,
        win_out_no_pyd,
    )
    assert win_cmds == []
    assert win_retagged == win_out_no_pyd / "vertebra_server-0.12.0-cp313-cp313-win_amd64.whl"
    assert win_retagged.is_file()

    win_with_pyd = _write_server_wheel_with_record(
        tmp_path / "in_win_pyd" / "vertebra_server-0.12.0-py3-none-win_amd64.whl",
        tag_lines=("py3-none-win_amd64",),
        extra_entries={"vertebra/_extra.cp313-win_amd64.pyd": b"MZ"},
    )
    win_out_pyd = tmp_path / "out_win_pyd"

    def _fake_delvewheel(cmd: list[str], **_kwargs: object) -> SimpleNamespace:
        win_cmds.append(list(cmd))
        dest_dir = Path(cmd[cmd.index("-w") + 1])
        (dest_dir / win_with_pyd.name).write_bytes(win_with_pyd.read_bytes())
        return SimpleNamespace(returncode=0, stdout="", stderr="")

    monkeypatch.setattr("tools.scripts.build_server_binary.subprocess.run", _fake_delvewheel)
    win_pyd_retagged = ServerBinaryBuilder(repo_root=tmp_path, target=win_target).repair_server_wheel(
        win_with_pyd,
        win_out_pyd,
    )
    assert win_cmds[0][:4] == ["delvewheel", "repair", "--namespace-pkg", "vertebra"]
    assert win_pyd_retagged == win_out_pyd / "vertebra_server-0.12.0-cp313-cp313-win_amd64.whl"
    assert win_pyd_retagged.is_file()


def test_build_ci_wheels_retags_server_wheel(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify build_ci_distributions retags vertebra_server wheels to match the active Python ABI."""
    wheel_dir = tmp_path / "dist" / "wheels"
    monkeypatch.setattr(build_ci_wheels_mod, "_resolve_maturin_executable", lambda _py: "maturin")

    def _fake_maturin_run(cmd: list[str], **_kwargs: object) -> subprocess.CompletedProcess[str]:
        wheel_dir.mkdir(parents=True, exist_ok=True)
        _write_server_wheel_with_record(
            wheel_dir / "vertebra_server-0.12.0-py3-none-linux_x86_64.whl",
            tag_lines=("py3-none-linux_x86_64",),
        )
        return subprocess.CompletedProcess(cmd, 0)

    monkeypatch.setattr("tools.scripts.build_ci_wheels.subprocess.run", _fake_maturin_run)

    built = build_ci_wheels_mod.build_ci_distributions(
        tmp_path,
        wheel_dir=wheel_dir,
        packages=("server",),
    )
    expected_ft = bool(sysconfig.get_config_var("Py_GIL_DISABLED"))
    expected_target = ServerBinaryTarget.from_host(free_threaded=expected_ft)
    assert len(built) == 1
    assert (
        built[0].name
        == f"vertebra_server-0.12.0-{expected_target.python_tag}-{expected_target.abi_tag}-linux_x86_64.whl"
    )
    assert built[0].is_file()


@pytest.mark.parametrize(
    ("python_version", "free_threaded", "expected_ft"),
    [
        (None, None, True),
        ("3.12", None, False),
        ("3.14t", None, True),
        ("3.14", True, True),
        ("3.14t", False, False),
    ],
)
def test_from_host_explicit_python_version_ignores_host_gil_disabled(
    monkeypatch: pytest.MonkeyPatch,
    python_version: str | None,
    free_threaded: bool | None,
    expected_ft: bool,
) -> None:
    """Explicit python_version without a t suffix does not inherit host Py_GIL_DISABLED."""
    monkeypatch.setattr("tools.scripts.build_server_binary.sysconfig.get_config_var", lambda _name: 1)
    target = ServerBinaryTarget.from_host(python_version=python_version, free_threaded=free_threaded)
    assert target.free_threaded is expected_ft


@pytest.mark.parametrize(
    ("python_version", "expected_abi"),
    [
        ("3.12", "cp312"),
        ("3.14t", "cp314t"),
    ],
)
def test_link_build_python_creates_and_replaces_abi_symlink(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    python_version: str,
    expected_abi: str,
) -> None:
    """Verify link-build-python creates and atomically replaces ABI-named shared-Python symlinks."""
    first_py = tmp_path / "py-first"
    second_py = tmp_path / "py-second"
    first_py.write_text("", encoding="utf-8")
    second_py.write_text("", encoding="utf-8")
    selected = {"path": first_py}

    def _fake_select(_self: ServerBinaryBuilder, _candidate: str | Path | None = None) -> Path:
        return selected["path"]

    monkeypatch.setattr(ServerBinaryBuilder, "select_build_python", _fake_select)
    link_dir = tmp_path / "shared-py"

    rc = build_server_binary_mod.main(
        [
            "link-build-python",
            str(link_dir),
            "--repo-root",
            str(tmp_path),
            "--python-version",
            python_version,
            "--platform",
            "linux",
        ]
    )
    assert rc == 0
    link_path = link_dir / expected_abi
    assert link_path.is_symlink()
    assert link_path.resolve() == first_py.resolve()

    selected["path"] = second_py
    rc = build_server_binary_mod.main(
        [
            "link-build-python",
            str(link_dir),
            "--repo-root",
            str(tmp_path),
            "--python-version",
            python_version,
            "--platform",
            "linux",
        ]
    )
    assert rc == 0
    assert link_path.resolve() == second_py.resolve()
    assert sorted(p.name for p in link_dir.iterdir()) == [expected_abi]


def test_link_build_python_propagates_missing_shared_python(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify link-build-python raises SystemExit when no shared Python is available."""

    def _fail_select(_self: ServerBinaryBuilder, _candidate: str | Path | None = None) -> Path:
        msg = "no shared python"
        raise SystemExit(msg)

    monkeypatch.setattr(ServerBinaryBuilder, "select_build_python", _fail_select)
    builder = ServerBinaryBuilder(
        repo_root=tmp_path,
        target=ServerBinaryTarget.from_host(python_version="3.12", target_platform="linux"),
    )
    with pytest.raises(SystemExit, match="no shared python"):
        builder.link_build_python(tmp_path / "shared-py")


def test_release_workflow_owns_release_environment_and_linux_server_python_overrides() -> None:
    """Verify release.yaml is the sole release workflow and maps every ABI to a shared Python symlink."""
    repo_root = Path(__file__).resolve().parents[4]
    workflows_dir = repo_root / ".github" / "workflows"
    release_triggers: list[str] = []
    release_env_owners: list[tuple[str, str]] = []
    for wf_path in sorted(workflows_dir.glob("*.y*ml")):
        data = yaml.safe_load(wf_path.read_text(encoding="utf-8"))
        on_block = data.get("on", data.get(True, {}))
        if isinstance(on_block, dict) and "release" in on_block:
            release_triggers.append(wf_path.name)
        for job_id, job in data.get("jobs", {}).items():
            env_spec = job.get("environment")
            env_name = env_spec.get("name") if isinstance(env_spec, dict) else env_spec
            if env_name == "release":
                release_env_owners.append((wf_path.name, job_id))

    assert release_triggers == ["release.yaml"]
    assert release_env_owners == [("release.yaml", "approve_release")]

    release_wf = yaml.safe_load((workflows_dir / "release.yaml").read_text(encoding="utf-8"))
    canary_job = release_wf["jobs"]["build_core_canary"]
    abis = [token.split("-", 1)[0] for token in canary_job["env"]["CIBW_BUILD"].split()]
    server_step = next(step for step in canary_job["steps"] if step.get("name") == "Build server wheels")
    server_env = server_step["env"]
    assert "uv python install" in server_env["CIBW_BEFORE_ALL_LINUX"]
    assert "link-build-python /tmp/cibw-shared-py" in server_env["CIBW_BEFORE_BUILD_LINUX"]

    server_pyproject = tomllib.loads((repo_root / "crates" / "vertebra-http" / "pyproject.toml").read_text("utf-8"))
    overrides = server_pyproject["tool"]["cibuildwheel"]["overrides"]
    override_map = {
        entry["select"]: entry["config-settings"]["maturin.build-args"] for entry in overrides if "select" in entry
    }
    assert override_map == {f"{abi}-*linux*": f"--interpreter=/tmp/cibw-shared-py/{abi}" for abi in abis}

    for wf_path in sorted(workflows_dir.glob("*.y*ml")):
        data = yaml.safe_load(wf_path.read_text(encoding="utf-8"))
        for job_id, job in data.get("jobs", {}).items():
            if job.get("runs-on") == "ubuntu-slim":
                uses = [str(step.get("uses", "")) for step in job.get("steps", [])]
                assert not any(ref.startswith("pypa/gh-action-pypi-publish@") for ref in uses), (
                    f"{wf_path.name}:{job_id} uses gh-action-pypi-publish on ubuntu-slim without Docker"
                )

    verify_dists = release_wf["jobs"]["verify_dists"]
    upload_release = release_wf["jobs"]["upload_release"]
    upload_pypi = release_wf["jobs"]["upload_pypi"]
    test_wheels = release_wf["jobs"]["test_wheels"]
    assert verify_dists["runs-on"] == "ubuntu-latest"
    assert upload_release["runs-on"] == "ubuntu-latest"
    assert upload_pypi["runs-on"] == "ubuntu-latest"
    assert upload_pypi["environment"]["name"] == "pypi-${{ matrix.package }}"
    publish_refs = [
        step["uses"]
        for step in upload_pypi["steps"]
        if str(step.get("uses", "")).startswith("pypa/gh-action-pypi-publish@")
    ]
    assert len(publish_refs) == 1
    assert re.fullmatch(r"pypa/gh-action-pypi-publish@[0-9a-f]{40}", publish_refs[0])

    on_block = release_wf.get("on", release_wf.get(True, {}))
    dispatch_inputs = on_block["workflow_dispatch"]["inputs"]
    assert dispatch_inputs["include_macos_x86_64"]["type"] == "boolean"
    assert dispatch_inputs["include_macos_x86_64"]["default"] is True
    assert dispatch_inputs["publish_release_tag"]["type"] == "string"
    assert dispatch_inputs["publish_release_tag"]["default"] == ""
    assert dispatch_inputs["resume_run_id"]["type"] == "string"
    assert dispatch_inputs["resume_run_id"]["default"] == ""

    canary_platforms = {
        (entry["os"], entry["arch"], entry["libc"]) for entry in canary_job["strategy"]["matrix"]["platform"]
    }
    assert ("ubuntu-latest", "x86_64", "musllinux") in canary_platforms
    assert ("ubuntu-24.04-arm", "aarch64", "musllinux") in canary_platforms
    assert ("windows-11-arm", "ARM64", "default") in canary_platforms
    assert "github.event_name != 'workflow_dispatch'" in canary_job["env"]["CIBW_ARCHS_MACOS"]
    assert "resume_run_id" in str(release_wf["jobs"]["validate_release_manifest"]["if"])
    assert "resume_run_id" in str(test_wheels["if"])
    assert "resume_run_id" in str(verify_dists["if"])
    assert "publish_release_tag" in str(release_wf["jobs"]["approve_release"]["if"])
    assert "resume_run_id" in str(release_wf["jobs"]["approve_release"]["if"])
    assert "publish_release_tag" in str(upload_pypi["if"])
    assert "resume_run_id" in str(upload_pypi["if"])
    upload_release_if = str(upload_release["if"])
    assert "github.event_name == 'release'" in upload_release_if
    assert "inputs.resume_run_id != ''" in upload_release_if
    assert "inputs.publish_release_tag != ''" in upload_release_if
    assert "needs.verify_dists.result == 'success'" in upload_release_if
    assert "needs.approve_release.result == 'success'" in upload_release_if
    for job_name, job_cfg in (
        ("test_wheels", test_wheels),
        ("verify_dists", verify_dists),
        ("upload_release", upload_release),
        ("upload_pypi", upload_pypi),
    ):
        assert job_cfg["permissions"]["actions"] == "read", f"{job_name} must grant actions: read for resume_run_id"

    attach_step = next(
        step for step in upload_release["steps"] if str(step.get("uses", "")).startswith("softprops/action-gh-release@")
    )
    assert "inputs.publish_release_tag" in str(attach_step["with"]["tag_name"])

    nested_heredoc_re = re.compile(r"(?:<\(|\$\()[^\n]*<<")
    workflow_files = [
        *sorted(workflows_dir.glob("*.y*ml")),
        *sorted((repo_root / ".github" / "actions").glob("*/action.yml")),
    ]
    for wf_path in workflow_files:
        data = yaml.safe_load(wf_path.read_text(encoding="utf-8"))
        step_groups = [
            (job_id, job.get("steps", [])) for job_id, job in data.get("jobs", {}).items() if isinstance(job, dict)
        ]
        if isinstance(data.get("runs"), dict):
            step_groups.append(("action", data["runs"].get("steps", [])))
        for owner, steps in step_groups:
            for step in steps:
                run_script = step.get("run")
                if isinstance(run_script, str):
                    assert nested_heredoc_re.search(run_script) is None, (
                        f"{wf_path.name}:{owner} nests a heredoc inside <(...) or $(...), which breaks macOS Bash 3.2"
                    )


def test_install_prebuilt_wheels_links_editable_source_for_subprocesses(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify editable prebuilt installs drop copied site-packages modules so subprocesses import live python."""
    repo_root = tmp_path / "repo"
    src_pkg = repo_root / "python" / "vertebra"
    src_pkg.mkdir(parents=True)
    (src_pkg / "__init__.py").write_text('ORIGIN = "src"\n', encoding="utf-8")

    wheel_dir = tmp_path / "wheels"
    wheel_dir.mkdir()
    wheel_path = wheel_dir / "vertebra_core-0.13.0-cp312-cp312-linux_x86_64.whl"
    with zipfile.ZipFile(wheel_path, "w") as archive:
        archive.writestr("vertebra/__init__.py", 'ORIGIN = "wheel"\n')
        archive.writestr("vertebra/_vertebra.cpython-312-x86_64-linux-gnu.so", b"NATIVE")

    venv_dir = tmp_path / "venv"
    subprocess.run([sys.executable, "-m", "venv", "--without-pip", str(venv_dir)], check=True)
    venv_python = venv_dir / ("Scripts/python.exe" if sys.platform == "win32" else "bin/python")
    purelib = Path(
        subprocess.check_output(
            [str(venv_python), "-c", "import sysconfig; print(sysconfig.get_path('purelib'))"],
            text=True,
        ).strip()
    )

    real_run = subprocess.run

    def _fake_run(
        cmd: list[str],
        *,
        capture_output: bool = False,
        text: bool = False,
        check: bool = False,
        cwd: Path | None = None,
    ) -> subprocess.CompletedProcess[str] | subprocess.CompletedProcess[bytes]:
        if len(cmd) >= 4 and cmd[1:4] == ["-m", "pip", "install"]:
            with zipfile.ZipFile(wheel_path) as archive:
                archive.extractall(purelib)
            return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")
        if text:
            return real_run(cmd, capture_output=capture_output, text=True, check=check, cwd=cwd)
        return real_run(cmd, capture_output=capture_output, text=False, check=check, cwd=cwd)

    monkeypatch.setattr("tools.scripts.build_ci_wheels.shutil.which", lambda _name: None)
    monkeypatch.setattr("tools.scripts.build_ci_wheels.subprocess.run", _fake_run)

    build_ci_wheels_mod.install_prebuilt_wheels(
        repo_root,
        wheel_dir=wheel_dir,
        packages=("core",),
        python_bin=venv_python,
        stage_editable=True,
    )
    assert not (purelib / "vertebra").exists()
    expected_pth = f"{(repo_root / 'python').resolve()}\n"
    assert (purelib / "_vertebra_editable.pth").read_text(encoding="utf-8") == expected_pth
    assert (src_pkg / "_vertebra.cpython-312-x86_64-linux-gnu.so").read_bytes() == b"NATIVE"

    editable_out = real_run(
        [str(venv_python), "-c", "import vertebra; print(vertebra.ORIGIN)"],
        capture_output=True,
        text=True,
        check=True,
        cwd=tmp_path,
    )
    assert editable_out.stdout.strip() == "src"

    build_ci_wheels_mod.install_prebuilt_wheels(
        repo_root,
        wheel_dir=wheel_dir,
        packages=("core",),
        python_bin=venv_python,
        stage_editable=False,
    )
    assert not (purelib / "_vertebra_editable.pth").exists()
    assert (purelib / "vertebra" / "__init__.py").exists()

    wheel_out = real_run(
        [str(venv_python), "-c", "import vertebra; print(vertebra.ORIGIN)"],
        capture_output=True,
        text=True,
        check=True,
        cwd=tmp_path,
    )
    assert wheel_out.stdout.strip() == "wheel"


def test_sync_editable_pth_deduplicates_purelib_and_platlib(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify _sync_editable_pth clears split purelib/platlib copies and avoids duplicating .pth files."""
    src_py = tmp_path / "python"
    src_py.mkdir(parents=True)
    purelib = tmp_path / "purelib"
    platlib = tmp_path / "platlib"
    for site_dir in (purelib, platlib):
        (site_dir / "vertebra").mkdir(parents=True)
        (site_dir / "vertebra" / "__init__.py").write_text("", encoding="utf-8")
    (platlib / "_vertebra_editable.pth").write_text("stale\n", encoding="utf-8")

    monkeypatch.setattr(
        "tools.scripts.build_ci_wheels.subprocess.run",
        lambda cmd, **_kw: SimpleNamespace(stdout=json.dumps([str(purelib), str(platlib), str(src_py)])),
    )

    build_ci_wheels_mod._sync_editable_pth(tmp_path / "python", src_py, enabled=True)
    assert not (purelib / "vertebra").exists()
    assert not (platlib / "vertebra").exists()
    assert (purelib / "_vertebra_editable.pth").read_text(encoding="utf-8") == f"{src_py.resolve()}\n"
    assert not (platlib / "_vertebra_editable.pth").exists()

    build_ci_wheels_mod._sync_editable_pth(tmp_path / "python", src_py, enabled=False)
    assert not (purelib / "_vertebra_editable.pth").exists()


def test_repack_python_wheels_refreshes_sources_and_preserves_binaries(tmp_path: Path) -> None:
    """Verify repack replaces stale wheel modules, drops deleted files, and keeps compiled binaries."""
    repo_root = Path(__file__).resolve().parents[4]
    wheel_dir = tmp_path / "wheels"
    wheel_dir.mkdir()
    core_wheel = wheel_dir / "vertebra_core-0.14.0-cp312-cp312-linux_x86_64.whl"
    server_wheel = wheel_dir / "vertebra_server-0.14.0-cp312-cp312-linux_x86_64.whl"
    with zipfile.ZipFile(core_wheel, "w") as zf:
        zf.writestr("vertebra/_vertebra.cpython-312-x86_64-linux-gnu.so", b"ELF-CORE")
        zf.writestr("vertebra/__init__.py", "stale = True\n")
        zf.writestr("vertebra/deleted_module.py", "gone = True\n")
        zf.writestr(
            "vertebra_core-0.14.0.dist-info/METADATA",
            "Name: vertebra-core\nVersion: 0.14.0\nRequires-Dist: msgspec>=0.23.0\n",
        )
        zf.writestr("vertebra_core-0.14.0.dist-info/RECORD", "")
    with zipfile.ZipFile(server_wheel, "w") as zf:
        zf.writestr("vertebra_server-0.14.0.data/scripts/vertebra-server", b"ELF-SRV")
        zf.writestr("vertebra_server-0.14.0.data/scripts/vtb", b"ELF-VTB")
        zf.writestr("vertebra/framework/stale.py", "gone = True\n")
        zf.writestr(
            "vertebra_server-0.14.0.dist-info/METADATA",
            "Name: vertebra-server\nVersion: 0.14.0\nRequires-Dist: vertebra-core==0.14.0\nRequires-Dist: click>=8.1\n",
        )
        zf.writestr("vertebra_server-0.14.0.dist-info/RECORD", "")

    build_ci_wheels_mod.repack_python_wheels(repo_root, wheel_dir=wheel_dir)

    with zipfile.ZipFile(core_wheel) as zf:
        core_names = set(zf.namelist())
        assert zf.read("vertebra/_vertebra.cpython-312-x86_64-linux-gnu.so") == b"ELF-CORE"
        assert "vertebra/deleted_module.py" not in core_names
        assert zf.read("vertebra/__init__.py") == (repo_root / "python" / "vertebra" / "__init__.py").read_bytes()
        assert "vertebra/framework/__init__.py" not in core_names
        record_text = zf.read("vertebra_core-0.14.0.dist-info/RECORD").decode("utf-8")
        assert "vertebra/__init__.py,sha256=" in record_text
    with zipfile.ZipFile(server_wheel) as zf:
        server_names = set(zf.namelist())
        assert zf.read("vertebra_server-0.14.0.data/scripts/vertebra-server") == b"ELF-SRV"
        assert "vertebra/framework/stale.py" not in server_names
        assert "vertebra/framework/__init__.py" in server_names
        assert "vertebra/__init__.py" not in server_names

    core_vtb = {n for n in core_names if n.startswith("vertebra/")}
    server_vtb = {n for n in server_names if n.startswith("vertebra/")}
    assert core_vtb.isdisjoint(server_vtb)


def test_check_package_metadata_parity_passes_and_detects_drift(tmp_path: Path) -> None:
    """Verify check_package_metadata detects version, pin, Python floor, and extras drift."""
    repo_root = Path(__file__).resolve().parents[4]
    assert check_package_metadata_mod.find_parity_problems(repo_root) == []

    fake_root = tmp_path / "repo"
    (fake_root / "crates" / "vertebra-http").mkdir(parents=True)
    (fake_root / "crates" / "vertebra-sqlite").mkdir(parents=True)
    (fake_root / "python" / "vertebra").mkdir(parents=True)
    (fake_root / "js" / "vertebra-client").mkdir(parents=True)
    (fake_root / "pyproject.toml").write_text(
        '[project]\nversion = "1.0.0"\nrequires-python = ">=3.12"\n'
        '[project.optional-dependencies]\nserver = ["vertebra-server==1.0.0"]\nsqlite = ["vertebra-sqlite==1.0.0"]\n',
        encoding="utf-8",
    )
    (fake_root / "crates" / "vertebra-http" / "pyproject.toml").write_text(
        '[project]\nversion = "1.0.0"\nrequires-python = ">=3.13"\ndependencies = ["vertebra-core==0.9.0"]\n',
        encoding="utf-8",
    )
    (fake_root / "crates" / "vertebra-sqlite" / "pyproject.toml").write_text(
        '[project]\nversion = "0.9.0"\nrequires-python = ">=3.12"\ndependencies = ["vertebra-core==1.0.0"]\n',
        encoding="utf-8",
    )
    (fake_root / "python" / "vertebra" / "__init__.py").write_text('__version__ = "1.0.0"\n', encoding="utf-8")
    (fake_root / "Cargo.toml").write_text('[workspace.package]\nversion = "1.0.0"\n', encoding="utf-8")
    (fake_root / "js" / "vertebra-client" / "package.json").write_text('{"version": "0.8.0"}\n', encoding="utf-8")

    problems = "\n".join(check_package_metadata_mod.find_parity_problems(fake_root, expected_version="v1.0.0"))
    assert "requires-python" in problems
    assert "missing exact pin" in problems
    assert "optional-dependencies drift" in problems
    assert "vertebra-sqlite/pyproject.toml: version" in problems
    assert "package.json: version" in problems


def test_check_package_metadata_and_workspace_metadata(tmp_path: Path) -> None:
    """Verify check_package_metadata validates PEP 639/753 fields, Cargo inheritance, and TS package metadata."""
    repo_root = Path(__file__).resolve().parents[4]
    for pyproject in check_package_metadata_mod.iter_package_pyprojects(repo_root):
        assert check_package_metadata_mod.find_metadata_problems(pyproject) == [], pyproject
    assert check_package_metadata_mod.find_workspace_metadata_problems(repo_root) == []

    fake_root = tmp_path / "repo"
    (fake_root / "crates" / "vertebra-demo").mkdir(parents=True)
    (fake_root / "js" / "vertebra-client").mkdir(parents=True)
    (fake_root / "LICENSE").write_text("MIT\n", encoding="utf-8")
    (fake_root / "README.md").write_text("# demo\n", encoding="utf-8")
    (fake_root / "pyproject.toml").write_text(
        '[build-system]\nrequires = ["maturin>=1.12,<2"]\n'
        '[project]\nname = "demo"\nversion = "0.1.0"\ndescription = "d"\nreadme = "README.md"\n'
        'license = "MIT"\nauthors = [{ name = "A" }]\nclassifiers = ["Typing :: Typed"]\n'
        '[project.urls]\nHomepage = "https://example.com"\n',
        encoding="utf-8",
    )
    (fake_root / "crates" / "vertebra-demo" / "pyproject.toml").write_text(
        '[project]\nname = "vertebra-demo"\n',
        encoding="utf-8",
    )
    (fake_root / "crates" / "vertebra-demo" / "Cargo.toml").write_text(
        '[package]\nname = "vertebra-demo"\nlicense.workspace = true\n',
        encoding="utf-8",
    )
    (fake_root / "js" / "vertebra-client" / "package.json").write_text(
        '{"name": "@vertebra/client"}\n', encoding="utf-8"
    )

    pkg_problems = "\n".join(check_package_metadata_mod.find_metadata_problems(fake_root / "pyproject.toml"))
    assert "missing [project] license-files" in pkg_problems
    assert "missing [project] keywords" in pkg_problems
    assert "missing Development Status classifier" in pkg_problems
    assert "missing [project.urls] Repository" in pkg_problems

    ws_problems = "\n".join(check_package_metadata_mod.find_workspace_metadata_problems(fake_root))
    assert "repository.workspace = true" in ws_problems
    assert "documentation.workspace = true" in ws_problems
    assert "missing 'license'" in ws_problems


def test_verify_logo_parity_checks_usage_guides_without_requiring_landing_duplicates(tmp_path: Path) -> None:
    """Verify logo validation covers docs/usage/ blocks while keeping landing-page blocks optional."""
    repo_root = Path(__file__).resolve().parents[4]
    assert (
        verify_docs_artifacts_mod.verify_logo_parity(
            readme_path=repo_root / "README.md",
            docs_dir=repo_root / "docs",
        )
        == []
    )

    docs_dir = tmp_path / "docs"
    for subdir in ("protocols", "frameworks", "databases", "storage"):
        (docs_dir / "assets" / "logos" / subdir).mkdir(parents=True)
        (docs_dir / "assets" / "logos" / subdir / "sample.svg").write_text("<svg/>", encoding="utf-8")
    (docs_dir / "usage").mkdir(parents=True)
    (docs_dir / "index.md").write_text("# Home\n", encoding="utf-8")
    (tmp_path / "README.md").write_text("# Repo\n", encoding="utf-8")
    (docs_dir / "usage" / "server-and-workers.md").write_text(
        '<!-- logos:protocols --><img src="../assets/logos/protocols/sample.svg"><!-- /logos:protocols -->\n'
        '<!-- logos:frameworks --><img src="../assets/logos/frameworks/sample.svg"><!-- /logos:frameworks -->\n',
        encoding="utf-8",
    )
    (docs_dir / "usage" / "databases.md").write_text(
        '<!-- logos:databases --><img src="../assets/logos/databases/sample.svg"><!-- /logos:databases -->\n',
        encoding="utf-8",
    )
    (docs_dir / "usage" / "storage.md").write_text(
        '<!-- logos:storage --><img src="../assets/logos/storage/missing.svg"><!-- /logos:storage -->\n',
        encoding="utf-8",
    )

    violations = verify_docs_artifacts_mod.verify_logo_parity(
        readme_path=tmp_path / "README.md",
        docs_dir=docs_dir,
    )
    assert len(violations) == 1
    assert "missing.svg" in violations[0]
