"""Unit tests for tools.pgo Rust and CPython PGO tooling."""

import os
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest
from tools.pgo import python_pgo as tools_python_pgo
from tools.pgo import rust_pgo as tools_rust_pgo
from tools.pgo.python_pgo import (
    CPYTHON_PGO_FLAGS,
    PLATFORM_MATRIX,
    PythonBuildInfo,
    check_pgo_availability,
    detect_python_build,
    get_platform_support,
)
from tools.pgo.rust_pgo import (
    EXTENSION_MANIFESTS,
    PGOPipelineResult,
    RustPGOConfig,
    build_flags,
    build_instrumented_extensions,
    build_optimized,
    build_optimized_extension,
    build_optimized_extensions,
    check_profdata_size,
    discover_extension_manifests,
    extension_module_name,
    find_llvm_profdata,
    merge_profiles,
    resolve_cargo_release_dir,
    run_default_pgo_workload,
    run_pgo_pipeline,
    validate_profdata,
)

from vertebra.utils.serializers import decode_json

_REPO_ROOT = Path(__file__).resolve().parents[6]


def test_rust_and_python_pgo_tooling(tmp_path: Path) -> None:
    """Verify RustPGOConfig flag generation, profraw validation, and CPython PGO inspection."""
    profile_dir = tmp_path / "profiles"
    cfg = RustPGOConfig(crate_name="vertebra-http", profile_dir=profile_dir)

    gen_flags = build_flags(cfg, pgo_mode="generate", target_cpu="native")
    assert f"-Cprofile-generate={profile_dir}" in gen_flags
    assert "-Ctarget-cpu=native" in gen_flags

    profdata_file = tmp_path / "merged.profdata"
    use_flags = build_flags(cfg, pgo_mode="use", profdata_path=profdata_file, target_cpu="generic")
    assert f"-Cprofile-use={profdata_file}" in use_flags
    assert "-Cllvm-args=-pgo-warn-missing-function" in use_flags
    assert "-Ctarget-cpu=generic" in use_flags

    with pytest.raises(ValueError, match="profdata_path is required"):
        build_flags(cfg, pgo_mode="use", profdata_path=None)

    assert check_profdata_size(profdata_file) == 0
    with pytest.raises(FileNotFoundError, match=r"No \.profraw files"):
        merge_profiles(profile_dir, profdata_file, llvm_profdata="llvm-profdata")

    py_info = detect_python_build()
    assert isinstance(py_info, PythonBuildInfo)
    assert py_info.version
    avail = check_pgo_availability()
    assert {"pgo", "lto", "bolt", "debug", "tail_call_interp", "jit_available", "jit_enabled", "free_threaded"} <= set(
        avail.keys()
    )
    assert "--enable-optimizations" in CPYTHON_PGO_FLAGS
    assert "--with-tail-call-interp" in CPYTHON_PGO_FLAGS
    assert "--enable-experimental-jit" in CPYTHON_PGO_FLAGS
    assert len(PLATFORM_MATRIX) >= 4
    support = get_platform_support()
    assert support.cpython_pgo is True


def test_python_build_info_detects_315_tail_call_jit_freethreaded_and_frame_pointers(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify PythonBuildInfo detects Python 3.15 tail-call interpreter, JIT, free-threading, and frame pointers."""
    mod = tools_python_pgo
    synthetic_vars = {
        "CONFIG_ARGS": "'--enable-optimizations' '--with-lto' '--with-tail-call-interp' '--enable-experimental-jit'",
        "Py_TAIL_CALL_INTERP": "1",
        "Py_GIL_DISABLED": "1",
        "CFLAGS_NODIST": "-fno-omit-frame-pointer -mno-omit-leaf-frame-pointer",
    }
    fake_jit = SimpleNamespace(is_available=lambda: True, is_enabled=lambda: True)

    monkeypatch.setattr(mod, "_query_sysconfig", lambda _exe: dict(synthetic_vars))
    monkeypatch.setattr(mod, "_query_version", lambda _exe: "3.15.0rc3")
    monkeypatch.setattr("tools.pgo.python_pgo.sys._jit", fake_jit, raising=False)
    info = mod.detect_python_build()
    assert info.version == "3.15.0rc3"
    assert info.is_pgo is True
    assert info.is_lto is True
    assert info.is_tail_call_interp is True
    assert info.is_jit_available is True
    assert info.is_jit_enabled is True
    assert info.is_free_threaded is True
    assert info.has_frame_pointers is True


def test_resolve_cargo_release_dir_and_multi_extension_manifests(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify CARGO_TARGET_DIR resolution, discovered workspace manifests, and multi-extension maturin invocations."""
    cfg = RustPGOConfig(profile_dir=tmp_path / "raw")
    assert cfg.manifest_path.is_file()
    repo_root = _REPO_ROOT
    rs_root = repo_root / "src" / "rs"
    expected_optional = sorted(
        p.parent / "Cargo.toml"
        for p in rs_root.glob("vertebra-*/pyproject.toml")
        if (p.parent / "Cargo.toml").is_file()
    )
    assert expected_optional
    assert (rs_root / "vertebra-py" / "Cargo.toml", *expected_optional) == EXTENSION_MANIFESTS
    assert discover_extension_manifests(rs_root) == EXTENSION_MANIFESTS
    assert all(manifest.is_file() for manifest in EXTENSION_MANIFESTS)
    assert extension_module_name(rs_root / "vertebra-py" / "Cargo.toml") == "vertebra._vertebra"
    assert extension_module_name(rs_root / "vertebra-storage" / "Cargo.toml") == "vertebra._storage"
    assert not (repo_root / "src" / "py" / "vertebra" / "build" / "packaging" / "pgo.py").exists()
    extension_count = len(EXTENSION_MANIFESTS)

    monkeypatch.delenv("CARGO_TARGET_DIR", raising=False)
    default_rel = resolve_cargo_release_dir(cfg)
    assert default_rel == cfg.manifest_path.parent.parent / "target" / "release"

    custom_target = tmp_path / "cargo-out"
    monkeypatch.setenv("CARGO_TARGET_DIR", str(custom_target))
    assert resolve_cargo_release_dir(cfg) == custom_target / "release"
    assert resolve_cargo_release_dir(cfg, env={"CARGO_TARGET_DIR": "build/custom-rs"}).name == "release"

    recorded_cmds: list[tuple[list[str], str]] = []

    def fake_run(
        cmd: list[str],
        *,
        check: bool = False,
        env: dict[str, str] | None = None,
        cwd: Path | None = None,
        capture_output: bool = False,
        text: bool = False,
    ) -> subprocess.CompletedProcess[str]:
        if cmd[0] == "llvm-profdata" or "llvm-profdata" in Path(cmd[0]).name:
            return subprocess.CompletedProcess(cmd, 0, stdout="ok", stderr="")
        rustflags = (env or {}).get("RUSTFLAGS", "")
        recorded_cmds.append((list(cmd), rustflags))
        assert check is True
        assert cwd is not None
        return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")

    monkeypatch.setattr("tools.pgo.rust_pgo.subprocess.run", fake_run)
    build_instrumented_extensions(cfg)
    assert len(recorded_cmds) == extension_count
    assert "-m" not in recorded_cmds[0][0]
    assert "--features" in recorded_cmds[0][0]
    assert "extension-module" in recorded_cmds[0][0]
    assert f"-Cprofile-generate={cfg.profile_dir}" in recorded_cmds[0][1]
    assert all(
        "-m" in recorded_cmds[i][0] and str(EXTENSION_MANIFESTS[i]) in recorded_cmds[i][0]
        for i in range(1, extension_count)
    )

    recorded_cmds.clear()
    valid_profdata = tmp_path / "valid.profdata"
    valid_profdata.write_bytes(b"PROFDATA")
    cfg_with_bin = RustPGOConfig(profile_dir=tmp_path / "raw", llvm_profdata_bin="llvm-profdata")
    build_optimized_extensions(cfg_with_bin, valid_profdata)
    assert len(recorded_cmds) == extension_count
    assert all(f"-Cprofile-use={valid_profdata}" in flags for _, flags in recorded_cmds)


def test_build_optimized_falls_back_when_profdata_invalid(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify validate_profdata rejects missing/corrupt files and build_optimized* falls back cleanly."""
    missing = tmp_path / "missing.profdata"
    assert validate_profdata(missing, llvm_profdata="/nonexistent/llvm-profdata") is False

    empty = tmp_path / "empty.profdata"
    empty.write_bytes(b"")
    assert validate_profdata(empty, llvm_profdata="/nonexistent/llvm-profdata") is False

    corrupt = tmp_path / "corrupt.profdata"
    corrupt.write_bytes(b"not-valid-llvm-profdata")
    assert validate_profdata(corrupt, llvm_profdata="/nonexistent/llvm-profdata") is False

    executed: list[tuple[list[str], dict[str, str] | None]] = []

    def fake_run(
        cmd: list[str],
        *,
        check: bool = False,
        env: dict[str, str] | None = None,
        cwd: Path | None = None,
        capture_output: bool = False,
        text: bool = False,
    ) -> subprocess.CompletedProcess[str]:
        if len(cmd) >= 2 and cmd[1] == "show":
            raise subprocess.CalledProcessError(1, cmd, stderr="corrupt profile")
        executed.append((list(cmd), env))
        return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")

    monkeypatch.setattr("tools.pgo.rust_pgo.subprocess.run", fake_run)
    monkeypatch.setenv("CARGO_TARGET_DIR", str(tmp_path / "target-dir"))
    cfg = RustPGOConfig(profile_dir=tmp_path / "raw", llvm_profdata_bin="llvm-profdata")

    out_dir = build_optimized(cfg, corrupt)
    assert out_dir == tmp_path / "target-dir" / "release"
    assert executed[-1][1] is None

    ext_dir = build_optimized_extension(cfg, corrupt)
    assert ext_dir == tmp_path / "target-dir" / "release"
    assert executed[-1][1] is None


def test_two_phase_pgo_pipeline_and_cli_orchestration(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify run_pgo_pipeline orchestrates generate, workload, merge, validate, use, and CLI flags."""
    raw_dir = tmp_path / "profiles" / "raw"
    merged_out = tmp_path / "profiles" / "merged.profdata"
    baseline_prof = tmp_path / "profiles" / "baseline.profdata"
    baseline_prof.parent.mkdir(parents=True, exist_ok=True)
    baseline_prof.write_bytes(b"BASELINE_PROFDATA")

    monkeypatch.setenv("CARGO_TARGET_DIR", str(tmp_path / "rs-target"))
    cfg = RustPGOConfig(profile_dir=raw_dir, llvm_profdata_bin="llvm-profdata")
    phases: list[str] = []

    def fake_run(
        cmd: list[str],
        *,
        check: bool = False,
        env: dict[str, str] | None = None,
        cwd: Path | None = None,
        capture_output: bool = False,
        text: bool = False,
    ) -> subprocess.CompletedProcess[str]:
        exe = Path(cmd[0]).name
        rustflags = (env or {}).get("RUSTFLAGS", "")
        if exe == "cargo":
            mode = (
                "gen" if "-Cprofile-generate=" in rustflags else ("use" if "-Cprofile-use=" in rustflags else "plain")
            )
            phases.append(f"cargo:{mode}")
        elif exe == "maturin":
            mode = (
                "gen" if "-Cprofile-generate=" in rustflags else ("use" if "-Cprofile-use=" in rustflags else "plain")
            )
            phases.append(f"maturin:{mode}")
        elif exe == "llvm-profdata":
            subcmd = cmd[1]
            phases.append(f"profdata:{subcmd}")
            if subcmd == "merge":
                out_idx = cmd.index("-o") + 1
                out_file = Path(cmd[out_idx])
                out_file.parent.mkdir(parents=True, exist_ok=True)
                out_file.write_bytes(b"MERGED_LLVM_PROFDATA")
        return subprocess.CompletedProcess(cmd, 0, stdout="Total functions: 12\n", stderr="")

    monkeypatch.setattr("tools.pgo.rust_pgo.subprocess.run", fake_run)

    observed_profile_env: list[str] = []

    def fake_workload(active_cfg: RustPGOConfig, release_dir: Path) -> None:
        observed_profile_env.append(os.environ.get("LLVM_PROFILE_FILE", ""))
        assert release_dir == tmp_path / "rs-target" / "release"
        phases.append("workload")
        (active_cfg.profile_dir / "vtb-1001.profraw").write_bytes(b"RAW_PROFILE")

    result = run_pgo_pipeline(
        cfg,
        profdata_output=merged_out,
        baseline_profdata=baseline_prof,
        workload_runner=fake_workload,
    )
    extension_count = len(EXTENSION_MANIFESTS)
    assert isinstance(result, PGOPipelineResult)
    assert result.used_pgo is True
    assert result.profdata_valid is True
    assert result.profdata_bytes == len(b"MERGED_LLVM_PROFDATA")
    assert result.release_dir == tmp_path / "rs-target" / "release"
    assert result.extension_manifests == EXTENSION_MANIFESTS
    assert observed_profile_env and observed_profile_env[0].endswith(".profraw")
    assert phases == [
        "cargo:gen",
        *["maturin:gen"] * extension_count,
        "workload",
        "profdata:merge",
        "profdata:merge",
        "profdata:show",
        "cargo:use",
        *["maturin:use"] * extension_count,
    ]

    phases.clear()
    exit_code = tools_rust_pgo.main(
        [
            "--profile-dir",
            str(raw_dir),
            "--profdata",
            str(merged_out),
            "--llvm-profdata",
            "llvm-profdata",
            "--use-existing",
        ]
    )
    assert exit_code == 0
    assert phases == ["profdata:show", "cargo:use", *["maturin:use"] * extension_count]


def test_live_llvm_profdata_rejects_corrupt_data_when_installed(tmp_path: Path) -> None:
    """Exercise the real host llvm-profdata binary against corrupt input when available."""
    try:
        llvm_bin = find_llvm_profdata()
    except FileNotFoundError:
        pytest.skip("llvm-profdata is not installed on this host")

    assert Path(llvm_bin).is_file()
    corrupt = tmp_path / "bad.profdata"
    corrupt.write_bytes(b"corrupt-profdata-bytes")
    assert validate_profdata(corrupt, llvm_profdata=llvm_bin) is False


def test_run_default_pgo_workload_executes_extensions_routes_and_fast_fail(tmp_path: Path) -> None:
    """Verify run_default_pgo_workload runs real PyO3 extension probe, generated routes, VERTEBRA_APP, and fast exit failure."""
    profile_dir = tmp_path / "raw_profiles"
    release_dir = tmp_path / "release_bin"
    release_dir.mkdir(parents=True)
    cfg = RustPGOConfig(profile_dir=profile_dir)

    server_script = release_dir / "vertebra-server"
    marker_path = tmp_path / "server_training_report.json"
    shebang = chr(35) + f"!{sys.executable}\n"
    server_script.write_text(
        f"{shebang}"
        '"""Synthetic vertebra-server verifying generated pgo_train_app and serving loopback HTTP."""\n'
        "from http.server import BaseHTTPRequestHandler, HTTPServer\n"
        "import importlib\n"
        "import os\n"
        "from pathlib import Path\n"
        "import signal\n"
        "import sys\n"
        "from vertebra._vertebra import Request\n"
        "from vertebra.utils.serializers import format_json\n\n"
        'app_spec = os.environ.get("VERTEBRA_APP", "")\n'
        'mod_name, _, attr_name = app_spec.partition(":")\n'
        "if not mod_name or not attr_name:\n"
        '    sys.stderr.write("missing VERTEBRA_APP\\n")\n'
        "    sys.exit(3)\n"
        "mod = importlib.import_module(mod_name)\n"
        "train_app = getattr(mod, attr_name)\n"
        "route_map = {r.path: r.handler for r in train_app.routes}\n"
        'r_index = route_map["/"](Request.from_parts("GET", "/"))\n'
        'r_json = route_map["/json"](Request.from_parts("GET", "/json"))\n'
        'r_echo = route_map["/echo"](Request.from_parts("POST", "/echo", b"echo-bytes"))\n'
        "counts = {'GET:/': 0, 'GET:/json': 0, 'POST:/echo': 0}\n\n"
        "class Handler(BaseHTTPRequestHandler):\n"
        "    def log_message(self, fmt: str, *args: object) -> None:\n"
        "        return\n\n"
        "    def do_GET(self) -> None:\n"
        "        key = f'GET:{self.path}'\n"
        "        counts[key] = counts.get(key, 0) + 1\n"
        "        self.send_response(200)\n"
        "        self.send_header('Content-Length', '2')\n"
        "        self.end_headers()\n"
        "        self.wfile.write(b'ok')\n\n"
        "    def do_POST(self) -> None:\n"
        "        length = int(self.headers.get('Content-Length', '0'))\n"
        "        data = self.rfile.read(length)\n"
        "        key = f'POST:{self.path}'\n"
        "        counts[key] = counts.get(key, 0) + 1\n"
        "        self.send_response(200)\n"
        "        self.send_header('Content-Length', str(len(data)))\n"
        "        self.end_headers()\n"
        "        self.wfile.write(data)\n\n"
        'host = os.environ["VERTEBRA_HOST"]\n'
        'port = int(os.environ["VERTEBRA_PORT"])\n'
        "httpd = HTTPServer((host, port), Handler)\n\n"
        "def _on_term(_signum: int, _frame: object) -> None:\n"
        "    report = {\n"
        '        "vertebra_app": app_spec,\n'
        '        "llvm_profile_file": os.environ.get("LLVM_PROFILE_FILE", ""),\n'
        '        "index_status": r_index.status,\n'
        '        "index_body": r_index.body.decode("utf-8"),\n'
        '        "json_payload": r_json,\n'
        '        "echo_body": r_echo.body.decode("utf-8"),\n'
        '        "counts": counts,\n'
        "    }\n"
        f"    Path({str(marker_path)!r}).write_text(format_json(report), encoding='utf-8')\n"
        "    sys.exit(0)\n\n"
        "signal.signal(signal.SIGTERM, _on_term)\n"
        "httpd.serve_forever()\n",
        encoding="utf-8",
    )
    server_script.chmod(0o755)

    run_default_pgo_workload(cfg, release_dir, requests_per_route=3)

    assert marker_path.is_file()
    report = decode_json(marker_path.read_bytes())
    assert report["vertebra_app"] == "pgo_train_app:app"
    assert report["llvm_profile_file"].endswith(".profraw")
    assert report["index_status"] == 200
    assert report["index_body"] == "ok"
    assert report["json_payload"] == {"status": "ok", "runtime": "vertebra"}
    assert report["echo_body"] == "echo-bytes"
    assert report["counts"]["GET:/"] >= 4
    assert report["counts"]["GET:/json"] == 3
    assert report["counts"]["POST:/echo"] == 3

    crashing_dir = tmp_path / "crashing_release"
    crashing_dir.mkdir(parents=True)
    crashing_server = crashing_dir / "vertebra-server"
    crashing_server.write_text(
        f"{shebang}"
        '"""Immediate crash stub."""\n'
        "import sys\n"
        'sys.stderr.write("fatal startup failure\\n")\n'
        "sys.exit(2)\n",
        encoding="utf-8",
    )
    crashing_server.chmod(0o755)

    with pytest.raises(RuntimeError, match="exited prematurely with code 2: fatal startup failure"):
        run_default_pgo_workload(cfg, crashing_dir, requests_per_route=1)
