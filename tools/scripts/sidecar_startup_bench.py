"""Synthetic sidecar startup bench that assembles a real vacpack launcher around a generated stage."""

import argparse
import os
import random
import shutil
import statistics
import subprocess
import sys
import tempfile
import time
from collections.abc import Sequence
from pathlib import Path
from typing import Literal

import msgspec

from vertebra.build.packaging import BuildTarget
from vertebra.utils.module_loader import ensure_module
from vertebra.utils.serializers import format_json

__all__ = (
    "BenchResult",
    "main",
    "run_bench",
    "synthetic_stage",
)

_DIRECTORIES = 48
_TEXT_SHARE = 0.7
_STUB_SOURCE = "int main(void) { return 0; }\n"
_VOCABULARY = (
    "async",
    "await",
    "class",
    "def",
    "return",
    "import",
    "from",
    "self",
    "value",
    "request",
    "response",
    "handler",
    "router",
    "config",
    "None",
    "True",
    "False",
    "lambda",
    "yield",
    "dict",
    "list",
    "str",
    "int",
    "bytes",
    "raise",
    "except",
    "finally",
    "with",
    "for",
    "in",
    "if",
    "else",
    "\n",
    "    ",
    "(",
    ")",
    ":",
    "=",
    ",",
    ".",
)


class BenchResult(msgspec.Struct, frozen=True, gc=False):
    """Measured cost of archiving, assembling, and launching one synthetic sidecar."""

    files: int
    tree_bytes: int
    archive_bytes: int
    launcher_bytes: int
    archive_seconds: float
    assemble_seconds: float
    cold_seconds: float
    warm_seconds_median: float
    warm_seconds_min: float
    compression: str


def _stub_executable(directory: Path) -> Path:
    """Compile a native stub executable that exits immediately with code 0."""
    compiler = shutil.which("cc")
    if compiler is None:
        raise RuntimeError("The sidecar startup bench requires cc")
    source = directory / "stub.c"
    source.write_text(_STUB_SOURCE, encoding="utf-8")
    binary = directory / "stub"
    subprocess.run([compiler, str(source), "-o", str(binary)], check=True, capture_output=True)
    return binary


def _file_sizes(rng: random.Random, files: int, size_bytes: int) -> list[int]:
    """Split ``size_bytes`` across ``files`` with seeded, uneven weights."""
    weights = [rng.random() + 0.25 for _ in range(files)]
    total = sum(weights)
    sizes = [int(size_bytes * weight / total) for weight in weights]
    sizes[0] += size_bytes - sum(sizes)
    return sizes


def _content(rng: random.Random, size: int) -> bytes:
    """Return seeded file content that is mostly vocabulary text with a random-byte tail."""
    text_size = int(size * _TEXT_SHARE)
    words = rng.choices(_VOCABULARY, k=text_size // 3 + 1)
    text = " ".join(words).encode()[:text_size]
    text += b" " * (text_size - len(text))
    return text + rng.randbytes(size - text_size)


def synthetic_stage(root: Path, target: BuildTarget, *, files: int, size_bytes: int, seed: int = 0) -> Path:
    """Write a synthetic vacpack stage containing a stub Python executable and generated modules."""
    stage = root / "stage"
    stage.mkdir(parents=True)
    scratch = root / "stub-build"
    scratch.mkdir()
    stub = _stub_executable(scratch)
    python_rel = "python/python.exe" if target.os_name == "windows" else "python/bin/python3"
    python_bin = stage / python_rel
    python_bin.parent.mkdir(parents=True, exist_ok=True)
    shutil.copyfile(stub, python_bin)
    python_bin.chmod(0o755)
    (stage / "__main__.py").write_text("raise SystemExit(0)\n", encoding="utf-8")
    site = stage / "python" / "lib" / f"python{target.python_version}" / "site-packages"
    rng = random.Random(seed)
    for index, size in enumerate(_file_sizes(rng, files, size_bytes)):
        path = site / f"package_{index % _DIRECTORIES:02d}" / f"module_{index:05d}.py"
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(_content(rng, size))
    shutil.rmtree(scratch)
    return stage


def _tree_bytes(stage: Path) -> int:
    return sum(path.stat().st_size for path in stage.rglob("*") if path.is_file())


def _launch(executable: Path, cache: Path, *, env_prefix: str = "SIDECAR") -> float:
    """Run the sidecar once and return its wall time."""
    env = {**os.environ, "XDG_CACHE_HOME": str(cache), f"{env_prefix}_RUNTIME_HOME": str(cache)}
    start = time.perf_counter()
    result = subprocess.run([str(executable)], env=env, capture_output=True, check=False)
    elapsed = time.perf_counter() - start
    if result.returncode:
        raise RuntimeError(f"Sidecar launch failed: {result.stderr.decode(errors='replace').strip()}")
    return elapsed


def run_bench(
    workdir: Path,
    *,
    files: int,
    size_bytes: int,
    runs: int,
    compression: Literal["gzip", "zstd"] = "zstd",
    compression_level: int | None = None,
    cache_dir: Path | None = None,
) -> BenchResult:
    """Assemble a synthetic vacpack sidecar and measure archive, assemble, cold, and warm launch times."""
    vacpack_mod = ensure_module("vacpack", package="vertebra-server[pack]", extra="pack")
    target = BuildTarget.detect_host()
    vac_target = target.to_vacpack_target()
    stage = synthetic_stage(workdir, target, files=files, size_bytes=size_bytes)
    bundler = vacpack_mod.OnefileBundler(vac_target, launcher_cache_dir=cache_dir)
    archive_name = "sidecar.tar.zst" if compression == "zstd" else "sidecar.tar.gz"
    archive_path = workdir / archive_name
    start = time.perf_counter()
    if compression_level is None:
        bundler.archive(stage, archive_path, root_name="sidecar", target=vac_target, compression=compression)
    else:
        bundler.archive(
            stage,
            archive_path,
            root_name="sidecar",
            target=vac_target,
            compression=compression,
            compression_level=compression_level,
        )
    archive_seconds = time.perf_counter() - start

    launch_cfg = vacpack_mod.LaunchConfig(
        app_name="sidecar",
        python_script="__main__.py",
        python_minor=target.python_version,
        python_relpath=vac_target.python_relpath,
    )
    executable = workdir / f"sidecar{vac_target.exe_suffix}"
    start = time.perf_counter()
    bundler.assemble(archive_path, executable, launch_cfg, write_sha256_sidecar=False, adhoc_sign=True)
    assemble_seconds = time.perf_counter() - start

    cache = workdir / "cache"
    cold = _launch(executable, cache, env_prefix=launch_cfg.env_prefix)
    warm = [_launch(executable, cache, env_prefix=launch_cfg.env_prefix) for _ in range(runs)]
    return BenchResult(
        files=files,
        tree_bytes=_tree_bytes(stage),
        archive_bytes=archive_path.stat().st_size,
        launcher_bytes=executable.stat().st_size,
        archive_seconds=round(archive_seconds, 4),
        assemble_seconds=round(assemble_seconds, 4),
        cold_seconds=round(cold, 4),
        warm_seconds_median=round(statistics.median(warm), 4),
        warm_seconds_min=round(min(warm), 4),
        compression=compression,
    )


def main(argv: Sequence[str] | None = None) -> int:
    """Parse arguments, run the bench, and print one JSON object."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--files", type=int, default=3500)
    parser.add_argument("--size-mb", type=float, default=78.0)
    parser.add_argument("--runs", type=int, default=10)
    parser.add_argument("--workdir", type=Path, default=None)
    parser.add_argument("--compression", choices=("gzip", "zstd"), default="zstd")
    parser.add_argument("--compression-level", type=int, default=None)
    parser.add_argument("--cache-dir", type=Path, default=None)
    args = parser.parse_args(argv)
    if shutil.which("cc") is None:
        sys.stderr.write("sidecar_startup_bench requires cc on PATH\n")
        return 2
    size_bytes = int(args.size_mb * 1024 * 1024)
    with tempfile.TemporaryDirectory(prefix="vertebra-sidecar-bench-", dir=args.workdir) as tmp:
        result = run_bench(
            Path(tmp),
            files=args.files,
            size_bytes=size_bytes,
            runs=args.runs,
            compression=args.compression,
            compression_level=args.compression_level,
            cache_dir=args.cache_dir,
        )
    sys.stdout.write(format_json(result) + "\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
