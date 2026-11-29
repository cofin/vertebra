"""Synthetic Tauri sidecar startup bench that links the real launcher around a generated stage."""

import argparse
import hashlib
import os
import random
import shutil
import statistics
import subprocess
import sys
import tempfile
import time
import tracemalloc
from collections.abc import Sequence
from pathlib import Path
from typing import Literal

import msgspec

from vertebra.build.packaging import BuildTarget, OnefileBuilder
from vertebra.utils.serializers import format_json

__all__ = (
    "BenchResult",
    "main",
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
    """Measured cost of building and launching one synthetic sidecar."""

    files: int
    tree_bytes: int
    payload_bytes: int
    launcher_bytes: int
    payload_seconds: float
    payload_python_peak_bytes: int
    build_seconds: float
    cold_seconds: float
    warm_seconds_median: float
    warm_seconds_min: float


def _stub_executable(directory: Path) -> Path:
    """Compile an executable that exits at once.

    Args:
        directory: Scratch directory that receives the source and the binary.

    Returns:
        Path of the compiled stub.

    Raises:
        RuntimeError: When ``cc`` is not on ``PATH``.
    """
    compiler = shutil.which("cc")
    if compiler is None:
        raise RuntimeError("The sidecar startup bench requires cc")
    source = directory / "stub.c"
    source.write_text(_STUB_SOURCE, encoding="utf-8")
    binary = directory / "stub"
    subprocess.run([compiler, str(source), "-o", str(binary)], check=True, capture_output=True)
    return binary


def _file_sizes(rng: random.Random, files: int, size_bytes: int) -> list[int]:
    """Split ``size_bytes`` across ``files`` with seeded, uneven weights.

    Args:
        rng: Seeded generator.
        files: Number of files.
        size_bytes: Total byte count.

    Returns:
        Per-file sizes summing to ``size_bytes``.
    """
    weights = [rng.random() + 0.25 for _ in range(files)]
    total = sum(weights)
    sizes = [int(size_bytes * weight / total) for weight in weights]
    sizes[0] += size_bytes - sum(sizes)
    return sizes


def _content(rng: random.Random, size: int) -> bytes:
    """Return seeded file content that is mostly vocabulary text with a random-byte tail.

    Args:
        rng: Seeded generator.
        size: Exact byte length.

    Returns:
        File content of ``size`` bytes.
    """
    text_size = int(size * _TEXT_SHARE)
    words = rng.choices(_VOCABULARY, k=text_size // 3 + 1)
    text = " ".join(words).encode()[:text_size]
    text += b" " * (text_size - len(text))
    return text + rng.randbytes(size - text_size)


def synthetic_stage(root: Path, target: BuildTarget, *, files: int, size_bytes: int, seed: int = 0) -> Path:
    """Write a stage that ``OnefileBuilder.build_native_sidecar`` accepts.

    Args:
        root: Directory that receives the ``stage`` folder.
        target: Build target recorded in ``manifest.json``.
        files: Number of generated files under ``site-packages/``.
        size_bytes: Total size of the generated files.
        seed: Seed for file sizes and content.

    Returns:
        Path of the stage directory.
    """
    stage = root / "stage"
    stage.mkdir(parents=True)
    scratch = root / "stub-build"
    scratch.mkdir()
    stub = _stub_executable(scratch)
    for relative in ("runtime/bin/python3", "bin/vertebra-server"):
        executable = stage / relative
        executable.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(stub, executable)
        executable.chmod(0o755)
    (stage / "__main__.py").write_text("raise SystemExit(0)\n", encoding="utf-8")
    site = stage / "site-packages"
    rng = random.Random(seed)
    for index, size in enumerate(_file_sizes(rng, files, size_bytes)):
        path = site / f"package_{index % _DIRECTORIES:02d}" / f"module_{index:05d}.py"
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(_content(rng, size))
    with (stage / "bin/vertebra-server").open("rb") as stream:
        server_sha256 = hashlib.file_digest(stream, "sha256").hexdigest()
    manifest = {
        "target": {"rust_triple": target.rust_triple, "python_version": target.python_version},
        "runtime": {"python": "runtime/bin/python3", "server_sha256": server_sha256},
        "server_binary": "bin/vertebra-server",
    }
    (stage / "manifest.json").write_text(format_json(manifest) + "\n", encoding="utf-8")
    shutil.rmtree(scratch)
    return stage


def _tree_bytes(stage: Path) -> int:
    return sum(path.stat().st_size for path in stage.rglob("*") if path.is_file())


def _measure_payload(builder: OnefileBuilder, workdir: Path) -> tuple[float, int, int]:
    """Time the payload step alone and record the Python-held allocation peak.

    Args:
        builder: Builder over the synthetic stage.
        workdir: Scratch directory for the payload file.

    Returns:
        Seconds, Python allocation peak in bytes, and payload length.
    """
    with (workdir / "measured-payload.bin").open("wb") as sink:
        tracemalloc.start()
        start = time.perf_counter()
        _, length = builder._write_payload(sink, dereference=True)
        elapsed = time.perf_counter() - start
        _, peak = tracemalloc.get_traced_memory()
        tracemalloc.stop()
    return elapsed, peak, length


def _launch(executable: Path, cache: Path) -> float:
    """Run the sidecar once and return its wall time.

    Args:
        executable: Linked launcher.
        cache: Value for ``VERTEBRA_CACHE_DIR``.

    Returns:
        Elapsed seconds.

    Raises:
        RuntimeError: When the launch exits non-zero.
    """
    env = {**os.environ, "VERTEBRA_CACHE_DIR": str(cache)}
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
    compression: Literal["zlib", "zstd"],
    runs: int,
) -> BenchResult:
    """Build a synthetic sidecar, then time its cold and warm launches.

    Args:
        workdir: Scratch directory.
        files: Number of generated files.
        size_bytes: Total size of the generated files.
        compression: Payload compression.
        runs: Number of warm launches.

    Returns:
        The measured result.
    """
    target = BuildTarget.detect_host()
    target.require_native_sidecar_staging()
    stage = synthetic_stage(workdir, target, files=files, size_bytes=size_bytes)
    builder = OnefileBuilder(stage, target, compression=compression)
    payload_seconds, peak, payload_bytes = _measure_payload(builder, workdir)
    executable = workdir / "sidecar"
    start = time.perf_counter()
    builder.build_native_sidecar(executable)
    build_seconds = time.perf_counter() - start
    if target.os_name == "darwin":
        subprocess.run(["codesign", "--force", "--sign", "-", str(executable)], check=True, capture_output=True)
    cache = workdir / "cache"
    cold = _launch(executable, cache)
    warm = [_launch(executable, cache) for _ in range(runs)]
    return BenchResult(
        files=files,
        tree_bytes=_tree_bytes(stage),
        payload_bytes=payload_bytes,
        launcher_bytes=executable.stat().st_size,
        payload_seconds=round(payload_seconds, 4),
        payload_python_peak_bytes=peak,
        build_seconds=round(build_seconds, 3),
        cold_seconds=round(cold, 4),
        warm_seconds_median=round(statistics.median(warm), 4),
        warm_seconds_min=round(min(warm), 4),
    )


def main(argv: Sequence[str] | None = None) -> int:
    """Parse arguments, run the bench, and print one JSON object.

    Args:
        argv: Command-line arguments without the program name.

    Returns:
        Process exit code.
    """
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--files", type=int, default=3500)
    parser.add_argument("--size-mb", type=float, default=78.0)
    parser.add_argument("--compression", choices=("zlib", "zstd"), default="zlib")
    parser.add_argument("--runs", type=int, default=10)
    parser.add_argument("--workdir", type=Path, default=None)
    args = parser.parse_args(argv)
    missing = [tool for tool in ("cc", "cargo") if shutil.which(tool) is None]
    if missing:
        sys.stderr.write(f"sidecar_startup_bench requires {', '.join(missing)} on PATH\n")
        return 2
    try:
        BuildTarget.detect_host().require_native_sidecar_staging()
    except ValueError as exc:
        sys.stderr.write(f"{exc}\n")
        return 2
    size_bytes = int(args.size_mb * 1024 * 1024)
    with tempfile.TemporaryDirectory(prefix="vertebra-sidecar-bench-", dir=args.workdir) as tmp:
        result = run_bench(
            Path(tmp),
            files=args.files,
            size_bytes=size_bytes,
            compression=args.compression,
            runs=args.runs,
        )
    sys.stdout.write(format_json(result) + "\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
