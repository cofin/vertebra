"""Unit tests for the synthetic sidecar startup bench stage generator."""

import hashlib
import shutil
from pathlib import Path

import pytest
from tools.scripts.sidecar_startup_bench import synthetic_stage

from vertebra.build.packaging import BuildTarget, OnefileBuilder

_FILES = 50
_SIZE = 262144


def _generated(stage: Path) -> dict[str, str]:
    return {
        path.relative_to(stage).as_posix(): hashlib.sha256(path.read_bytes()).hexdigest()
        for path in sorted((stage / "site-packages").rglob("*"))
        if path.is_file()
    }


@pytest.fixture
def target() -> BuildTarget:
    if shutil.which("cc") is None:
        pytest.skip("The synthetic stage compiles stub executables with cc")
    return BuildTarget.detect_host()


def test_synthetic_stage_matches_requested_shape(tmp_path: Path, target: BuildTarget) -> None:
    stage = synthetic_stage(tmp_path, target, files=_FILES, size_bytes=_SIZE)
    generated = [path for path in (stage / "site-packages").rglob("*") if path.is_file()]
    assert len(generated) == _FILES
    assert abs(sum(path.stat().st_size for path in generated) - _SIZE) <= _SIZE // 100
    assert len({path.parent for path in generated}) >= min(_FILES, 40)


def test_synthetic_stage_is_deterministic(tmp_path: Path, target: BuildTarget) -> None:
    first = synthetic_stage(tmp_path / "first", target, files=_FILES, size_bytes=_SIZE, seed=7)
    second = synthetic_stage(tmp_path / "second", target, files=_FILES, size_bytes=_SIZE, seed=7)
    other = synthetic_stage(tmp_path / "other", target, files=_FILES, size_bytes=_SIZE, seed=8)
    assert _generated(first) == _generated(second)
    assert _generated(first) != _generated(other)


def test_synthetic_stage_passes_sidecar_verification(tmp_path: Path, target: BuildTarget) -> None:
    try:
        target.require_native_sidecar_staging()
    except ValueError:
        pytest.skip("The host is not a sidecar staging target")
    stage = synthetic_stage(tmp_path, target, files=_FILES, size_bytes=_SIZE)
    OnefileBuilder(stage, target)._verify_sidecar_distribution()
