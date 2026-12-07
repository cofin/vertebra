"""Unit tests for Vertebra GenAI telemetry recorder and module exports."""

from __future__ import annotations

import ast
from pathlib import Path

from vertebra.telemetry import GenAiRecorder


def test_genai_recorder_is_bounded_and_drains() -> None:
    """Verify GenAiRecorder bounds retained samples via deque maxlen and drains atomically."""
    recorder = GenAiRecorder(max_samples=8)
    for idx in range(20):
        recorder.record_generation(
            model=f"gemini-model-{idx}",
            input_tokens=10 + idx,
            output_tokens=5 + idx,
            duration_seconds=0.1,
        )

    assert len(recorder.samples) == 8
    assert recorder.samples[0].model == "gemini-model-12"
    assert recorder.samples[-1].model == "gemini-model-19"

    drained = recorder.drain()
    assert len(drained) == 8
    assert drained[0].model == "gemini-model-12"
    assert len(recorder.samples) == 0


def test_genai_module_places_tuple_dunder_all_at_module_top() -> None:
    """Verify telemetry/genai.py defines __all__ as a tuple ahead of functions and classes."""
    repo_root = Path(__file__).resolve().parents[5]
    genai_path = repo_root / "src" / "py" / "vertebra" / "telemetry" / "genai.py"
    tree = ast.parse(genai_path.read_text(encoding="utf-8"), filename=str(genai_path))

    all_assign_line: int | None = None
    first_def_line: int | None = None
    for stmt in tree.body:
        if isinstance(stmt, ast.Assign) and any(
            isinstance(target, ast.Name) and target.id == "__all__" for target in stmt.targets
        ):
            assert isinstance(stmt.value, ast.Tuple)
            all_assign_line = stmt.lineno
        elif isinstance(stmt, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)) and first_def_line is None:
            first_def_line = stmt.lineno

    assert all_assign_line is not None
    assert first_def_line is not None
    assert all_assign_line < first_def_line
