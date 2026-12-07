"""Unit tests for Vertebra GenAI telemetry recorder."""

from __future__ import annotations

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
