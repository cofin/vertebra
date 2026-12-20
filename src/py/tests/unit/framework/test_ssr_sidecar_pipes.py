"""Regression tests for SSR sidecar stdout/stderr pipe draining and shutdown hygiene."""

import sys
import time
from pathlib import Path

import pytest

from vertebra.framework.frontend.ssr import SyncSidecarSSRClient


def test_ssr_sidecar_drains_large_stdout_and_stderr_without_deadlock(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """SyncSidecarSSRClient drains >128 KiB on stdout and stderr pipes without hanging and joins threads on stop."""
    ready_marker = tmp_path / "ssr_ready"
    script = tmp_path / "noisy_ssr_sidecar.py"
    script.write_text(
        "from pathlib import Path\n"
        "import sys, time\n"
        "payload = 'y' * 1024\n"
        "for i in range(160):\n"
        "    sys.stdout.write(f'ssr-stdout-{i}: {payload}\\n')\n"
        "    sys.stderr.write(f'ssr-stderr-{i}: {payload}\\n')\n"
        "sys.stdout.flush()\n"
        "sys.stderr.flush()\n"
        f"Path({str(ready_marker)!r}).write_text('ready', encoding='utf-8')\n"
        "time.sleep(30)\n",
        encoding="utf-8",
    )

    def _wait_marker(self: SyncSidecarSSRClient, timeout: float | None = None) -> bool:
        deadline = time.monotonic() + (timeout if timeout is not None else 10.0)
        while time.monotonic() < deadline:
            if self._process is not None and self._process.poll() is not None:
                return False
            if ready_marker.exists():
                return True
            time.sleep(0.02)
        return False

    monkeypatch.setattr("vertebra.framework.frontend.ssr.shutil.which", lambda _name: sys.executable)
    monkeypatch.setattr(SyncSidecarSSRClient, "_wait_for_health", _wait_marker)

    client = SyncSidecarSSRClient(str(script), port=13714)
    try:
        assert client._process is not None
        assert client._stdout_thread is not None
        assert client._stderr_thread is not None
    finally:
        client.stop()

    stopped: SyncSidecarSSRClient = client
    assert stopped._process is None
    assert stopped._stdout_thread is None
    assert stopped._stderr_thread is None
    assert len(client.stdout_lines) <= 100
    assert len(client.stderr_lines) <= 100
    assert any(line.startswith("ssr-stdout-159:") for line in client.stdout_lines)
    assert any(line.startswith("ssr-stderr-159:") for line in client.stderr_lines)


def test_ssr_sidecar_startup_failure_reports_stderr_tail_and_cleans_up(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """SyncSidecarSSRClient includes captured stderr tail when the sidecar exits during startup."""
    script = tmp_path / "failing_ssr_sidecar.py"
    script.write_text(
        "import sys\nsys.stderr.write('boom-startup-error\\n')\nsys.stderr.flush()\nsys.exit(1)\n",
        encoding="utf-8",
    )

    monkeypatch.setattr("vertebra.framework.frontend.ssr.shutil.which", lambda _name: sys.executable)
    with pytest.raises(RuntimeError, match="boom-startup-error"):
        SyncSidecarSSRClient(str(script), port=13714)
