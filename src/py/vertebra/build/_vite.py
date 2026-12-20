"""Vite subprocess manager for Vertebra.

When the native Rust bundler is unavailable (or the user explicitly
configures ``bundler = "vite"``), this module manages a Vite dev-server
subprocess and provides a one-shot ``run_vite_build`` helper for
production builds.
"""

import collections
import contextlib
import logging
import os
import signal
import socket
import subprocess
import threading
import time
from pathlib import Path
from typing import IO

from vertebra.build.executor import PackageManager, build_node_path_env, build_vite_argv

__all__ = ("DevServerProcess", "run_vite_build")

logger = logging.getLogger(__name__)

_STARTUP_TIMEOUT = 30.0
_SHUTDOWN_TIMEOUT = 5.0
_EOF_GRACE_TIMEOUT = 1.0
_STDERR_RING_LIMIT = 100
_STDOUT_RING_LIMIT = 100


class DevServerProcess:
    """Manage a Vite dev server subprocess lifecycle."""

    __slots__ = (
        "_base",
        "_manager",
        "_port",
        "_process",
        "_project_dir",
        "_stderr_ring",
        "_stderr_thread",
        "_stdout_ring",
        "_stdout_thread",
    )

    def __init__(
        self,
        project_dir: Path,
        port: int,
        *,
        base: str | None = None,
        manager: PackageManager | None = None,
    ) -> None:
        """Configure optional loopback binding, base prefix, and package manager for a Vite dev server."""
        self._project_dir = project_dir
        self._port = port
        self._base = base
        self._manager: PackageManager | None = manager
        self._process: subprocess.Popen[str] | None = None
        self._stderr_ring: collections.deque[str] = collections.deque(maxlen=_STDERR_RING_LIMIT)
        self._stderr_thread: threading.Thread | None = None
        self._stdout_ring: collections.deque[str] = collections.deque(maxlen=_STDOUT_RING_LIMIT)
        self._stdout_thread: threading.Thread | None = None

    @property
    def proxy_url(self) -> str:
        """URL to proxy requests to while the dev server is running."""
        return f"http://127.0.0.1:{self._port}"

    @property
    def is_running(self) -> bool:
        """Return ``True`` if the subprocess is still alive."""
        return self._process is not None and self._process.poll() is None

    @property
    def stderr_lines(self) -> tuple[str, ...]:
        """Return up to the last 100 stderr lines captured from the dev server process."""
        return tuple(self._stderr_ring)

    @property
    def stdout_lines(self) -> tuple[str, ...]:
        """Return up to the last 100 stdout lines captured from the dev server process."""
        return tuple(self._stdout_ring)

    def start(self) -> None:
        """Start the Vite dev server and block until it accepts connections."""
        if self._base is not None:
            with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as probe:
                probe.bind(("127.0.0.1", self._port))
        argv = self._resolve_argv()
        env = build_node_path_env(self._project_dir, extra_env={"BROWSER": "none", "PORT": str(self._port)})
        self._stderr_ring.clear()
        self._stdout_ring.clear()

        self._process = subprocess.Popen(
            argv,
            cwd=self._project_dir,
            env=env,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE if self._base is None else None,
            stderr=subprocess.PIPE,
            text=True,
            start_new_session=True,
        )

        if self._process.stdout is not None:
            self._stdout_thread = threading.Thread(
                target=self._drain_stream,
                args=(self._process.stdout, self._stdout_ring),
                name="vertebra-vite-stdout",
                daemon=True,
            )
            self._stdout_thread.start()

        if self._process.stderr is not None:
            self._stderr_thread = threading.Thread(
                target=self._drain_stderr,
                args=(self._process.stderr,),
                name="vertebra-vite-stderr",
                daemon=True,
            )
            self._stderr_thread.start()

        if not self._wait_for_ready():
            self.stop()
            tail = "\n".join(self._stderr_ring)
            msg = f"Vite failed to start on port {self._port}"
            if tail:
                msg = f"{msg}\n{tail}"
            raise RuntimeError(msg)

        logger.info("Vite dev server ready on port %d", self._port)

    def stop(self) -> None:
        """Gracefully stop the Vite subprocess via stdin EOF, then SIGTERM and SIGKILL on timeout."""
        process = self._process
        self._process = None
        if process is None:
            self._join_drain_threads()
            return

        if process.poll() is None:
            logger.info("Stopping Vite (pid %d)", process.pid)
            self._close_stdin_eof(process)
            try:
                process.wait(timeout=_EOF_GRACE_TIMEOUT)
            except subprocess.TimeoutExpired:
                self._terminate_process_group(process)

        self._close_pipes(process)
        self._join_drain_threads()

    @staticmethod
    def _drain_stream(stream: IO[str], ring: collections.deque[str]) -> None:
        try:
            for line in stream:
                ring.append(line.rstrip("\r\n"))
        except (OSError, ValueError):
            pass

    def _drain_stderr(self, stream: IO[str]) -> None:
        self._drain_stream(stream, self._stderr_ring)

    def _join_drain_threads(self) -> None:
        self._join_stdout_thread()
        self._join_stderr_thread()

    def _join_stdout_thread(self) -> None:
        thread = self._stdout_thread
        self._stdout_thread = None
        if thread is not None and thread.is_alive():
            thread.join(timeout=1.0)

    def _join_stderr_thread(self) -> None:
        thread = self._stderr_thread
        self._stderr_thread = None
        if thread is not None and thread.is_alive():
            thread.join(timeout=1.0)

    @staticmethod
    def _close_stdin_eof(process: subprocess.Popen[str]) -> None:
        if process.stdin is not None:
            with contextlib.suppress(OSError, ValueError):
                process.stdin.close()

    @staticmethod
    def _close_pipes(process: subprocess.Popen[str]) -> None:
        for stream in (process.stdin, process.stdout, process.stderr):
            if stream is not None:
                with contextlib.suppress(OSError, ValueError):
                    stream.close()

    @staticmethod
    def _terminate_process_group(process: subprocess.Popen[str]) -> None:
        try:
            if hasattr(os, "killpg"):
                os.killpg(os.getpgid(process.pid), signal.SIGTERM)
            else:
                process.terminate()
        except (OSError, ProcessLookupError):
            return

        try:
            process.wait(timeout=_SHUTDOWN_TIMEOUT)
        except subprocess.TimeoutExpired:
            try:
                if hasattr(os, "killpg"):
                    os.killpg(os.getpgid(process.pid), signal.SIGKILL)
                else:
                    process.kill()
            except (OSError, ProcessLookupError):
                pass
            with contextlib.suppress(subprocess.TimeoutExpired):
                process.wait(timeout=2)

    def _resolve_argv(self) -> list[str]:
        options = ("--host", "127.0.0.1", "--strictPort", "--base", self._base) if self._base is not None else ()
        return _resolve_vite_argv(
            "--port", str(self._port), *options, project_dir=self._project_dir, manager=self._manager
        )

    def _resolve_command(self) -> str:
        return " ".join(self._resolve_argv())

    def _wait_for_ready(self, timeout: float = _STARTUP_TIMEOUT) -> bool:
        deadline = time.monotonic() + timeout
        interval = 0.1

        while time.monotonic() < deadline:
            if self._process is not None and self._process.poll() is not None:
                return False

            with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
                s.settimeout(0.5)
                try:
                    s.connect(("127.0.0.1", self._port))
                except (ConnectionRefusedError, OSError):
                    pass
                else:
                    return True

            time.sleep(interval)
            interval = min(interval * 1.5, 1.0)

        return False


def run_vite_build(project_dir: Path, *, manager: PackageManager | None = None) -> None:
    """Run a one-shot Vite production build."""
    cmd = _resolve_vite_argv("build", project_dir=project_dir, manager=manager)
    env = build_node_path_env(project_dir)
    result = subprocess.run(cmd, cwd=project_dir, env=env, check=False)
    if result.returncode != 0:
        msg = f"Vite build exited with status {result.returncode}"
        raise RuntimeError(msg)


def _resolve_vite_argv(
    *args: str,
    project_dir: Path | None = None,
    manager: PackageManager | None = None,
) -> list[str]:
    """Resolve the command argument list for invoking Vite."""
    return build_vite_argv(*args, project_dir=project_dir or Path.cwd(), manager=manager)
