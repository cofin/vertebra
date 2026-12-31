"""Unit tests for AgentEnvironment protocol and path-contained LocalEnvironment."""

import asyncio
import os
import sys
import time
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Literal

import pytest

from vertebra.agent.environments import (
    AgentEnvironment,
    EnvironmentFileEntry,
    EnvironmentPathError,
    EnvironmentScope,
    ExecResult,
    LocalEnvironment,
)


async def _collect_chunks(stream: AsyncIterator[bytes]) -> list[bytes]:
    return [chunk async for chunk in stream]


async def _wait_for_pid_file(pid_file: Path, *, timeout: float = 5.0) -> int:
    deadline = time.monotonic() + timeout
    while not pid_file.exists() or not pid_file.read_text().strip():
        assert time.monotonic() < deadline
        await asyncio.sleep(0.02)
    return int(pid_file.read_text().strip())


@pytest.mark.parametrize(
    ("scope", "expected_scope"),
    [
        (EnvironmentScope.SHARED, EnvironmentScope.SHARED),
        (EnvironmentScope.USER, EnvironmentScope.USER),
        (EnvironmentScope.SESSION, EnvironmentScope.SESSION),
        ("shared", EnvironmentScope.SHARED),
        ("user", EnvironmentScope.USER),
        ("session", EnvironmentScope.SESSION),
    ],
)
async def test_local_environment_satisfies_protocol_and_file_roundtrip(
    tmp_path: Path,
    scope: EnvironmentScope | Literal["shared", "user", "session"],
    expected_scope: EnvironmentScope,
) -> None:
    """Verify protocol compliance, file read/write/stream roundtrip, and listing order."""
    env = LocalEnvironment(tmp_path, scope=scope)
    assert isinstance(env, AgentEnvironment)
    assert env.scope is expected_scope
    assert env.root == tmp_path.resolve(strict=True)
    assert env.released is False

    written_bytes = await env.write_file("nested/payload.bin", b"abcdef12345")
    written_text = await env.write_file("hello.txt", "héllo")
    assert written_bytes == 11
    assert written_text == 6

    assert await env.read_file("nested/payload.bin") == b"abcdef12345"
    assert await env.read_file("hello.txt") == b"h\xc3\xa9llo"

    chunks = await _collect_chunks(env.read_file_stream("nested/payload.bin", chunk_size=4))
    assert chunks == [b"abcd", b"ef12", b"345"]
    assert b"".join(chunks) == b"abcdef12345"

    flat = await env.list_files()
    assert flat == [
        EnvironmentFileEntry(path="hello.txt", size=6, is_dir=False),
        EnvironmentFileEntry(path="nested", size=0, is_dir=True),
    ]

    recursive = await env.list_files(recursive=True)
    assert recursive == [
        EnvironmentFileEntry(path="hello.txt", size=6, is_dir=False),
        EnvironmentFileEntry(path="nested", size=0, is_dir=True),
        EnvironmentFileEntry(path="nested/payload.bin", size=11, is_dir=False),
    ]

    sub_list = await env.list_files("nested")
    assert sub_list == [EnvironmentFileEntry(path="nested/payload.bin", size=11, is_dir=False)]
    await env.release()


@pytest.mark.parametrize(
    ("path_case", "kind"),
    [
        ("../outside.txt", "literal"),
        ("/etc/passwd", "literal"),
        ("sub/../../outside.txt", "literal"),
        ("bad\x00name", "literal"),
        ("escape_file.txt", "symlink_file"),
        ("escape_dir/secret.txt", "symlink_dir_child"),
        ("escape_dir", "symlink_dir"),
    ],
)
@pytest.mark.parametrize(
    "operation",
    ["read", "stream", "write", "list", "exec_cwd"],
)
async def test_local_environment_blocks_traversal_and_symlink_escapes(
    tmp_path: Path,
    path_case: str,
    kind: Literal["literal", "symlink_file", "symlink_dir_child", "symlink_dir"],
    operation: Literal["read", "stream", "write", "list", "exec_cwd"],
) -> None:
    """Verify traversal, absolute paths, NUL bytes, and symlink escapes are blocked or excluded."""
    workspace = tmp_path / "workspace"
    workspace.mkdir()
    outside_dir = tmp_path / "outside"
    outside_dir.mkdir()
    outside_file = outside_dir / "secret.txt"
    outside_file.write_bytes(b"secret")

    if kind == "symlink_file":
        (workspace / "escape_file.txt").symlink_to(outside_file)
    elif kind in {"symlink_dir", "symlink_dir_child"}:
        (workspace / "escape_dir").symlink_to(outside_dir)

    env = LocalEnvironment(workspace)
    try:
        if operation == "read":
            with pytest.raises(EnvironmentPathError):
                await env.read_file(path_case)
        elif operation == "stream":
            with pytest.raises(EnvironmentPathError):
                await _collect_chunks(env.read_file_stream(path_case))
        elif operation == "write":
            with pytest.raises(EnvironmentPathError):
                await env.write_file(path_case, b"blocked")
        elif operation == "list":
            root_entries = await env.list_files(recursive=True)
            assert all(not entry.path.startswith("escape_") for entry in root_entries)
            with pytest.raises(EnvironmentPathError):
                await env.list_files(path_case)
        elif operation == "exec_cwd":
            with pytest.raises(EnvironmentPathError):
                await env.exec([sys.executable, "-c", "print('ok')"], cwd=path_case)
    finally:
        await env.release()


@pytest.mark.parametrize(
    ("payload_size", "max_bytes", "should_raise"),
    [
        (16, 16, False),
        (17, 16, True),
        (64, 32, True),
    ],
)
async def test_local_environment_read_limit_enforcement(
    tmp_path: Path,
    payload_size: int,
    max_bytes: int,
    should_raise: bool,
) -> None:
    """Verify read_file enforces max_bytes and raises ValueError when exceeded."""
    env = LocalEnvironment(tmp_path)
    payload = b"x" * payload_size
    await env.write_file("data.bin", payload)

    if should_raise:
        with pytest.raises(ValueError, match="exceeds max_bytes"):
            await env.read_file("data.bin", max_bytes=max_bytes)
    else:
        assert await env.read_file("data.bin", max_bytes=max_bytes) == payload

    await env.release()


async def test_local_environment_exec_argv_env_and_truncation(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify exec passes explicit env without ambient secrets, caps output, and rejects str commands."""
    monkeypatch.setenv("VERTEBRA_AMBIENT_SECRET", "do-not-leak")
    env = LocalEnvironment(tmp_path)

    script = (
        "import os, sys; "
        "assert os.environ.get('VERTEBRA_AMBIENT_SECRET') is None; "
        "sys.stdout.write(os.environ['CUSTOM_VAR'] + ':' + ('A' * 200)); "
        "sys.stderr.write('E' * 200)"
    )
    result = await env.exec(
        [sys.executable, "-c", script],
        max_output_bytes=64,
        env={"CUSTOM_VAR": "prop"},
    )
    assert isinstance(result, ExecResult)
    assert result.exit_code == 0
    assert result.timed_out is False
    assert result.truncated is True
    assert result.stdout.startswith("prop:")
    assert len(result.stdout.encode("utf-8")) == 64
    assert len(result.stderr.encode("utf-8")) == 64
    assert result.duration_ms >= 0.0

    with pytest.raises(TypeError, match="argument sequence"):
        await env.exec("echo nope")
    with pytest.raises(ValueError, match="must not be empty"):
        await env.exec([])

    await env.release()


async def test_local_environment_exec_timeout_kills_process(tmp_path: Path) -> None:
    """Verify exec kills timed-out subprocesses promptly and returns timed_out=True."""
    env = LocalEnvironment(tmp_path)
    started = time.monotonic()
    result = await env.exec(
        [sys.executable, "-c", "import time; time.sleep(10)"],
        timeout_seconds=0.15,
    )
    elapsed = time.monotonic() - started
    assert result.timed_out is True
    assert result.exit_code == -1
    assert elapsed < 3.0
    await env.release()


async def test_local_environment_exec_cancellation_reaps_process(tmp_path: Path) -> None:
    """Verify cancelling an active exec task kills and reaps the child subprocess."""
    env = LocalEnvironment(tmp_path)
    pid_file = tmp_path / "child.pid"
    script = f"import os, pathlib, time; pathlib.Path({str(pid_file)!r}).write_text(str(os.getpid())); time.sleep(10)"
    task = asyncio.create_task(env.exec([sys.executable, "-c", script], timeout_seconds=10.0))

    child_pid = await _wait_for_pid_file(pid_file)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task

    with pytest.raises(ProcessLookupError):
        os.kill(child_pid, 0)

    await env.release()


@pytest.mark.parametrize(
    ("post_op"),
    ["read", "stream", "write", "list", "exec"],
)
async def test_local_environment_release_idempotency_and_ownership(
    tmp_path: Path,
    post_op: Literal["read", "stream", "write", "list", "exec"],
) -> None:
    """Verify release is idempotent, cleans only owned roots, and blocks post-release calls."""
    ephemeral = LocalEnvironment()
    ephemeral_root = ephemeral.root
    assert ephemeral_root.exists()
    await ephemeral.write_file("note.txt", "temp")
    await ephemeral.release()
    assert ephemeral.released is True
    assert not ephemeral_root.exists()
    await ephemeral.release()

    if post_op == "read":
        with pytest.raises(RuntimeError):
            await ephemeral.read_file("note.txt")
    elif post_op == "stream":
        with pytest.raises(RuntimeError):
            await _collect_chunks(ephemeral.read_file_stream("note.txt"))
    elif post_op == "write":
        with pytest.raises(RuntimeError):
            await ephemeral.write_file("note.txt", b"x")
    elif post_op == "list":
        with pytest.raises(RuntimeError):
            await ephemeral.list_files()
    elif post_op == "exec":
        with pytest.raises(RuntimeError):
            await ephemeral.exec([sys.executable, "-c", "print('hi')"])

    caller_dir = tmp_path / "caller_owned"
    caller_dir.mkdir()
    async with LocalEnvironment(caller_dir) as borrowed:
        await borrowed.write_file("keep.txt", "stay")
    assert borrowed.released is True
    assert (caller_dir / "keep.txt").read_text() == "stay"


async def test_local_environment_missing_root_and_invalid_limits(tmp_path: Path) -> None:
    """Verify create_root=False fails on missing root and invalid numeric limits fail fast."""
    with pytest.raises(FileNotFoundError):
        LocalEnvironment(tmp_path / "missing", create_root=False)
    with pytest.raises(ValueError, match="positive integer"):
        LocalEnvironment(tmp_path, max_read_bytes=0)
    with pytest.raises(ValueError, match="positive finite"):
        LocalEnvironment(tmp_path, default_timeout_seconds=-1.0)
    with pytest.raises(ValueError, match="positive integer"):
        LocalEnvironment(tmp_path, default_max_output_bytes=False)


async def test_local_environment_aclose_and_timeout_kills_process_group(tmp_path: Path) -> None:
    """LocalEnvironment.aclose releases owned roots and timed-out exec kills child process groups."""
    owned = LocalEnvironment()
    owned_root = owned.root
    assert owned_root.exists()
    await owned.aclose()
    assert owned.released is True
    assert not owned_root.exists()

    if os.name == "nt":
        return

    env = LocalEnvironment(tmp_path)
    grandchild_pid_file = tmp_path / "grandchild.pid"
    script = (
        "import os, pathlib, subprocess, sys, time; "
        "p = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(30)']); "
        f"pathlib.Path({str(grandchild_pid_file)!r}).write_text(str(p.pid)); "
        "time.sleep(30)"
    )
    try:
        result = await env.exec([sys.executable, "-c", script], timeout_seconds=0.6)
        assert result.timed_out is True
        if grandchild_pid_file.exists():
            grandchild_pid = int(grandchild_pid_file.read_text().strip())
            await asyncio.sleep(0.1)
            stat_path = Path(f"/proc/{grandchild_pid}/stat")
            try:
                os.kill(grandchild_pid, 0)
            except ProcessLookupError:
                pass
            else:
                assert stat_path.exists() and ") Z " in stat_path.read_text()
    finally:
        await env.aclose()


@pytest.mark.skipif(os.name != "posix", reason="POSIX dir_fd + O_NOFOLLOW containment checks")
@pytest.mark.parametrize(
    "operation",
    ["read", "stream", "write", "list"],
)
async def test_local_environment_posix_nofollow_blocks_dangling_and_leaf_symlinks(
    tmp_path: Path,
    operation: Literal["read", "stream", "write", "list"],
) -> None:
    """POSIX O_NOFOLLOW traversal rejects dangling and leaf symlinks without creating outside files."""
    workspace = tmp_path / "workspace"
    workspace.mkdir()
    outside = tmp_path / "outside"
    outside.mkdir()
    outside_target = outside / "created_via_dangling.txt"
    (workspace / "dangling.txt").symlink_to(outside_target)
    (workspace / "nested").mkdir()
    (workspace / "nested" / "link_dir").symlink_to(outside)

    env = LocalEnvironment(workspace)
    try:
        if operation == "read":
            with pytest.raises(EnvironmentPathError):
                await env.read_file("dangling.txt")
            with pytest.raises(EnvironmentPathError):
                await env.read_file("nested/link_dir/any.txt")
        elif operation == "stream":
            with pytest.raises(EnvironmentPathError):
                await _collect_chunks(env.read_file_stream("dangling.txt"))
            with pytest.raises(EnvironmentPathError):
                await _collect_chunks(env.read_file_stream("nested/link_dir/any.txt"))
        elif operation == "write":
            with pytest.raises(EnvironmentPathError):
                await env.write_file("dangling.txt", b"should-not-create")
            assert not outside_target.exists()
            with pytest.raises(EnvironmentPathError):
                await env.write_file("nested/link_dir/sub/file.txt", b"should-not-create", create_parents=True)
            assert not (outside / "sub").exists()
        elif operation == "list":
            listed = await env.list_files(recursive=True)
            assert [entry.path for entry in listed] == ["nested"]
            with pytest.raises(EnvironmentPathError):
                await env.list_files("nested/link_dir")
    finally:
        await env.aclose()


async def test_local_environment_directory_and_file_type_errors(tmp_path: Path) -> None:
    """Verify reading/writing a directory and listing a regular file raise standard OS errors."""
    env = LocalEnvironment(tmp_path)
    try:
        await env.write_file("dir/item.txt", "hello")
        with pytest.raises(IsADirectoryError):
            await env.read_file("dir")
        with pytest.raises(IsADirectoryError):
            await _collect_chunks(env.read_file_stream("dir"))
        with pytest.raises(IsADirectoryError):
            await env.write_file("dir", b"nope")
        with pytest.raises(NotADirectoryError):
            await env.list_files("dir/item.txt")
        with pytest.raises(FileNotFoundError):
            await env.write_file("missing_parent/item.txt", b"nope", create_parents=False)
    finally:
        await env.aclose()


@pytest.mark.parametrize("trailing_path", ["foo/", "foo\\", "nested/bar/"])
async def test_local_environment_rejects_trailing_slash_on_file_operations(
    tmp_path: Path,
    trailing_path: str,
) -> None:
    """File reads, streams, and writes reject trailing directory separators while list_files and exec cwd allow them."""
    env = LocalEnvironment(tmp_path)
    try:
        await env.write_file("existing", b"hello")
        await env.write_file("sub/item.txt", b"data")

        with pytest.raises(IsADirectoryError):
            await env.write_file(trailing_path, b"nope")
        assert not (tmp_path / trailing_path.rstrip("/\\")).exists()

        with pytest.raises(IsADirectoryError):
            await env.read_file("existing/")
        with pytest.raises(IsADirectoryError):
            await env.read_file("existing\\")
        with pytest.raises(IsADirectoryError):
            await _collect_chunks(env.read_file_stream("existing/"))

        with pytest.raises(EnvironmentPathError):
            await env.write_file("../outside/", b"nope")
        with pytest.raises(EnvironmentPathError):
            await env.read_file("./")

        listed = await env.list_files("sub/")
        assert listed == [EnvironmentFileEntry(path="sub/item.txt", size=4, is_dir=False)]
        exec_res = await env.exec([sys.executable, "-c", "import os; print(os.path.basename(os.getcwd()))"], cwd="sub/")
        assert exec_res.exit_code == 0
        assert exec_res.stdout.strip() == "sub"
    finally:
        await env.aclose()
