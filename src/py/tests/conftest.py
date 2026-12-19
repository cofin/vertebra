"""Pytest configuration for Vertebra test suite.

Runs async tests and async fixtures natively on Python 3.12+ ``asyncio.Runner`` backed
by ``vertebra.utils.concurrency.create_event_loop`` (honoring ``VERTEBRA_LOOP``).
"""

import asyncio
import glob
import importlib.util
import inspect
import os
import uuid
from collections.abc import AsyncGenerator, Generator, Iterable, Mapping, Sequence
from pathlib import Path
from typing import Any, Final

import pytest

from vertebra.utils.concurrency import create_runner

_SHM_ROOT: Final[Path] = Path("/dev/shm")
_BROAD_SHM_PATTERNS: Final[tuple[str, ...]] = ("test-*", "vtb-*", "*vertebra*")
_ASYNC_RUNNER_KEY: Final[pytest.StashKey[asyncio.Runner]] = pytest.StashKey()

_CANDIDATE_DB_PLUGINS = (
    "pytest_databases.docker.postgres",
    "pytest_databases.embedded.postgres",
    "pytest_databases.docker.pgbouncer",
    "pytest_databases.docker.cockroachdb",
    "pytest_databases.docker.mysql",
    "pytest_databases.docker.mariadb",
    "pytest_databases.docker.oracle",
    "pytest_databases.docker.mssql",
    "pytest_databases.docker.db2",
    "pytest_databases.docker.mongodb",
    "pytest_databases.docker.sybase",
    "pytest_databases.docker.redis",
    "pytest_databases.docker.valkey",
    "pytest_databases.docker.rustfs",
    "pytest_databases.docker.seaweedfs",
    "pytest_databases.docker.garage",
    "pytest_databases.docker.floci",
    "pytest_databases.docker.azure_blob",
    "pytest_databases.docker.maildotnull",
    "pytest_databases.docker.mailpit",
    "pytest_databases.docker.spanner",
    "pytest_databases.docker.bigquery",
)

pytest_plugins = [
    plugin
    for plugin in _CANDIDATE_DB_PLUGINS
    if importlib.util.find_spec("pytest_databases") is not None and importlib.util.find_spec(plugin) is not None
]


type _ScopeNode = pytest.Item | pytest.Collector


@pytest.hookimpl(wrapper=True)
def pytest_fixture_setup(
    fixturedef: pytest.FixtureDef[Any],
    request: pytest.FixtureRequest,
) -> Generator[None, Any, Any]:
    """Execute async coroutine and async generator fixtures on the scope's ``asyncio.Runner``."""
    func: Any = fixturedef.func
    is_async_gen = inspect.isasyncgenfunction(func)
    is_coro_fn = inspect.iscoroutinefunction(func)
    if not is_async_gen and not is_coro_fn:
        return (yield)

    if request.instance is not None and inspect.ismethod(func) and isinstance(request.instance, type(func.__self__)):
        target_func: Any = func.__func__.__get__(request.instance)
    else:
        target_func = func

    def _run_fixture(**kwargs: Any) -> Any:
        runner = _acquire_scope_runner(request)
        if is_async_gen:
            agen: AsyncGenerator[Any, Any] = target_func(**kwargs)
            try:
                value = runner.run(anext(agen))
            except StopAsyncIteration:
                msg = f"{request.fixturename} did not yield a value"
                raise ValueError(msg) from None

            fixture_name = request.fixturename or "<async fixture>"

            def _teardown() -> None:
                runner.run(_finish_async_fixture(agen, fixture_name))

            request.addfinalizer(_teardown)
            return value
        return runner.run(target_func(**kwargs))

    fixturedef_obj: Any = fixturedef
    fixturedef_obj.func = _run_fixture
    try:
        return (yield)
    finally:
        fixturedef_obj.func = func


@pytest.hookimpl(tryfirst=True)
def pytest_pyfunc_call(pyfuncitem: pytest.Function) -> bool | None:
    """Execute ``async def`` tests on the active scope's ``asyncio.Runner`` or a fresh runner."""
    testfunction = pyfuncitem.obj
    if not inspect.iscoroutinefunction(testfunction):
        return None
    funcargs = pyfuncitem.funcargs
    testargs = {arg: funcargs[arg] for arg in pyfuncitem._fixtureinfo.argnames}
    active_runner = _find_active_runner(pyfuncitem)
    if active_runner is not None:
        active_runner.run(testfunction(**testargs))
        return True
    with create_runner() as runner:
        runner.run(testfunction(**testargs))
    return True


def pytest_sessionfinish(session: pytest.Session, exitstatus: int) -> None:
    """Sweep remaining test shared-memory segments when the controller session ends."""
    del session, exitstatus
    if not _is_xdist_worker():
        _sweep_shm(_SHM_ROOT, _BROAD_SHM_PATTERNS)


@pytest.fixture()
def shm_name(_issued_shm_names: list[str]) -> str:
    """Unique shared memory name to avoid test collisions."""
    name = f"test-{uuid.uuid4().hex[:8]}"
    _issued_shm_names.append(name)
    return name


def _find_active_runner(node: _ScopeNode) -> asyncio.Runner | None:
    """Return the active ``asyncio.Runner`` stashed on ``node`` or any enclosing scope node."""
    current: _ScopeNode | None = node
    while current is not None:
        runner = current.stash.get(_ASYNC_RUNNER_KEY, None)
        if runner is not None:
            return runner
        current = current.parent
    return None


def _acquire_scope_runner(request: pytest.FixtureRequest) -> asyncio.Runner:
    """Reuse an active enclosing runner or create and stash a new ``asyncio.Runner`` on ``request.node``."""
    owner: _ScopeNode = request.node
    existing = _find_active_runner(owner)
    if existing is not None:
        return existing
    runner = create_runner()
    owner.stash[_ASYNC_RUNNER_KEY] = runner

    def _close_runner() -> None:
        if _ASYNC_RUNNER_KEY in owner.stash:
            del owner.stash[_ASYNC_RUNNER_KEY]
        runner.close()

    owner.addfinalizer(_close_runner)
    return runner


async def _finish_async_fixture(agen: AsyncGenerator[Any, Any], fixturename: str) -> None:
    """Advance an async generator fixture to completion during teardown."""
    try:
        await anext(agen)
    except StopAsyncIteration:
        return
    await agen.aclose()
    msg = f"Async generator fixture {fixturename!r} yielded more than once"
    raise RuntimeError(msg)


def _is_xdist_worker(environ: Mapping[str, str] | None = None) -> bool:
    """Return True when running inside a pytest-xdist worker process."""
    env = os.environ if environ is None else environ
    return "PYTEST_XDIST_WORKER" in env


def _post_test_patterns(issued: Sequence[str], *, is_worker: bool) -> tuple[str, ...]:
    """Return shared-memory glob patterns to sweep after a single test."""
    if is_worker:
        return tuple(f"{glob.escape(name)}*" for name in issued)
    return _BROAD_SHM_PATTERNS


def _sweep_shm(root: Path, patterns: Iterable[str]) -> int:
    """Remove matching shared-memory entries under root and return the removed count."""
    if not root.is_dir():
        return 0
    removed = 0
    for pattern in patterns:
        for entry in root.glob(pattern):
            try:
                entry.unlink()
            except OSError:
                continue
            removed += 1
    return removed


@pytest.fixture()
def _issued_shm_names() -> list[str]:
    """Track shared-memory names issued by shm_name during a single test."""
    return []


_ISOLATED_ENV_KEYS: Final[tuple[str, ...]] = (
    "FLASK_APP",
    "LITESTAR_APP",
    "LITESTAR_APP_DIR",
    "VERTEBRA_APP",
    "VERTEBRA_APP_DIR",
    "VERTEBRA_RUST_OFFLOAD",
    "VERTEBRA_SERVER_ACTIVE",
)


@pytest.fixture(autouse=True)
def _isolate_offload_env() -> Any:
    """Restore runtime offload environment flags after each test to prevent cross-test bleed."""
    previous = {key: os.environ.get(key) for key in _ISOLATED_ENV_KEYS}
    try:
        yield
    finally:
        for key, value in previous.items():
            if value is None:
                os.environ.pop(key, None)
            else:
                os.environ[key] = value


@pytest.fixture(autouse=True)
def _cleanup_shm(_issued_shm_names: list[str]) -> Any:
    """Clean up stale shared memory after each test."""
    yield
    _sweep_shm(
        _SHM_ROOT,
        _post_test_patterns(_issued_shm_names, is_worker=_is_xdist_worker()),
    )
