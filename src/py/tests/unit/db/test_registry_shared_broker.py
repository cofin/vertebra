"""Shared-memory broker resolution for processes started without ``vtb run``."""

import multiprocessing as mp
import os
import sys
from collections.abc import Iterator

import pytest

from vertebra._vertebra import LeaseBroker
from vertebra.db.registry import BROKER_NAME_ENV, DatabaseRegistry

pytestmark = pytest.mark.skipif(sys.platform == "win32", reason="named shared memory is POSIX only")


@pytest.fixture
def clean_env(monkeypatch: pytest.MonkeyPatch) -> Iterator[pytest.MonkeyPatch]:
    """Clear the variables broker resolution reads, restoring them after the test."""
    for name in (
        "VERTEBRA_BROKER_SHM_FD",
        "VERTEBRA_BROKER_SHM_SIZE",
        "VERTEBRA_BROKER_POOL_SIZE",
        "VERTEBRA_BROKER_MAX_OVERFLOW",
        BROKER_NAME_ENV,
    ):
        monkeypatch.delenv(name, raising=False)
    yield monkeypatch


def test_first_process_creates_a_named_segment_and_exports_its_name(clean_env: pytest.MonkeyPatch) -> None:
    """A process with no broker variables creates ``/vtb-pool-<pid>-<random>`` and exports the name."""
    broker = DatabaseRegistry._resolve_default_broker(2, 0)
    try:
        name = os.environ[BROKER_NAME_ENV]
        assert name.startswith(f"/vtb-pool-{os.getpid()}-")
        assert len(name) <= 31
        assert broker.owner_pid == os.getpid()
        assert LeaseBroker.open_named(name).owner_pid == os.getpid()
    finally:
        broker.unlink()


def test_spawned_process_draws_on_the_parent_segment(clean_env: pytest.MonkeyPatch) -> None:
    """A process started from the script inherits the name and takes its lease from the same table."""
    broker = DatabaseRegistry._resolve_default_broker(4, 0)
    try:
        ctx = mp.get_context("spawn")
        results: mp.Queue[tuple[str | None, int, bool]] = ctx.Queue()
        child = ctx.Process(target=_child_takes_a_lease, args=(results,))
        child.start()
        name, child_pid, leased = results.get(timeout=30)
        child.join(timeout=30)
        assert child.exitcode == 0
        assert name == os.environ[BROKER_NAME_ENV]
        assert leased
        assert len(broker.active_leases_for_worker(child_pid)) == 1
    finally:
        broker.unlink()


def test_named_segment_in_the_environment_is_attached(clean_env: pytest.MonkeyPatch) -> None:
    """``VERTEBRA_BROKER_SHM_NAME`` attaches to an existing segment instead of creating one."""
    name = f"/vtb-pool-t{os.getpid()}"
    owner = LeaseBroker.create_named(name, pool_size=1, max_overflow=0)
    try:
        clean_env.setenv(BROKER_NAME_ENV, name)
        attached = DatabaseRegistry._resolve_default_broker(8, 8)
        assert attached.try_acquire(os.getpid()) is not None
        assert owner.try_acquire(os.getpid()) is None
    finally:
        owner.unlink()


def test_size_variables_bound_a_created_segment(clean_env: pytest.MonkeyPatch) -> None:
    """``VERTEBRA_BROKER_POOL_SIZE`` and ``VERTEBRA_BROKER_MAX_OVERFLOW`` size the segment a script creates."""
    clean_env.setenv("VERTEBRA_BROKER_POOL_SIZE", "2")
    clean_env.setenv("VERTEBRA_BROKER_MAX_OVERFLOW", "0")
    broker = DatabaseRegistry._resolve_default_broker(32, 16)
    try:
        grants = [broker.try_acquire(os.getpid()) for _ in range(3)]
        assert [grant is not None for grant in grants] == [True, True, False]
    finally:
        broker.unlink()


def _child_takes_a_lease(results: "mp.Queue[tuple[str | None, int, bool]]") -> None:
    """Resolve the default broker in a spawned process, take one lease, and report the segment name."""
    broker = DatabaseRegistry._resolve_default_broker(4, 0)
    grant = broker.try_acquire(os.getpid())
    results.put((os.environ.get(BROKER_NAME_ENV), os.getpid(), grant is not None))
