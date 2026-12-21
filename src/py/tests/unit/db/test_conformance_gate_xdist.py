"""Unit tests for xdist controller-side ConformanceGate aggregation and worker naming fixtures."""

import contextlib
import os
import re
import subprocess
import sys
from pathlib import Path
from typing import Any, Literal, cast

import msgspec
import pytest

from tests._identifiers import _sanitize_worker_id, make_unique_identifier
from tests.integration.conformance_gate import ConformanceGate
from tests.integration.conformance_plugin import (
    _CONFORMANCE_ENGINES_PROP,
    _CONTROLLER_PLUGIN_NAME,
    _DESELECTED_WORKEROUTPUT_KEY,
    _GATE_STASH_KEY,
    _ConformanceGateControllerPlugin,
    pytest_configure,
    pytest_deselected,
    pytest_runtest_makereport,
    pytest_sessionfinish,
    pytest_terminal_summary,
    pytest_testnodedown,
)

_SQL_IDENTIFIER_RE = re.compile(r"^[A-Za-z][A-Za-z0-9_]*$")
_HEX6_RE = re.compile(r"^[0-9a-fA-F]{6}$")


class _StubMarker(msgspec.Struct):
    """Minimal pytest Mark stand-in carrying positional arguments."""

    args: tuple[Any, ...]


class _StubItem(msgspec.Struct):
    """Minimal pytest Item double supporting markers and config stash lookup."""

    nodeid: str
    config: pytest.Config
    engines: tuple[str, ...] = ()

    @property
    def path(self) -> Path:
        """Resolve the file portion of the test node identifier."""
        return Path(self.nodeid.split("::", 1)[0]).resolve()

    def iter_markers(self, name: str | None = None) -> list[_StubMarker]:
        """Return matching ``driver_engine`` markers for ``ConformanceGate.item_engines``."""
        if name == ConformanceGate.ENGINE_MARKER and self.engines:
            return [_StubMarker(args=self.engines)]
        return []


class _StubOutcome(msgspec.Struct):
    """Minimal pluggy hookwrapper outcome returning a single ``TestReport``."""

    report: pytest.TestReport

    def get_result(self) -> pytest.TestReport:
        """Return the wrapped report."""
        return self.report


class _StubSession(msgspec.Struct):
    """Minimal pytest Session double recording ``exitstatus`` mutations."""

    config: pytest.Config
    exitstatus: int | pytest.ExitCode = pytest.ExitCode.OK


class _StubWorkerNode(msgspec.Struct):
    """Minimal xdist WorkerController double exposing ``config`` and ``workeroutput``."""

    config: pytest.Config
    workeroutput: dict[str, Any]


class _StubTerminalReporter(msgspec.Struct):
    """Minimal TerminalReporter double capturing summary banners and session exit status."""

    _session: _StubSession
    stats: dict[str, list[Any]] = msgspec.field(default_factory=dict)
    messages: list[tuple[str, str]] = msgspec.field(default_factory=list)

    def write_sep(self, sep: str, title: str = "", **kwargs: Any) -> None:
        """Record terminal separator banners emitted during summary failure reporting."""
        _ = kwargs
        self.messages.append((sep, title))


def _make_report(
    nodeid: str,
    *,
    when: Literal["setup", "call", "teardown"] = "call",
    outcome: Literal["passed", "failed", "skipped"] = "passed",
    engines: list[str] | None = None,
    longrepr: Any = None,
    wasxfail: str | None = None,
) -> pytest.TestReport:
    """Build a real ``pytest.TestReport`` carrying optional conformance user properties."""
    report = pytest.TestReport(
        nodeid=nodeid,
        location=("src/py/tests/integration/db/test_driver_conformance.py", 1, nodeid),
        keywords={},
        outcome=outcome,
        longrepr=longrepr,
        when=when,
    )
    if wasxfail is not None:
        report.wasxfail = wasxfail
    if engines is not None:
        report.user_properties.append((_CONFORMANCE_ENGINES_PROP, engines))
    return report


def _run_makereport(item: _StubItem, report: pytest.TestReport) -> pytest.TestReport:
    """Drive the ``pytest_runtest_makereport`` hookwrapper against ``item`` and ``report``."""
    wrapper = pytest_runtest_makereport(cast("pytest.Item", item), cast("pytest.CallInfo[None]", None))
    next(wrapper)
    with contextlib.suppress(StopIteration):
        wrapper.send(_StubOutcome(report))
    return report


def test_empty_worker_shard_exits_ok_while_controller_aggregates_passing_worker() -> None:
    """An xdist worker with zero gated tests exits OK while the controller aggregates gw0."""
    worker_config = pytest.Config.fromdictargs({}, [])
    cast("Any", worker_config).workerinput = {"workerid": "gw1"}
    worker_config.stash[_GATE_STASH_KEY] = ConformanceGate(frozenset({"mysql"}))
    worker_session = _StubSession(config=worker_config)

    pytest_sessionfinish(cast("pytest.Session", worker_session), pytest.ExitCode.OK)
    assert worker_session.exitstatus == pytest.ExitCode.OK

    controller_config = pytest.Config.fromdictargs({}, [])
    controller_gate = ConformanceGate(frozenset({"mysql"}))
    controller_config.stash[_GATE_STASH_KEY] = controller_gate
    plugin = _ConformanceGateControllerPlugin(controller_gate)

    nodeid = "src/py/tests/integration/db/test_driver_conformance.py::test_sync_execution_contract[mysql]"
    plugin.pytest_runtest_logreport(_make_report(nodeid, when="setup", outcome="passed", engines=["mysql"]))
    plugin.pytest_runtest_logreport(_make_report(nodeid, when="call", outcome="passed", engines=["mysql"]))
    plugin.pytest_runtest_logreport(_make_report(nodeid, when="teardown", outcome="passed", engines=["mysql"]))

    assert controller_gate.failures() == []
    controller_session = _StubSession(config=controller_config)
    pytest_sessionfinish(cast("pytest.Session", controller_session), pytest.ExitCode.OK)
    assert controller_session.exitstatus == pytest.ExitCode.OK


@pytest.mark.parametrize(
    ("when", "outcome", "longrepr", "wasxfail", "expected_substring"),
    [
        (
            "setup",
            "skipped",
            ("test_driver_conformance.py", 12, "Skipped: docker unavailable"),
            None,
            "rejected 1 skipped test(s)",
        ),
        (
            "call",
            "skipped",
            ("test_driver_conformance.py", 42, "Skipped: runtime skip"),
            None,
            "rejected 1 skipped test(s)",
        ),
        (
            "call",
            "skipped",
            ("test_driver_conformance.py", 42, "xfail reason"),
            "known backend limitation",
            "rejected 1 xfail/xpass test(s)",
        ),
    ],
    ids=["worker_setup_skip", "worker_call_skip", "worker_call_xfail"],
)
def test_controller_fails_on_worker_skip_or_xfail(
    when: Literal["setup", "call", "teardown"],
    outcome: Literal["passed", "failed", "skipped"],
    longrepr: tuple[str, int, str],
    wasxfail: str | None,
    expected_substring: str,
) -> None:
    """Controller logreport records worker skips and xfails and fails sessionfinish and summary."""
    controller_config = pytest.Config.fromdictargs({}, [])
    controller_gate = ConformanceGate(frozenset({"oracle"}))
    controller_config.stash[_GATE_STASH_KEY] = controller_gate
    plugin = _ConformanceGateControllerPlugin(controller_gate)

    passing_nodeid = "src/py/tests/integration/db/test_oracle_native.py::test_passing"
    bad_nodeid = "src/py/tests/integration/db/test_oracle_native.py::test_bad"
    plugin.pytest_runtest_logreport(_make_report(passing_nodeid, when="call", outcome="passed", engines=["oracle"]))
    plugin.pytest_runtest_logreport(
        _make_report(bad_nodeid, when=when, outcome=outcome, engines=["oracle"], longrepr=longrepr, wasxfail=wasxfail)
    )

    failures = controller_gate.failures()
    assert len(failures) == 1
    assert expected_substring in failures[0]

    session = _StubSession(config=controller_config)
    pytest_sessionfinish(cast("pytest.Session", session), pytest.ExitCode.OK)
    assert session.exitstatus == pytest.ExitCode.TESTS_FAILED

    summary_session = _StubSession(config=controller_config)
    reporter = _StubTerminalReporter(_session=summary_session)
    pytest_terminal_summary(reporter, pytest.ExitCode.OK, controller_config)
    assert summary_session.exitstatus == pytest.ExitCode.TESTS_FAILED
    assert any(expected_substring in title for _, title in reporter.messages)


def test_controller_fails_when_zero_total_gated_tests_execute() -> None:
    """Active controller gate fails when zero matching reports arrive from all workers."""
    controller_config = pytest.Config.fromdictargs({}, [])
    controller_gate = ConformanceGate(frozenset({"mssql"}))
    controller_config.stash[_GATE_STASH_KEY] = controller_gate
    plugin = _ConformanceGateControllerPlugin(controller_gate)

    plugin.pytest_runtest_logreport(
        _make_report(
            "src/py/tests/integration/db/test_driver_conformance.py::test_other[sqlite]",
            when="call",
            outcome="passed",
            engines=["sqlite"],
        )
    )

    failures = controller_gate.failures()
    assert failures == ["VERTEBRA_CONFORMANCE_ENGINES engine 'mssql' executed 0 conformance tests"]

    session = _StubSession(config=controller_config)
    pytest_sessionfinish(cast("pytest.Session", session), pytest.ExitCode.OK)
    assert session.exitstatus == pytest.ExitCode.TESTS_FAILED


def test_serial_makereport_then_logreport_records_once_without_double_counting(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Serial execution tags reports in makereport and records exactly once in logreport."""
    monkeypatch.setenv("VERTEBRA_CONFORMANCE_ENGINES", "mysql")
    config = pytest.Config.fromdictargs({}, [])
    pytest_configure(config)

    assert config.pluginmanager.has_plugin(_CONTROLLER_PLUGIN_NAME)
    plugin = config.pluginmanager.get_plugin(_CONTROLLER_PLUGIN_NAME)
    assert isinstance(plugin, _ConformanceGateControllerPlugin)
    gate = config.stash[_GATE_STASH_KEY]

    nodeid = "src/py/tests/integration/db/test_mysql_native.py::test_skipped_once"
    item = _StubItem(nodeid=nodeid, config=config, engines=("mysql",))
    setup_report = _make_report(
        nodeid,
        when="setup",
        outcome="skipped",
        longrepr=("test_mysql_native.py", 10, "Skipped: missing fixture"),
    )

    _run_makereport(item, setup_report)
    _run_makereport(item, setup_report)

    engine_props = [value for key, value in setup_report.user_properties if key == _CONFORMANCE_ENGINES_PROP]
    assert engine_props == [["mysql"]]
    assert gate.failures() == ["VERTEBRA_CONFORMANCE_ENGINES engine 'mysql' executed 0 conformance tests"]

    plugin.pytest_runtest_logreport(setup_report)
    failures = gate.failures()
    assert any("rejected 1 skipped test(s)" in msg for msg in failures)


def test_worker_configure_does_not_register_controller_plugin(monkeypatch: pytest.MonkeyPatch) -> None:
    """Worker pytest_configure skips registering the controller aggregation plugin."""
    monkeypatch.setenv("VERTEBRA_CONFORMANCE_ENGINES", "mysql")
    worker_config = pytest.Config.fromdictargs({}, [])
    cast("Any", worker_config).workerinput = {"workerid": "gw0"}

    pytest_configure(worker_config)

    assert not worker_config.pluginmanager.has_plugin(_CONTROLLER_PLUGIN_NAME)
    assert worker_config.stash[_GATE_STASH_KEY].active


def test_worker_forwards_deselected_postgres_nodeids_to_controller(monkeypatch: pytest.MonkeyPatch) -> None:
    """Workers forward deselected PostgreSQL conformance nodeids once to the controller gate."""
    monkeypatch.setenv("VERTEBRA_CONFORMANCE_POSTGRES_REQUIRE_ZERO_SKIPS", "1")
    pg_nodeid = "src/py/tests/integration/db/test_postgres_queue_live.py::test_enqueue"
    other_nodeid = "src/py/tests/integration/db/test_mysql_native.py::test_select"

    controller_config = pytest.Config.fromdictargs({}, [])
    pytest_configure(controller_config)

    for worker_id in ("gw0", "gw1"):
        worker_config = pytest.Config.fromdictargs({}, [])
        workeroutput: dict[str, Any] = {}
        cast("Any", worker_config).workerinput = {"workerid": worker_id}
        cast("Any", worker_config).workeroutput = workeroutput
        pytest_configure(worker_config)

        pytest_deselected(
            cast(
                "list[pytest.Item]",
                [
                    _StubItem(nodeid=pg_nodeid, config=worker_config),
                    _StubItem(nodeid=other_nodeid, config=worker_config),
                ],
            )
        )
        worker_session = _StubSession(config=worker_config)
        pytest_sessionfinish(cast("pytest.Session", worker_session), pytest.ExitCode.OK)
        assert worker_session.exitstatus == pytest.ExitCode.OK
        assert workeroutput == {_DESELECTED_WORKEROUTPUT_KEY: [pg_nodeid]}

        pytest_testnodedown(_StubWorkerNode(config=controller_config, workeroutput=workeroutput), None)

    passed_report = _make_report(
        "src/py/tests/integration/db/test_postgres_queue_live.py::test_other",
        when="call",
        outcome="passed",
    )
    controller_session = _StubSession(config=controller_config)
    reporter = _StubTerminalReporter(_session=controller_session, stats={"passed": [passed_report]})
    controller_config.pluginmanager.register(reporter, name="terminalreporter")

    pytest_sessionfinish(cast("pytest.Session", controller_session), pytest.ExitCode.OK)
    assert controller_session.exitstatus == pytest.ExitCode.TESTS_FAILED

    summary_session = _StubSession(config=controller_config)
    summary_reporter = _StubTerminalReporter(_session=summary_session, stats={"passed": [passed_report]})
    pytest_terminal_summary(summary_reporter, pytest.ExitCode.OK, controller_config)
    assert summary_session.exitstatus == pytest.ExitCode.TESTS_FAILED
    assert any("rejected 1 deselected PostgreSQL test(s)" in title for _, title in summary_reporter.messages)


@pytest.mark.parametrize(
    ("worker_id", "expected_prefix"),
    [
        ("master", "vtb_master"),
        ("gw0", "vtb_gw0"),
        ("gw-1", "vtb_gw_1"),
        ("  GW-2/alpha  ", "vtb_gw_2_alpha"),
        ("---", "vtb_master"),
    ],
)
def test_sanitize_worker_id_and_prefix(worker_id: str, expected_prefix: str) -> None:
    """Worker IDs normalize to lowercase SQL-safe ``vtb_<wid>`` prefixes."""
    assert f"vtb_{_sanitize_worker_id(worker_id)}" == expected_prefix


@pytest.mark.parametrize(
    ("worker_id", "max_len", "uppercase"),
    [
        ("master", 24, True),
        ("gw0", 24, True),
        ("gw-1", 24, True),
        ("master", 30, False),
        ("gw0", 30, False),
        ("gw-1", 30, False),
        ("gw0", 63, False),
    ],
)
def test_make_unique_identifier_bounds_and_uniqueness(
    worker_id: str,
    max_len: int,
    uppercase: bool,
) -> None:
    """Generated identifiers obey length ceilings, SQL syntax, prefix/suffix invariants, and uniqueness."""
    prefix = f"vtb_{_sanitize_worker_id(worker_id)}"
    long_stem = "very_long_integration_table_and_queue_stem_name_exceeding_limits"

    first = make_unique_identifier(prefix, long_stem, max_len=max_len, uppercase=uppercase)
    second = make_unique_identifier(prefix, long_stem, max_len=max_len, uppercase=uppercase)

    assert first != second
    expected_prefix = f"{prefix}_".upper() if uppercase else f"{prefix}_"
    for ident in (first, second):
        assert len(ident) <= max_len
        assert _SQL_IDENTIFIER_RE.match(ident)
        assert ident.startswith(expected_prefix)
        suffix = ident.rsplit("_", maxsplit=1)[-1]
        assert _HEX6_RE.match(suffix)
        if uppercase:
            assert ident == ident.upper()
        else:
            assert ident == ident.lower()


def test_make_unique_identifier_rejects_impossible_max_len() -> None:
    """Requesting a max_len smaller than prefix + suffix raises ValueError."""
    with pytest.raises(ValueError, match="too small"):
        make_unique_identifier("vtb_master", "tbl", max_len=10)


@pytest.mark.parametrize("workers", ["0", "2"])
def test_controller_rejects_empty_lane_from_unit_directory(workers: str) -> None:
    """Require a conformance result even when no integration conftest loads.

    Strips ``COV_CORE_*`` so nested pytest does not perturb outer coverage state, and sets
    ``PYTEST_XDIST_WORKER`` when absent so ``tests.conftest`` skips the broad ``/dev/shm``
    sweep while ``conformance_plugin`` still runs as controller (no ``workerinput``).
    """
    env = {key: value for key, value in os.environ.items() if not key.startswith("COV_CORE_")}
    env["VERTEBRA_CONFORMANCE_ENGINES"] = "mysql"
    env.setdefault("PYTEST_XDIST_WORKER", "subprocess")
    proc = subprocess.run(
        [
            sys.executable,
            "-m",
            "pytest",
            "-q",
            "-n",
            workers,
            "src/py/tests/unit/db/test_integration_db_isolation_contract.py",
        ],
        env=env,
        capture_output=True,
        text=True,
        timeout=45,
        check=False,
    )
    assert proc.returncode == pytest.ExitCode.TESTS_FAILED, proc.stdout + proc.stderr
    assert "engine 'mysql' executed 0 conformance tests" in proc.stdout
