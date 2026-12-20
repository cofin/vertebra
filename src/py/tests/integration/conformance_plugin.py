"""Controller and worker hooks for zero-skip conformance lanes."""

import os
from collections.abc import Generator, Iterable, Mapping, Sequence
from pathlib import Path
from typing import Any, Final

import pytest

from tests.integration.conformance_gate import ConformanceGate

_ZERO_SKIP_ENV = "VERTEBRA_CONFORMANCE_POSTGRES_REQUIRE_ZERO_SKIPS"
_INTEGRATION_ROOT = Path(__file__).resolve().parent
_GATE_STASH_KEY = pytest.StashKey[ConformanceGate]()
_DESELECTED_STASH_KEY = pytest.StashKey[set[str]]()
_DESELECTED_WORKEROUTPUT_KEY: Final[str] = "vtb_deselected_nodeids"
_CONFORMANCE_ENGINES_PROP: Final[str] = ConformanceGate.ENGINES_PROPERTY
_CONTROLLER_PLUGIN_NAME: Final[str] = "vtb_conformance_gate_controller"


class _ConformanceGateControllerPlugin:
    """Controller-side pytest plugin aggregating conformance outcomes across xdist workers."""

    def __init__(self, gate: ConformanceGate) -> None:
        self._gate = gate

    def pytest_runtest_logreport(self, report: pytest.TestReport) -> None:
        """Record serialized worker or local reports carrying conformance engine metadata."""
        engines = ConformanceGate.report_engines(report)
        if engines:
            self._gate.record(report.nodeid, engines, report)


def pytest_configure(config: pytest.Config) -> None:
    """Register conformance markers and the active ``ConformanceGate``."""
    config.addinivalue_line(
        "markers",
        "driver_engine(engine): mark integration test with its target database driver engine",
    )
    config.addinivalue_line(
        "markers",
        "conformance(engine): mark integration test with its target conformance database engine",
    )
    gate = ConformanceGate.from_environ(os.environ)
    config.stash[_GATE_STASH_KEY] = gate
    config.stash[_DESELECTED_STASH_KEY] = set()
    if (
        gate.active
        and not hasattr(config, "workerinput")
        and not config.pluginmanager.has_plugin(_CONTROLLER_PLUGIN_NAME)
    ):
        config.pluginmanager.register(_ConformanceGateControllerPlugin(gate), name=_CONTROLLER_PLUGIN_NAME)


def pytest_collection_modifyitems(config: pytest.Config, items: list[pytest.Item]) -> None:
    """Filter integration items to the requested ``VERTEBRA_CONFORMANCE_ENGINES`` lane."""
    gate = config.stash.get(_GATE_STASH_KEY, None)
    if gate is None or not gate.active:
        return
    selected: list[pytest.Item] = []
    deselected: list[pytest.Item] = []
    for item in items:
        if gate.selects(item, _INTEGRATION_ROOT):
            selected.append(item)
        else:
            deselected.append(item)
    if deselected:
        config.hook.pytest_deselected(items=deselected)
        items[:] = selected


def pytest_deselected(items: Sequence[pytest.Item]) -> None:
    """Record deselected PostgreSQL conformance nodeids for xdist controller aggregation."""
    for item in items:
        nodeid = str(getattr(item, "nodeid", item))
        if not is_postgres_conformance_nodeid(nodeid):
            continue
        item_config = getattr(item, "config", None)
        if item_config is None:
            continue
        recorded = item_config.stash.setdefault(_DESELECTED_STASH_KEY, set())
        recorded.add(nodeid)


@pytest.hookimpl(optionalhook=True)
def pytest_testnodedown(node: Any, error: object | None) -> None:
    """Merge deselected PostgreSQL conformance nodeids forwarded by finishing xdist workers."""
    _ = error
    workeroutput = getattr(node, "workeroutput", None)
    if not isinstance(workeroutput, Mapping):
        return
    raw_nodeids = workeroutput.get(_DESELECTED_WORKEROUTPUT_KEY)
    if not isinstance(raw_nodeids, (list, tuple)):
        return
    node_config = getattr(node, "config", None)
    if node_config is None:
        return
    recorded = node_config.stash.setdefault(_DESELECTED_STASH_KEY, set())
    recorded.update(nodeid for nodeid in raw_nodeids if isinstance(nodeid, str))


@pytest.hookimpl(hookwrapper=True)
def pytest_runtest_makereport(item: pytest.Item, call: pytest.CallInfo[None]) -> Generator[None, Any, None]:
    """Attach serializable conformance engine metadata to reports for controller aggregation."""
    _ = call
    outcome = yield
    gate = item.config.stash.get(_GATE_STASH_KEY, None)
    if gate is not None and gate.active and item.path.resolve().is_relative_to(_INTEGRATION_ROOT):
        report: pytest.TestReport = outcome.get_result()
        if not any(key == _CONFORMANCE_ENGINES_PROP for key, _ in report.user_properties):
            report.user_properties.append((_CONFORMANCE_ENGINES_PROP, sorted(ConformanceGate.item_engines(item))))


def pytest_sessionfinish(session: pytest.Session, exitstatus: int) -> None:
    """Forward worker deselections and fail the controller on skips, xfails, deselections, or zero runs."""
    _ = exitstatus
    if hasattr(session.config, "workerinput"):
        workeroutput = getattr(session.config, "workeroutput", None)
        if isinstance(workeroutput, dict):
            recorded = session.config.stash.get(_DESELECTED_STASH_KEY, set())
            if recorded:
                workeroutput[_DESELECTED_WORKEROUTPUT_KEY] = sorted(recorded)
        return
    gate = session.config.stash.get(_GATE_STASH_KEY, None)
    reporter = session.config.pluginmanager.get_plugin("terminalreporter")
    recorded_deselected = session.config.stash.get(_DESELECTED_STASH_KEY, None)
    deselected_nodeids = sorted(recorded_deselected) if recorded_deselected is not None else []
    if (gate is not None and gate.active and gate.failures()) or evaluate_postgres_zero_skip_gate(
        reporter,
        deselected_nodeids=deselected_nodeids,
    ):
        session.exitstatus = pytest.ExitCode.TESTS_FAILED


def is_postgres_conformance_nodeid(nodeid: str) -> bool:
    """Return True when ``nodeid`` belongs to PostgreSQL conformance or live acceptance tests."""
    lowered = nodeid.lower()
    if "postgres" not in lowered:
        return False
    if "test_driver_conformance.py" in lowered or "test_multiprocess_pool_sharing.py" in lowered:
        return "[postgres" in lowered or "-postgres" in lowered
    return (
        "test_postgres_replication_live.py" in lowered
        or "test_postgres_native_features_live.py" in lowered
        or "test_postgres_command_deadlines.py" in lowered
        or "test_postgres_queue_live.py" in lowered
    )


def evaluate_postgres_zero_skip_gate(
    terminalreporter: Any,
    *,
    env: Mapping[str, str] | None = None,
    deselected_nodeids: Iterable[str] = (),
) -> str | None:
    """Return a failure reason when ``VERTEBRA_CONFORMANCE_POSTGRES_REQUIRE_ZERO_SKIPS=1`` detects gaps."""
    resolved_env = os.environ if env is None else env
    if resolved_env.get(_ZERO_SKIP_ENV, "").strip() != "1":
        return None
    stats = getattr(terminalreporter, "stats", {})
    if not isinstance(stats, Mapping):
        return f"{_ZERO_SKIP_ENV}=1 failed: unavailable terminal reporter stats"

    skipped: list[str] = []
    for report in stats.get("skipped", ()):
        nodeid = str(getattr(report, "nodeid", ""))
        if is_postgres_conformance_nodeid(nodeid):
            skipped.append(nodeid)

    deselected_seen: set[str] = set()
    deselected: list[str] = []
    for item in (*stats.get("deselected", ()), *deselected_nodeids):
        nodeid = str(getattr(item, "nodeid", item))
        if is_postgres_conformance_nodeid(nodeid) and nodeid not in deselected_seen:
            deselected_seen.add(nodeid)
            deselected.append(nodeid)

    executed: set[str] = set()
    for outcome in ("passed", "failed", "error", "xfailed", "xpassed"):
        for report in stats.get(outcome, ()):
            nodeid = str(getattr(report, "nodeid", ""))
            if not is_postgres_conformance_nodeid(nodeid):
                continue
            when = getattr(report, "when", "call")
            if outcome != "passed" or when == "call":
                executed.add(nodeid)

    if skipped:
        sample = ", ".join(skipped[:5])
        return f"{_ZERO_SKIP_ENV}=1 rejected {len(skipped)} skipped PostgreSQL test(s): {sample}"
    if deselected:
        sample = ", ".join(deselected[:5])
        return f"{_ZERO_SKIP_ENV}=1 rejected {len(deselected)} deselected PostgreSQL test(s): {sample}"
    if not executed:
        return f"{_ZERO_SKIP_ENV}=1 failed: 0 PostgreSQL conformance tests executed"
    return None


def pytest_terminal_summary(terminalreporter: Any, exitstatus: int, config: pytest.Config) -> None:
    """Fail the pytest session when zero-skip conformance enforcement detects skips or zero runs."""
    _ = exitstatus
    if hasattr(config, "workerinput"):
        return
    failures: list[str] = []
    recorded_deselected = config.stash.get(_DESELECTED_STASH_KEY, None)
    deselected_nodeids = sorted(recorded_deselected) if recorded_deselected is not None else []
    pg_failure = evaluate_postgres_zero_skip_gate(terminalreporter, deselected_nodeids=deselected_nodeids)
    if pg_failure is not None:
        failures.append(pg_failure)
    gate = config.stash.get(_GATE_STASH_KEY, None)
    if gate is not None and gate.active:
        failures.extend(gate.failures())
    if not failures:
        return
    for failure in failures:
        terminalreporter.write_sep("=", failure, red=True, bold=True)
    session = getattr(terminalreporter, "_session", None)
    if session is not None:
        session.exitstatus = pytest.ExitCode.TESTS_FAILED
