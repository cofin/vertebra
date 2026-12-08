"""Unit tests for Vertebra zero-RTT DB trace propagation, sqlcommenter, and SQL sanitization."""

from __future__ import annotations

from vertebra.telemetry import SqlTracePropagator, TraceContext


class DummyOracleConn:
    """In-memory stub for python-oracledb Thin connection attributes."""

    def __init__(self) -> None:
        self.module: str | None = None
        self.action: str | None = None
        self.ecid: str | None = None
        self.client_identifier: str | None = None


def test_zero_rtt_oracle_and_postgres_sqlcommenter_and_sanitizer() -> None:
    """Verify Oracle zero-RTT attribute piggybacking, Postgres sqlcommenter, and SQL sanitization."""
    trace = TraceContext(
        trace_id="4bf92f3577b34da6a3ce929d0e0e4736",
        span_id="00f067aa0ba902b7",
        trace_flags=1,
    )
    conn = DummyOracleConn()
    applied = SqlTracePropagator.apply_oracle_trace(
        conn,
        trace,
        module="VertebraAPI",
        action="orders.list",
        client_identifier="tenant-42",
    )
    assert applied["ecid"] == "4bf92f3577b34da6a3ce929d0e0e4736:00f067aa0ba902b7"
    assert conn.module == "VertebraAPI"
    assert conn.action == "orders.list"
    assert conn.ecid == "4bf92f3577b34da6a3ce929d0e0e4736:00f067aa0ba902b7"
    assert conn.client_identifier == "tenant-42"

    commented = SqlTracePropagator.append_sqlcommenter(
        "SELECT id FROM orders WHERE status = $1;",
        trace,
        route="/orders",
    )
    assert commented.endswith(
        "/*db_driver='vertebra-pg',route='%2Forders',traceparent='00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01'*/;"
    )

    sanitized = SqlTracePropagator.sanitize_sql("SELECT * FROM items WHERE id IN (10, 20, 30, 40)")
    assert sanitized == "SELECT * FROM items WHERE id IN (?)"
