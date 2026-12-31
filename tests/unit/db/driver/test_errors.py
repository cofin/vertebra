"""Unit tests for database error hierarchy exports, defaults, and multi-inheritance."""

import socket
import threading
from typing import Any

import pytest

import vertebra._vertebra as native_vertebra
import vertebra.db as vertebra_db
import vertebra.db.driver as vertebra_db_driver
from vertebra.db.adapters.postgres._native import SyncPostgresClient
from vertebra.typing import ImproperConfigurationError, VertebraError

_EXPECTED_DB_ERROR_DEFAULTS: tuple[tuple[str, str | None, int | None, bool], ...] = (
    ("DatabaseError", None, None, False),
    ("InterfaceError", None, None, False),
    ("DataError", None, None, False),
    ("NotFoundError", None, None, False),
    ("OperationalError", None, None, False),
    ("ConnectionFailure", None, None, True),
    ("PoolExhaustedError", None, None, True),
    ("QueryCancelledError", "57014", None, False),
    ("SerializationFailure", "40001", None, True),
    ("IntegrityError", None, None, False),
    ("InternalError", None, None, False),
    ("ProgrammingError", None, None, False),
    ("NotSupportedError", None, None, False),
)


@pytest.mark.parametrize(
    ("cls_name", "expected_sqlstate", "expected_vendor_code", "expected_transient"),
    _EXPECTED_DB_ERROR_DEFAULTS,
)
def test_database_error_exports_and_defaults(
    cls_name: str,
    expected_sqlstate: str | None,
    expected_vendor_code: int | None,
    expected_transient: bool,
) -> None:
    """Verify every DatabaseError class is exported on _vertebra, db.driver, and db with exact defaults."""
    native_cls = getattr(native_vertebra, cls_name)
    driver_cls = getattr(vertebra_db_driver, cls_name)
    db_cls = getattr(vertebra_db, cls_name)

    assert native_cls is driver_cls
    assert native_cls is db_cls
    assert issubclass(native_cls, native_vertebra.DatabaseError)
    assert issubclass(native_cls, VertebraError)
    assert native_cls.sqlstate == expected_sqlstate
    assert native_cls.vendor_code == expected_vendor_code
    assert native_cls.is_transient is expected_transient

    instance = native_cls("failure")
    assert str(instance) == "failure"
    assert instance.sqlstate == expected_sqlstate
    assert instance.vendor_code == expected_vendor_code
    assert instance.is_transient is expected_transient


def test_database_error_multi_inheritance_with_value_error_and_gcp_errors() -> None:
    """Verify NotFoundError, SpannerError, SpannerAbortedError, BigQueryError, and BigQueryRowError MRO."""
    db_err = native_vertebra.DatabaseError
    data_err = native_vertebra.DataError
    not_found = native_vertebra.NotFoundError
    serialization_err = native_vertebra.SerializationFailure
    gc_err = native_vertebra.GoogleCloudError
    spanner_err = native_vertebra.SpannerError
    spanner_aborted = native_vertebra.SpannerAbortedError
    bq_err = native_vertebra.BigQueryError
    bq_row_err = native_vertebra.BigQueryRowError

    assert issubclass(not_found, data_err)
    assert issubclass(not_found, db_err)
    assert issubclass(not_found, VertebraError)
    assert issubclass(not_found, ValueError)
    with pytest.raises(ValueError, match="missing row"):
        raise not_found("missing row")
    with pytest.raises(db_err, match="missing row"):
        raise not_found("missing row")

    assert issubclass(spanner_err, gc_err)
    assert issubclass(spanner_err, db_err)
    assert issubclass(spanner_aborted, spanner_err)
    assert issubclass(spanner_aborted, serialization_err)
    assert spanner_aborted.code == 10
    assert spanner_aborted.code_name == "ABORTED"
    assert spanner_aborted.sqlstate == "40001"
    assert spanner_aborted.is_transient is True

    assert issubclass(bq_err, gc_err)
    assert issubclass(bq_err, db_err)
    assert issubclass(bq_row_err, bq_err)
    assert issubclass(bq_row_err, data_err)
    assert bq_row_err.code == 3
    assert bq_row_err.code_name == "INVALID_ARGUMENT"


@pytest.mark.parametrize(
    "invalid_kwargs",
    [
        {"port": 70000},
        {"sslmode": "bogus"},
    ],
)
def test_postgres_config_error_raises_improper_configuration(
    invalid_kwargs: dict[str, Any],
) -> None:
    """Verify PostgresError::Config surfaces as ImproperConfigurationError with is_transient False."""
    kwargs: dict[str, Any] = {
        "host": "localhost",
        "user": "alice",
        "database": "appdb",
        **invalid_kwargs,
    }
    with pytest.raises(ImproperConfigurationError) as exc_info:
        SyncPostgresClient(**kwargs)
    exc: Any = exc_info.value
    assert exc.is_transient is False
    assert isinstance(exc, ValueError)


@pytest.mark.parametrize(
    ("mode", "expected_transient"),
    [
        ("protocol", False),
        ("transport", True),
    ],
)
def test_postgres_transport_vs_protocol_transience(
    mode: str,
    expected_transient: bool,
) -> None:
    """Verify PostgresError::Protocol maps to non-transient ConnectionFailure while Transport is transient."""
    listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    listener.bind(("127.0.0.1", 0))
    listener.listen(1)
    port = listener.getsockname()[1]
    server_thread: threading.Thread | None = None

    if mode == "protocol":

        def _serve_premature_ready() -> None:
            conn, _ = listener.accept()
            with conn:
                conn.recv(4096)
                conn.sendall(b"Z\x00\x00\x00\x05I")

        server_thread = threading.Thread(target=_serve_premature_ready, daemon=True)
        server_thread.start()
    else:
        listener.close()

    client = SyncPostgresClient(
        host="127.0.0.1",
        port=port,
        user="alice",
        database="appdb",
        sslmode="disable",
        connect_timeout=1.0,
    )
    try:
        with pytest.raises(native_vertebra.ConnectionFailure) as exc_info:
            client.connect()
        assert exc_info.value.is_transient is expected_transient
    finally:
        if server_thread is not None:
            server_thread.join(timeout=2.0)
            listener.close()
