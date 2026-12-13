"""Unit tests for Oracle AQ notifications, listeners, channel validation, and change feeds."""

from __future__ import annotations

from collections import deque

import pytest

import vertebra._oracle as _oracle
from tests.unit.db.adapters.oracle._doubles import (
    _reserve_closed_local_port,
    _StubAsyncOracleClient,
)
from vertebra.db.adapters.oracle import (
    AsyncOracleDriver,
)
from vertebra.db.adapters.oracle.notify import (
    AsyncOracleNotificationSource,
    OracleNotifyConfig,
    validate_oracle_channel_name,
)
from vertebra.db.cdc import ChangeFeed
from vertebra.db.driver import (
    ConnectionFailure,
    InterfaceError,
    ProgrammingError,
)
from vertebra.db.driver.capabilities import (
    AsyncNotificationSource,
)


@pytest.mark.anyio
async def test_oracle_notification_and_listener_exports_validation_and_fail_loud_worker() -> None:
    """Verify OracleNotification attributes, AQ validation, and fail-loud AsyncOracleListener connect error."""
    notification = _oracle.OracleNotification(
        "VTB_AQ_ORDERS",
        b"msg-001",
        b'{"event":"created"}',
        "ORDER_WORKER",
        1700000000000,
    )
    assert notification.queue_name == "VTB_AQ_ORDERS"
    assert notification.consumer_name == "ORDER_WORKER"
    assert notification.msg_id == b"msg-001"
    assert notification.payload == b'{"event":"created"}'
    assert notification.enqueued_at_epoch_ms == 1700000000000

    closed_port = _reserve_closed_local_port()
    client = _oracle.AsyncOracleClient(
        host="127.0.0.1",
        port=closed_port,
        user="app",
        password="secret",
        connect_timeout=0.5,
    )
    try:
        with pytest.raises(ProgrammingError) as exc_info:
            await client.open_listener(queue_name="BAD;QUEUE")
        assert exc_info.value.sqlstate == "42602"

        with pytest.raises(ProgrammingError) as c_exc:
            await client.open_listener(queue_name="VTB_AQ_ORDERS", consumer_name="BAD;CONSUMER")
        assert c_exc.value.sqlstate == "42602"

        with pytest.raises(InterfaceError):
            await client.open_listener(queue_name="VTB_AQ_ORDERS", max_buffered=0)

        with pytest.raises(ProgrammingError) as enq_exc:
            await client.enqueue_notification(queue_name="BAD;QUEUE", payload=b"x")
        assert enq_exc.value.sqlstate == "42602"

        listener = await client.open_listener(
            queue_name="VTB_AQ_ORDERS",
            consumer_name="ORDER_WORKER",
            wait_timeout_seconds=1,
            max_buffered=16,
        )
        assert isinstance(listener, _oracle.AsyncOracleListener)
        assert listener.queue_name == "VTB_AQ_ORDERS"
        assert listener.consumer_name == "ORDER_WORKER"
        assert listener.dropped_count == 0

        with pytest.raises(ConnectionFailure) as listen_exc:
            await listener.next_notification(timeout=5.0)
        assert listen_exc.value.sqlstate == "08006"
        assert listen_exc.value.is_transient is True

        await listener.close()
        assert listener.is_closed is True
        await listener.close()
        assert await listener.next_notification(timeout=0.05) is None
    finally:
        await client.close()


@pytest.mark.anyio
async def test_enqueue_propagates_worker_connection_errors() -> None:
    client = _oracle.AsyncOracleClient(
        host="127.0.0.1", port=_reserve_closed_local_port(), user="app", password="secret", connect_timeout=0.5
    )
    try:
        with pytest.raises(ConnectionFailure) as exc:
            await client.enqueue_notification(queue_name="VTB_AQ_ORDERS", payload=b"order")
        assert exc.value.sqlstate == "08006"
        assert exc.value.is_transient is True
    finally:
        await client.close()


@pytest.mark.parametrize(
    ("raw_channel", "expected_queue"),
    [
        ("orders", "VTB_AQ_ORDERS"),
        ("  VTB_AQ_BILLING  ", "VTB_AQ_BILLING"),
        ("_events$1#", "VTB_AQ__EVENTS$1#"),
    ],
)
def test_validate_oracle_channel_name_resolves_valid_identifiers(
    raw_channel: str,
    expected_queue: str,
) -> None:
    """Verify valid channel names resolve to uppercase prefixed AQ identifiers."""
    assert validate_oracle_channel_name(raw_channel) == expected_queue


@pytest.mark.parametrize(
    "invalid_channel",
    [
        "",
        "   ",
        "1leading_digit",
        "orders; DROP TABLE users",
        "orders with spaces",
        "schema.orders",
        "A" * 129,
    ],
)
def test_validate_oracle_channel_name_rejects_invalid_identifiers(
    invalid_channel: str,
) -> None:
    """Verify invalid channel names raise ProgrammingError with sqlstate 42602."""
    with pytest.raises(ProgrammingError) as exc_info:
        validate_oracle_channel_name(invalid_channel)
    assert exc_info.value.sqlstate == "42602"


@pytest.mark.anyio
async def test_oracle_notification_source_protocol_publish_subscribe_listen_and_change_feed() -> None:
    """Verify notification source protocol compliance, publish/subscribe/listen, and ChangeFeed envelopes."""
    async_stub = _StubAsyncOracleClient()
    async with AsyncOracleDriver(client=async_stub) as driver:
        source = driver.notification_source(
            OracleNotifyConfig(queue_prefix="VTB_AQ_", poll_timeout=0.05),
        )
        assert isinstance(source, AsyncNotificationSource)

        with pytest.raises(ProgrammingError) as exc_info:
            async for _ in source.listen():
                break
        assert exc_info.value.sqlstate == "42602"

        await source.subscribe(["orders"])
        await source.publish("orders", b"raw-order-payload")
        received_events = []
        async for evt in source.listen():
            received_events.append(evt)
            break

        assert len(received_events) == 1
        assert received_events[0].channel == "orders"
        assert received_events[0].payload == b"raw-order-payload"
        assert received_events[0].metadata["queue_name"] == "VTB_AQ_ORDERS"

        feed = ChangeFeed()
        cf_source = driver.notification_source(
            OracleNotifyConfig(queue_prefix="VTB_AQ_", poll_timeout=0.05),
            change_feed=feed,
        )
        assert cf_source.change_feed is feed
        await cf_source.subscribe(["invoices"])
        await cf_source.publish("invoices", "invoice-99")
        cf_events = []
        async for evt in cf_source.listen():
            cf_events.append(evt)
            break

        assert len(cf_events) == 1
        assert cf_events[0].channel == "invoices"
        assert cf_events[0].payload == b"invoice-99"
        assert cf_events[0].metadata["change_event_id"] == 1
        assert cf_events[0].metadata["spilled"] is False
        assert len(feed.replay_since(0)) == 1


@pytest.mark.anyio
async def test_oracle_notification_source_reconnect_backoff_and_cancellation_cleanup(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify exponential reconnect backoff on transient OperationalError and listener cleanup on exit."""
    recorded_delays: list[float] = []

    async def fake_sleep(delay: float) -> None:
        recorded_delays.append(delay)

    monkeypatch.setattr("vertebra.db.adapters.oracle.notify.asyncio.sleep", fake_sleep)

    async_stub = _StubAsyncOracleClient(listener_fail_modes=("transient", "transient", None))
    async_stub.aq_queues["VTB_AQ_RECOVER"] = deque(
        [
            _oracle.OracleNotification(
                "VTB_AQ_RECOVER",
                b"msg-recovered",
                b"recovered-ok",
                None,
                1700000000123,
            )
        ]
    )
    async with AsyncOracleDriver(client=async_stub) as driver:
        source = AsyncOracleNotificationSource(
            driver,
            OracleNotifyConfig(
                reconnect_initial_delay=0.25,
                reconnect_max_delay=15.0,
                max_reconnect_attempts=5,
                poll_timeout=0.05,
            ),
        )
        await source.subscribe(["recover"])
        async for evt in source.listen():
            assert evt.channel == "recover"
            assert evt.payload == b"recovered-ok"
            await source.close()
            break

        assert recorded_delays == [0.25, 0.5]
        assert len(async_stub.created_listeners) == 3
        assert all(listener.is_closed and listener.close_calls >= 1 for listener in async_stub.created_listeners)


@pytest.mark.parametrize(
    ("wait_timeout_seconds", "valid"),
    [
        (1, True),
        (5, True),
        (30, True),
        (0, False),
        (-3, False),
    ],
)
def test_oracle_notify_config_validates_wait_timeout_seconds(
    wait_timeout_seconds: int,
    valid: bool,
) -> None:
    """Verify OracleNotifyConfig requires wait_timeout_seconds >= 1."""
    if valid:
        cfg = OracleNotifyConfig(wait_timeout_seconds=wait_timeout_seconds)
        assert cfg.wait_timeout_seconds == wait_timeout_seconds
    else:
        with pytest.raises(ValueError, match="wait_timeout_seconds"):
            OracleNotifyConfig(wait_timeout_seconds=wait_timeout_seconds)
