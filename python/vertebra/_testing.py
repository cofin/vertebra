"""Native test and benchmark helpers, kept out of the public ``vertebra._vertebra`` exports."""

from vertebra import _vertebra

__all__ = (
    "SyntheticWebTransportPeer",
    "SyntheticWebTransportStreamPeer",
    "TestResponseSink",
    "advance_lease_broker_clock_ms",
    "advance_rate_limiter_clock",
    "sse_capture",
    "sse_captured",
    "synthetic_webtransport_pair",
)

SyntheticWebTransportPeer = _vertebra._testing.SyntheticWebTransportPeer
SyntheticWebTransportStreamPeer = _vertebra._testing.SyntheticWebTransportStreamPeer
TestResponseSink = _vertebra._testing.TestResponseSink
advance_lease_broker_clock_ms = _vertebra._testing.advance_lease_broker_clock_ms
advance_rate_limiter_clock = _vertebra._testing.advance_rate_limiter_clock
sse_capture = _vertebra._testing.sse_capture
sse_captured = _vertebra._testing.sse_captured
synthetic_webtransport_pair = _vertebra._testing.synthetic_webtransport_pair
