"""Native test and benchmark helpers, kept out of the public ``vertebra._vertebra`` exports."""

from vertebra import _vertebra

__all__ = (
    "SyntheticWebTransportPeer",
    "SyntheticWebTransportStreamPeer",
    "TestResponseSink",
    "sse_capture",
    "sse_captured",
    "synthetic_webtransport_pair",
)

SyntheticWebTransportPeer = _vertebra._testing.SyntheticWebTransportPeer
SyntheticWebTransportStreamPeer = _vertebra._testing.SyntheticWebTransportStreamPeer
TestResponseSink = _vertebra._testing.TestResponseSink
sse_capture = _vertebra._testing.sse_capture
sse_captured = _vertebra._testing.sse_captured
synthetic_webtransport_pair = _vertebra._testing.synthetic_webtransport_pair
