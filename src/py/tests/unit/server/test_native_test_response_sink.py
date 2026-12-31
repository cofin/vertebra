import threading

import pytest

from vertebra import _vertebra as native
from vertebra._vertebra._testing import TestResponseSink as _ResponseSink


def test_batch_and_stream_capture() -> None:
    flags = native.STREAM_FLAG_STREAMING | native.STREAM_FLAG_FINAL
    headers = [("x-hello", "a"), ("x-hello", "b")]
    with _ResponseSink() as sink:
        native.submit_batch_raw([native.Response(201, b"a", headers, request_id=1), (2, 204, b"")])
        native.submit_stream_frame(3, 200, flags, headers, b"chunk")
        with pytest.raises(ValueError, match="STREAM_FLAG_STREAMING"):
            native.submit_stream_frame(4, 200, 0, None, b"invalid")
    assert sink.raw_responses == [(1, 201, headers, b"a"), (2, 204, [], b"")]
    first, second = sink.responses
    assert (first.request_id, first.status, first.body) == (1, 201, b"a")
    assert first.headers == [(b"x-hello", b"a"), (b"x-hello", b"b")]
    assert second.status == 204
    assert sink.stream_frames == [(3, 200, flags, headers, b"chunk")]
    sink.clear()
    assert not sink.raw_responses and not sink.stream_frames


def test_nested_capture_and_exception_unwind() -> None:
    with _ResponseSink() as outer:
        with pytest.raises(LookupError), _ResponseSink() as inner:
            native.submit_batch_raw([(1, 200, b"inner")])
            raise LookupError
        native.submit_batch_raw([(2, 200, b"outer")])
    assert inner.raw_responses == [(1, 200, [], b"inner")]
    assert outer.raw_responses == [(2, 200, [], b"outer")]


def test_out_of_order_and_duplicate_exit() -> None:
    with _ResponseSink() as outer, _ResponseSink() as inner:
        outer.__exit__(None, None, None)
        outer.__exit__(None, None, None)
        native.submit_batch_raw([(1, 200, b"inner")])
    assert inner.raw_responses == [(1, 200, [], b"inner")]
    assert not outer.responses


def test_worker_thread_capture() -> None:
    barrier = threading.Barrier(2, timeout=5)

    def worker() -> None:
        barrier.wait()
        native.submit_batch_raw([(42, 200, b"worker")])

    thread = threading.Thread(target=worker)
    thread.start()
    with _ResponseSink() as sink:
        barrier.wait()
        assert sink.wait_for(1)[0].body == b"worker"
        with pytest.raises(TimeoutError):
            sink.wait_for(2, timeout=0)
        thread.join(timeout=5)
    assert not thread.is_alive()
    assert sink.raw_responses == [(42, 200, [], b"worker")]
