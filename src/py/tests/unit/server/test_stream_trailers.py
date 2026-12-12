"""Trailer frames at the end of asynchronous streamed responses."""

from collections.abc import AsyncIterator

import pytest

from vertebra._vertebra import (
    STREAM_FLAG_FINAL,
    STREAM_FLAG_HEADERS_SENT,
    STREAM_FLAG_STREAMING,
    STREAM_FLAG_TRAILERS,
)
from vertebra.server._responses import _stream_async_iterable

type Frame = tuple[int, int, int, list[tuple[bytes, bytes]] | None, bytes]


class _TrailingBody:
    """Async body iterator that exposes trailer pairs after its chunks."""

    def __init__(self, chunks: list[bytes], trailers: list[tuple[bytes, bytes]] | None) -> None:
        self._chunks = chunks
        if trailers is not None:
            self.trailers = trailers

    def __aiter__(self) -> AsyncIterator[bytes]:
        return self._generate()

    async def _generate(self) -> AsyncIterator[bytes]:
        for chunk in self._chunks:
            yield chunk


async def _collect(body: _TrailingBody) -> list[Frame]:
    frames: list[Frame] = []

    def _submit(
        request_id: int,
        status: int,
        flags: int,
        headers: list[tuple[bytes, bytes]] | None,
        chunk: bytes,
    ) -> None:
        frames.append((request_id, status, flags, headers, bytes(chunk)))

    await _stream_async_iterable(7, 200, [(b"content-type", b"text/plain")], body, stream_submitter=_submit)
    return frames


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("trailers", "expected_last"),
    [
        pytest.param(None, (7, 200, STREAM_FLAG_STREAMING | STREAM_FLAG_FINAL, None, b""), id="no-trailers"),
        pytest.param(
            [(b"grpc-status", b"0"), (b"x-checksum", b"abc")],
            (
                7,
                200,
                STREAM_FLAG_STREAMING | STREAM_FLAG_TRAILERS | STREAM_FLAG_FINAL,
                [(b"grpc-status", b"0"), (b"x-checksum", b"abc")],
                b"",
            ),
            id="trailers",
        ),
        pytest.param([], (7, 200, STREAM_FLAG_STREAMING | STREAM_FLAG_FINAL, None, b""), id="empty-trailers"),
    ],
)
async def test_async_stream_final_frame_reflects_trailers(
    trailers: list[tuple[bytes, bytes]] | None,
    expected_last: Frame,
) -> None:
    frames = await _collect(_TrailingBody([b"one", b"two"], trailers))

    assert frames[0] == (
        7,
        200,
        STREAM_FLAG_STREAMING | STREAM_FLAG_HEADERS_SENT,
        [(b"content-type", b"text/plain")],
        b"",
    )
    assert [frame[4] for frame in frames[1:-1]] == [b"one", b"two"]
    assert frames[-1] == expected_last
