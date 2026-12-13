from collections.abc import Buffer

import pytest

from vertebra import _vertebra as native


@pytest.mark.parametrize("size", [0, 4095, 4096, 65537])
def test_response_ownership(size: int) -> None:
    body = b"x" * size
    mutable = bytearray(body)
    with native.TestResponseSink() as sink:
        bodies: tuple[Buffer, ...] = (
            body,
            mutable,
            memoryview(mutable),
            memoryview(mutable).toreadonly(),
            memoryview(b"!" + body)[1:],
        )
        native.submit_batch_raw([(index, 200, value) for index, value in enumerate(bodies)])
        mutable[:] = b"z" * size
    assert sink.raw_responses == [(i, 200, [], body) for i in range(len(bodies))]


@pytest.mark.parametrize(("path", "query"), [("/items", "page=1"), ("/café", "q=茶"), ("/", None)])
def test_request_views(path: str, query: str | None) -> None:
    request = native.Request.from_parts("GET", f"{path}?{query}" if query else path, headers=[("x-custom", "value")])
    assert request.path == path
    assert request.query == query
    assert not hasattr(request, "cached_headers")
    first = request.headers
    second = request.headers
    del request
    assert first["x-custom"] == second["X-CUSTOM"] == "value"
