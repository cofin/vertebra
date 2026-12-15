"""Response submission preserves serializers, hook order, and request identity."""

from datetime import datetime
from decimal import Decimal
from pathlib import Path
from typing import Any
from uuid import UUID

import pytest

from vertebra._vertebra import Response
from vertebra.server import responses
from vertebra.server.dispatch.exceptions import ExceptionDispatchContext
from vertebra.utils.serializers import encode_json_bytes


@pytest.mark.parametrize("native", [False, True])
@pytest.mark.parametrize("container", [list, dict])
def test_json_containers_keep_serializer_and_completion(native: bool, container: type[Any]) -> None:
    values = [Decimal("1.20"), Path("file"), {1}, UUID(int=0), datetime(2026, 1, 1)]
    payload = values if container is list else {"items": values}
    events: list[Any] = []

    def submit_raw(request_id: int, status: int, body: bytes, headers: bytes) -> None:
        assert headers == responses._JSON_CONTENT_TYPE_COMPACT
        events.append((request_id, status, body))

    def submit(response: Response) -> None:
        events.append((response.request_id, response.status, bytes(response.body)))

    responses._submit_coerced(
        payload, 11, submit, submit_raw if native else None, status_code=201, on_complete=lambda: events.append("done")
    )
    assert events == [(11, 201, encode_json_bytes(payload)), "done"]


@pytest.mark.anyio
@pytest.mark.parametrize("hook", [False, True])
async def test_async_json_container_encoders_and_hooks(hook: bool) -> None:
    class Item:
        pass

    async def result() -> list[Item]:
        return [Item()]

    async def before_send(response: Response, request: Any) -> Response:
        assert request.request_id == 5
        return Response(202, bytes(response.body), None, request.request_id)

    ctx = ExceptionDispatchContext(before_send=(before_send,) if hook else (), type_encoders={Item: lambda _: "item"})
    submitted: list[Response] = []
    raw: list[Any] = []
    await responses._await_async_item(
        result(), 5, None, submitted.append, lambda *args: raw.append(args), exception_context=ctx
    )
    if hook:
        assert not raw
        assert [(item.status, bytes(item.body)) for item in submitted] == [(202, b'["item"]')]
    else:
        assert not submitted
        assert raw == [(5, 200, b'["item"]', responses._JSON_CONTENT_TYPE_COMPACT)]


@pytest.mark.anyio
async def test_async_custom_content_type_preserves_route_encoder() -> None:
    async def result() -> dict[str, int]:
        return {"n": 1}

    submitted: list[Response] = []
    content = responses._build_response_content_type("application/custom", lambda value, _: bytes([value["n"]]))
    await responses._await_async_item(result(), 7, None, submitted.append, None, content_type=content)
    assert bytes(submitted[0].body) == b"\x01"
    assert dict(submitted[0].headers)[b"content-type"] == b"application/custom"


def test_return_kind_memo_bounds_dynamic_types_and_preserves_subclasses() -> None:
    class CustomMeta(type):
        def __hash__(self) -> int:
            pytest.fail("response classification invoked a user-defined metaclass hash")

    class Custom(dict[str, int], metaclass=CustomMeta):
        pass

    for index in range(600):
        assert responses._classify_return_type(type(f"Reply{index}", (dict,), {})) == responses._RETURN_KIND_OTHER
    assert responses.coercion._cached_return_kind.cache_info().currsize <= 512
    assert responses._classify_return_type(Custom) == responses._RETURN_KIND_OTHER
    assert responses._classify_return_type(dict) == responses._RETURN_KIND_PLAIN_JSON
