"""Native AsyncHttpClient and SyncHttpClient behavior against a loopback server."""

import asyncio
import socket
import threading
import time
from typing import Any

import pytest

from tests.unit._wire import StubRequester, SyncStubRequester, WireRequest, WireResponse, WireServer
from vertebra.utils.http_client import (
    AsyncHttpClient,
    AsyncHttpRequester,
    HttpAddressDeniedError,
    HttpClientError,
    HttpConnectError,
    HttpPoolTimeoutError,
    HttpResponse,
    HttpResponseTooLargeError,
    HttpStatusError,
    HttpTimeoutError,
    SyncHttpClient,
    SyncHttpRequester,
)

pytestmark = pytest.mark.anyio


def _echo(request: WireRequest) -> WireResponse:
    return WireResponse(
        status=201,
        headers=(("Content-Type", "application/json"), ("X-Method", request.method)),
        chunks=(request.body,),
    )


async def test_async_request_round_trip() -> None:
    async with WireServer(_echo) as server:
        client = AsyncHttpClient(trust_env=False)
        response = await client.request(
            "post", f"{server.url}/echo", headers={"X-Test": "1"}, body=bytearray(b'{"a":1}')
        )
    assert response.status == 201
    assert response.content == b'{"a":1}'
    assert response.header("content-type") == "application/json"
    assert response.header("X-METHOD") == "POST"
    assert all(name == name.lower() for name, _ in response.headers)
    assert server.requests[0].target == "/echo"
    assert server.requests[0].header("x-test") == "1"


async def test_sync_request_round_trip_releases_gil() -> None:
    async def slow(request: WireRequest) -> WireResponse:
        await asyncio.sleep(0.3)
        return WireResponse(chunks=(b"done",))

    async with WireServer(slow) as server:
        client = SyncHttpClient(trust_env=False)
        ticks = 0
        stop = threading.Event()

        def spin() -> None:
            nonlocal ticks
            while not stop.is_set():
                ticks += 1
                time.sleep(0.001)

        spinner = threading.Thread(target=spin)
        spinner.start()
        try:
            response = await asyncio.to_thread(client.request, "GET", f"{server.url}/")
        finally:
            stop.set()
            spinner.join()
    assert response.content == b"done"
    assert ticks > 10


async def test_keep_alive_reuses_connection() -> None:
    async with WireServer(_echo) as server:
        client = AsyncHttpClient(trust_env=False)
        for _ in range(8):
            await client.request("GET", f"{server.url}/")
    assert 1 <= server.connections < 8


async def test_default_headers_and_per_request_override() -> None:
    async with WireServer(_echo) as server:
        client = AsyncHttpClient(trust_env=False, default_headers=[("X-Team", "core"), ("X-Mode", "default")])
        await client.request("GET", f"{server.url}/", headers={"X-Mode": "override"})
    request = server.requests[0]
    assert request.header("x-team") == "core"
    assert request.header("x-mode") == "override"


async def test_stream_next_chunk_yields_in_order_then_none() -> None:
    async with WireServer(lambda _: WireResponse(chunks=(b"one", b"two"), delay_s=0.02)) as server:
        client = AsyncHttpClient(trust_env=False)
        stream = await client.stream("GET", f"{server.url}/")
        collected = b""
        while (chunk := await stream.next_chunk()) is not None:
            collected += chunk
    assert collected == b"onetwo"


async def test_stream_next_events_decodes_sse_across_chunk_splits() -> None:
    chunks = (b"\xef", b"\xbb\xbfdata: \xc3", b"\xa9\r", b"\ndata: x\r", b"\r\nevent: done\ndata: [DONE]\n\n")
    async with WireServer(lambda _: WireResponse(chunks=chunks, delay_s=0.01)) as server:
        client = AsyncHttpClient(trust_env=False)
        events: list[tuple[str | None, str]] = []
        async with await client.stream("GET", f"{server.url}/") as stream:
            while (batch := await stream.next_events()) is not None:
                events.extend(batch)
            with pytest.raises(RuntimeError, match="already read as events"):
                await stream.next_chunk()
    assert events == [(None, "é\nx"), ("done", "[DONE]")]


async def test_stream_read_cancelled_then_retried_returns_whole_body() -> None:
    async with WireServer(lambda _: WireResponse(chunks=(b"one", b"two", b"three"), delay_s=0.2)) as server:
        client = AsyncHttpClient(trust_env=False)
        stream = await client.stream("GET", f"{server.url}/")
        with pytest.raises(TimeoutError):
            await asyncio.wait_for(stream.read(), timeout=0.3)
        await asyncio.sleep(0.05)
        body = await asyncio.wait_for(stream.read(), timeout=5)
    assert body == b"onetwothree"


async def test_stream_close_stops_server_write() -> None:
    async with WireServer(lambda _: WireResponse(chunks=(b"a",), hold_open=True)) as server:
        client = AsyncHttpClient(trust_env=False)
        stream = await client.stream("GET", f"{server.url}/")
        assert await stream.next_chunk() == b"a"
        stream.close()
        await server.wait_disconnect()


async def test_pool_timeout_is_not_timeout_error() -> None:
    async with WireServer(lambda _: WireResponse(chunks=(b"a",), hold_open=True)) as server:
        client = AsyncHttpClient(trust_env=False, max_connections=1, pool_timeout_s=0.05)
        held = await client.stream("GET", f"{server.url}/")
        with pytest.raises(HttpPoolTimeoutError) as caught:
            await client.request("GET", f"{server.url}/")
        held.close()
    assert not isinstance(caught.value, TimeoutError)
    assert not isinstance(caught.value, ConnectionError)
    assert isinstance(caught.value, HttpClientError)


async def test_read_timeout_is_timeout_error() -> None:
    async with WireServer(lambda _: WireResponse(hold_open=True)) as server:
        client = AsyncHttpClient(trust_env=False, read_timeout_s=0.1)
        with pytest.raises(HttpTimeoutError) as caught:
            await client.request("GET", f"{server.url}/")
    assert isinstance(caught.value, TimeoutError)


async def test_connect_refused_is_connection_error() -> None:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    client = AsyncHttpClient(trust_env=False)
    with pytest.raises(HttpConnectError) as caught:
        await client.request("GET", f"http://127.0.0.1:{port}/")
    assert isinstance(caught.value, ConnectionError)


async def test_response_over_limit_raises() -> None:
    async with WireServer(lambda _: WireResponse(chunks=(b"x" * 100,))) as server:
        client = AsyncHttpClient(trust_env=False, max_response_bytes=10)
        with pytest.raises(HttpResponseTooLargeError):
            await client.request("GET", f"{server.url}/")


async def test_public_address_policy_rejects_loopback() -> None:
    async with WireServer(_echo) as server:
        client = AsyncHttpClient(trust_env=False, address_policy="public")
        assert client.address_policy == "public"
        with pytest.raises(HttpAddressDeniedError):
            await client.request("GET", f"{server.url}/")
        with pytest.raises(HttpAddressDeniedError):
            await client.request("GET", f"http://localhost:{server.port}/")
    assert server.requests == []


async def test_restricted_address_policies_ignore_env_proxy(monkeypatch: pytest.MonkeyPatch) -> None:
    async with WireServer(_echo) as proxy, WireServer(_echo) as target:
        for name in ("HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "http_proxy", "https_proxy", "all_proxy"):
            monkeypatch.setenv(name, proxy.url)
        for name in ("NO_PROXY", "no_proxy", "REQUEST_METHOD"):
            monkeypatch.delenv(name, raising=False)
        proxied = await AsyncHttpClient(address_policy="any").request("GET", "http://upstream.invalid/")
        assert proxied.status == 201
        assert len(proxy.requests) == 1

        public = AsyncHttpClient(address_policy="public")
        with pytest.raises(HttpAddressDeniedError):
            await public.request("GET", f"http://localhost:{target.port}/")

        private = AsyncHttpClient(address_policy="private")
        assert private.address_policy == "private"
        assert (await private.request("GET", f"http://localhost:{target.port}/")).status == 201
        for url in ("http://169.254.169.254/latest/meta-data/", "http://[fe80::1]/", "http://224.0.0.1/"):
            with pytest.raises(HttpAddressDeniedError):
                await private.request("GET", url)
        sync_private = SyncHttpClient(address_policy="private")
        with pytest.raises(HttpAddressDeniedError):
            sync_private.request("GET", "http://169.254.169.254/")
    assert len(proxy.requests) == 1
    assert len(target.requests) == 1


async def test_cancelled_request_releases_permit() -> None:
    async def slow(request: WireRequest) -> WireResponse:
        if len(server.requests) == 1:
            await asyncio.sleep(5)
        return WireResponse(chunks=(b"ok",))

    async with WireServer(slow) as server:
        client = AsyncHttpClient(trust_env=False, max_connections=1, pool_timeout_s=1.0)
        task = asyncio.ensure_future(client.request("GET", f"{server.url}/"))
        await asyncio.sleep(0.1)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        response = await client.request("GET", f"{server.url}/")
    assert response.content == b"ok"


async def test_client_shared_across_two_event_loops() -> None:
    async with WireServer(_echo) as server:
        client = AsyncHttpClient(trust_env=False)
        url = f"{server.url}/"
        results: list[int] = []

        def run() -> None:
            async def call() -> int:
                response = await client.request("GET", url)
                return response.status

            results.append(asyncio.run(call()))

        threads = [threading.Thread(target=run) for _ in range(2)]
        for thread in threads:
            thread.start()
        while any(thread.is_alive() for thread in threads):
            await asyncio.sleep(0.01)
    assert results == [201, 201]


@pytest.mark.parametrize(("status", "raises"), [(200, False), (404, True), (503, True)])
async def test_raise_for_status_carries_status_code(status: int, raises: bool) -> None:
    response = HttpResponse(status, [("Content-Type", "text/plain")], b"body")
    assert response.header("content-type") == "text/plain"
    if not raises:
        response.raise_for_status()
        return
    with pytest.raises(HttpStatusError) as caught:
        response.raise_for_status()
    assert caught.value.status_code == status


async def test_stub_requester_satisfies_protocols() -> None:
    def handler(method: str, url: str, headers: list[tuple[str, str]], body: bytes) -> HttpResponse:
        return HttpResponse(204)

    stub = StubRequester(handler)
    sync_stub = SyncStubRequester(handler)
    assert isinstance(stub, AsyncHttpRequester)
    assert isinstance(sync_stub, SyncHttpRequester)
    assert isinstance(AsyncHttpClient(), AsyncHttpRequester)
    assert isinstance(SyncHttpClient(), SyncHttpRequester)
    response = await stub.request("GET", "http://example.invalid/", headers={"A": "b"})
    assert response.status == 204
    assert stub.calls == [("GET", "http://example.invalid/", [("A", "b")], b"")]
    assert sync_stub.request("POST", "http://example.invalid/", body=b"x").status == 204


@pytest.mark.parametrize(
    ("kwargs", "message"),
    [
        ({"timeout_s": 0.0}, "timeout_s"),
        ({"address_policy": "internal"}, "address_policy"),
        ({"ca_certificates": b"not a pem"}, "certificate"),
    ],
)
def test_invalid_configuration_raises_value_error(kwargs: dict[str, Any], message: str) -> None:
    with pytest.raises(ValueError, match=message):
        AsyncHttpClient(**kwargs)
