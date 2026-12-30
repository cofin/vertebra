"""Tests for A2A push notification configuration, SSRF guards, and webhook delivery."""

import asyncio
import socket
from typing import Any

import pytest

from tests._support.http import a2a_caller, a2a_message, sample_a2a_card
from tests.unit._wire import StubRequester, WireResponse, WireServer
from vertebra._vertebra import AsyncHttpClient, HttpResponse
from vertebra.agent.a2a.config import A2AConfig
from vertebra.agent.a2a.models import (
    A2ASendOptions,
    Artifact,
    PushNotificationAuthenticationInfo,
    PushNotificationConfig,
    TaskArtifactUpdateEvent,
    TaskStatus,
    TaskStatusUpdateEvent,
    TextPart,
)
from vertebra.agent.a2a.push import PushNotificationDispatcher
from vertebra.agent.a2a.service import TASK_NOT_FOUND, A2AService
from vertebra.agent.core.context import AgentContext, CallerIdentity
from vertebra.agent.core.jsonrpc import JSONRPCException
from vertebra.cache import SyncCacheStore
from vertebra.utils.http_client import HttpAddressDeniedError
from vertebra.utils.serializers import decode_json, encode_json_bytes


async def test_named_push_configs_keep_credentials_in_delivery_only() -> None:
    """Deliver with configured credentials while paging owner-scoped public views."""
    webhook = StubRequester(lambda *_: HttpResponse(204))
    dispatcher = PushNotificationDispatcher(allow_insecure_webhooks=True, http_client=webhook)
    dispatcher.event_serializer = lambda event: (
        (event.status.state.encode(), "application/a2a+json")
        if isinstance(event, TaskStatusUpdateEvent)
        else (b"", "application/a2a+json")
    )
    service = A2AService(push_dispatcher=dispatcher)
    who = a2a_caller("alice")
    config = PushNotificationConfig(
        id="initial",
        url="http://127.0.0.1/hook",
        token="task-token",
        authentication=PushNotificationAuthenticationInfo(schemes=("Basic",), credentials="dXNlcjpwYXNz"),
    )
    task = await service.send_message(
        a2a_message("notify"), who, options=A2ASendOptions(push_notification_config=config)
    )
    await dispatcher.drain()
    assert [body for *_, body in webhook.calls] == [b"working", b"completed"]
    assert all(url == "http://127.0.0.1/hook" for _, url, _, _ in webhook.calls)
    assert all(dict(headers)["Authorization"] == "Basic dXNlcjpwYXNz" for _, _, headers, _ in webhook.calls)
    assert all(dict(headers)["Content-Type"] == "application/a2a+json" for _, _, headers, _ in webhook.calls)
    stored = service.get_push_notification_config(task.task_id, "initial", who).config
    assert stored.token is None and stored.authentication and stored.authentication.credentials is None
    created = await service.create_push_notification_config(
        task.task_id, PushNotificationConfig(url=config.url), who, config_id="second"
    )
    assert created.config.id == "second"
    page = service.list_push_notification_configs(task.task_id, who, page_size=1)
    assert [item.config.id for item in page.configs] == ["initial"]
    assert page.next_page_token
    service.delete_push_notification_config(task.task_id, "initial", who)
    assert [item.config.id for item in service.list_push_notification_configs(task.task_id, who).configs] == ["second"]
    with pytest.raises(JSONRPCException) as error:
        service.get_push_notification_config(task.task_id, "second", a2a_caller("bob"))
    assert error.value.error.code == TASK_NOT_FOUND


def _resolve_all_to(monkeypatch: pytest.MonkeyPatch, address: str) -> list[str]:
    """Answer every DNS lookup with one public address and record the looked-up hosts."""
    lookups: list[str] = []

    def getaddrinfo(host: str, port: int, *_args: Any, **_kwargs: Any) -> list[Any]:
        lookups.append(host)
        return [(socket.AF_INET, socket.SOCK_STREAM, 6, "", (address, port))]

    monkeypatch.setattr(socket, "getaddrinfo", getaddrinfo)
    return lookups


def _artifact_event(task_id: str, index: int) -> TaskArtifactUpdateEvent:
    return TaskArtifactUpdateEvent(
        task_id=task_id, artifact=Artifact(artifact_id=str(index), parts=(TextPart(text="x"),))
    )


async def test_send_message_returns_before_a_slow_webhook_completes() -> None:
    """Settle the task without waiting for its webhook deliveries."""
    release = asyncio.Event()
    delivered: list[bytes] = []

    async def webhook(method: str, url: str, headers: list[tuple[str, str]], body: bytes) -> HttpResponse:
        await release.wait()
        delivered.append(body)
        return HttpResponse(204)

    dispatcher = PushNotificationDispatcher(allow_insecure_webhooks=True, http_client=StubRequester(webhook))
    service = A2AService(push_dispatcher=dispatcher)
    config = PushNotificationConfig(url="http://127.0.0.1/hook")
    async with asyncio.timeout(2):
        task = await service.send_message(
            a2a_message("slow-hook"), a2a_caller("alice"), options=A2ASendOptions(push_notification_config=config)
        )
    assert task.status.state == "completed"
    assert delivered == []
    release.set()
    async with asyncio.timeout(2):
        await dispatcher.drain()
    assert [decode_json(body)["status"]["state"] for body in delivered] == ["working", "completed"]
    await service.aclose()
    await dispatcher.aclose()


async def test_webhook_events_for_one_task_arrive_in_order() -> None:
    """Deliver each task's events in publish order while other tasks use other shards."""
    received: dict[str, list[str]] = {}

    async def webhook(method: str, url: str, headers: list[tuple[str, str]], content: bytes) -> HttpResponse:
        body = decode_json(content)
        await asyncio.sleep(0.001 * (int(body["artifact"]["artifactId"]) % 3))
        received.setdefault(body["taskId"], []).append(body["artifact"]["artifactId"])
        return HttpResponse(204)

    dispatcher = PushNotificationDispatcher(allow_insecure_webhooks=True, http_client=StubRequester(webhook))
    for task_id in ("task-a", "task-b", "task-c"):
        dispatcher.add_config(task_id, PushNotificationConfig(url="http://127.0.0.1/hook"), "owner")
    for index in range(20):
        for task_id in ("task-a", "task-b", "task-c"):
            assert dispatcher.enqueue(task_id, _artifact_event(task_id, index), owner_id="owner")
    async with asyncio.timeout(5):
        await dispatcher.drain()
    assert received == {task_id: [str(index) for index in range(20)] for task_id in ("task-a", "task-b", "task-c")}
    await dispatcher.aclose()


async def test_one_owned_client_serves_every_delivery() -> None:
    """Fifty deliveries reuse keep-alive connections of the dispatcher's own client."""
    async with WireServer(lambda _: WireResponse(status=204)) as server:
        dispatcher = PushNotificationDispatcher(allow_insecure_webhooks=True)
        dispatcher.add_config("task", PushNotificationConfig(url=f"{server.url}/hook"), "owner")
        for index in range(50):
            dispatcher.enqueue("task", _artifact_event("task", index), owner_id="owner")
        async with asyncio.timeout(5):
            await dispatcher.drain()
        await dispatcher.aclose()
        await server.wait_disconnect()
    assert len(server.requests) == 50
    assert 1 <= server.connections < 50
    assert {request.target for request in server.requests} == {"/hook"}


async def test_delivery_targets_the_configured_hostname(monkeypatch: pytest.MonkeyPatch) -> None:
    """Send to the configured URL, so the HTTP host and TLS name follow the hostname, not a resolved address."""
    _resolve_all_to(monkeypatch, "93.184.216.34")
    webhook = StubRequester(lambda *_: HttpResponse(204))
    dispatcher = PushNotificationDispatcher(allow_insecure_webhooks=True, http_client=webhook)
    for host in ("a.example.test", "b.example.test"):
        dispatcher.add_config("task", PushNotificationConfig(id=host, url=f"https://{host}/hook"), "owner")
    for index in range(3):
        dispatcher.enqueue("task", _artifact_event("task", index), owner_id="owner")
    async with asyncio.timeout(5):
        await dispatcher.drain()
    assert (
        sorted(url for _, url, _, _ in webhook.calls)
        == ["https://a.example.test/hook"] * 3 + ["https://b.example.test/hook"] * 3
    )
    assert all("Host" not in dict(headers) for _, _, headers, _ in webhook.calls)
    await dispatcher.aclose()


@pytest.mark.parametrize(("allow_insecure", "delivered"), [(False, 0), (True, 1)])
async def test_push_delivery_refuses_private_address_at_connect(
    monkeypatch: pytest.MonkeyPatch, allow_insecure: bool, delivered: int
) -> None:
    """A DNS answer that turns private after validation never reaches the target with insecure webhooks off."""
    async with WireServer(lambda _: WireResponse(status=204)) as server:
        dispatcher = PushNotificationDispatcher(allow_insecure_webhooks=allow_insecure)
        hook = f"http://127.0.0.1:{server.port}/hook"
        monkeypatch.setattr(
            dispatcher,
            "validate_webhook_url",
            lambda url, **_: ("http", "127.0.0.1", server.port, "/hook", "93.184.216.34"),
        )
        dispatcher.add_config("task", PushNotificationConfig(url=hook), "owner")
        dispatcher.enqueue("task", _artifact_event("task", 0), owner_id="owner")
        async with asyncio.timeout(5):
            await dispatcher.drain()
        await dispatcher.aclose()
    assert len(server.requests) == delivered


async def test_push_delivery_does_not_follow_redirects() -> None:
    """A webhook redirect is not followed, so the payload and credentials reach only the configured URL."""
    async with WireServer(
        lambda request: (
            WireResponse(status=307, headers=(("Location", "/elsewhere"),))
            if request.target == "/hook"
            else WireResponse(status=204)
        )
    ) as server:
        dispatcher = PushNotificationDispatcher(allow_insecure_webhooks=True)
        dispatcher.add_config("task", PushNotificationConfig(url=f"{server.url}/hook", token="secret"), "owner")
        dispatcher.enqueue("task", _artifact_event("task", 0), owner_id="owner")
        async with asyncio.timeout(5):
            await dispatcher.drain()
        await dispatcher.aclose()
    assert [request.target for request in server.requests] == ["/hook"]


@pytest.mark.parametrize("allow_insecure", [False, True])
def test_dispatcher_rejects_injected_client_without_public_policy(allow_insecure: bool) -> None:
    """An injected native client must enforce the public address policy unless insecure webhooks are allowed."""
    if allow_insecure:
        PushNotificationDispatcher(allow_insecure_webhooks=True, http_client=AsyncHttpClient())
        return
    with pytest.raises(ValueError, match="public address policy"):
        PushNotificationDispatcher(http_client=AsyncHttpClient())
    PushNotificationDispatcher(http_client=AsyncHttpClient(address_policy="public"))


def test_dispatcher_rejects_injected_requester_that_cannot_enforce_the_address_policy() -> None:
    """A requester other than ``AsyncHttpClient`` is refused unless insecure webhooks are allowed."""
    requester = StubRequester(lambda *_: HttpResponse(204))
    with pytest.raises(ValueError, match="AsyncHttpClient"):
        PushNotificationDispatcher(http_client=requester)
    PushNotificationDispatcher(allow_insecure_webhooks=True, http_client=requester)


async def test_insecure_webhooks_still_refuse_link_local_addresses_at_connect() -> None:
    """With insecure webhooks the owned client reaches loopback but refuses link-local metadata addresses."""
    async with WireServer(lambda _: WireResponse(status=204)) as server:
        dispatcher = PushNotificationDispatcher(allow_insecure_webhooks=True)
        client = dispatcher._client()
        assert (await client.request("POST", f"http://127.0.0.1:{server.port}/hook")).status == 204
        async with asyncio.timeout(2):
            for url in ("http://169.254.169.254/latest/meta-data/", "http://[fe80::1]/hook"):
                with pytest.raises(HttpAddressDeniedError):
                    await client.request("POST", url)
        await dispatcher.aclose()
    assert len(server.requests) == 1


async def test_dns_validation_is_cached_for_the_ttl(monkeypatch: pytest.MonkeyPatch) -> None:
    """Resolve a webhook host once per DNS TTL however many events are delivered."""
    lookups = _resolve_all_to(monkeypatch, "93.184.216.34")
    now = [1000.0]
    dispatcher = PushNotificationDispatcher(
        allow_insecure_webhooks=True,
        http_client=StubRequester(lambda *_: HttpResponse(204)),
        dns_ttl_seconds=0.2,
        clock=lambda: now[0],
    )
    dispatcher.add_config("task", PushNotificationConfig(url="https://hooks.example.test/a2a"), "owner")
    dispatcher.set_config("task-2", PushNotificationConfig(url="https://hooks.example.test/a2a"), "owner")
    dispatcher.set_config("task-3", PushNotificationConfig(url="https://hooks.example.test/a2a"), "owner")
    assert lookups == ["hooks.example.test"]
    for index in range(50):
        dispatcher.enqueue("task", _artifact_event("task", index), owner_id="owner")
    async with asyncio.timeout(5):
        await dispatcher.drain()
    assert lookups == ["hooks.example.test"]

    now[0] += 0.25
    dispatcher.enqueue("task", _artifact_event("task", 50), owner_id="owner")
    async with asyncio.timeout(5):
        await dispatcher.drain()
    assert lookups == ["hooks.example.test"] * 2
    await dispatcher.aclose()


async def test_full_queue_drops_and_counts() -> None:
    """Drop events beyond max_pending without suspending and count every drop."""
    release = asyncio.Event()

    async def webhook(*_: Any) -> HttpResponse:
        await release.wait()
        return HttpResponse(204)

    dispatcher = PushNotificationDispatcher(
        allow_insecure_webhooks=True, http_client=StubRequester(webhook), max_pending=2
    )
    dispatcher.add_config("task", PushNotificationConfig(url="http://127.0.0.1/hook"), "owner")
    accepted = [dispatcher.enqueue("task", _artifact_event("task", index), owner_id="owner") for index in range(5)]
    assert accepted == [True, True, False, False, False]
    assert dispatcher.dropped == 3
    release.set()
    async with asyncio.timeout(2):
        await dispatcher.drain()
    await dispatcher.aclose()


async def test_aclose_drains_then_closes_the_owned_client_only() -> None:
    """Deliver queued events, close the owned client, keep an injected client open, and count abandoned events."""
    async with WireServer(lambda _: WireResponse(status=204)) as server:
        built = PushNotificationDispatcher(allow_insecure_webhooks=True)
        built.add_config("task", PushNotificationConfig(url=f"{server.url}/hook"), "owner")
        built.enqueue("task", _artifact_event("task", 0), owner_id="owner")
        await built.aclose()
        await server.wait_disconnect()
        assert len(server.requests) == 1
        assert not built.enqueue("task", _artifact_event("task", 1), owner_id="owner")

        injected = AsyncHttpClient(trust_env=False)
        shared = PushNotificationDispatcher(allow_insecure_webhooks=True, http_client=injected)
        shared.add_config("task", PushNotificationConfig(url=f"{server.url}/hook"), "owner")
        shared.enqueue("task", _artifact_event("task", 2), owner_id="owner")
        await shared.aclose()
        assert len(server.requests) == 2
        assert not injected.closed
        injected.close()

    async def hang(*_: Any) -> HttpResponse:
        await asyncio.Event().wait()
        return HttpResponse(204)

    stuck = PushNotificationDispatcher(allow_insecure_webhooks=True, http_client=StubRequester(hang))
    stuck.add_config("task", PushNotificationConfig(url="http://127.0.0.1/hook"), "owner")
    for index in range(3):
        stuck.enqueue("task", _artifact_event("task", index), owner_id="owner")
    async with asyncio.timeout(2):
        await stuck.aclose(timeout=0.05)
    assert stuck.dropped == 2


async def test_a2a_push_notification_crud_delivery_and_ssrf_guard(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify push notification configuration CRUD and SSRF rejection."""
    monkeypatch.setattr(
        socket,
        "getaddrinfo",
        lambda host, port, *_args, **_kwargs: [
            (
                socket.AF_INET,
                socket.SOCK_STREAM,
                6,
                "",
                ("169.254.169.254" if host == "169.254.169.254" else "93.184.216.34", port or 443),
            )
        ],
    )
    card = sample_a2a_card()
    service = A2AService(config=A2AConfig(agent_card=card, allow_insecure_webhooks=False))
    ctx = AgentContext(identity=CallerIdentity(tenant_id="tenant-a", user_id="alice"))

    create_task_payload = encode_json_bytes(
        {
            "jsonrpc": "2.0",
            "id": "1",
            "method": "message/send",
            "params": {
                "taskId": "task-push-01",
                "message": {
                    "messageId": "m1",
                    "role": "user",
                    "parts": [{"kind": "text", "text": "start"}],
                },
            },
        }
    )
    await service.handle_payload(create_task_payload, context=ctx)

    ssrf_payload = encode_json_bytes(
        {
            "jsonrpc": "2.0",
            "id": "2",
            "method": "tasks/pushNotificationConfig/set",
            "params": {
                "taskId": "task-push-01",
                "config": {"url": "http://169.254.169.254/latest/meta-data/"},
            },
        }
    )
    ssrf_resp = decode_json(await service.handle_payload(ssrf_payload, context=ctx))
    assert "error" in ssrf_resp
    assert ssrf_resp["error"]["code"] == -32602

    valid_payload = encode_json_bytes(
        {
            "jsonrpc": "2.0",
            "id": "3",
            "method": "tasks/pushNotificationConfig/set",
            "params": {
                "taskId": "task-push-01",
                "config": {
                    "url": "https://webhook.example.com/a2a-notify",
                    "token": "secret-bearer-token",
                },
            },
        }
    )
    valid_resp = decode_json(await service.handle_payload(valid_payload, context=ctx))
    assert valid_resp["result"]["status"] == "configured"

    get_payload = encode_json_bytes(
        {
            "jsonrpc": "2.0",
            "id": "4",
            "method": "tasks/pushNotificationConfig/get",
            "params": {"taskId": "task-push-01"},
        }
    )
    get_resp = decode_json(await service.handle_payload(get_payload, context=ctx))
    assert get_resp["result"]["url"] == "https://webhook.example.com/a2a-notify"
    assert get_resp["result"]["token"] == "secret-bearer-token"

    list_payload = encode_json_bytes(
        {
            "jsonrpc": "2.0",
            "id": "5",
            "method": "tasks/pushNotificationConfig/list",
            "params": {"taskId": "task-push-01"},
        }
    )
    list_resp = decode_json(await service.handle_payload(list_payload, context=ctx))
    assert len(list_resp["result"]["configs"]) == 1

    delete_payload = encode_json_bytes(
        {
            "jsonrpc": "2.0",
            "id": "6",
            "method": "tasks/pushNotificationConfig/delete",
            "params": {"taskId": "task-push-01"},
        }
    )
    del_resp = decode_json(await service.handle_payload(delete_payload, context=ctx))
    assert del_resp["result"]["deleted"] is True


@pytest.mark.parametrize(
    ("webhook_url", "resolved_ips"),
    [
        ("https://rebind.example.com/hook", ["127.0.0.1"]),
        ("https://rebind.example.com/hook", ["169.254.169.254"]),
        ("https://rebind.example.com/hook", ["10.0.0.5"]),
        ("https://rebind.example.com/hook", ["::1"]),
        ("https://rebind.example.com/hook", ["93.184.216.34", "10.0.0.5"]),
    ],
    ids=["loopback-v4", "metadata-link-local", "rfc1918", "loopback-v6", "mixed-public-private"],
)
def test_a2a_push_dispatcher_rejects_internal_and_mixed_dns_records(
    monkeypatch: pytest.MonkeyPatch,
    webhook_url: str,
    resolved_ips: list[str],
) -> None:
    """Verify validate_webhook_url resolves DNS and rejects any internal or mixed address."""
    monkeypatch.setattr(
        socket,
        "getaddrinfo",
        lambda host, port, *_args, **_kwargs: [
            (
                socket.AF_INET6 if ":" in ip else socket.AF_INET,
                socket.SOCK_STREAM,
                6,
                "",
                (ip, port or 443),
            )
            for ip in resolved_ips
        ],
    )
    dispatcher = PushNotificationDispatcher(allow_insecure_webhooks=False)
    with pytest.raises(ValueError):
        dispatcher.validate_webhook_url(webhook_url)


async def test_a2a_push_dispatcher_sends_to_validated_url_and_blocks_dns_rebinding(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify dispatch posts to the validated hostname URL and, with no DNS cache, rejects a swap to a private IP."""
    current_ips = ["93.184.216.34"]
    monkeypatch.setattr(
        socket,
        "getaddrinfo",
        lambda host, port, *_args, **_kwargs: [
            (socket.AF_INET, socket.SOCK_STREAM, 6, "", (ip, port or 443)) for ip in current_ips
        ],
    )
    webhook = StubRequester(lambda *_: HttpResponse(202, content=b'{"ok": true}'))
    dispatcher = PushNotificationDispatcher(allow_insecure_webhooks=True, http_client=webhook, dns_ttl_seconds=0)
    dispatcher.set_config(
        "task-pin-1",
        PushNotificationConfig(url="https://webhook.example.com/hooks/a2a", token="test-token-placeholder"),
        "tenant-a:alice",
    )

    event = TaskStatusUpdateEvent(
        task_id="task-pin-1",
        status=TaskStatus(state="completed"),
        final=True,
    )
    await dispatcher.dispatch("task-pin-1", event)

    assert len(webhook.calls) == 1
    method, url, headers, _ = webhook.calls[0]
    assert (method, url) == ("POST", "https://webhook.example.com/hooks/a2a")
    assert dict(headers)["Authorization"] == "Bearer test-token-placeholder"
    assert "Host" not in dict(headers)

    current_ips[:] = ["169.254.169.254"]
    with pytest.raises(ValueError, match="disallowed IP"):
        await dispatcher.dispatch("task-pin-1", event)
    assert len(webhook.calls) == 1


@pytest.mark.parametrize(
    "configs",
    [
        [
            PushNotificationConfig(
                id="cfg-plain",
                url="https://hooks.example.com/plain",
            ),
        ],
        [
            PushNotificationConfig(
                id="cfg-auth",
                url="https://hooks.example.com/auth",
                token="test-token-placeholder",
                authentication=PushNotificationAuthenticationInfo(
                    schemes=("Bearer", "Basic"),
                    credentials="test-token-placeholder",
                ),
            ),
            PushNotificationConfig(
                id="cfg-secondary",
                url="https://hooks.example.com/secondary",
                token="test-token-placeholder",
            ),
        ],
    ],
    ids=["single-plain-config", "multiple-authenticated-configs"],
)
def test_named_configs_roundtrip_via_sync_cache_store(configs: list[PushNotificationConfig]) -> None:
    """Backing SyncCacheStore round-trips dict[str, PushNotificationConfig] directly via typed decode_json."""
    store = SyncCacheStore("memory://")
    writer = PushNotificationDispatcher(allow_insecure_webhooks=True, store=store)
    reader = PushNotificationDispatcher(allow_insecure_webhooks=True, store=store)
    owner_id = "tenant-a:alice"
    task_id = "task-cache-roundtrip"

    assert reader.named_configs(task_id, owner_id) == ()
    for config in configs:
        saved = writer.add_config(task_id, config, owner_id)
        assert saved == config

    loaded = reader.named_configs(task_id, owner_id)
    assert loaded == tuple(sorted(configs, key=lambda item: item.id or ""))
    for config in configs:
        assert config.id is not None
        assert reader.get_named_config(task_id, config.id, owner_id) == config

    assert reader.named_configs(task_id, "tenant-a:bob") == ()
    for config in configs:
        assert config.id is not None
        reader.delete_named_config(task_id, config.id, owner_id)
    assert writer.named_configs(task_id, owner_id) == ()


@pytest.mark.parametrize(
    "bad_url",
    [
        "https://[::invalid/hook",
        "https://[fe80::1::2]/hook",
    ],
    ids=["unclosed-ipv6", "double-compressed-ipv6"],
)
def test_validate_webhook_url_rejects_malformed_ipv6(bad_url: str) -> None:
    """Malformed IPv6 literals raise ValueError rather than escaping raw urlsplit errors."""
    dispatcher = PushNotificationDispatcher(allow_insecure_webhooks=False)
    with pytest.raises(ValueError, match="Invalid webhook URL"):
        dispatcher.validate_webhook_url(bad_url)


@pytest.mark.parametrize(
    "schemes",
    [(), ("",)],
    ids=["empty-schemes", "blank-scheme"],
)
async def test_push_dispatcher_rejects_missing_auth_scheme_without_index_error(
    monkeypatch: pytest.MonkeyPatch,
    schemes: tuple[str, ...],
) -> None:
    """v1 delivery with credentials and missing auth schemes fails closed with ValueError instead of IndexError."""
    monkeypatch.setattr(
        socket,
        "getaddrinfo",
        lambda host, port, *_args, **_kwargs: [(socket.AF_INET, socket.SOCK_STREAM, 6, "", ("93.184.216.34", 443))],
    )
    webhook = StubRequester(lambda *_: HttpResponse(204))
    dispatcher = PushNotificationDispatcher(allow_insecure_webhooks=True, http_client=webhook)
    config = PushNotificationConfig(
        id="cfg-bad-scheme",
        url="https://hooks.example.com/v1",
        token="test-token-placeholder",
        authentication=PushNotificationAuthenticationInfo(
            schemes=schemes,
            credentials="test-token-placeholder",
        ),
    )
    event = TaskStatusUpdateEvent(task_id="task-bad-scheme", status=TaskStatus(state="working"), final=False)
    with pytest.raises(ValueError, match="at least one scheme"):
        await dispatcher._deliver(config, event, v1=True)
    assert webhook.calls == []
