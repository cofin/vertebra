"""Signed A2A push notification webhook dispatcher with SSRF validation."""

import asyncio
import contextlib
import hashlib
import ipaddress
import logging
import secrets
import socket
import time
import urllib.parse
from collections import OrderedDict, deque
from collections.abc import Callable
from threading import Lock, RLock
from typing import TYPE_CHECKING

import msgspec

from vertebra.agent.a2a.models import A2ATaskUpdate, PushNotificationConfig
from vertebra.agent.a2a.tasks import TASK_NOT_FOUND, task_not_found
from vertebra.agent.core.jsonrpc import INVALID_PARAMS, JSONRPCError, JSONRPCException
from vertebra.agent.core.validation import (
    require_non_negative_finite,
    require_positive_finite,
    require_positive_int,
)
from vertebra.cache import SyncCacheStore
from vertebra.cache.keys import resolve_relative_key_prefix
from vertebra.utils.concurrency import run_sync
from vertebra.utils.http_client import AsyncHttpClient, HttpClientError
from vertebra.utils.serializers import decode_json, encode_json_bytes

if TYPE_CHECKING:
    from vertebra.utils.http_client import AsyncHttpRequester

__all__ = ("PushNotificationDispatcher",)


class PushNotificationDispatcher:
    """Manages and delivers signed push notification webhooks with strict SSRF validation.

    An injected ``http_client`` must be an ``AsyncHttpClient`` with ``address_policy="public"``
    unless ``allow_insecure_webhooks`` is set: only that client checks every resolved address at
    connect time, so another requester could reach a host that re-resolves to an internal address.
    With ``allow_insecure_webhooks`` any ``AsyncHttpRequester`` is accepted.

    ``clock`` returns the monotonic seconds that expire DNS validations, in-memory named configs,
    and drop-warning throttling. It defaults to ``time.monotonic``; tests inject a fake clock.
    """

    def __init__(
        self,
        allow_insecure_webhooks: bool = False,
        *,
        http_client: "AsyncHttpRequester | None" = None,
        store: SyncCacheStore | None = None,
        cache_url: str | None = None,
        key_prefix: str = "vtb:a2a:push:",
        ttl_seconds: float | None = 86400.0,
        max_pending: int = 1024,
        delivery_shards: int = 4,
        dns_ttl_seconds: float = 60.0,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        validated_max_pending = require_positive_int(max_pending, "max_pending")
        validated_shards = require_positive_int(delivery_shards, "delivery_shards")
        validated_dns_ttl = require_non_negative_finite(dns_ttl_seconds, "dns_ttl_seconds")
        validated_ttl = require_positive_finite(ttl_seconds, "ttl_seconds") if ttl_seconds is not None else None
        if not allow_insecure_webhooks and http_client is not None:
            if not isinstance(http_client, AsyncHttpClient):
                msg = (
                    "Webhook client must be an AsyncHttpClient with the public address policy "
                    "unless allow_insecure_webhooks is set"
                )
                raise ValueError(msg)
            if http_client.address_policy != "public":
                msg = "Webhook client must use the public address policy"
                raise ValueError(msg)
        self.allow_insecure_webhooks = allow_insecure_webhooks
        self.max_pending = validated_max_pending
        self.delivery_shards = validated_shards
        self.dns_ttl_seconds = validated_dns_ttl
        self._clock = clock
        self._http_client = http_client
        self._owned_client: AsyncHttpClient | None = None
        self.key_prefix = key_prefix
        self.ttl_seconds = validated_ttl
        self._owns_store = store is None and cache_url is not None
        if store is not None:
            self._store: SyncCacheStore | None = store
        elif cache_url is not None:
            self._store = SyncCacheStore(cache_url, key_prefix=key_prefix, default_ttl=ttl_seconds)
        else:
            self._store = None
        self._relative_prefix = (
            resolve_relative_key_prefix(self._store, key_prefix, owns_store=self._owns_store)
            if self._store is not None
            else key_prefix
        )
        self._configs: dict[str, tuple[PushNotificationConfig, str]] = {}
        self._named_configs: dict[str, tuple[float | None, dict[str, PushNotificationConfig]]] = {}
        self._config_lock = RLock()
        self.event_serializer: Callable[[A2ATaskUpdate], tuple[bytes, str]] | None = None
        self._delivery_lock = Lock()
        self._deliveries: dict[asyncio.AbstractEventLoop, _LoopDelivery] = {}
        self._accepting = True
        self._dropped = 0
        self._last_drop_warning = 0.0
        self._target_lock = Lock()
        self._targets: OrderedDict[tuple[str, bool], tuple[float, _WebhookTarget | ValueError]] = OrderedDict()

    @property
    def dropped(self) -> int:
        """Count of queued webhook events dropped by a full queue or by `aclose`."""
        return self._dropped

    def validate_webhook_url(
        self,
        url: str,
        *,
        allow_insecure_webhooks: bool | None = None,
    ) -> tuple[str, str, int, str, str]:
        """Resolve and validate webhook URL against SSRF, returning (scheme, host, port, path, resolved_ip)."""
        effective_allow_insecure = (
            self.allow_insecure_webhooks if allow_insecure_webhooks is None else allow_insecure_webhooks
        )
        parsed = urllib.parse.urlparse(url)
        scheme = parsed.scheme.lower()
        if scheme not in ("http", "https"):
            msg = f"Unsupported webhook scheme: {parsed.scheme}"
            raise ValueError(msg)
        if not effective_allow_insecure and scheme != "https":
            msg = "Insecure HTTP webhooks are disallowed; use HTTPS"
            raise ValueError(msg)

        hostname = (parsed.hostname or "").lower()
        if not hostname:
            msg = "Missing hostname in webhook URL"
            raise ValueError(msg)

        if hostname in ("169.254.169.254", "metadata.google.internal", "instance-data"):
            msg = f"Webhook URL targets cloud metadata: {hostname}"
            raise ValueError(msg)

        if not effective_allow_insecure and (hostname == "localhost" or hostname.endswith((".local", ".internal"))):
            msg = f"Webhook URL targets internal hostname: {hostname}"
            raise ValueError(msg)

        try:
            port = parsed.port if parsed.port is not None else (443 if scheme == "https" else 80)
        except ValueError as exc:
            msg = f"Invalid port in webhook URL: {exc}"
            raise ValueError(msg) from exc

        path = parsed.path or "/"
        if parsed.query:
            path = f"{path}?{parsed.query}"

        try:
            addr_infos = socket.getaddrinfo(hostname, port, type=socket.SOCK_STREAM)
        except OSError as exc:
            msg = f"Failed to resolve webhook hostname {hostname!r}: {exc}"
            raise ValueError(msg) from exc

        if not addr_infos:
            msg = f"Webhook hostname {hostname!r} resolved to no addresses"
            raise ValueError(msg)

        validated_ips: list[str] = []
        for info in addr_infos:
            sockaddr = info[4]
            raw_ip = str(sockaddr[0]).split("%", 1)[0]
            try:
                ip = ipaddress.ip_address(raw_ip)
            except ValueError as exc:
                msg = f"Invalid resolved IP address {raw_ip!r} for webhook hostname {hostname!r}"
                raise ValueError(msg) from exc
            if self._is_disallowed_ip(ip, allow_insecure=effective_allow_insecure):
                msg = f"Webhook URL targets disallowed IP address: {ip}"
                raise ValueError(msg)
            validated_ips.append(str(ip))

        if not validated_ips:
            msg = f"Webhook hostname {hostname!r} resolved to no usable addresses"
            raise ValueError(msg)

        return scheme, hostname, port, path, validated_ips[0]

    def close(self) -> None:
        """Release the backing SyncCacheStore if owned by this dispatcher."""
        if self._owns_store and self._store is not None:
            self._store.close()

    def set_config(self, task_id: str, config: PushNotificationConfig, owner_id: str) -> None:
        """Register or update a push notification config for a task."""
        try:
            self._resolve_target(config.url)
        except ValueError as exc:
            raise JSONRPCException(JSONRPCError(code=INVALID_PARAMS, message=str(exc))) from exc
        if self._store is not None:
            payload = {"config": config, "owner_id": owner_id}
            self._store.set(self._config_key(task_id), encode_json_bytes(payload), ttl=self.ttl_seconds)
            return
        self._configs[task_id] = (config, owner_id)

    def get_config(self, task_id: str, owner_id: str) -> PushNotificationConfig:
        """Retrieve push notification config for a task."""
        entry = self._load_config_entry(task_id)
        if entry is None or entry[1] != owner_id:
            raise JSONRPCException(
                JSONRPCError(code=TASK_NOT_FOUND, message=f"Push notification config for '{task_id}' not found")
            )
        return entry[0]

    def list_configs(self, task_id: str, owner_id: str) -> tuple[PushNotificationConfig, ...]:
        """List push notification configs for a task."""
        entry = self._load_config_entry(task_id)
        if entry is None or entry[1] != owner_id:
            return ()
        return (entry[0],)

    def delete_config(self, task_id: str, owner_id: str) -> bool:
        """Delete push notification config for a task."""
        entry = self._load_config_entry(task_id)
        if entry is None or entry[1] != owner_id:
            return False
        if self._store is not None:
            return bool(self._store.delete(self._config_key(task_id)))
        self._configs.pop(task_id, None)
        return True

    def add_config(self, task_id: str, config: PushNotificationConfig, owner_id: str) -> PushNotificationConfig:
        """Assign an identifier and save a validated owner-scoped webhook config."""
        resolved = msgspec.structs.replace(config, id=config.id or f"push-{secrets.token_hex(12)}")
        assert resolved.id is not None
        with self._config_lock:
            configs = self._load_named_configs(task_id, owner_id)
            configs[resolved.id] = resolved
            self._save_named_configs(task_id, owner_id, configs)
        return resolved

    def get_named_config(self, task_id: str, config_id: str, owner_id: str) -> PushNotificationConfig:
        """Retrieve a push configuration by task, identifier and caller."""
        with self._config_lock:
            config = self._load_named_configs(task_id, owner_id).get(config_id)
        if config is None:
            raise task_not_found(task_id)
        return config

    def named_configs(self, task_id: str, owner_id: str) -> tuple[PushNotificationConfig, ...]:
        """List push configurations scoped to a visible task and its owner."""
        with self._config_lock:
            configs = self._load_named_configs(task_id, owner_id)
            return tuple(configs[key] for key in sorted(configs))

    def delete_named_config(self, task_id: str, config_id: str, owner_id: str) -> None:
        """Delete an owner-scoped webhook configuration if it exists."""
        with self._config_lock:
            configs = self._load_named_configs(task_id, owner_id)
            if configs.pop(config_id, None) is not None:
                self._save_named_configs(task_id, owner_id, configs)

    def enqueue(self, task_id: str, event: A2ATaskUpdate, *, owner_id: str) -> bool:
        """Queue one event for background delivery to the owner's webhooks without suspending.

        The drain task is created after the queue lock is released: under an eager task factory it
        starts inline and takes the same lock. Events of one task are delivered in order. A full queue drops the event and logs at most one
        warning per second.

        Returns:
            Whether the event was queued.

        Raises:
            RuntimeError: If no event loop is running.
        """
        loop = asyncio.get_running_loop()
        warn = False
        queued = start = False
        index = 0
        with self._delivery_lock:
            if not self._accepting:
                return False
            state = self._delivery_state(loop)
            if state.pending >= self.max_pending:
                self._dropped += 1
                now = self._clock()
                if now - self._last_drop_warning >= 1.0:
                    self._last_drop_warning = now
                    warn = True
            else:
                index = hash(task_id) % len(state.shards)
                state.shards[index].append((task_id, event, owner_id))
                state.pending += 1
                queued = True
                drainer = state.drainers[index]
                start = drainer is None or drainer.done()
        if start:
            drainer = loop.create_task(self._drain_shard(state, index))
            if not drainer.done():
                with self._delivery_lock:
                    state.drainers[index] = drainer
            return True
        if warn:
            _LOGGER.warning("A2A webhook queue is full; dropped %d events so far", self._dropped)
        return queued

    async def drain(self) -> None:
        """Wait until every event queued on the running loop is delivered or skipped."""
        loop = asyncio.get_running_loop()
        while True:
            with self._delivery_lock:
                state = self._deliveries.get(loop)
                running = [task for task in state.drainers if task is not None] if state is not None else []
            if not running:
                return
            await asyncio.wait(running)

    async def aclose(self, *, timeout: float = 5.0) -> None:
        """Stop intake, drain until `timeout`, cancel what remains, and close the client built here.

        Events still queued at the timeout are counted in `dropped`. An injected `http_client` is never
        closed.
        """
        loop = asyncio.get_running_loop()
        with self._delivery_lock:
            self._accepting = False
        deadline = loop.time() + timeout
        while True:
            with self._delivery_lock:
                state = self._deliveries.get(loop)
                running = [task for task in state.drainers if task is not None] if state is not None else []
            remaining = deadline - loop.time()
            if not running or remaining <= 0:
                break
            await asyncio.wait(running, timeout=remaining)
        cancelled: list[asyncio.Task[None]] = []
        with self._delivery_lock:
            states, self._deliveries = self._deliveries, {}
            for state in states.values():
                if state.loop is loop:
                    for queue in state.shards:
                        self._dropped += len(queue)
                        queue.clear()
                    state.pending = 0
                    cancelled.extend(task for task in state.drainers if task is not None and not task.done())
            owned, self._owned_client = self._owned_client, None
        for task in cancelled:
            task.cancel()
        if cancelled:
            await asyncio.gather(*cancelled, return_exceptions=True)
        if owned is not None:
            owned.close()

    async def dispatch(self, task_id: str, event: A2ATaskUpdate, *, owner_id: str | None = None) -> None:
        """Deliver one event to the caller's registered webhooks and wait for the deliveries."""
        if self._store is None:
            entry, named = self._delivery_configs(task_id, owner_id)
        else:
            entry, named = await run_sync(self._delivery_configs, task_id, owner_id)
        if entry is not None:
            if owner_id is None:
                await self._deliver(entry, event, v1=False)
            else:
                with contextlib.suppress(ValueError):
                    await self._deliver(entry, event, v1=False)
        for config in named:
            with contextlib.suppress(ValueError):
                await self._deliver(config, event, v1=True)

    @staticmethod
    def _is_disallowed_ip(
        ip: ipaddress.IPv4Address | ipaddress.IPv6Address,
        *,
        allow_insecure: bool,
    ) -> bool:
        candidate: ipaddress.IPv4Address | ipaddress.IPv6Address = ip
        if isinstance(candidate, ipaddress.IPv6Address) and candidate.ipv4_mapped is not None:
            candidate = candidate.ipv4_mapped
        if candidate.is_link_local or candidate.is_multicast or candidate.is_unspecified:
            return True
        return bool(not allow_insecure and (candidate.is_private or candidate.is_loopback or candidate.is_reserved))

    def _config_key(self, task_id: str) -> str:
        return f"{self._relative_prefix}item:{task_id}"

    def _load_config_entry(self, task_id: str) -> tuple[PushNotificationConfig, str] | None:
        if self._store is None:
            return self._configs.get(task_id)
        raw = self._store.get(self._config_key(task_id))
        if raw is None:
            return None
        parsed = decode_json(raw)
        if not isinstance(parsed, dict) or "config" not in parsed:
            return None
        config = msgspec.convert(parsed["config"], PushNotificationConfig)
        stored_owner = str(parsed.get("owner_id", ""))
        return config, stored_owner

    def _resolve_target(self, url: str) -> "_WebhookTarget":
        """Validate a webhook URL through the DNS validation cache.

        A validated target is kept for `dns_ttl_seconds` and a rejection for 10 seconds, in a
        1,024-entry LRU keyed by URL and the insecure-webhook setting.

        Raises:
            ValueError: If `validate_webhook_url` rejects the URL now or did within the failure window.
        """
        cached = self._cached_target(url)
        if cached is not None:
            return cached
        key = (url, self.allow_insecure_webhooks)
        try:
            target = _WebhookTarget(*self.validate_webhook_url(url))
        except ValueError as exc:
            self._remember_target(key, _TARGET_FAILURE_SECONDS, exc)
            raise
        self._remember_target(key, self.dns_ttl_seconds, target)
        return target

    def _cached_target(self, url: str) -> "_WebhookTarget | None":
        """Return the cached validated target, or None when the URL needs resolving.

        Raises:
            ValueError: If the URL was rejected within the failure window.
        """
        key = (url, self.allow_insecure_webhooks)
        with self._target_lock:
            entry = self._targets.get(key)
            if entry is None:
                return None
            if entry[0] <= self._clock():
                del self._targets[key]
                return None
            self._targets.move_to_end(key)
        value = entry[1]
        if isinstance(value, ValueError):
            raise ValueError(str(value))
        return value

    def _remember_target(self, key: tuple[str, bool], lifetime: float, value: "_WebhookTarget | ValueError") -> None:
        if lifetime <= 0:
            return
        with self._target_lock:
            self._targets[key] = (self._clock() + lifetime, value)
            self._targets.move_to_end(key)
            if len(self._targets) > _TARGET_CACHE_SIZE:
                self._targets.popitem(last=False)

    def _named_key(self, task_id: str, owner_id: str) -> str:
        digest = hashlib.sha256(encode_json_bytes([owner_id, task_id])).hexdigest()
        return f"{self._relative_prefix}configs:{digest}"

    def _load_named_configs(self, task_id: str, owner_id: str) -> dict[str, PushNotificationConfig]:
        key = self._named_key(task_id, owner_id)
        if self._store is None:
            entry = self._named_configs.get(key)
            if entry is None:
                return {}
            expires_at, configs = entry
            if expires_at is not None and expires_at <= self._clock():
                self._named_configs.pop(key, None)
                return {}
            return dict(configs)
        raw = self._store.get(key)
        return decode_json(raw, type=dict[str, PushNotificationConfig]) if raw is not None else {}

    def _save_named_configs(self, task_id: str, owner_id: str, configs: dict[str, PushNotificationConfig]) -> None:
        key = self._named_key(task_id, owner_id)
        if self._store is not None:
            if configs:
                self._store.set(key, encode_json_bytes(configs), ttl=self.ttl_seconds)
            else:
                self._store.delete(key)
        elif configs:
            now = self._clock()
            expired = [
                name for name, (expires, _) in self._named_configs.items() if expires is not None and expires <= now
            ]
            for name in expired:
                self._named_configs.pop(name)
            expires_at = now + self.ttl_seconds if self.ttl_seconds is not None else None
            self._named_configs[key] = (expires_at, configs)
        else:
            self._named_configs.pop(key, None)

    def _delivery_configs(
        self, task_id: str, owner_id: str | None
    ) -> tuple[PushNotificationConfig | None, tuple[PushNotificationConfig, ...]]:
        entry = self._load_config_entry(task_id)
        single = entry[0] if entry is not None and (owner_id is None or entry[1] == owner_id) else None
        return single, self.named_configs(task_id, owner_id) if owner_id is not None else ()

    def _delivery_state(self, loop: asyncio.AbstractEventLoop) -> "_LoopDelivery":
        """Return this loop's queue state, dropping the state of closed loops; call under the lock."""
        state = self._deliveries.get(loop)
        if state is None:
            for other in [item for item in self._deliveries if item.is_closed()]:
                del self._deliveries[other]
            state = self._deliveries[loop] = _LoopDelivery(loop, self.delivery_shards)
        return state

    async def _drain_shard(self, state: "_LoopDelivery", index: int) -> None:
        queue = state.shards[index]
        current = asyncio.current_task()
        try:
            while True:
                with self._delivery_lock:
                    if not queue:
                        return
                    task_id, event, owner_id = queue.popleft()
                try:
                    await self.dispatch(task_id, event, owner_id=owner_id)
                except Exception:
                    _LOGGER.exception("A2A webhook delivery failed for task %s", task_id)
                finally:
                    with self._delivery_lock:
                        if state.pending > 0:
                            state.pending -= 1
        finally:
            with self._delivery_lock:
                if state.drainers[index] is current:
                    state.drainers[index] = None

    def _client(self) -> "AsyncHttpRequester":
        """Return the injected requester, or the one pooled client this dispatcher owns.

        The owned client refuses redirects, ignores proxy environment variables, and checks every
        address a webhook host resolves to at connect time. It connects only to public addresses, or
        with insecure webhooks allowed also to private and loopback addresses, never to link-local
        ones such as ``169.254.169.254``, so a host that re-resolves to a refused address is refused.
        """
        if self._http_client is not None:
            return self._http_client
        with self._delivery_lock:
            client = self._owned_client
            if client is None:
                client = self._owned_client = AsyncHttpClient(
                    timeout_s=_WEBHOOK_TIMEOUT_S,
                    follow_redirects=False,
                    trust_env=False,
                    address_policy="private" if self.allow_insecure_webhooks else "public",
                )
        return client

    async def _ensure_target(self, url: str) -> None:
        if self._cached_target(url) is None:
            await run_sync(self._resolve_target, url)

    async def _deliver(self, config: PushNotificationConfig, event: A2ATaskUpdate, *, v1: bool) -> None:
        await self._ensure_target(config.url)
        serializer = self.event_serializer if v1 else None
        payload, media_type = (
            serializer(event) if serializer is not None else (encode_json_bytes(event), "application/json")
        )
        headers: dict[str, str] = {"Content-Type": media_type}
        if v1 and config.authentication is not None and config.authentication.credentials:
            headers["Authorization"] = f"{config.authentication.schemes[0]} {config.authentication.credentials}"
        elif config.token:
            headers["Authorization"] = f"Bearer {config.token}"
        with contextlib.suppress(HttpClientError):
            await self._client().request(
                "POST", config.url, headers=headers, body=payload, timeout_s=_WEBHOOK_TIMEOUT_S
            )


_TARGET_CACHE_SIZE = 1024
_TARGET_FAILURE_SECONDS = 10.0
_WEBHOOK_TIMEOUT_S = 10.0
_LOGGER = logging.getLogger(__name__)


class _WebhookTarget(msgspec.Struct, frozen=True, gc=False):
    """Validated webhook destination: URL parts plus the address delivery connects to."""

    scheme: str
    host: str
    port: int
    path: str
    address: str


class _LoopDelivery:
    """Webhook queue shards and drain tasks of one event loop."""

    __slots__ = ("drainers", "loop", "pending", "shards")

    def __init__(self, loop: asyncio.AbstractEventLoop, shards: int) -> None:
        self.loop = loop
        self.shards: list[deque[tuple[str, A2ATaskUpdate, str]]] = [deque() for _ in range(shards)]
        self.drainers: list[asyncio.Task[None] | None] = [None] * shards
        self.pending = 0
