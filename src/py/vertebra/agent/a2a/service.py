"""Agent-to-Agent (A2A) 1.0 JSON-RPC protocol service and task store.

This module provides A2AService, A2ATaskStore, and PushNotificationDispatcher
implementing all 11 core A2A 1.0 JSON-RPC methods, SSE streaming events,
and caller-isolated durable task management.
"""

from __future__ import annotations

import asyncio
import base64
import builtins
import contextlib
import functools
import hashlib
import ipaddress
import logging
import re
import secrets
import socket
import time
import urllib.parse
from collections import OrderedDict, deque
from collections.abc import AsyncGenerator, AsyncIterator, Awaitable, Callable, Coroutine, Mapping, Sequence
from contextvars import ContextVar
from datetime import UTC, datetime
from threading import Lock, RLock
from typing import TYPE_CHECKING, Any, cast

import anyio
import msgspec
from anyio.streams.memory import MemoryObjectReceiveStream

from vertebra.agent.a2a.models import (
    TERMINAL_A2A_STATES,
    A2APushConfigPage,
    A2ASendOptions,
    A2ATaskEvent,
    A2ATaskPage,
    A2ATaskUpdate,
    AgentCard,
    AgentSkill,
    Artifact,
    Message,
    PushNotificationConfig,
    Task,
    TaskArtifactUpdateEvent,
    TaskPushNotificationConfig,
    TaskState,
    TaskStatus,
    TaskStatusUpdateEvent,
    TextPart,
)
from vertebra.agent.a2a.signing import AgentCardSigner
from vertebra.agent.a2a.tasks import (
    TASK_NOT_CANCELABLE,
    TASK_NOT_FOUND,
    UNSUPPORTED_OPERATION,
    A2ATaskStore,
    CancellationListener,
    MessageKey,
    TaskReservation,
    task_not_found,
)
from vertebra.agent.core._validation import (
    require_non_negative_finite,
    require_positive_finite,
    require_positive_int,
)
from vertebra.agent.core.context import (
    AgentContext,
    CallerIdentity,
    CancellationToken,
    bind_agent_context,
    reset_agent_context,
)
from vertebra.agent.core.cursor import paginate_sequence
from vertebra.agent.core.jsonrpc import (
    INTERNAL_ERROR,
    INVALID_PARAMS,
    JSONRPCError,
    JSONRPCException,
    JSONRPCRequest,
    JSONRPCRouter,
)
from vertebra.agent.core.sse import (
    CacheSseStreamBroker,
    SseFrame,
    SseReplay,
    SseReplayGapError,
    SseStreamBroker,
    SseSubscription,
)
from vertebra.agent.core.sse_hub import HubStreamBroker, StreamBody, hub_stream_broker, hub_transport_ready
from vertebra.agent.telemetry import AgentTelemetryRecorder
from vertebra.cache import SyncCacheStore
from vertebra.cache._prefix import resolve_relative_key_prefix
from vertebra.cache._sync import _parse_url_scheme
from vertebra.utils.http_client import AsyncHttpClient, HttpClientError
from vertebra.utils.serializers import decode_json, encode_json_bytes, encode_json_sorted

if TYPE_CHECKING:
    from vertebra.utils.http_client import AsyncHttpRequester

__all__ = (
    "CONTENT_TYPE_NOT_SUPPORTED",
    "EXTENDED_CARD_NOT_CONFIGURED",
    "PUSH_NOTIFICATION_NOT_SUPPORTED",
    "TASK_NOT_CANCELABLE",
    "TASK_NOT_FOUND",
    "UNSUPPORTED_OPERATION",
    "A2AConfig",
    "A2AMessageResponder",
    "A2AService",
    "A2ATaskStore",
    "CacheA2ATaskStore",
    "PushNotificationDispatcher",
    "get_owner_key",
)

PUSH_NOTIFICATION_NOT_SUPPORTED: int = -32003
CONTENT_TYPE_NOT_SUPPORTED: int = -32005
EXTENDED_CARD_NOT_CONFIGURED: int = -32006

_EVENT_MEMO_SIZE = 1024
_TARGET_CACHE_SIZE = 1024
_TARGET_FAILURE_SECONDS = 10.0
_WEBHOOK_TIMEOUT_S = 10.0
_LOGGER = logging.getLogger(__name__)


def get_owner_key(context: AgentContext | None) -> str:
    """Derive caller ownership key from AgentContext identity."""
    if context is not None and context.identity is not None:
        key = context.identity.owner_key()
        if key:
            return key
    return "default:anonymous"


class A2AConfig(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Configuration options for the A2A 1.0 service."""

    path: str = "/a2a"
    """HTTP route path where the A2A JSON-RPC endpoint is mounted."""
    base_url: str | None = None
    """Optional public origin (`https://agents.example.com`) for `AgentCard` interfaces; derived dynamically from request headers when `None`."""
    agent_card_path: str = "/.well-known/agent-card.json"
    """Well-known discovery route serving the public `AgentCard` JSON."""
    agent_card: AgentCard | None = None
    """Public `AgentCard` advertised at `agent_card_path`."""
    card_secret: str | None = None
    """Optional signing secret or key material used to verify/sign the `AgentCard`."""
    extended_card: AgentCard | None = None
    """Authenticated extended `AgentCard` returned by `agent/authenticatedExtendedCard`."""
    enable_streaming: bool = True
    """Allow `message/stream` and `tasks/resubscribe` SSE event streams."""
    enable_push_notifications: bool = True
    """Enable webhook registration and delivery via `PushNotificationDispatcher`."""
    allow_insecure_webhooks: bool = False
    """Allow plain HTTP or loopback/private-network webhook URLs (for local testing only)."""
    max_tasks: int = 10000
    """Maximum number of tasks retained in `A2ATaskStore` before LRU eviction."""
    task_ttl_seconds: int = 86400
    """Time-to-live in seconds (`24 hours` default) for retained task records."""
    cache_url: str | None = None
    """Optional `vertebra.cache` backend URL for distributed A2A tasks, push configs, and SSE replay."""
    task_store: Any | None = None
    """Optional pre-configured A2A task store overriding `cache_url` and in-memory defaults."""
    push_dispatcher: Any | None = None
    """Optional pre-configured push notification dispatcher overriding `cache_url` and defaults."""
    stream_broker: Any | None = None
    """Optional pre-configured SSE stream broker overriding `cache_url` and in-memory defaults."""

    def __post_init__(self) -> None:
        """Validate cache URL scheme and positive integer task retention and capacity limits."""
        if self.cache_url is not None:
            _parse_url_scheme(self.cache_url)
        require_positive_int(self.max_tasks, "A2AConfig.max_tasks")
        require_positive_int(self.task_ttl_seconds, "A2AConfig.task_ttl_seconds")


class CacheA2ATaskStore(A2ATaskStore):
    """Read and write cache task records across workers.

    Reservations stay process-local, so settlements made by another worker never reach this
    store's listeners. `blocking_io` is `False` only for a `memory://` cache.
    """

    atomic_operations = False
    settlement_notifications = False

    def __init__(
        self,
        store: SyncCacheStore | None = None,
        *,
        cache_url: str = "memory://",
        key_prefix: str = "vtb:a2a:task:",
        max_tasks: int = 10000,
        ttl_seconds: int = 86400,
    ) -> None:
        super().__init__(max_tasks=max_tasks, ttl_seconds=ttl_seconds)
        self.key_prefix = key_prefix
        self._owns_store = store is None
        self._store: SyncCacheStore = (
            store
            if store is not None
            else SyncCacheStore(cache_url, key_prefix=key_prefix, default_ttl=float(ttl_seconds))
        )
        self._relative_prefix = resolve_relative_key_prefix(self._store, key_prefix, owns_store=self._owns_store)
        self.blocking_io = self._store.scheme != "memory"
        self._indexed: set[tuple[str, str]] = set()

    def owned_tasks(self, owner_id: str) -> tuple[Task, ...]:
        """Read the owner index, omit foreign entries, and prune ids whose record expired."""
        owner_key = self._owner_key(owner_id)
        task_ids = self._load_id_list(owner_key)
        tasks: builtins.list[Task] = []
        present: builtins.list[str] = []
        for task_id in task_ids:
            entry = self._find(task_id)
            if entry is None:
                continue
            present.append(task_id)
            if entry[1] == owner_id:
                tasks.append(entry[0])
        if len(present) < len(task_ids):
            self._save_id_list(owner_key, present)
            with self._lock:
                self._indexed.difference_update((owner_id, task_id) for task_id in task_ids)
        return tuple(tasks)

    def task_page(
        self,
        owner_id: str,
        *,
        context_id: str | None = None,
        status: TaskState | None = None,
        not_before: datetime | None = None,
        before: tuple[datetime, str] | None = None,
        limit: int,
    ) -> tuple[tuple[Task, ...], int]:
        """Page an owner's cached tasks from the newest status timestamp downward with one sort."""
        lower = not_before if not_before is None or not_before.tzinfo is not None else not_before.replace(tzinfo=UTC)
        keyed = sorted(
            (
                (_task_order(task), task)
                for task in self.owned_tasks(owner_id)
                if (context_id is None or task.context_id == context_id)
                and (status is None or task.status.state == status)
                and (lower is None or _task_order(task)[0] >= lower)
            ),
            key=lambda item: item[0],
            reverse=True,
        )
        if before is not None:
            bound = (before[0] if before[0].tzinfo is not None else before[0].replace(tzinfo=UTC), before[1])
            page = [task for order, task in keyed if order < bound]
        else:
            page = [task for _, task in keyed]
        return tuple(page[:limit]), len(keyed)

    def _find(self, task_id: str) -> tuple[Task, str] | None:
        return self._load_entry(task_id)

    def _store_task(self, task: Task, owner_id: str) -> None:
        """Write the task record, and add it to the owner index the first time this process sees it."""
        payload = {"task": task, "owner_id": owner_id, "updated_at": self._now()}
        self._store.set(self._item_key(task.task_id), encode_json_bytes(payload), ttl=float(self.ttl_seconds))
        indexed = (owner_id, task.task_id)
        if indexed in self._indexed:
            return
        owner_key = self._owner_key(owner_id)
        task_ids = self._load_id_list(owner_key)
        if task.task_id not in task_ids:
            task_ids.append(task.task_id)
            self._save_id_list(owner_key, task_ids)
        if len(self._indexed) >= self.max_tasks:
            self._indexed.clear()
        self._indexed.add(indexed)

    def close(self) -> None:
        """Release the backing SyncCacheStore if owned by this task store."""
        if self._owns_store:
            self._store.close()

    def _item_key(self, task_id: str) -> str:
        return f"{self._relative_prefix}item:{task_id}"

    def _owner_key(self, owner_id: str) -> str:
        return f"{self._relative_prefix}owner:{owner_id}"

    def _load_entry(self, task_id: str) -> tuple[Task, str] | None:
        raw = self._store.get(self._item_key(task_id))
        if raw is None:
            return None
        parsed = decode_json(raw)
        if not isinstance(parsed, dict) or "task" not in parsed:
            return None
        task = msgspec.convert(parsed["task"], Task)
        stored_owner = str(parsed.get("owner_id", ""))
        return task, stored_owner

    def _load_id_list(self, key: str) -> builtins.list[str]:
        raw = self._store.get(key)
        if raw is None:
            return []
        parsed = decode_json(raw)
        if not isinstance(parsed, builtins.list):
            return []
        return [str(item) for item in parsed]

    def _save_id_list(self, key: str, ids: builtins.list[str]) -> None:
        if not ids:
            self._store.delete(key)
            return
        unique_ids = builtins.list(dict.fromkeys(ids))[-self.max_tasks :]
        self._store.set(key, encode_json_bytes(unique_ids), ttl=float(self.ttl_seconds))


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
        http_client: AsyncHttpRequester | None = None,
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
        self._background: set[asyncio.Task[Any]] = set()
        self._accepting = True
        self._dropped = 0
        self._last_drop_warning = 0.0
        self._target_lock = Lock()
        self._targets: OrderedDict[tuple[str, bool], tuple[float, _WebhookTarget | ValueError]] = OrderedDict()

    @property
    def dropped(self) -> int:
        """Count of queued webhook events dropped by a full queue or by `aclose`."""
        return self._dropped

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

        if not effective_allow_insecure and (
            hostname == "localhost" or hostname.endswith(".local") or hostname.endswith(".internal")
        ):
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
            if not sockaddr:
                continue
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

    def close(self) -> None:
        """Release the backing SyncCacheStore if owned by this dispatcher."""
        if self._owns_store and self._store is not None:
            self._store.close()

    def _resolve_target(self, url: str) -> _WebhookTarget:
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

    def _cached_target(self, url: str) -> _WebhookTarget | None:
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

    def _remember_target(self, key: tuple[str, bool], lifetime: float, value: _WebhookTarget | ValueError) -> None:
        if lifetime <= 0:
            return
        with self._target_lock:
            self._targets[key] = (self._clock() + lifetime, value)
            self._targets.move_to_end(key)
            if len(self._targets) > _TARGET_CACHE_SIZE:
                self._targets.popitem(last=False)

    def set_config(self, task_id: str, config: PushNotificationConfig, owner_id: str) -> None:
        """Register or update a push notification config for a task."""
        try:
            self._resolve_target(config.url)
        except ValueError as exc:
            raise JSONRPCException(JSONRPCError(code=INVALID_PARAMS, message=str(exc))) from exc
        if self._store is not None:
            payload = {"config": _serialize_struct(config), "owner_id": owner_id}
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
        return msgspec.convert(decode_json(raw), dict[str, PushNotificationConfig]) if raw is not None else {}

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
            entry, named = await anyio.to_thread.run_sync(self._delivery_configs, task_id, owner_id)
        if entry is not None:
            if owner_id is None:
                await self._deliver(entry, event, v1=False)
            else:
                with contextlib.suppress(ValueError):
                    await self._deliver(entry, event, v1=False)
        for config in named:
            with contextlib.suppress(ValueError):
                await self._deliver(config, event, v1=True)

    def _delivery_configs(
        self, task_id: str, owner_id: str | None
    ) -> tuple[PushNotificationConfig | None, tuple[PushNotificationConfig, ...]]:
        entry = self._load_config_entry(task_id)
        single = entry[0] if entry is not None and (owner_id is None or entry[1] == owner_id) else None
        return single, self.named_configs(task_id, owner_id) if owner_id is not None else ()

    def _delivery_state(self, loop: asyncio.AbstractEventLoop) -> _LoopDelivery:
        """Return this loop's queue state, dropping the state of closed loops; call under the lock."""
        state = self._deliveries.get(loop)
        if state is None:
            for other in [item for item in self._deliveries if item.is_closed()]:
                del self._deliveries[other]
            state = self._deliveries[loop] = _LoopDelivery(loop, self.delivery_shards)
        return state

    async def _drain_shard(self, state: _LoopDelivery, index: int) -> None:
        queue = state.shards[index]
        while True:
            with self._delivery_lock:
                if not queue:
                    state.drainers[index] = None
                    return
                task_id, event, owner_id = queue.popleft()
                state.pending -= 1
            try:
                await self.dispatch(task_id, event, owner_id=owner_id)
            except Exception:
                _LOGGER.exception("A2A webhook delivery failed for task %s", task_id)

    def _client(self) -> AsyncHttpRequester:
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

    async def _deliver(self, config: PushNotificationConfig, event: A2ATaskUpdate, *, v1: bool) -> None:
        if self._cached_target(config.url) is None:
            await anyio.to_thread.run_sync(self._resolve_target, config.url)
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


type A2AExecutorCallable = Callable[
    [Message, str | None, str],
    Coroutine[Any, Any, tuple[TaskStatus, tuple[Artifact, ...]] | Task],
]
type A2AMessageResponder = Callable[[Message, AgentContext], Awaitable[Message | None]]


class A2AService:
    """Coordinates JSON-RPC dispatch, SSE event streaming, and durable execution for A2A 1.0."""

    def __init__(
        self,
        config: A2AConfig | None = None,
        task_store: A2ATaskStore | None = None,
        push_dispatcher: PushNotificationDispatcher | None = None,
        stream_broker: SseStreamBroker | None = None,
        telemetry: AgentTelemetryRecorder | None = None,
        executor: A2AExecutorCallable | None = None,
        *,
        message_responder: A2AMessageResponder | None = None,
        tool_registry: Any | None = None,
    ) -> None:
        self.config = config if config is not None else A2AConfig()
        self._owned_sync_cache: SyncCacheStore | None = None
        self._owns_task_store = False
        self._owns_push_dispatcher = False
        self._owns_stream_broker = False

        resolved_task_store = task_store if task_store is not None else self.config.task_store
        if resolved_task_store is None:
            if self.config.cache_url is not None:
                sync_cache = self._ensure_owned_sync_cache()
                resolved_task_store = CacheA2ATaskStore(
                    store=sync_cache,
                    key_prefix="vtb:a2a:task:",
                    max_tasks=self.config.max_tasks,
                    ttl_seconds=self.config.task_ttl_seconds,
                )
                self._owns_task_store = True
            else:
                resolved_task_store = A2ATaskStore(
                    max_tasks=self.config.max_tasks,
                    ttl_seconds=self.config.task_ttl_seconds,
                )
        self.task_store: A2ATaskStore = resolved_task_store

        resolved_push = push_dispatcher if push_dispatcher is not None else self.config.push_dispatcher
        if resolved_push is None:
            if self.config.cache_url is not None:
                sync_cache = self._ensure_owned_sync_cache()
                resolved_push = PushNotificationDispatcher(
                    allow_insecure_webhooks=self.config.allow_insecure_webhooks,
                    store=sync_cache,
                    key_prefix="vtb:a2a:push:",
                    ttl_seconds=float(self.config.task_ttl_seconds),
                )
                self._owns_push_dispatcher = True
            else:
                resolved_push = PushNotificationDispatcher(
                    allow_insecure_webhooks=self.config.allow_insecure_webhooks,
                )
        self._built_push_dispatcher = push_dispatcher is None and self.config.push_dispatcher is None
        self.push_dispatcher: PushNotificationDispatcher = resolved_push

        resolved_broker = stream_broker if stream_broker is not None else self.config.stream_broker
        if resolved_broker is None:
            if self.config.cache_url is not None:
                sync_cache = self._ensure_owned_sync_cache()
                resolved_broker = CacheSseStreamBroker(
                    store=sync_cache,
                    key_prefix="vtb:a2a:sse:",
                    ttl_seconds=float(self.config.task_ttl_seconds),
                )
                self._owns_stream_broker = True
            else:
                resolved_broker = SseStreamBroker()
        self.stream_broker: SseStreamBroker = resolved_broker

        self.telemetry = telemetry if telemetry is not None else AgentTelemetryRecorder()
        self.executor = executor
        self.message_responder = message_responder
        self.tool_registry: Any | None = tool_registry
        self.router = JSONRPCRouter()
        self._running: dict[MessageKey, asyncio.Task[Task]] = {}
        self._running_contexts: dict[asyncio.Task[Task], AgentContext] = {}
        self._closing = False
        self._closed = False
        self._shared_replay = (
            isinstance(self.stream_broker, CacheSseStreamBroker) or not self.task_store.settlement_notifications
        )
        self._events_lock = Lock()
        self._recent_events: OrderedDict[int, tuple[SseFrame, A2ATaskUpdate]] = OrderedDict()
        self._stream_topics: dict[str, None] = {}
        self._native_mount = False
        self._python_streams = False
        self._hub_broker: HubStreamBroker | None = None
        self._hub_checked = False
        self._wire_streams: dict[str, dict[str, str]] = {}
        self._wire_stream_tasks: dict[str, str] = {}
        self._wire_encoders: dict[str, Callable[[A2ATaskUpdate], bytes]] = {"0.3": encode_json_bytes}
        self.task_store.add_eviction_listener(self._close_stream)
        self._register_routes()

    def mark_native_mount(self) -> None:
        """Record that a native Vertebra route serves this service, so 0.3 SSE streams may use the ingress hub."""
        self._native_mount = True

    def require_python_streams(self) -> None:
        """Record that a Python host also serves this service; its SSE streams stay in Python."""
        self._python_streams = True

    @property
    def hub_broker(self) -> HubStreamBroker | None:
        """Hub broker for wire SSE streams, resolved on first use; ``None`` off a native mount.

        A Redis or Valkey ``cache_url`` turns on shared mode, so the stream log is shared
        across ingress processes.
        """
        if not self._hub_checked:
            self._hub_checked = True
            if self._native_mount and not self._python_streams and hub_transport_ready():
                self._hub_broker = hub_stream_broker(
                    namespace="a2a",
                    cache_store=self._ensure_owned_sync_cache() if self.config.cache_url is not None else None,
                    replay_capacity=self.stream_broker.replay_capacity,
                    ttl_seconds=float(self.config.task_ttl_seconds),
                )
        return self._hub_broker

    def set_wire_encoder(self, version: str, encode: Callable[[A2ATaskUpdate], bytes]) -> None:
        """Register how one protocol version encodes a task event for hub streams."""
        self._wire_encoders[version] = encode

    def open_wire_stream(self, task_id: str, owner_id: str, version: str) -> str:
        """Open a fresh hub topic for one SSE stream of ``task_id`` and return its stream id.

        From here on ``_publish_event`` encodes each event of the task once per open
        version and publishes it to every open stream of that version. Opening the
        stream before the task's next publish makes retained replay start exactly there.
        """
        hub = self.hub_broker
        if hub is None:
            raise RuntimeError("A2A hub streams require a native mount with the hub transport ready")
        stream_id = f"{task_id}:{version}:{secrets.token_hex(6)}"
        hub.open_topic(stream_id, owner_id=owner_id)
        with self._events_lock:
            streams = self._wire_streams.get(task_id)
            self._wire_streams[task_id] = {**streams, stream_id: version} if streams else {stream_id: version}
            self._wire_stream_tasks[stream_id] = task_id
        return stream_id

    def close_wire_stream(self, stream_id: str) -> None:
        """Stop publishing to one hub stream and drop its topic."""
        with self._events_lock:
            task_id = self._wire_stream_tasks.pop(stream_id, None)
            streams = self._wire_streams.get(task_id) if task_id is not None else None
            if task_id is not None and streams is not None and stream_id in streams:
                remaining = {key: value for key, value in streams.items() if key != stream_id}
                if remaining:
                    self._wire_streams[task_id] = remaining
                else:
                    del self._wire_streams[task_id]
        hub = self._hub_broker
        if hub is not None:
            hub.close_session(stream_id)

    def attach_wire_stream(
        self,
        stream_id: str,
        owner_id: str,
        *,
        prelude: Sequence[SseFrame] = (),
        resume_seq: int = 0,
        envelope: tuple[bytes, bytes] | None = None,
        end_on_pause: bool = False,
    ) -> StreamBody:
        """Return the hub subscription for a stream opened with ``open_wire_stream``; it closes on detach."""
        hub = self.hub_broker
        if hub is None:
            raise RuntimeError("A2A hub streams require a native mount with the hub transport ready")
        return hub.attach(
            stream_id,
            owner_id=owner_id,
            replay="retained",
            prelude=prelude,
            resume_seq=resume_seq,
            envelope=envelope,
            end_on_pause=end_on_pause,
            on_detach=self.close_wire_stream,
            evict_on_detach=True,
        )

    async def stream_message_hub(self, params: dict[str, Any], context: AgentContext | None = None) -> StreamBody:
        """Start a 0.3 message stream whose events the ingress hub delivers.

        The hub stream opens as soon as the task id is reserved, before the initial
        status publish and before the executor starts, so an eager task factory cannot
        publish an event the stream misses. A settled reservation falls back to the
        Python stream.
        """
        message = self._v03_message(params)
        owner_id = get_owner_key(context)
        opened: list[str] = []
        try:
            reservation, initial_frame = await self._begin_message(
                message,
                owner_id,
                context,
                A2ASendOptions(),
                v03=True,
                on_task=lambda task_id: opened.append(self.open_wire_stream(task_id, owner_id, "0.3")),
            )
            if not opened:
                return self._frames_as_bytes(self._message_frames(reservation, owner_id, initial_frame))
            return self.attach_wire_stream(opened[0], owner_id, end_on_pause=True)
        except BaseException:
            for stream_id in opened:
                self.close_wire_stream(stream_id)
            raise

    async def _message_frames(
        self, reservation: TaskReservation, owner_id: str, initial_frame: SseFrame | None
    ) -> AsyncGenerator[SseFrame]:
        """Yield the frames of a message stream whose reservation already settled, or follow it in Python."""
        task_id = reservation.task.task_id
        replay, cursor = await self._replay_from(task_id, initial_frame.id if initial_frame is not None else "")
        initial = [initial_frame, *replay] if initial_frame is not None else replay
        if reservation.settled:
            for frame in initial:
                yield frame
            return
        async with self._task_updates(task_id, owner_id, cursor, stop_on_interrupt=True) as updates:
            for frame in initial:
                yield frame
            async for frame, _ in updates:
                yield frame

    @staticmethod
    async def _frames_as_bytes(frames: AsyncGenerator[SseFrame]) -> AsyncIterator[bytes]:
        async with contextlib.aclosing(frames):
            async for frame in frames:
                yield frame.encode()

    def _ensure_owned_sync_cache(self) -> SyncCacheStore:
        if self._owned_sync_cache is None:
            assert self.config.cache_url is not None
            self._owned_sync_cache = SyncCacheStore(self.config.cache_url, key_prefix="vtb:a2a:")
        return self._owned_sync_cache

    def close(self) -> None:
        """Release any cache stores owned by this A2AService instance."""
        if any(not job.done() for job in self._running.values()):
            msg = "Await aclose() to stop active A2A tasks"
            raise RuntimeError(msg)
        if self._closed:
            return
        self._closing = True
        self._closed = True
        self.task_store.remove_eviction_listener(self._close_stream)
        with self._events_lock:
            topics = tuple(self._stream_topics)
            self._stream_topics.clear()
            self._recent_events.clear()
        if not isinstance(self.stream_broker, CacheSseStreamBroker):
            for task_id in topics:
                self.stream_broker.close_session(task_id)
        if self._owns_task_store:
            close_fn = getattr(self.task_store, "close", None)
            if callable(close_fn):
                close_fn()
        if self._owns_push_dispatcher:
            close_fn = getattr(self.push_dispatcher, "close", None)
            if callable(close_fn):
                close_fn()
        if self._owns_stream_broker:
            close_fn = getattr(self.stream_broker, "close", None)
            if callable(close_fn):
                close_fn()
        if self._owned_sync_cache is not None:
            self._owned_sync_cache.close()
            self._owned_sync_cache = None

    async def aclose(self) -> None:
        """Stop active execution before releasing resources owned by the service; later calls do nothing."""
        if self._closed:
            return
        self._closing = True
        pending = tuple(self._running.items())
        for _, job in pending:
            if running := self._running_contexts.get(job):
                running.cancellation_token.cancel("A2A service is shutting down")
            job.cancel()
        if pending:
            await asyncio.gather(*(job for _, job in pending), return_exceptions=True)
        for key, _ in pending:
            reservation = self.task_store.message_outcome(key)
            if reservation is not None and not reservation.settled:
                task = reservation.task
                status = TaskStatus(state="failed", timestamp=datetime.now(UTC).isoformat())
                _, won = self.task_store.finish(reservation, msgspec.structs.replace(task, status=status))
                if won:
                    self._publish_event(
                        task.task_id,
                        TaskStatusUpdateEvent(
                            task_id=task.task_id, context_id=task.context_id, status=status, final=True
                        ),
                    )
        if self._built_push_dispatcher:
            await self.push_dispatcher.aclose()
        if self._hub_broker is not None:
            await self._hub_broker.aclose()
        self.close()

    async def handle_payload(self, body: bytes, context: AgentContext | None = None) -> bytes:
        """Process incoming raw JSON-RPC body and return response bytes."""
        try:
            req_data = decode_json(body)
        except Exception as exc:
            err_resp = {
                "jsonrpc": "2.0",
                "id": None,
                "error": {"code": -32700, "message": f"Parse error: {exc}"},
            }
            return encode_json_bytes(err_resp)
        return await self.handle_decoded(req_data, context)

    async def handle_decoded(self, payload: Any, context: AgentContext | None = None) -> bytes:
        """Dispatch an already decoded 0.3 JSON-RPC object or batch and return response bytes."""
        req_data = payload
        if isinstance(req_data, list):
            results: list[dict[str, Any]] = []
            for item in req_data:
                if isinstance(item, dict):
                    req = JSONRPCRequest(
                        method=item.get("method", ""),
                        id=item.get("id"),
                        params=item.get("params"),
                    )
                    resp = await self.router.dispatch(req, context)
                    if resp is not None:
                        results.append(resp)
            return encode_json_bytes(results)

        if isinstance(req_data, dict):
            req = JSONRPCRequest(
                method=req_data.get("method", ""),
                id=req_data.get("id"),
                params=req_data.get("params"),
            )
            resp = await self.router.dispatch(req, context)
            if resp is None:
                return b""
            return encode_json_bytes(resp)

        return encode_json_bytes(
            {
                "jsonrpc": "2.0",
                "id": None,
                "error": {"code": -32600, "message": "Invalid Request: Expected object or list"},
            }
        )

    def require_atomic_task_store(self) -> None:
        """Reject an A2A 1.0 binding if the task store lacks atomic transitions."""
        if not self.task_store.atomic_operations:
            msg = "A2A 1.0 requires an atomic task store. Supply an atomic store or omit the cache task store."
            raise ValueError(msg)

    async def respond_direct(
        self,
        message: Message,
        context: AgentContext | None = None,
        *,
        tenant: str = "",
        options: A2ASendOptions | None = None,
    ) -> Message | None:
        """Try a standalone reply and return None when the request needs the task lifecycle."""
        responder = self.message_responder
        resolved = options or A2ASendOptions()
        if responder is None or message.task_id or resolved.push_notification_config or resolved.return_immediately:
            return None
        self._validate_incoming_message(message)
        _validate_history_length(resolved.history_length)
        if context is not None:
            context.cancellation_token.raise_if_cancelled()
        responder_context = _execution_context(
            context, tenant, resolved, cancellation_token=context.cancellation_token if context is not None else None
        )
        token = bind_agent_context(responder_context)
        try:
            reply = await responder(message, responder_context)
        finally:
            reset_agent_context(token)
        if reply is None:
            return None
        if reply.role != "agent" or not reply.message_id or not reply.parts or reply.task_id:
            raise JSONRPCException(
                JSONRPCError(code=INTERNAL_ERROR, message="The standalone responder returned an invalid agent message")
            )
        if message.context_id and reply.context_id and reply.context_id != message.context_id:
            raise JSONRPCException(
                JSONRPCError(code=INTERNAL_ERROR, message="The standalone response context differs from the request")
            )
        context_id = message.context_id or reply.context_id or f"ctx-{secrets.token_hex(12)}"
        return msgspec.structs.replace(reply, context_id=context_id, task_id=None)

    async def send_message(
        self,
        message: Message,
        context: AgentContext | None = None,
        *,
        tenant: str = "",
        options: A2ASendOptions | None = None,
    ) -> Task:
        """Accept a message and return the current or settled task."""
        self.require_atomic_task_store()
        resolved = options or A2ASendOptions()
        _validate_history_length(resolved.history_length)
        reservation, _ = await self._begin_message(
            message, _scoped_owner(context, tenant), context, resolved, tenant=tenant
        )
        task = reservation.task if resolved.return_immediately else await self._await_message(reservation)
        return _task_view(task, resolved.history_length)

    async def send_streaming_message(
        self,
        message: Message,
        context: AgentContext | None = None,
        *,
        tenant: str = "",
        options: A2ASendOptions | None = None,
    ) -> AsyncGenerator[A2ATaskEvent, None]:
        """Stream the accepted task snapshot followed by live typed task events."""
        self.require_atomic_task_store()
        self._require_streaming()
        resolved = options or A2ASendOptions()
        _validate_history_length(resolved.history_length)
        owner_id = _scoped_owner(context, tenant)
        reservation, initial_frame = await self._begin_message(message, owner_id, context, resolved, tenant=tenant)
        task = reservation.task
        snapshot = _task_view(task, resolved.history_length)
        if reservation.settled:
            yield snapshot
            return
        cursor = initial_frame.id if initial_frame is not None else (await self._replay_from(task.task_id))[1]
        async with self._task_updates(task.task_id, owner_id, cursor, stop_on_interrupt=True) as updates:
            yield snapshot
            async for _, update in updates:
                yield update

    async def subscribe_to_task(
        self, task_id: str, context: AgentContext | None = None, *, tenant: str = ""
    ) -> AsyncGenerator[A2ATaskEvent, None]:
        """Read an active task snapshot then follow updates without owning its execution."""
        self.require_atomic_task_store()
        self._require_streaming()
        owner_id = _scoped_owner(context, tenant)
        task = _task_view(await self._store(self.task_store.get, task_id, owner_id))
        if task.status.state in TERMINAL_A2A_STATES:
            raise JSONRPCException(
                JSONRPCError(code=UNSUPPORTED_OPERATION, message="Cannot subscribe to a terminal task")
            )
        if (request := _HUB_WIRE.get()) is not None and self.hub_broker is not None:
            request.open_for(self, owner_id)(task_id)
        async with self._task_updates(task_id, owner_id, (await self._replay_from(task_id))[1]) as updates:
            yield task
            async for _, update in updates:
                yield update

    def get_task(
        self,
        task_id: str,
        context: AgentContext | None = None,
        *,
        tenant: str = "",
        history_length: int | None = None,
    ) -> Task:
        """Return an owner-scoped task with the requested history window."""
        _validate_history_length(history_length)
        return _task_view(self.task_store.get(task_id, _scoped_owner(context, tenant)), history_length)

    def list_tasks(
        self,
        context: AgentContext | None = None,
        *,
        tenant: str = "",
        context_id: str | None = None,
        status: TaskState | None = None,
        page_size: int = 50,
        page_token: str | None = None,
        history_length: int | None = None,
        include_artifacts: bool = False,
        status_timestamp_after: str | None = None,
    ) -> A2ATaskPage:
        """List visible tasks by status timestamp, optionally filtering their state and context."""
        _validate_history_length(history_length)
        if not 1 <= page_size <= 100:
            raise JSONRPCException(JSONRPCError(code=INVALID_PARAMS, message="Page size must be in 1–100"))
        cutoff = _timestamp(status_timestamp_after)
        if status_timestamp_after is not None and cutoff is None:
            raise JSONRPCException(JSONRPCError(code=INVALID_PARAMS, message="Invalid status timestamp"))
        owner_id = _scoped_owner(context, tenant)
        scope = hashlib.sha256(encode_json_bytes([owner_id, context_id, status, status_timestamp_after])).hexdigest()
        boundary = _parse_task_page_token(page_token, scope) if page_token else None
        page, total = self.task_store.task_page(
            owner_id, context_id=context_id, status=status, not_before=cutoff, before=boundary, limit=page_size + 1
        )
        items = page[:page_size]
        next_page_token = _task_page_token(scope, items[-1]) if len(page) > page_size else None
        return A2ATaskPage(
            tasks=tuple(_task_view(task, history_length, include_artifacts=include_artifacts) for task in items),
            total_size=total,
            page_size=page_size,
            next_page_token=next_page_token,
        )

    async def cancel_task(self, task_id: str, context: AgentContext | None = None, *, tenant: str = "") -> Task:
        """Commit cancellation before interrupting executor work."""
        return await self._cancel_task(task_id, _scoped_owner(context, tenant))

    async def _cancel_task(self, task_id: str, owner_id: str) -> Task:
        updated = await self._store(
            functools.partial(self.task_store.cancel, source=self.stream_broker), task_id, owner_id
        )
        update = _status_update(updated)
        self._publish_event(task_id, update)
        self._dispatch_update(owner_id, update)
        return _task_view(updated)

    async def execute_task_flow(
        self,
        message: Message,
        context_id: str | None,
        task_id: str,
        owner_id: str,
    ) -> Task:
        """Run a task through the 0.3 entry point for a preselected task ID."""
        message = msgspec.structs.replace(message, context_id=context_id, task_id=task_id)
        reservation, _ = await self._begin_message(
            message, owner_id, AgentContext.current(), A2ASendOptions(), v03=True
        )
        return await self._await_message(reservation)

    async def handle_message_send(
        self,
        params: dict[str, Any],
        context: AgentContext | None = None,
    ) -> dict[str, Any]:
        """Serialize a message send through the 0.3 JSON-RPC route."""
        with self.telemetry.span_rpc("a2a", "message/send", params=params):
            message = self._v03_message(params)
            reservation, _ = await self._begin_message(
                message, get_owner_key(context), context, A2ASendOptions(), v03=True
            )
            return _serialize_struct(_task_view(await self._await_message(reservation), 0))

    async def handle_message_stream(
        self,
        params: dict[str, Any],
        context: AgentContext | None = None,
    ) -> dict[str, Any]:
        """Create a 0.3 working task for buffered message/stream requests."""
        with self.telemetry.span_rpc("a2a", "message/stream", params=params):
            message = self._v03_message(params)
            reservation, _ = await self._begin_message(
                message, get_owner_key(context), context, A2ASendOptions(), v03=True, launch=False
            )
            return _serialize_struct(_task_view(reservation.task, 0))

    async def stream_message(
        self,
        params: dict[str, Any],
        context: AgentContext | None = None,
    ) -> AsyncIterator[SseFrame]:
        """Stream 0.3 events using the same message reservation and task execution."""
        message = self._v03_message(params)
        owner_id = get_owner_key(context)
        reservation, initial_frame = await self._begin_message(message, owner_id, context, A2ASendOptions(), v03=True)
        async with contextlib.aclosing(self._message_frames(reservation, owner_id, initial_frame)) as frames:
            async for frame in frames:
                yield frame

    async def _store[T](self, operation: Callable[..., T], *args: Any) -> T:
        """Run a task store call inline, or on a worker thread when the store does network I/O."""
        if not self.task_store.blocking_io:
            return operation(*args)
        return await anyio.to_thread.run_sync(operation, *args)

    async def _replay_from(self, task_id: str, last_event_id: str = "") -> tuple[SseReplay, str]:
        """Return the frames retained after a cursor and the cursor a reader continues from.

        An unknown or evicted cursor replays every retained frame.
        """
        replay = await self.stream_broker.areplay_after(task_id, last_event_id)
        return replay, replay[-1].id if replay else last_event_id

    @contextlib.asynccontextmanager
    async def _task_updates(
        self, task_id: str, owner_id: str, cursor: str, *, stop_on_interrupt: bool = False
    ) -> AsyncIterator[AsyncIterator[tuple[SseFrame, A2ATaskUpdate]]]:
        """Subscribe to a task's frames after `cursor` and yield the reader of `(frame, update)` pairs.

        The subscription opens on entry, so frames published while the caller yields its snapshot are
        read afterwards. A local broker is followed and a settlement wakes the reader; a shared cache
        broker is polled every 50 ms, because frames published by another worker never reach this one.
        """
        if self._shared_replay:
            stream, _ = self.stream_broker.subscribe(task_id)
            try:
                async with contextlib.aclosing(
                    self._poll_updates(task_id, owner_id, stream, cursor, stop_on_interrupt=stop_on_interrupt)
                ) as polled:
                    yield polled
            finally:
                stream.close()
            return
        wake = _SettlementWake(asyncio.get_running_loop())
        subscription = self.stream_broker.follow(task_id, cursor)
        try:
            async with contextlib.aclosing(
                self._follow_updates(task_id, owner_id, subscription, cursor, wake, stop_on_interrupt=stop_on_interrupt)
            ) as followed:
                yield followed
        finally:
            self.task_store.unwatch_settlement(task_id, wake.notify)
            await subscription.aclose()

    async def _follow_updates(
        self,
        task_id: str,
        owner_id: str,
        subscription: SseSubscription,
        cursor: str,
        wake: _SettlementWake,
        *,
        stop_on_interrupt: bool,
    ) -> AsyncGenerator[tuple[SseFrame, A2ATaskUpdate]]:
        store = self.task_store
        store.watch_settlement(task_id, owner_id, wake.notify)
        while True:
            if not wake.fired:
                frame: SseFrame | None = None
                with anyio.CancelScope() as scope:
                    wake.scope = scope
                    try:
                        frame = await anext(subscription)
                    except StopAsyncIteration:
                        return
                    except SseReplayGapError:
                        raise self._replay_window_error(task_id, owner_id) from None
                    finally:
                        wake.scope = None
                if frame is not None:
                    cursor = frame.id or cursor
                    update = self._decode_update(frame)
                    yield frame, update
                    if _ends_stream(update, stop_on_interrupt=stop_on_interrupt):
                        return
                    continue
            wake.fired = False
            store.watch_settlement(task_id, owner_id, wake.notify, next_message=True)
            settled = _status_update(store.get(task_id, owner_id))
            if not _ends_stream(settled, stop_on_interrupt=stop_on_interrupt):
                continue
            retained = await self.stream_broker.areplay_after_checked(task_id, cursor)
            if retained is None:
                raise self._replay_window_error(task_id, owner_id)
            for frame in retained:
                update = self._decode_update(frame)
                yield frame, update
                if _ends_stream(update, stop_on_interrupt=stop_on_interrupt):
                    return
            yield _status_frame(settled), settled
            return

    async def _poll_updates(
        self,
        task_id: str,
        owner_id: str,
        stream: MemoryObjectReceiveStream[SseFrame],
        cursor: str,
        *,
        stop_on_interrupt: bool,
    ) -> AsyncGenerator[tuple[SseFrame, A2ATaskUpdate]]:
        while True:
            retained = await self.stream_broker.areplay_after_checked(task_id, cursor)
            if retained is None:
                raise self._replay_window_error(task_id, owner_id)
            if retained:
                for frame in retained:
                    cursor = frame.id
                    update = self._decode_update(frame)
                    yield frame, update
                    if _ends_stream(update, stop_on_interrupt=stop_on_interrupt):
                        return
                continue

            settled = _status_update(await self._store(self.task_store.get, task_id, owner_id))
            if _ends_stream(settled, stop_on_interrupt=stop_on_interrupt):
                yield _status_frame(settled), settled
                return
            with anyio.move_on_after(0.05):
                try:
                    await stream.receive()
                except (anyio.EndOfStream, anyio.ClosedResourceError):
                    return

    def _replay_window_error(self, task_id: str, owner_id: str) -> JSONRPCException:
        authoritative = self.task_store.get(task_id, owner_id)
        return JSONRPCException(
            JSONRPCError(
                code=INTERNAL_ERROR,
                message="A2A stream exceeded its replay window. Retrieve the current task to reconcile.",
                data={"taskId": task_id, "state": authoritative.status.state},
            )
        )

    def _v03_message(self, params: dict[str, Any]) -> Message:
        if "message" not in params:
            raise JSONRPCException(JSONRPCError(code=INVALID_PARAMS, message="Missing 'message' in params"))
        message = self._parse_message(params["message"])
        return msgspec.structs.replace(
            message,
            task_id=params.get("taskId") or message.task_id,
            context_id=params.get("contextId") or message.context_id,
        )

    def _require_streaming(self) -> None:
        if not self.config.enable_streaming:
            raise JSONRPCException(JSONRPCError(code=UNSUPPORTED_OPERATION, message="Streaming is disabled"))

    def _validate_incoming_message(self, message: Message) -> None:
        if self._closing:
            raise JSONRPCException(JSONRPCError(code=UNSUPPORTED_OPERATION, message="A2A service is shutting down"))
        if not message.message_id or not message.parts or message.role != "user":
            raise JSONRPCException(
                JSONRPCError(code=INVALID_PARAMS, message="Expected a user message with ID and parts")
            )

    async def _begin_message(
        self,
        message: Message,
        owner_id: str,
        context: AgentContext | None,
        options: A2ASendOptions,
        *,
        tenant: str = "",
        v03: bool = False,
        launch: bool = True,
        on_task: Callable[[str], None] | None = None,
    ) -> tuple[TaskReservation, SseFrame | None]:
        self._validate_incoming_message(message)

        push_config = options.push_notification_config
        if push_config is not None:
            self._require_push()
            if message.task_id and not v03:
                await self._store(self.task_store.get, message.task_id, owner_id)
            await self._validate_push_url(push_config)

        inputs = {
            "message": message,
            "push": push_config,
            "metadata": options.metadata,
            "accepted_output_modes": options.accepted_output_modes,
        }
        digest = hashlib.sha256(encode_json_sorted(inputs)).digest()
        reservation, claimed = await self._store(
            functools.partial(self.task_store.reserve, allow_client_task_id=v03), message, owner_id, digest
        )
        task = reservation.task
        frame = None
        if claimed:
            if push_config is not None:
                try:
                    self.push_dispatcher.add_config(task.task_id, push_config, owner_id)
                except Exception:
                    failed = TaskStatus(state="failed", timestamp=datetime.now(UTC).isoformat())
                    await self._store(self.task_store.finish, reservation, msgspec.structs.replace(task, status=failed))
                    raise
            if on_task is None and (request := _HUB_WIRE.get()) is not None and self.hub_broker is not None:
                on_task = request.open_for(self, owner_id)
            if on_task is not None:
                on_task(task.task_id)
            initial_event = TaskStatusUpdateEvent(task_id=task.task_id, context_id=task.context_id, status=task.status)
            frame = self._publish_event(task.task_id, initial_event)
            if launch:
                runner_context = _execution_context(context, tenant, options)
                job = asyncio.create_task(self._run_message(reservation, initial_event, runner_context))
                self._running[reservation.key] = job
                self._running_contexts[job] = runner_context
                listener = self._cancellation_listener(job, runner_context)
                self.task_store.watch_cancellation(task.task_id, owner_id, listener)
                job.add_done_callback(
                    lambda completed: self._forget_job(reservation.key, task.task_id, listener, completed)
                )
            else:
                await self._store(self.task_store.finish, reservation, task)
        return reservation, frame

    def _cancellation_listener(self, job: asyncio.Task[Task], context: AgentContext) -> CancellationListener:
        def notify(updated: Task, source: object | None) -> None:
            def interrupt() -> None:
                if source is not None and source is not self.stream_broker:
                    self._publish_event(updated.task_id, _status_update(updated))
                if not job.done():
                    context.cancellation_token.cancel("Task canceled by caller")
                    job.cancel()

            loop = job.get_loop()
            with contextlib.suppress(RuntimeError):
                loop.call_soon_threadsafe(interrupt)

        return notify

    def _forget_job(
        self, key: MessageKey, task_id: str, listener: CancellationListener, job: asyncio.Task[Task]
    ) -> None:
        self.task_store.unwatch_cancellation(task_id, listener)
        self._running.pop(key, None)
        self._running_contexts.pop(job, None)
        if not job.cancelled():
            job.exception()

    async def _await_message(self, reservation: TaskReservation) -> Task:
        current = reservation
        while not current.settled:
            running = self._running.get(current.key)
            if running is not None and running.get_loop() is asyncio.get_running_loop():
                try:
                    return await asyncio.shield(running)
                except asyncio.CancelledError:
                    requester = asyncio.current_task()
                    if not running.cancelled() or (requester is not None and requester.cancelling()):
                        raise
            else:
                await self._await_settlement(current)
            found = await self._store(self.task_store.message_outcome, current.key)
            if found is None:
                raise task_not_found(current.task.task_id)
            current = found
        return current.task

    async def _await_settlement(self, reservation: TaskReservation) -> None:
        """Wait until the reservation's task settles; re-check every 25 ms on a store without notifications."""
        loop = asyncio.get_running_loop()
        settled = asyncio.Event()

        def notify(_task: Task) -> None:
            with contextlib.suppress(RuntimeError):
                loop.call_soon_threadsafe(settled.set)

        store = self.task_store
        task_id = reservation.task.task_id
        try:
            store.watch_settlement(task_id, reservation.key[0], notify)
        except JSONRPCException:
            return
        try:
            if store.settlement_notifications:
                await settled.wait()
            else:
                with anyio.move_on_after(0.025):
                    await settled.wait()
        finally:
            store.unwatch_settlement(task_id, notify)

    async def _run_message(
        self, reservation: TaskReservation, initial_event: TaskStatusUpdateEvent, context: AgentContext
    ) -> Task:
        task = reservation.task
        task_id = task.task_id
        token = bind_agent_context(context)
        try:
            with self.telemetry.span_a2a_task(task_id, "working"):
                self._dispatch_update(reservation.key[0], initial_event)
                status, artifacts = await self._execute_message(task)
                if status.state in {"submitted", "working"}:
                    msg = "An A2A executor must return a settled or interrupted task state"
                    raise ValueError(msg)
        except asyncio.CancelledError:
            current = await self._store(self.task_store.get, task_id, reservation.key[0])
            if current.status.state == "canceled":
                return current
            status, artifacts = TaskStatus(state="failed"), ()
        except Exception:
            status, artifacts = TaskStatus(state="failed"), ()
        finally:
            reset_agent_context(token)

        response_message = status.message
        if response_message is not None:
            response_message = msgspec.structs.replace(response_message, task_id=task_id, context_id=task.context_id)
        status = msgspec.structs.replace(
            status, message=response_message, timestamp=status.timestamp or datetime.now(UTC).isoformat()
        )
        completed = msgspec.structs.replace(
            task,
            status=status,
            history=(*task.history, response_message) if response_message is not None else task.history,
            artifacts=(*task.artifacts, *artifacts),
        )
        committed, won = await self._store(self.task_store.finish, reservation, completed)
        if not won:
            return committed
        updates: list[A2ATaskUpdate] = [
            TaskArtifactUpdateEvent(task_id=task_id, context_id=task.context_id, artifact=item, last_chunk=True)
            for item in artifacts
        ]
        updates.append(
            TaskStatusUpdateEvent(
                task_id=task_id,
                context_id=task.context_id,
                status=status,
                final=status.state in TERMINAL_A2A_STATES,
            )
        )
        with self.telemetry.span_a2a_task(task_id, status.state):
            for update in updates:
                self._publish_event(task_id, update)
            for update in updates:
                self._dispatch_update(reservation.key[0], update)
        return committed

    async def _execute_message(self, task: Task) -> tuple[TaskStatus, tuple[Artifact, ...]]:
        message = task.status.message
        assert message is not None
        if self.executor is not None:
            result = await self.executor(message, task.context_id, task.task_id)
            if isinstance(result, Task):
                return result.status, result.artifacts
            return result
        return (
            TaskStatus(
                state="completed",
                message=Message(
                    message_id=f"msg-reply-{secrets.token_hex(4)}",
                    role="agent",
                    parts=(TextPart(text=f"Processed: {message.message_id}"),),
                ),
            ),
            (),
        )

    async def handle_tasks_get(
        self,
        params: dict[str, Any],
        context: AgentContext | None = None,
    ) -> dict[str, Any]:
        """A2A 1.0 tasks/get RPC handler."""
        with self.telemetry.span_rpc("a2a", "tasks/get", params=params):
            task_id = params.get("taskId") or params.get("id")
            if not task_id:
                raise JSONRPCException(JSONRPCError(code=INVALID_PARAMS, message="Missing 'taskId' in params"))
            owner_id = get_owner_key(context)
            task = await self._store(self.task_store.get, task_id, owner_id)
            return _serialize_struct(_task_view(task, 0))

    async def handle_tasks_list(
        self,
        params: dict[str, Any],
        context: AgentContext | None = None,
    ) -> dict[str, Any]:
        """A2A 1.0 tasks/list RPC handler."""
        with self.telemetry.span_rpc("a2a", "tasks/list", params=params):
            limit = int(params.get("limit", 50))
            cursor = params.get("cursor")
            owner_id = get_owner_key(context)
            tasks, next_cursor = await self._store(
                functools.partial(self.task_store.list, limit=limit, cursor=cursor), owner_id
            )
            return {
                "tasks": [_serialize_struct(_task_view(task, 0)) for task in tasks],
                "nextCursor": next_cursor,
            }

    async def handle_tasks_cancel(
        self,
        params: dict[str, Any],
        context: AgentContext | None = None,
    ) -> dict[str, Any]:
        """A2A 1.0 tasks/cancel RPC handler."""
        with self.telemetry.span_rpc("a2a", "tasks/cancel", params=params):
            task_id = params.get("taskId") or params.get("id")
            if not task_id:
                raise JSONRPCException(JSONRPCError(code=INVALID_PARAMS, message="Missing 'taskId' in params"))
            updated = await self._cancel_task(task_id, get_owner_key(context))
            return _serialize_struct(_task_view(updated, 0))

    async def handle_tasks_resubscribe(
        self,
        params: dict[str, Any],
        context: AgentContext | None = None,
    ) -> dict[str, Any]:
        """A2A 1.0 tasks/resubscribe RPC handler."""
        with self.telemetry.span_rpc("a2a", "tasks/resubscribe", params=params):
            task_id = params.get("taskId") or params.get("id")
            if not task_id:
                raise JSONRPCException(JSONRPCError(code=INVALID_PARAMS, message="Missing 'taskId' in params"))
            owner_id = get_owner_key(context)
            task = await self._store(self.task_store.get, task_id, owner_id)
            return _serialize_struct(_task_view(task, 0))

    async def stream_resubscribe(
        self,
        params: dict[str, Any],
        context: AgentContext | None = None,
    ) -> AsyncGenerator[SseFrame]:
        """Replay history then follow 0.3 task updates with scoped cleanup."""
        task_id = params.get("taskId") or params.get("id")
        if not task_id:
            raise JSONRPCException(JSONRPCError(code=INVALID_PARAMS, message="Missing 'taskId' in params"))
        owner_id = get_owner_key(context)
        task = await self._store(self.task_store.get, task_id, owner_id)
        replay, cursor = await self._replay_from(task_id, params.get("lastEventId") or "")
        if _ends_stream(_status_update(task), stop_on_interrupt=True):
            for frame in replay:
                yield frame
            return
        async with self._task_updates(task_id, owner_id, cursor, stop_on_interrupt=True) as updates:
            for frame in replay:
                yield frame
            async for frame, _ in updates:
                yield frame

    async def create_push_notification_config(
        self,
        task_id: str,
        config: PushNotificationConfig,
        context: AgentContext | None = None,
        *,
        tenant: str = "",
        config_id: str | None = None,
    ) -> TaskPushNotificationConfig:
        """Validate and store a webhook for a visible task."""
        self._require_push()
        owner_id = _scoped_owner(context, tenant)
        await self._store(self.task_store.get, task_id, owner_id)
        await self._validate_push_url(config)
        await self._store(self.task_store.get, task_id, owner_id)
        if config_id and config.id and config_id != config.id:
            raise JSONRPCException(JSONRPCError(code=INVALID_PARAMS, message="Push configuration IDs differ"))
        named = msgspec.structs.replace(config, id=config_id or config.id)
        registered = self.push_dispatcher.add_config(task_id, named, owner_id)
        return TaskPushNotificationConfig(task_id=task_id, config=_public_push_config(registered))

    def get_push_notification_config(
        self, task_id: str, config_id: str, context: AgentContext | None = None, *, tenant: str = ""
    ) -> TaskPushNotificationConfig:
        """Retrieve a visible webhook configuration and omit its credentials."""
        self._require_push()
        owner_id = _scoped_owner(context, tenant)
        self.task_store.get(task_id, owner_id)
        registered = self.push_dispatcher.get_named_config(task_id, config_id, owner_id)
        return TaskPushNotificationConfig(task_id=task_id, config=_public_push_config(registered))

    def list_push_notification_configs(
        self,
        task_id: str,
        context: AgentContext | None = None,
        *,
        tenant: str = "",
        page_size: int = 50,
        page_token: str | None = None,
    ) -> A2APushConfigPage:
        """Return the caller's webhook configurations for one task."""
        self._require_push()
        owner_id = _scoped_owner(context, tenant)
        self.task_store.get(task_id, owner_id)
        if page_size < 1:
            raise JSONRPCException(JSONRPCError(code=INVALID_PARAMS, message="Page size must be positive"))
        configs = self.push_dispatcher.named_configs(task_id, owner_id)
        page = paginate_sequence(configs, cursor=page_token or None, page_size=page_size)
        return A2APushConfigPage(
            configs=tuple(
                TaskPushNotificationConfig(task_id=task_id, config=_public_push_config(config)) for config in page.items
            ),
            next_page_token=page.next_cursor,
        )

    def delete_push_notification_config(
        self, task_id: str, config_id: str, context: AgentContext | None = None, *, tenant: str = ""
    ) -> None:
        """Remove a named webhook from a task visible to the caller."""
        self._require_push()
        owner_id = _scoped_owner(context, tenant)
        self.task_store.get(task_id, owner_id)
        self.push_dispatcher.delete_named_config(task_id, config_id, owner_id)

    def _require_push(self) -> None:
        if not self.config.enable_push_notifications:
            raise JSONRPCException(
                JSONRPCError(code=PUSH_NOTIFICATION_NOT_SUPPORTED, message="Push notifications are disabled")
            )

    async def _validate_push_url(self, config: PushNotificationConfig) -> None:
        try:
            if config.authentication is not None and config.authentication.credentials:
                credentials = config.authentication.credentials
                if (
                    not config.authentication.schemes
                    or not re.fullmatch(r"[A-Za-z][A-Za-z0-9!#$%&'*+.^_`|~-]*", config.authentication.schemes[0])
                    or any(not 32 <= ord(char) <= 126 for char in credentials)
                ):
                    msg = "Invalid webhook authentication credentials or scheme"
                    raise ValueError(msg)
            if config.token and any(not 33 <= ord(char) <= 126 for char in config.token):
                msg = "Invalid webhook token"
                raise ValueError(msg)
            if self.push_dispatcher._cached_target(config.url) is None:
                await anyio.to_thread.run_sync(self.push_dispatcher._resolve_target, config.url)
        except ValueError as exc:
            raise JSONRPCException(JSONRPCError(code=INVALID_PARAMS, message=str(exc))) from exc

    async def handle_push_set(
        self,
        params: dict[str, Any],
        context: AgentContext | None = None,
    ) -> dict[str, Any]:
        """A2A 1.0 tasks/pushNotificationConfig/set RPC handler."""
        with self.telemetry.span_rpc("a2a", "tasks/pushNotificationConfig/set", params=params):
            if not self.config.enable_push_notifications:
                raise JSONRPCException(
                    JSONRPCError(
                        code=PUSH_NOTIFICATION_NOT_SUPPORTED,
                        message="Push notifications are disabled",
                    )
                )
            task_id = params.get("taskId")
            config_data = params.get("config")
            if not task_id or not config_data:
                raise JSONRPCException(
                    JSONRPCError(code=INVALID_PARAMS, message="Missing 'taskId' or 'config' in params")
                )
            owner_id = get_owner_key(context)
            await self._store(self.task_store.get, task_id, owner_id)

            try:
                config = msgspec.convert(config_data, PushNotificationConfig)
            except Exception as exc:
                raise JSONRPCException(
                    JSONRPCError(code=INVALID_PARAMS, message=f"Invalid PushNotificationConfig: {exc}")
                ) from exc

            self.push_dispatcher.set_config(task_id, config, owner_id)
            return {"taskId": task_id, "status": "configured"}

    async def handle_push_get(
        self,
        params: dict[str, Any],
        context: AgentContext | None = None,
    ) -> dict[str, Any]:
        """A2A 1.0 tasks/pushNotificationConfig/get RPC handler."""
        with self.telemetry.span_rpc("a2a", "tasks/pushNotificationConfig/get", params=params):
            task_id = params.get("taskId")
            if not task_id:
                raise JSONRPCException(JSONRPCError(code=INVALID_PARAMS, message="Missing 'taskId' in params"))
            owner_id = get_owner_key(context)
            await self._store(self.task_store.get, task_id, owner_id)
            config = self.push_dispatcher.get_config(task_id, owner_id)
            return _serialize_struct(config)

    async def handle_push_list(
        self,
        params: dict[str, Any],
        context: AgentContext | None = None,
    ) -> dict[str, Any]:
        """A2A 1.0 tasks/pushNotificationConfig/list RPC handler."""
        with self.telemetry.span_rpc("a2a", "tasks/pushNotificationConfig/list", params=params):
            task_id = params.get("taskId")
            if not task_id:
                raise JSONRPCException(JSONRPCError(code=INVALID_PARAMS, message="Missing 'taskId' in params"))
            owner_id = get_owner_key(context)
            await self._store(self.task_store.get, task_id, owner_id)
            configs = self.push_dispatcher.list_configs(task_id, owner_id)
            return {"configs": [_serialize_struct(c) for c in configs]}

    async def handle_push_delete(
        self,
        params: dict[str, Any],
        context: AgentContext | None = None,
    ) -> dict[str, Any]:
        """A2A 1.0 tasks/pushNotificationConfig/delete RPC handler."""
        with self.telemetry.span_rpc("a2a", "tasks/pushNotificationConfig/delete", params=params):
            task_id = params.get("taskId")
            if not task_id:
                raise JSONRPCException(JSONRPCError(code=INVALID_PARAMS, message="Missing 'taskId' in params"))
            owner_id = get_owner_key(context)
            await self._store(self.task_store.get, task_id, owner_id)
            deleted = self.push_dispatcher.delete_config(task_id, owner_id)
            return {"deleted": deleted}

    def resolve_agent_card(
        self,
        headers: Mapping[str, str] | None = None,
        *,
        base_url: str | None = None,
        extended: bool = False,
        registry: Any | None = None,
    ) -> AgentCard | None:
        """Resolve the public or extended AgentCard with auto-populated interface, URL, and ToolSpec skills."""
        card = self.config.extended_card if extended else self.config.agent_card
        if card is None:
            return None
        resolved = card.resolve_for_request(
            route_path=self.config.path,
            base_url=base_url if base_url is not None else self.config.base_url,
            headers=headers,
        )
        deduped_skills: list[AgentSkill] = []
        existing_ids: set[str] = set()
        for skill in resolved.skills:
            if skill.id not in existing_ids:
                existing_ids.add(skill.id)
                deduped_skills.append(skill)
        effective_registry = registry if registry is not None else self.tool_registry
        if effective_registry is not None and hasattr(effective_registry, "list_specs"):
            for spec in effective_registry.list_specs(exposure="a2a"):
                if spec.name not in existing_ids:
                    existing_ids.add(spec.name)
                    deduped_skills.append(
                        AgentSkill(
                            id=spec.name,
                            name=spec.title or spec.name,
                            description=spec.description,
                        )
                    )
        if tuple(deduped_skills) != resolved.skills:
            resolved = msgspec.structs.replace(resolved, skills=tuple(deduped_skills))
        if self.config.card_secret and not resolved.signatures:
            resolved = AgentCardSigner.sign(resolved, self.config.card_secret)
        return resolved

    def get_extended_agent_card(
        self, context: AgentContext | None, *, headers: Mapping[str, str] | None = None
    ) -> AgentCard:
        """Serve the configured extended card to an authenticated principal."""
        if context is None or not context.identity.is_authenticated:
            raise JSONRPCException(JSONRPCError(code=-32000, message="Authentication required for extended card"))
        resolved_card = self.resolve_agent_card(headers=headers, extended=True)
        if resolved_card is None:
            raise JSONRPCException(
                JSONRPCError(code=EXTENDED_CARD_NOT_CONFIGURED, message="Authenticated extended card not configured")
            )
        return resolved_card

    async def handle_extended_card(
        self,
        params: dict[str, Any] | None = None,
        context: AgentContext | None = None,
    ) -> dict[str, Any]:
        """Serialize the extended AgentCard for the 0.3 method."""
        with self.telemetry.span_rpc("a2a", "agent/authenticatedExtendedCard", params=params):
            headers = context.metadata.get("headers") if context is not None else None
            return self.get_extended_agent_card(
                context, headers=headers if isinstance(headers, Mapping) else None
            ).to_dict()

    def _register_routes(self) -> None:
        self.router.register("message/send", self.handle_message_send)
        self.router.register("message/stream", self.handle_message_stream)
        self.router.register("tasks/get", self.handle_tasks_get)
        self.router.register("tasks/list", self.handle_tasks_list)
        self.router.register("tasks/cancel", self.handle_tasks_cancel)
        self.router.register("tasks/resubscribe", self.handle_tasks_resubscribe)
        self.router.register("tasks/pushNotificationConfig/set", self.handle_push_set)
        self.router.register("tasks/pushNotificationConfig/get", self.handle_push_get)
        self.router.register("tasks/pushNotificationConfig/list", self.handle_push_list)
        self.router.register("tasks/pushNotificationConfig/delete", self.handle_push_delete)
        self.router.register("agent/authenticatedExtendedCard", self.handle_extended_card)

    def _publish_event(
        self,
        task_id: str,
        event: TaskStatusUpdateEvent | TaskArtifactUpdateEvent,
    ) -> SseFrame:
        """Encode one event once, remember it for in-process readers, and publish its frame.

        The memo maps `id(frame)` to `(frame, event)` and holds the frame, so the id is not reused
        while the entry lives. Single dict operations are atomic on every supported build; the cap
        and topic bookkeeping tolerate a concurrent publisher evicting one extra entry.
        """
        if self._wire_streams:
            self._publish_wire(task_id, event)
        frame = SseFrame(id=self.task_store.next_event_id(task_id), event=event.kind, data=encode_json_bytes(event))
        events = self._recent_events
        events[id(frame)] = (frame, event)
        if len(events) > _EVENT_MEMO_SIZE:
            with contextlib.suppress(KeyError):
                events.popitem(last=False)
        overflow = None if task_id in self._stream_topics else self._track_topic(task_id)
        self.stream_broker.publish(task_id, frame)
        if overflow is not None:
            self.stream_broker.close_session(overflow)
        return frame

    def _publish_wire(self, task_id: str, event: TaskStatusUpdateEvent | TaskArtifactUpdateEvent) -> None:
        """Encode ``event`` once per open wire version and publish it to every open hub stream of the task."""
        streams = self._wire_streams.get(task_id)
        hub = self._hub_broker
        if not streams or hub is None:
            return
        terminal = _ends_stream(event, stop_on_interrupt=False)
        pause = not terminal and _ends_stream(event, stop_on_interrupt=True)
        payloads: dict[str, bytes] = {}
        for stream_id, version in streams.items():
            payload = payloads.get(version)
            if payload is None:
                payload = payloads[version] = self._wire_encoders[version](event)
            if version == "0.3":
                hub.publish_event(stream_id, event.kind, payload, terminal=terminal, pause=pause)
            else:
                hub.publish_event(stream_id, "", payload, terminal=terminal, pause=pause, assign_id=False)

    def _track_topic(self, task_id: str) -> str | None:
        """Track a task's replay topic.

        Returns:
            The oldest tracked topic when tracking exceeds the store capacity, which happens only on a
            store that announces no evictions; the caller releases its replay buffer.
        """
        with self._events_lock:
            topics = self._stream_topics
            topics[task_id] = None
            if len(topics) <= self.task_store.max_tasks:
                return None
            oldest = next(iter(topics))
            del topics[oldest]
            return oldest

    def _decode_update(self, frame: SseFrame) -> A2ATaskUpdate:
        """Return the event a frame carries, from the in-process memo when this service published it."""
        entry = self._recent_events.get(id(frame))
        if entry is not None and entry[0] is frame:
            return entry[1]
        return cast(A2ATaskUpdate, decode_json(frame.data, type=A2ATaskUpdate))

    def _close_stream(self, task_id: str) -> None:
        """Release an evicted task's replay buffer and its hub topics."""
        with self._events_lock:
            self._stream_topics.pop(task_id, None)
            streams = self._wire_streams.pop(task_id, {})
            for stream_id in streams:
                self._wire_stream_tasks.pop(stream_id, None)
        self.stream_broker.close_session(task_id)
        hub = self._hub_broker
        if hub is not None:
            for stream_id in streams:
                hub.close_session(stream_id)

    def _dispatch_update(self, owner_id: str, event: A2ATaskUpdate) -> None:
        if self.config.enable_push_notifications:
            self.push_dispatcher.enqueue(event.task_id, event, owner_id=owner_id)

    def _parse_message(self, message_data: dict[str, Any]) -> Message:
        try:
            return msgspec.convert(message_data, Message)
        except Exception as exc:
            raise JSONRPCException(
                JSONRPCError(code=INVALID_PARAMS, message=f"Invalid Message payload: {exc}")
            ) from exc


def _scoped_owner(context: AgentContext | None, tenant: str) -> str:
    identity = context.identity if context is not None else None
    effective_tenant = tenant or (identity.tenant_id if identity is not None else "default")
    owner: tuple[str | None, ...]
    if identity is None or not identity.is_authenticated:
        owner = ("anonymous", effective_tenant)
    elif identity.user_id is not None:
        owner = ("authenticated", effective_tenant, "user_id", identity.user_id)
    elif identity.email is not None:
        owner = ("authenticated", effective_tenant, "email", identity.email)
    else:
        owner = ("authenticated", effective_tenant, "client_cert_subject", identity.client_cert_subject)
    return "a2a_" + base64.urlsafe_b64encode(encode_json_bytes(owner)).decode("ascii")


def _execution_context(
    context: AgentContext | None,
    tenant: str,
    options: A2ASendOptions,
    *,
    cancellation_token: CancellationToken | None = None,
) -> AgentContext:
    """Fork the caller context for one execution, sharing `cancellation_token` when one is given."""
    a2a = {"accepted_output_modes": options.accepted_output_modes, "request_metadata": options.metadata}
    if context is None:
        identity = CallerIdentity(tenant_id=tenant) if tenant else None
        return AgentContext(identity, cancellation_token=cancellation_token, metadata={"a2a": a2a})
    identity = msgspec.structs.replace(context.identity, tenant_id=tenant) if tenant else context.identity
    return type(context)(
        identity,
        session_id=context.session_id,
        turn_id=context.turn_id,
        cancellation_token=cancellation_token,
        progress_reporter=context.progress_reporter,
        trace_context=context.trace_context,
        metadata={**context.metadata, "a2a": a2a},
    )


def _public_push_config(config: PushNotificationConfig) -> PushNotificationConfig:
    authentication = config.authentication
    if authentication is not None:
        authentication = msgspec.structs.replace(authentication, credentials=None)
    return msgspec.structs.replace(config, token=None, authentication=authentication)


def _validate_history_length(history_length: int | None) -> None:
    if history_length is not None and history_length < 0:
        raise JSONRPCException(JSONRPCError(code=INVALID_PARAMS, message="History length cannot be negative"))


def _task_view(task: Task, history_length: int | None = None, *, include_artifacts: bool = True) -> Task:
    history = task.history if history_length is None else task.history[-history_length:] if history_length else ()
    return msgspec.structs.replace(
        task, history=history, artifacts=task.artifacts if include_artifacts else (), owner_id=None
    )


def _timestamp(value: str | None) -> datetime | None:
    if value is None:
        return None
    try:
        timestamp = datetime.fromisoformat(value)
    except ValueError:
        return None
    return timestamp if timestamp.tzinfo is not None else timestamp.replace(tzinfo=UTC)


def _task_order(task: Task) -> tuple[datetime, str]:
    return _timestamp(task.status.timestamp) or datetime.min.replace(tzinfo=UTC), task.task_id


def _task_page_token(scope: str, task: Task) -> str:
    timestamp, task_id = _task_order(task)
    data = encode_json_bytes([scope, timestamp.isoformat(), task_id])
    return base64.urlsafe_b64encode(data).decode("ascii").rstrip("=")


def _parse_task_page_token(token: str, scope: str) -> tuple[datetime, str]:
    try:
        decoded = decode_json(base64.b64decode(token + "=" * (-len(token) % 4), altchars=b"-_", validate=True))
        token_scope, timestamp, task_id = msgspec.convert(decoded, tuple[str, str, str])
        boundary = _timestamp(timestamp)
        if token_scope != scope or boundary is None or not task_id:
            msg = "Page token scope or boundary is invalid"
            raise ValueError(msg)
    except (ValueError, TypeError) as exc:
        raise JSONRPCException(JSONRPCError(code=INVALID_PARAMS, message="Invalid task page token")) from exc
    return boundary, task_id


def _status_frame(update: TaskStatusUpdateEvent) -> SseFrame:
    return SseFrame(event=update.kind, data=encode_json_bytes(update))


class _SettlementWake:
    """Settlement signal that interrupts one stream reader on the reader's event loop."""

    __slots__ = ("fired", "loop", "scope")

    def __init__(self, loop: asyncio.AbstractEventLoop) -> None:
        self.loop = loop
        self.fired = False
        self.scope: anyio.CancelScope | None = None

    def notify(self, task: Task) -> None:
        """Schedule the wake on the reader's loop; callable from any thread."""
        del task
        with contextlib.suppress(RuntimeError):
            self.loop.call_soon_threadsafe(self._fire)

    def _fire(self) -> None:
        self.fired = True
        if self.scope is not None:
            self.scope.cancel()


def _status_update(task: Task) -> TaskStatusUpdateEvent:
    return TaskStatusUpdateEvent(
        task_id=task.task_id,
        context_id=task.context_id,
        status=task.status,
        final=task.status.state in TERMINAL_A2A_STATES,
    )


class HubWireRequest:
    """Request from an SSE binding that the next task stream it opens also opens a hub stream.

    ``A2AHttpHandler`` sets one in ``_HUB_WIRE`` around a v1.0 streaming call; the
    service opens the hub stream before the task's next publish and records it here.
    """

    __slots__ = ("owner_id", "stream_id", "version")

    def __init__(self, version: str) -> None:
        self.version = version
        self.stream_id: str | None = None
        self.owner_id = ""

    def open_for(self, service: A2AService, owner_id: str) -> Callable[[str], None]:
        """Return the hook that opens this request's hub stream for a task id, once."""

        def open_stream(task_id: str) -> None:
            if self.stream_id is None:
                self.owner_id = owner_id
                self.stream_id = service.open_wire_stream(task_id, owner_id, self.version)

        return open_stream


_HUB_WIRE: ContextVar[HubWireRequest | None] = ContextVar("vertebra_a2a_hub_wire", default=None)


def _ends_stream(update: A2ATaskUpdate, *, stop_on_interrupt: bool) -> bool:
    return isinstance(update, TaskStatusUpdateEvent) and (
        update.final or (stop_on_interrupt and update.status.state in {"input-required", "auth-required"})
    )


def _serialize_struct(obj: Any) -> dict[str, Any]:
    """Serialize msgspec Struct to a standard Python dictionary."""
    return cast(dict[str, Any], decode_json(encode_json_bytes(obj)))
