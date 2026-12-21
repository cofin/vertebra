"""Stateless subscriptions/listen, authorization, and list-changed emitter mixin for ``MCPCore``."""

import asyncio
import contextlib
import secrets
from collections.abc import Mapping, Sequence
from typing import TYPE_CHECKING, Any

import msgspec

from vertebra.agent.core.awaitables import maybe_await
from vertebra.agent.core.context import AgentContext
from vertebra.agent.core.jsonrpc import INVALID_PARAMS, INVALID_REQUEST, JSONRPCError, JSONRPCException, callable_shape
from vertebra.agent.core.sse import StreamLimitExceededError
from vertebra.agent.mcp._core.base import (
    PERMISSION_DENIED,
    SUBSCRIPTION_ID_META,
    TASKS_EXTENSION,
    CoreBase,
    logger,
)
from vertebra.agent.mcp.models import MCP_PROTOCOL_VERSION, SESSION_CAPACITY_EXHAUSTED, MCPHttpResponse
from vertebra.agent.mcp.registry import RegistryChangeKind
from vertebra.agent.mcp.tasks import TaskLookupError, TaskRecord
from vertebra.typing import VertebraError

if TYPE_CHECKING:
    from vertebra.agent.mcp.events import BoundEventSubscription
    from vertebra.agent.mcp.models import NegotiatedProtocol

__all__ = ("EventPushRegistration", "ListenRegistration", "SubscriptionHandlers")


class SubscriptionHandlers(CoreBase):
    """Stateless subscription listen streams, authorization, and list-changed emitters for ``MCPCore``."""

    def notify_task_updated(self, task: TaskRecord) -> int:
        """Push ``notifications/tasks/status`` to stateless listen streams subscribed to ``task.task_id``."""
        with self._listen_registrations_lock:
            registrations = tuple(self._listen_registrations.values())
        if not registrations:
            return 0
        delivered = 0
        for reg in registrations:
            if task.task_id not in reg.task_ids or reg.owner_id != task.owner_id:
                continue
            payload = {
                "jsonrpc": "2.0",
                "method": "notifications/tasks/status",
                "params": {
                    "taskId": task.task_id,
                    "status": task.status,
                    "statusMessage": task.status_message,
                    "isTerminal": task.is_terminal,
                    "_meta": {SUBSCRIPTION_ID_META: reg.subscription_id},
                },
            }
            if self.stream_broker.publish(reg.stream_id, self._make_sse_frame(payload, stateless=True)):
                delivered += 1
        return delivered

    def _is_family_enabled(self, kind: RegistryChangeKind) -> bool:
        if kind == "tools":
            return self.config.tools_enabled
        if kind == "resources":
            return self.config.resources_enabled
        return self.config.prompts_enabled

    def _emit_list_changed(self, method: str, *, kind: RegistryChangeKind | None = None) -> None:
        session_targets = self._open_session_stream_ids()
        if session_targets:
            self.stream_broker.broadcast(
                self._make_sse_frame({"jsonrpc": "2.0", "method": method}), sorted(session_targets)
            )
        if kind is not None:
            with self._listen_registrations_lock:
                registrations = tuple(self._listen_registrations.values())
            for reg in registrations:
                if kind in reg.list_changed_kinds:
                    stamped = self._make_sse_frame(
                        {
                            "jsonrpc": "2.0",
                            "method": method,
                            "params": {"_meta": {SUBSCRIPTION_ID_META: reg.subscription_id}},
                        },
                        stateless=True,
                    )
                    self.stream_broker.publish(reg.stream_id, stamped)

    def _on_registry_changed(self, kind: RegistryChangeKind) -> None:
        self._pages.clear()
        if kind == "tools":
            self._parameter_headers.clear()
        elif kind == "resources":
            self._apps_binding = self.registry.apps_binding(self.config.ui_mime_types)
        if not self._is_family_enabled(kind):
            return
        self._emit_list_changed(f"notifications/{kind}/list_changed", kind=kind)

    def _on_skills_changed(self) -> None:
        self._pages.clear()
        if not self.config.skills_enabled or self.skill_catalog is None:
            return
        if self._skills_binding is not None and self._skills_binding.has_authorization:
            return
        if self.skill_catalog.list_changed:
            self._emit_list_changed("notifications/skills/list_changed")
        if self.config.resources_enabled:
            self._emit_list_changed("notifications/resources/list_changed", kind="resources")
        if self.config.prompts_enabled and self.skill_catalog.expose_as_prompts:
            self._emit_list_changed("notifications/prompts/list_changed", kind="prompts")

    def _on_task_status_changed(self, task: TaskRecord) -> None:
        self.notify_task_updated(task)

    async def _authorize_subscription(self, uri: str, context: AgentContext) -> None:
        if not uri:
            raise JSONRPCException(
                JSONRPCError(code=PERMISSION_DENIED, message="Subscription denied for invalid resource URI")
            )
        if uri.startswith("skill://"):
            binding = self._skills_binding
            stateless = context.metadata.get("mcp_stateless_mode") is True
            if stateless or (binding is not None and binding.has_authorization):
                allowed = binding is not None and (
                    await binding.can_read_resource(uri, context)
                    if stateless
                    else await binding.can_read_slug_resource(uri, context)
                )
                if not allowed:
                    raise JSONRPCException(
                        JSONRPCError(code=PERMISSION_DENIED, message="Skill resource is unavailable")
                    )
        authorizer = self.config.subscription_authorizer
        if authorizer is None:
            return
        shape = self._subscription_authorizer_shape
        try:
            if shape is None:
                shape = callable_shape(authorizer)
            positional = shape.positional
            if shape.has_varargs or len(positional) >= 2:
                if positional and positional[0] in ("ctx", "context"):
                    outcome = authorizer(context, uri)
                else:
                    outcome = authorizer(uri, context)
            elif len(positional) == 1:
                outcome = authorizer(uri)
            else:
                outcome = authorizer()
            outcome = await maybe_await(outcome)
        except Exception as exc:
            logger.exception("Subscription authorizer failed for resource '%s'", uri)
            raise JSONRPCException(
                JSONRPCError(
                    code=PERMISSION_DENIED,
                    message=f"Subscription unauthorized for resource '{uri}'",
                    data={"uri": uri},
                )
            ) from exc
        if not bool(outcome):
            raise JSONRPCException(
                JSONRPCError(
                    code=PERMISSION_DENIED,
                    message=f"Subscription denied for resource '{uri}'",
                    data={"uri": uri},
                )
            )

    async def _handle_subscriptions_listen(
        self,
        *,
        params: Mapping[str, Any],
        context: AgentContext,
        frame_id: str | int | None,
    ) -> MCPHttpResponse:
        notifications = params.get("notifications")
        if not isinstance(notifications, Mapping):
            return self._jsonrpc_http_error(
                status=200,
                code=INVALID_PARAMS,
                message="Missing subscriptions/listen notifications filter",
                req_id=frame_id,
            )
        max_subs = self.config.max_subscriptions_per_session
        task_ids = notifications.get("taskIds")
        if task_ids is not None and (
            not isinstance(task_ids, list) or any(not isinstance(task_id, str) or not task_id for task_id in task_ids)
        ):
            return self._jsonrpc_http_error(
                status=200, code=INVALID_PARAMS, message="taskIds must be a list of task identifiers", req_id=frame_id
            )
        if task_ids is not None and len(task_ids) > max_subs:
            return self._jsonrpc_http_error(
                status=400,
                code=INVALID_PARAMS,
                message=f"taskIds exceeds max_subscriptions_per_session ({max_subs})",
                req_id=frame_id,
            )
        validated_task_ids: list[str] = []
        task_binding = self._bindings.binding_for_method("tasks/get", MCP_PROTOCOL_VERSION)
        if task_ids:
            if task_binding is not None and not task_binding.accepts(
                MCP_PROTOCOL_VERSION, self._client_capabilities(context)
            ):
                return self._jsonrpc_http_error(
                    status=400,
                    code=-32021,
                    message="Missing required client capability",
                    req_id=frame_id,
                    data={"requiredCapabilities": {"extensions": {TASKS_EXTENSION: {}}}},
                )
            caller_owner = self.caller_owner(context)
            for task_id in dict.fromkeys(task_ids):
                try:
                    await self.task_store.get(task_id, caller_owner)
                except TaskLookupError:
                    return self._jsonrpc_http_error(
                        status=400,
                        code=INVALID_PARAMS,
                        message="Task not found",
                        req_id=frame_id,
                    )
                validated_task_ids.append(task_id)
        if any(key in notifications and not isinstance(notifications[key], bool) for key in _LISTEN_FILTERS):
            return self._jsonrpc_http_error(
                status=200, code=INVALID_PARAMS, message="Invalid list change notification filter", req_id=frame_id
            )
        raw_resource_uris = notifications.get("resourceUris")
        if raw_resource_uris is not None:
            if not isinstance(raw_resource_uris, list) or any(
                not isinstance(uri, str) or not uri for uri in raw_resource_uris
            ):
                return self._jsonrpc_http_error(
                    status=400,
                    code=INVALID_PARAMS,
                    message="resourceUris must be a list of URI strings",
                    req_id=frame_id,
                )
            if len(raw_resource_uris) > max_subs:
                return self._jsonrpc_http_error(
                    status=400,
                    code=INVALID_PARAMS,
                    message=f"resourceUris exceeds max_subscriptions_per_session ({max_subs})",
                    req_id=frame_id,
                )
        raw_uris = notifications.get("resourceSubscriptions", [])
        if not isinstance(raw_uris, list) or any(not isinstance(uri, str) or not uri for uri in raw_uris):
            return self._jsonrpc_http_error(
                status=200,
                code=INVALID_PARAMS,
                message="resourceSubscriptions must be a list of URI strings",
                req_id=frame_id,
            )
        if len(raw_uris) > max_subs:
            return self._jsonrpc_http_error(
                status=400,
                code=INVALID_PARAMS,
                message=f"resourceSubscriptions exceeds max_subscriptions_per_session ({max_subs})",
                req_id=frame_id,
            )
        try:
            scopes = self._catalog_scopes(params, context)
        except JSONRPCException as exc:
            return self._jsonrpc_http_error(
                status=400 if exc.error.code == -32021 else 200,
                code=exc.error.code,
                message=exc.error.message,
                data=exc.error.data,
                req_id=frame_id,
            )

        acknowledged: dict[str, Any] = {}
        for key, kind in _LISTEN_FILTERS.items():
            if notifications.get(key) and self._is_family_enabled(kind):
                acknowledged[key] = True
        subscribed_task_ids: list[str] = []
        if validated_task_ids and task_binding is None:
            subscribed_task_ids = validated_task_ids
            acknowledged["taskIds"] = subscribed_task_ids
        resource_uris: list[str] = []
        explicit_resource_uris: list[str] = []
        if self.config.resources_enabled and self.config.resource_subscriptions:
            for uri in dict.fromkeys(raw_uris):
                if any(uri not in scope.resources for scope in scopes):
                    continue
                if not uri.startswith("skill://") and not self._is_resolvable_resource_uri(uri):
                    continue
                try:
                    await self._authorize_subscription(uri, context)
                except JSONRPCException:
                    continue
                if len(resource_uris) >= max_subs:
                    break
                resource_uris.append(uri)
            if resource_uris:
                acknowledged["resourceSubscriptions"] = resource_uris
            if raw_resource_uris is not None:
                seen_uris = set(resource_uris)
                for uri in dict.fromkeys(raw_resource_uris):
                    if any(uri not in scope.resources for scope in scopes):
                        continue
                    if not uri.startswith("skill://") and not self._is_resolvable_resource_uri(uri):
                        continue
                    try:
                        await self._authorize_subscription(uri, context)
                    except JSONRPCException:
                        continue
                    if len(seen_uris) >= max_subs and uri not in seen_uris:
                        break
                    seen_uris.add(uri)
                    explicit_resource_uris.append(uri)
                if explicit_resource_uris:
                    acknowledged["resourceUris"] = explicit_resource_uris

        stream_id = f"listen-{secrets.token_hex(12)}"
        owner_id = self.caller_owner(context)
        raw_event_subs = notifications.get("eventSubscriptions")
        event_sub_regs: list[EventPushRegistration] = []
        if raw_event_subs is not None:
            if not isinstance(raw_event_subs, list) or any(
                not isinstance(sub_id, str) or not sub_id for sub_id in raw_event_subs
            ):
                return self._jsonrpc_http_error(
                    status=400,
                    code=INVALID_PARAMS,
                    message="eventSubscriptions must be a list of subscription identifiers",
                    req_id=frame_id,
                )
            if len(raw_event_subs) > max_subs:
                return self._jsonrpc_http_error(
                    status=400,
                    code=INVALID_PARAMS,
                    message=f"eventSubscriptions exceeds max_subscriptions_per_session ({max_subs})",
                    req_id=frame_id,
                )
            with self._event_subscriptions_lock:
                for sub_id in dict.fromkeys(raw_event_subs):
                    reg = self._event_subscriptions.get(sub_id)
                    if reg is None or reg.owner_id != owner_id or reg.stream_id is not None or reg.closed:
                        for claimed in event_sub_regs:
                            if claimed.stream_id == stream_id:
                                claimed.stream_id = None
                        return self._jsonrpc_http_error(
                            status=400,
                            code=INVALID_PARAMS,
                            message="Unknown or unavailable event subscription",
                            req_id=frame_id,
                        )
                    reg.stream_id = stream_id
                    event_sub_regs.append(reg)
            if event_sub_regs:
                acknowledged["eventSubscriptions"] = [reg.subscription_id for reg in event_sub_regs]

        try:
            first = self._make_sse_frame(
                {
                    "jsonrpc": "2.0",
                    "method": "notifications/subscriptions/acknowledged",
                    "params": {"_meta": {SUBSCRIPTION_ID_META: frame_id}, "notifications": acknowledged},
                },
                stateless=True,
            )
            stream = self.stream_broker.attach(
                stream_id,
                owner_id=owner_id,
                prelude=(first,),
                heartbeat_seconds=self.config.sse_heartbeat_seconds,
                max_streams_per_owner=self.config.max_streams_per_owner,
                rejection=self._stream_capacity_rejection(frame_id),
                on_detach=self._end_listen,
                evict_on_detach=True,
            )
        except StreamLimitExceededError as exc:
            self._release_event_stream_claims(event_sub_regs, stream_id)
            return self._jsonrpc_http_error(
                status=503, code=SESSION_CAPACITY_EXHAUSTED, message=str(exc), req_id=frame_id
            )
        except BaseException:
            self._release_event_stream_claims(event_sub_regs, stream_id)
            raise
        if event_sub_regs:
            with self._event_subscriptions_lock:
                still_active = all(
                    self._event_subscriptions.get(reg.subscription_id) is reg
                    and not reg.closed
                    and reg.stream_id == stream_id
                    for reg in event_sub_regs
                )
                if still_active:
                    for reg in event_sub_regs:
                        reg.sse_meta_id = frame_id if frame_id is not None else reg.subscription_id
                        reg.stateless = True
                        reg.terminate_on_stream = False
                else:
                    for reg in event_sub_regs:
                        if reg.stream_id == stream_id:
                            reg.stream_id = None
            if not still_active:
                await self._discard_attached_stream(stream_id, stream)
                return self._jsonrpc_http_error(
                    status=400,
                    code=INVALID_PARAMS,
                    message="Unknown or unavailable event subscription",
                    req_id=frame_id,
                )
        listen_reg = ListenRegistration(
            subscription_id=frame_id,
            stream_id=stream_id,
            resource_uris=frozenset((*resource_uris, *explicit_resource_uris)),
            task_ids=frozenset(subscribed_task_ids),
            list_changed_kinds=frozenset(kind for key, kind in _LISTEN_FILTERS.items() if key in acknowledged),
            event_subscription_ids=tuple(reg.subscription_id for reg in event_sub_regs),
            owner_id=owner_id,
            context=context,
        )
        with self._listen_registrations_lock:
            self._listen_registrations[stream_id] = listen_reg
        for reg in event_sub_regs:
            self._start_event_pump(reg, stream_id)
        return MCPHttpResponse(
            status=200,
            headers={
                "Content-Type": "text/event-stream",
                "Cache-Control": "no-cache",
                "MCP-Protocol-Version": MCP_PROTOCOL_VERSION,
            },
            stream=stream,
        )

    def _end_listen(self, stream_id: str) -> None:
        """Drop a subscriptions/listen registration once its stream ends."""
        with self._listen_registrations_lock:
            listen_reg = self._listen_registrations.pop(stream_id, None)
        if listen_reg is not None:
            removed: list[EventPushRegistration] = []
            with self._event_subscriptions_lock:
                for sub_id in listen_reg.event_subscription_ids:
                    event_reg = self._event_subscriptions.pop(sub_id, None)
                    if event_reg is not None:
                        event_reg.closed = True
                        if event_reg.stream_id is not None and event_reg.terminate_on_stream:
                            self._event_stream_index.pop(event_reg.stream_id, None)
                        removed.append(event_reg)
            for event_reg in removed:
                self._stop_event_registration_sync(event_reg)
            self.stream_broker.close_session(stream_id)

    async def _handle_events_subscribe(
        self,
        params: Mapping[str, Any],
        context: AgentContext,
    ) -> dict[str, Any]:
        """Authorize and open an MCP Events push subscription, pumping to any active session stream."""
        if self._events_binding is None:
            raise JSONRPCException(JSONRPCError(code=INVALID_REQUEST, message="Events extension is not configured"))
        owner_id = self.caller_owner(context)
        stateless = bool(context.metadata.get("mcp_stateless_mode"))
        raw_sid = None if stateless else (context.metadata.get("mcp_session_id") or context.session_id)
        session_id = raw_sid if isinstance(raw_sid, str) and raw_sid else None
        cap_key = self._reserve_event_subscription_slot(owner_id, session_id)
        try:
            bound_sub = await self._events_binding.subscribe_events_from_params(params, context)
        except BaseException:
            self._release_event_subscription_slot(cap_key)
            raise
        reg = EventPushRegistration(
            subscription=bound_sub,
            owner_id=owner_id,
            session_id=session_id,
            stream_id=session_id,
            sse_meta_id=bound_sub.subscription_id,
            stateless=stateless,
            terminate_on_stream=False,
        )
        self._commit_event_subscription(cap_key, reg)
        if session_id is not None:
            self._start_event_pump(reg, session_id)
        return {
            "resultType": "complete",
            "subscriptionId": bound_sub.subscription_id,
            "delivery": "push",
            "cursor": bound_sub.cursor,
            "truncated": bound_sub.truncated,
        }

    async def _handle_events_unsubscribe(
        self,
        params: Mapping[str, Any],
        context: AgentContext,
    ) -> dict[str, Any]:
        """Stop an active MCP Events push subscription and emit a termination notice."""
        subscription_id = params.get("subscriptionId")
        if not isinstance(subscription_id, str) or not subscription_id:
            raise JSONRPCException(JSONRPCError(code=INVALID_PARAMS, message="A subscriptionId is required"))
        owner_id = self.caller_owner(context)
        stateless = bool(context.metadata.get("mcp_stateless_mode"))
        raw_sid = None if stateless else (context.metadata.get("mcp_session_id") or context.session_id)
        session_id = raw_sid if isinstance(raw_sid, str) and raw_sid else None
        with self._event_subscriptions_lock:
            reg = self._event_subscriptions.get(subscription_id)
            if reg is None or reg.owner_id != owner_id or (reg.session_id is not None and reg.session_id != session_id):
                raise JSONRPCException(JSONRPCError(code=INVALID_PARAMS, message="Unknown event subscription"))
            self._event_subscriptions.pop(subscription_id, None)
            if reg.stream_id is not None and reg.terminate_on_stream:
                self._event_stream_index.pop(reg.stream_id, None)
            reg.closed = True
        await reg.subscription.aclose()
        if reg.pump_task is not None and not reg.pump_task.done():
            reg.pump_task.cancel()
        self._emit_event_terminated(reg, reason="unsubscribed", terminal=reg.terminate_on_stream)
        return {"resultType": "complete", "subscriptionId": subscription_id, "unsubscribed": True}

    async def _handle_events_stream_rpc(
        self,
        params: Mapping[str, Any],
        context: AgentContext,
    ) -> dict[str, Any]:
        """Reject non-SSE calls to ``events/stream``."""
        del params, context
        raise JSONRPCException(
            JSONRPCError(code=INVALID_REQUEST, message="events/stream requires an SSE stream transport")
        )

    async def _handle_events_stream(
        self,
        *,
        params: Mapping[str, Any],
        context: AgentContext,
        frame_id: str | int | None,
        negotiated: "NegotiatedProtocol",
    ) -> MCPHttpResponse:
        """Open an HTTP SSE stream delivering replayed and live ``notifications/events/event`` frames."""
        if self._events_binding is None:
            return self._jsonrpc_http_error(
                status=200,
                code=INVALID_REQUEST,
                message="Events extension is not configured",
                req_id=frame_id,
            )
        owner_id = self.caller_owner(context)
        raw_sid = None if negotiated.stateless else (context.metadata.get("mcp_session_id") or context.session_id)
        session_id = raw_sid if isinstance(raw_sid, str) and raw_sid else None
        stream_id = f"evstream-{secrets.token_hex(12)}"
        existing_sub_id = params.get("subscriptionId")
        created_here = False
        reserved_cap_key: tuple[str | None, str | None] | None = None
        if existing_sub_id is not None and "name" not in params:
            if not isinstance(existing_sub_id, str) or not existing_sub_id:
                return self._jsonrpc_http_error(
                    status=200,
                    code=INVALID_PARAMS,
                    message="subscriptionId must be a non-empty string",
                    req_id=frame_id,
                )
            with self._event_subscriptions_lock:
                existing = self._event_subscriptions.get(existing_sub_id)
                if (
                    existing is None
                    or existing.owner_id != owner_id
                    or (existing.session_id is not None and existing.session_id != session_id)
                    or existing.stream_id is not None
                    or existing.closed
                ):
                    return self._jsonrpc_http_error(
                        status=200,
                        code=INVALID_PARAMS,
                        message="Unknown or unavailable event subscription",
                        req_id=frame_id,
                    )
                existing.stream_id = stream_id
                reg = existing
        else:
            try:
                reserved_cap_key = self._reserve_event_subscription_slot(owner_id, session_id)
                bound_sub = await self._events_binding.subscribe_events_from_params(params, context)
            except JSONRPCException as exc:
                if reserved_cap_key is not None:
                    self._release_event_subscription_slot(reserved_cap_key)
                return self._jsonrpc_http_error(
                    status=200,
                    code=exc.error.code,
                    message=exc.error.message,
                    data=exc.error.data,
                    req_id=frame_id,
                )
            except BaseException:
                if reserved_cap_key is not None:
                    self._release_event_subscription_slot(reserved_cap_key)
                raise
            reg = EventPushRegistration(
                subscription=bound_sub,
                owner_id=owner_id,
                session_id=session_id,
                stream_id=None,
                sse_meta_id=frame_id,
                stateless=negotiated.stateless,
                terminate_on_stream=True,
            )
            created_here = True

        topic_opened = False
        try:
            self.stream_broker.open_topic(stream_id, owner_id=owner_id)
            topic_opened = True
            stream = self.stream_broker.attach(
                stream_id,
                owner_id=owner_id,
                replay="retained",
                heartbeat_seconds=self.config.sse_heartbeat_seconds,
                max_streams_per_owner=self.config.max_streams_per_owner,
                rejection=self._stream_capacity_rejection(frame_id),
                on_detach=self._end_event_stream,
                evict_on_detach=True,
            )
        except StreamLimitExceededError as exc:
            if topic_opened:
                self.stream_broker.close_session(stream_id)
            if reserved_cap_key is not None:
                self._release_event_subscription_slot(reserved_cap_key)
            if created_here:
                await reg.subscription.aclose()
            else:
                self._release_event_stream_claims((reg,), stream_id)
            return self._jsonrpc_http_error(
                status=503, code=SESSION_CAPACITY_EXHAUSTED, message=str(exc), req_id=frame_id
            )
        except BaseException:
            if topic_opened:
                self.stream_broker.close_session(stream_id)
            if reserved_cap_key is not None:
                self._release_event_subscription_slot(reserved_cap_key)
            if created_here:
                await reg.subscription.aclose()
            else:
                self._release_event_stream_claims((reg,), stream_id)
            raise

        if reserved_cap_key is not None:
            reg.stream_id = stream_id
            reg.sse_meta_id = frame_id if frame_id is not None else reg.subscription_id
            reg.stateless = negotiated.stateless
            reg.terminate_on_stream = True
            self._commit_event_subscription(reserved_cap_key, reg, stream_id=stream_id)
        else:
            with self._event_subscriptions_lock:
                still_active = (
                    self._event_subscriptions.get(reg.subscription_id) is reg
                    and not reg.closed
                    and reg.stream_id == stream_id
                )
                if still_active:
                    reg.sse_meta_id = frame_id if frame_id is not None else reg.subscription_id
                    reg.stateless = negotiated.stateless
                    reg.terminate_on_stream = True
                    self._event_stream_index[stream_id] = reg.subscription_id
                elif reg.stream_id == stream_id:
                    reg.stream_id = None
            if not still_active:
                await self._discard_attached_stream(stream_id, stream)
                return self._jsonrpc_http_error(
                    status=200,
                    code=INVALID_PARAMS,
                    message="Unknown or unavailable event subscription",
                    req_id=frame_id,
                )
        self._start_event_pump(reg, stream_id)

        sse_headers: dict[str, str] = {
            "Content-Type": "text/event-stream",
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "MCP-Protocol-Version": negotiated.version,
        }
        if not negotiated.stateless and session_id is not None:
            sse_headers["Mcp-Session-Id"] = session_id
        return MCPHttpResponse(status=200, headers=sse_headers, body=b"", stream=stream)

    def _reserve_event_subscription_slot(
        self,
        owner_id: str | None,
        session_id: str | None,
    ) -> tuple[str | None, str | None]:
        max_subs = self.config.max_subscriptions_per_session
        cap_key = (owner_id, session_id)
        with self._event_subscriptions_lock:
            active = sum(
                1
                for reg in self._event_subscriptions.values()
                if not reg.closed and reg.owner_id == owner_id and reg.session_id == session_id
            )
            pending = self._pending_event_subscriptions.get(cap_key, 0)
            if active + pending >= max_subs:
                raise JSONRPCException(
                    JSONRPCError(
                        code=INVALID_PARAMS,
                        message=f"Event subscriptions exceed max_subscriptions_per_session ({max_subs})",
                    )
                )
            self._pending_event_subscriptions[cap_key] = pending + 1
        return cap_key

    def _release_event_subscription_slot(self, cap_key: tuple[str | None, str | None]) -> None:
        with self._event_subscriptions_lock:
            remaining = self._pending_event_subscriptions.get(cap_key, 0) - 1
            if remaining > 0:
                self._pending_event_subscriptions[cap_key] = remaining
            else:
                self._pending_event_subscriptions.pop(cap_key, None)

    def _commit_event_subscription(
        self,
        cap_key: tuple[str | None, str | None],
        reg: "EventPushRegistration",
        *,
        stream_id: str | None = None,
    ) -> None:
        with self._event_subscriptions_lock:
            self._event_subscriptions[reg.subscription_id] = reg
            if stream_id is not None:
                self._event_stream_index[stream_id] = reg.subscription_id
            remaining = self._pending_event_subscriptions.get(cap_key, 0) - 1
            if remaining > 0:
                self._pending_event_subscriptions[cap_key] = remaining
            else:
                self._pending_event_subscriptions.pop(cap_key, None)

    def _release_event_stream_claims(
        self,
        regs: "Sequence[EventPushRegistration]",
        stream_id: str,
    ) -> None:
        if not regs:
            return
        with self._event_subscriptions_lock:
            for reg in regs:
                if reg.stream_id == stream_id:
                    reg.stream_id = None

    async def _discard_attached_stream(self, stream_id: str, stream: Any) -> None:
        aclose = getattr(stream, "aclose", None)
        if callable(aclose):
            await maybe_await(aclose())
        self.stream_broker.close_session(stream_id)

    def _start_event_pump(self, reg: "EventPushRegistration", stream_id: str) -> None:
        task = asyncio.create_task(self._pump_event_subscription(reg))
        with self._event_subscriptions_lock:
            active = (
                self._event_subscriptions.get(reg.subscription_id) is reg
                and not reg.closed
                and reg.stream_id == stream_id
            )
            if active:
                reg.pump_task = task
        if not active and not task.done():
            task.cancel()

    async def _pump_event_subscription(self, reg: "EventPushRegistration") -> None:
        try:
            async for notification in reg.subscription:
                if reg.closed:
                    break
                stream_id = reg.stream_id
                if not stream_id:
                    break
                payload = {
                    "jsonrpc": "2.0",
                    "method": "notifications/events/event",
                    "params": {
                        **notification.to_dict(),
                        "_meta": {SUBSCRIPTION_ID_META: reg.sse_meta_id},
                    },
                }
                frame = self._make_sse_frame(payload, stateless=reg.stateless)
                self.stream_broker.publish(stream_id, frame)
        except asyncio.CancelledError:
            raise
        except JSONRPCException as exc:
            self._emit_event_terminated(
                reg,
                reason="terminated",
                error=exc.error.to_dict(),
                terminal=reg.terminate_on_stream,
            )
        except (VertebraError, RuntimeError, ValueError, TypeError, LookupError, OSError):
            logger.exception("Event push pump failed for subscription %s", reg.subscription_id)
            self._emit_event_terminated(
                reg,
                reason="error",
                error={"code": -32603, "message": "Event stream failed"},
                terminal=reg.terminate_on_stream,
            )
        finally:
            with self._event_subscriptions_lock:
                reg.closed = True
                if self._event_subscriptions.get(reg.subscription_id) is reg:
                    self._event_subscriptions.pop(reg.subscription_id, None)
                if reg.stream_id is not None and self._event_stream_index.get(reg.stream_id) == reg.subscription_id:
                    self._event_stream_index.pop(reg.stream_id, None)
            await reg.subscription.aclose()

    def _emit_event_terminated(
        self,
        reg: "EventPushRegistration",
        *,
        reason: str,
        error: dict[str, Any] | None = None,
        terminal: bool = False,
    ) -> None:
        stream_id = reg.stream_id
        if not stream_id:
            return
        params: dict[str, Any] = {
            "subscriptionId": reg.subscription_id,
            "reason": reason,
            "_meta": {SUBSCRIPTION_ID_META: reg.sse_meta_id},
        }
        if error is not None:
            params["error"] = error
        frame = self._make_sse_frame(
            {"jsonrpc": "2.0", "method": "notifications/events/terminated", "params": params},
            stateless=reg.stateless,
        )
        self.stream_broker.publish(stream_id, frame, terminal=terminal)

    @staticmethod
    def _stop_event_registration_sync(reg: "EventPushRegistration") -> None:
        reg.closed = True
        reg.subscription.close_sync()
        if reg.pump_task is not None and not reg.pump_task.done():
            reg.pump_task.cancel()

    def _end_event_stream(self, stream_id: str) -> None:
        """Clean up the event subscription when its SSE stream detaches."""
        with self._event_subscriptions_lock:
            sub_id = self._event_stream_index.pop(stream_id, None)
            reg = self._event_subscriptions.pop(sub_id, None) if sub_id is not None else None
            if reg is not None:
                reg.closed = True
        if reg is not None:
            self._stop_event_registration_sync(reg)
        self.stream_broker.close_session(stream_id)

    def _cleanup_session_event_subscriptions(self, session_id: str) -> None:
        """Close all event push subscriptions bound to ``session_id``."""
        removed: list[EventPushRegistration] = []
        with self._event_subscriptions_lock:
            for sub_id, reg in tuple(self._event_subscriptions.items()):
                if reg.session_id == session_id:
                    self._event_subscriptions.pop(sub_id, None)
                    reg.closed = True
                    if reg.stream_id is not None and reg.terminate_on_stream:
                        self._event_stream_index.pop(reg.stream_id, None)
                    removed.append(reg)
        for reg in removed:
            if reg.stream_id is not None and reg.terminate_on_stream:
                self.stream_broker.close_session(reg.stream_id)
            self._stop_event_registration_sync(reg)

    async def _close_all_event_subscriptions(self) -> None:
        """Terminate and release every active event push subscription on shutdown."""
        with self._event_subscriptions_lock:
            removed = list(self._event_subscriptions.values())
            for reg in removed:
                reg.closed = True
            self._event_subscriptions.clear()
            self._event_stream_index.clear()
        for reg in removed:
            if reg.stream_id is not None and reg.terminate_on_stream:
                self._emit_event_terminated(reg, reason="server_closing", terminal=True)
            reg.closed = True
            if reg.pump_task is not None and not reg.pump_task.done():
                reg.pump_task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await reg.pump_task
            await reg.subscription.aclose()
            if reg.stream_id is not None and reg.terminate_on_stream:
                self.stream_broker.close_session(reg.stream_id)


class EventPushRegistration:
    """Active MCP Events push subscription bound to an SSE stream or session."""

    __slots__ = (
        "closed",
        "owner_id",
        "pump_task",
        "session_id",
        "sse_meta_id",
        "stateless",
        "stream_id",
        "subscription",
        "subscription_id",
        "terminate_on_stream",
    )

    def __init__(
        self,
        *,
        subscription: "BoundEventSubscription",
        owner_id: str | None,
        session_id: str | None,
        stream_id: str | None,
        sse_meta_id: str | int | None,
        stateless: bool,
        terminate_on_stream: bool,
    ) -> None:
        self.subscription_id = subscription.subscription_id
        self.subscription = subscription
        self.owner_id = owner_id
        self.session_id = session_id
        self.stream_id = stream_id
        self.sse_meta_id: str | int = sse_meta_id if sse_meta_id is not None else subscription.subscription_id
        self.stateless = stateless
        self.terminate_on_stream = terminate_on_stream
        self.pump_task: asyncio.Task[None] | None = None
        self.closed = False


class ListenRegistration(msgspec.Struct, frozen=True, kw_only=True):
    """Active 2026-07-28 stateless subscriptions/listen SSE registration."""

    subscription_id: str | int | None
    stream_id: str
    resource_uris: frozenset[str]
    list_changed_kinds: frozenset[RegistryChangeKind]
    context: AgentContext
    task_ids: frozenset[str] = frozenset()
    event_subscription_ids: tuple[str, ...] = ()
    owner_id: str | None = None


_LISTEN_FILTERS: dict[str, RegistryChangeKind] = {
    "toolsListChanged": "tools",
    "resourcesListChanged": "resources",
    "promptsListChanged": "prompts",
}
