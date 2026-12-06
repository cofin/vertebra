"""Stateless subscriptions/listen, authorization, and list-changed emitter mixin for ``MCPCore``."""

from __future__ import annotations

import secrets
from collections.abc import Mapping
from typing import Any

import msgspec

from vertebra.agent.core._async import maybe_await
from vertebra.agent.core.context import AgentContext
from vertebra.agent.core.jsonrpc import INVALID_PARAMS, JSONRPCError, JSONRPCException, callable_shape
from vertebra.agent.core.sse import StreamLimitExceededError
from vertebra.agent.mcp._core.base import (
    _SUBSCRIPTION_ID_META,
    _TASKS_EXTENSION,
    PERMISSION_DENIED,
    CoreBase,
    logger,
)
from vertebra.agent.mcp.models import MCP_PROTOCOL_VERSION, SESSION_CAPACITY_EXHAUSTED, MCPHttpResponse
from vertebra.agent.mcp.registry import RegistryChangeKind
from vertebra.agent.mcp.tasks import TaskLookupError

__all__ = ("SubscriptionHandlers", "_ListenRegistration")


class SubscriptionHandlers(CoreBase):
    """Stateless subscription listen streams, authorization, and list-changed emitters for ``MCPCore``."""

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
            for reg in list(self._listen_registrations.values()):
                if kind in reg.list_changed_kinds:
                    stamped = self._make_sse_frame(
                        {
                            "jsonrpc": "2.0",
                            "method": method,
                            "params": {"_meta": {_SUBSCRIPTION_ID_META: reg.subscription_id}},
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

    async def _authorize_subscription(self, uri: str, context: AgentContext) -> None:
        if not isinstance(uri, str) or not uri:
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
        if task_ids:
            task_binding = self._bindings.binding_for_method("tasks/get", MCP_PROTOCOL_VERSION)
            if task_binding is not None and not task_binding.accepts(
                MCP_PROTOCOL_VERSION, self._client_capabilities(context)
            ):
                return self._jsonrpc_http_error(
                    status=400,
                    code=-32021,
                    message="Missing required client capability",
                    req_id=frame_id,
                    data={"requiredCapabilities": {"extensions": {_TASKS_EXTENSION: {}}}},
                )
            caller_owner = self.caller_owner(context)
            for task_id in task_ids:
                try:
                    await self.task_store.get(task_id, caller_owner)
                except TaskLookupError:
                    return self._jsonrpc_http_error(
                        status=400,
                        code=INVALID_PARAMS,
                        message="Task not found",
                        req_id=frame_id,
                    )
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
        resource_uris: list[str] = []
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
                if len(resource_uris) >= self.config.max_subscriptions_per_session:
                    break
                resource_uris.append(uri)
            if resource_uris:
                acknowledged["resourceSubscriptions"] = resource_uris

        stream_id = f"listen-{secrets.token_hex(12)}"
        owner_id = self.caller_owner(context)
        first = self._make_sse_frame(
            {
                "jsonrpc": "2.0",
                "method": "notifications/subscriptions/acknowledged",
                "params": {"_meta": {_SUBSCRIPTION_ID_META: frame_id}, "notifications": acknowledged},
            },
            stateless=True,
        )
        try:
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
            return self._jsonrpc_http_error(
                status=503, code=SESSION_CAPACITY_EXHAUSTED, message=str(exc), req_id=frame_id
            )
        self._listen_registrations[stream_id] = _ListenRegistration(
            subscription_id=frame_id,
            stream_id=stream_id,
            resource_uris=frozenset(resource_uris),
            list_changed_kinds=frozenset(kind for key, kind in _LISTEN_FILTERS.items() if key in acknowledged),
            owner_id=owner_id,
            context=context,
        )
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
        if self._listen_registrations.pop(stream_id, None) is not None:
            self.stream_broker.close_session(stream_id)


_LISTEN_FILTERS: dict[str, RegistryChangeKind] = {
    "toolsListChanged": "tools",
    "resourcesListChanged": "resources",
    "promptsListChanged": "prompts",
}


class _ListenRegistration(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Active 2026-07-28 stateless subscriptions/listen SSE registration."""

    subscription_id: str | int | None
    stream_id: str
    resource_uris: frozenset[str]
    list_changed_kinds: frozenset[RegistryChangeKind]
    context: AgentContext
    owner_id: str | None = None
