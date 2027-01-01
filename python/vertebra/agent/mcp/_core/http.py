"""HTTP transport, header validation, CORS, and ETag handler mixin for ``MCPCore``."""

import secrets
from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, Final, cast

import msgspec

from vertebra.agent.confirmation import SyncConfirmationGate
from vertebra.agent.core.context import AgentContext, LoweredHeaders
from vertebra.agent.core.http import match_etag, parse_accept_header
from vertebra.agent.core.jsonrpc import (
    FRAME_KIND_BATCH_REQUEST,
    FRAME_KIND_NOTIFICATION,
    FRAME_KIND_SINGLE_REQUEST,
    INVALID_PARAMS,
    INVALID_REQUEST,
    PARSE_ERROR,
    JSONRPCError,
)
from vertebra.agent.core.sse import StreamLimitExceededError
from vertebra.agent.core.validation import cors_allow_origin
from vertebra.agent.mcp._core.base import CACHEABLE_METHODS, MCP_LOG_LEVEL_INDEX, CoreBase, page_etag
from vertebra.agent.mcp.models import (
    HEADER_MISMATCH,
    MCP_PROTOCOL_VERSION,
    SESSION_CAPACITY_EXHAUSTED,
    MCPHttpRequest,
    MCPHttpResponse,
)
from vertebra.agent.mcp.protocol import (
    CLIENT_CAPABILITIES_META,
    CLIENT_INFO_META,
    LOG_LEVEL_META,
    MCP_NAME_FIELDS,
    PROTOCOL_VERSION_META,
    SESSION_NAME_FIELDS,
    MCPParameterHeaders,
    compile_mcp_parameter_headers,
    decode_mcp_header_value,
    decode_session_header_value,
    mcp_parameter_headers,
)
from vertebra.utils.serializers import decode_json, encode_json_bytes

if TYPE_CHECKING:
    from vertebra.agent.core.schema import ToolSpec
    from vertebra.agent.mcp.models import NegotiatedProtocol
    from vertebra.agent.mcp.sessions import MCPSession

__all__ = ("HttpHandlers",)


class HttpHandlers(CoreBase):
    """HTTP transport validation, CORS, parameter-header, and ETag helpers for ``MCPCore``."""

    def _handle_options(self, lower_headers: LoweredHeaders) -> MCPHttpResponse:
        allow_origin = cors_allow_origin(lower_headers.get("origin"), lower_headers.get("host"), self.config)
        cors_headers = {
            "Access-Control-Allow-Methods": "GET, POST, DELETE, OPTIONS",
            "Access-Control-Allow-Headers": (
                "Content-Type, MCP-Protocol-Version, Mcp-Method, Mcp-Name, Mcp-Session-Id, If-None-Match, Authorization"
            ),
            "Allow": "GET, POST, DELETE, OPTIONS",
        }
        if allow_origin is not None:
            cors_headers["Access-Control-Allow-Origin"] = allow_origin
            if allow_origin != "*":
                cors_headers["Vary"] = "Origin"
        return MCPHttpResponse(status=204, headers=cors_headers, body=b"")

    async def _handle_delete(self, lower_headers: LoweredHeaders, context: AgentContext) -> MCPHttpResponse:
        header_version = lower_headers.get("mcp-protocol-version")
        session_id = lower_headers.get("mcp-session-id")
        if not session_id:
            return self._jsonrpc_http_error(
                status=400,
                code=INVALID_PARAMS,
                message="Missing Mcp-Session-Id header",
            )
        owner = self.caller_owner(context)
        if header_version is not None:
            active_session = await self.session_store.get(session_id, owner)
            if active_session is not None and active_session.protocol_version != header_version:
                return self._header_error("Protocol version does not match the session", None)
        deleted = await self.session_store.delete(session_id, owner)
        if deleted is None:
            return self._jsonrpc_http_error(
                status=404,
                code=INVALID_PARAMS,
                message="Session not found or expired",
            )
        self.close_session_stream(session_id)
        self._cleanup_session_event_subscriptions(session_id)
        for subscription_key in tuple(self._session_skill_subscribers):
            if subscription_key[0] == session_id:
                self._session_skill_subscribers.pop(subscription_key, None)
        return MCPHttpResponse(
            status=204,
            headers={"MCP-Protocol-Version": deleted.protocol_version},
            body=b"",
        )

    def _decode_post_frame(
        self, decoded_body: Any
    ) -> tuple[int, str | None, Any, dict[str, Any], dict[str, Any] | None] | MCPHttpResponse:
        body_type = type(decoded_body)
        if body_type is list:
            frame_kind, frame_method, frame_id = FRAME_KIND_BATCH_REQUEST, None, None
        elif body_type is dict:
            frame_has_id = "id" in decoded_body
            frame_id = decoded_body.get("id")
            frame_method = decoded_body.get("method")
            if (
                decoded_body.get("jsonrpc") != "2.0"
                or type(frame_method) is not str
                or not frame_method
                or (
                    frame_has_id
                    and frame_id is not None
                    and (isinstance(frame_id, bool) or not isinstance(frame_id, (str, int)))
                )
            ):
                return self._jsonrpc_http_error(status=400, code=INVALID_REQUEST, message="Invalid request envelope")
            frame_kind = FRAME_KIND_SINGLE_REQUEST if frame_has_id else FRAME_KIND_NOTIFICATION
        else:
            return self._jsonrpc_http_error(status=400, code=INVALID_REQUEST, message="Invalid request envelope")

        raw_params = decoded_body.get("params") if frame_kind != FRAME_KIND_BATCH_REQUEST else None
        if raw_params is not None and type(raw_params) is not dict:
            return self._jsonrpc_http_error(
                status=400,
                code=INVALID_PARAMS,
                message="Invalid params: expected JSON object",
                req_id=frame_id,
            )
        params: dict[str, Any] = raw_params if raw_params is not None else {}
        raw_meta = params.get("_meta")
        request_meta: dict[str, Any] | None = raw_meta if type(raw_meta) is dict else None
        return frame_kind, frame_method, frame_id, params, request_meta

    def _validate_post_routing_and_metadata(
        self,
        *,
        lower_headers: LoweredHeaders,
        negotiated: "NegotiatedProtocol",
        frame_method: str | None,
        frame_id: Any,
        params: dict[str, Any],
        request_meta: dict[str, Any] | None,
        meta_version: str | None,
        header_version: str | None,
        mcp_method_header: str | None,
        mcp_name_header: str | None,
        accept_types: tuple[str, ...],
        context: AgentContext,
    ) -> MCPHttpResponse | None:
        if negotiated.stateless:
            if not header_version or not mcp_method_header:
                return self._header_error("Missing MCP-Protocol-Version or Mcp-Method", frame_id)
            name_field = MCP_NAME_FIELDS.get(frame_method or "") or self._bindings.routing_target(
                frame_method or "", negotiated.version
            )
            if frame_method == "events/stream" and "name" not in params:
                name_field = None
            if name_field is not None and mcp_name_header is None:
                return self._header_error("Missing Mcp-Name", frame_id)
            if meta_version is None or request_meta is None:
                return self._jsonrpc_http_error(
                    status=400,
                    code=INVALID_PARAMS,
                    message=f"Missing or invalid {PROTOCOL_VERSION_META}",
                    req_id=frame_id,
                )
            caps = request_meta.get(CLIENT_CAPABILITIES_META)
            raw_client_info = request_meta.get(CLIENT_INFO_META)
            log_level = request_meta.get(LOG_LEVEL_META)
            client_info: dict[str, Any] | None = raw_client_info if type(raw_client_info) is dict else None
            if (
                type(caps) is not dict
                or (
                    CLIENT_INFO_META in request_meta
                    and (
                        client_info is None
                        or not all(isinstance(client_info.get(key), str) for key in ("name", "version"))
                    )
                )
                or (
                    LOG_LEVEL_META in request_meta
                    and (not isinstance(log_level, str) or log_level not in MCP_LOG_LEVEL_INDEX)
                )
            ):
                return self._jsonrpc_http_error(
                    status=400, code=INVALID_PARAMS, message="Missing or invalid MCP request metadata", req_id=frame_id
                )
            context.metadata["mcp_client_capabilities"] = dict(caps)
            if client_info is not None:
                context.metadata["mcp_client_info"] = dict(client_info)
            if log_level is not None:
                context.metadata["mcp_log_level"] = log_level
        else:
            name_field = SESSION_NAME_FIELDS.get(frame_method or "")

        if mcp_method_header is not None and frame_method is not None and mcp_method_header != frame_method:
            return self._header_error("Mcp-Method does not match the JSON-RPC method", frame_id)
        if mcp_name_header is not None and name_field is not None:
            try:
                decoded_name = (
                    decode_mcp_header_value(mcp_name_header)
                    if negotiated.stateless
                    else decode_session_header_value(mcp_name_header)
                )
            except ValueError:
                return self._header_error("Malformed Mcp-Name", frame_id)
            target = params.get(name_field)
            if not negotiated.stateless and name_field == "taskId" and target is None:
                target = params.get("task_id")
            if not isinstance(target, str) or target != decoded_name:
                return self._header_error("Mcp-Name does not match the JSON-RPC target", frame_id)

        if negotiated.stateless:
            param_error = self._validate_stateless_parameter_headers(lower_headers, frame_method, params)
            if param_error is not None:
                return self._header_error(param_error, frame_id)
        elif _has_mcp_param_header(lower_headers):
            param_mismatch = self._validate_mcp_param_headers(
                lower_headers, frame_method=frame_method, params=params, req_id=frame_id
            )
            if param_mismatch is not None:
                return param_mismatch

        if negotiated.stateless and ("application/json" not in accept_types or "text/event-stream" not in accept_types):
            return MCPHttpResponse(
                status=406,
                headers={"Content-Type": "text/plain"},
                body=b"Not Acceptable: application/json and text/event-stream are required",
            )
        return None

    def _apply_post_context_metadata(
        self,
        *,
        context: AgentContext,
        negotiated: "NegotiatedProtocol",
        header_version: str | None,
        meta_version: str | None,
        request_meta: dict[str, Any] | None,
        session: "MCPSession | None",
    ) -> None:
        context.metadata["mcp_protocol_version"] = negotiated.version
        context.metadata["mcp_stateless_mode"] = negotiated.stateless
        explicit_version = header_version if not negotiated.stateless else (header_version or meta_version)
        if explicit_version is not None:
            context.metadata["mcp_explicit_protocol_version"] = explicit_version
        if not negotiated.stateless and request_meta is not None:
            client_caps = request_meta.get(CLIENT_CAPABILITIES_META)
            if type(client_caps) is dict:
                context.metadata["mcp_client_capabilities"] = dict(client_caps)
        if session is not None:
            context.session_id = session.session_id
            context.metadata["mcp_session_id"] = session.session_id
            context.metadata["mcp_log_level"] = session.log_level
            context.metadata.setdefault("mcp_client_capabilities", dict(session.client_capabilities))
            context.metadata["mcp_client_info"] = dict(session.client_info)

    def _check_post_cache_etag(
        self,
        *,
        cacheable_frame: bool,
        negotiated: "NegotiatedProtocol",
        frame_kind: int,
        frame_method: str | None,
        params: dict[str, Any],
        context: AgentContext,
        if_none_match: str | None,
        session: "MCPSession | None",
    ) -> tuple[str | None, MCPHttpResponse | None]:
        if cacheable_frame and negotiated.stateless and frame_kind == FRAME_KIND_SINGLE_REQUEST and if_none_match:
            cached = self._cached_page(cast("str", frame_method), params, context)
            if cached is not None:
                cached_etag = page_etag(cached, self.caller_owner(context))
                if match_etag(if_none_match, cached_etag):
                    return None, MCPHttpResponse(
                        status=304, headers={"ETag": cached_etag, "MCP-Protocol-Version": negotiated.version}
                    )
        current_etag = self.registry.etag() if cacheable_frame else None
        if (
            current_etag is not None
            and not negotiated.stateless
            and not self._has_protected_skills
            and match_etag(if_none_match, current_etag)
        ):
            not_mod_headers: dict[str, str] = {
                "ETag": current_etag,
                "MCP-Protocol-Version": negotiated.version,
            }
            if session is not None:
                not_mod_headers["Mcp-Session-Id"] = session.session_id
            return current_etag, MCPHttpResponse(status=304, headers=not_mod_headers, body=b"")
        return current_etag, None

    def _build_post_response(
        self,
        *,
        resp_bytes: bytes | None,
        context: AgentContext,
        negotiated: "NegotiatedProtocol",
        cacheable_frame: bool,
        current_etag: str | None,
        if_none_match: str | None,
        session: "MCPSession | None",
    ) -> MCPHttpResponse:
        final_version = str(context.metadata.get("mcp_negotiated_protocol_version", negotiated.version))
        resp_headers: dict[str, str] = {
            "Content-Type": "application/json",
            "MCP-Protocol-Version": final_version,
        }
        if cacheable_frame and resp_bytes is not None:
            if negotiated.stateless:
                response_etag = context.metadata.get("mcp_response_etag")
                current_etag = str(response_etag) if response_etag else None
                if current_etag is not None and match_etag(if_none_match, current_etag):
                    return MCPHttpResponse(
                        status=304, headers={"ETag": current_etag, "MCP-Protocol-Version": negotiated.version}
                    )
            if current_etag and (negotiated.stateless or not self._has_protected_skills):
                resp_headers["ETag"] = current_etag

        if not negotiated.stateless:
            created_sid = context.metadata.get("mcp_created_session_id")
            if isinstance(created_sid, str) and created_sid:
                resp_headers["Mcp-Session-Id"] = created_sid
            elif session is not None:
                resp_headers["Mcp-Session-Id"] = session.session_id

        if resp_bytes is None:
            return MCPHttpResponse(status=202, headers=resp_headers, body=b"")

        status = int(context.metadata.get("mcp_http_status", 200))
        return MCPHttpResponse(status=status, headers=resp_headers, body=resp_bytes)

    async def _handle_http(self, request: MCPHttpRequest, context: AgentContext) -> MCPHttpResponse:
        """Validate HTTP metadata and dispatch with the bound caller context."""
        lower_headers = (
            request.headers
            if type(request.headers) is LoweredHeaders
            else LoweredHeaders.from_pairs(request.headers.items())
        )
        early = self.reject_early(
            request.method,
            lower_headers,
            skip_host_origin=request.host_origin_validated,
        )
        if early is not None:
            return early
        duplicated_headers = lower_headers.duplicates

        method = request.method.upper()
        if method == "OPTIONS":
            return self._handle_options(lower_headers)
        if method == "DELETE":
            return await self._handle_delete(lower_headers, context)
        if method == "GET":
            return await self._handle_get(lower_headers, context)
        if method != "POST":
            return MCPHttpResponse(
                status=405,
                headers={"Content-Type": "text/plain", "Allow": "POST, DELETE, OPTIONS"},
                body=b"Method Not Allowed",
            )

        if request.parsed_body is not None:
            decoded_body = request.parsed_body
        else:
            try:
                decoded_body = decode_json(request.body)
            except (ValueError, msgspec.DecodeError):
                return self._jsonrpc_http_error(status=400, code=PARSE_ERROR, message="Parse error: invalid JSON")

        if type(decoded_body) is dict and self.is_jsonrpc_response(decoded_body):
            return await self._handle_client_response_post(decoded_body, lower_headers, context)

        decoded_frame = self._decode_post_frame(decoded_body)
        if isinstance(decoded_frame, MCPHttpResponse):
            return decoded_frame
        frame_kind, frame_method, frame_id, params, request_meta = decoded_frame

        meta_version_raw = request_meta.get(PROTOCOL_VERSION_META) if request_meta is not None else None
        meta_version = meta_version_raw if isinstance(meta_version_raw, str) else None
        header_version = lower_headers.get("mcp-protocol-version")
        session_id = lower_headers.get("mcp-session-id")

        if duplicated_headers and any(
            header in _MCP_ROUTING_HEADERS or header.startswith("mcp-param-") for header in duplicated_headers
        ):
            return self._header_error("Duplicate MCP routing headers", frame_id)
        mcp_method_header = lower_headers.get("mcp-method")
        mcp_name_header = lower_headers.get("mcp-name")
        resolved_session = await self._resolve_post_session_and_protocol(
            header_version=header_version,
            meta_version=meta_version,
            session_id=session_id,
            frame_kind=frame_kind,
            frame_method=frame_method,
            frame_id=frame_id,
            decoded_body=decoded_body,
            lower_headers=lower_headers,
            mcp_method_header=mcp_method_header,
            mcp_name_header=mcp_name_header,
            context=context,
        )
        if isinstance(resolved_session, MCPHttpResponse):
            return resolved_session
        session, negotiated = resolved_session

        accept_types = parse_accept_header(lower_headers.get("accept"))
        validation_error = self._validate_post_routing_and_metadata(
            lower_headers=lower_headers,
            negotiated=negotiated,
            frame_method=frame_method,
            frame_id=frame_id,
            params=params,
            request_meta=request_meta,
            meta_version=meta_version,
            header_version=header_version,
            mcp_method_header=mcp_method_header,
            mcp_name_header=mcp_name_header,
            accept_types=accept_types,
            context=context,
        )
        if validation_error is not None:
            return validation_error

        self._apply_post_context_metadata(
            context=context,
            negotiated=negotiated,
            header_version=header_version,
            meta_version=meta_version,
            request_meta=request_meta,
            session=session,
        )

        cacheable_frame = frame_method in CACHEABLE_METHODS and self._is_method_enabled(frame_method)
        if_none_match = lower_headers.get("if-none-match")
        current_etag, cache_response = self._check_post_cache_etag(
            cacheable_frame=cacheable_frame,
            negotiated=negotiated,
            frame_kind=frame_kind,
            frame_method=frame_method,
            params=params,
            context=context,
            if_none_match=if_none_match,
            session=session,
        )
        if cache_response is not None:
            return cache_response

        if (
            frame_kind == FRAME_KIND_SINGLE_REQUEST
            and frame_method == "subscriptions/listen"
            and negotiated.stateless
            and self._is_method_enabled("subscriptions/listen")
        ):
            return await self._handle_subscriptions_listen(
                params=params,
                context=context,
                frame_id=cast("str | int", frame_id),
            )

        if frame_kind == FRAME_KIND_SINGLE_REQUEST and "text/event-stream" in accept_types:
            if frame_method == "events/stream":
                events_binding = self._bindings.binding_for_method("events/stream", negotiated.version)
                if events_binding is not None and self._is_method_enabled("events/stream"):
                    if not events_binding.accepts(negotiated.version, self._client_capabilities(context)):
                        return self._jsonrpc_http_error(
                            status=400,
                            code=-32021,
                            message="Missing required client capability",
                            req_id=frame_id,
                            data={"requiredCapabilities": {"extensions": {events_binding.identifier: {}}}},
                        )
                    return await self._handle_events_stream(
                        params=params,
                        context=context,
                        frame_id=cast("str | int", frame_id),
                        negotiated=negotiated,
                    )
            elif frame_method == "events/subscribe" and (
                params.get("stream") is True or (not negotiated.stateless and "application/json" not in accept_types)
            ):
                events_binding = self._bindings.binding_for_method("events/subscribe", negotiated.version)
                if events_binding is not None and self._is_method_enabled("events/subscribe"):
                    if not events_binding.accepts(negotiated.version, self._client_capabilities(context)):
                        return self._jsonrpc_http_error(
                            status=400,
                            code=-32021,
                            message="Missing required client capability",
                            req_id=frame_id,
                            data={"requiredCapabilities": {"extensions": {events_binding.identifier: {}}}},
                        )
                    return await self._handle_events_stream(
                        params=params,
                        context=context,
                        frame_id=cast("str | int", frame_id),
                        negotiated=negotiated,
                    )

        progress_token = request_meta.get("progressToken") if request_meta is not None else None
        if (
            frame_kind == FRAME_KIND_SINGLE_REQUEST
            and frame_method != "initialize"
            and isinstance(progress_token, (str, int))
            and not isinstance(progress_token, bool)
            and "text/event-stream" in accept_types
        ):
            return self._open_post_progress_stream(
                decoded_body=decoded_body,
                context=context,
                negotiated=negotiated,
                progress_token=progress_token,
                session=session,
                frame_method=frame_method,
                current_etag=current_etag,
            )

        if (
            not negotiated.stateless
            and frame_kind == FRAME_KIND_SINGLE_REQUEST
            and frame_method in ("tools/call", "prompts/get", "resources/read")
            and "text/event-stream" in accept_types
            and session is not None
            and self._session_supports_lazy_sse(session, context)
        ):
            return await self._dispatch_stateful_post_with_lazy_sse(
                decoded_body=decoded_body,
                context=context,
                negotiated=negotiated,
                session=session,
                current_etag=current_etag,
            )

        resp_bytes = await self._dispatch_decoded(decoded_body, context, stateless=negotiated.stateless)
        return self._build_post_response(
            resp_bytes=resp_bytes,
            context=context,
            negotiated=negotiated,
            cacheable_frame=cacheable_frame,
            current_etag=current_etag,
            if_none_match=if_none_match,
            session=session,
        )

    def _validate_batch_request(
        self,
        *,
        frame_kind: int,
        decoded_body: Any,
        lower_headers: LoweredHeaders,
        mcp_method_header: str | None,
        mcp_name_header: str | None,
        negotiated: "NegotiatedProtocol | None" = None,
    ) -> MCPHttpResponse | None:
        if frame_kind != FRAME_KIND_BATCH_REQUEST:
            return None
        if negotiated is None:
            if mcp_method_header is not None or mcp_name_header is not None or _has_mcp_param_header(lower_headers):
                return self._jsonrpc_http_error(
                    status=400,
                    code=HEADER_MISMATCH,
                    message=(
                        "Mcp-Method, Mcp-Name, and Mcp-Param-* headers cannot be used with JSON-RPC batch requests"
                    ),
                )
            return None
        if negotiated.version != "2025-03-26":
            return self._jsonrpc_http_error(
                status=400,
                code=INVALID_REQUEST,
                message=f"JSON-RPC batch arrays are not supported in MCP {negotiated.version}",
            )
        if not decoded_body:
            return self._jsonrpc_http_error(
                status=400,
                code=INVALID_REQUEST,
                message="Invalid request: empty batch",
            )
        return None

    async def _resolve_post_session_and_protocol(
        self,
        *,
        header_version: str | None,
        meta_version: str | None,
        session_id: str | None,
        frame_kind: int,
        frame_method: str | None,
        frame_id: Any,
        decoded_body: Any,
        lower_headers: LoweredHeaders,
        mcp_method_header: str | None,
        mcp_name_header: str | None,
        context: AgentContext,
    ) -> "tuple[MCPSession | None, NegotiatedProtocol] | MCPHttpResponse":
        preliminary = self._negotiate_protocol(
            header_version=header_version,
            meta_version=meta_version,
            session_id=session_id,
            frame_method=frame_method,
            req_id=frame_id,
        )
        if isinstance(preliminary, MCPHttpResponse):
            return preliminary

        batch_header_error = self._validate_batch_request(
            frame_kind=frame_kind,
            decoded_body=decoded_body,
            lower_headers=lower_headers,
            mcp_method_header=mcp_method_header,
            mcp_name_header=mcp_name_header,
        )
        if batch_header_error is not None:
            return batch_header_error

        session: MCPSession | None = None
        if not preliminary.stateless and session_id is not None and frame_method != "initialize":
            session = await self.session_store.get(session_id, self.caller_owner(context))
            if session is None:
                return self._jsonrpc_http_error(
                    status=404,
                    code=INVALID_PARAMS,
                    message="Session not found or expired",
                    req_id=frame_id,
                )
            if header_version is not None and header_version != session.protocol_version:
                return self._header_error("Protocol version does not match the session", frame_id)

        if session is None:
            negotiated = preliminary
        else:
            renegotiated = self._negotiate_protocol(
                header_version=header_version,
                meta_version=meta_version,
                session_id=session_id,
                frame_method=frame_method,
                session_version=session.protocol_version,
                req_id=frame_id,
            )
            if isinstance(renegotiated, MCPHttpResponse):
                return renegotiated
            negotiated = renegotiated

        batch_error = self._validate_batch_request(
            frame_kind=frame_kind,
            decoded_body=decoded_body,
            lower_headers=lower_headers,
            mcp_method_header=mcp_method_header,
            mcp_name_header=mcp_name_header,
            negotiated=negotiated,
        )
        if batch_error is not None:
            return batch_error
        return session, negotiated

    def _session_supports_lazy_sse(self, session: "MCPSession", context: AgentContext) -> bool:
        caps = self._client_capabilities(context) or session.client_capabilities
        if (
            isinstance(caps.get("sampling"), Mapping)
            or isinstance(caps.get("elicitation"), Mapping)
            or isinstance(caps.get("roots"), Mapping)
        ):
            return True
        return self.config.logging and not self.stream_broker.has_subscribers(session.session_id)

    @staticmethod
    def _header_error(message: str, req_id: str | int | None) -> MCPHttpResponse:
        return HttpHandlers._jsonrpc_http_error(status=400, code=HEADER_MISMATCH, message=message, req_id=req_id)

    @staticmethod
    def _stateless_method_not_allowed() -> MCPHttpResponse:
        return MCPHttpResponse(status=405, headers={"Allow": "POST, OPTIONS"}, body=b"Method Not Allowed")

    def _tool_parameter_headers(self, spec: "ToolSpec") -> MCPParameterHeaders:
        cached = self._parameter_headers.get(spec.name)
        if cached is not None and cached[0] is spec:
            return cached[1]
        declarations = compile_mcp_parameter_headers(spec.input_schema)
        self._parameter_headers[spec.name] = (spec, declarations)
        return declarations

    def _validate_stateless_parameter_headers(
        self, headers: Mapping[str, str], method: str | None, params: Mapping[str, Any]
    ) -> str | None:
        if method is None or not isinstance(target := params.get("name"), str):
            return None
        arguments = params.get("arguments")
        try:
            if method == "tools/call":
                spec = self.registry.get_spec(target)
                if spec is None or "mcp" not in spec.exposure:
                    return None
                declarations = self._tool_parameter_headers(spec)
            else:
                binding = self._bindings.binding_for_method(method, MCP_PROTOCOL_VERSION)
                if binding is None or binding.parameter_headers is None:
                    return None
                declarations = binding.parameter_headers(method, target)
            if not declarations:
                return None
            expected = mcp_parameter_headers(declarations, arguments if type(arguments) is dict else {})
            for name, _, _ in declarations:
                provided = headers.get(name.lower())
                wanted = expected.get(name)
                if provided is None and wanted is None:
                    continue
                if (
                    provided is None
                    or wanted is None
                    or decode_mcp_header_value(provided) != decode_mcp_header_value(wanted)
                ):
                    return f"Missing or mismatched {name}"
        except ValueError:
            return "Invalid MCP parameter header or schema"
        return None

    async def _handle_get(self, lower_headers: Mapping[str, str], context: AgentContext) -> MCPHttpResponse:
        header_version = lower_headers.get("mcp-protocol-version")
        session_id = lower_headers.get("mcp-session-id")
        negotiated = self._negotiate_protocol(
            header_version=header_version,
            meta_version=None,
            session_id=session_id,
            frame_method=None,
        )
        if isinstance(negotiated, MCPHttpResponse):
            return negotiated
        if negotiated.stateless:
            return self._stateless_method_not_allowed()
        if not self.config.enable_get_sse:
            return MCPHttpResponse(
                status=405,
                headers={"Content-Type": "text/plain", "Allow": "POST, DELETE, OPTIONS"},
                body=b"Method Not Allowed",
            )

        accept_types = parse_accept_header(lower_headers.get("accept"))
        if "text/event-stream" not in accept_types:
            if not accept_types or "*/*" in accept_types:
                return MCPHttpResponse(
                    status=405,
                    headers={"Content-Type": "text/plain", "Allow": "POST, DELETE, OPTIONS"},
                    body=b"Method Not Allowed",
                )
            return MCPHttpResponse(
                status=406,
                headers={"Content-Type": "text/plain"},
                body=b"Not Acceptable: text/event-stream required",
            )

        owner_id = self.caller_owner(context)
        session: MCPSession | None = None
        if session_id is not None:
            session = await self.session_store.get(session_id, owner_id)
            if session is None:
                return self._jsonrpc_http_error(
                    status=404,
                    code=INVALID_PARAMS,
                    message="Session not found or expired",
                )
            if header_version is not None and header_version != session.protocol_version:
                return self._header_error("Protocol version does not match the session", None)
            stream_session_id = session.session_id
            stream_version = session.protocol_version
        else:
            stream_session_id = f"anon-{secrets.token_hex(8)}"
            stream_version = negotiated.version

        last_event_id = lower_headers.get("last-event-id") or None
        try:
            stream = await self.open_session_stream(stream_session_id, owner_id=owner_id, last_event_id=last_event_id)
        except StreamLimitExceededError as exc:
            return self._jsonrpc_http_error(
                status=503,
                code=SESSION_CAPACITY_EXHAUSTED,
                message=str(exc),
            )

        sse_headers: dict[str, str] = {
            "Content-Type": "text/event-stream",
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "MCP-Protocol-Version": stream_version,
        }
        if session is not None:
            sse_headers["Mcp-Session-Id"] = session.session_id
        return MCPHttpResponse(status=200, headers=sse_headers, body=b"", stream=stream)

    def _validate_mcp_param_headers(
        self,
        headers: Mapping[str, str],
        *,
        frame_method: str | None,
        params: Mapping[str, Any],
        req_id: Any = None,
    ) -> MCPHttpResponse | None:
        """Validate every Mcp-Param-<name> header against decoded JSON-RPC body parameters.

        ``headers`` carries lower-case names.
        """
        param_headers = [(raw_key, raw_val) for raw_key, raw_val in headers.items() if raw_key.startswith("mcp-param-")]
        if not param_headers:
            return None

        if frame_method in ("tools/call", "prompts/get"):
            raw_args = params.get("arguments")
            target_params: Mapping[Any, Any] = raw_args if isinstance(raw_args, Mapping) else {}
        else:
            target_params = {k: v for k, v in params.items() if k != "_meta"}

        for raw_key, raw_val in param_headers:
            param_slug = raw_key[len("mcp-param-") :]
            if not param_slug:
                return self._jsonrpc_http_error(
                    status=400,
                    code=HEADER_MISMATCH,
                    message="Empty parameter name in Mcp-Param-* header",
                    req_id=req_id,
                )
            decoded_expected = decode_session_header_value(raw_val)
            norm_slug = param_slug.lower().replace("-", "_")
            matched_values = [
                val
                for key, val in target_params.items()
                if isinstance(key, str) and key.lower().replace("-", "_") == norm_slug
            ]
            if not matched_values or not all(
                self._mcp_param_value_matches(val, decoded_expected) for val in matched_values
            ):
                return self._jsonrpc_http_error(
                    status=400,
                    code=HEADER_MISMATCH,
                    message=f"Header {raw_key} '{decoded_expected}' does not match body parameter {param_slug!r}",
                    req_id=req_id,
                )
        return None

    @staticmethod
    def _mcp_param_value_matches(actual_val: Any, decoded_expected: str) -> bool:
        if actual_val is None:
            return False
        if isinstance(actual_val, str):
            return actual_val == decoded_expected
        if isinstance(actual_val, bool):
            return decoded_expected.lower() in ("true", "false") and (
                ("true" if actual_val else "false") == decoded_expected.lower()
            )
        if isinstance(actual_val, (int, float)):
            return str(actual_val) == decoded_expected
        if isinstance(actual_val, (Mapping, list)):
            try:
                decoded_header_val = decode_json(decoded_expected.encode("utf-8"))
            except msgspec.DecodeError:
                return False
            try:
                normalized_actual = dict(actual_val) if isinstance(actual_val, Mapping) else actual_val
                return SyncConfirmationGate.arguments_equal(decoded_header_val, normalized_actual)
            except (TypeError, ValueError, msgspec.EncodeError):
                return False
        return str(actual_val) == decoded_expected

    @staticmethod
    def _jsonrpc_http_error(
        *,
        status: int,
        code: int,
        message: str,
        req_id: Any = None,
        data: Any = None,
    ) -> MCPHttpResponse:
        err = JSONRPCError(code=code, message=message, data=data)
        err_body = encode_json_bytes(
            {
                "jsonrpc": "2.0",
                "id": req_id,
                "error": err.to_dict(),
            }
        )
        return MCPHttpResponse(status=status, headers={"Content-Type": "application/json"}, body=err_body)


_MCP_ROUTING_HEADERS: Final = frozenset({"mcp-protocol-version", "mcp-method", "mcp-name", "mcp-session-id"})


def _has_mcp_param_header(headers: Mapping[str, str]) -> bool:
    """Return whether any lower-case header name starts with ``mcp-param-``."""
    return any(key.startswith("mcp-param-") for key in headers)
