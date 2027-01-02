"""Oracle APEX & ORDS MCP tool and A2A skill gateway with policy checks, confirmation gates, and full HTTP verbs."""

import math
import re
import threading
import urllib.parse
from collections.abc import Awaitable, Callable, Mapping
from typing import Any, Literal

import msgspec

from vertebra.agent.a2a.models import AgentCard, AgentInterface, AgentSkill
from vertebra.agent.confirmation import AsyncConfirmationGate, SyncConfirmationGate
from vertebra.agent.core.schema import Tool
from vertebra.agent.mcp.registry import ToolRegistry
from vertebra.extensions.ords.apex.session import ApexSessionContext, ApexSessionManager
from vertebra.extensions.ords.http import (
    ORDSAuthProvider,
    ORDSError,
    build_ords_error,
    get_auth_headers_and_gen,
    merge_headers_ci,
    notify_unauthorized,
    validate_header_value,
)
from vertebra.extensions.ords.session import OraclePoolLike
from vertebra.typing import UnsupportedBackendError
from vertebra.utils.http_client import AsyncHttpClient, AsyncHttpRequester
from vertebra.utils.serializers import decode_json, encode_json_bytes

__all__ = (
    "ApexAccessPolicy",
    "ApexGateway",
    "ApexPageToolSpec",
    "ApexPolicyDecision",
    "ApexPolicyEvaluator",
    "AsyncConfirmationGate",
    "ORDSRestMethod",
    "ORDSRestTransport",
    "SyncConfirmationGate",
)

type ORDSRestMethod = Literal["GET", "POST", "PUT", "PATCH", "DELETE"]
type ORDSRestTransport = Callable[
    [str, dict[str, Any], dict[str, str]],
    Awaitable[dict[str, Any]],
]

_PLSQL_PROC_RE = re.compile(r"^[A-Za-z][A-Za-z0-9_$#]{0,63}(\.[A-Za-z][A-Za-z0-9_$#]{0,63}){1,2}$")
_BIND_NAME_RE = re.compile(r"^[A-Za-z][A-Za-z0-9_$#]{0,63}$")
_ALLOWED_REST_METHODS = frozenset({"GET", "POST", "PUT", "PATCH", "DELETE"})
_BODY_REST_METHODS = frozenset({"POST", "PUT", "PATCH"})


class ApexPageToolSpec(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Describes an Oracle APEX page process or region action exposed as an MCP/A2A tool."""

    app_id: int
    page_id: int
    process_name: str
    package_procedure: str
    description: str = ""
    is_mutating: bool = False
    page_items: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        """Validate the PL/SQL package procedure identifier."""
        if not _PLSQL_PROC_RE.match(self.package_procedure):
            raise ValueError(f"Invalid PL/SQL package procedure identifier: {self.package_procedure!r}")

    def to_tool_spec(self, fn: Callable[..., Any] | None = None) -> Tool:
        """Build an executable ``Tool`` for this APEX page process."""
        props: dict[str, Any] = {item: {"type": "string"} for item in self.page_items}
        if self.is_mutating:
            props["confirmation_token"] = {"type": "string"}
        return Tool(
            name=f"apex_p{self.page_id}_{self.process_name.lower()}",
            description=self.description or f"APEX Page {self.page_id} process {self.process_name}",
            fn=fn or _dry_run_page_tool_fn,
            input_schema={"type": "object", "properties": props, "required": list(self.page_items)},
            requires_confirmation=self.is_mutating,
        )

    def to_skill_spec(self) -> AgentSkill:
        """Build an ``AgentSkill`` for this APEX page process."""
        return AgentSkill(
            id=f"apex_p{self.page_id}_{self.process_name.lower()}",
            name=self.process_name,
            description=self.description or f"APEX Page {self.page_id} process {self.process_name}",
            tags=("oracle", "apex", f"app-{self.app_id}", f"page-{self.page_id}"),
        )


class ApexAccessPolicy(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Maps an authenticated principal to Oracle APEX workspace, scheme, and package policies."""

    principal_email: str
    app_id: int
    workspace_id: int | None = None
    authorization_schemes: tuple[str, ...] = ()
    max_mutation_amount: float = 0.0
    allowed_targets: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        """Validate ``max_mutation_amount`` is a finite non-negative number."""
        if not _is_valid_nonnegative_number(self.max_mutation_amount):
            raise ValueError(
                f"max_mutation_amount must be a finite nonnegative number, got {self.max_mutation_amount!r}"
            )


class ApexPolicyDecision(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Outcome of evaluating an APEX or ORDS tool invocation against ``ApexAccessPolicy``."""

    allowed: bool
    requires_confirmation: bool
    reason: str


class ApexPolicyEvaluator:
    """Evaluates whether an ``ApexAccessPolicy`` permits executing a PL/SQL process or ORDS service."""

    __slots__ = ("confirmation_threshold",)

    def __init__(self, *, confirmation_threshold: float = 10000.0) -> None:
        """Initialize the policy evaluator with a finite non-negative confirmation threshold."""
        if not _is_valid_nonnegative_number(confirmation_threshold):
            raise ValueError(
                f"confirmation_threshold must be a finite nonnegative number, got {confirmation_threshold!r}"
            )
        self.confirmation_threshold = float(confirmation_threshold)

    def evaluate(
        self,
        policy: ApexAccessPolicy,
        target_name: str,
        *,
        is_mutating: bool = False,
        amount: float = 0.0,
        required_scheme: str | None = None,
    ) -> ApexPolicyDecision:
        """Evaluate access policy, authorization scheme, and confirmation thresholds."""
        if not _is_valid_nonnegative_number(amount):
            return _deny_policy(f"Invalid amount {amount!r}: must be a finite nonnegative number")
        if required_scheme is not None and required_scheme not in policy.authorization_schemes:
            return _deny_policy(f"Missing APEX authorization scheme '{required_scheme}'")
        allowed_upper = {pkg.upper() for pkg in policy.allowed_targets}
        if not allowed_upper or target_name.upper() not in allowed_upper:
            return _deny_policy(f"Target '{target_name}' is not permitted for app_id={policy.app_id}")
        if amount > policy.max_mutation_amount:
            return _deny_policy(f"Amount {amount} exceeds max_mutation_amount {policy.max_mutation_amount}")
        return ApexPolicyDecision(
            allowed=True,
            requires_confirmation=is_mutating or (amount >= self.confirmation_threshold),
            reason="Permitted by APEX access policy",
        )


class ApexGateway:
    """Exposes Oracle APEX page processes, regions, and multi-verb ORDS services as MCP tools and A2A skills."""

    __slots__ = (
        "_auth_provider",
        "_client_lock",
        "_closed",
        "_custom_ords_transport",
        "_http_client",
        "_mcp_registry",
        "_owned_http_client",
        "_page_tools",
        "_skills",
        "agent_name",
        "confirmation_gate",
        "endpoint_url",
        "ords_base_url",
        "policy_evaluator",
    )

    def __init__(
        self,
        agent_name: str,
        endpoint_url: str,
        *,
        policy_evaluator: ApexPolicyEvaluator | None = None,
        confirmation_gate: AsyncConfirmationGate | None = None,
        ords_transport: ORDSRestTransport | None = None,
        ords_base_url: str | None = None,
        http_client: AsyncHttpRequester | None = None,
        auth_provider: ORDSAuthProvider | None = None,
    ) -> None:
        """Initialize the APEX/ORDS MCP and A2A gateway."""
        self.agent_name = agent_name
        self.endpoint_url = endpoint_url
        self.policy_evaluator = policy_evaluator or ApexPolicyEvaluator()
        self.confirmation_gate = confirmation_gate or AsyncConfirmationGate()
        self.ords_base_url = ords_base_url.rstrip("/") if ords_base_url else None
        self._http_client: AsyncHttpRequester | None = http_client
        self._owned_http_client: AsyncHttpClient | None = None
        self._client_lock = threading.Lock()
        self._closed = False
        self._custom_ords_transport = ords_transport
        self._auth_provider = auth_provider
        self._mcp_registry = ToolRegistry()
        self._skills: list[AgentSkill] = []
        self._page_tools: dict[str, ApexPageToolSpec] = {}

    async def aclose(self) -> None:
        """Close any internally created HTTP client and prevent further default HTTP calls."""
        with self._client_lock:
            if self._closed:
                return
            self._closed = True
            owned = self._owned_http_client
        if owned is not None and not owned.closed:
            owned.close()

    def register_skill(self, skill: AgentSkill, tool_spec: Any) -> None:
        """Register an APEX/ORDS capability as both an A2A skill and an MCP tool."""
        if isinstance(tool_spec, Tool):
            tool = tool_spec
        elif hasattr(tool_spec, "name"):
            adapter_fn = getattr(tool_spec, "fn", None)
            if not callable(adapter_fn):
                raise ValueError(f"Tool adapter for {tool_spec.name!r} must provide a callable fn")
            tool = Tool(
                name=tool_spec.name,
                description=getattr(tool_spec, "description", ""),
                fn=adapter_fn,
                input_schema=getattr(tool_spec, "input_schema", {}),
                requires_confirmation=bool(getattr(tool_spec, "requires_confirmation", False)),
            )
        else:
            raise ValueError("tool_spec must be a Tool or expose a name and callable fn")
        self._mcp_registry.register_tool(tool)
        self._skills.append(skill)

    def register_page_tool(
        self,
        page_tool: ApexPageToolSpec,
        *,
        policy: ApexAccessPolicy | None = None,
        pool: OraclePoolLike | None = None,
        context: ApexSessionContext | None = None,
        amount: float = 0.0,
        required_scheme: str | None = None,
        dry_run: bool = False,
    ) -> Tool:
        """Register an Oracle APEX page process as both an MCP tool and an A2A skill."""
        if dry_run:
            if any(binding is not None for binding in (policy, pool, context)):
                raise ValueError("dry_run=True cannot be combined with policy, pool, or context bindings")
            fn: Callable[..., Any] = _dry_run_page_tool_fn
        else:
            if policy is None or pool is None or context is None:
                raise ValueError("register_page_tool requires policy, pool, and context unless dry_run=True")
            if policy.app_id != page_tool.app_id:
                raise ValueError(f"Policy app_id {policy.app_id} does not match page tool app_id {page_tool.app_id}")
            if context.app_id != page_tool.app_id:
                raise ValueError(f"Context app_id {context.app_id} does not match page tool app_id {page_tool.app_id}")
            if context.page_id != page_tool.page_id:
                raise ValueError(
                    f"Context page_id {context.page_id} does not match page tool page_id {page_tool.page_id}"
                )
            fn = self._make_plsql_tool_fn(
                pool,
                policy,
                context,
                page_tool.package_procedure,
                is_mutating=page_tool.is_mutating,
                amount=amount,
                required_scheme=required_scheme,
            )

        tool_spec = page_tool.to_tool_spec(fn=fn)
        self.register_skill(page_tool.to_skill_spec(), tool_spec)
        self._page_tools[tool_spec.name] = page_tool
        return tool_spec

    def register_plsql_tool(
        self,
        package_procedure: str,
        description: str,
        input_schema: dict[str, Any],
        policy: ApexAccessPolicy,
        pool: OraclePoolLike,
        context: ApexSessionContext,
        *,
        is_mutating: bool = False,
        amount: float = 0.0,
        required_scheme: str | None = None,
    ) -> Tool:
        """Register an executable Tool calling ``execute_plsql_process`` under APEX access policy."""
        fn = self._make_plsql_tool_fn(
            pool,
            policy,
            context,
            package_procedure,
            is_mutating=is_mutating,
            amount=amount,
            required_scheme=required_scheme,
        )
        return self._register_bound_tool(
            package_procedure.lower().replace(".", "_"), description, fn, input_schema, is_mutating=is_mutating
        )

    def register_ords_tool(
        self,
        service_alias: str,
        description: str,
        input_schema: dict[str, Any],
        policy: ApexAccessPolicy,
        *,
        method: ORDSRestMethod = "POST",
        bearer_token: str = "",
        context: ApexSessionContext | None = None,
        is_mutating: bool = False,
        amount: float = 0.0,
        required_scheme: str | None = None,
        auth_provider: ORDSAuthProvider | None = None,
    ) -> Tool:
        """Register an executable Tool calling ``execute_ords_rest`` with the requested HTTP verb."""
        normalized_method = _validate_rest_method(method)

        async def _ords_tool_fn(
            confirmation_token: str | None = None,
            etag: str | None = None,
            **payload: Any,
        ) -> dict[str, Any]:
            return await self.execute_ords_rest(
                policy,
                service_alias,
                payload,
                method=normalized_method,
                bearer_token=bearer_token,
                context=context,
                is_mutating=is_mutating,
                amount=amount,
                required_scheme=required_scheme,
                confirmation_token=confirmation_token,
                etag=etag,
                auth_provider=auth_provider,
            )

        return self._register_bound_tool(
            service_alias.lower().replace("/", "_"), description, _ords_tool_fn, input_schema, is_mutating=is_mutating
        )

    def build_agent_card(self) -> AgentCard:
        """Publish the A2A v1.0 AgentCard for this Oracle APEX gateway."""
        return AgentCard(
            name=self.agent_name,
            description="Vertebra Oracle APEX & ORDS Agent Gateway",
            supported_interfaces=(AgentInterface(url=self.endpoint_url),),
            skills=tuple(self._skills),
        )

    def build_mcp_tools(self) -> dict[str, Tool]:
        """Return the registered executable MCP tool definitions."""
        return {t.name: t for t in self._mcp_registry.list_tools()}

    async def execute_plsql_process(
        self,
        pool: OraclePoolLike,
        policy: ApexAccessPolicy,
        context: ApexSessionContext,
        package_procedure: str,
        binds: dict[str, Any],
        *,
        is_mutating: bool = False,
        amount: float = 0.0,
        required_scheme: str | None = None,
        confirmation_token: str | None = None,
        trace_id: str | None = None,
        span_id: str | None = None,
    ) -> dict[str, Any]:
        """Execute an Oracle APEX PL/SQL package/process inside a scoped APEX session."""
        _validate_plsql_identifier(package_procedure, binds)
        if not await self._authorize_and_confirm(
            policy,
            package_procedure.split(".", 1)[0],
            package_procedure,
            binds,
            is_mutating=is_mutating,
            amount=amount,
            required_scheme=required_scheme,
            confirmation_token=confirmation_token,
        ):
            return {
                "status": "confirmation_required",
                "reason": "Human-in-the-loop AsyncConfirmationGate approval required",
                "package_procedure": package_procedure,
            }

        scoped_ctx = msgspec.structs.replace(
            context,
            app_id=policy.app_id,
            workspace_id=policy.workspace_id if policy.workspace_id is not None else context.workspace_id,
        )
        bind_clauses = ", ".join(f"{k} => :{k}" for k in binds)
        async with ApexSessionManager.acquire_scoped(
            pool,
            scoped_ctx,
            trace_id=trace_id,
            span_id=span_id,
            module="VertebraAPEX",
            action=package_procedure[:64],
        ) as conn:
            await conn.execute(f"BEGIN {package_procedure}({bind_clauses}); END;", binds)
        return {
            "status": "executed",
            "package_procedure": package_procedure,
            "app_id": policy.app_id,
            "workspace_id": scoped_ctx.workspace_id,
        }

    async def execute_ords_rest(
        self,
        policy: ApexAccessPolicy,
        service_alias: str,
        payload: dict[str, Any],
        *,
        method: ORDSRestMethod = "POST",
        query_params: Mapping[str, Any] | None = None,
        etag: str | None = None,
        bearer_token: str = "",
        context: ApexSessionContext | None = None,
        is_mutating: bool = False,
        amount: float = 0.0,
        required_scheme: str | None = None,
        confirmation_token: str | None = None,
        auth_provider: ORDSAuthProvider | None = None,
    ) -> dict[str, Any]:
        """Execute an Oracle ORDS REST endpoint or 26ai Duality View action using any supported HTTP verb."""
        normalized_method = _validate_rest_method(method)
        if etag is not None:
            validate_header_value(etag, "If-Match ETag")
        if not await self._authorize_and_confirm(
            policy,
            service_alias,
            service_alias,
            payload,
            is_mutating=is_mutating,
            amount=amount,
            required_scheme=required_scheme,
            confirmation_token=confirmation_token,
        ):
            return {"status": "confirmation_required", "service_alias": service_alias}

        base_headers: dict[str, str] = {"X-APEX-App-Id": str(policy.app_id)}
        if token := bearer_token.strip():
            validate_header_value(token, "bearer_token")
            base_headers["Authorization"] = f"Bearer {token}"
        if etag is not None:
            base_headers["If-Match"] = etag.strip()
        if policy.workspace_id is not None:
            base_headers["X-APEX-Workspace-Id"] = str(policy.workspace_id)
        if context is not None:
            validate_header_value(context.app_user, "X-APEX-User")
            base_headers["X-APEX-Session-Id"] = str(context.session_id)
            base_headers["X-APEX-User"] = context.app_user.strip()

        effective_auth = auth_provider if auth_provider is not None else self._auth_provider
        if self._custom_ords_transport is not None:
            if effective_auth is not None:
                auth_headers = await effective_auth.get_headers()
                headers = merge_headers_ci(auth_headers, base_headers)
            else:
                headers = merge_headers_ci(base_headers)
            return await self._custom_ords_transport(service_alias, payload, headers)

        return await self._default_ords_request(
            normalized_method,
            service_alias,
            payload,
            base_headers,
            query_params=query_params,
            auth_provider=effective_auth,
        )

    def _register_bound_tool(
        self,
        tool_name: str,
        description: str,
        fn: Callable[..., Any],
        input_schema: dict[str, Any],
        *,
        is_mutating: bool,
    ) -> Tool:
        tool = Tool(
            name=tool_name,
            description=description,
            fn=fn,
            input_schema=_with_confirmation_token_schema(input_schema, is_mutating=is_mutating),
            requires_confirmation=is_mutating,
        )
        self.register_skill(AgentSkill(id=tool_name, name=tool_name, description=description, tags=("apex",)), tool)
        return tool

    def _make_plsql_tool_fn(
        self,
        pool: OraclePoolLike,
        policy: ApexAccessPolicy,
        context: ApexSessionContext,
        package_procedure: str,
        *,
        is_mutating: bool,
        amount: float,
        required_scheme: str | None,
    ) -> Callable[..., Any]:
        async def _plsql_tool_fn(confirmation_token: str | None = None, **binds: Any) -> dict[str, Any]:
            return await self.execute_plsql_process(
                pool,
                policy,
                context,
                package_procedure,
                binds,
                is_mutating=is_mutating,
                amount=amount,
                required_scheme=required_scheme,
                confirmation_token=confirmation_token,
            )

        return _plsql_tool_fn

    async def _authorize_and_confirm(
        self,
        policy: ApexAccessPolicy,
        policy_target: str,
        gate_target: str,
        payload: dict[str, Any],
        *,
        is_mutating: bool,
        amount: float,
        required_scheme: str | None,
        confirmation_token: str | None,
    ) -> bool:
        decision = self.policy_evaluator.evaluate(
            policy, policy_target, is_mutating=is_mutating, amount=amount, required_scheme=required_scheme
        )
        if not decision.allowed:
            raise PermissionError(decision.reason)
        if decision.requires_confirmation:
            return await self.confirmation_gate.consume(confirmation_token, target=gate_target, payload=payload)
        return True

    def _resolve_ords_url(self, service_alias: str) -> str:
        if service_alias.startswith(("https://", "http://")):
            return service_alias
        if self.ords_base_url is None:
            raise UnsupportedBackendError(
                "ApexGateway.execute_ords_rest requires ords_base_url or an explicit ords_transport "
                f"for relative service_alias {service_alias!r}"
            )
        return f"{self.ords_base_url}/{service_alias.lstrip('/')}"

    async def _default_ords_request(
        self,
        method: ORDSRestMethod,
        service_alias: str,
        payload: dict[str, Any],
        base_headers: dict[str, str],
        *,
        query_params: Mapping[str, Any] | None,
        auth_provider: ORDSAuthProvider | None,
    ) -> dict[str, Any]:
        target_url = self._resolve_ords_url(service_alias)
        effective_query: dict[str, Any] = {}
        if query_params is not None:
            effective_query.update(query_params)
        elif method not in _BODY_REST_METHODS and payload:
            effective_query.update(payload)

        if effective_query:
            sep = "&" if "?" in target_url else "?"
            target_url = f"{target_url}{sep}{urllib.parse.urlencode(effective_query, doseq=True)}"

        send_body = method in _BODY_REST_METHODS
        body_bytes = encode_json_bytes(payload) if send_body else None

        if self._closed:
            raise RuntimeError("ApexGateway is closed")
        client = self._http_client
        if client is None:
            with self._client_lock:
                if self._closed:
                    raise RuntimeError("ApexGateway is closed")
                client = self._http_client
                if client is None:
                    owned = AsyncHttpClient(follow_redirects=False)
                    self._http_client = owned
                    self._owned_http_client = owned
                    client = owned

        method_headers: dict[str, str] = {"Accept": "application/json"}
        if send_body:
            method_headers["Content-Type"] = "application/json"

        for attempt in range(2):
            failed_gen: int | None = None
            if auth_provider is not None:
                auth_headers, failed_gen = await get_auth_headers_and_gen(auth_provider)
                headers = (
                    merge_headers_ci(method_headers, auth_headers, base_headers)
                    if attempt == 0
                    else merge_headers_ci(method_headers, base_headers, auth_headers)
                )
            else:
                headers = merge_headers_ci(method_headers, base_headers)

            resp = await client.request(method, target_url, headers=headers, body=body_bytes)
            status = int(resp.status)
            resp_headers = dict(resp.headers)
            raw_content = bytes(resp.content)
            if (
                status == 401
                and attempt == 0
                and auth_provider is not None
                and await notify_unauthorized(auth_provider, failed_gen)
            ):
                continue
            if not 200 <= status < 300:
                raise build_ords_error(method, target_url, status, resp_headers, raw_content)
            if not raw_content:
                return {}
            decoded = decode_json(raw_content)
            return decoded if isinstance(decoded, dict) else {"data": decoded}

        raise ORDSError(status_code=401, method=method, url=target_url)


def _deny_policy(reason: str) -> ApexPolicyDecision:
    return ApexPolicyDecision(allowed=False, requires_confirmation=False, reason=reason)


def _is_valid_nonnegative_number(value: Any) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value) and value >= 0.0


def _validate_rest_method(method: str) -> ORDSRestMethod:
    raw: Any = method
    normalized = raw.upper() if isinstance(raw, str) else ""
    if normalized == "GET":
        return "GET"
    if normalized == "POST":
        return "POST"
    if normalized == "PUT":
        return "PUT"
    if normalized == "PATCH":
        return "PATCH"
    if normalized == "DELETE":
        return "DELETE"
    raise ValueError(f"Unsupported ORDS REST HTTP method: {method!r}; expected one of {sorted(_ALLOWED_REST_METHODS)}")


def _with_confirmation_token_schema(input_schema: dict[str, Any], *, is_mutating: bool) -> dict[str, Any]:
    schema = dict(input_schema)
    if not is_mutating:
        return schema
    raw_props = schema.get("properties")
    props = dict(raw_props) if isinstance(raw_props, dict) else {}
    props.setdefault("confirmation_token", {"type": "string"})
    schema["properties"] = props
    if isinstance(schema.get("required"), list):
        schema["required"] = [field for field in schema["required"] if field != "confirmation_token"]
    return schema


def _dry_run_page_tool_fn(**_kwargs: Any) -> dict[str, Any]:
    return {"status": "dry_run"}


def _validate_plsql_identifier(procedure_name: str, binds: dict[str, Any]) -> None:
    if not _PLSQL_PROC_RE.match(procedure_name):
        raise ValueError(f"Invalid PL/SQL package procedure identifier: {procedure_name!r}")
    for key in binds:
        if not _BIND_NAME_RE.match(key):
            raise ValueError(f"Invalid PL/SQL bind variable identifier: {key!r}")
