"""Oracle APEX & ORDS MCP tool and A2A skill gateway with confirmation gates."""

import math
import re
from collections.abc import Awaitable, Callable
from typing import Any

import msgspec

from vertebra.agent.a2a.models import AgentCard, AgentInterface, AgentSkill
from vertebra.agent.confirmation import AsyncConfirmationGate, SyncConfirmationGate
from vertebra.agent.core.schema import Tool
from vertebra.agent.mcp.registry import ToolRegistry
from vertebra.extensions.apex.session import (
    ApexSessionContext,
    OraclePoolLike,
    OracleSessionManager,
)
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
    "ORDSRestTransport",
    "SyncConfirmationGate",
)


type ORDSRestTransport = Callable[
    [str, dict[str, Any], dict[str, str]],
    Awaitable[dict[str, Any]],
]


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
        if not _PLSQL_PROC_RE.match(self.package_procedure):
            msg = f"Invalid PL/SQL package procedure identifier: {self.package_procedure!r}"
            raise ValueError(msg)

    def to_tool_spec(self, fn: Callable[..., Any] | None = None) -> Tool:
        """Build an executable ``Tool`` for this APEX page process."""
        props: dict[str, Any] = {item: {"type": "string"} for item in self.page_items}
        if self.is_mutating:
            props["confirmation_token"] = {"type": "string"}
        return Tool(
            name=f"apex_p{self.page_id}_{self.process_name.lower()}",
            description=self.description or f"APEX Page {self.page_id} process {self.process_name}",
            fn=fn or _dry_run_page_tool_fn,
            input_schema={
                "type": "object",
                "properties": props,
                "required": list(self.page_items),
            },
            requires_confirmation=self.is_mutating,
        )

    def to_skill_spec(self) -> AgentSkill:
        """Build an ``AgentSkill`` for this APEX page process."""
        tool_name = f"apex_p{self.page_id}_{self.process_name.lower()}"
        return AgentSkill(
            id=tool_name,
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
        if not _is_valid_nonnegative_number(self.max_mutation_amount):
            msg = f"max_mutation_amount must be a finite nonnegative number, got {self.max_mutation_amount!r}"
            raise ValueError(msg)


class ApexPolicyDecision(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Outcome of evaluating an APEX or ORDS tool invocation against ``ApexAccessPolicy``."""

    allowed: bool
    requires_confirmation: bool
    reason: str


class ApexPolicyEvaluator:
    """Evaluates whether an ``ApexAccessPolicy`` permits executing a PL/SQL process or ORDS service."""

    __slots__ = ("confirmation_threshold",)

    def __init__(self, *, confirmation_threshold: float = 10000.0) -> None:
        if not _is_valid_nonnegative_number(confirmation_threshold):
            msg = f"confirmation_threshold must be a finite nonnegative number, got {confirmation_threshold!r}"
            raise ValueError(msg)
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
            return ApexPolicyDecision(
                allowed=False,
                requires_confirmation=False,
                reason=f"Invalid amount {amount!r}: must be a finite nonnegative number",
            )
        if required_scheme is not None and required_scheme not in policy.authorization_schemes:
            return ApexPolicyDecision(
                allowed=False,
                requires_confirmation=False,
                reason=f"Missing APEX authorization scheme '{required_scheme}'",
            )
        normalized = target_name.upper()
        allowed_upper = {pkg.upper() for pkg in policy.allowed_targets}
        if not allowed_upper or normalized not in allowed_upper:
            return ApexPolicyDecision(
                allowed=False,
                requires_confirmation=False,
                reason=f"Target '{target_name}' is not permitted for app_id={policy.app_id}",
            )
        if amount > policy.max_mutation_amount:
            return ApexPolicyDecision(
                allowed=False,
                requires_confirmation=False,
                reason=f"Amount {amount} exceeds max_mutation_amount {policy.max_mutation_amount}",
            )
        needs_confirm = is_mutating or (amount >= self.confirmation_threshold)
        return ApexPolicyDecision(
            allowed=True,
            requires_confirmation=needs_confirm,
            reason="Permitted by APEX access policy",
        )


class ApexGateway:
    """Exposes Oracle APEX page processes, regions, and ORDS services as MCP tools and A2A skills."""

    __slots__ = (
        "_http_client",
        "_mcp_registry",
        "_ords_transport",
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
    ) -> None:
        self.agent_name = agent_name
        self.endpoint_url = endpoint_url
        self.policy_evaluator = policy_evaluator or ApexPolicyEvaluator()
        self.confirmation_gate = confirmation_gate or AsyncConfirmationGate()
        self.ords_base_url = ords_base_url.rstrip("/") if ords_base_url else None
        self._http_client: AsyncHttpRequester | None = http_client
        self._owned_http_client: AsyncHttpClient | None = None
        self._ords_transport: ORDSRestTransport = (
            ords_transport if ords_transport is not None else self._default_ords_transport
        )
        self._mcp_registry = ToolRegistry()
        self._skills: list[AgentSkill] = []
        self._page_tools: dict[str, ApexPageToolSpec] = {}

    async def aclose(self) -> None:
        """Close any internally created HTTP client."""
        if self._owned_http_client is not None and not self._owned_http_client.closed:
            self._owned_http_client.close()

    def register_skill(self, skill: AgentSkill, tool_spec: Any) -> None:
        """Register an APEX/ORDS capability as both an A2A skill and an MCP tool."""
        if isinstance(tool_spec, Tool):
            tool = tool_spec
        elif hasattr(tool_spec, "name"):
            adapter_fn = getattr(tool_spec, "fn", None)
            if not callable(adapter_fn):
                msg = f"Tool adapter for {tool_spec.name!r} must provide a callable fn"
                raise ValueError(msg)
            tool = Tool(
                name=tool_spec.name,
                description=getattr(tool_spec, "description", ""),
                fn=adapter_fn,
                input_schema=getattr(tool_spec, "input_schema", {}),
                requires_confirmation=bool(getattr(tool_spec, "requires_confirmation", False)),
            )
        else:
            msg = "tool_spec must be a Tool or expose a name and callable fn"
            raise ValueError(msg)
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
        bound_count = sum(1 for binding in (policy, pool, context) if binding is not None)
        if dry_run:
            if bound_count != 0:
                msg = "dry_run=True cannot be combined with policy, pool, or context bindings"
                raise ValueError(msg)
            fn: Callable[..., Any] = _dry_run_page_tool_fn
        else:
            if policy is None or pool is None or context is None:
                msg = "register_page_tool requires policy, pool, and context unless dry_run=True"
                raise ValueError(msg)
            if policy.app_id != page_tool.app_id:
                msg = f"Policy app_id {policy.app_id} does not match page tool app_id {page_tool.app_id}"
                raise ValueError(msg)
            if context.app_id != page_tool.app_id:
                msg = f"Context app_id {context.app_id} does not match page tool app_id {page_tool.app_id}"
                raise ValueError(msg)
            if context.page_id != page_tool.page_id:
                msg = f"Context page_id {context.page_id} does not match page tool page_id {page_tool.page_id}"
                raise ValueError(msg)
            bound_policy = policy
            bound_pool = pool
            bound_ctx = context

            async def _page_tool_fn(confirmation_token: str | None = None, **binds: Any) -> dict[str, Any]:
                return await self.execute_plsql_process(
                    bound_pool,
                    bound_policy,
                    bound_ctx,
                    page_tool.package_procedure,
                    binds,
                    is_mutating=page_tool.is_mutating,
                    amount=amount,
                    required_scheme=required_scheme,
                    confirmation_token=confirmation_token,
                )

            fn = _page_tool_fn

        tool_spec = page_tool.to_tool_spec(fn=fn)
        skill_spec = page_tool.to_skill_spec()
        self.register_skill(skill_spec, tool_spec)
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
        """Register an executable Tool calling execute_plsql_process under APEX access policy."""
        tool_name = package_procedure.lower().replace(".", "_")
        resolved_schema = _with_confirmation_token_schema(input_schema, is_mutating=is_mutating)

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

        tool = Tool(
            name=tool_name,
            description=description,
            fn=_plsql_tool_fn,
            input_schema=resolved_schema,
            requires_confirmation=is_mutating,
        )
        skill = AgentSkill(
            id=tool_name,
            name=tool_name,
            description=description,
            tags=("apex",),
        )
        self.register_skill(skill, tool)
        return tool

    def register_ords_tool(
        self,
        service_alias: str,
        description: str,
        input_schema: dict[str, Any],
        policy: ApexAccessPolicy,
        *,
        bearer_token: str = "",
        context: ApexSessionContext | None = None,
        is_mutating: bool = False,
        amount: float = 0.0,
        required_scheme: str | None = None,
    ) -> Tool:
        """Register an executable Tool calling execute_ords_rest under APEX access policy."""
        tool_name = service_alias.lower().replace("/", "_")
        resolved_schema = _with_confirmation_token_schema(input_schema, is_mutating=is_mutating)

        async def _ords_tool_fn(confirmation_token: str | None = None, **payload: Any) -> dict[str, Any]:
            return await self.execute_ords_rest(
                policy,
                service_alias,
                payload,
                bearer_token=bearer_token,
                context=context,
                is_mutating=is_mutating,
                amount=amount,
                required_scheme=required_scheme,
                confirmation_token=confirmation_token,
            )

        tool = Tool(
            name=tool_name,
            description=description,
            fn=_ords_tool_fn,
            input_schema=resolved_schema,
            requires_confirmation=is_mutating,
        )
        skill = AgentSkill(
            id=tool_name,
            name=tool_name,
            description=description,
            tags=("apex",),
        )
        self.register_skill(skill, tool)
        return tool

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
        pkg_name = package_procedure.split(".", 1)[0]
        decision = self.policy_evaluator.evaluate(
            policy,
            pkg_name,
            is_mutating=is_mutating,
            amount=amount,
            required_scheme=required_scheme,
        )
        if not decision.allowed:
            raise PermissionError(decision.reason)
        if decision.requires_confirmation and not await self.confirmation_gate.consume(
            confirmation_token,
            target=package_procedure,
            payload=binds,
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
        plsql = f"BEGIN {package_procedure}({bind_clauses}); END;"
        async with OracleSessionManager.acquire_scoped(
            pool,
            scoped_ctx,
            trace_id=trace_id,
            span_id=span_id,
            module="VertebraAPEX",
            action=package_procedure[:64],
        ) as conn:
            await conn.execute(plsql, binds)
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
        bearer_token: str = "",
        context: ApexSessionContext | None = None,
        is_mutating: bool = False,
        amount: float = 0.0,
        required_scheme: str | None = None,
        confirmation_token: str | None = None,
    ) -> dict[str, Any]:
        """Execute an Oracle ORDS REST endpoint or 26ai Duality View action with policy checks."""
        decision = self.policy_evaluator.evaluate(
            policy,
            service_alias,
            is_mutating=is_mutating,
            amount=amount,
            required_scheme=required_scheme,
        )
        if not decision.allowed:
            raise PermissionError(decision.reason)
        if decision.requires_confirmation and not await self.confirmation_gate.consume(
            confirmation_token,
            target=service_alias,
            payload=payload,
        ):
            return {
                "status": "confirmation_required",
                "service_alias": service_alias,
            }
        headers: dict[str, str] = {
            "X-APEX-App-Id": str(policy.app_id),
        }
        token = bearer_token.strip()
        if token:
            headers["Authorization"] = f"Bearer {token}"
        if policy.workspace_id is not None:
            headers["X-APEX-Workspace-Id"] = str(policy.workspace_id)
        if context is not None:
            headers["X-APEX-Session-Id"] = str(context.session_id)
            headers["X-APEX-User"] = context.app_user
        return await self._ords_transport(service_alias, payload, headers)

    def _resolve_ords_url(self, service_alias: str) -> str:
        if service_alias.startswith(("https://", "http://")):
            return service_alias
        if self.ords_base_url is None:
            msg = (
                "ApexGateway.execute_ords_rest requires ords_base_url or an explicit ords_transport "
                f"for relative service_alias {service_alias!r}"
            )
            raise UnsupportedBackendError(msg)
        return f"{self.ords_base_url}/{service_alias.lstrip('/')}"

    async def _default_ords_transport(
        self,
        service_alias: str,
        payload: dict[str, Any],
        headers: dict[str, str],
    ) -> dict[str, Any]:
        target_url = self._resolve_ords_url(service_alias)
        client = self._http_client
        if client is None:
            owned = AsyncHttpClient(follow_redirects=False)
            self._http_client = owned
            self._owned_http_client = owned
            client = owned
        request_headers: dict[str, str] = {
            "Content-Type": "application/json",
            "Accept": "application/json",
            **headers,
        }
        resp = await client.request(
            "POST",
            target_url,
            headers=request_headers,
            body=encode_json_bytes(payload),
        )
        status = int(resp.status)
        if status >= 400:
            raise RuntimeError(f"ORDS REST POST returned HTTP {status}")
        if not resp.content:
            return {}
        decoded = decode_json(resp.content)
        return decoded if isinstance(decoded, dict) else {"data": decoded}


_PLSQL_PROC_RE = re.compile(r"^[A-Za-z][A-Za-z0-9_$#]{0,63}(\.[A-Za-z][A-Za-z0-9_$#]{0,63}){1,2}$")
_BIND_NAME_RE = re.compile(r"^[A-Za-z][A-Za-z0-9_$#]{0,63}$")


def _is_valid_nonnegative_number(value: Any) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value) and value >= 0.0


def _with_confirmation_token_schema(input_schema: dict[str, Any], *, is_mutating: bool) -> dict[str, Any]:
    schema = dict(input_schema)
    if not is_mutating:
        return schema
    raw_props = schema.get("properties")
    props = dict(raw_props) if isinstance(raw_props, dict) else {}
    props.setdefault("confirmation_token", {"type": "string"})
    schema["properties"] = props
    if "required" in schema and isinstance(schema["required"], list):
        schema["required"] = [field for field in schema["required"] if field != "confirmation_token"]
    return schema


def _dry_run_page_tool_fn(**_kwargs: Any) -> dict[str, Any]:
    return {"status": "dry_run"}


def _validate_plsql_identifier(procedure_name: str, binds: dict[str, Any]) -> None:
    if not _PLSQL_PROC_RE.match(procedure_name):
        msg = f"Invalid PL/SQL package procedure identifier: {procedure_name!r}"
        raise ValueError(msg)
    for key in binds:
        if not _BIND_NAME_RE.match(key):
            msg = f"Invalid PL/SQL bind variable identifier: {key!r}"
            raise ValueError(msg)
