"""Unit tests for layered auth policies, generic Principal, AuthorizationSnapshot, controllers, and DI-in-Guards."""

import asyncio
from collections.abc import AsyncIterator, Iterator
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Annotated, Any, ClassVar

import msgspec
import pytest

from vertebra._vertebra import Request
from vertebra._vertebra._testing import TestResponseSink as NativeSink
from vertebra.di import Dependency, DIContext, DIRegistrationError, NamedDependency, Provider, TypeDependency
from vertebra.framework.app import Vertebra
from vertebra.framework.exceptions import NotAuthorizedException
from vertebra.framework.openapi import OpenAPISpecBuilder
from vertebra.framework.params import FromHeader, JSONBody
from vertebra.framework.routing.router import Route, Router, get, post
from vertebra.framework.security import (
    NoCredentials,
    PermissionDeniedError,
    Principal,
    SecurityContext,
    requires_capability,
    requires_role,
    requires_scope,
    requires_tenant,
)
from vertebra.framework.security.guards import PublicController, SecureController
from vertebra.framework.security.policy import (
    AUTH_OPT_KEY,
    RUNTIME_PLAN_OPT_KEY,
    Authenticated,
    AuthenticationMechanism,
    AuthenticationPolicy,
    ExcludePolicy,
    InvalidCredentials,
    MechanismPolicy,
    MechanismRequirement,
    OptionalPolicy,
    PresentedCredential,
    PublicPolicy,
    SecurityRuntimePlan,
    VerificationUnavailable,
    all_of,
    any_of,
    at_least,
    exclude,
    mechanism,
    optional,
    public,
    required,
)
from vertebra.framework.security.principal import (
    AssuranceTrait,
    AuthenticationEvidence,
    AuthorizationDecision,
    AuthorizationPredicate,
    AuthorizationSnapshot,
    CredentialRestrictions,
    CurrentUser,
    ResourcePermission,
    requires_all_of,
    requires_any_of,
    requires_assurance,
    requires_at_least,
    requires_authenticated,
    requires_one_of,
    requires_resource_permission,
    requires_tenant_role,
    resolve_authorization,
)
from vertebra.server.dispatch import guards as _guards
from vertebra.server.dispatch.batch import BatchDispatchPlan, dispatch_batch
from vertebra.server.dispatch.handlers import HandlerSpec, compile_handler_spec
from vertebra.testing import SyncTestClient
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.serializers import decode_json, encode_json_bytes


@dataclass(frozen=True)
class _DemoUser:
    id: str
    email: str
    active: bool = True


class _Payload(msgspec.Struct):
    count: int


def _spec_for(app: Vertebra, path: str, method: str = "GET") -> HandlerSpec:
    hid = next(hid for hid, info in app.handler_index.items() if info.path == path and info.method == method.upper())
    return compile_handler_spec(app._handlers[hid])


def _req(
    path: str,
    *,
    method: str = "GET",
    headers: dict[str, str] | None = None,
    body: bytes | None = None,
    path_params: dict[str, str] | None = None,
    request_id: int = 1,
) -> Request:
    header_pairs = list(headers.items()) if headers else None
    return Request.from_parts(
        method,
        path,
        body=body,
        request_id=request_id,
        headers=header_pairs,
        path_params=path_params,
    )


def _dispatch_one(spec: HandlerSpec, request: Request) -> Any:
    submitted: list[Any] = []
    if spec.is_async:
        plan = BatchDispatchPlan(async_native=[(0, request, spec)])
        loop_responses: list[Any] = []

        async def _run() -> None:
            try:
                raw = await spec.invoker(request)
                loop_responses.append((200, raw))
            except NotAuthorizedException as exc:
                loop_responses.append((exc.status_code, exc.detail))
            except PermissionDeniedError as exc:
                loop_responses.append((exc.status_code, exc.detail))

        asyncio.run(_run())
        return loop_responses[0]

    plan = BatchDispatchPlan(sync_native=[(0, request, spec)])
    with NativeSink() as sink:
        dispatch_batch(plan, [], None)
        submitted = sink.responses
    assert len(submitted) == 1
    return submitted[0]


def test_authentication_policy_strict_validation_and_combinators() -> None:
    """Verify closed AuthenticationPolicy constructors, strict bool validation, outcomes, and invalid nesting."""
    assert AUTH_OPT_KEY == "auth"
    assert RUNTIME_PLAN_OPT_KEY == "__vertebra_security_plan__"

    pub_default = public()
    pub_csrf = public(issue_csrf_cookie=True)
    assert isinstance(pub_default, PublicPolicy)
    assert isinstance(pub_default, AuthenticationPolicy)
    assert pub_default.issue_csrf_cookie is False
    assert pub_csrf.issue_csrf_cookie is True

    non_bool_int: Any = 1
    non_bool_str: Any = "true"
    with pytest.raises(ImproperConfigurationError):
        public(issue_csrf_cookie=non_bool_int)
    with pytest.raises(ImproperConfigurationError):
        PublicPolicy(issue_csrf_cookie=non_bool_str)

    exc_policy = exclude()
    assert isinstance(exc_policy, ExcludePolicy)

    mech_req = mechanism("oauth", "read:user", "read:user", "email")
    assert mech_req == MechanismRequirement(name="oauth", scopes=("read:user", "email"))

    default_req = required()
    assert isinstance(default_req, MechanismPolicy)
    assert default_req.mode == "required"
    assert default_req.requirements == ()
    assert default_req.minimum == 1

    named_req = required("session", mech_req)
    assert named_req.minimum == 2
    assert tuple(r.name for r in named_req.requirements) == ("session", "oauth")

    either = any_of("session", "api-key")
    assert either.mode == "any_of"
    assert either.minimum == 1

    both = all_of("api-key", "service-jwt")
    assert both.mode == "all_of"
    assert both.minimum == 2

    threshold = at_least(2, "session", "api-key", "service-jwt")
    assert threshold.mode == "at_least"
    assert threshold.minimum == 2

    opt_policy = optional(either)
    assert isinstance(opt_policy, OptionalPolicy)
    assert opt_policy.policy == either

    with pytest.raises(ImproperConfigurationError):
        optional(opt_policy)
    with pytest.raises(ImproperConfigurationError):
        optional(public())
    with pytest.raises(ImproperConfigurationError):
        optional(exclude())
    with pytest.raises(ImproperConfigurationError):
        any_of()
    with pytest.raises(ImproperConfigurationError):
        all_of()
    with pytest.raises(ImproperConfigurationError):
        at_least(0, "session")
    with pytest.raises(ImproperConfigurationError):
        at_least(3, "session", "api-key")
    with pytest.raises(ImproperConfigurationError):
        at_least(True, "session")
    with pytest.raises(ImproperConfigurationError):
        all_of("session", "session")
    bad_req: Any = requires_role("admin")
    with pytest.raises(ImproperConfigurationError):
        any_of(bad_req)

    presented = PresentedCredential(value="tok-123", slot="authorization", mechanism="bearer")
    authed = Authenticated(principal=Principal(subject="u-1"))
    invalid = InvalidCredentials()
    unavail = VerificationUnavailable(retry_after=30)
    assert presented.value == "tok-123"
    assert authed.principal.subject == "u-1"
    assert invalid.code == "invalid_credentials"
    assert unavail.code == "verification_unavailable"
    assert unavail.retry_after == 30

    outcome_no_cred = NoCredentials()
    assert isinstance(outcome_no_cred, Exception)
    with pytest.raises(NoCredentials):
        raise NoCredentials("absent")

    plan = SecurityRuntimePlan(
        policy=either,
        csrf_required=True,
        issue_csrf_cookie=False,
        csrf_exempt_header_credentials=True,
        alternatives=((MechanismRequirement(name="session"),), (MechanismRequirement(name="api-key"),)),
        policy_fingerprint="fp-1",
        is_public=False,
        is_excluded=False,
        is_optional=False,
    )
    assert plan.csrf_required is True
    assert plan.csrf_exempt_header_credentials is True


def test_authentication_mechanism_mutual_exclusion_and_cookie_scheme_rejection() -> None:
    """Verify AuthenticationMechanism enforces session_capable/header_credential mutual exclusion and OpenAPI checks."""

    def _auth(_req: Request) -> NoCredentials:
        return NoCredentials()

    session_mech = AuthenticationMechanism(
        name="session",
        authenticate=_auth,
        session_capable=True,
        security_scheme={"type": "apiKey", "in": "cookie", "name": "sid"},
        security_scheme_name="SessionCookie",
        security_scheme_in="cookie",
    )
    assert session_mech.session_capable is True
    assert session_mech.header_credential is False

    header_mech = AuthenticationMechanism(
        name="api-key",
        authenticate=_auth,
        header_credential=True,
        security_scheme={"type": "apiKey", "in": "header", "name": "X-API-Key"},
        security_scheme_name="ApiKey",
        security_scheme_in="header",
    )
    assert header_mech.header_credential is True

    with pytest.raises(ImproperConfigurationError):
        AuthenticationMechanism(
            name="both",
            authenticate=_auth,
            session_capable=True,
            header_credential=True,
        )

    with pytest.raises(ImproperConfigurationError):
        AuthenticationMechanism(
            name="bad-cookie-in",
            authenticate=_auth,
            header_credential=True,
            security_scheme_in="cookie",
        )

    with pytest.raises(ImproperConfigurationError):
        AuthenticationMechanism(
            name="bad-cookie-scheme",
            authenticate=_auth,
            header_credential=True,
            security_scheme={"type": "apiKey", "in": "cookie", "name": "sid"},
        )

    with pytest.raises(ImproperConfigurationError):
        AuthenticationMechanism(
            name="bad-litestar-cookie-scheme",
            authenticate=_auth,
            header_credential=True,
            security_scheme={"type": "apiKey", "security_scheme_in": "cookie", "name": "sid"},
        )


def test_controllers_and_auth_layering_innermost_wins_and_conflict_rejection() -> None:
    """Verify SecureController, PublicController, app->router->controller->route layering, and conflict errors."""

    class HealthController(PublicController):
        path = "/health"

        @get("/")
        def check(self) -> dict[str, bool]:
            return {"ok": True}

        @get("/secure", auth=required("ops"))
        def secure_check(self) -> dict[str, bool]:
            return {"ok": True}

    class OrdersController(SecureController):
        path = "/orders"
        auth: ClassVar[AuthenticationPolicy | None] = required("session")

        @get("/")
        def list_orders(self) -> list[str]:
            return []

        @get("/public", auth=public(issue_csrf_cookie=True))
        def public_orders(self) -> list[str]:
            return []

    @get("/inherited")
    def router_inherited() -> dict[str, str]:
        return {"ok": "router"}

    @get("/override", auth=exclude())
    def route_override() -> dict[str, str]:
        return {"ok": "route"}

    api_router = Router(
        path="/api",
        auth=any_of("session", "api-key"),
        route_handlers=[OrdersController, router_inherited, route_override],
    )

    @get("/app-default")
    def app_default() -> dict[str, str]:
        return {"ok": "app"}

    app = Vertebra(
        auth=required("default-jwt"),
        route_handlers=[HealthController, api_router, app_default],
    )

    @app.get("/app-direct", auth=optional(required("session")))
    def app_direct() -> dict[str, str]:
        return {"ok": "direct"}

    routes_by_path = {route.path: route for route in app.routes}
    assert routes_by_path["/app-default"].opt["auth"] == required("default-jwt")
    assert routes_by_path["/app-direct"].opt["auth"] == optional(required("session"))
    assert routes_by_path["/health"].opt["auth"] == public()
    assert routes_by_path["/health/secure"].opt["auth"] == required("ops")
    assert routes_by_path["/api/inherited"].opt["auth"] == any_of("session", "api-key")
    assert routes_by_path["/api/override"].opt["auth"] == exclude()
    assert routes_by_path["/api/orders"].opt["auth"] == required("session")
    assert routes_by_path["/api/orders/public"].opt["auth"] == public(issue_csrf_cookie=True)

    with pytest.raises(ImproperConfigurationError):
        Route(method="GET", path="/dup", handler=app_default, auth=public(), opt={"auth": public()})

    with pytest.raises(ImproperConfigurationError):
        get("/dup", auth=public(), opt={"auth": required()})(app_default)

    with pytest.raises(ImproperConfigurationError):
        Router(path="/dup", auth=public(), opt={"auth": required()})

    with pytest.raises(ImproperConfigurationError):
        Vertebra(auth=public(), opt={"auth": required()})

    with pytest.raises(ImproperConfigurationError):
        app.get("/dup-app", auth=public(), opt={"auth": required()})(app_default)

    class ConflictingController(SecureController):
        path = "/bad"
        opt: ClassVar[dict[str, Any]] = {"auth": public()}

        @get("/")
        def index(self) -> str:
            return "no"

    with pytest.raises(ImproperConfigurationError):
        ConflictingController.get_routes()


@pytest.mark.parametrize("is_async", [False, True], ids=["sync", "async"])
def test_guard_binds_keyword_only_headers_and_dependencies(is_async: bool) -> None:
    """Guards consume typed headers and share their provider declarations with OpenAPI."""
    seen: list[tuple[str, int, int]] = []

    def read_limit(x_limit: FromHeader[int], x_token: FromHeader[str]) -> int:
        return x_limit if x_token == "ok" else 0

    def check(request: Request, *, x_key: FromHeader[int], limit: NamedDependency[int]) -> bool:
        seen.append((request.path, x_key, limit))
        return x_key < limit

    async def async_check(request: Request, *, x_key: FromHeader[int], limit: NamedDependency[int]) -> bool:
        return check(request, x_key=x_key, limit=limit)

    @get("/guarded", guards=(async_check if is_async else check,))
    def guarded(x_token: FromHeader[str]) -> str:
        return x_token

    app = Vertebra(
        route_handlers=[guarded],
        dependencies={"limit": Provider(read_limit, scope="request", sync_to_thread=False)},
    )
    with SyncTestClient(app) as client:
        response = client.get("/guarded", headers={"x-key": "5", "x-limit": "7", "x-token": "ok"})
    assert response.status_code == 200
    assert seen == [("/guarded", 5, 7)]
    operation = OpenAPISpecBuilder.from_app(app).build()["paths"]["/guarded"]["get"]
    assert sorted((p["name"], p["in"], p["required"]) for p in operation["parameters"]) == [
        ("x-key", "header", True),
        ("x-limit", "header", True),
        ("x-token", "header", True),
    ]


def test_guard_rejects_unbound_typed_parameters() -> None:
    """A typed argument without an explicit marker cannot silently receive a request."""

    def check(value: int) -> bool:
        return bool(value)

    @get("/invalid", guards=(check,))
    def guarded() -> str:
        return "ok"

    with pytest.raises(DIRegistrationError, match="value.*unsupported annotation"):
        _spec_for(Vertebra(route_handlers=[guarded]), "/invalid")


def test_generic_principal_and_current_user_in_sync_and_async_guards_and_handlers() -> None:
    """Verify Principal[User] and CurrentUser[User] resolve cleanly in both guards and handlers."""
    anon = Principal.anonymous()
    assert anon.id == ""
    assert anon.is_authenticated is False
    assert anon.has_user is False
    with pytest.raises(NotAuthorizedException, match="Authentication required"):
        anon.require_user()

    alice = _DemoUser(id="u-alice", email="alice@example.com")
    alice_principal: Principal[_DemoUser] = Principal(
        subject="u-alice",
        email="alice@example.com",
        display_name="Alice",
        user=alice,
        roles=frozenset({"editor"}),
    )
    assert alice_principal.id == "u-alice"
    assert alice_principal.is_authenticated is True
    assert alice_principal.has_user is True
    assert alice_principal.require_user() is alice

    def provide_principal(request: Request) -> Principal[_DemoUser]:
        if request.headers.get("x-user") == "alice":
            return alice_principal
        return Principal.anonymous()

    def provide_current_user(principal: TypeDependency[Principal[_DemoUser]]) -> _DemoUser:
        return principal.require_user()

    def sync_principal_guard(principal: Principal[_DemoUser]) -> bool:
        return principal.has_user and principal.require_user().active

    def sync_current_user_guard(user: CurrentUser[_DemoUser]) -> bool:
        return user.email.endswith("@example.com")

    async def async_principal_guard(principal: Principal[_DemoUser]) -> bool:
        return principal.id == "u-alice"

    async def async_current_user_guard(user: CurrentUser[_DemoUser]) -> bool:
        return user.id == "u-alice"

    @get("/sync-principal", guards=(sync_principal_guard,))
    def sync_principal_handler(principal: Principal[_DemoUser]) -> dict[str, str]:
        return {"id": principal.id, "email": principal.require_user().email}

    @get("/sync-user", guards=(sync_current_user_guard,))
    def sync_user_handler(user: CurrentUser[_DemoUser]) -> dict[str, str]:
        return {"id": user.id}

    @get("/async-both", guards=(async_principal_guard, async_current_user_guard))
    async def async_both_handler(
        principal: Principal[_DemoUser],
        user: CurrentUser[_DemoUser],
    ) -> dict[str, str]:
        return {"subject": principal.subject, "user": user.email}

    app = Vertebra(
        route_handlers=[sync_principal_handler, sync_user_handler, async_both_handler],
        dependencies={
            Principal: Provider(provide_principal, scope="request", sync_to_thread=False),
            "current_user": Provider(provide_current_user, scope="request", sync_to_thread=False),
        },
    )

    sync_prin_resp = _dispatch_one(
        _spec_for(app, "/sync-principal"), _req("/sync-principal", headers={"x-user": "alice"})
    )
    assert sync_prin_resp.status == 200
    assert decode_json(sync_prin_resp.body) == {"id": "u-alice", "email": "alice@example.com"}

    sync_prin_denied = _dispatch_one(_spec_for(app, "/sync-principal"), _req("/sync-principal"))
    assert sync_prin_denied.status == 403

    sync_user_resp = _dispatch_one(_spec_for(app, "/sync-user"), _req("/sync-user", headers={"x-user": "alice"}))
    assert sync_user_resp.status == 200
    assert decode_json(sync_user_resp.body) == {"id": "u-alice"}

    sync_user_unauth = _dispatch_one(_spec_for(app, "/sync-user"), _req("/sync-user"))
    assert sync_user_unauth.status == 401

    async_ok = _dispatch_one(_spec_for(app, "/async-both"), _req("/async-both", headers={"x-user": "alice"}))
    assert async_ok == (200, {"subject": "u-alice", "user": "alice@example.com"})

    async_denied = _dispatch_one(_spec_for(app, "/async-both"), _req("/async-both"))
    assert async_denied[0] == 403


def test_authorization_snapshot_and_route_seeds_in_guards_and_di() -> None:
    """Verify AuthorizationSnapshot and Route seeds resolve in guards, handlers, and request-scoped DI providers."""
    seen: dict[str, Any] = {}

    def provide_route_policy(route: Route) -> str:
        seen["provider_route"] = route.path
        auth_policy = route.opt.get("auth")
        return type(auth_policy).__name__ if auth_policy is not None else "none"

    def provide_security_context() -> SecurityContext:
        return SecurityContext(
            principal=Principal(subject="u-snap", roles=frozenset({"admin", "billing"})),
            restrictions=(CredentialRestrictions(roles=frozenset({"billing"})),),
        )

    def snapshot_and_route_guard(
        snapshot: AuthorizationSnapshot,
        ctx: DIContext,
    ) -> bool:
        seen["guard_roles"] = snapshot.roles
        seen["ctx_route"] = ctx.solve_sync(Route).path
        return "billing" in snapshot.roles and "admin" not in snapshot.roles

    @get("/snap", auth=required("session"), guards=(snapshot_and_route_guard,))
    def snap_handler(
        route: Route,
        policy_name: Annotated[str, Dependency("policy_name")],
    ) -> dict[str, str]:
        return {"path": route.path, "policy": policy_name}

    app = Vertebra(
        route_handlers=[snap_handler],
        dependencies={
            SecurityContext: Provider(provide_security_context, scope="request", sync_to_thread=False),
            "policy_name": Provider(provide_route_policy, scope="request", sync_to_thread=False),
        },
    )
    resp = _dispatch_one(_spec_for(app, "/snap"), _req("/snap"))
    assert resp.status == 200
    assert decode_json(resp.body) == {"path": "/snap", "policy": "MechanismPolicy"}
    assert seen["guard_roles"] == frozenset({"billing"})
    assert seen["ctx_route"] == "/snap"
    assert seen["provider_route"] == "/snap"


@pytest.mark.parametrize(
    ("allow", "expected_status", "expected_events"),
    [
        pytest.param(
            "yes",
            200,
            ["open:a", "open:b", "guard:a:b", "handler:a:b", "close:b", "close:a"],
            id="allowed-shared-single-instance",
        ),
        pytest.param(
            "no",
            403,
            ["open:a", "open:b", "guard:a:b", "close:b", "close:a"],
            id="rejected-lifo-teardown",
        ),
    ],
)
def test_shared_request_sync_generator_di_between_guard_and_handler_lifo(
    allow: str,
    expected_status: int,
    expected_events: list[str],
) -> None:
    """Verify sync generator request-scoped DI is instantiated once and torn down LIFO on allow and reject."""
    events: list[str] = []

    def provide_a() -> Iterator[str]:
        events.append("open:a")
        try:
            yield "a"
        finally:
            events.append("close:a")

    def provide_b(a: Annotated[str, Dependency("a")]) -> Iterator[str]:
        events.append("open:b")
        try:
            yield f"{a}:b"
        finally:
            events.append("close:b")

    def check_guard(request: Request, b: Annotated[str, Dependency("b")]) -> bool:
        events.append(f"guard:{b}")
        return request.headers.get("x-allow") == "yes"

    @post("/sync-tx", guards=(check_guard,))
    def use_tx(
        b: Annotated[str, Dependency("b")],
        payload: JSONBody[_Payload],
    ) -> dict[str, Any]:
        events.append(f"handler:{b}")
        return {"b": b, "count": payload.count}

    app = Vertebra(
        route_handlers=[use_tx],
        dependencies={
            "a": Provider(provide_a, scope="request"),
            "b": Provider(provide_b, scope="request"),
        },
    )
    spec = _spec_for(app, "/sync-tx", method="POST")
    body = encode_json_bytes({"count": 5}) if allow == "yes" else b"not-valid-json"
    resp = _dispatch_one(spec, _req("/sync-tx", method="POST", headers={"x-allow": allow}, body=body))
    assert resp.status == expected_status
    assert events == expected_events


@pytest.mark.parametrize(
    ("allow", "expected_status", "expected_events"),
    [
        pytest.param(
            "yes",
            200,
            ["open:a", "open:b", "guard:a:b", "handler:a:b", "close:b", "close:a"],
            id="allowed-shared-single-instance",
        ),
        pytest.param(
            "no",
            403,
            ["open:a", "open:b", "guard:a:b", "close:b", "close:a"],
            id="rejected-lifo-teardown",
        ),
    ],
)
def test_shared_request_async_generator_di_between_guard_and_handler_lifo(
    allow: str,
    expected_status: int,
    expected_events: list[str],
) -> None:
    """Verify async generator request-scoped DI is instantiated once and torn down LIFO on allow and reject."""
    events: list[str] = []

    async def provide_a() -> AsyncIterator[str]:
        events.append("open:a")
        try:
            yield "a"
        finally:
            events.append("close:a")

    async def provide_b(a: Annotated[str, Dependency("a")]) -> AsyncIterator[str]:
        events.append("open:b")
        try:
            yield f"{a}:b"
        finally:
            events.append("close:b")

    async def check_guard(request: Request, b: Annotated[str, Dependency("b")]) -> bool:
        events.append(f"guard:{b}")
        return request.headers.get("x-allow") == "yes"

    @post("/async-tx", guards=(check_guard,))
    async def use_tx(
        b: Annotated[str, Dependency("b")],
        payload: JSONBody[_Payload],
    ) -> dict[str, Any]:
        events.append(f"handler:{b}")
        return {"b": b, "count": payload.count}

    app = Vertebra(
        route_handlers=[use_tx],
        dependencies={
            "a": Provider(provide_a, scope="request"),
            "b": Provider(provide_b, scope="request"),
        },
    )
    spec = _spec_for(app, "/async-tx", method="POST")
    body = encode_json_bytes({"count": 5}) if allow == "yes" else b"not-valid-json"
    status, _ = _dispatch_one(spec, _req("/async-tx", method="POST", headers={"x-allow": allow}, body=body))
    assert status == expected_status
    assert events == expected_events


def test_app_only_guard_di_preserves_zero_request_di_context_fast_path(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify guards consuming only app-scoped DI keep _invoke_sync_fast and allocate zero request DIContexts."""
    created_request_contexts: list[str] = []
    original_di_context = DIContext

    def _tracking_di_context(*args: Any, **kwargs: Any) -> DIContext:
        scope = args[1] if len(args) > 1 else kwargs.get("scope")
        if scope == "request":
            created_request_contexts.append("request")
        return original_di_context(*args, **kwargs)

    def provide_allowed_key() -> str:
        return "secret-token"

    def api_key_guard(request: Request, expected: Annotated[str, Dependency("api_key")]) -> bool:
        return request.headers.get("x-api-key") == expected

    @get("/fast-sync", guards=(api_key_guard,))
    def fast_sync() -> dict[str, bool]:
        return {"ok": True}

    @get("/fast-async", guards=(api_key_guard,))
    async def fast_async() -> dict[str, bool]:
        return {"ok": True}

    app = Vertebra(
        route_handlers=[fast_sync, fast_async],
        dependencies={"api_key": Provider(provide_allowed_key, scope="app", sync_to_thread=False)},
    )
    sync_spec = _spec_for(app, "/fast-sync")
    async_spec = _spec_for(app, "/fast-async")

    assert sync_spec.invoker.__name__ == "_invoke_sync_fast"

    monkeypatch.setattr(_guards, "DIContext", _tracking_di_context)

    ok_sync = _dispatch_one(sync_spec, _req("/fast-sync", headers={"x-api-key": "secret-token"}))
    assert ok_sync.status == 200
    assert decode_json(ok_sync.body) == {"ok": True}

    bad_sync = _dispatch_one(sync_spec, _req("/fast-sync", headers={"x-api-key": "wrong"}))
    assert bad_sync.status == 403

    ok_async = _dispatch_one(async_spec, _req("/fast-async", headers={"x-api-key": "secret-token"}))
    assert ok_async == (200, {"ok": True})

    bad_async = _dispatch_one(async_spec, _req("/fast-async", headers={"x-api-key": "wrong"}))
    assert bad_async[0] == 403

    assert created_request_contexts == []


def test_credential_restrictions_strict_intersection_never_expands() -> None:
    """Verify resolve_authorization strictly intersects every field and never expands beyond snapshot grants."""
    base = AuthorizationSnapshot(
        scopes=frozenset({"read", "write", "delete"}),
        roles=frozenset({"admin", "editor"}),
        capabilities=frozenset({"export", "approve"}),
        tenant_ids=frozenset({"t-1", "t-2"}),
        tenant_roles={
            "t-1": frozenset({"owner", "member"}),
            "t-2": frozenset({"member"}),
        },
        resources=(
            ResourcePermission(resource="doc:1", scopes=frozenset({"read", "write"})),
            ResourcePermission(resource="doc:2", scopes=frozenset({"read"})),
        ),
        attributes={"tier": "enterprise"},
    )

    r1 = CredentialRestrictions(
        scopes=frozenset({"read", "write", "superadmin"}),
        roles=frozenset({"editor", "ghost"}),
        capabilities=frozenset({"export", "mint"}),
        tenant_ids=frozenset({"t-1", "t-3"}),
        resources=(
            ResourcePermission(resource="doc:1", scopes=frozenset({"read", "admin"})),
            ResourcePermission(resource="doc:99", scopes=frozenset({"read"})),
        ),
    )
    r2 = CredentialRestrictions(
        scopes=frozenset({"read"}),
        tenant_roles={"t-1": frozenset({"member", "auditor"})},
    )

    narrowed = resolve_authorization(base, (r1, r2))
    assert narrowed.scopes == frozenset({"read"})
    assert narrowed.roles == frozenset({"editor"})
    assert narrowed.capabilities == frozenset({"export"})
    assert narrowed.tenant_ids == frozenset({"t-1"})
    assert narrowed.tenant_roles == {"t-1": frozenset({"member"})}
    assert narrowed.resources == (ResourcePermission(resource="doc:1", scopes=frozenset({"read"})),)
    assert narrowed.attributes == {"tier": "enterprise"}
    assert "superadmin" not in narrowed.scopes
    assert "ghost" not in narrowed.roles
    assert "t-3" not in narrowed.tenant_ids
    assert "auditor" not in narrowed.tenant_roles["t-1"]


def test_predicates_and_combinators_return_401_unauthenticated_vs_403_forbidden() -> None:
    """Verify tenant roles, resource permissions, assurance, and combinators distinguish 401 vs 403 vs 200."""
    fixed_now = datetime(2026, 6, 1, 12, 0, 0, tzinfo=UTC)

    def _clock() -> datetime:
        return fixed_now

    def provide_sec_ctx(request: Request) -> SecurityContext:
        mode = request.headers.get("x-mode", "anon")
        if mode == "anon":
            return SecurityContext(principal=None)
        if mode == "weak":
            return SecurityContext(
                principal=Principal(subject="u-weak", roles=frozenset({"viewer"})),
                authorization=AuthorizationSnapshot(
                    roles=frozenset({"viewer"}),
                    scopes=frozenset({"basic"}),
                    tenant_ids=frozenset({"t-other"}),
                    tenant_roles={"t-other": frozenset({"member"})},
                    resources=(ResourcePermission(resource="vault:secret", scopes=frozenset({"read"})),),
                ),
                evidence=(
                    AuthenticationEvidence(
                        mechanism="password",
                        authenticated_at=fixed_now - timedelta(minutes=30),
                        methods=frozenset({"password"}),
                    ),
                ),
            )
        return SecurityContext(
            principal=Principal(subject="u-strong", roles=frozenset({"analyst"})),
            authorization=AuthorizationSnapshot(
                roles=frozenset({"analyst"}),
                scopes=frozenset({"reports:read", "billing:write"}),
                capabilities=frozenset({"approve"}),
                tenant_ids=frozenset({"t-acme"}),
                tenant_roles={"t-acme": frozenset({"member", "admin"})},
                resources=(ResourcePermission(resource="vault:secret", scopes=frozenset({"read", "write"})),),
            ),
            evidence=(
                AuthenticationEvidence(
                    mechanism="passkey",
                    authenticated_at=fixed_now - timedelta(seconds=60),
                    expires_at=fixed_now + timedelta(minutes=10),
                    methods=frozenset({"passkey"}),
                    traits=frozenset({AssuranceTrait.USER_VERIFIED, AssuranceTrait.PHISHING_RESISTANT}),
                    purpose="vault_write",
                ),
            ),
        )

    @get("/auth-only", guards=(requires_authenticated(),))
    def auth_only() -> dict[str, bool]:
        return {"ok": True}

    @get("/tenants/{tenant_id:str}/info", guards=(requires_tenant(tenant_parameter="tenant_id"),))
    def tenant_info(tenant_id: str) -> dict[str, str]:
        return {"tenant": tenant_id}

    @get(
        "/tenants/{tenant_id:str}/admin",
        guards=(requires_tenant_role("admin", tenant_parameter="tenant_id"),),
    )
    def tenant_admin(tenant_id: str) -> dict[str, str]:
        return {"tenant": tenant_id}

    @get("/vault", guards=(requires_resource_permission("vault:secret", "read", "write"),))
    def vault_write() -> dict[str, bool]:
        return {"ok": True}

    @get(
        "/step-up",
        guards=(
            requires_assurance(
                methods={"passkey", "totp"},
                traits={AssuranceTrait.USER_VERIFIED, AssuranceTrait.PHISHING_RESISTANT},
                max_age=timedelta(minutes=5),
                purpose="vault_write",
                clock=_clock,
            ),
        ),
    )
    def step_up() -> dict[str, bool]:
        return {"ok": True}

    @get(
        "/any-of",
        guards=(requires_any_of(requires_role("superadmin"), requires_scope("reports:read")),),
    )
    def any_of_route() -> dict[str, bool]:
        return {"ok": True}

    @get(
        "/all-of",
        guards=(requires_all_of(requires_role("analyst"), requires_capability("approve")),),
    )
    def all_of_route() -> dict[str, bool]:
        return {"ok": True}

    @get(
        "/one-of",
        guards=(requires_one_of(requires_role("analyst"), requires_role("superadmin")),),
    )
    def one_of_route() -> dict[str, bool]:
        return {"ok": True}

    @get(
        "/one-of-both",
        guards=(requires_one_of(requires_role("analyst"), requires_scope("reports:read")),),
    )
    def one_of_both_route() -> dict[str, bool]:
        return {"ok": True}

    @get(
        "/at-least",
        guards=(requires_at_least(2, requires_role("analyst"), requires_scope("reports:read"), requires_role("root")),),
    )
    def at_least_route() -> dict[str, bool]:
        return {"ok": True}

    app = Vertebra(
        route_handlers=[
            auth_only,
            tenant_info,
            tenant_admin,
            vault_write,
            step_up,
            any_of_route,
            all_of_route,
            one_of_route,
            one_of_both_route,
            at_least_route,
        ],
        dependencies={SecurityContext: Provider(provide_sec_ctx, scope="request", sync_to_thread=False)},
    )

    for route_path, req_path in (
        ("/auth-only", "/auth-only"),
        ("/tenants/{tenant_id:str}/info", "/tenants/t-acme/info"),
        ("/tenants/{tenant_id:str}/admin", "/tenants/t-acme/admin"),
        ("/vault", "/vault"),
        ("/step-up", "/step-up"),
        ("/any-of", "/any-of"),
        ("/all-of", "/all-of"),
        ("/one-of", "/one-of"),
        ("/at-least", "/at-least"),
    ):
        spec = _spec_for(app, route_path)
        assert _dispatch_one(spec, _req(req_path, headers={"x-mode": "anon"})).status == 401
        if route_path != "/auth-only":
            assert _dispatch_one(spec, _req(req_path, headers={"x-mode": "weak"})).status == 403
        assert _dispatch_one(spec, _req(req_path, headers={"x-mode": "strong"})).status == 200

    both_spec = _spec_for(app, "/one-of-both")
    assert _dispatch_one(both_spec, _req("/one-of-both", headers={"x-mode": "anon"})).status == 401
    assert _dispatch_one(both_spec, _req("/one-of-both", headers={"x-mode": "strong"})).status == 403


def test_custom_authorization_predicate_composition() -> None:
    """Verify user-defined AuthorizationPredicate subclasses compose with combinators."""

    class _CustomPredicate(AuthorizationPredicate):
        def decide(self, ctx: SecurityContext, request: Any = None, route: Any = None) -> AuthorizationDecision:
            if not ctx.is_authenticated:
                return AuthorizationDecision(granted=False, code="need_login", authentication_required=True)
            allowed = request is not None and request.headers.get("x-special") == "1"
            return AuthorizationDecision(granted=allowed, code="granted" if allowed else "missing_special")

    pred = requires_any_of(requires_role("admin"), _CustomPredicate())
    unauth = pred.decide(SecurityContext(principal=None))
    assert unauth.granted is False
    assert unauth.authentication_required is True

    authed_ctx = SecurityContext(principal=Principal(subject="u-1"))
    assert pred.decide(authed_ctx, request=_req("/", headers={"x-special": "0"})).granted is False
    assert pred.decide(authed_ctx, request=_req("/", headers={"x-special": "1"})).granted is True
