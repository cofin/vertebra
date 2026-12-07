"""Unit tests for OpenAPI securitySchemes emission and vertebra.framework.auth lazy exports."""

from __future__ import annotations

import importlib
from typing import Any

import msgspec
import pytest

from vertebra import Vertebra
from vertebra.framework import auth as auth_pkg
from vertebra.framework._app import _make_handler_id
from vertebra.framework._router import Route, get
from vertebra.framework.auth import (
    APIKeyConfig,
    APIKeyService,
    MemoryAPIKeyStore,
    create_api_key_mechanism,
)
from vertebra.framework.openapi import OpenAPIConfig, OpenAPIPlugin, OpenAPISpecBuilder
from vertebra.framework.security import (
    AuthenticationMechanism,
    AuthorizationSnapshot,
    JWKSConfig,
    JWTAuthGuard,
    MemorySessionStore,
    NoCredentials,
    Principal,
    SecurityConfig,
    SecurityPlugin,
    SessionAuthMechanism,
    SessionBindingConfig,
    all_of,
    any_of,
    at_least,
    exclude,
    mechanism,
    optional,
    public,
    required,
)

_TEST_PEPPER = b"0123456789abcdef0123456789abcdef"
_TEST_JWT_SECRET = "test-jwt-signing-secret-material-32b"


class _SeedTestUser(msgspec.Struct, frozen=True):
    user_id: str
    email: str


def _make_api_key_mechanism(
    *, header_name: str = "X-API-Key", security_scheme_name: str = "APIKey"
) -> AuthenticationMechanism:
    """Create a real API-key AuthenticationMechanism backed by MemoryAPIKeyStore."""
    service = APIKeyService(
        APIKeyConfig(
            store=MemoryAPIKeyStore(),
            pepper=_TEST_PEPPER,
            header_name=header_name,
        )
    )
    return create_api_key_mechanism(service, security_scheme_name=security_scheme_name)


def _make_security_plugin(*, use_jwks: bool = False, binding_cookie: str | None = None) -> SecurityPlugin:
    """Build a SecurityPlugin combining Bearer JWT/JWKS, API key, and session authentication."""
    binding = (
        SessionBindingConfig(pepper=_TEST_PEPPER, cookie_name=binding_cookie) if binding_cookie is not None else None
    )
    session_mech = SessionAuthMechanism(MemorySessionStore(), binding=binding)
    api_key_mech = _make_api_key_mechanism()
    cfg = SecurityConfig(
        require_default=True,
        mechanisms=(api_key_mech, session_mech),
    )
    if use_jwks:
        return SecurityPlugin(
            cfg,
            jwks=JWKSConfig(jwks_url="https://issuer.example.test/.well-known/jwks.json"),
        )
    return SecurityPlugin(cfg, jwt_auth=JWTAuthGuard(_TEST_JWT_SECRET))


def _build_policy_routes() -> list[Any]:
    """Construct route handlers exercising every layered authentication policy shape."""

    @get("/default-required")
    def default_required_route() -> dict[str, str]:
        return {"route": "default"}

    @get("/explicit-required", auth=required())
    def explicit_required_route() -> dict[str, str]:
        return {"route": "required"}

    @get("/bearer-only", auth=required("bearer"))
    def bearer_only_route() -> dict[str, str]:
        return {"route": "bearer"}

    @get("/any-of", auth=any_of(mechanism("bearer", "read"), mechanism("api_key")))
    def any_of_route() -> dict[str, str]:
        return {"route": "any_of"}

    @get("/all-of", auth=all_of(mechanism("bearer", "admin"), mechanism("api_key", "write")))
    def all_of_route() -> dict[str, str]:
        return {"route": "all_of"}

    @get("/at-least", auth=at_least(2, "bearer", "api_key", "session"))
    def at_least_route() -> dict[str, str]:
        return {"route": "at_least"}

    @get("/optional-bearer", auth=optional(required("bearer")))
    def optional_bearer_route() -> dict[str, str]:
        return {"route": "optional_bearer"}

    @get("/optional-any", auth=optional(any_of(mechanism("bearer", "read"), mechanism("api_key"))))
    def optional_any_route() -> dict[str, str]:
        return {"route": "optional_any"}

    @get("/public", auth=public())
    def public_route() -> dict[str, str]:
        return {"route": "public"}

    @get("/excluded", auth=exclude())
    def excluded_route() -> dict[str, str]:
        return {"route": "excluded"}

    return [
        default_required_route,
        explicit_required_route,
        bearer_only_route,
        any_of_route,
        all_of_route,
        at_least_route,
        optional_bearer_route,
        optional_any_route,
        public_route,
        excluded_route,
    ]


def _assert_security_spec(spec: dict[str, Any], *, expected_session_cookie: str = "__Host-session") -> None:
    """Assert expected components.securitySchemes and per-operation security arrays."""
    schemes = spec["components"]["securitySchemes"]
    assert schemes["bearer"] == {
        "type": "http",
        "scheme": "bearer",
        "bearerFormat": "JWT",
    }
    assert schemes["APIKey"] == {
        "type": "apiKey",
        "in": "header",
        "name": "X-API-Key",
    }
    assert schemes["SessionAuth"]["type"] == "apiKey"
    assert schemes["SessionAuth"]["in"] == "cookie"
    assert schemes["SessionAuth"]["name"] == expected_session_cookie

    paths = spec["paths"]
    assert paths["/default-required"]["get"]["security"] == [
        {"APIKey": []},
        {"SessionAuth": []},
        {"bearer": []},
    ]
    assert paths["/explicit-required"]["get"]["security"] == [
        {"APIKey": []},
        {"SessionAuth": []},
        {"bearer": []},
    ]
    assert paths["/bearer-only"]["get"]["security"] == [{"bearer": []}]
    assert paths["/any-of"]["get"]["security"] == [{"bearer": ["read"]}, {"APIKey": []}]
    assert paths["/all-of"]["get"]["security"] == [{"bearer": ["admin"], "APIKey": ["write"]}]
    assert paths["/at-least"]["get"]["security"] == [
        {"bearer": [], "APIKey": []},
        {"bearer": [], "SessionAuth": []},
        {"APIKey": [], "SessionAuth": []},
    ]
    assert paths["/optional-bearer"]["get"]["security"] == [{"bearer": []}, {}]
    assert paths["/optional-any"]["get"]["security"] == [{"bearer": ["read"]}, {"APIKey": []}, {}]
    assert "security" not in paths["/public"]["get"]
    assert "security" not in paths["/excluded"]["get"]


def test_builder_add_security_scheme_and_operation_security() -> None:
    """OpenAPISpecBuilder emits components.securitySchemes and copies per-operation security entries."""
    builder = OpenAPISpecBuilder(OpenAPIConfig(title="Direct Builder"))
    assert "components" not in builder.build()

    scheme_input = {"type": "http", "scheme": "bearer", "bearerFormat": "JWT"}
    builder.add_security_scheme("BearerAuth", scheme_input)
    scheme_input["scheme"] = "mutated"

    security_input: list[dict[str, list[str]]] = [{"BearerAuth": ["read"]}]
    builder.add_operation("/items", "GET", security=security_input)
    security_input[0]["BearerAuth"].append("mutated")

    builder.add_operation("/open", "GET", security=[])
    builder.add_operation("/omitted", "GET", security=None)

    doc = builder.build()
    assert doc["components"] == {
        "securitySchemes": {
            "BearerAuth": {"type": "http", "scheme": "bearer", "bearerFormat": "JWT"},
        }
    }
    assert doc["paths"]["/items"]["get"]["security"] == [{"BearerAuth": ["read"]}]
    assert doc["paths"]["/open"]["get"]["security"] == []
    assert "security" not in doc["paths"]["/omitted"]["get"]


@pytest.mark.parametrize("use_jwks", [False, True])
def test_from_app_emits_security_schemes_and_operation_policies(use_jwks: bool) -> None:
    """OpenAPISpecBuilder.from_app extracts schemes and compiled route policies for JWT/JWKS, API key, and session."""
    app = Vertebra(
        route_handlers=_build_policy_routes(),
        plugins=[_make_security_plugin(use_jwks=use_jwks)],
    )
    spec = OpenAPISpecBuilder.from_app(app).build()
    _assert_security_spec(spec)


@pytest.mark.parametrize("plugin_order", ["security_first", "openapi_first", "auto_openapi"])
def test_openapi_plugin_emits_security_schemes_and_policies_regardless_of_order(plugin_order: str) -> None:
    """OpenAPIPlugin emits matching securitySchemes and per-operation security across all registration orders."""
    sec_plugin = _make_security_plugin(binding_cookie="__Host-custom-binding")
    openapi_cfg = OpenAPIConfig(title="Secured API")
    if plugin_order == "security_first":
        app = Vertebra(
            route_handlers=_build_policy_routes(),
            plugins=[sec_plugin, OpenAPIPlugin(openapi_cfg)],
        )
    elif plugin_order == "openapi_first":
        app = Vertebra(
            route_handlers=_build_policy_routes(),
            plugins=[OpenAPIPlugin(openapi_cfg), sec_plugin],
        )
    else:
        app = Vertebra(
            route_handlers=_build_policy_routes(),
            openapi_config=openapi_cfg,
            plugins=[sec_plugin],
        )

    plugin = app.plugins.get(OpenAPIPlugin)
    assert isinstance(plugin, OpenAPIPlugin)
    _assert_security_spec(plugin.builder.build(), expected_session_cookie="__Host-custom-binding")

    schema_id = _make_handler_id("GET", "/openapi.json")
    live_spec = app._handlers[schema_id]()
    _assert_security_spec(live_spec, expected_session_cookie="__Host-custom-binding")


def test_openapi_plugin_late_registered_route_syncs_security_when_openapi_precedes_security() -> None:
    """Routes registered via app.register() after init still receive compiled security policies."""
    sec_plugin = _make_security_plugin()
    openapi_plugin = OpenAPIPlugin(OpenAPIConfig(title="Late Route API"))
    app = Vertebra(plugins=[openapi_plugin, sec_plugin])

    @get("/late-protected", auth=any_of(mechanism("bearer", "scope:a"), mechanism("api_key")))
    def late_protected() -> dict[str, str]:
        return {"ok": "yes"}

    @get("/late-public", auth=public())
    def late_public() -> dict[str, str]:
        return {"ok": "public"}

    app.register(late_protected)
    app.register(late_public)

    builder_spec = openapi_plugin.builder.build()
    assert builder_spec["paths"]["/late-protected"]["get"]["security"] == [
        {"bearer": ["scope:a"]},
        {"APIKey": []},
    ]
    assert "security" not in builder_spec["paths"]["/late-public"]["get"]

    live_spec = app._handlers[_make_handler_id("GET", "/openapi.json")]()
    assert live_spec["paths"]["/late-protected"]["get"]["security"] == [
        {"bearer": ["scope:a"]},
        {"APIKey": []},
    ]
    assert "security" not in live_spec["paths"]["/late-public"]["get"]


def test_session_capable_mechanism_without_explicit_scheme_uses_session_cookie() -> None:
    """A session_capable=True mechanism without explicit security_scheme synthesizes a cookie apiKey scheme."""

    def custom_session_auth(_request: Any) -> NoCredentials:
        return NoCredentials()

    custom_mech = AuthenticationMechanism(
        name="custom_session",
        authenticate=custom_session_auth,
        session_capable=True,
        header_credential=False,
    )
    sec_plugin = SecurityPlugin(
        SecurityConfig(
            require_default=True,
            session_cookie="my_app_session",
            mechanisms=(custom_mech,),
        )
    )

    @get("/dashboard")
    def dashboard() -> dict[str, str]:
        return {"page": "dashboard"}

    app = Vertebra(
        route_handlers=[dashboard],
        openapi_config=OpenAPIConfig(title="Custom Session"),
        plugins=[sec_plugin],
    )
    from_app_spec = OpenAPISpecBuilder.from_app(app).build()
    plugin_spec = app._handlers[_make_handler_id("GET", "/openapi.json")]()

    for spec in (from_app_spec, plugin_spec):
        assert spec["components"]["securitySchemes"] == {
            "custom_session": {
                "type": "apiKey",
                "in": "cookie",
                "name": "my_app_session",
            }
        }
        assert spec["paths"]["/dashboard"]["get"]["security"] == [{"custom_session": []}]


def test_auth_package_lazy_exports_complete_and_resolvable() -> None:
    """All vertebra.framework.auth submodule public exports resolve lazily via getattr and match __all__."""
    submodules = (
        "vertebra.framework.auth.accounts",
        "vertebra.framework.auth.api_keys",
        "vertebra.framework.auth.associations",
        "vertebra.framework.auth.local",
        "vertebra.framework.auth.mfa",
        "vertebra.framework.auth.oauth",
        "vertebra.framework.auth.oauth_accounts",
        "vertebra.framework.auth.passkeys",
    )
    auth_all = set(auth_pkg.__all__)
    assert len(auth_all) == len(auth_pkg.__all__)
    assert auth_all.issubset(set(dir(auth_pkg)))

    expected_from_submodules: set[str] = set()
    for mod_name in submodules:
        submod = importlib.import_module(mod_name)
        for export_name in submod.__all__:
            expected_from_submodules.add(export_name)
            assert export_name in auth_all, (
                f"Missing {export_name!r} from {mod_name} in vertebra.framework.auth.__all__"
            )
            assert getattr(auth_pkg, export_name) is getattr(submod, export_name)

    assert auth_all == expected_from_submodules
    assert "ProviderTokenSet" in auth_all
    assert "InvalidProviderGrantError" in auth_all

    missing_attr = "__nonexistent_auth_export__"
    with pytest.raises(AttributeError):
        _ = getattr(auth_pkg, missing_attr)


def test_framework_seed_parameters_do_not_leak_into_openapi_schema() -> None:
    """Generic Principal[T], AuthorizationSnapshot, and Route seeds emit no requestBody or parameters."""

    @get("/seed-injected", auth=required("bearer"))
    def seed_injected(
        principal: Principal[_SeedTestUser],
        authz: AuthorizationSnapshot,
        route: Route,
    ) -> dict[str, str]:
        return {
            "subject": principal.subject,
            "roles": ",".join(sorted(authz.roles)),
            "path": route.path,
        }

    @get("/optional-generic-principal", auth=optional(required("bearer")))
    def optional_generic_principal(
        principal: Principal[_SeedTestUser] | None = None,
    ) -> dict[str, str | None]:
        return {"subject": principal.subject if principal is not None else None}

    app = Vertebra(
        route_handlers=[seed_injected, optional_generic_principal],
        openapi_config=OpenAPIConfig(title="Seed Isolation API"),
        plugins=[_make_security_plugin()],
    )
    from_app_spec = OpenAPISpecBuilder.from_app(app).build()
    live_spec = app._handlers[_make_handler_id("GET", "/openapi.json")]()

    for spec in (from_app_spec, live_spec):
        seed_op = spec["paths"]["/seed-injected"]["get"]
        assert "requestBody" not in seed_op
        assert "parameters" not in seed_op

        optional_op = spec["paths"]["/optional-generic-principal"]["get"]
        assert "requestBody" not in optional_op
        assert "parameters" not in optional_op

        schemas = spec.get("components", {}).get("schemas", {})
        assert "Principal" not in schemas
        assert "AuthorizationSnapshot" not in schemas
        assert "Route" not in schemas
