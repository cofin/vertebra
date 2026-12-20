"""Unit tests for unified parameter/body markers, one-shot msgspec compiler, and codegen unification."""

import re
import subprocess
import sys
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from typing import Annotated, Any, NewType, cast, get_args, get_origin
from uuid import UUID

import msgspec
import pytest

from vertebra._vertebra import Request
from vertebra.build.codegen._ir import AnnotatedType, PrimitiveType
from vertebra.build.codegen._json_schema import resolve_parameter_node
from vertebra.framework import Vertebra
from vertebra.framework.app import _make_handler_id
from vertebra.framework.di import Dependency, NamedDependency, TypeDependency
from vertebra.framework.exceptions import NoRouteMatchFoundException, NotFoundException, ValidationException
from vertebra.framework.params import (
    Body,
    BodyKwarg,
    CookieParameter,
    FromCookie,
    FromHeader,
    FromPath,
    FromQuery,
    HeaderParameter,
    JSONBody,
    KwargDefinition,
    LayerParameters,
    MsgPackBody,
    MultipartBody,
    ParamConflictError,
    ParamDeclaration,
    ParameterKwarg,
    ParamValidationError,
    PathParameter,
    QueryParameter,
    RawBody,
    RequestBody,
    SkipValidation,
    URLEncodedBody,
    apply_layer_parameters,
    compile_request_params,
    extract_param_declaration,
)
from vertebra.framework.params._multipart import decode_multipart_body
from vertebra.framework.params.declaration import _attach_merged_meta
from vertebra.framework.routing.router import (
    PathParamConverter,
    Route,
    Router,
    _compile_path_extractor,
    extract_path_params,
    get,
    register_path_converter,
    unregister_path_converter,
)
from vertebra.server.dispatch.handlers import compile_handler_spec
from vertebra.server.routing.compiled import coerce_path_param
from vertebra.server.routing.paths import normalize_path_for_matchit
from vertebra.testing import AsyncTestClient, SyncTestClient
from vertebra.typing import Empty, EmptyType, VertebraError


class ItemPayload(msgspec.Struct, frozen=True):
    """Sample msgspec payload for JSON, MsgPack, and form body decoding tests."""

    name: str
    quantity: int


class AlternatePayload(msgspec.Struct, frozen=True):
    """Alternate msgspec payload used for body conflict tests."""

    title: str


@dataclass(frozen=True)
class DataclassPayload:
    """Sample dataclass payload for implicit structured body detection tests."""

    label: str


class SampleService:
    """Non-scalar service class used to verify DI parameters are excluded from param extraction."""


type AliasedTenantHeader = Annotated[str, HeaderParameter("X-Tenant")]
type OptionalIntQuery = FromQuery[int | None]
type BadEmptyUnionAlias = EmptyType | int
type PlainMetaAlias = Annotated[int, msgspec.Meta(gt=0, title="inner")]
type GenericMetaAlias[T] = Annotated[T, msgspec.Meta(gt=0)]
type CallableAlias[T, R] = Callable[[T], R]
UserIdNewType = NewType("UserIdNewType", int)


def _make_request(
    *,
    method: str = "POST",
    path: str = "/",
    query: str = "",
    headers: Mapping[str, str] | list[tuple[str, str]] | list[tuple[bytes, bytes]] | None = None,
    body: bytes = b"",
    path_params: dict[str, str] | None = None,
) -> Request:
    """Create a native Request using ``Request.from_parts``."""
    full_path = f"{path}?{query.lstrip('?')}" if query else path
    header_pairs: list[tuple[str, str]] | list[tuple[bytes, bytes]] | None
    if headers is None:
        header_pairs = None
    elif isinstance(headers, Mapping):
        header_pairs = list(headers.items())
    else:
        header_pairs = headers
    return Request.from_parts(
        method,
        full_path,
        body,
        headers=header_pairs,
        path_params=path_params,
    )


def test_unified_extraction_across_all_locations() -> None:
    """Verify path, query, header, cookie, and JSON body compile and validate in one pass."""
    declarations = [
        extract_param_declaration("id", FromPath[int], path_param_names={"id"}),
        extract_param_declaration("limit", Annotated[FromQuery[int], QueryParameter(ge=1, le=100)]),
        extract_param_declaration("x_tenant", FromHeader[str]),
        extract_param_declaration("session_id", FromCookie[str]),
        extract_param_declaration("payload", JSONBody[ItemPayload]),
    ]
    resolved = [decl for decl in declarations if decl is not None]
    assert len(resolved) == 5

    compiled = compile_request_params(resolved)
    assert compiled.needs_path is True
    assert compiled.needs_query is True
    assert compiled.needs_headers is True
    assert compiled.needs_cookies is True
    assert compiled.validation_struct is not None
    assert compiled.body_declaration is not None
    assert compiled.body_declaration.param_key == ("body", "body")

    request = _make_request(
        query="limit=25",
        headers={
            "X-Tenant": "acme",
            "Cookie": "session_id=test-token-placeholder; theme=dark",
        },
        body=msgspec.json.encode({"name": "widget", "quantity": 3}),
        path_params={"id": "42"},
    )
    validated = compiled.extract_and_validate(request)

    assert validated == {
        ("path", "id"): 42,
        ("query", "limit"): 25,
        ("header", "x-tenant"): "acme",
        ("cookie", "session_id"): "test-token-placeholder",
        ("body", "body"): ItemPayload(name="widget", quantity=3),
    }


@pytest.mark.parametrize(
    "annotation",
    [FromCookie[str], SkipValidation[FromCookie[str]]],
    ids=["validated", "skip_validation"],
)
def test_cookie_params_read_every_cookie_line(annotation: Any) -> None:
    """Cookies split across HTTP/2 field lines all reach cookie parameters; the first pair for a name wins."""
    decls = [extract_param_declaration("sid", annotation), extract_param_declaration("theme", annotation)]
    compiled = compile_request_params([decl for decl in decls if decl is not None])
    request = _make_request(headers=[("cookie", "theme=dark"), ("cookie", 'sid="abc"; theme=light')])

    assert compiled.extract_and_validate(request) == {("cookie", "sid"): "abc", ("cookie", "theme"): "dark"}


def test_multi_consumer_distinct_names_share_single_validated_key() -> None:
    """Verify provider and handler declarations with distinct Python names share one ParamKey."""
    provider_decl = extract_param_declaration("x_tenant", FromHeader[str], require_explicit_marker=True)
    handler_decl = extract_param_declaration("tenant", Annotated[str, HeaderParameter("X-Tenant")])
    assert provider_decl is not None
    assert handler_decl is not None
    assert provider_decl.param_key == ("header", "x-tenant")
    assert handler_decl.param_key == ("header", "x-tenant")

    compiled = compile_request_params([provider_decl, handler_decl])
    assert len(compiled.declarations) == 2
    assert len(compiled.canonical_declarations) == 1
    assert set(compiled.field_names_by_key.keys()) == {("header", "x-tenant")}

    request = _make_request(headers={"X-Tenant": "acme"})
    validated = compiled.extract_and_validate(request)
    assert validated == {("header", "x-tenant"): "acme"}
    assert compiled.bind_consumer_kwargs(validated, [provider_decl]) == {"x_tenant": "acme"}
    assert compiled.bind_consumer_kwargs(validated, [handler_decl]) == {"tenant": "acme"}


@pytest.mark.parametrize(
    ("param_name", "annotation", "headers", "expected_wire", "expected_value"),
    [
        (
            "req_id",
            Annotated[str, HeaderParameter("X-Request-Id")],
            {"x-request-id": "req-1"},
            "x-request-id",
            "req-1",
        ),
        (
            "req_id",
            Annotated[str, HeaderParameter("x-request-id")],
            {"X-REQUEST-ID": "req-2"},
            "x-request-id",
            "req-2",
        ),
        ("x_request_id", FromHeader[str], [(b"X-Request-Id", b"req-3")], "x-request-id", "req-3"),
        ("tenant", AliasedTenantHeader, {"x-tenant": "corp"}, "x-tenant", "corp"),
    ],
)
def test_header_case_normalization_and_lookup(
    param_name: str,
    annotation: Any,
    headers: Any,
    expected_wire: str,
    expected_value: str,
) -> None:
    """Verify header wire names normalize to lowercase and lookup is case-insensitive."""
    decl = extract_param_declaration(param_name, annotation)
    assert decl is not None
    assert decl.location == "header"
    assert decl.wire_name == expected_wire

    compiled = compile_request_params([decl])
    validated = compiled.extract_and_validate(_make_request(headers=headers))
    assert validated[("header", expected_wire)] == expected_value


@pytest.mark.parametrize(
    ("first", "second"),
    [
        (
            ParamDeclaration("limit", "query", "limit", int, constraints=QueryParameter("limit", ge=1)),
            ParamDeclaration("limit", "query", "limit", str, constraints=QueryParameter("limit")),
        ),
        (
            ParamDeclaration("limit", "query", "limit", int, constraints=QueryParameter("limit", ge=1)),
            ParamDeclaration("limit", "query", "limit", int, constraints=QueryParameter("limit", ge=5)),
        ),
        (
            ParamDeclaration("limit", "query", "limit", int, has_default=True, default=10),
            ParamDeclaration("limit", "query", "limit", int, has_default=True, default=20),
        ),
        (
            ParamDeclaration("limit", "query", "limit", int, has_default=True, default=10),
            ParamDeclaration("limit", "query", "limit", int, has_default=False),
        ),
        (
            ParamDeclaration("flag", "query", "flag", Any, has_default=True, default=True),
            ParamDeclaration("flag", "query", "flag", Any, has_default=True, default=1),
        ),
        (
            ParamDeclaration("raw", "query", "raw", str, skip_validation=True),
            ParamDeclaration("raw", "query", "raw", str, skip_validation=False),
        ),
        (
            ParamDeclaration("a", "body", "body", ItemPayload, media_type="application/json"),
            ParamDeclaration("b", "body", "body", AlternatePayload, media_type="application/json"),
        ),
        (
            ParamDeclaration("a", "body", "body", ItemPayload, media_type="application/json"),
            ParamDeclaration("b", "body", "body", ItemPayload, media_type="application/x-msgpack"),
        ),
    ],
)
def test_startup_conflict_rejection(first: ParamDeclaration, second: ParamDeclaration) -> None:
    """Verify incompatible declarations sharing a ParamKey raise ParamConflictError at compile time."""
    with pytest.raises(ParamConflictError):
        compile_request_params([first, second])


@pytest.mark.parametrize(
    "annotation",
    [
        Annotated[FromQuery[str], HeaderParameter("X-Q")],
        Annotated[str, QueryParameter("q"), HeaderParameter("X-Q")],
        Annotated[FromHeader[str], QueryParameter("q")],
        Annotated[FromQuery[ItemPayload], Body()],
        Annotated[JSONBody[ItemPayload], Body(media_type="application/x-msgpack")],
    ],
)
def test_conflicting_markers_on_single_parameter_raise(annotation: Any) -> None:
    """Verify contradictory markers attached to one parameter fail loudly during extraction."""
    with pytest.raises(ParamConflictError):
        extract_param_declaration("param", annotation)


@pytest.mark.parametrize(
    ("marker", "raw_value", "expected_field"),
    [
        (QueryParameter("limit", le=100), "500", "limit"),
        (QueryParameter("limit", ge=1), "0", "limit"),
        (QueryParameter("limit", gt=0), "0", "limit"),
        (QueryParameter("limit", lt=10), "10", "limit"),
        (QueryParameter("limit", multiple_of=5), "7", "limit"),
        (QueryParameter("code", min_length=3), "ab", "code"),
        (QueryParameter("code", max_length=3), "abcd", "code"),
        (QueryParameter("code", pattern="^[a-z]+$"), "ABC123", "code"),
    ],
)
def test_constraint_violation_raises_param_validation_error(
    marker: ParameterKwarg,
    raw_value: str,
    expected_field: str,
) -> None:
    """Verify constraint violations raise ParamValidationError compatible with msgspec.ValidationError handling."""
    target_type = int if expected_field == "limit" else str
    decl = extract_param_declaration(expected_field, Annotated[target_type, marker])
    assert decl is not None

    compiled = compile_request_params([decl])
    request = _make_request(query=f"{expected_field}={raw_value}")

    with pytest.raises(ParamValidationError) as exc_info:
        compiled.extract_and_validate(request)

    err = exc_info.value
    assert isinstance(err, msgspec.ValidationError)
    assert isinstance(err, VertebraError)
    assert err.status_code == 400
    assert len(err.errors) == 1
    assert err.errors[0]["source"] == "query"
    assert err.errors[0]["key"] == expected_field
    assert err.errors[0]["message"]
    assert "- at `" not in err.errors[0]["message"]
    assert "p_0" not in err.errors[0]["message"]


def test_missing_required_parameter_raises_validation_error() -> None:
    """Verify absent required parameters raise ParamValidationError with status_code 400."""
    decl = extract_param_declaration("limit", FromQuery[int])
    assert decl is not None
    compiled = compile_request_params([decl])

    with pytest.raises(ParamValidationError) as exc_info:
        compiled.extract_and_validate(_make_request(query=""))

    err = exc_info.value
    assert err.status_code == 400
    assert isinstance(err, msgspec.ValidationError)
    assert err.errors[0]["source"] == "query"
    assert err.errors[0]["key"] == "limit"
    assert "`limit`" in err.errors[0]["message"]


@pytest.mark.parametrize(
    ("annotation", "has_default", "default", "expected"),
    [
        (OptionalIntQuery, False, None, None),
        (cast("Any", FromQuery)[int | None], False, None, None),
        (Annotated[int | None, QueryParameter("limit", ge=1)], False, None, None),
        (Annotated[int, QueryParameter("limit", default=25)], False, None, 25),
        (Annotated[str, QueryParameter("tag", required=False)], False, None, None),
        (FromQuery[int], True, 10, 10),
        (FromQuery[list[str]], True, ["a"], ["a"]),
    ],
)
def test_optional_and_default_parameters_when_absent(
    annotation: Any,
    has_default: bool,
    default: Any,
    expected: Any,
) -> None:
    """Verify None unions, Parameter defaults, required=False, and signature defaults resolve when omitted."""
    decl = extract_param_declaration("param", annotation, has_default=has_default, default=default)
    assert decl is not None
    compiled = compile_request_params([decl])

    validated = compiled.extract_and_validate(_make_request(query=""))
    assert validated[decl.param_key] == expected


@pytest.mark.parametrize(
    "annotation",
    [FromQuery[list[str]], SkipValidation[FromQuery[list[str]]], RequestBody[list[str]]],
    ids=["validated_query", "skip_validation_query", "empty_body"],
)
def test_default_factory_parameter_is_fresh_per_request_when_absent(annotation: Any) -> None:
    """A factory-backed declaration builds a new default for every request that omits the parameter."""
    decl = extract_param_declaration("tags", annotation, has_default=True, default_factory=list)
    assert decl is not None
    assert decl.default is None
    assert decl.default_factory is list
    compiled = compile_request_params([decl])

    first = compiled.extract_and_validate(_make_request(query=""))[decl.param_key]
    second = compiled.extract_and_validate(_make_request(query=""))[decl.param_key]
    assert first == []
    assert first is not second
    assert compiled.bind_consumer_kwargs({}, [decl])["tags"] is not compiled.bind_consumer_kwargs({}, [decl])["tags"]


def test_default_factory_conflicts_with_parameter_default() -> None:
    """A field default factory cannot be combined with an explicit ``QueryParameter(default=...)``."""
    with pytest.raises(ParamConflictError):
        extract_param_declaration(
            "tags",
            Annotated[list[str], QueryParameter("tags", default=["a"])],
            has_default=True,
            default_factory=list,
        )


@pytest.mark.parametrize(
    ("annotation", "expect_declaration"),
    [
        (int, False),
        (str, False),
        (SampleService, False),
        (SkipValidation[str], False),
        (NamedDependency[str], False),
        (TypeDependency[SampleService], False),
        (Annotated[str, Dependency("tenant")], False),
        (FromQuery[int], True),
        (FromHeader[str], True),
        (FromPath[UUID], True),
        (FromCookie[str], True),
        (RequestBody[bytes], True),
        (RawBody, True),
        (JSONBody[ItemPayload], True),
        (Annotated[int, QueryParameter("limit", ge=1)], True),
        (Annotated[ItemPayload, Body()], True),
    ],
)
def test_explicit_marker_mode_for_di_providers(annotation: Any, expect_declaration: bool) -> None:
    """Verify require_explicit_marker=True returns None for bare scalars and DI annotations."""
    decl = extract_param_declaration("value", annotation, require_explicit_marker=True)
    assert (decl is not None) is expect_declaration


def test_implicit_extraction_excludes_di_services_and_markers() -> None:
    """Verify non-explicit handler extraction recognizes scalars/structs while skipping DI dependencies."""
    assert extract_param_declaration("svc", SampleService) is None
    assert extract_param_declaration("svc", TypeDependency[SampleService]) is None
    assert extract_param_declaration("token", NamedDependency[str]) is None

    body_decl = extract_param_declaration("payload", DataclassPayload)
    assert body_decl is not None
    assert body_decl.location == "body"
    assert body_decl.wire_name == "body"

    query_decl = extract_param_declaration("page", int, has_default=True, default=1)
    assert query_decl is not None
    assert query_decl.location == "query"
    assert query_decl.default == 1


def test_msgpack_and_raw_bytes_body_decoding() -> None:
    """Verify MsgPackBody decodes msgspec structs and RequestBody[bytes]/RawBody pass raw bytes untouched."""
    mp_decl = extract_param_declaration("item", MsgPackBody[ItemPayload])
    assert mp_decl is not None
    mp_compiled = compile_request_params([mp_decl])

    encoded = msgspec.msgpack.encode(ItemPayload(name="bolt", quantity=7))
    mp_validated = mp_compiled.extract_and_validate(_make_request(body=encoded))
    assert mp_validated[("body", "body")] == ItemPayload(name="bolt", quantity=7)

    raw_decl = extract_param_declaration("raw", RequestBody[bytes])
    assert raw_decl is not None
    raw_compiled = compile_request_params([raw_decl])
    raw_payload = b"\x00\xffnot-json-payload"
    raw_validated = raw_compiled.extract_and_validate(_make_request(body=raw_payload))
    assert raw_validated[("body", "body")] == raw_payload

    newtype_decl = extract_param_declaration("raw_nt", RawBody, require_explicit_marker=True)
    assert newtype_decl is not None
    newtype_compiled = compile_request_params([newtype_decl])
    assert newtype_compiled.extract_and_validate(_make_request(body=raw_payload))[("body", "body")] == raw_payload


@pytest.mark.parametrize(
    ("annotation", "headers", "body", "expected"),
    [
        (
            RequestBody[ItemPayload],
            {"Content-Type": "application/x-msgpack"},
            msgspec.msgpack.encode({"name": "nut", "quantity": 2}),
            ItemPayload(name="nut", quantity=2),
        ),
        (
            Annotated[ItemPayload, Body(media_type="application/x-msgpack")],
            {},
            msgspec.msgpack.encode({"name": "washer", "quantity": 9}),
            ItemPayload(name="washer", quantity=9),
        ),
        (
            URLEncodedBody[ItemPayload],
            {},
            b"name=screw&quantity=12",
            ItemPayload(name="screw", quantity=12),
        ),
        (
            RequestBody[memoryview],
            {},
            b"raw-view",
            b"raw-view",
        ),
    ],
)
def test_body_media_type_and_buffer_variants(
    annotation: Any,
    headers: dict[str, str],
    body: bytes,
    expected: Any,
) -> None:
    """Verify content-type negotiation, Body(media_type=...), URLEncodedBody, and memoryview bodies."""
    decl = extract_param_declaration("payload", annotation)
    assert decl is not None
    compiled = compile_request_params([decl])
    validated = compiled.extract_and_validate(_make_request(headers=headers, body=body))
    actual = validated[("body", "body")]
    if isinstance(actual, memoryview):
        assert bytes(actual) == expected
    else:
        assert actual == expected


def test_invalid_body_raises_param_validation_error() -> None:
    """Verify malformed JSON or schema-invalid body payloads raise ParamValidationError with status 400."""
    decl = extract_param_declaration("payload", JSONBody[ItemPayload])
    assert decl is not None
    compiled = compile_request_params([decl])

    with pytest.raises(ParamValidationError) as exc_info:
        compiled.extract_and_validate(_make_request(body=b'{"name": "only-name"}'))

    err = exc_info.value
    assert err.status_code == 400
    assert isinstance(err, msgspec.ValidationError)
    assert err.errors[0] == {
        "source": "body",
        "key": "quantity",
        "message": "Object missing required field `quantity`",
    }


def test_empty_body_uses_static_default_or_none() -> None:
    """Verify empty native request bodies resolve to static defaults or None for optional annotations."""
    default_item = ItemPayload(name="default", quantity=0)
    default_decl = extract_param_declaration("payload", JSONBody[ItemPayload], has_default=True, default=default_item)
    optional_decl = extract_param_declaration("payload", cast("Any", JSONBody)[ItemPayload | None])
    assert default_decl is not None
    assert optional_decl is not None

    default_compiled = compile_request_params([default_decl])
    optional_compiled = compile_request_params([optional_decl])

    empty_req = _make_request(body=b"")
    assert default_compiled.extract_and_validate(empty_req)[("body", "body")] == default_item
    assert optional_compiled.extract_and_validate(empty_req)[("body", "body")] is None


def test_skip_validation_passes_raw_values_without_coercion() -> None:
    """Verify SkipValidation reads from declared locations without msgspec.convert coercion."""
    query_decl = extract_param_declaration("count", SkipValidation[FromQuery[int]])
    header_decl = extract_param_declaration("x_raw", FromHeader[SkipValidation[int]])
    assert query_decl is not None
    assert header_decl is not None
    assert query_decl.skip_validation is True
    assert header_decl.skip_validation is True

    compiled = compile_request_params([query_decl, header_decl])
    assert compiled.validation_struct is None

    validated = compiled.extract_and_validate(
        _make_request(query="count=not-an-int", headers={"X-Raw": "raw-header-value"})
    )
    assert validated == {
        ("query", "count"): "not-an-int",
        ("header", "x-raw"): "raw-header-value",
    }


def test_skip_validation_all_locations_and_missing_resolution() -> None:
    """Verify SkipValidation works across path, query, multi-header, and cookie without a validation struct."""
    decls = [
        extract_param_declaration("item_id", SkipValidation[FromPath[int]], path_param_names={"item_id"}),
        extract_param_declaration("q", cast("Any", SkipValidation)[cast("Any", FromQuery)[str | None]]),
        extract_param_declaration("x_a", SkipValidation[FromHeader[str]]),
        extract_param_declaration("x_b", SkipValidation[FromHeader[str]], has_default=True, default="fallback"),
        extract_param_declaration("sid", SkipValidation[FromCookie[str]]),
    ]
    resolved = [decl for decl in decls if decl is not None]
    compiled = compile_request_params(resolved)
    assert compiled.validation_struct is None

    validated = compiled.extract_and_validate(
        _make_request(headers={"X-A": "alpha", "Cookie": "sid=cookie-1"}),
        path_map={"item_id": "raw-id"},
    )
    assert validated == {
        ("path", "item_id"): "raw-id",
        ("query", "q"): None,
        ("header", "x-a"): "alpha",
        ("header", "x-b"): "fallback",
        ("cookie", "sid"): "cookie-1",
    }

    with pytest.raises(ParamValidationError) as exc_info:
        compiled.extract_and_validate(_make_request(headers={"Cookie": "sid=cookie-1"}), path_map={"item_id": "raw-id"})
    assert exc_info.value.errors[0]["source"] == "header"
    assert exc_info.value.errors[0]["key"] == "x-a"


def test_sequence_query_mixed_with_scalar_query_extracts_last_scalar_value() -> None:
    """Verify sequence and scalar query parameters coexist with list and last-value semantics."""
    decls = [
        extract_param_declaration("ids", FromQuery[list[int]]),
        extract_param_declaration("mode", FromQuery[str]),
        extract_param_declaration("raw_tag", cast("Any", SkipValidation)[cast("Any", FromQuery)[str | None]]),
    ]
    resolved = [decl for decl in decls if decl is not None]
    compiled = compile_request_params(resolved)

    validated = compiled.extract_and_validate(_make_request(query="ids=1&ids=2&mode=first&mode=second"))
    assert validated == {
        ("query", "ids"): [1, 2],
        ("query", "mode"): "second",
        ("query", "raw_tag"): None,
    }


def test_sequence_query_parameter_extracts_repeated_values() -> None:
    """Verify repeated query parameters coerce into typed lists via one-shot validation."""
    decl = extract_param_declaration("ids", FromQuery[list[int]])
    assert decl is not None
    compiled = compile_request_params([decl])

    validated = compiled.extract_and_validate(_make_request(query="ids=1&ids=2&ids=3"))
    assert validated[("query", "ids")] == [1, 2, 3]


def test_codegen_markers_filter_empty_defaults() -> None:
    """Verify codegen parameter resolution omits Empty defaults, preserves explicit defaults, and hides DI markers."""
    param_marker = QueryParameter("q")
    assert param_marker.default is Empty
    res_empty = resolve_parameter_node("q", AnnotatedType(PrimitiveType("string"), (param_marker,)))
    assert all(key != "default" for key, _ in res_empty.constraints)

    res_default = resolve_parameter_node(
        "q", AnnotatedType(PrimitiveType("string"), (QueryParameter("q", default="abc"),))
    )
    assert ("default", "abc") in res_default.constraints

    res_dep = resolve_parameter_node("svc", AnnotatedType(PrimitiveType("string"), (Dependency(kind="named"),)))
    assert res_dep.include_in_schema is False


def test_handler_with_two_header_parameters_reads_native_request_headers() -> None:
    """Several header parameters on one handler resolve from the native request header collection."""
    app = Vertebra()

    @app.get("/ceremony")
    def ceremony(session_id: FromHeader[str], challenge_id: FromHeader[str]) -> dict[str, str]:
        return {"session": session_id, "challenge": challenge_id}

    spec = compile_handler_spec(app._handlers[_make_handler_id("GET", "/ceremony")])
    request = Request.from_parts("GET", "/ceremony", b"", headers=[("Session-Id", "s1"), ("Challenge-Id", "c1")])
    assert spec.invoker(request) == {"session": "s1", "challenge": "c1"}


@pytest.mark.parametrize(
    "statement",
    [
        "from vertebra import FromHeader",
        "from vertebra import JSONBody",
        "import vertebra.framework.params",
        "import vertebra.framework.di",
        "from vertebra.framework.di.registry import DIRegistry",
    ],
)
def test_parameter_markers_import_first_in_a_fresh_interpreter(statement: str) -> None:
    """Parameter markers and the DI package import in either order without a partially initialised module."""
    result = subprocess.run([sys.executable, "-c", statement], capture_output=True, text=True, check=False)
    assert result.returncode == 0, result.stderr


def test_kwarg_definition_caches_msgspec_meta_and_body_part_limit() -> None:
    """Verify identical constraint tuples share cached msgspec.Meta and BodyKwarg validates part limits."""
    first = QueryParameter("limit", ge=1, le=50)
    second = HeaderParameter("x-limit", ge=1, le=50)
    assert first._msgspec_meta() is second._msgspec_meta()
    assert QueryParameter("unconstrained")._msgspec_meta() is None

    body_spec = Body(multipart_form_part_limit=16)
    assert isinstance(body_spec, BodyKwarg)
    assert body_spec.multipart_form_part_limit == 16
    with pytest.raises(ParamConflictError):
        BodyKwarg(multipart_form_part_limit=0)


@pytest.mark.parametrize(
    ("bad_input", "expected_exc"),
    [
        ({"x": QueryParameter("x")}, TypeError),
        ("x", TypeError),
        (["not-a-param"], TypeError),
        ([QueryParameter()], ParamConflictError),
        ([ParameterKwarg(name="x")], ParamConflictError),
        ([HeaderParameter("X-Tenant"), HeaderParameter("x-tenant")], ParamConflictError),
        ([QueryParameter("page"), QueryParameter("page")], ParamConflictError),
    ],
)
def test_layer_parameters_validation_errors(bad_input: Any, expected_exc: type[Exception]) -> None:
    """Verify LayerParameters requires a sequence of named, typed, non-duplicate ParameterKwarg items."""
    with pytest.raises(expected_exc):
        LayerParameters(bad_input)


def test_layer_parameters_over_merge_consumer_override_and_orphans() -> None:
    """Verify .over() merges ASCII-case-insensitively for headers, consumers override layers, and orphans validate."""
    outer = LayerParameters(
        [
            HeaderParameter("X-Tenant", min_length=2, description="outer"),
            QueryParameter("page", ge=1, le=100),
            CookieParameter("sid", annotation=str, required=False),
            PathParameter("org", annotation=str, documentation_only=True),
        ]
    )
    inner = LayerParameters(
        [
            HeaderParameter("x-tenant", max_length=12, description="inner"),
            QueryParameter("page", le=25),
        ]
    )
    merged = inner.over(outer)
    tenant = merged.get("header", "X-TENANT")
    assert tenant is not None
    assert tenant.min_length == 2
    assert tenant.max_length == 12
    assert tenant.description == "inner"

    page = merged.get("query", "page")
    assert page is not None
    assert page.ge == 1
    assert page.le == 25

    consumer = extract_param_declaration("page", Annotated[int, QueryParameter("page", le=10)])
    assert consumer is not None
    tenant_consumer = extract_param_declaration("x_tenant", FromHeader[str])
    assert tenant_consumer is not None
    resolved = apply_layer_parameters([consumer, tenant_consumer], merged)
    by_key = {decl.param_key: decl for decl in resolved}
    assert ("path", "org") not in by_key
    assert by_key[("query", "page")].constraints is not None
    assert by_key[("query", "page")].constraints.ge == 1
    assert by_key[("query", "page")].constraints.le == 10

    compiled = compile_request_params(resolved)
    validated = compiled.extract_and_validate(_make_request(query="page=5", headers={"X-Tenant": "acme"}))
    assert validated[("query", "page")] == 5
    assert validated[("header", "x-tenant")] == "acme"
    assert validated[("cookie", "sid")] is None

    with pytest.raises(ParamConflictError):
        apply_layer_parameters([], [HeaderParameter("X-Untyped")])


class _NestedOrderItem(msgspec.Struct, frozen=True):
    qty: int
    price: float


class _NestedOrderPayload(msgspec.Struct, frozen=True):
    qty: int
    items: list[_NestedOrderItem]


@pytest.mark.parametrize(
    ("body", "expected_key", "expected_message"),
    [
        (b'{"qty": "bad", "items": []}', "qty", "Expected `int`, got `str`"),
        (
            b'{"qty": 1, "items": [{"qty": 1, "price": "nope"}]}',
            "items[0].price",
            "Expected `float`, got `str`",
        ),
        (b'{"items": []}', "qty", "Object missing required field `qty`"),
        (
            b'{"qty": 1, "items": [{"qty": 1}]}',
            "items[0].price",
            "Object missing required field `price`",
        ),
    ],
    ids=["top_level_field", "nested_array_field", "missing_root_field", "missing_nested_field"],
)
def test_body_validation_error_extracts_nested_key_and_strips_path_suffix(
    body: bytes,
    expected_key: str,
    expected_message: str,
) -> None:
    """Body msgspec.ValidationError emits Litestar extra with nested key, source='body', and stripped message."""
    decl = extract_param_declaration("payload", JSONBody[_NestedOrderPayload])
    assert decl is not None
    compiled = compile_request_params([decl])

    with pytest.raises(ParamValidationError) as exc_info:
        compiled.extract_and_validate(_make_request(body=body))

    err = exc_info.value
    assert err.status_code == 400
    assert err.errors == ({"source": "body", "key": expected_key, "message": expected_message},)
    assert "- at `" not in err.errors[0]["message"]


@pytest.mark.parametrize(
    "body",
    [b"{malformed", b"123"],
    ids=["malformed_json_decode_error", "root_type_validation_error"],
)
def test_malformed_json_and_root_body_errors_omit_key(body: bytes) -> None:
    """Malformed JSON DecodeError and root-level body errors emit source='body' without a key."""
    decl = extract_param_declaration("payload", JSONBody[ItemPayload])
    assert decl is not None
    compiled = compile_request_params([decl])

    with pytest.raises(ParamValidationError) as exc_info:
        compiled.extract_and_validate(_make_request(body=body))

    err = exc_info.value
    assert err.status_code == 400
    assert len(err.errors) == 1
    assert err.errors[0]["source"] == "body"
    assert "key" not in err.errors[0]
    assert err.errors[0]["message"]


@pytest.mark.parametrize(
    ("decl", "request_kwargs", "expected_source", "expected_key"),
    [
        (
            extract_param_declaration("limit", FromQuery[int]),
            {"query": "limit=not-an-int"},
            "query",
            "limit",
        ),
        (
            extract_param_declaration("ids", FromQuery[list[int]]),
            {"query": "ids=1&ids=bad"},
            "query",
            "ids[1]",
        ),
        (
            extract_param_declaration("count", Annotated[int, HeaderParameter("X-Count")]),
            {"headers": {"X-Count": "abc"}},
            "header",
            "x-count",
        ),
        (
            extract_param_declaration("session_num", FromCookie[int]),
            {"headers": {"Cookie": "session_num=bad"}},
            "cookie",
            "session_num",
        ),
        (
            extract_param_declaration("item_id", FromPath[int], path_param_names={"item_id"}),
            {"path_params": {"item_id": "bad"}},
            "path",
            "item_id",
        ),
    ],
    ids=["query", "query_sequence_subpath", "header", "cookie", "path"],
)
def test_param_validation_errors_emit_litestar_extra_across_locations(
    decl: ParamDeclaration | None,
    request_kwargs: dict[str, Any],
    expected_source: str,
    expected_key: str,
) -> None:
    """Query, header, cookie, and path validation errors emit Litestar {key, message, source} entries."""
    assert decl is not None
    compiled = compile_request_params([decl])

    with pytest.raises(ParamValidationError) as exc_info:
        compiled.extract_and_validate(_make_request(**request_kwargs))

    err = exc_info.value
    assert err.status_code == 400
    assert len(err.errors) == 1
    assert err.errors[0]["source"] == expected_source
    assert err.errors[0]["key"] == expected_key
    assert err.errors[0]["message"] == "Expected `int`, got `str`"


def test_generic_param_validation_fallback_omits_source_and_key() -> None:
    """Generic fallback when no synthetic field matches omits both source and key."""
    from vertebra.framework.params.request import _build_param_validation_error

    err = _build_param_validation_error(msgspec.ValidationError("Expected `object`, got `int`"), {})
    assert err.status_code == 400
    assert err.errors == ({"message": "Expected `object`, got `int`"},)


class _CountingHeaders:
    """Minimal header reader double tracking direct lookup calls vs as_dict materialization."""

    def __init__(self, pairs: Mapping[str, str] | Sequence[tuple[str, str]]) -> None:
        self._pairs: list[tuple[str, str]] = (
            [(k.lower(), v) for k, v in pairs.items()]
            if isinstance(pairs, Mapping)
            else [(k.lower(), v) for k, v in pairs]
        )
        self._lower: dict[str, str] = dict(self._pairs)
        self.get_calls = 0
        self.get_all_calls = 0
        self.as_dict_calls = 0

    def get(self, key: str, default: str | None = None) -> str | None:
        self.get_calls += 1
        target = key.lower()
        for k, v in self._pairs:
            if k == target:
                return v
        return default

    def get_all(self, key: str) -> list[str]:
        self.get_all_calls += 1
        target = key.lower()
        return [v for k, v in self._pairs if k == target]

    def as_dict(self) -> dict[str, str]:
        self.as_dict_calls += 1
        return dict(self._lower)


class _HeaderOnlyRequest:
    """Minimal request double exposing headers and empty path/query attributes."""

    def __init__(self, headers: _CountingHeaders) -> None:
        self.headers = headers
        self.path_params: dict[str, str] = {}
        self.query = ""


@pytest.mark.parametrize(
    "header_count",
    [2, 3, 4, 6],
    ids=["2_headers", "3_headers", "4_headers", "6_headers"],
)
def test_header_extraction_across_direct_and_dict_thresholds(header_count: int) -> None:
    """2, 3, 4, and 6 declared headers produce identical values, defaults, case-insensitive lookup, and errors."""
    decls: list[ParamDeclaration] = []
    first = extract_param_declaration("h0", Annotated[int, HeaderParameter("X-H0")])
    assert first is not None
    decls.append(first)
    for idx in range(1, header_count - 1):
        decl = extract_param_declaration(f"h{idx}", Annotated[str, HeaderParameter(f"X-H{idx}")])
        assert decl is not None
        decls.append(decl)
    last_idx = header_count - 1
    last = extract_param_declaration(
        f"h{last_idx}",
        Annotated[str, HeaderParameter(f"X-H{last_idx}")],
        has_default=True,
        default="default-header-value",
    )
    assert last is not None
    decls.append(last)

    compiled = compile_request_params(decls)
    param_keys = tuple(decl.param_key for decl in decls)
    pos_extractor = compiled.compile_positional_extractor(param_keys)
    assert pos_extractor is not None

    wire_headers: dict[str, str] = {"x-h0": "42"}
    for idx in range(1, header_count - 1):
        name = f"x-h{idx}" if idx % 2 == 1 else f"X-H{idx}"
        wire_headers[name] = f"val-{idx}"

    request = _make_request(headers=wire_headers)
    extracted = compiled.extract_and_validate(request)
    positional = pos_extractor(request, {})

    expected_tuple = (42, *(f"val-{idx}" for idx in range(1, header_count - 1)), "default-header-value")
    expected_dict = dict(zip(param_keys, expected_tuple, strict=True))
    assert extracted == expected_dict
    assert positional == expected_tuple

    bad_headers = dict(wire_headers)
    bad_headers["x-h0"] = "not-an-int"
    bad_request = _make_request(headers=bad_headers)

    with pytest.raises(ParamValidationError) as exc_dict:
        compiled.extract_and_validate(bad_request)
    with pytest.raises(ParamValidationError) as exc_pos:
        pos_extractor(bad_request, {})

    assert exc_dict.value.status_code == 400
    assert exc_pos.value.status_code == 400
    assert exc_dict.value.errors == exc_pos.value.errors
    assert exc_pos.value.errors[0]["source"] == "header"
    assert exc_pos.value.errors[0]["key"] == "x-h0"


@pytest.mark.parametrize(
    ("header_count", "expect_as_dict"),
    [(1, False), (2, False), (4, False), (5, True), (6, True)],
    ids=["1_direct", "2_direct", "4_direct", "5_as_dict", "6_as_dict"],
)
def test_header_direct_lookup_threshold_avoids_as_dict(header_count: int, expect_as_dict: bool) -> None:
    """Up to 4 declared headers use Headers.get without calling as_dict(); 5+ fall back to as_dict()."""
    decls = [
        decl
        for idx in range(header_count)
        if (decl := extract_param_declaration(f"h{idx}", Annotated[str, HeaderParameter(f"X-H{idx}")])) is not None
    ]
    compiled = compile_request_params(decls)
    param_keys = tuple(decl.param_key for decl in decls)
    pos_extractor = compiled.compile_positional_extractor(param_keys)
    assert pos_extractor is not None

    pairs = {f"X-H{idx}": f"v{idx}" for idx in range(header_count)}
    headers_for_dict = _CountingHeaders(pairs)
    extracted = compiled.extract_and_validate(cast("Request", _HeaderOnlyRequest(headers_for_dict)))
    assert (headers_for_dict.as_dict_calls > 0) is expect_as_dict
    assert extracted == {("header", f"x-h{idx}"): f"v{idx}" for idx in range(header_count)}

    headers_for_pos = _CountingHeaders(pairs)
    positional = pos_extractor(cast("Request", _HeaderOnlyRequest(headers_for_pos)), {})
    assert (headers_for_pos.as_dict_calls > 0) is expect_as_dict
    assert positional == tuple(f"v{idx}" for idx in range(header_count))


@pytest.mark.parametrize(
    "header_count",
    [1, 4, 5],
    ids=["1_header", "4_headers", "5_headers"],
)
def test_repeated_headers_use_last_wins_consistently_across_thresholds(header_count: int) -> None:
    """Repeated headers resolve last-wins identically at 1, 4, and 5 declared header parameters."""
    decls = [
        decl
        for idx in range(header_count)
        if (decl := extract_param_declaration(f"h{idx}", Annotated[str, HeaderParameter(f"X-H{idx}")])) is not None
    ]
    compiled = compile_request_params(decls)
    param_keys = tuple(decl.param_key for decl in decls)
    pos_extractor = compiled.compile_positional_extractor(param_keys)
    assert pos_extractor is not None

    wire_pairs: list[tuple[str, str]] = [("X-H0", "first"), ("x-h0", "second")]
    for idx in range(1, header_count):
        wire_pairs.append((f"X-H{idx}", f"old-{idx}"))
        wire_pairs.append((f"x-h{idx}", f"new-{idx}"))

    request = _make_request(headers=wire_pairs)
    expected_tuple = ("second", *(f"new-{idx}" for idx in range(1, header_count)))
    expected_dict = dict(zip(param_keys, expected_tuple, strict=True))

    assert compiled.extract_and_validate(request) == expected_dict
    assert pos_extractor(request, {}) == expected_tuple


def test_compile_positional_extractor_single_multi_and_sequence_query() -> None:
    """Positional extractor handles 1-tuples, path+query+header+cookie, sequence queries, and validation errors."""
    single_decl = extract_param_declaration("limit", FromQuery[int])
    assert single_decl is not None
    single_compiled = compile_request_params([single_decl])
    single_extract = single_compiled.compile_positional_extractor((single_decl.param_key,))
    assert single_extract is not None
    assert single_extract(_make_request(query="limit=9"), {}) == (9,)

    with pytest.raises(ParamValidationError) as missing_exc:
        single_extract(_make_request(), {})
    assert missing_exc.value.errors[0]["source"] == "query"
    assert missing_exc.value.errors[0]["key"] == "limit"

    with pytest.raises(ParamValidationError) as bad_type_exc:
        single_extract(_make_request(query="limit=oops"), {})
    assert bad_type_exc.value.errors[0]["source"] == "query"
    assert bad_type_exc.value.errors[0]["key"] == "limit"

    multi_decls = [
        decl
        for decl in (
            extract_param_declaration("item_id", FromPath[int], path_param_names={"item_id"}),
            extract_param_declaration("q", FromQuery[str], has_default=True, default="default-q"),
            extract_param_declaration("x_tenant", FromHeader[str]),
            extract_param_declaration("session_id", FromCookie[str]),
        )
        if decl is not None
    ]
    multi_compiled = compile_request_params(multi_decls)
    multi_keys = tuple(decl.param_key for decl in multi_decls)
    multi_extract = multi_compiled.compile_positional_extractor(multi_keys)
    assert multi_extract is not None

    req = _make_request(
        query="q=custom",
        headers={"X-Tenant": "acme", "Cookie": "session_id=test-token-placeholder"},
        path_params={"item_id": "11"},
    )
    assert multi_extract(req, {}) == (11, "custom", "acme", "test-token-placeholder")
    assert multi_extract(req, {"item_id": 99}) == (99, "custom", "acme", "test-token-placeholder")
    req_default = _make_request(
        headers={"X-Tenant": "acme", "Cookie": "session_id=test-token-placeholder"},
        path_params={"item_id": "12"},
    )
    assert multi_extract(req_default, {}) == (12, "default-q", "acme", "test-token-placeholder")

    seq_decls = [
        decl
        for decl in (
            extract_param_declaration("tags", FromQuery[list[str]]),
            extract_param_declaration("page", FromQuery[int], has_default=True, default=1),
        )
        if decl is not None
    ]
    seq_compiled = compile_request_params(seq_decls)
    seq_extract = seq_compiled.compile_positional_extractor(tuple(decl.param_key for decl in seq_decls))
    assert seq_extract is not None
    assert seq_extract(_make_request(query="tags=a&tags=b&page=2&page=5"), {}) == (["a", "b"], 5)
    assert seq_extract(_make_request(query="tags=solo"), {}) == (["solo"], 1)

    with pytest.raises(ParamValidationError) as seq_err:
        seq_extract(_make_request(query="tags=a&page=not-int"), {})
    assert seq_err.value.errors[0]["source"] == "query"
    assert seq_err.value.errors[0]["key"] == "page"


@pytest.mark.parametrize(
    "case",
    ["empty_keys", "body_present", "skip_validation_present", "unknown_key"],
    ids=["empty_keys", "body_present", "skip_validation_present", "unknown_key"],
)
def test_compile_positional_extractor_returns_none_when_ineligible(case: str) -> None:
    """Empty param_keys, Body params, SkipValidation params, and unknown keys return None."""
    q_decl = extract_param_declaration("limit", FromQuery[int])
    assert q_decl is not None

    if case == "empty_keys":
        compiled = compile_request_params([q_decl])
        assert compiled.compile_positional_extractor(()) is None
    elif case == "body_present":
        body_decl = extract_param_declaration("payload", JSONBody[ItemPayload])
        assert body_decl is not None
        compiled = compile_request_params([q_decl, body_decl])
        assert compiled.compile_positional_extractor((q_decl.param_key,)) is None
    elif case == "skip_validation_present":
        skip_decl = extract_param_declaration("raw", SkipValidation[FromQuery[str]])
        assert skip_decl is not None
        compiled = compile_request_params([q_decl, skip_decl])
        assert compiled.compile_positional_extractor((q_decl.param_key, skip_decl.param_key)) is None
    else:
        compiled = compile_request_params([q_decl])
        assert compiled.compile_positional_extractor((("query", "absent"),)) is None


@pytest.mark.parametrize(
    "struct_cls",
    [
        ParamDeclaration,
        KwargDefinition,
        ParameterKwarg,
        QueryParameter,
        HeaderParameter,
        CookieParameter,
        PathParameter,
        BodyKwarg,
    ],
    ids=lambda cls: cls.__name__,
)
def test_param_marker_and_declaration_structs_enable_gc(struct_cls: type[msgspec.Struct]) -> None:
    """Parameter declarations and marker descriptors enable GC tracking."""
    assert struct_cls.__struct_config__.gc is True


def test_compiled_request_params_struct_enables_gc() -> None:
    """Dynamically defined RequestParamsStruct enables GC tracking."""
    decl = extract_param_declaration("limit", FromQuery[int])
    assert decl is not None
    compiled = compile_request_params([decl])
    assert compiled.validation_struct is not None
    assert compiled.validation_struct.__struct_config__.gc is True


@pytest.mark.parametrize("qs", ["", "&&", "?a=1&a=&=b&debug&&a=b=c&", "a=+&a=%2b&b=%20&c=%ZZ", "é=東京&b=1"])
def test_query_parser_matches_url_decoding(qs: str) -> None:
    from urllib.parse import parse_qsl

    from vertebra.framework.params.request import _parse_query_dict, _parse_query_multi_dict

    pairs = parse_qsl(qs.lstrip("?"), keep_blank_values=True)
    expected: dict[str, list[str]] = {}
    for key, value in pairs:
        expected.setdefault(key, []).append(value)
    assert _parse_query_dict(qs) == dict(pairs)
    assert _parse_query_multi_dict(qs) == expected


@pytest.mark.parametrize(
    ("annotation", "has_default", "default"),
    [
        (EmptyType, False, None),
        (Empty, False, None),
        (int | EmptyType, False, None),
        (list[EmptyType], False, None),
        (dict[str, EmptyType], False, None),
        (cast("Any", FromQuery)[int | EmptyType], False, None),
        (BadEmptyUnionAlias, False, None),
        (msgspec.UnsetType, False, None),
        (FromQuery[msgspec.UnsetType], False, None),
        (int, True, msgspec.UNSET),
        (int, True, Empty),
        (Annotated[int, QueryParameter("q", default=msgspec.UNSET)], False, None),
        (Annotated[ItemPayload, BodyKwarg(default=msgspec.UNSET)], False, None),
    ],
    ids=[
        "empty_type",
        "empty_literal",
        "union_empty_type",
        "list_empty_type",
        "dict_empty_type",
        "from_query_union_empty_type",
        "alias_empty_type",
        "top_level_unset_type",
        "from_query_unset_type",
        "signature_default_unset",
        "signature_default_empty",
        "param_kwarg_default_unset",
        "body_kwarg_default_unset",
    ],
)
def test_sentinel_rejection_raises_param_conflict(annotation: Any, has_default: bool, default: Any) -> None:
    """EmptyType, top-level UnsetType, and UNSET/Empty defaults raise ParamConflictError."""
    with pytest.raises(ParamConflictError):
        extract_param_declaration("param", annotation, has_default=has_default, default=default)


def test_union_with_unset_type_without_unset_default_and_dependency_sentinel_stay_allowed() -> None:
    """Unions with UnsetType (without default=UNSET) and Dependency annotations remain valid."""
    union_decl = extract_param_declaration("param", cast("Any", FromQuery)[str | msgspec.UnsetType])
    assert union_decl is not None
    assert union_decl.location == "query"
    assert extract_param_declaration("dep_empty", Annotated[EmptyType, Dependency()]) is None
    assert extract_param_declaration("dep_unset", Annotated[msgspec.UnsetType, Dependency()]) is None


@pytest.mark.parametrize(
    "annotation",
    [
        Annotated[ItemPayload, Body(), Body()],
        Annotated[ItemPayload, Body(), Body(media_type="application/x-msgpack")],
        Annotated[int, QueryParameter("q"), QueryParameter("q")],
        Annotated[int, QueryParameter("q", ge=1), QueryParameter("q", le=10)],
    ],
    ids=[
        "duplicate_identical_body",
        "duplicate_differing_body",
        "duplicate_identical_query_param",
        "duplicate_differing_query_param",
    ],
)
def test_duplicate_body_or_parameter_kwarg_markers_raise(annotation: Any) -> None:
    """Duplicate BodyKwarg or ParameterKwarg markers raise ParamConflictError."""
    with pytest.raises(ParamConflictError):
        extract_param_declaration("param", annotation)


def test_raw_body_and_type_alias_unwrapping_preserve_semantics() -> None:
    """RawBody stays un-unwrapped while NewType and generic/Callable TypeAliasType unwrap cleanly."""
    raw_decl = extract_param_declaration("payload", RawBody)
    assert raw_decl is not None
    assert raw_decl.location == "body"
    assert raw_decl.annotation is RawBody

    newtype_decl = extract_param_declaration("user_id", UserIdNewType)
    assert newtype_decl is not None
    assert newtype_decl.location == "query"
    assert newtype_decl.annotation is int

    alias_decl = extract_param_declaration(
        "count",
        Annotated[PlainMetaAlias, msgspec.Meta(title="outer"), QueryParameter(le=100)],
    )
    assert alias_decl is not None
    assert alias_decl.location == "query"
    assert alias_decl.constraints == QueryParameter(le=100)
    alias_meta = [item for item in get_args(alias_decl.annotation)[1:] if isinstance(item, msgspec.Meta)]
    assert alias_meta == [msgspec.Meta(gt=0, title="outer")]

    generic_decl = extract_param_declaration("score", GenericMetaAlias[int])
    assert generic_decl is not None
    assert generic_decl.location == "query"
    assert get_args(generic_decl.annotation) == (int, msgspec.Meta(gt=0))

    callable_dep = extract_param_declaration("fn", Annotated[CallableAlias[int, str], Dependency()])
    assert callable_dep is None

    seq_decl = extract_param_declaration("tags", Annotated[list[str], msgspec.Meta(min_length=1)])
    assert seq_decl is not None
    assert seq_decl.location == "query"
    compiled = compile_request_params([seq_decl])
    assert compiled.extract_and_validate(_make_request(query="tags=a&tags=b"))[seq_decl.param_key] == ["a", "b"]


@pytest.mark.parametrize(
    ("base_annotation", "expected_field", "expected_value", "wrap_optional"),
    [
        ("Gt", "gt", 0, False),
        ("Ge", "ge", 1, False),
        ("Lt", "lt", 10, False),
        ("Le", "le", 100, False),
        ("Interval", "gt", 0, True),
        ("Len", "min_length", 2, False),
        ("MultipleOf", "multiple_of", 5, False),
    ],
)
def test_annotated_types_unwrap_into_single_msgspec_meta(
    base_annotation: str,
    expected_field: str,
    expected_value: int,
    wrap_optional: bool,
) -> None:
    """annotated_types constraints unwrap and merge into a single msgspec.Meta without duplicates."""
    at = pytest.importorskip("annotated_types")
    constraint_map: dict[str, tuple[Any, type[Any]]] = {
        "Gt": (at.Gt(0), int),
        "Ge": (at.Ge(1), int),
        "Lt": (at.Lt(10), int),
        "Le": (at.Le(100), int),
        "Interval": (at.Interval(gt=0, le=50), int),
        "Len": (at.Len(min_length=2, max_length=8), str),
        "MultipleOf": (at.MultipleOf(5), int),
    }
    constraint, scalar = constraint_map[base_annotation]
    inner: Any = Annotated[scalar, constraint]
    annotation = inner | None if wrap_optional else inner
    decl = extract_param_declaration("val", annotation)
    assert decl is not None
    assert decl.location == "query"

    target = (
        next(arg for arg in get_args(decl.annotation) if arg is not type(None)) if wrap_optional else decl.annotation
    )
    assert get_origin(target) is Annotated
    metas = [item for item in get_args(target)[1:] if isinstance(item, msgspec.Meta)]
    assert len(metas) == 1
    assert getattr(metas[0], expected_field) == expected_value
    msgspec.inspect.type_info(decl.annotation)


def test_attach_merged_meta_folds_nested_and_optional_annotations() -> None:
    """_attach_merged_meta tightens bounds and never emits duplicate msgspec.Meta instances."""
    at = pytest.importorskip("annotated_types")
    type PosInt = Annotated[int, at.Gt(0)]

    nested = extract_param_declaration(
        "nested",
        Annotated[Annotated[int, msgspec.Meta(gt=0)], QueryParameter(le=100)],
    )
    assert nested is not None
    assert get_origin(nested.annotation) is Annotated
    merged_nested = _attach_merged_meta(
        nested.annotation, nested.constraints._msgspec_meta() if nested.constraints else None
    )
    assert get_args(merged_nested) == (int, msgspec.Meta(gt=0, le=100))
    msgspec.inspect.type_info(merged_nested)

    optional_alias = extract_param_declaration(
        "opt",
        Annotated[PosInt | None, QueryParameter(le=100)],
    )
    assert optional_alias is not None
    merged_opt = _attach_merged_meta(
        optional_alias.annotation,
        optional_alias.constraints._msgspec_meta() if optional_alias.constraints else None,
    )
    opt_arm = next(arg for arg in get_args(merged_opt) if arg is not type(None))
    assert get_args(opt_arm) == (int, msgspec.Meta(gt=0, le=100))
    msgspec.inspect.type_info(merged_opt)

    tightened = _attach_merged_meta(
        Annotated[int, msgspec.Meta(gt=1, le=50, title="base")],
        msgspec.Meta(gt=5, le=20, title="override"),
    )
    assert get_args(tightened) == (int, msgspec.Meta(gt=5, le=20, title="override"))


def test_param_declaration_preserves_body_kwarg_metadata() -> None:
    """Body(...) OpenAPI metadata remains accessible on ParamDeclaration.body_kwarg."""
    body_marker = Body(
        title="Create",
        description="New item",
        examples=({"name": "a"},),
        deprecated=True,
        include_in_schema=False,
    )
    decl = extract_param_declaration("payload", Annotated[ItemPayload, body_marker])
    assert decl is not None
    assert decl.location == "body"
    assert decl.body_kwarg == body_marker
    assert decl.body_kwarg is not None
    assert decl.body_kwarg.title == "Create"
    assert decl.body_kwarg.description == "New item"
    assert decl.body_kwarg.examples == ({"name": "a"},)
    assert decl.body_kwarg.deprecated is True
    assert decl.body_kwarg.include_in_schema is False


def test_merged_body_declarations_preserve_and_validate_body_kwarg() -> None:
    """Merging compatible body declarations preserves non-None body_kwarg and rejects conflicts."""
    marker = Body(title="Create", description="Payload")
    plain_decl = extract_param_declaration("payload", ItemPayload)
    marked_decl = extract_param_declaration("payload", Annotated[ItemPayload, marker])
    msgpack_plain = extract_param_declaration(
        "payload", Annotated[ItemPayload, Body(media_type="application/x-msgpack")]
    )
    msgpack_marked = extract_param_declaration(
        "payload",
        Annotated[ItemPayload, Body(media_type="application/x-msgpack", title="Binary")],
    )
    assert plain_decl is not None
    assert marked_decl is not None
    assert msgpack_plain is not None
    assert msgpack_marked is not None

    merged_first = compile_request_params([plain_decl, marked_decl])
    assert merged_first.body_declaration is not None
    assert merged_first.body_declaration.body_kwarg == marker

    merged_second = compile_request_params([marked_decl, plain_decl])
    assert merged_second.body_declaration is not None
    assert merged_second.body_declaration.body_kwarg == marker

    merged_identical = compile_request_params([marked_decl, marked_decl])
    assert merged_identical.body_declaration is not None
    assert merged_identical.body_declaration.body_kwarg == marker

    other_decl = extract_param_declaration("p", Annotated[ItemPayload, Body(title="Other")])
    assert other_decl is not None
    with pytest.raises(ParamConflictError):
        compile_request_params([marked_decl, other_decl])

    with pytest.raises(ParamConflictError):
        compile_request_params([msgpack_plain, msgpack_marked])


@pytest.mark.parametrize(
    ("raw_value", "expected_valid"),
    [
        ("0", False),
        ("1", True),
        ("5", True),
        ("10", True),
        ("11", False),
    ],
)
def test_merged_meta_runtime_enforcement_combines_alias_and_marker(
    raw_value: str,
    expected_valid: bool,
) -> None:
    """Annotated type constraints and QueryParameter bounds merge into one Meta enforced at runtime."""
    at = pytest.importorskip("annotated_types")
    type PosInt = Annotated[int, at.Gt(0)]

    decl = extract_param_declaration("n", Annotated[PosInt, QueryParameter("n", le=10)])
    assert decl is not None
    compiled = compile_request_params([decl])
    assert compiled._dec_hook is None

    request = _make_request(query=f"n={raw_value}")
    if expected_valid:
        assert compiled.extract_and_validate(request)[("query", "n")] == int(raw_value)
    else:
        with pytest.raises(ParamValidationError) as exc_info:
            compiled.extract_and_validate(request)
        assert exc_info.value.status_code == 400
        assert exc_info.value.errors[0]["source"] == "query"
        assert exc_info.value.errors[0]["key"] == "n"


@pytest.mark.parametrize(
    ("case_id", "body", "expected_keys"),
    [
        (
            "nested_items_field",
            b'{"items": [{"name": "ok", "count": 1}, {"name": 123, "count": 2}]}',
            ("items[1].name",),
        ),
        (
            "matrix_2d_index",
            b'{"matrix": [[1, "bad"], [3, 4]]}',
            ("matrix[0][1]",),
        ),
        (
            "root_list_of_models",
            b'[{"name": "ok", "count": "bad"}]',
            ("[0].count",),
        ),
        (
            "multi_error_order",
            b'{"items": [{"count": "bad"}], "matrix": [[1, "oops"]]}',
            ("items[0].name", "items[0].count", "matrix[0][1]"),
        ),
        (
            "deep_nested_tags_index",
            b'{"items": [{"name": "a", "count": 1}, {"name": "b", "count": 2}, {"name": "c", "count": 3, "tags": [123]}]}',
            ("items[2].tags[0]",),
        ),
    ],
)
def test_pydantic_body_validation_errors_format_bracketed_keys(
    case_id: str,
    body: bytes,
    expected_keys: tuple[str, ...],
) -> None:
    """Pydantic ValidationError loc tuples format into bracketed body keys preserving order."""
    pytest.importorskip("pydantic")
    import pydantic

    class SubItem(pydantic.BaseModel):
        name: str
        count: int
        tags: list[str] = []

    class NestedBody(pydantic.BaseModel):
        items: list[SubItem] = []
        matrix: list[list[int]] = []

    annotation: Any = JSONBody[list[SubItem]] if case_id == "root_list_of_models" else JSONBody[NestedBody]
    decl = extract_param_declaration("payload", annotation)
    assert decl is not None
    compiled = compile_request_params([decl])

    with pytest.raises(ParamValidationError) as exc_info:
        compiled.extract_and_validate(_make_request(body=body))

    err = exc_info.value
    assert err.status_code == 400
    assert tuple(item["key"] for item in err.errors) == expected_keys
    assert all(item["source"] == "body" for item in err.errors)
    assert all(bool(item["message"]) for item in err.errors)


def test_pydantic_root_body_error_without_loc_omits_key() -> None:
    """Root-level Pydantic ValidationError with empty loc omits 'key' while keeping source='body'."""
    pytest.importorskip("pydantic")
    import pydantic

    class RootPositivePayload(pydantic.BaseModel):
        value: int

        @pydantic.model_validator(mode="before")
        @classmethod
        def _must_be_object(cls, data: Any) -> Any:
            if isinstance(data, int):
                msg = "must be positive"
                raise ValueError(msg)
            return data

    decl = extract_param_declaration("payload", JSONBody[RootPositivePayload])
    assert decl is not None
    compiled = compile_request_params([decl])

    with pytest.raises(ParamValidationError) as exc_info:
        compiled.extract_and_validate(_make_request(body=b"0"))

    err = exc_info.value
    assert err.status_code == 400
    assert len(err.errors) == 1
    assert err.errors[0]["source"] == "body"
    assert "key" not in err.errors[0]
    assert "must be positive" in err.errors[0]["message"]


@pytest.mark.parametrize(
    ("location_type", "wire_name", "request_kwargs", "expected_source"),
    [
        (FromQuery, "uid", {"query": "uid=42"}, "query"),
        (FromHeader, "x-uid", {"headers": {"X-Uid": "42"}}, "header"),
        (FromPath, "uid", {"path_params": {"uid": "42"}}, "path"),
        (FromCookie, "uid", {"headers": {"Cookie": "uid=42"}}, "cookie"),
    ],
    ids=["query", "header", "path", "cookie"],
)
def test_custom_pydantic_core_schema_lax_param_decoding_and_positional_parity(
    location_type: Any,
    wire_name: str,
    request_kwargs: dict[str, Any],
    expected_source: str,
) -> None:
    """Custom __get_pydantic_core_schema__ parameters coerce lax inputs across all parameter locations."""
    pytest.importorskip("pydantic")
    from pydantic_core import core_schema

    from vertebra.utils.serializers import pydantic as pydantic_cache_mod

    class CustomId:
        def __init__(self, value: int) -> None:
            self.value = value

        def __eq__(self, other: object) -> bool:
            return isinstance(other, CustomId) and self.value == other.value

        @classmethod
        def __get_pydantic_core_schema__(cls, _source_type: Any, _handler: Any) -> Any:
            def _validate(raw: Any) -> "CustomId":
                parsed = int(raw)
                if parsed <= 0:
                    msg = "id must be positive"
                    raise ValueError(msg)
                return cls(parsed)

            return core_schema.no_info_plain_validator_function(_validate)

    annotation = cast("Any", location_type)[CustomId]
    param_name = "x_uid" if location_type is FromHeader else "uid"
    path_names = {"uid"} if location_type is FromPath else frozenset()
    decl = extract_param_declaration(param_name, annotation, path_param_names=path_names)
    assert decl is not None

    compiled = compile_request_params([decl])
    assert compiled._dec_hook is not None
    positional = compiled.compile_positional_extractor((decl.param_key,))
    assert positional is not None

    req = _make_request(**request_kwargs)
    assert decl.param_key == (expected_source, wire_name)
    assert compiled.extract_and_validate(req)[decl.param_key] == CustomId(42)
    assert positional(req, {}) == (CustomId(42),)
    assert CustomId in pydantic_cache_mod._TYPE_ADAPTER_CACHE


def test_custom_pydantic_param_validation_failure_emits_structured_error() -> None:
    """Failing __get_pydantic_core_schema__ and nested Pydantic parameter errors strip Pydantic traces."""
    pytest.importorskip("pydantic")
    from pydantic_core import core_schema

    class PositiveId:
        def __init__(self, value: int) -> None:
            self.value = value

        @classmethod
        def __get_pydantic_core_schema__(cls, _source_type: Any, _handler: Any) -> Any:
            def _validate(raw: Any) -> "PositiveId":
                parsed = int(raw)
                if parsed <= 0:
                    msg = "must be positive"
                    raise ValueError(msg)
                return cls(parsed)

            return core_schema.no_info_plain_validator_function(_validate)

    class NestedPair:
        @classmethod
        def __get_pydantic_core_schema__(cls, _source_type: Any, _handler: Any) -> Any:
            from vertebra.utils.serializers import decode_json

            return core_schema.no_info_before_validator_function(
                lambda raw: decode_json(raw) if isinstance(raw, (str, bytes)) else raw,
                core_schema.typed_dict_schema(
                    {
                        "items": core_schema.typed_dict_field(
                            core_schema.list_schema(core_schema.int_schema()),
                        ),
                    }
                ),
            )

    scalar_decl = extract_param_declaration("uid", FromQuery[PositiveId])
    list_decl = extract_param_declaration("uids", FromQuery[list[PositiveId]])
    nested_decl = extract_param_declaration("pair", FromHeader[NestedPair])
    assert scalar_decl is not None
    assert list_decl is not None
    assert nested_decl is not None

    scalar_compiled = compile_request_params([scalar_decl])
    scalar_pos = scalar_compiled.compile_positional_extractor((scalar_decl.param_key,))
    assert scalar_pos is not None

    for runner in (
        scalar_compiled.extract_and_validate,
        lambda req: scalar_pos(req, {}),
    ):
        with pytest.raises(ParamValidationError) as scalar_exc:
            runner(_make_request(query="uid=0"))
        assert scalar_exc.value.status_code == 400
        assert scalar_exc.value.errors[0]["source"] == "query"
        assert scalar_exc.value.errors[0]["key"] == "uid"
        assert "must be positive" in scalar_exc.value.errors[0]["message"]
        assert "\n" not in scalar_exc.value.errors[0]["message"]
        assert "errors.pydantic.dev" not in scalar_exc.value.errors[0]["message"]

    list_compiled = compile_request_params([list_decl])
    with pytest.raises(ParamValidationError) as list_exc:
        list_compiled.extract_and_validate(_make_request(query="uids=5&uids=0"))
    assert list_exc.value.status_code == 400
    assert list_exc.value.errors[0]["source"] == "query"
    assert list_exc.value.errors[0]["key"] == "uids[1]"

    nested_compiled = compile_request_params([nested_decl])
    with pytest.raises(ParamValidationError) as nested_exc:
        nested_compiled.extract_and_validate(_make_request(headers={"pair": '{"items": [1, "bad"]}'}))
    assert nested_exc.value.status_code == 400
    assert nested_exc.value.errors[0]["source"] == "header"
    assert nested_exc.value.errors[0]["key"] == "pair.items[1]"


@pytest.mark.parametrize("use_mapping", [False, True], ids=["sequence_predicates", "mapping_lookup"])
def test_type_decoders_precedence_over_pydantic_core_schema(use_mapping: bool) -> None:
    """type_decoders take precedence over __get_pydantic_core_schema__ while non-matching types still use Pydantic."""
    pytest.importorskip("pydantic")
    from pydantic_core import core_schema

    class OverriddenId:
        def __init__(self, raw: str, via: str) -> None:
            self.raw = raw
            self.via = via

        def __eq__(self, other: object) -> bool:
            return isinstance(other, OverriddenId) and self.raw == other.raw and self.via == other.via

        @classmethod
        def __get_pydantic_core_schema__(cls, _source_type: Any, _handler: Any) -> Any:
            return core_schema.no_info_plain_validator_function(lambda v: cls(str(v), "pydantic"))

    class FallbackId:
        def __init__(self, value: int) -> None:
            self.value = value

        def __eq__(self, other: object) -> bool:
            return isinstance(other, FallbackId) and self.value == other.value

        @classmethod
        def __get_pydantic_core_schema__(cls, _source_type: Any, _handler: Any) -> Any:
            return core_schema.no_info_plain_validator_function(lambda v: cls(int(v)))

    overridden_decl = extract_param_declaration("oid", FromQuery[OverriddenId])
    fallback_decl = extract_param_declaration("fid", FromQuery[FallbackId])
    assert overridden_decl is not None
    assert fallback_decl is not None

    type_decoders: Any = (
        {OverriddenId: lambda raw: OverriddenId(str(raw), "mapping")}
        if use_mapping
        else [(lambda tp: tp is OverriddenId, lambda _tp, raw: OverriddenId(str(raw), "sequence"))]
    )
    compiled = compile_request_params([overridden_decl, fallback_decl], type_decoders=type_decoders)
    validated = compiled.extract_and_validate(_make_request(query="oid=abc&fid=99"))

    expected_via = "mapping" if use_mapping else "sequence"
    assert validated[("query", "oid")] == OverriddenId("abc", expected_via)
    assert validated[("query", "fid")] == FallbackId(99)


def test_plain_scalar_enum_uuid_routes_keep_dec_hook_none() -> None:
    """Standard scalar, Enum, and UUID parameters compile with _dec_hook=None for zero overhead."""
    import enum

    class Mode(enum.StrEnum):
        FAST = "fast"

    decls = [
        extract_param_declaration("count", FromQuery[int]),
        extract_param_declaration("uid", FromPath[UUID], path_param_names={"uid"}),
        extract_param_declaration("mode", FromQuery[Mode]),
    ]
    resolved = [decl for decl in decls if decl is not None]
    compiled = compile_request_params(resolved)
    assert compiled._dec_hook is None


async def test_upload_file_methods_and_lazy_exports() -> None:
    """Verify UploadFile sync/async buffer methods and lazy exports across package roots."""
    from vertebra import UploadFile as TopUploadFile
    from vertebra.framework import UploadFile as FrameworkUploadFile
    from vertebra.framework.params import UploadFile as ParamsUploadFile

    assert TopUploadFile is FrameworkUploadFile is ParamsUploadFile

    upload = ParamsUploadFile(
        b"hello-vertebra",
        filename="greeting.txt",
        content_type="text/plain",
        headers={"x-custom": "test-token-placeholder"},
    )
    assert upload.filename == "greeting.txt"
    assert upload.content_type == "text/plain"
    assert upload.headers == {"x-custom": "test-token-placeholder"}
    assert upload.size == 14
    assert "greeting.txt" in repr(upload)
    assert upload.read(5) == b"hello"
    assert await upload.aread() == b"-vertebra"
    assert upload.seek(0) == 0
    assert await upload.aseek(6) == 6
    assert await upload.aread() == b"vertebra"
    upload.close()
    await upload.aclose()


def test_multipart_upload_file_variants_sync_client() -> None:
    """Verify UploadFile, UploadFile | None, and list[UploadFile] decode via SyncTestClient."""
    from vertebra import UploadFile

    app = Vertebra()

    @app.post("/required")
    async def upload_required(file: UploadFile) -> dict[str, Any]:
        data = await file.aread()
        return {"filename": file.filename, "content_type": file.content_type, "size": file.size, "text": data.decode()}

    @app.post("/optional")
    async def upload_optional(file: UploadFile | None = None) -> dict[str, Any]:
        if file is None:
            return {"present": False}
        return {"present": True, "filename": file.filename, "size": file.size}

    @app.post("/many")
    async def upload_many(files: list[UploadFile]) -> list[dict[str, Any]]:
        return [{"filename": item.filename, "content": item.read().decode()} for item in files]

    with SyncTestClient(app) as client:
        res_req = client.post("/required", files={"file": ("note.txt", b"payload-1", "text/plain")})
        assert res_req.status_code == 200
        assert res_req.json() == {
            "filename": "note.txt",
            "content_type": "text/plain",
            "size": 9,
            "text": "payload-1",
        }
        assert client.post("/required").status_code == 400

        assert client.post("/optional").json() == {"present": False}
        res_opt = client.post("/optional", files={"file": ("opt.bin", b"\x00\x01")})
        assert res_opt.status_code == 200
        assert res_opt.json() == {"present": True, "filename": "opt.bin", "size": 2}

        assert client.post("/many").json() == []
        res_many = client.post(
            "/many",
            files=[("files", ("a.txt", b"alpha", "text/plain")), ("files", ("b.txt", b"beta", "text/plain"))],
        )
        assert res_many.status_code == 200
        assert res_many.json() == [
            {"filename": "a.txt", "content": "alpha"},
            {"filename": "b.txt", "content": "beta"},
        ]


async def test_multipart_upload_file_variants_async_client() -> None:
    """Verify UploadFile, UploadFile | None, and list[UploadFile] decode via AsyncTestClient."""
    from vertebra import UploadFile

    app = Vertebra()

    @app.post("/required")
    async def upload_required(file: UploadFile) -> dict[str, Any]:
        data = await file.aread()
        return {"filename": file.filename, "content_type": file.content_type, "size": file.size, "text": data.decode()}

    @app.post("/optional")
    async def upload_optional(file: UploadFile | None = None) -> dict[str, Any]:
        if file is None:
            return {"present": False}
        return {"present": True, "filename": file.filename, "size": file.size}

    @app.post("/many")
    async def upload_many(files: list[UploadFile]) -> list[dict[str, Any]]:
        return [{"filename": item.filename, "content": item.read().decode()} for item in files]

    async with AsyncTestClient(app) as client:
        res_req = await client.post("/required", files={"file": ("note.txt", b"payload-1", "text/plain")})
        assert res_req.status_code == 200
        assert res_req.json() == {
            "filename": "note.txt",
            "content_type": "text/plain",
            "size": 9,
            "text": "payload-1",
        }
        assert (await client.post("/required")).status_code == 400

        assert (await client.post("/optional")).json() == {"present": False}
        res_opt = await client.post("/optional", files={"file": ("opt.bin", b"\x00\x01")})
        assert res_opt.status_code == 200
        assert res_opt.json() == {"present": True, "filename": "opt.bin", "size": 2}

        assert (await client.post("/many")).json() == []
        res_many = await client.post(
            "/many",
            files=[("files", ("a.txt", b"alpha", "text/plain")), ("files", ("b.txt", b"beta", "text/plain"))],
        )
        assert res_many.status_code == 200
        assert res_many.json() == [
            {"filename": "a.txt", "content": "alpha"},
            {"filename": "b.txt", "content": "beta"},
        ]


def test_multipart_mixed_models_quoted_boundary_and_error_semantics() -> None:
    """Verify mixed msgspec/dataclass/Pydantic/dict multipart models, quoted boundaries, 400, and 413 limits."""
    from vertebra import UploadFile

    class UploadForm(msgspec.Struct, frozen=True):
        title: str
        count: int
        document: UploadFile
        attachments: list[UploadFile] = []

    @dataclass(frozen=True)
    class DataclassUploadForm:
        label: str
        document: UploadFile

    app = Vertebra()

    @app.post("/struct")
    def submit_struct(payload: MultipartBody[UploadForm]) -> dict[str, Any]:
        return {
            "title": payload.title,
            "count": payload.count,
            "doc": payload.document.filename,
            "attachments": [item.filename for item in payload.attachments],
        }

    @app.post("/dataclass")
    def submit_dataclass(payload: DataclassUploadForm) -> dict[str, Any]:
        return {"label": payload.label, "doc": payload.document.filename, "size": payload.document.size}

    @app.post("/dict")
    def submit_dict(payload: MultipartBody[dict[str, Any]]) -> dict[str, Any]:
        return {
            "note": payload["note"],
            "file": payload["doc"].filename,
        }

    @app.post("/limited")
    def submit_limited(
        payload: Annotated[UploadFile, Body(media_type="multipart/form-data", multipart_form_part_limit=2)],
    ) -> dict[str, Any]:
        return {"filename": payload.filename}

    @app.post("/limited-default-media")
    def submit_limited_default_media(
        payload: Annotated[list[UploadFile], Body(multipart_form_part_limit=2)],
    ) -> dict[str, Any]:
        return {"count": len(payload)}

    boundary = "----QuotedBoundary42"
    quoted_payload = (
        f"--{boundary}\r\n"
        'Content-Disposition: form-data; name="title"\r\n\r\n'
        "annual-report\r\n"
        f"--{boundary}\r\n"
        'Content-Disposition: form-data; name="count"\r\n\r\n'
        "7\r\n"
        f"--{boundary}\r\n"
        'Content-Disposition: form-data; name="document"; filename="summary.pdf"\r\n'
        "Content-Type: application/pdf\r\n\r\n"
        "PDFDATA\r\n"
        f"--{boundary}\r\n"
        'Content-Disposition: form-data; name="attachments"; filename="extra.txt"\r\n'
        "Content-Type: text/plain\r\n\r\n"
        "EXTRA\r\n"
        f"--{boundary}--\r\n"
    ).encode()

    with SyncTestClient(app) as client:
        res_quoted = client.post(
            "/struct",
            content=quoted_payload,
            headers={"Content-Type": f'multipart/form-data; charset=utf-8; boundary="{boundary}"'},
        )
        assert res_quoted.status_code == 200
        assert res_quoted.json() == {
            "title": "annual-report",
            "count": 7,
            "doc": "summary.pdf",
            "attachments": ["extra.txt"],
        }

        res_dc = client.post(
            "/dataclass",
            data={"label": "spec"},
            files={"document": ("dc.bin", b"1234")},
        )
        assert res_dc.status_code == 200
        assert res_dc.json() == {"label": "spec", "doc": "dc.bin", "size": 4}

        res_dict = client.post(
            "/dict",
            data={"note": "hello"},
            files={"doc": ("note.md", b"# hi", "text/markdown")},
        )
        assert res_dict.status_code == 200
        assert res_dict.json() == {"note": "hello", "file": "note.md"}

        bad_boundary = client.post(
            "/limited",
            content=b"--x\r\n",
            headers={"Content-Type": "multipart/form-data"},
        )
        assert bad_boundary.status_code == 400

        ok_limit = client.post(
            "/limited",
            files=[("a", ("a.txt", b"1")), ("b", ("b.txt", b"2"))],
        )
        assert ok_limit.status_code == 200

        too_many = client.post(
            "/limited",
            files=[("a", ("a.txt", b"1")), ("b", ("b.txt", b"2")), ("c", ("c.txt", b"3"))],
        )
        assert too_many.status_code == 413

        too_many_default_media = client.post(
            "/limited-default-media",
            files=[("a", ("a.txt", b"1")), ("b", ("b.txt", b"2")), ("c", ("c.txt", b"3"))],
        )
        assert too_many_default_media.status_code == 413


def test_multipart_fallback_request_and_pydantic_model() -> None:
    """Verify decode_multipart_body supports pure-Python fallback Requests and Pydantic BaseModel forms."""
    pytest.importorskip("pydantic")
    from pydantic import BaseModel

    from vertebra import UploadFile

    class PydanticUploadForm(BaseModel):
        title: str
        count: int
        file: UploadFile

    class FallbackRequest:
        def __init__(self, body: bytes, headers: dict[str, str]) -> None:
            self.body = body
            self.headers = headers

    boundary = "----FallbackBoundary99"
    body = (
        f"--{boundary}\r\n"
        'Content-Disposition: form-data; name="title"\r\n\r\n'
        "fallback\r\n"
        f"--{boundary}\r\n"
        'Content-Disposition: form-data; name="count"\r\n\r\n'
        "12\r\n"
        f"--{boundary}\r\n"
        'Content-Disposition: form-data; name="file"; filename="fb.txt"\r\n'
        "Content-Type: text/plain\r\n\r\n"
        "from-fallback\r\n"
        f"--{boundary}--\r\n"
    ).encode()

    decoded = decode_multipart_body(
        FallbackRequest(body, {"content-type": f"multipart/form-data; boundary={boundary}"}),
        PydanticUploadForm,
    )
    assert isinstance(decoded, PydanticUploadForm)
    assert decoded.title == "fallback"
    assert decoded.count == 12
    assert decoded.file.filename == "fb.txt"
    assert decoded.file.read() == b"from-fallback"

    assert decode_multipart_body(FallbackRequest(b"", {}), UploadFile | None, optional=True) is None
    assert decode_multipart_body(FallbackRequest(b"", {}), list[UploadFile]) == []
    with pytest.raises(ParamValidationError) as missing_exc:
        decode_multipart_body(FallbackRequest(b"", {}), UploadFile)
    assert missing_exc.value.status_code == 400


def test_multipart_nested_pydantic_sequence_validation_uses_bracketed_loc_key() -> None:
    """Verify multipart nested Pydantic ValidationError paths emit bracketed items[0].name keys."""
    pytest.importorskip("pydantic")
    from pydantic import BaseModel, Json

    from vertebra.utils.serializers import encode_json_bytes

    class ItemInput(BaseModel):
        name: str

    class BatchUpload(BaseModel):
        items: list[Json[ItemInput]]

    boundary = "----MultipartBracketLoc99"
    bad_item = encode_json_bytes({"wrong": 1})
    body = (
        f"--{boundary}\r\n"
        'Content-Disposition: form-data; name="items"\r\n'
        "Content-Type: application/json\r\n\r\n"
        f"{bad_item.decode()}\r\n"
        f"--{boundary}--\r\n"
    ).encode()

    class FallbackRequest:
        def __init__(self, raw_body: bytes, headers: dict[str, str]) -> None:
            self.body = raw_body
            self.headers = headers

    with pytest.raises(ParamValidationError) as exc_info:
        decode_multipart_body(
            FallbackRequest(body, {"content-type": f"multipart/form-data; boundary={boundary}"}),
            BatchUpload,
        )
    assert exc_info.value.status_code == 400
    assert any(err.get("key") == "items[0].name" for err in exc_info.value.errors)


@pytest.mark.parametrize(
    (
        "converter_name",
        "registered_name",
        "regex",
        "parser",
        "formatter",
        "path_template",
        "valid_seg",
        "expected_val",
        "invalid_seg",
        "expected_reversed",
    ),
    [
        pytest.param(
            "slug",
            "slug",
            r"[a-z0-9]+(?:-[a-z0-9]+)*",
            str,
            None,
            "/posts/{slug_id:slug}",
            "hello-world-2",
            "hello-world-2",
            "Hello_World!",
            "/posts/hello-world-2",
            id="slug",
        ),
        pytest.param(
            "ulid",
            "ULID",
            r"[0-9A-HJKMNP-TV-Z]{26}",
            str.lower,
            str.upper,
            "/items/{item_id:ulid}",
            "01ARZ3NDEKTSV4RRFFQ69G5FAV",
            "01arz3ndektsv4rrffq69g5fav",
            "not-a-ulid",
            "/items/01ARZ3NDEKTSV4RRFFQ69G5FAV",
            id="ulid",
        ),
        pytest.param(
            "hex-int",
            "hex-int",
            r"[0-9a-fA-F]+",
            lambda raw: int(raw, 16),
            lambda val: format(val, "x"),
            "/colors/{code:hex-int}",
            "ff0a",
            0xFF0A,
            "zzzz",
            "/colors/ff0a",
            id="hex-int",
        ),
    ],
)
def test_custom_path_param_converter_end_to_end_and_reverse(
    converter_name: str,
    registered_name: str,
    regex: str,
    parser: Callable[[str], Any],
    formatter: Callable[[Any], str] | None,
    path_template: str,
    valid_seg: str,
    expected_val: Any,
    invalid_seg: str,
    expected_reversed: str,
) -> None:
    """Custom converters on Vertebra parse valid segments, reject regex mismatches with 404 without calling parser, and reverse URLs."""
    parser_calls: list[str] = []

    def tracked_parser(raw: str) -> Any:
        parser_calls.append(raw)
        return parser(raw)

    param_name = path_template.split("{", 1)[1].split(":", 1)[0]

    def typed_handler_factory() -> Callable[..., dict[str, Any]]:
        if param_name == "slug_id":

            @get(path_template, name="custom_item")
            def h_slug(slug_id: str) -> dict[str, Any]:
                return {"value": slug_id}

            return h_slug
        if param_name == "item_id":

            @get(path_template, name="custom_item")
            def h_ulid(item_id: str) -> dict[str, Any]:
                return {"value": item_id}

            return h_ulid

        @get(path_template, name="custom_item")
        def h_hex(code: int) -> dict[str, Any]:
            return {"value": code}

        return h_hex

    handler = typed_handler_factory()
    app = Vertebra()
    registered = app.register_param_type(
        registered_name,
        tracked_parser,
        regex=regex,
        formatter=formatter,
    )
    assert registered.name == converter_name
    app.register(handler)

    valid_path = expected_reversed if converter_name != "ulid" else f"/items/{valid_seg}"
    invalid_path = f"/{path_template.strip('/').split('/')[0]}/{invalid_seg}"

    with SyncTestClient(app) as client:
        ok_resp = client.get(valid_path)
        assert ok_resp.status_code == 200
        assert ok_resp.json() == {"value": expected_val}
        assert parser_calls == [valid_seg]

        bad_resp = client.get(invalid_path)
        assert bad_resp.status_code == 404
        assert parser_calls == [valid_seg]

    assert app.route_reverse("custom_item", **{param_name: expected_val}) == expected_reversed
    with pytest.raises(NoRouteMatchFoundException):
        app.route_reverse("custom_item", **{param_name: invalid_seg})


@pytest.mark.parametrize(
    ("on_error", "expected_status"),
    [
        pytest.param("not_found", 404, id="not_found"),
        pytest.param("validation_error", 422, id="validation_error"),
    ],
)
def test_custom_path_param_converter_error_policy(
    on_error: Any,
    expected_status: int,
) -> None:
    """Custom path converters honor on_error='not_found' (404) and on_error='validation_error' (422)."""

    def parse_even_hex(raw: str) -> int:
        val = int(raw, 16)
        if val % 2 != 0:
            msg = "hexint must be even"
            raise ValueError(msg)
        return val

    @get("/hex/{val:hexint}")
    def get_hex(val: int) -> dict[str, int]:
        return {"val": val}

    app = Vertebra()
    app.register_param_type(
        "hexint",
        parse_even_hex,
        regex=r"[0-9a-fA-F]+",
        on_error=on_error,
    )
    app.register(get_hex)

    with SyncTestClient(app) as client:
        assert client.get("/hex/0a").status_code == 200
        assert client.get("/hex/0a").json() == {"val": 10}
        assert client.get("/hex/not-hex").status_code == expected_status
        assert client.get("/hex/0b").status_code == expected_status

    extractor = _compile_path_extractor(app.routes[0].segments)
    expected_exc: type[Exception] = NotFoundException if on_error == "not_found" else ValidationException
    with pytest.raises(expected_exc) as exc_info:
        extractor(_make_request(method="GET", path="/hex/0b"))
    assert getattr(exc_info.value, "status_code", None) == expected_status


def test_custom_path_param_router_and_global_registration() -> None:
    """Router.register_param_type and global register_path_converter work across Router, extractors, and compiled coercion."""

    @get("/records/{slug_val:slug}")
    def router_handler(slug_val: str) -> dict[str, str]:
        return {"slug": slug_val}

    router = Router("/api")
    router.register_param_type("slug", str.lower, regex=r"[a-zA-Z0-9-]+")
    router.register(router_handler)
    assert router.routes[0].reverse(slug_val="Hello-1") == "/api/records/Hello-1"

    app = Vertebra(route_handlers=[router])
    with SyncTestClient(app) as client:
        resp = client.get("/api/records/Hello-1")
        assert resp.status_code == 200
        assert resp.json() == {"slug": "hello-1"}
        assert client.get("/api/records/bad_slug!").status_code == 404

    try:
        register_path_converter("hexint", lambda raw: int(raw, 16), regex=r"[0-9a-fA-F]+")
        assert extract_path_params("/items/{id:hexint}", "/items/1f") == {"id": 31}
        assert coerce_path_param("1f", "hexint") == 31
        with pytest.raises(ValueError):
            coerce_path_param("nope", "hexint")
    finally:
        unregister_path_converter("hexint")

    custom_map = {"hex-int": PathParamConverter(name="hex-int", parser=lambda raw: int(raw, 16), regex=r"[0-9a-fA-F]+")}
    assert coerce_path_param("2a", "hex-int", converters=custom_map) == 42
    assert normalize_path_for_matchit("/items/{id:hex-int}") == "/items/{id}"


@pytest.mark.parametrize(
    ("bad_template", "registration_only"),
    [
        pytest.param("/items/{id:unknown}", True, id="unregistered_tag"),
        pytest.param("/items/{id:}", False, id="empty_converter_tag"),
        pytest.param("/items/{id:bad type}", False, id="whitespace_in_converter_tag"),
        pytest.param("/items/{id:bad!type}", False, id="punctuation_in_converter_tag"),
    ],
)
def test_unknown_and_malformed_path_converter_errors(
    bad_template: str,
    registration_only: bool,
) -> None:
    """Malformed converter syntax fails eagerly while unregistered valid identifiers fail on registration or compilation."""
    if not registration_only:
        with pytest.raises(ValueError):
            Route(method="GET", path=bad_template, handler=lambda: None)
        return

    @get(bad_template)
    def deferred_handler(id: str) -> str:
        return id

    deferred_route = cast("Any", deferred_handler).__vertebra_routes__[0]
    router = Router("/v1")
    with pytest.raises(ValueError, match="unsupported param type: unknown"):
        router.register(deferred_handler)

    with pytest.raises(ValueError, match="unsupported param type: unknown"):
        router.add_route(deferred_route)

    app = Vertebra()
    with pytest.raises(ValueError, match="unsupported param type: unknown"):
        app.register(deferred_handler)

    with pytest.raises(ValueError, match="unsupported param type: unknown"):
        _compile_path_extractor(deferred_route.segments)


def test_custom_path_converter_rejects_invalid_regex_eagerly() -> None:
    """Registering a converter with an invalid regex pattern raises re.error immediately."""
    app = Vertebra()
    with pytest.raises(re.error):
        app.register_param_type("broken", str, regex="[unclosed")


def test_precompiled_body_decoders_avoid_per_request_get_type_hints(monkeypatch: pytest.MonkeyPatch) -> None:
    """JSON Struct and multipart model body decoders invoke zero get_type_hints calls after compile_request_params."""
    import typing

    from vertebra import UploadFile
    from vertebra.framework.params import _multipart as multipart_mod

    class UploadModel(msgspec.Struct, frozen=True):
        title: str
        count: int
        doc: UploadFile

    json_decl = extract_param_declaration("payload", JSONBody[ItemPayload])
    mp_decl = extract_param_declaration("payload", MultipartBody[UploadModel])
    assert json_decl is not None
    assert mp_decl is not None

    json_compiled = compile_request_params([json_decl])
    mp_compiled = compile_request_params([mp_decl])

    assert json_compiled._is_multipart_target is False
    assert json_compiled._is_static_multipart_media is False
    assert json_compiled._allows_none_body is False
    assert json_compiled._body_decoder is not None

    assert mp_compiled._is_multipart_target is True
    assert mp_compiled._is_static_multipart_media is True
    assert mp_compiled._allows_none_body is False
    assert mp_compiled._body_decoder is not None

    calls = 0
    real_get_type_hints = typing.get_type_hints

    def _spy_get_type_hints(*args: Any, **kwargs: Any) -> dict[str, Any]:
        nonlocal calls
        calls += 1
        return real_get_type_hints(*args, **kwargs)

    monkeypatch.setattr(typing, "get_type_hints", _spy_get_type_hints)
    monkeypatch.setattr(multipart_mod, "get_type_hints", _spy_get_type_hints)

    json_body = msgspec.json.encode({"name": "gear", "quantity": 5})
    boundary = "----ZeroHintsBoundary"
    mp_body = (
        f"--{boundary}\r\n"
        'Content-Disposition: form-data; name="title"\r\n\r\n'
        "spec\r\n"
        f"--{boundary}\r\n"
        'Content-Disposition: form-data; name="count"\r\n\r\n'
        "3\r\n"
        f"--{boundary}\r\n"
        'Content-Disposition: form-data; name="doc"; filename="a.txt"\r\n'
        "Content-Type: text/plain\r\n\r\n"
        "ok\r\n"
        f"--{boundary}--\r\n"
    ).encode()

    for _ in range(100):
        json_req = _make_request(body=json_body)
        assert json_compiled.extract_and_validate(json_req)[("body", "body")] == ItemPayload(name="gear", quantity=5)

        mp_req = _make_request(
            headers={"Content-Type": f"multipart/form-data; boundary={boundary}"},
            body=mp_body,
        )
        decoded = mp_compiled.extract_and_validate(mp_req)[("body", "body")]
        assert decoded.title == "spec"
        assert decoded.count == 3
        assert decoded.doc.filename == "a.txt"

    assert calls == 0


@pytest.mark.parametrize(
    ("annotation", "headers", "body", "max_ct_lookups"),
    [
        (RawBody, {"Content-Type": "application/octet-stream"}, b"abc", 0),
        (RequestBody[bytes], {"Content-Type": "application/octet-stream"}, b"abc", 0),
        (RequestBody[bytearray], {"Content-Type": "application/octet-stream"}, b"abc", 0),
        (RequestBody[memoryview], {"Content-Type": "application/octet-stream"}, b"abc", 0),
        (JSONBody[ItemPayload], {"Content-Type": "application/json"}, b'{"name":"a","quantity":1}', 0),
        (
            MsgPackBody[ItemPayload],
            {"Content-Type": "application/x-msgpack"},
            msgspec.msgpack.encode({"name": "a", "quantity": 1}),
            0,
        ),
        (RequestBody[ItemPayload], {"Content-Type": "application/json"}, b'{"name":"a","quantity":1}', 1),
        (
            Annotated[ItemPayload, Body(media_type="application/json", multipart_form_part_limit=4)],
            {"Content-Type": "application/json"},
            b'{"name":"a","quantity":1}',
            1,
        ),
    ],
    ids=[
        "raw_body",
        "bytes",
        "bytearray",
        "memoryview",
        "static_json",
        "static_msgpack",
        "dynamic_request_body",
        "dynamic_part_limit",
    ],
)
def test_decode_body_content_type_lookup_budget(
    annotation: Any,
    headers: dict[str, str],
    body: bytes,
    max_ct_lookups: int,
) -> None:
    """_decode_body skips Content-Type lookups on raw/static bodies and looks up at most once on dynamic media."""

    class _BodyRequestDouble:
        def __init__(self, raw_body: bytes, header_double: _CountingHeaders) -> None:
            self.body_view = memoryview(raw_body)
            self.body = raw_body
            self.headers = header_double
            self.path_params: dict[str, str] = {}
            self.query = ""

    decl = extract_param_declaration("payload", annotation)
    assert decl is not None
    compiled = compile_request_params([decl])

    counting_headers = _CountingHeaders(headers)
    req = cast("Request", _BodyRequestDouble(body, counting_headers))
    result = compiled.extract_and_validate(req)[("body", "body")]
    assert result is not None
    assert counting_headers.get_calls <= max_ct_lookups


@pytest.mark.parametrize(
    ("location_marker", "param_name", "scalar_type", "valid_raw", "expected_val", "invalid_raw"),
    [
        (FromPath, "item_id", str, "alpha", "alpha", 123),
        (FromPath, "item_id", int, "42", 42, "not-int"),
        (FromPath, "item_id", int, "-7", -7, "007"),
        (FromPath, "item_id", int, "1e2", 100, "1.25"),
        (FromQuery, "q", int, "1.0", 1, "9" * 5000),
        (FromHeader, "x_val", float, "1.25e2", 125.0, "1e400"),
        (FromPath, "item_id", float, "3.5", 3.5, "bad-float"),
        (FromPath, "item_id", bool, "true", True, "yes"),
        (FromQuery, "q", str, "hello", "hello", None),
        (FromQuery, "q", int, "10", 10, " 10 "),
        (FromQuery, "q", float, "1e2", 100.0, "+1.5"),
        (FromQuery, "q", bool, "False", False, "nope"),
        (FromQuery, "q", bool, "1", True, "2"),
        (FromHeader, "x_val", str, "tok", "tok", None),
        (FromHeader, "x_val", int, "0", 0, "1_000"),
        (FromHeader, "x_val", float, "-0.25", -0.25, "abc"),
        (FromHeader, "x_val", bool, "0", False, "maybe"),
    ],
)
def test_scalar_positional_extractor_parity_with_extract_and_validate(
    location_marker: Any,
    param_name: str,
    scalar_type: type[Any],
    valid_raw: str,
    expected_val: Any,
    invalid_raw: Any,
) -> None:
    """Specialized scalar positional extractor matches extract_and_validate for valid, missing, default, and invalid inputs."""
    path_names = {param_name} if location_marker is FromPath else frozenset()
    decl = extract_param_declaration(param_name, cast("Any", location_marker)[scalar_type], path_param_names=path_names)
    assert decl is not None
    compiled = compile_request_params([decl])
    pos = compiled.compile_positional_extractor((decl.param_key,))
    assert pos is not None

    if location_marker is FromPath:
        valid_req = _make_request(path_params={param_name: valid_raw})
        assert compiled.extract_and_validate(valid_req)[decl.param_key] == expected_val
        assert pos(valid_req, {}) == (expected_val,)
        assert pos(_make_request(), {param_name: expected_val}) == (expected_val,)
    elif location_marker is FromQuery:
        valid_req = _make_request(query=f"{param_name}={valid_raw}")
        assert compiled.extract_and_validate(valid_req)[decl.param_key] == expected_val
        assert pos(valid_req, {}) == (expected_val,)
    else:
        wire_header = param_name.replace("_", "-")
        valid_req = _make_request(headers={wire_header: valid_raw})
        assert compiled.extract_and_validate(valid_req)[decl.param_key] == expected_val
        assert pos(valid_req, {}) == (expected_val,)

    empty_req = _make_request()
    with pytest.raises(ParamValidationError) as exc_dict_missing:
        compiled.extract_and_validate(empty_req)
    with pytest.raises(ParamValidationError) as exc_pos_missing:
        pos(empty_req, {})
    assert exc_pos_missing.value.status_code == exc_dict_missing.value.status_code == 400
    assert exc_pos_missing.value.errors == exc_dict_missing.value.errors

    if invalid_raw is not None:
        if location_marker is FromPath:
            bad_req = _make_request()
            bad_path: dict[str, Any] = {param_name: invalid_raw}
            with pytest.raises(ParamValidationError) as exc_dict_bad:
                compiled.extract_and_validate(bad_req, path_map=bad_path)
            with pytest.raises(ParamValidationError) as exc_pos_bad:
                pos(bad_req, bad_path)
        elif location_marker is FromQuery:
            bad_req = _make_request(query=f"{param_name}={invalid_raw}")
            with pytest.raises(ParamValidationError) as exc_dict_bad:
                compiled.extract_and_validate(bad_req)
            with pytest.raises(ParamValidationError) as exc_pos_bad:
                pos(bad_req, {})
        else:
            wire_header = param_name.replace("_", "-")
            bad_req = _make_request(headers={wire_header: str(invalid_raw)})
            with pytest.raises(ParamValidationError) as exc_dict_bad:
                compiled.extract_and_validate(bad_req)
            with pytest.raises(ParamValidationError) as exc_pos_bad:
                pos(bad_req, {})
        assert exc_pos_bad.value.status_code == exc_dict_bad.value.status_code == 400
        assert exc_pos_bad.value.errors == exc_dict_bad.value.errors

    default_decl = extract_param_declaration(
        param_name,
        cast("Any", location_marker)[scalar_type],
        has_default=True,
        default=expected_val,
        path_param_names=path_names,
    )
    assert default_decl is not None
    default_compiled = compile_request_params([default_decl])
    default_pos = default_compiled.compile_positional_extractor((default_decl.param_key,))
    assert default_pos is not None
    assert default_compiled.extract_and_validate(empty_req)[default_decl.param_key] == expected_val
    assert default_pos(empty_req, {}) == (expected_val,)


def test_header_get_last_vs_get_all_fallback_and_sequence_headers() -> None:
    """Scalar FromHeader prefers get_last(), falls back to get_all()[-1], and sequence headers keep get_all()."""

    class _GetLastHeaders(_CountingHeaders):
        def __init__(self, pairs: Sequence[tuple[str, str]]) -> None:
            super().__init__(pairs)
            self.get_last_calls = 0

        def get_last(self, key: str) -> str | None:
            self.get_last_calls += 1
            target = key.lower()
            found: str | None = None
            for k, v in self._pairs:
                if k == target:
                    found = v
            return found

    scalar_decl = extract_param_declaration("x_token", FromHeader[str])
    assert scalar_decl is not None
    scalar_compiled = compile_request_params([scalar_decl])
    scalar_pos = scalar_compiled.compile_positional_extractor((scalar_decl.param_key,))
    assert scalar_pos is not None

    pairs = [("X-Token", "first"), ("x-token", "last")]

    gl_dict = _GetLastHeaders(pairs)
    assert scalar_compiled.extract_and_validate(cast("Request", _HeaderOnlyRequest(gl_dict))) == {
        ("header", "x-token"): "last",
    }
    assert gl_dict.get_last_calls == 1
    assert gl_dict.get_all_calls == 0

    gl_pos = _GetLastHeaders(pairs)
    assert scalar_pos(cast("Request", _HeaderOnlyRequest(gl_pos)), {}) == ("last",)
    assert gl_pos.get_last_calls == 1
    assert gl_pos.get_all_calls == 0

    fallback_dict = _CountingHeaders(pairs)
    assert scalar_compiled.extract_and_validate(cast("Request", _HeaderOnlyRequest(fallback_dict))) == {
        ("header", "x-token"): "last",
    }
    assert fallback_dict.get_all_calls == 1

    fallback_pos = _CountingHeaders(pairs)
    assert scalar_pos(cast("Request", _HeaderOnlyRequest(fallback_pos)), {}) == ("last",)
    assert fallback_pos.get_all_calls == 1

    seq_decl = extract_param_declaration("x_tag", FromHeader[list[str]])
    assert seq_decl is not None
    seq_compiled = compile_request_params([seq_decl])
    seq_pos = seq_compiled.compile_positional_extractor((seq_decl.param_key,))
    assert seq_pos is not None

    seq_pairs = [("X-Tag", "a"), ("x-tag", "b")]
    seq_gl_dict = _GetLastHeaders(seq_pairs)
    assert seq_compiled.extract_and_validate(cast("Request", _HeaderOnlyRequest(seq_gl_dict))) == {
        ("header", "x-tag"): ["a", "b"],
    }
    assert seq_gl_dict.get_all_calls == 1
    assert seq_gl_dict.get_last_calls == 0

    seq_gl_pos = _GetLastHeaders(seq_pairs)
    assert seq_pos(cast("Request", _HeaderOnlyRequest(seq_gl_pos)), {}) == (["a", "b"],)
    assert seq_gl_pos.get_all_calls == 1
    assert seq_gl_pos.get_last_calls == 0

    native_req = _make_request(headers=seq_pairs)
    assert seq_compiled.extract_and_validate(native_req) == {("header", "x-tag"): ["a", "b"]}
    assert seq_pos(native_req, {}) == (["a", "b"],)


def test_empty_body_missing_boundary_multipart_still_fails_with_400() -> None:
    """Empty body with multipart/form-data missing boundary raises 400 even when target allows None or has default."""
    from vertebra import UploadFile

    opt_decl = extract_param_declaration("file", cast("Any", MultipartBody)[UploadFile | None])
    factory_decl = extract_param_declaration(
        "files",
        MultipartBody[list[UploadFile]],
        has_default=True,
        default_factory=list,
    )
    assert opt_decl is not None
    assert factory_decl is not None

    opt_compiled = compile_request_params([opt_decl])
    factory_compiled = compile_request_params([factory_decl])

    bad_req = _make_request(headers={"Content-Type": "multipart/form-data"}, body=b"")
    with pytest.raises(ParamValidationError) as opt_exc:
        opt_compiled.extract_and_validate(bad_req)
    assert opt_exc.value.status_code == 400

    with pytest.raises(ParamValidationError) as factory_exc:
        factory_compiled.extract_and_validate(bad_req)
    assert factory_exc.value.status_code == 400

    empty_no_ct = _make_request(body=b"")
    assert opt_compiled.extract_and_validate(empty_no_ct)[("body", "body")] is None
    first_default = factory_compiled.extract_and_validate(empty_no_ct)[("body", "body")]
    second_default = factory_compiled.extract_and_validate(empty_no_ct)[("body", "body")]
    assert first_default == []
    assert first_default is not second_default
