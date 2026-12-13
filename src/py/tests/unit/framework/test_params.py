"""Unit tests for unified parameter/body markers, one-shot msgspec compiler, and codegen unification."""

from __future__ import annotations

import subprocess
import sys
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Annotated, Any, cast
from uuid import UUID

import msgspec
import pytest

from vertebra._vertebra import Request
from vertebra.build.codegen._ir import AnnotatedType, PrimitiveType
from vertebra.build.codegen._json_schema import resolve_parameter_node
from vertebra.framework import Vertebra
from vertebra.framework._app import _make_handler_id
from vertebra.framework.di import Dependency, NamedDependency, TypeDependency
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
from vertebra.server._handler_spec import compile_handler_spec
from vertebra.typing import Empty, VertebraError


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
        "from vertebra.framework.di._registry import DIRegistry",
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
    from vertebra.framework.params._request import _build_param_validation_error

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

    from vertebra.framework.params._request import _parse_query_dict, _parse_query_multi_dict

    pairs = parse_qsl(qs.lstrip("?"), keep_blank_values=True)
    expected: dict[str, list[str]] = {}
    for key, value in pairs:
        expected.setdefault(key, []).append(value)
    assert _parse_query_dict(qs) == dict(pairs)
    assert _parse_query_multi_dict(qs) == expected
