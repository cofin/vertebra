"""Unit tests for FastAPI dependency plan compilation and cookie header parsing."""

from types import SimpleNamespace
from typing import Any

import pytest

from vertebra.extensions.fastapi.dependencies import (
    CompiledDependantNode,
    CompiledDependantPlan,
    compile_dependant_plan,
    parse_cookie_header,
)


@pytest.mark.parametrize(
    ("raw_headers", "expected_cookies"),
    [
        pytest.param(
            [(b"cookie", b"good=ok; $BadAttr=x")],
            {"good": "ok", "$BadAttr": "x"},
            id="cookie-error-invalid-attr",
        ),
        pytest.param(
            [(b"cookie", b"a=1; $BadAttr=x; bad[name]=1; good=ok")],
            {"a": "1", "$BadAttr": "x", "bad[name]": "1", "good": "ok"},
            id="cookie-error-with-illegal-name",
        ),
        pytest.param(
            [(b"cookie", b"first=1"), (b"cookie", b"good=ok; $BadAttr=x")],
            {"first": "1", "good": "ok", "$BadAttr": "x"},
            id="multi-cookie-header-mixed-valid-and-malformed",
        ),
    ],
)
def test_parse_cookie_header_handles_cookie_error_without_re_raising(
    raw_headers: list[tuple[bytes, bytes]],
    expected_cookies: dict[str, str],
) -> None:
    """Verify parse_cookie_header falls back to plain dict parsing when SimpleCookie raises CookieError."""
    assert parse_cookie_header(raw_headers) == expected_cookies


def test_fastapi_parse_cookie_header_quoted_repeated_and_malformed() -> None:
    """Verify parse_cookie_header handles quoted values, escaped quotes, repeated headers, and malformed pairs."""
    raw_headers = [
        (b"cookie", b'session="abc def"; theme=dark; broken_token; =missing_key; empty='),
        (b"Cookie", b'theme=light; quoted="say \\"hi\\""; tail=ok'),
    ]
    assert parse_cookie_header(raw_headers) == {
        "session": "abc def",
        "theme": "light",
        "empty": "",
        "quoted": 'say "hi"',
        "tail": "ok",
    }


def test_fastapi_parse_cookie_header_quoted_semicolons_and_octal_escapes() -> None:
    """Verify parse_cookie_header preserves quoted semicolons and decodes octal escapes beside malformed tokens."""
    raw_headers = [
        (b"cookie", rb'broken_token; a="x;b=2"; =nokey; esc="one\054two\073three"; tail=ok'),
    ]
    assert parse_cookie_header(raw_headers) == {
        "a": "x;b=2",
        "esc": "one,two;three",
        "tail": "ok",
    }


def test_compile_dependant_plan_marks_uninspectable_callable_unsupported() -> None:
    """When inspect.signature fails on a dependency callable, CompiledDependantPlan sets has_unsupported_params."""

    class _UninspectableCallable:
        @property
        def __signature__(self) -> Any:
            msg = "signature unavailable"
            raise ValueError(msg)

        def __call__(self, x: int = 1) -> int:
            return x

    uninspectable = _UninspectableCallable()
    dep_tree = SimpleNamespace(
        dependencies=(
            SimpleNamespace(
                name="opaque",
                call=uninspectable,
                cache_key=(uninspectable, ()),
                use_cache=True,
                dependencies=(),
                security_requirements=(),
            ),
        ),
        security_requirements=(),
    )
    plan = compile_dependant_plan(dep_tree)
    assert plan is not None
    assert plan.has_unsupported_params is True


def test_compiled_dependant_node_and_plan_derive_param_flags_on_direct_construction() -> None:
    """Direct construction of CompiledDependantNode and CompiledDependantPlan derives query/request flags."""

    def _dep(q: str = "x") -> str:
        return q

    query_node = CompiledDependantNode(
        name="dep",
        call=_dep,
        cache_key=(_dep, ()),
        use_cache=True,
        is_async=False,
        is_generator=False,
        is_async_generator=False,
        sub_param_names=(),
        request_param_name=None,
        path_param_names=(),
        query_param_names=(("q", str, "x"),),
    )
    assert query_node.has_request_params is True

    empty_node = CompiledDependantNode(
        name="empty",
        call=_dep,
        cache_key=(_dep, ("e",)),
        use_cache=True,
        is_async=False,
        is_generator=False,
        is_async_generator=False,
        sub_param_names=(),
        request_param_name=None,
        path_param_names=(),
        query_param_names=(),
        has_request_params=True,
    )
    assert empty_node.has_request_params is False

    plan = CompiledDependantPlan(
        nodes=(query_node,),
        root_dep_params=(("dep", (_dep, ())),),
        has_generator_dependencies=False,
        has_security_requirements=False,
    )
    assert plan.needs_query is True
    assert plan.has_request_params is True

    empty_plan = CompiledDependantPlan(
        nodes=(empty_node,),
        root_dep_params=(),
        has_generator_dependencies=False,
        has_security_requirements=False,
        needs_query=True,
        has_request_params=True,
    )
    assert empty_plan.needs_query is False
    assert empty_plan.has_request_params is False
