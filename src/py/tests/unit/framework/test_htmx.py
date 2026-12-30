"""Unit tests for HTMXPlugin, HTMXRequest injection, and HTMXResponse header encoding."""

from typing import Any

import msgspec
import pytest

from vertebra._vertebra import Request
from vertebra.di import TypeDependency
from vertebra.framework.app import Vertebra
from vertebra.framework.frontend.htmx import HTMXPlugin, HTMXRequest, HTMXResponse
from vertebra.server.dispatch.handlers import compile_handler_spec
from vertebra.server.responses.coercion import materialize_response
from vertebra.server.routing.paths import make_handler_id


def test_htmx_plugin_injects_request_and_materializes_response() -> None:
    """A handler receives HTMXRequest from DI and its HTMXResponse becomes a native response with HX headers."""
    app = Vertebra(plugins=[HTMXPlugin()])

    @app.post("/hx-save")
    def hx_save(hx: TypeDependency[HTMXRequest]) -> HTMXResponse:
        label = hx.target or "none"
        return HTMXResponse(
            html=f"<div>saved:{label}</div>",
            status_code=201,
            reswap="outerHTML",
            trigger={"saved": True},
        )

    hx_spec = compile_handler_spec(app._handlers[make_handler_id("POST", "/hx-save")])
    hx_raw = hx_spec.invoker(
        Request.from_parts(
            "POST",
            "/hx-save",
            b"",
            headers=[("hx-request", "true"), ("hx-target", "card-7")],
        )
    )
    hx_resp = materialize_response(hx_raw, 1, hx_spec.status_code)
    header_map = {k.decode("latin-1").lower(): v.decode("latin-1") for k, v in hx_resp.headers}
    assert hx_resp.status == 201
    assert header_map["content-type"] == "text/html; charset=utf-8"
    assert header_map["hx-reswap"] == "outerHTML"
    assert header_map["hx-trigger"] == '{"saved":true}'
    assert bytes(hx_resp.body) == b"<div>saved:card-7</div>"


def _htmx_native_headers(response: HTMXResponse) -> dict[str, str]:
    """Materialize an HTMXResponse into a native response and return its headers by lowercase name."""
    native = materialize_response(response, 1, 200)
    return {name.decode("latin-1").lower(): value.decode("latin-1") for name, value in native.headers}


@pytest.mark.parametrize(
    ("field", "header"),
    [
        pytest.param("trigger", "hx-trigger", id="trigger"),
        pytest.param("trigger_after_settle", "hx-trigger-after-settle", id="after-settle"),
        pytest.param("trigger_after_swap", "hx-trigger-after-swap", id="after-swap"),
    ],
)
def test_htmx_response_sends_non_ascii_trigger_payload_as_ascii_json(field: str, header: str) -> None:
    """A dict trigger payload reaches the native response as JSON with unicode escapes and surrogate pairs."""
    response = msgspec.structs.replace(HTMXResponse(html="<p>ok</p>"), **{field: {"toast": "saved \u2713 \U0001f600"}})
    assert _htmx_native_headers(response)[header] == '{"toast":"saved \\u2713 \\ud83d\\ude00"}'


@pytest.mark.parametrize(
    ("field", "header"),
    [
        pytest.param("push_url", "hx-push-url", id="push-url"),
        pytest.param("replace_url", "hx-replace-url", id="replace-url"),
        pytest.param("redirect", "hx-redirect", id="redirect"),
    ],
)
def test_htmx_response_percent_encodes_non_ascii_url_headers(field: str, header: str) -> None:
    """URL-valued HX headers percent-encode non-ASCII characters and keep reserved and other ASCII characters."""
    response = msgspec.structs.replace(HTMXResponse(html=""), **{field: "/caf\u00e9/\u4e2d?q=1&tab=a b#top"})
    assert _htmx_native_headers(response)[header] == "/caf%C3%A9/%E4%B8%AD?q=1&tab=a b#top"


@pytest.mark.parametrize(
    ("location", "expected"),
    [
        pytest.param("/caf\u00e9", "/caf%C3%A9", id="url"),
        pytest.param(
            '{"path": "/caf\u00e9", "target": "#main"}', '{"path": "/caf\\u00e9", "target": "#main"}', id="json-object"
        ),
    ],
)
def test_htmx_response_encodes_hx_location_from_extra_headers(location: str, expected: str) -> None:
    """An HX-Location extra header is percent-encoded as a URL or unicode-escaped as a JSON object."""
    response = HTMXResponse(html="", extra_headers={"HX-Location": location})
    assert _htmx_native_headers(response)["hx-location"] == expected


@pytest.mark.parametrize(
    ("trigger", "expected"),
    [
        pytest.param('{"toast": "saved \u2713"}', '{"toast": "saved \\u2713"}', id="json-object"),
        pytest.param("caf\u00e9-saved", "caf\u00e9-saved", id="latin-1-event-name"),
        pytest.param("item-saved, list-changed", "item-saved, list-changed", id="ascii-event-names"),
    ],
)
def test_htmx_response_escapes_string_trigger_only_when_it_is_json(trigger: str, expected: str) -> None:
    """A string trigger is unicode-escaped when it is a JSON object and otherwise sent unchanged."""
    assert HTMXResponse(html="", trigger=trigger).to_headers()["HX-Trigger"] == expected


@pytest.mark.parametrize(
    ("changes", "header"),
    [
        pytest.param({"trigger": "saved \u2713"}, "HX-Trigger", id="non-json-trigger"),
        pytest.param({"trigger_after_swap": '{"toast": "\u2713'}, "HX-Trigger-After-Swap", id="malformed-json-trigger"),
        pytest.param({"retarget": "#\u2713"}, "HX-Retarget", id="retarget"),
        pytest.param({"reselect": "#\u4e2d"}, "HX-Reselect", id="reselect"),
        pytest.param({"extra_headers": {"X-Note": "\u2713"}}, "X-Note", id="extra-header"),
    ],
)
def test_htmx_response_rejects_header_values_outside_latin_1(changes: dict[str, Any], header: str) -> None:
    """A header value that cannot be encoded raises ValueError naming the header when headers are built."""
    response = msgspec.structs.replace(HTMXResponse(html=""), **changes)
    with pytest.raises(ValueError, match=f"^{header} header value must be latin-1 encodable"):
        response.to_headers()


@pytest.mark.parametrize(
    ("response", "expected_headers"),
    [
        pytest.param(
            HTMXResponse(html="x"),
            [(b"content-type", b"text/html; charset=utf-8")],
            id="default-content-type",
        ),
        pytest.param(
            HTMXResponse(html="x", extra_headers={"Content-Type": "text/plain"}),
            [(b"Content-Type", b"text/plain")],
            id="extra-header-replaces-content-type",
        ),
        pytest.param(
            HTMXResponse(html="x", redirect="/typed", extra_headers={"hx-redirect": "/extra"}),
            [(b"content-type", b"text/html; charset=utf-8"), (b"HX-Redirect", b"/typed")],
            id="typed-field-replaces-extra-header",
        ),
    ],
)
def test_htmx_response_merges_headers_by_case_insensitive_name(
    response: HTMXResponse, expected_headers: list[tuple[bytes, bytes]]
) -> None:
    """Headers that differ only in case are sent once: extras replace the default and typed fields replace extras."""
    assert response.to_fastpath_tuple() == (200, expected_headers, b"x")


@pytest.mark.parametrize(
    ("headers", "expected"),
    [
        pytest.param(
            [
                ("HX-Request", "true"),
                ("HX-Target", "card-7"),
                ("HX-Trigger", "save-btn"),
                ("HX-Trigger-Name", "save"),
                ("HX-Current-URL", "https://app.test/items"),
                ("HX-Prompt", "yes"),
            ],
            HTMXRequest(
                is_htmx=True,
                current_url="https://app.test/items",
                prompt="yes",
                target="card-7",
                trigger="save-btn",
                trigger_name="save",
            ),
            id="htmx-request",
        ),
        pytest.param(
            [("hx-request", "true"), ("hx-boosted", "true"), ("hx-history-restore-request", "true")],
            HTMXRequest(is_htmx=True, is_boosted=True, is_history_restore_request=True),
            id="boosted-request",
        ),
        pytest.param(
            [("hx-boosted", "true"), ("hx-target", "card-7")],
            HTMXRequest(),
            id="non-htmx-request",
        ),
    ],
)
def test_htmx_plugin_provides_request_details_only_for_htmx_requests(
    headers: list[tuple[str, str]], expected: HTMXRequest
) -> None:
    """The injected HTMXRequest carries HX-* details for an HTMX request and is empty for any other request."""
    app = Vertebra(plugins=[HTMXPlugin()])

    @app.get("/hx-probe")
    def hx_probe(hx: TypeDependency[HTMXRequest]) -> HTMXRequest:
        return hx

    spec = compile_handler_spec(app._handlers[make_handler_id("GET", "/hx-probe")])
    assert spec.invoker(Request.from_parts("GET", "/hx-probe", b"", headers=headers)) == expected
