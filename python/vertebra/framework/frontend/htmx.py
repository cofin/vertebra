"""HTMX request detection, HX-* response header builders, HTML fragment responses, and DI plugin."""

import re
from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, Literal, cast
from urllib.parse import quote

import msgspec

from vertebra._vertebra import Request
from vertebra.di import Provider
from vertebra.framework.plugins import InitPlugin
from vertebra.utils.serializers import decode_json, encode_json

if TYPE_CHECKING:
    from collections.abc import Sequence

    from vertebra.framework.config import AppConfig

__all__ = (
    "HTMXPlugin",
    "HTMXRequest",
    "HTMXResponse",
    "HxSwap",
)

type HxSwap = Literal[
    "innerHTML",
    "outerHTML",
    "beforebegin",
    "afterbegin",
    "beforeend",
    "afterend",
    "delete",
    "none",
]


class HTMXRequest(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Parsed HTMX request headers (HX-Request, HX-Target, HX-Trigger, HX-Boosted)."""

    is_htmx: bool = False
    is_boosted: bool = False
    is_history_restore_request: bool = False
    current_url: str | None = None
    prompt: str | None = None
    target: str | None = None
    trigger: str | None = None
    trigger_name: str | None = None

    @classmethod
    def from_headers(
        cls,
        headers: "Mapping[str, str] | Sequence[tuple[str | bytes | bytearray, str | bytes | bytearray]]",
    ) -> "HTMXRequest":
        """Construct an HTMXRequest from case-insensitive HTTP request headers or raw wire tuples."""
        if not isinstance(headers, Mapping):
            raw_map: dict[str, str] = {}
            for item in headers:
                raw_item: Any = item
                if isinstance(raw_item, tuple) and len(raw_item) == 2:
                    k_raw, v_raw = raw_item
                    k_str = k_raw.decode("latin1") if isinstance(k_raw, bytes | bytearray) else str(k_raw)
                    v_str = v_raw.decode("latin1") if isinstance(v_raw, bytes | bytearray) else str(v_raw)
                    raw_map[k_str.lower()] = v_str
            return cls(
                is_htmx=raw_map.get("hx-request") == "true",
                is_boosted=raw_map.get("hx-boosted") == "true",
                is_history_restore_request=raw_map.get("hx-history-restore-request") == "true",
                current_url=raw_map.get("hx-current-url"),
                prompt=raw_map.get("hx-prompt"),
                target=raw_map.get("hx-target"),
                trigger=raw_map.get("hx-trigger"),
                trigger_name=raw_map.get("hx-trigger-name"),
            )

        get_last = getattr(headers, "get_last", None)
        if callable(get_last):
            return cls(
                is_htmx=get_last("hx-request") == "true",
                is_boosted=get_last("hx-boosted") == "true",
                is_history_restore_request=get_last("hx-history-restore-request") == "true",
                current_url=cast("str | None", get_last("hx-current-url")),
                prompt=cast("str | None", get_last("hx-prompt")),
                target=cast("str | None", get_last("hx-target")),
                trigger=cast("str | None", get_last("hx-trigger")),
                trigger_name=cast("str | None", get_last("hx-trigger-name")),
            )

        lower_map: dict[str, str] = {}
        for key, val in headers.items():
            lower_map.setdefault(key.lower(), val)
        return cls(
            is_htmx=lower_map.get("hx-request") == "true",
            is_boosted=lower_map.get("hx-boosted") == "true",
            is_history_restore_request=lower_map.get("hx-history-restore-request") == "true",
            current_url=lower_map.get("hx-current-url"),
            prompt=lower_map.get("hx-prompt"),
            target=lower_map.get("hx-target"),
            trigger=lower_map.get("hx-trigger"),
            trigger_name=lower_map.get("hx-trigger-name"),
        )


class HTMXResponse(msgspec.Struct, frozen=True, kw_only=True):
    """HTML fragment response with typed HX-* response headers."""

    html: str
    status_code: int = 200
    push_url: str | bool | None = None
    replace_url: str | bool | None = None
    reswap: HxSwap | None = None
    retarget: str | None = None
    reselect: str | None = None
    redirect: str | None = None
    refresh: bool = False
    trigger: str | dict[str, Any] | None = None
    trigger_after_settle: str | dict[str, Any] | None = None
    trigger_after_swap: str | dict[str, Any] | None = None
    extra_headers: dict[str, str] = msgspec.field(default_factory=dict)

    def to_headers(self) -> dict[str, str]:
        """Build the HTTP response header dictionary including HX-* directives.

        Header names merge case-insensitively: an ``extra_headers`` entry replaces the default content type,
        and a typed HX-* field replaces an ``extra_headers`` entry of the same name. Every returned value is
        latin-1 encodable: trigger payloads are ASCII JSON and URL-valued headers percent-encode non-ASCII
        characters.

        Raises:
            ValueError: If any other header value contains characters outside latin-1.
        """
        merged: dict[str, tuple[str, str]] = {"content-type": ("content-type", "text/html; charset=utf-8")}
        for name, value in self.extra_headers.items():
            merged[name.lower()] = (name, value)
        if self.push_url is not None:
            merged["hx-push-url"] = ("HX-Push-Url", self._tristate(self.push_url))
        if self.replace_url is not None:
            merged["hx-replace-url"] = ("HX-Replace-Url", self._tristate(self.replace_url))
        if self.reswap is not None:
            merged["hx-reswap"] = ("HX-Reswap", self.reswap)
        if self.retarget is not None:
            merged["hx-retarget"] = ("HX-Retarget", self.retarget)
        if self.reselect is not None:
            merged["hx-reselect"] = ("HX-Reselect", self.reselect)
        if self.redirect is not None:
            merged["hx-redirect"] = ("HX-Redirect", self.redirect)
        if self.refresh:
            merged["hx-refresh"] = ("HX-Refresh", "true")
        for key, name, payload in (
            ("hx-trigger", "HX-Trigger", self.trigger),
            ("hx-trigger-after-settle", "HX-Trigger-After-Settle", self.trigger_after_settle),
            ("hx-trigger-after-swap", "HX-Trigger-After-Swap", self.trigger_after_swap),
        ):
            if payload is not None:
                merged[key] = (name, payload if isinstance(payload, str) else self._ascii_json(encode_json(payload)))
        return {name: self._encode_header_value(key, name, value) for key, (name, value) in merged.items()}

    def to_fastpath_tuple(self) -> tuple[int, list[tuple[bytes, bytes]], bytes | memoryview]:
        """Serialize into the `(status_code, headers, body)` tuple native dispatch submits as a buffered response."""
        return (
            self.status_code,
            [(name.encode("latin-1"), value.encode("latin-1")) for name, value in self.to_headers().items()],
            self.html.encode("utf-8"),
        )

    @staticmethod
    def _tristate(value: bool | str) -> str:
        """Format boolean or string URL into an HTMX header value."""
        if value is False:
            return "false"
        if value is True:
            return "true"
        return value

    @staticmethod
    def _encode_header_value(key: str, name: str, value: str) -> str:
        """Return a latin-1 encodable form of a header value, keyed by its lowercase header name.

        Raises:
            ValueError: If the value has characters outside latin-1 and the header is neither JSON nor URL valued.
        """
        if value.isascii():
            return value
        try:
            if key in _JSON_VALUED_HEADERS and HTMXResponse._is_json_object(value):
                return HTMXResponse._ascii_json(value)
            if key in _URL_VALUED_HEADERS:
                return _NON_ASCII.sub(HTMXResponse._percent_escape, value)
            value.encode("latin-1")
        except UnicodeEncodeError as exc:
            msg = f"{name} header value must be latin-1 encodable, got {value!r}"
            raise ValueError(msg) from exc
        return value

    @staticmethod
    def _is_json_object(value: str) -> bool:
        """Return True when a header value is a well-formed JSON object."""
        if not value.lstrip().startswith("{"):
            return False
        try:
            decode_json(value)
        except ValueError:
            return False
        return True

    @staticmethod
    def _ascii_json(text: str) -> str:
        r"""Rewrite non-ASCII characters in JSON text as `\\uXXXX` escapes."""
        return _NON_ASCII.sub(HTMXResponse._json_escape, text)

    @staticmethod
    def _json_escape(match: re.Match[str]) -> str:
        r"""Return the JSON `\\uXXXX` escape for one character, using a surrogate pair above the BMP."""
        code = ord(match.group())
        if code < 0x10000:
            return f"\\u{code:04x}"
        code -= 0x10000
        return f"\\u{0xD800 + (code >> 10):04x}\\u{0xDC00 + (code & 0x3FF):04x}"

    @staticmethod
    def _percent_escape(match: re.Match[str]) -> str:
        """Return the UTF-8 percent-encoding for one character."""
        return quote(match.group())


class HTMXPlugin(InitPlugin):
    """Init plugin registering request-scoped HTMXRequest dependency injection."""

    __slots__ = ("_dependency_key",)

    def __init__(self, *, dependency_key: str = "htmx") -> None:
        """Initialize the HTMX plugin with an optional named dependency key."""
        self._dependency_key = dependency_key

    def on_app_init(self, app_config: "AppConfig") -> "AppConfig":
        """Register request-scoped HTMXRequest providers by type and named key."""
        app_config.state["htmx_plugin"] = self
        app_config.dependencies.setdefault(
            HTMXRequest,
            Provider(self._provide_htmx_request, key=HTMXRequest, scope="request", sync_to_thread=False),
        )
        app_config.dependencies.setdefault(
            self._dependency_key,
            Provider(self._provide_htmx_request, key=self._dependency_key, scope="request", sync_to_thread=False),
        )
        return app_config

    @staticmethod
    def _provide_htmx_request(request: Request | None = None) -> HTMXRequest:
        """Build the request-scoped HTMXRequest, reading HX-* headers only when the request is from HTMX."""
        if request is None:
            return HTMXRequest()
        get = request.headers.get
        if get("hx-request") != "true":
            return HTMXRequest()
        return HTMXRequest(
            is_htmx=True,
            is_boosted=get("hx-boosted") == "true",
            is_history_restore_request=get("hx-history-restore-request") == "true",
            current_url=get("hx-current-url"),
            prompt=get("hx-prompt"),
            target=get("hx-target"),
            trigger=get("hx-trigger"),
            trigger_name=get("hx-trigger-name"),
        )


_NON_ASCII = re.compile(r"[^\x00-\x7f]")
_JSON_VALUED_HEADERS: frozenset[str] = frozenset(
    {"hx-location", "hx-trigger", "hx-trigger-after-settle", "hx-trigger-after-swap"}
)
_URL_VALUED_HEADERS: frozenset[str] = frozenset({"hx-location", "hx-push-url", "hx-redirect", "hx-replace-url"})
