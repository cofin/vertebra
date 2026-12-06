"""RFC 9457 Problem Details exception, configuration, response builder, and InitPlugin."""

from __future__ import annotations

import http
from collections.abc import Callable, Mapping
from typing import TYPE_CHECKING, Any, Final

import msgspec

from vertebra._vertebra import Request, Response
from vertebra.framework._exceptions import (
    ExceptionHandler,
    HTTPException,
    log_traceback_opt_in,
)
from vertebra.framework._plugins import InitPlugin
from vertebra.utils.serializers import encode_json_bytes_with_encoders

if TYPE_CHECKING:
    from vertebra.framework._config import AppConfig
    from vertebra.server._responses import _AsyncErrorStub

__all__ = (
    "PROBLEM_DETAILS_MEDIA_TYPE",
    "ProblemDetailsConfig",
    "ProblemDetailsException",
    "ProblemDetailsPlugin",
    "create_problem_details_response",
)

PROBLEM_DETAILS_MEDIA_TYPE: Final[str] = "application/problem+json"


class ProblemDetailsException(HTTPException):
    """RFC 9457 Problem Details HTTP exception carrying structured problem metadata."""

    def __init__(
        self,
        detail: str = "",
        *,
        status_code: int = 500,
        type_: str = "about:blank",
        title: str | None = None,
        instance: str | None = None,
        headers: dict[str, str] | None = None,
        extra: dict[str, Any] | None = None,
    ) -> None:
        super().__init__(detail=detail, status_code=status_code, headers=headers, extra=extra)
        self.type_: str = type_
        self.title: str = title if title is not None else self._default_status_phrase(self.status_code)
        self.instance: str | None = instance

    def to_dict(self) -> dict[str, Any]:
        """Serialize the problem details into an RFC 9457 dictionary with authoritative core keys."""
        payload: dict[str, Any] = dict(self.extra) if isinstance(self.extra, dict) else {}
        payload["type"] = self.type_
        payload["title"] = self.title
        payload["status"] = self.status_code
        if self.detail:
            payload["detail"] = self.detail
        else:
            payload.pop("detail", None)
        if self.instance is not None:
            payload["instance"] = self.instance
        else:
            payload.pop("instance", None)
        return payload

    @staticmethod
    def _default_status_phrase(status_code: int) -> str:
        """Return the standard HTTP reason phrase for status_code or an empty string if non-standard."""
        try:
            return http.HTTPStatus(status_code).phrase
        except ValueError:
            return ""


class ProblemDetailsConfig(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Immutable configuration for RFC 9457 Problem Details exception handling."""

    enable_for_all_http_exceptions: bool = False
    exception_to_problem_detail_map: dict[type[Exception], Callable[[Any], ProblemDetailsException]] = msgspec.field(
        default_factory=dict
    )
    type_encoders: dict[Any, Callable[[Any], Any]] | None = None
    extra_headers: dict[str, str] | None = None
    log_traceback_for: frozenset[type[Exception]] = frozenset()


def create_problem_details_response(
    request: Request | _AsyncErrorStub | None,
    exc: ProblemDetailsException,
    *,
    type_encoders: Mapping[Any, Callable[[Any], Any]] | None = None,
    extra_headers: Mapping[str, str] | None = None,
) -> Response:
    """Encode a ProblemDetailsException into an RFC 9457 HTTP response."""
    body = encode_json_bytes_with_encoders(exc.to_dict(), type_encoders)
    merged: dict[str, tuple[str, str]] = {}
    if extra_headers:
        for name, value in extra_headers.items():
            merged[name.lower()] = (name, value)
    has_exc_content_type = False
    if exc.headers:
        for name, value in exc.headers.items():
            lower = name.lower()
            if lower == "content-type":
                has_exc_content_type = True
            merged[lower] = (name, value)
    if not has_exc_content_type:
        merged["content-type"] = ("content-type", PROBLEM_DETAILS_MEDIA_TYPE)
    req_id = request.request_id if request is not None else 0
    return Response(
        status=exc.status_code,
        body=body,
        headers=list(merged.values()),
        request_id=req_id,
    )


class ProblemDetailsPlugin(InitPlugin):
    """Built-in InitPlugin that registers RFC 9457 Problem Details exception handlers."""

    __slots__ = ("_config",)

    def __init__(self, config: ProblemDetailsConfig | None = None) -> None:
        self._config = config if config is not None else ProblemDetailsConfig()

    @property
    def config(self) -> ProblemDetailsConfig:
        """Return the immutable Problem Details configuration."""
        return self._config

    def on_app_init(self, app_config: AppConfig) -> AppConfig:
        """Register RFC 9457 exception handlers on app_config without overriding user handlers."""
        merged_encoders = self._resolve_type_encoders(app_config.type_encoders)
        extra_headers = dict(self._config.extra_headers) if self._config.extra_headers else None

        def _problem_details_handler(
            request: Request | _AsyncErrorStub | None, exc: ProblemDetailsException
        ) -> Response:
            return create_problem_details_response(
                request,
                exc,
                type_encoders=merged_encoders,
                extra_headers=extra_headers,
            )

        app_config.exception_handlers.setdefault(ProblemDetailsException, _problem_details_handler)

        if self._config.enable_for_all_http_exceptions:

            def _http_exception_handler(request: Request | _AsyncErrorStub | None, exc: HTTPException) -> Response:
                if isinstance(exc, ProblemDetailsException):
                    return create_problem_details_response(
                        request,
                        exc,
                        type_encoders=merged_encoders,
                        extra_headers=extra_headers,
                    )
                problem = ProblemDetailsException(
                    detail=exc.detail,
                    status_code=exc.status_code,
                    headers=exc.headers,
                    extra=self._coerce_http_extra(exc.extra),
                )
                return create_problem_details_response(
                    request,
                    problem,
                    type_encoders=merged_encoders,
                    extra_headers=extra_headers,
                )

            app_config.exception_handlers.setdefault(HTTPException, _http_exception_handler)

        for exc_type, converter in self._config.exception_to_problem_detail_map.items():
            mapped_handler = self._build_mapped_handler(
                converter,
                type_encoders=merged_encoders,
                extra_headers=extra_headers,
            )
            log_traceback_opt_in(
                mapped_handler,
                log_traceback=(exc_type in self._config.log_traceback_for),
            )
            app_config.exception_handlers.setdefault(exc_type, mapped_handler)

        return app_config

    def _resolve_type_encoders(
        self,
        app_type_encoders: Mapping[Any, Callable[[Any], Any]] | None,
    ) -> dict[Any, Callable[[Any], Any]] | None:
        """Merge application and plugin type encoders with plugin config taking precedence."""
        if not app_type_encoders and not self._config.type_encoders:
            return None
        merged: dict[Any, Callable[[Any], Any]] = {}
        if app_type_encoders:
            merged.update(app_type_encoders)
        if self._config.type_encoders:
            merged.update(self._config.type_encoders)
        return merged

    @staticmethod
    def _coerce_http_extra(extra: Any) -> dict[str, Any] | None:
        """Convert HTTPException.extra into an RFC 9457 extension mapping."""
        if extra is None:
            return None
        if isinstance(extra, dict):
            return extra
        return {"extra": extra}

    @staticmethod
    def _build_mapped_handler(
        converter: Callable[[Any], ProblemDetailsException],
        *,
        type_encoders: dict[Any, Callable[[Any], Any]] | None,
        extra_headers: dict[str, str] | None,
    ) -> ExceptionHandler:
        """Build a Problem Details handler for a mapped domain exception."""

        def _mapped_handler(request: Request | _AsyncErrorStub | None, exc: Any) -> Response:
            problem = converter(exc)
            return create_problem_details_response(
                request,
                problem,
                type_encoders=type_encoders,
                extra_headers=extra_headers,
            )

        return _mapped_handler
