"""RFC 9457 Problem Details exception handlers for Advanced Alchemy repository errors."""

from __future__ import annotations

from collections.abc import Callable, Mapping
from typing import TYPE_CHECKING, Any

from vertebra.framework.problem_details import (
    ProblemDetailsException,
    create_problem_details_response,
)
from vertebra.typing import MissingDependencyError

try:
    from advanced_alchemy.exceptions import (
        DuplicateKeyError,
        ForeignKeyError,
        IntegrityError,
        InvalidCursorError,
        MultipleResultsFoundError,
        NotFoundError,
        RepositoryError,
    )
except ImportError as exc:
    raise MissingDependencyError(
        "advanced-alchemy",
        install_package="advanced-alchemy",
    ) from exc

if TYPE_CHECKING:
    from vertebra._vertebra import Request, Response
    from vertebra.framework._exceptions import ExceptionHandler
    from vertebra.server._responses import _AsyncErrorStub

__all__ = (
    "create_repository_exception_handler",
    "exception_to_http_response",
    "repository_error_to_problem_details",
)


def repository_error_to_problem_details(
    exc: RepositoryError,
    *,
    foreign_key_error_status_code: int = 409,
    debug: bool = False,
) -> ProblemDetailsException:
    """Translate an Advanced Alchemy ``RepositoryError`` into an RFC 9457 ``ProblemDetailsException``."""
    raw_detail = str(exc.detail) if getattr(exc, "detail", None) else str(exc)

    if isinstance(exc, NotFoundError):
        return ProblemDetailsException(
            detail=raw_detail or "Not Found",
            status_code=404,
        )
    if isinstance(exc, InvalidCursorError):
        return ProblemDetailsException(
            detail=raw_detail or "Invalid pagination cursor",
            status_code=400,
        )
    if isinstance(exc, DuplicateKeyError):
        detail = raw_detail or "Resource already exists" if debug else "Resource already exists"
        return ProblemDetailsException(
            detail=detail,
            status_code=409,
        )
    if isinstance(exc, ForeignKeyError):
        detail = (
            raw_detail or "Referenced resource constraint failed" if debug else "Referenced resource constraint failed"
        )
        return ProblemDetailsException(
            detail=detail,
            status_code=foreign_key_error_status_code,
        )
    if isinstance(exc, IntegrityError):
        detail = raw_detail or "Integrity constraint failed" if debug else "Integrity constraint failed"
        return ProblemDetailsException(
            detail=detail,
            status_code=409,
        )
    if isinstance(exc, MultipleResultsFoundError):
        detail = raw_detail or "Multiple results found" if debug else "Internal Server Error"
        return ProblemDetailsException(
            detail=detail,
            status_code=500,
        )
    detail = raw_detail or "Internal Server Error" if debug else "Internal Server Error"
    return ProblemDetailsException(
        detail=detail,
        status_code=500,
    )


def exception_to_http_response(
    request: Request | _AsyncErrorStub | None,
    exc: RepositoryError,
    *,
    foreign_key_error_status_code: int = 409,
    debug: bool = False,
    type_encoders: Mapping[Any, Callable[[Any], Any]] | None = None,
) -> Response:
    """Convert an Advanced Alchemy ``RepositoryError`` into an RFC 9457 ``application/problem+json`` response."""
    problem = repository_error_to_problem_details(
        exc,
        foreign_key_error_status_code=foreign_key_error_status_code,
        debug=debug,
    )
    return create_problem_details_response(
        request,
        problem,
        type_encoders=type_encoders,
    )


def create_repository_exception_handler(
    *,
    foreign_key_error_status_code: int = 409,
    debug: bool = False,
    type_encoders: Mapping[Any, Callable[[Any], Any]] | None = None,
) -> ExceptionHandler:
    """Build a Vertebra exception handler mapping ``RepositoryError`` subclasses to RFC 9457 responses."""

    def _handle_repository_error(
        request: Request | _AsyncErrorStub | None,
        exc: RepositoryError,
    ) -> Response:
        return exception_to_http_response(
            request,
            exc,
            foreign_key_error_status_code=foreign_key_error_status_code,
            debug=debug,
            type_encoders=type_encoders,
        )

    return _handle_repository_error
