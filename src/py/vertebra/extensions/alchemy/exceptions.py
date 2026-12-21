"""RFC 9457 Problem Details exception handlers for Advanced Alchemy repository errors."""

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
    raise MissingDependencyError("advanced-alchemy", install_package="advanced-alchemy") from exc

if TYPE_CHECKING:
    from vertebra._vertebra import Request, Response
    from vertebra.framework.exceptions import ExceptionHandler
    from vertebra.server.responses import _AsyncErrorStub

__all__ = (
    "create_repository_exception_handler",
    "exception_to_http_response",
    "repository_error_to_problem_details",
)

_ERROR_TABLE: tuple[tuple[type[RepositoryError], int | None, str, str, bool], ...] = (
    (NotFoundError, 404, "Not Found", "Not Found", True),
    (InvalidCursorError, 400, "Invalid pagination cursor", "Invalid pagination cursor", True),
    (DuplicateKeyError, 409, "Resource already exists", "Resource already exists", False),
    (ForeignKeyError, None, "Referenced resource constraint failed", "Referenced resource constraint failed", False),
    (IntegrityError, 409, "Integrity constraint failed", "Integrity constraint failed", False),
    (MultipleResultsFoundError, 500, "Multiple results found", "Internal Server Error", False),
)


def repository_error_to_problem_details(
    exc: RepositoryError,
    *,
    foreign_key_error_status_code: int = 409,
    debug: bool = False,
) -> ProblemDetailsException:
    """Translate an Advanced Alchemy ``RepositoryError`` into an RFC 9457 ``ProblemDetailsException``."""
    raw_detail = str(exc.detail) if getattr(exc, "detail", None) else str(exc)
    for exc_cls, status, debug_fallback, prod_detail, expose_in_prod in _ERROR_TABLE:
        if isinstance(exc, exc_cls):
            resolved_status = foreign_key_error_status_code if status is None else status
            detail = (raw_detail or debug_fallback) if (debug or expose_in_prod) else prod_detail
            return ProblemDetailsException(detail=detail, status_code=resolved_status)
    return ProblemDetailsException(
        detail=(raw_detail or "Internal Server Error") if debug else "Internal Server Error", status_code=500
    )


def exception_to_http_response(
    request: "Request | _AsyncErrorStub | None",
    exc: RepositoryError,
    *,
    foreign_key_error_status_code: int = 409,
    debug: bool = False,
    type_encoders: Mapping[Any, Callable[[Any], Any]] | None = None,
) -> "Response":
    """Convert an Advanced Alchemy ``RepositoryError`` into an RFC 9457 ``application/problem+json`` response."""
    problem = repository_error_to_problem_details(
        exc,
        foreign_key_error_status_code=foreign_key_error_status_code,
        debug=debug,
    )
    return create_problem_details_response(request, problem, type_encoders=type_encoders)


def create_repository_exception_handler(
    *,
    foreign_key_error_status_code: int = 409,
    debug: bool = False,
    type_encoders: Mapping[Any, Callable[[Any], Any]] | None = None,
) -> "ExceptionHandler":
    """Build a Vertebra exception handler mapping ``RepositoryError`` subclasses to RFC 9457 responses."""

    def _handle_repository_error(
        request: "Request | _AsyncErrorStub | None",
        exc: RepositoryError,
    ) -> "Response":
        return exception_to_http_response(
            request,
            exc,
            foreign_key_error_status_code=foreign_key_error_status_code,
            debug=debug,
            type_encoders=type_encoders,
        )

    return _handle_repository_error
