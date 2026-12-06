"""Unit tests for RFC 9457 Problem Details support and lazy exception exports."""

from __future__ import annotations

import subprocess
import sys
from typing import Any

import pytest

import vertebra
import vertebra.framework as framework_pkg
from vertebra._vertebra import Request, Response
from vertebra.framework import _exceptions as exceptions_mod
from vertebra.framework import problem_details as problem_details_mod
from vertebra.framework._config import AppConfig
from vertebra.framework._exceptions import (
    BadRequestException,
    HTTPException,
    NotFoundException,
    get_exception_handler,
)
from vertebra.framework._plugins import InitPlugin, InitPluginProtocol, PluginRegistry
from vertebra.framework.problem_details import (
    PROBLEM_DETAILS_MEDIA_TYPE,
    ProblemDetailsConfig,
    ProblemDetailsException,
    ProblemDetailsPlugin,
    create_problem_details_response,
)
from vertebra.framework.security import PermissionDeniedError
from vertebra.server._responses import _AsyncErrorStub
from vertebra.utils.serializers import decode_json


class _BillingError(Exception):
    """Domain billing error mapped without traceback logging."""

    def __init__(self, account_id: str, balance: int) -> None:
        self.account_id = account_id
        self.balance = balance
        super().__init__(f"Account {account_id} has insufficient balance {balance}")


class _LedgerCorruptError(Exception):
    """Critical domain error mapped with traceback logging enabled."""

    def __init__(self, ledger_id: str) -> None:
        self.ledger_id = ledger_id
        super().__init__(f"Ledger {ledger_id} checksum mismatch")


class _MoneyAmount:
    """Custom domain value encoded via type_encoders."""

    def __init__(self, cents: int, currency: str = "USD") -> None:
        self.cents = cents
        self.currency = currency


class _TenantTag:
    """Custom domain value verifying app_config vs plugin type_encoders precedence."""

    def __init__(self, name: str) -> None:
        self.name = name


def _header_map(response: Response) -> dict[str, str]:
    """Decode response headers into a lowercase-keyed dictionary."""
    return {key.decode("latin-1").lower(): value.decode("latin-1") for key, value in response.headers}


def _header_list_for(response: Response, name: str) -> list[str]:
    """Return all header values matching name case-insensitively."""
    target = name.lower()
    return [value.decode("latin-1") for key, value in response.headers if key.decode("latin-1").lower() == target]


@pytest.mark.parametrize(
    ("exc", "expected_dict", "expected_status"),
    [
        (
            ProblemDetailsException(status_code=404),
            {"type": "about:blank", "title": "Not Found", "status": 404},
            404,
        ),
        (
            ProblemDetailsException(status_code=499),
            {"type": "about:blank", "title": "", "status": 499},
            499,
        ),
        (
            ProblemDetailsException(
                status_code=404,
                extra={"detail": "spoofed", "instance": "/spoofed", "balance": 10},
            ),
            {"type": "about:blank", "title": "Not Found", "status": 404, "balance": 10},
            404,
        ),
        (
            ProblemDetailsException(
                detail="Insufficient balance",
                status_code=403,
                type_="https://example.com/probs/out-of-credit",
                title="Out of Credit",
                instance="/account/123",
                extra={
                    "balance": 30,
                    "type": "ignored",
                    "title": "ignored",
                    "status": 999,
                    "detail": "ignored",
                    "instance": "/ignored",
                },
            ),
            {
                "balance": 30,
                "type": "https://example.com/probs/out-of-credit",
                "title": "Out of Credit",
                "status": 403,
                "detail": "Insufficient balance",
                "instance": "/account/123",
            },
            403,
        ),
    ],
)
def test_problem_details_exception_payload_and_core_key_protection(
    exc: ProblemDetailsException,
    expected_dict: dict[str, Any],
    expected_status: int,
) -> None:
    """ProblemDetailsException builds RFC 9457 dicts and protects core keys from extra overrides."""
    assert isinstance(exc, HTTPException)
    assert exc.status_code == expected_status
    assert exc.to_dict() == expected_dict

    request = Request.from_parts("GET", "/accounts/123", request_id=17)
    response = create_problem_details_response(request, exc)
    assert response.status == expected_status
    assert response.request_id == 17
    assert _header_map(response)["content-type"] == PROBLEM_DETAILS_MEDIA_TYPE
    assert decode_json(response.body) == expected_dict


def test_problem_details_plugin_enable_for_all_http_exceptions() -> None:
    """ProblemDetailsPlugin converts standard HTTPException and PermissionDeniedError when enabled."""
    default_config = AppConfig()
    default_plugin = ProblemDetailsPlugin()
    assert isinstance(default_plugin, InitPlugin)
    assert isinstance(default_plugin, InitPluginProtocol)
    assert default_plugin.config == ProblemDetailsConfig()
    assert PluginRegistry([default_plugin]).init == (default_plugin,)

    returned = default_plugin.on_app_init(default_config)
    assert returned is default_config
    assert ProblemDetailsException in default_config.exception_handlers
    assert HTTPException not in default_config.exception_handlers

    app_config = AppConfig()
    plugin = ProblemDetailsPlugin(ProblemDetailsConfig(enable_for_all_http_exceptions=True))
    plugin.on_app_init(app_config)

    request = Request.from_parts("GET", "/items/9", request_id=21)

    not_found = NotFoundException("missing", extra=[{"field": "id"}], headers={"X-Hint": "check-id"})
    not_found_handler = get_exception_handler(app_config.exception_handlers, not_found)
    assert not_found_handler is not None
    not_found_resp = not_found_handler(request, not_found)
    assert not_found_resp.status == 404
    assert not_found_resp.request_id == 21
    assert _header_map(not_found_resp)["content-type"] == PROBLEM_DETAILS_MEDIA_TYPE
    assert _header_map(not_found_resp)["x-hint"] == "check-id"
    assert decode_json(not_found_resp.body) == {
        "extra": [{"field": "id"}],
        "type": "about:blank",
        "title": "Not Found",
        "status": 404,
        "detail": "missing",
    }

    dict_extra_exc = BadRequestException("invalid", extra={"field": "name"})
    dict_extra_handler = get_exception_handler(app_config.exception_handlers, dict_extra_exc)
    assert dict_extra_handler is not None
    dict_extra_resp = dict_extra_handler(request, dict_extra_exc)
    assert decode_json(dict_extra_resp.body) == {
        "field": "name",
        "type": "about:blank",
        "title": "Bad Request",
        "status": 400,
        "detail": "invalid",
    }

    denied = PermissionDeniedError("denied")
    denied_handler = get_exception_handler(app_config.exception_handlers, denied)
    assert denied_handler is not None
    denied_resp = denied_handler(request, denied)
    assert denied_resp.status == 403
    assert _header_map(denied_resp)["content-type"] == PROBLEM_DETAILS_MEDIA_TYPE
    assert decode_json(denied_resp.body) == {
        "type": "about:blank",
        "title": "Forbidden",
        "status": 403,
        "detail": "denied",
    }


def test_problem_details_plugin_domain_exception_mapping_and_traceback_flag() -> None:
    """Mapped domain exceptions produce RFC 9457 responses and stamp __vertebra_log_traceback__."""
    config = ProblemDetailsConfig(
        exception_to_problem_detail_map={
            _BillingError: lambda exc: ProblemDetailsException(
                detail=str(exc),
                status_code=402,
                type_="https://example.com/probs/billing",
                title="Payment Required",
                extra={"account_id": exc.account_id, "balance": exc.balance},
            ),
            _LedgerCorruptError: lambda exc: ProblemDetailsException(
                detail=str(exc),
                status_code=500,
                type_="https://example.com/probs/ledger-corrupt",
                title="Ledger Integrity Error",
                extra={"ledger_id": exc.ledger_id},
            ),
        },
        log_traceback_for=frozenset({_LedgerCorruptError}),
    )
    app_config = AppConfig()
    ProblemDetailsPlugin(config).on_app_init(app_config)

    billing_handler = app_config.exception_handlers[_BillingError]
    ledger_handler = app_config.exception_handlers[_LedgerCorruptError]

    assert getattr(billing_handler, "__vertebra_log_traceback__", None) is False
    assert getattr(ledger_handler, "__vertebra_log_traceback__", None) is True

    request = Request.from_parts("POST", "/charges", request_id=33)
    billing_resp = billing_handler(request, _BillingError("acct-9", 5))
    assert billing_resp.status == 402
    assert _header_map(billing_resp)["content-type"] == PROBLEM_DETAILS_MEDIA_TYPE
    assert decode_json(billing_resp.body) == {
        "account_id": "acct-9",
        "balance": 5,
        "type": "https://example.com/probs/billing",
        "title": "Payment Required",
        "status": 402,
        "detail": "Account acct-9 has insufficient balance 5",
    }

    ledger_resp = ledger_handler(request, _LedgerCorruptError("ldg-4"))
    assert ledger_resp.status == 500
    assert _header_map(ledger_resp)["content-type"] == PROBLEM_DETAILS_MEDIA_TYPE
    assert decode_json(ledger_resp.body) == {
        "ledger_id": "ldg-4",
        "type": "https://example.com/probs/ledger-corrupt",
        "title": "Ledger Integrity Error",
        "status": 500,
        "detail": "Ledger ldg-4 checksum mismatch",
    }


def test_problem_details_plugin_preserves_user_overrides() -> None:
    """ProblemDetailsPlugin uses setdefault so explicit user exception handlers remain intact."""

    def custom_problem_handler(request: Any, exc: Any) -> Any:
        return "custom-pd"

    def custom_not_found_handler(request: Any, exc: Any) -> Any:
        return "custom-404"

    def custom_billing_handler(request: Any, exc: Any) -> Any:
        return "custom-billing"

    app_config = AppConfig(
        exception_handlers={
            ProblemDetailsException: custom_problem_handler,
            NotFoundException: custom_not_found_handler,
            _BillingError: custom_billing_handler,
        }
    )
    plugin = ProblemDetailsPlugin(
        ProblemDetailsConfig(
            enable_for_all_http_exceptions=True,
            exception_to_problem_detail_map={
                _BillingError: lambda exc: ProblemDetailsException(status_code=402, detail=str(exc)),
            },
        )
    )
    plugin.on_app_init(app_config)

    assert app_config.exception_handlers[ProblemDetailsException] is custom_problem_handler
    assert app_config.exception_handlers[NotFoundException] is custom_not_found_handler
    assert app_config.exception_handlers[_BillingError] is custom_billing_handler
    assert get_exception_handler(app_config.exception_handlers, NotFoundException()) is custom_not_found_handler
    assert (
        get_exception_handler(app_config.exception_handlers, BadRequestException())
        is app_config.exception_handlers[HTTPException]
    )


def test_problem_details_type_encoders_and_header_precedence() -> None:
    """Plugin merges type_encoders with plugin precedence and enforces RFC 9457 header precedence."""
    app_config = AppConfig(
        type_encoders={
            _MoneyAmount: lambda val: f"app:{val.cents}",
            _TenantTag: lambda val: f"app-tenant:{val.name}",
        }
    )
    plugin = ProblemDetailsPlugin(
        ProblemDetailsConfig(
            type_encoders={
                _MoneyAmount: lambda val: f"{val.currency} {val.cents / 100:.2f}",
            },
            extra_headers={
                "X-Service": "billing",
                "X-Trace": "from-config",
                "Content-Type": "application/json",
            },
        )
    )
    plugin.on_app_init(app_config)

    handler = app_config.exception_handlers[ProblemDetailsException]
    request = Request.from_parts("POST", "/pay", request_id=55)
    exc = ProblemDetailsException(
        detail="Over limit",
        status_code=403,
        headers={"x-trace": "from-exc"},
        extra={
            "amount": _MoneyAmount(1250, "USD"),
            "tenant": _TenantTag("acme"),
        },
    )
    response = handler(request, exc)
    assert response.status == 403
    assert response.request_id == 55
    headers = _header_map(response)
    assert headers["x-service"] == "billing"
    assert headers["x-trace"] == "from-exc"
    assert _header_list_for(response, "x-trace") == ["from-exc"]
    assert _header_list_for(response, "content-type") == [PROBLEM_DETAILS_MEDIA_TYPE]
    assert decode_json(response.body) == {
        "amount": "USD 12.50",
        "tenant": "app-tenant:acme",
        "type": "about:blank",
        "title": "Forbidden",
        "status": 403,
        "detail": "Over limit",
    }

    custom_ct_exc = ProblemDetailsException(
        status_code=400,
        headers={"Content-Type": "application/vnd.billing.problem+json"},
    )
    custom_ct_resp = create_problem_details_response(
        None,
        custom_ct_exc,
        extra_headers={"X-Service": "billing"},
    )
    assert custom_ct_resp.request_id == 0
    assert _header_list_for(custom_ct_resp, "content-type") == ["application/vnd.billing.problem+json"]
    assert _header_map(custom_ct_resp)["x-service"] == "billing"

    stub_resp = create_problem_details_response(_AsyncErrorStub(request_id=77), custom_ct_exc)
    assert stub_resp.request_id == 77


@pytest.mark.parametrize(
    ("symbol_name", "canonical_module"),
    [
        ("HTTPException", exceptions_mod),
        ("ClientException", exceptions_mod),
        ("ServerException", exceptions_mod),
        ("BadRequestException", exceptions_mod),
        ("ValidationException", exceptions_mod),
        ("NotAuthorizedException", exceptions_mod),
        ("PermissionDeniedException", exceptions_mod),
        ("NotFoundException", exceptions_mod),
        ("MethodNotAllowedException", exceptions_mod),
        ("NotAcceptableException", exceptions_mod),
        ("ConflictException", exceptions_mod),
        ("GoneException", exceptions_mod),
        ("LengthRequiredException", exceptions_mod),
        ("PreconditionFailedException", exceptions_mod),
        ("PayloadTooLargeException", exceptions_mod),
        ("UnsupportedMediaTypeException", exceptions_mod),
        ("UnprocessableEntityException", exceptions_mod),
        ("TooManyRequestsException", exceptions_mod),
        ("InternalServerException", exceptions_mod),
        ("NotImplementedException", exceptions_mod),
        ("BadGatewayException", exceptions_mod),
        ("ServiceUnavailableException", exceptions_mod),
        ("GatewayTimeoutException", exceptions_mod),
        ("WebSocketException", exceptions_mod),
        ("WebSocketDisconnect", exceptions_mod),
        ("ProblemDetailsConfig", problem_details_mod),
        ("ProblemDetailsException", problem_details_mod),
        ("ProblemDetailsPlugin", problem_details_mod),
    ],
)
def test_lazy_exports_from_vertebra_and_framework(symbol_name: str, canonical_module: Any) -> None:
    """All exception and Problem Details classes resolve cleanly from both vertebra and vertebra.framework."""
    expected = getattr(canonical_module, symbol_name)
    assert getattr(vertebra, symbol_name) is expected
    assert getattr(framework_pkg, symbol_name) is expected
    assert symbol_name in vertebra.__all__
    assert symbol_name in framework_pkg.__all__


@pytest.mark.parametrize(
    ("symbol_name", "expected"),
    [
        ("get_exception_handler", exceptions_mod.get_exception_handler),
        ("create_exception_response", exceptions_mod.create_exception_response),
        ("create_debug_response", exceptions_mod.create_debug_response),
        ("log_traceback_opt_in", exceptions_mod.log_traceback_opt_in),
        ("problem_details", problem_details_mod),
    ],
)
def test_framework_only_exception_helper_exports(symbol_name: str, expected: Any) -> None:
    """Exception helpers and the problem_details submodule resolve lazily from vertebra.framework."""
    assert getattr(framework_pkg, symbol_name) is expected
    assert symbol_name in framework_pkg.__all__


def test_lazy_import_hygiene_does_not_eagerly_load_problem_details() -> None:
    """Importing vertebra or vertebra.framework does not eagerly import problem_details or _exceptions."""
    script = (
        "import sys, vertebra; "
        "assert 'vertebra.framework.problem_details' not in sys.modules; "
        "assert 'vertebra.framework._exceptions' not in sys.modules; "
        "import vertebra.framework; "
        "assert 'vertebra.framework.problem_details' not in sys.modules; "
        "assert 'vertebra.framework._exceptions' not in sys.modules; "
        "cls = vertebra.ProblemDetailsPlugin; "
        "assert 'vertebra.framework.problem_details' in sys.modules; "
        "assert cls.__name__ == 'ProblemDetailsPlugin'"
    )
    proc = subprocess.run(
        [sys.executable, "-c", script],
        check=False,
        capture_output=True,
        text=True,
    )
    assert proc.returncode == 0, proc.stderr
