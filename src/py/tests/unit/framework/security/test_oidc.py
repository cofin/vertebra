"""Unit tests for OidcInvokerGuard token verification and authorization checks."""

from __future__ import annotations

import time
from typing import Any

import jwt as pyjwt
import pytest

from tests.unit._wire import StubRequester
from tests.unit.framework.security._security_doubles import _rsa_pair
from vertebra._vertebra import HttpResponse, Request
from vertebra.framework._exceptions import NotAuthorizedException, ServiceUnavailableException
from vertebra.framework.security import OidcInvokerGuard, PermissionDeniedError
from vertebra.utils.serializers import encode_json_bytes


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("scenario", "expected_status"),
    [
        ("valid", 200),
        ("missing_header", 401),
        ("wrong_issuer", 401),
        ("wrong_audience", 401),
        ("wrong_email", 403),
        ("case_mismatch_email", 403),
        ("unverified_email", 403),
        ("jwks_down", 503),
    ],
)
async def test_oidc_invoker_guard(scenario: str, expected_status: int) -> None:
    """OidcInvokerGuard returns 401, 403, or 503 according to token, issuer, email, and JWKS state."""
    priv, jwk = _rsa_pair("oidc-1")
    now = int(time.time())
    if scenario == "jwks_down":
        client = StubRequester(lambda *_: HttpResponse(503))
    else:
        client = StubRequester(lambda *_: HttpResponse(200, content=encode_json_bytes({"keys": [jwk]})))

    guard = OidcInvokerGuard(
        audience="https://worker.example.com/push",
        emails={"invoker@project.iam.gserviceaccount.com"},
        async_client=client,
    )
    claims: dict[str, Any] = {
        "iss": "https://accounts.google.com",
        "aud": "https://worker.example.com/push",
        "sub": "111222333",
        "email": "invoker@project.iam.gserviceaccount.com",
        "email_verified": True,
        "iat": now,
        "exp": now + 120,
    }
    if scenario == "wrong_issuer":
        claims["iss"] = "https://other-issuer.example.com"
    elif scenario == "wrong_audience":
        claims["aud"] = "https://wrong.example.com"
    elif scenario == "wrong_email":
        claims["email"] = "attacker@project.iam.gserviceaccount.com"
    elif scenario == "case_mismatch_email":
        claims["email"] = "Invoker@project.iam.gserviceaccount.com"
    elif scenario == "unverified_email":
        claims["email_verified"] = False

    token = pyjwt.encode(claims, priv, algorithm="RS256", headers={"kid": "oidc-1"})
    headers = [] if scenario == "missing_header" else [("authorization", f"Bearer {token}")]
    request = Request.from_parts("POST", "/push", b"", headers=headers)

    if expected_status == 200:
        assert await guard(request) is True
        principal = await guard.verify_request(request)
        assert principal.email == "invoker@project.iam.gserviceaccount.com"
    elif expected_status == 401:
        with pytest.raises(NotAuthorizedException):
            await guard(request)
    elif expected_status == 403:
        with pytest.raises(PermissionDeniedError):
            await guard(request)
    else:
        with pytest.raises(ServiceUnavailableException):
            await guard(request)
