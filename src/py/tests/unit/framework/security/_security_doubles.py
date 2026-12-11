"""Shared test helpers and token builders for vertebra.framework.security unit tests."""

from __future__ import annotations

import json
import time
from typing import Any

import jwt as pyjwt
from cryptography.hazmat.primitives.asymmetric import rsa
from jwt.algorithms import RSAAlgorithm

from vertebra.framework._app import Vertebra, _make_handler_id
from vertebra.server._handler_spec import compile_handler_spec

_JWT_SECRET = "super-secret-hmac-key-32-bytes-minimum"
_JWT_FORGING_SECRET = "wrong-secret-hmac-key-32-bytes-minimum"
_JWT_ISSUER = "https://auth.example.test"
_JWT_CLAIMS: dict[str, Any] = {"sub": "alice", "iss": _JWT_ISSUER, "aud": "orders-api"}
_CSRF_SECRET = "csrf-secret"


def _hs256_token(claims: dict[str, Any], secret: str = _JWT_SECRET, *, exp_delta: int = 300) -> str:
    """Return an HS256 token carrying claims and an expiry exp_delta seconds from now."""
    return pyjwt.encode({**claims, "exp": int(time.time()) + exp_delta}, secret, algorithm="HS256")


def _cleared_cookie_names(set_cookie_headers: list[str]) -> set[str]:
    """Return the cookie names that ``Set-Cookie`` headers expire with an empty value and ``Max-Age=0``."""
    return {
        name
        for name, _sep, rest in (header.partition("=") for header in set_cookie_headers)
        if rest.startswith(";") and "Max-Age=0" in rest
    }


def _status_route(app: Vertebra, method: str, path: str) -> Any:
    """Register a route answering ``{"status": "ok"}`` and return its compiled handler spec."""

    def respond() -> dict[str, str]:
        return {"status": "ok"}

    register = app.post if method == "POST" else app.get
    register(path)(respond)
    return compile_handler_spec(app._handlers[_make_handler_id(method, path)])


def _rsa_pair(kid: str = "rsa-1") -> tuple[Any, dict[str, Any]]:
    private_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    jwk = json.loads(RSAAlgorithm.to_jwk(private_key.public_key()))
    jwk.update(kid=kid, alg="RS256", use="sig")
    return private_key, jwk
