"""Agent Card RFC 7515 JSON Web Signature (JWS) signing and verification.

This module provides AgentCardSigner for cryptographic signing of A2A 1.0 AgentCard
manifests using HMAC-SHA256 (HS256) JWS detached or compact envelopes.
"""

import binascii
import hashlib
import hmac
from typing import TYPE_CHECKING, Final

import msgspec

from vertebra.agent.a2a.models import AgentCard, AgentCardSignature
from vertebra.agent.core.cursor import decode_b64url, encode_b64url
from vertebra.utils.module_loader import ensure_module
from vertebra.utils.serializers import decode_json, encode_json_sorted

if TYPE_CHECKING:
    from collections.abc import Callable

    from a2a.types import AgentCard as ProtobufAgentCard

__all__ = [
    "AgentCardSigner",
    "create_a2a_card_signer",
]


def create_a2a_card_signer(
    key: str | bytes, *, algorithm: str, key_id: str, jwks_url: str | None = None
) -> "Callable[[ProtobufAgentCard], ProtobufAgentCard]":
    """Create a detached JWS signer using the official A2A card canonicalizer."""
    if not key or not key_id or not algorithm or algorithm.lower() == "none":
        raise ValueError("A2A card signing requires a key, key identifier, and signing algorithm")
    signing = ensure_module("a2a.utils.signing", package="a2a-sdk", install_package="a2a-sdk[signing]>=1.4.1")
    signer: Callable[[ProtobufAgentCard], ProtobufAgentCard] = signing.create_agent_card_signer(
        key, {"alg": algorithm, "kid": key_id, "typ": "JOSE", **({"jku": jwks_url} if jwks_url else {})}
    )
    return signer


class AgentCardSigner:
    """RFC 7515 JWS HS256 signer and verifier for A2A 1.0 AgentCard payloads."""

    PROTECTED_HEADER: dict[str, str] = {"alg": "HS256", "typ": "JOSE"}

    @classmethod
    def canonical_payload_bytes(cls, card: AgentCard) -> bytes:
        """Serialize card dictionary without signatures in key-sorted canonical JSON."""
        data = card.to_dict()
        data.pop("signatures", None)
        return encode_json_sorted(data)

    @classmethod
    def sign(cls, card: AgentCard, secret: bytes | str) -> AgentCard:
        """Sign an AgentCard with HMAC-SHA256 and return a new AgentCard with signature."""
        secret_bytes = cls._validate_secret(secret)
        protected_header_json = encode_json_sorted(cls.PROTECTED_HEADER)
        protected_b64 = cls._b64url_encode(protected_header_json)
        payload_bytes = cls.canonical_payload_bytes(card)
        payload_b64 = cls._b64url_encode(payload_bytes)

        signing_input = f"{protected_b64}.{payload_b64}".encode("ascii")
        sig = hmac.new(secret_bytes, signing_input, hashlib.sha256).digest()
        sig_b64 = cls._b64url_encode(sig)

        card_sig = AgentCardSignature(
            protected=protected_b64,
            signature=sig_b64,
        )

        return msgspec.structs.replace(card, signatures=(card_sig,))

    @classmethod
    def verify(cls, card: AgentCard, secret: bytes | str) -> bool:
        """Verify the first valid JWS signature on the card using HMAC-SHA256."""
        secret_bytes = cls._validate_secret(secret)
        if not card.signatures:
            return False

        payload_bytes = cls.canonical_payload_bytes(card)
        payload_b64 = cls._b64url_encode(payload_bytes)

        for sig in card.signatures:
            try:
                header_raw = cls._b64url_decode(sig.protected)
                header = decode_json(header_raw)
                if not isinstance(header, dict) or header.get("alg") != "HS256":
                    continue

                signing_input = f"{sig.protected}.{payload_b64}".encode("ascii")
                expected_sig = hmac.new(secret_bytes, signing_input, hashlib.sha256).digest()
                actual_sig = cls._b64url_decode(sig.signature)

                if hmac.compare_digest(actual_sig, expected_sig):
                    return True
            except (binascii.Error, ValueError, TypeError, msgspec.DecodeError):
                continue

        return False

    @staticmethod
    def _validate_secret(secret: bytes | str) -> bytes:
        """Validate that an HMAC secret is non-blank and at least 32 bytes."""
        if isinstance(secret, str):
            if not secret.strip():
                msg = "AgentCardSigner secret must not be empty or blank"
                raise ValueError(msg)
            secret_bytes = secret.encode("utf-8")
        else:
            secret_bytes = bytes(secret)
            if not secret_bytes.strip():
                msg = "AgentCardSigner secret must not be empty or blank"
                raise ValueError(msg)
        if len(secret_bytes) < _MIN_HMAC_SECRET_BYTES:
            msg = f"AgentCardSigner secret must be at least {_MIN_HMAC_SECRET_BYTES} bytes"
            raise ValueError(msg)
        return secret_bytes

    @staticmethod
    def _b64url_encode(data: bytes) -> str:
        """Encode bytes using URL-safe Base64 without trailing '=' padding."""
        return encode_b64url(data)

    @staticmethod
    def _b64url_decode(s: str) -> bytes:
        """Decode URL-safe Base64 string with strict character validation."""
        return decode_b64url(s, validate=True)


_MIN_HMAC_SECRET_BYTES: Final[int] = 32
