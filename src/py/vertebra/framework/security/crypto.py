"""Cryptographic primitives for security key derivation, key rings, and AES-256-GCM secret protection."""

import hashlib
import hmac
import os
from collections.abc import Callable, Sequence
from typing import Any, Protocol, runtime_checkable

import msgspec

from vertebra.typing import ImproperConfigurationError
from vertebra.utils.module_loader import ensure_module

__all__ = (
    "AESGCMSecretProtector",
    "KeyRing",
    "ProtectedSecret",
    "SecretProtector",
    "SecretProtectorKey",
    "hkdf_sha256",
)


def hkdf_sha256(
    ikm: bytes,
    *,
    info: bytes,
    salt: bytes = b"",
    length: int = 32,
) -> bytes:
    """Derive key material using RFC 5869 HKDF-SHA256.

    Args:
        ikm: Input keying material bytes.
        info: Context and application-specific domain separation bytes.
        salt: Optional salt value; defaults to 32 zero bytes when empty.
        length: Output keying material length in bytes (1 to 8160).

    Returns:
        Derived key bytes of exact length ``length``.

    Raises:
        ValueError: When ``length`` is outside the RFC 5869 SHA-256 bounds.
    """
    if type(length) is not int or length < 1 or length > _HKDF_MAX_LENGTH:
        msg = f"HKDF-SHA256 length must be an integer between 1 and {_HKDF_MAX_LENGTH}"
        raise ValueError(msg)
    actual_salt = salt or _HKDF_ZERO_SALT
    prk = hmac.digest(actual_salt, ikm, hashlib.sha256)
    blocks = (length + _SHA256_DIGEST_SIZE - 1) // _SHA256_DIGEST_SIZE
    output = bytearray()
    previous = b""
    for counter in range(1, blocks + 1):
        previous = hmac.digest(prk, previous + info + bytes((counter,)), hashlib.sha256)
        output.extend(previous)
    return bytes(output[:length])


class KeyRing:
    """Rotatable symmetric key ring supporting HKDF domain separation and HMAC-SHA256 verification."""

    __slots__ = ("_fallback_keys", "_min_length", "_primary")

    def __init__(
        self,
        primary: bytes | str,
        fallback_keys: Sequence[bytes | str] = (),
        *,
        min_length: int = 32,
    ) -> None:
        """Initialize a key ring with a primary key and optional fallback verification keys.

        Args:
            primary: Active key used for signing and primary derivation.
            fallback_keys: Ordered retained keys accepted during verification.
            min_length: Minimum byte length enforced for every key in the ring.

        Raises:
            ImproperConfigurationError: When ``min_length`` is less than 1 or any key is too short.
        """
        if type(min_length) is not int or min_length < 1:
            msg = "KeyRing min_length must be a positive integer"
            raise ImproperConfigurationError(msg)
        self._min_length = min_length
        self._primary = _validate_key_bytes(primary, label="primary key", min_length=min_length)
        self._fallback_keys = tuple(
            _validate_key_bytes(key, label=f"fallback key[{index}]", min_length=min_length)
            for index, key in enumerate(fallback_keys)
        )

    @property
    def primary(self) -> bytes:
        """Active primary secret key bytes."""
        return self._primary

    @property
    def fallback_keys(self) -> tuple[bytes, ...]:
        """Retained fallback secret keys accepted during signature verification."""
        return self._fallback_keys

    @property
    def all_keys(self) -> tuple[bytes, ...]:
        """Primary key followed by all retained fallback keys."""
        return (self._primary, *self._fallback_keys)

    def derive(self, info: bytes, *, salt: bytes = b"", length: int = 32) -> "KeyRing":
        """Derive a domain-separated child ``KeyRing`` using RFC 5869 HKDF-SHA256.

        Args:
            info: Domain-separation context bytes distinguishing this key usage.
            salt: Optional HKDF salt bytes.
            length: Byte length for each derived subkey.

        Returns:
            A new ``KeyRing`` with derived primary and fallback keys.
        """
        derived_primary = hkdf_sha256(self._primary, info=info, salt=salt, length=length)
        derived_fallbacks = tuple(hkdf_sha256(key, info=info, salt=salt, length=length) for key in self._fallback_keys)
        return KeyRing(
            derived_primary,
            derived_fallbacks,
            min_length=min(self._min_length, length),
        )

    def sign(self, message: bytes) -> str:
        """Compute a lowercase hex HMAC-SHA256 signature using the primary key."""
        return hmac.digest(self._primary, message, hashlib.sha256).hex()

    def verify(self, message: bytes, signature_hex: str) -> bool:
        """Verify a hex HMAC-SHA256 signature in constant time across primary and fallback keys."""
        if not signature_hex:
            return False
        signature_bytes = signature_hex.encode("utf-8")
        matched = False
        for key in self.all_keys:
            expected = hmac.digest(key, message, hashlib.sha256).hex().encode("utf-8")
            if hmac.compare_digest(expected, signature_bytes):
                matched = True
        return matched

    def needs_rotation(self, message: bytes, signature_hex: str) -> bool:
        """Return True when ``signature_hex`` verifies under a fallback key rather than the primary key."""
        if not signature_hex:
            return False
        signature_bytes = signature_hex.encode("utf-8")
        primary_expected = hmac.digest(self._primary, message, hashlib.sha256).hex().encode("utf-8")
        if hmac.compare_digest(primary_expected, signature_bytes):
            return False
        matched = False
        for key in self._fallback_keys:
            expected = hmac.digest(key, message, hashlib.sha256).hex().encode("utf-8")
            if hmac.compare_digest(expected, signature_bytes):
                matched = True
        return matched

    def __repr__(self) -> str:
        """Return a redacted representation that never exposes secret key bytes."""
        return f"KeyRing(primary=<redacted>, fallbacks={len(self._fallback_keys)})"


class ProtectedSecret(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Opaque versioned AEAD ciphertext envelope carrying no plaintext secret."""

    key_version: str
    ciphertext: bytes
    nonce: bytes

    def __post_init__(self) -> None:
        """Validate non-empty key version, ciphertext, and nonce bytes."""
        if not _is_strict_version(self.key_version):
            msg = "ProtectedSecret.key_version must be non-empty printable text without whitespace or control chars"
            raise ValueError(msg)
        if not self.ciphertext:
            msg = "ProtectedSecret.ciphertext must be non-empty bytes"
            raise ValueError(msg)
        if not self.nonce:
            msg = "ProtectedSecret.nonce must be non-empty bytes"
            raise ValueError(msg)

    def __repr__(self) -> str:
        """Return a redacted representation omitting nonce and ciphertext bytes."""
        return f"ProtectedSecret(key_version={self.key_version!r}, nonce=<redacted>, ciphertext=<redacted>)"


@runtime_checkable
class SecretProtector(Protocol):
    """Protocol for versioned authenticated encryption of application-managed secrets."""

    @property
    def active_key_version(self) -> str:
        """Return the key version identifier used by the next ``protect`` call."""
        ...

    def protect(self, secret: bytes, *, associated_data: bytes) -> ProtectedSecret:
        """Encrypt ``secret`` bound to ``associated_data`` under the active key version."""
        ...

    def unprotect(self, protected: ProtectedSecret, *, associated_data: bytes) -> bytes:
        """Authenticate and decrypt ``protected`` under its original ``associated_data``."""
        ...


class SecretProtectorKey(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Versioned AES-256 key entry for ``AESGCMSecretProtector``."""

    key_version: str
    key: bytes

    def __post_init__(self) -> None:
        """Validate key version text and exact 32-byte AES-256 key material."""
        if not _is_strict_version(self.key_version):
            msg = "SecretProtectorKey.key_version must be non-empty printable text without whitespace or control chars"
            raise ImproperConfigurationError(msg)
        raw_key: object = self.key
        if type(raw_key) is not bytes or len(self.key) != _AES_256_KEY_BYTES:
            msg = f"SecretProtectorKey.key must be exact {_AES_256_KEY_BYTES}-byte bytes"
            raise ImproperConfigurationError(msg)

    def __repr__(self) -> str:
        """Return a redacted representation omitting key bytes."""
        return f"SecretProtectorKey(key_version={self.key_version!r}, key=<redacted>)"


class AESGCMSecretProtector:
    """Rotatable AES-256-GCM secret protector binding envelopes to exact associated data."""

    __slots__ = ("_active_cipher", "_active_key_version", "_ciphers", "_entropy")

    def __init__(
        self,
        active_key: SecretProtectorKey,
        retained_keys: Sequence[SecretProtectorKey] = (),
        *,
        entropy: Callable[[int], bytes] = os.urandom,
    ) -> None:
        """Initialize an AES-256-GCM protector with an active key and optional retained decryption keys.

        Args:
            active_key: Key used for new encryptions and decryption of matching versions.
            retained_keys: Previously active keys retained solely for decryption during rotation.
            entropy: Cryptographic random byte generator producing 12-byte GCM nonces.

        Raises:
            ImproperConfigurationError: On duplicate ``key_version`` values.
            MissingDependencyError: When ``cryptography`` is not installed.
        """
        entries = (active_key, *retained_keys)
        seen_versions: set[str] = set()
        for entry in entries:
            if entry.key_version in seen_versions:
                msg = f"Duplicate SecretProtectorKey version: {entry.key_version!r}"
                raise ImproperConfigurationError(msg)
            seen_versions.add(entry.key_version)
        aesgcm_cls = _load_aesgcm_class()
        ciphers: dict[str, Any] = {entry.key_version: aesgcm_cls(entry.key) for entry in entries}
        self._active_key_version = active_key.key_version
        self._active_cipher: Any = ciphers[active_key.key_version]
        self._ciphers = ciphers
        self._entropy = entropy

    @property
    def active_key_version(self) -> str:
        """Key version used by subsequent ``protect`` calls."""
        return self._active_key_version

    @property
    def key_versions(self) -> tuple[str, ...]:
        """Tuple of all active and retained key version identifiers."""
        return tuple(self._ciphers)

    def protect(self, secret: bytes, *, associated_data: bytes) -> ProtectedSecret:
        """Encrypt ``secret`` with AES-256-GCM using a fresh 12-byte nonce and ``associated_data``.

        Args:
            secret: Plaintext secret bytes to protect.
            associated_data: Non-secret binding context authenticated with the ciphertext.

        Returns:
            A ``ProtectedSecret`` carrying ``active_key_version``, nonce, and authenticated ciphertext.

        Raises:
            ValueError: When the configured entropy source does not return a 12-byte nonce.
        """
        nonce = self._entropy(_AES_GCM_NONCE_BYTES)
        if type(nonce) is not bytes or len(nonce) != _AES_GCM_NONCE_BYTES:
            msg = f"AESGCMSecretProtector entropy must return {_AES_GCM_NONCE_BYTES} bytes"
            raise ValueError(msg)
        ciphertext = bytes(self._active_cipher.encrypt(nonce, secret, associated_data))
        return ProtectedSecret(
            key_version=self._active_key_version,
            ciphertext=ciphertext,
            nonce=nonce,
        )

    def unprotect(self, protected: ProtectedSecret, *, associated_data: bytes) -> bytes:
        """Decrypt and authenticate ``protected`` across the active and retained key ring.

        Args:
            protected: Envelope previously produced by ``protect``.
            associated_data: Exact associated data passed during protection.

        Returns:
            Authenticated plaintext bytes.

        Raises:
            ValueError: When ``protected.key_version`` is unknown or the nonce length is invalid.
            cryptography.exceptions.InvalidTag: When authentication fails due to tampering or wrong AAD.
        """
        cipher = self._ciphers.get(protected.key_version)
        if cipher is None:
            msg = f"Unknown secret protector key version: {protected.key_version!r}"
            raise ValueError(msg)
        if len(protected.nonce) != _AES_GCM_NONCE_BYTES:
            msg = f"ProtectedSecret nonce must be {_AES_GCM_NONCE_BYTES} bytes"
            raise ValueError(msg)
        return bytes(cipher.decrypt(protected.nonce, protected.ciphertext, associated_data))

    def needs_rotation(self, protected: ProtectedSecret) -> bool:
        """Return True when ``protected`` was encrypted under a non-active key version."""
        return protected.key_version != self._active_key_version

    def __repr__(self) -> str:
        """Return a redacted representation listing active version and retained key count."""
        return (
            f"AESGCMSecretProtector(active_key_version={self._active_key_version!r}, "
            f"retained_keys={len(self._ciphers) - 1})"
        )


_SHA256_DIGEST_SIZE = 32
_HKDF_ZERO_SALT = b"\x00" * _SHA256_DIGEST_SIZE
_HKDF_MAX_LENGTH = 255 * _SHA256_DIGEST_SIZE
_AES_256_KEY_BYTES = 32
_AES_GCM_NONCE_BYTES = 12
_MAX_VERSION_BYTES = 128


def _validate_key_bytes(value: bytes | str, *, label: str, min_length: int) -> bytes:
    """Normalize secret key input to bytes and enforce non-empty minimum length."""
    raw = value.encode("utf-8") if isinstance(value, str) else bytes(value)
    if len(raw) < min_length:
        msg = f"KeyRing {label} must be at least {min_length} bytes"
        raise ImproperConfigurationError(msg)
    return raw


def _is_strict_version(value: str) -> bool:
    """Return True when ``value`` is bounded printable text without whitespace or control characters."""
    if not value or value != value.strip() or len(value.encode("utf-8")) > _MAX_VERSION_BYTES:
        return False
    return all(ord(ch) >= 32 and ord(ch) != 127 and not ch.isspace() for ch in value)


def _load_aesgcm_class() -> Any:
    """Lazily resolve ``cryptography.hazmat.primitives.ciphers.aead.AESGCM``."""
    aead_mod = ensure_module(
        "cryptography.hazmat.primitives.ciphers.aead",
        package="cryptography",
        install_package="cryptography",
    )
    return aead_mod.AESGCM
