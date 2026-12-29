"""Purpose-bound tokens, digests, and delivery commands."""

import hashlib
import hmac
import logging
import secrets
from collections.abc import Callable
from datetime import datetime, timedelta
from urllib.parse import urlencode, urlsplit, urlunsplit

import msgspec

from vertebra.framework.auth.accounts.models import DEFAULT_TOKEN_ATTEMPTS, PurposeTokenGenerationError, TokenPurpose
from vertebra.framework.email.base import EmailMessage
from vertebra.framework.security.revocation import (
    _aware_utc as aware_utc,
)
from vertebra.framework.security.revocation import (
    _decode_b64url as decode_b64url,
)
from vertebra.framework.security.revocation import (
    _encode_b64url as encode_b64url,
)
from vertebra.framework.security.revocation import (
    _is_strict_text as is_strict_text,
)
from vertebra.framework.security.revocation import (
    _read_entropy,
)
from vertebra.framework.security.revocation import (
    _valid_security_epoch as valid_security_epoch,
)
from vertebra.typing import ImproperConfigurationError

__all__ = (
    "NotificationCommand",
    "PendingTokenIssue",
    "PurposeTokenCodec",
    "PurposeTokenDelivery",
    "PurposeTokenProof",
    "TokenIssue",
    "_StoredPurposeToken",
    "_approved_return_url",
)

_logger = logging.getLogger(__name__)


class PendingTokenIssue(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Account-unbound digest-only purpose token ready for atomic registration or binding."""

    token_id: str
    digest: bytes
    purpose: TokenPurpose
    expires_at: datetime
    maximum_attempts: int = DEFAULT_TOKEN_ATTEMPTS

    def __post_init__(self) -> None:
        """Validate digest width, purpose prefix, attempt limit, and UTC expiry."""
        _validate_token_issue_fields(self)
        utc_expiry = aware_utc(self.expires_at)
        if utc_expiry is not self.expires_at:
            msgspec.structs.force_setattr(self, "expires_at", utc_expiry)

    def bind(self, account_id: str, *, security_epoch: int | None = None) -> "TokenIssue":
        """Bind this pending issue to an application-allocated ``account_id``."""
        return TokenIssue(
            token_id=self.token_id,
            digest=self.digest,
            purpose=self.purpose,
            expires_at=self.expires_at,
            maximum_attempts=self.maximum_attempts,
            account_id=account_id,
            issued_security_epoch=security_epoch,
        )

    def __repr__(self) -> str:
        """Return a redacted representation omitting ``digest``."""
        return (
            f"PendingTokenIssue(token_id={self.token_id!r}, digest=<redacted>, "
            f"purpose={self.purpose!r}, expires_at={self.expires_at!r}, maximum_attempts={self.maximum_attempts!r})"
        )


class TokenIssue(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Account-bound digest-only purpose token accepted by atomic stores."""

    token_id: str
    digest: bytes
    purpose: TokenPurpose
    expires_at: datetime
    maximum_attempts: int
    account_id: str
    issued_security_epoch: int | None = None

    def __post_init__(self) -> None:
        """Validate token material, account binding, and recovery-epoch constraint."""
        _validate_token_issue_fields(self)
        utc_expiry = aware_utc(self.expires_at)
        if utc_expiry is not self.expires_at:
            msgspec.structs.force_setattr(self, "expires_at", utc_expiry)
        recovery_epoch_ok = self.purpose is not TokenPurpose.RECOVERY or valid_security_epoch(
            self.issued_security_epoch
        )
        non_recovery_ok = self.purpose is TokenPurpose.RECOVERY or self.issued_security_epoch is None
        if not is_strict_text(self.account_id) or not recovery_epoch_ok or not non_recovery_ok:
            msg = "TokenIssue account_id or issued_security_epoch is invalid for its purpose"
            raise ValueError(msg)

    def __repr__(self) -> str:
        """Return a redacted representation omitting ``digest``."""
        return (
            f"TokenIssue(token_id={self.token_id!r}, digest=<redacted>, purpose={self.purpose!r}, "
            f"account_id={self.account_id!r}, expires_at={self.expires_at!r})"
        )


class PurposeTokenProof(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Parsed lookup identifier and keyed HMAC digest passed to atomic token stores."""

    token_id: str
    digest: bytes
    purpose: TokenPurpose

    def __post_init__(self) -> None:
        """Validate purpose prefix and exact 32-byte HMAC-SHA256 digest."""
        if (
            type(self.purpose) is not TokenPurpose
            or not _valid_token_id(self.token_id, purpose=self.purpose)
            or type(self.digest) is not bytes
            or len(self.digest) != _DIGEST_BYTES
        ):
            msg = "Invalid PurposeTokenProof"
            raise ValueError(msg)

    def __repr__(self) -> str:
        """Return a redacted representation omitting ``digest``."""
        return f"PurposeTokenProof(token_id={self.token_id!r}, digest=<redacted>, purpose={self.purpose!r})"


class NotificationCommand(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Delivery-neutral notification payload carrying a one-time purpose token."""

    template: str
    destination: str
    token: str
    expires_at: datetime
    return_url: str | None = None

    def __post_init__(self) -> None:
        """Validate template, destination, token, UTC expiry, and optional HTTP(S) callback URL."""
        if not is_strict_text(self.template) or not is_strict_text(self.token):
            msg = "NotificationCommand template and token must be non-empty"
            raise ValueError(msg)
        if not _is_strict_context_text(self.destination):
            msg = "NotificationCommand destination must be bounded control-free text"
            raise ValueError(msg)
        utc_expiry = aware_utc(self.expires_at)
        if utc_expiry is not self.expires_at:
            msgspec.structs.force_setattr(self, "expires_at", utc_expiry)
        if self.return_url is not None and not _approved_return_url(self.return_url):
            msg = "NotificationCommand.return_url must be an absolute HTTP(S) URL without credentials or fragments"
            raise ValueError(msg)

    def to_email_message(
        self,
        *,
        subject: str | None = None,
        from_email: str = "",
        text_body: str | None = None,
        html_body: str | None = None,
        action_url: str | None = None,
        reply_to: str | None = None,
    ) -> EmailMessage:
        """Convert this notification command into a transactional ``EmailMessage`` for ``EmailService``.

        Args:
            subject: Optional override for the email subject line.
            from_email: Sender address; empty string delegates to ``EmailConfig.default_from``.
            text_body: Optional custom plain-text body overriding the default template copy.
            html_body: Optional HTML body.
            action_url: Optional explicit link base URL overriding ``return_url`` when building links.
            reply_to: Optional Reply-To email address.

        Returns:
            An ``EmailMessage`` ready for ``EmailService.send`` or ``EmailService.enqueue``.
        """
        resolved_subject = (
            subject
            if subject is not None
            else _DEFAULT_NOTIFICATION_SUBJECTS.get(self.template, f"Account notification: {self.template}")
        )
        link_base = action_url if action_url is not None else self.return_url
        action_link = _append_token_query(link_base, self.token) if link_base is not None else None
        if text_body is not None:
            resolved_body = text_body
        else:
            lines = [f"Template: {self.template}"]
            if action_link is not None:
                lines.append(f"Action link: {action_link}")
            lines.append(f"Token: {self.token}")
            lines.append(f"Expires at: {self.expires_at.isoformat()}")
            resolved_body = "\n".join(lines)
        return EmailMessage(
            subject=resolved_subject,
            to=(self.destination,),
            from_email=from_email,
            text_body=resolved_body,
            html_body=html_body,
            reply_to=reply_to,
            tags={"template": self.template},
            metadata={"expires_at": self.expires_at.isoformat()},
        )

    def __repr__(self) -> str:
        """Return a redacted representation omitting ``destination`` and ``token``."""
        return (
            f"NotificationCommand(template={self.template!r}, destination=<redacted>, "
            f"token=<redacted>, expires_at={self.expires_at!r}, return_url={self.return_url!r})"
        )


class PurposeTokenDelivery(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Paired digest-only token storage record and outbound notification plan."""

    issue: PendingTokenIssue
    notification: NotificationCommand

    def bind(self, account_id: str, *, security_epoch: int | None = None) -> tuple[TokenIssue, NotificationCommand]:
        """Bind the pending storage issue to ``account_id`` while preserving its notification."""
        return self.issue.bind(account_id, security_epoch=security_epoch), self.notification


class PurposeTokenCodec:
    """Issue and verify purpose-bound opaque one-time tokens with digest-only storage."""

    __slots__ = ("_entropy", "_pepper")

    def __init__(
        self,
        pepper: bytes | str,
        *,
        entropy: Callable[[int], bytes] = secrets.token_bytes,
    ) -> None:
        """Initialize the codec with a strong HMAC pepper (>= 32 bytes) and entropy source.

        Args:
            pepper: Secret bytes or UTF-8 string of at least 32 bytes.
            entropy: Cryptographic byte generator defaulting to ``secrets.token_bytes``.

        Raises:
            ImproperConfigurationError: When ``pepper`` is shorter than 32 bytes or ``entropy`` is invalid.
        """
        raw_pepper = pepper.encode("utf-8") if isinstance(pepper, str) else bytes(pepper)
        if len(raw_pepper) < _MINIMUM_PEPPER_BYTES:
            msg = f"PurposeTokenCodec pepper must be at least {_MINIMUM_PEPPER_BYTES} bytes"
            raise ImproperConfigurationError(msg)
        self._pepper = raw_pepper
        self._entropy = entropy

    def issue(
        self,
        purpose: TokenPurpose,
        *,
        now: datetime,
        lifetime: timedelta,
        template: str,
        destination: str,
        return_url: str | None = None,
        maximum_attempts: int = DEFAULT_TOKEN_ATTEMPTS,
    ) -> PurposeTokenDelivery:
        """Mint one digest-bound purpose token and its outbound notification command.

        Args:
            purpose: Closed token namespace (invitation, verification, or recovery).
            now: Timezone-aware issuance timestamp.
            lifetime: Positive token validity duration.
            template: Notification template identifier.
            destination: Delivery target (for example, normalized email address).
            return_url: Optional approved HTTP(S) callback URL.
            maximum_attempts: Positive bounded consumption attempt budget.

        Returns:
            ``PurposeTokenDelivery`` pairing the digest-only ``PendingTokenIssue`` with ``NotificationCommand``.
        """
        if type(purpose) is not TokenPurpose:
            msg = "Purpose token namespace must be a TokenPurpose"
            raise ValueError(msg)
        issued_at = aware_utc(now)
        if type(lifetime) is not timedelta or lifetime <= timedelta(0):
            msg = "Purpose token lifetime must be a positive timedelta"
            raise ValueError(msg)
        if type(maximum_attempts) is not int or not 1 <= maximum_attempts <= _MAXIMUM_TOKEN_ATTEMPTS:
            msg = f"Purpose token maximum_attempts must be between 1 and {_MAXIMUM_TOKEN_ATTEMPTS}"
            raise ValueError(msg)
        lookup = self._read_entropy(_LOOKUP_BYTES)
        secret = self._read_entropy(_SECRET_BYTES)
        lookup_segment = encode_b64url(lookup)
        secret_segment = encode_b64url(secret)
        token_id = f"{purpose.value}_{lookup_segment}"
        raw_token = f"{token_id}.{secret_segment}"
        expires_at = issued_at + lifetime
        issue = PendingTokenIssue(
            token_id=token_id,
            digest=self._digest(purpose, lookup, secret),
            purpose=purpose,
            expires_at=expires_at,
            maximum_attempts=maximum_attempts,
        )
        notification = NotificationCommand(
            template=template,
            destination=destination,
            token=raw_token,
            expires_at=expires_at,
            return_url=return_url,
        )
        return PurposeTokenDelivery(issue=issue, notification=notification)

    def proof(self, token: object, *, expected_purpose: TokenPurpose) -> PurposeTokenProof | None:
        """Parse and compute a constant-work storage proof for ``token``, or return ``None``.

        Every rejected input still executes one HMAC-SHA256 digest over dummy bytes so
        response timing does not separate malformed tokens from wrong-purpose tokens.
        """
        if type(expected_purpose) is not TokenPurpose:
            msg = "expected_purpose must be a TokenPurpose"
            raise ValueError(msg)
        lookup = _DUMMY_LOOKUP
        secret = _DUMMY_SECRET
        token_id = ""
        valid = False
        if type(token) is str:
            expected_prefix = f"{expected_purpose.value}_"
            left, dot, secret_segment = token.partition(".")
            purpose_prefix, sep, lookup_segment = left.partition("_")
            decoded_lookup = decode_b64url(lookup_segment, expected_bytes=_LOOKUP_BYTES)
            decoded_secret = decode_b64url(secret_segment, expected_bytes=_SECRET_BYTES)
            try:
                prefix_matches = hmac.compare_digest(
                    purpose_prefix.encode("utf-8"),
                    expected_purpose.value.encode("utf-8"),
                )
            except UnicodeEncodeError:
                prefix_matches = False
            valid = (
                dot == "."
                and "." not in secret_segment
                and sep == "_"
                and prefix_matches
                and left.startswith(expected_prefix)
                and decoded_lookup is not None
                and decoded_secret is not None
            )
            if decoded_lookup is not None:
                lookup = decoded_lookup
            if decoded_secret is not None:
                secret = decoded_secret
            if valid:
                token_id = left
        digest = self._digest(expected_purpose, lookup, secret)
        if not valid:
            return None
        return PurposeTokenProof(token_id=token_id, digest=digest, purpose=expected_purpose)

    def __repr__(self) -> str:
        """Return a redacted representation omitting the HMAC pepper."""
        return "PurposeTokenCodec(pepper=<redacted>)"

    def _read_entropy(self, length: int) -> bytes:
        return _read_entropy(
            self._entropy,
            length,
            error_cls=PurposeTokenGenerationError,
            require_exact_bytes=True,
            logger=_logger,
            log_message="Purpose token entropy source failed",
        )

    def _digest(self, purpose: TokenPurpose, lookup: bytes, secret: bytes) -> bytes:
        payload = _PURPOSE_TOKEN_DOMAIN + purpose.value.encode("ascii") + b"\x00" + lookup + secret
        return hmac.digest(self._pepper, payload, hashlib.sha256)


_LOOPBACK_HOSTS: frozenset[str] = frozenset({"localhost", "127.0.0.1", "::1"})
_DIGEST_BYTES = 32
_LOOKUP_BYTES = 12
_SECRET_BYTES = 32
_MINIMUM_PEPPER_BYTES = 32
_MAXIMUM_TOKEN_ATTEMPTS = 100
_MAXIMUM_CONTEXT_TEXT = 512
_PURPOSE_TOKEN_DOMAIN = b"vertebra:purpose-token:v1\x00"
_DUMMY_LOOKUP = b"\x00" * _LOOKUP_BYTES
_DUMMY_SECRET = b"\x00" * _SECRET_BYTES

_DEFAULT_NOTIFICATION_SUBJECTS: dict[str, str] = {
    "local.verify": "Verify your account",
    "local.recovery": "Reset your password",
    "local.invitation": "You have been invited",
}


class _StoredPurposeToken:
    """Mutable internal storage slot for one in-memory purpose token."""

    __slots__ = (
        "account_id",
        "attempts",
        "consumed",
        "digest",
        "expires_at",
        "issued_security_epoch",
        "maximum_attempts",
        "purpose",
        "token_id",
    )

    def __init__(
        self,
        *,
        token_id: str,
        digest: bytes,
        purpose: TokenPurpose,
        expires_at: datetime,
        maximum_attempts: int,
        account_id: str | None,
        issued_security_epoch: int | None,
    ) -> None:
        self.token_id = token_id
        self.digest = digest
        self.purpose = purpose
        self.expires_at = expires_at
        self.maximum_attempts = maximum_attempts
        self.account_id = account_id
        self.issued_security_epoch = issued_security_epoch
        self.attempts = 0
        self.consumed = False


def _is_strict_context_text(value: object) -> bool:
    return is_strict_text(value) and len(value) <= _MAXIMUM_CONTEXT_TEXT


def _valid_token_id(token_id: object, *, purpose: TokenPurpose) -> bool:
    if type(token_id) is not str:
        return False
    prefix = f"{purpose.value}_"
    if not token_id.startswith(prefix):
        return False
    segment = token_id[len(prefix) :]
    return decode_b64url(segment, expected_bytes=_LOOKUP_BYTES) is not None


def _validate_token_issue_fields(issue: PendingTokenIssue | TokenIssue) -> None:
    if (
        type(issue.purpose) is not TokenPurpose
        or not _valid_token_id(issue.token_id, purpose=issue.purpose)
        or type(issue.digest) is not bytes
        or len(issue.digest) != _DIGEST_BYTES
        or type(issue.maximum_attempts) is not int
        or not 1 <= issue.maximum_attempts <= _MAXIMUM_TOKEN_ATTEMPTS
    ):
        msg = "Invalid purpose token issue material"
        raise ValueError(msg)


def _approved_return_url(value: object) -> bool:
    if not is_strict_text(value):
        return False
    text = value
    if "\\" in text or any(ch.isspace() for ch in text):
        return False
    try:
        parsed = urlsplit(text)
        hostname = parsed.hostname
        _ = parsed.port
    except ValueError:
        return False
    if (
        not parsed.netloc
        or not hostname
        or parsed.username is not None
        or parsed.password is not None
        or parsed.fragment
    ):
        return False
    if parsed.scheme == "https":
        return True
    return parsed.scheme == "http" and hostname in _LOOPBACK_HOSTS


def _append_token_query(base_url: str, token: str) -> str:
    parsed = urlsplit(base_url)
    encoded_param = urlencode({"token": token})
    query = f"{parsed.query}&{encoded_param}" if parsed.query else encoded_param
    return urlunsplit((parsed.scheme, parsed.netloc, parsed.path, query, ""))
