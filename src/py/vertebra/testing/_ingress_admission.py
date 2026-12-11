"""Python port of the Vertebra ingress admission rules for authorized realtime upgrades.

The checks run in the ingress order: transport, origin, ticket offer, then the ticket grant or
socket credentials. Shared vectors pin this port to the Rust ``admit_upgrade``.
"""

import hashlib
import re
from collections.abc import Sequence

import msgspec

from vertebra.testing._ingress_ops import IngressGrantTable

__all__ = (
    "Admission",
    "IngressMountConfig",
    "admit_upgrade",
    "match_ingress_mount",
)

_TICKET_PREFIX = "vertebra.ticket."
_TICKET = re.compile(r"[A-Za-z0-9_-]{43}")
_TOPIC = re.compile(r"[A-Za-z0-9_][A-Za-z0-9_.:-]{0,127}")
_PROTOCOL_HEADER = "sec-websocket-protocol"
_FORBIDDEN = 403
_UNAUTHORIZED = 401


class IngressMountConfig(msgspec.Struct, frozen=True):
    """One realtime mount as the ingress sees it, built from ``LiveStateTicketMount.ingress_config``."""

    path_prefix: str
    audience: str
    origins: tuple[str, ...]
    protocols: tuple[str, ...]
    socket_credentials: bool
    cookie_credentials: bool
    recheck_ms: int
    max_pending: int
    allow_insecure_loopback: bool


class Admission(msgspec.Struct, frozen=True):
    """An admitted upgrade and the request headers forwarded to the worker with ``open``."""

    topic: str
    origin: str | None
    selected: str | None
    session: bytes | None
    open_headers: tuple[tuple[str, str], ...]


def match_ingress_mount(mounts: Sequence[IngressMountConfig], path: str) -> tuple[IngressMountConfig, str] | None:
    """Return the mount and topic when ``path`` is ``{path_prefix}/{topic}`` with a valid topic.

    Longer prefixes are tried first; a prefix whose remainder is not a valid topic falls through
    to the next one.
    """
    for mount in sorted(mounts, key=lambda candidate: len(candidate.path_prefix), reverse=True):
        if not path.startswith(mount.path_prefix + "/"):
            continue
        topic = path[len(mount.path_prefix) + 1 :]
        if _TOPIC.fullmatch(topic):
            return mount, topic
    return None


def admit_upgrade(
    mount: IngressMountConfig,
    topic: str,
    headers: Sequence[tuple[str, str]],
    *,
    secure: bool,
    bind_is_loopback: bool,
    grants: IngressGrantTable,
) -> Admission | int:
    """Run the ingress admission checks for an upgrade to ``{path_prefix}/{topic}``.

    Args:
        mount: The matched mount.
        topic: The room topic from the path.
        headers: Request headers as ``(name, value)`` pairs.
        secure: Whether the upgrade arrived over TLS.
        bind_is_loopback: Whether the server binds a loopback address.
        grants: The ingress grant table; the ticket path consumes from it.

    Returns:
        The admission, or the HTTP status that rejects the upgrade.
    """
    if not (secure or (mount.allow_insecure_loopback and bind_is_loopback)):
        return _FORBIDDEN
    origins = _values(headers, "origin")
    origin: str | None = None
    if len(origins) > 1:
        return _FORBIDDEN
    if origins:
        if origins[0] not in mount.origins:
            return _FORBIDDEN
        origin = origins[0]
    ticket, invalid, selected = _parse_offer(_values(headers, _PROTOCOL_HEADER), mount.protocols)
    if invalid:
        return _FORBIDDEN
    session: bytes | None = None
    if ticket is not None:
        if origin is None or selected is None:
            return _FORBIDDEN
        session = grants.consume(
            hashlib.sha256(ticket.encode("ascii")).digest(),
            mount=mount.path_prefix,
            audience=mount.audience,
            origin=origin,
            topic=topic,
        )
        if session is None:
            return _UNAUTHORIZED
    elif not mount.socket_credentials or (origin is None and not _has_bearer(headers)):
        return _UNAUTHORIZED
    keep_cookie = mount.cookie_credentials and origin is not None
    return Admission(
        topic=topic,
        origin=origin,
        selected=selected,
        session=session,
        open_headers=_open_headers(headers, ticket=ticket is not None, keep_cookie=keep_cookie),
    )


def _values(headers: Sequence[tuple[str, str]], name: str) -> list[str]:
    return [value for key, value in headers if key.lower() == name]


def _visible_ascii(value: str) -> bool:
    return all(char == "\t" or " " <= char <= "~" for char in value)


def _parse_offer(values: Sequence[str], protocols: Sequence[str]) -> tuple[str | None, bool, str | None]:
    invalid = not all(_visible_ascii(value) for value in values)
    items = [
        item for value in values if _visible_ascii(value) for raw in value.split(",") if (item := raw.strip(" \t"))
    ]
    ticket: str | None = None
    for item in items:
        if not item.startswith(_TICKET_PREFIX):
            continue
        candidate = item.removeprefix(_TICKET_PREFIX)
        if invalid or ticket is not None or not _TICKET.fullmatch(candidate):
            invalid = True
            ticket = None
        else:
            ticket = candidate
    selected = next(
        (protocol for protocol in protocols if not protocol.startswith(_TICKET_PREFIX) and protocol in items),
        None,
    )
    return ticket, invalid, selected


def _has_bearer(headers: Sequence[tuple[str, str]]) -> bool:
    values = _values(headers, "authorization")
    return bool(values) and _visible_ascii(values[0]) and values[0][:7].lower() == "bearer "


def _open_headers(
    headers: Sequence[tuple[str, str]], *, ticket: bool, keep_cookie: bool
) -> tuple[tuple[str, str], ...]:
    dropped = {_PROTOCOL_HEADER}
    if ticket:
        dropped.add("authorization")
    if ticket or not keep_cookie:
        dropped.add("cookie")
    return tuple((name.lower(), value) for name, value in headers if name.lower() not in dropped)
