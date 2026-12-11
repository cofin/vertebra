"""Verify the Python port of ingress realtime admission against the shared admission vectors."""

import hashlib
from pathlib import Path
from typing import Any

import msgspec
import pytest

from vertebra.testing._ingress_admission import Admission, IngressMountConfig, admit_upgrade, match_ingress_mount
from vertebra.testing._ingress_ops import IngressGrantTable
from vertebra.utils.serializers import decode_json

VECTORS = Path(__file__).parents[5] / "src/rs/vertebra-http/tests/fixtures/realtime_admission.json"
CASES: list[dict[str, Any]] = decode_json(VECTORS.read_bytes())
TICKET = "AbCdEfGhIjKlMnOpQrStUvWxYz0123456789_-abcde"
ORIGIN = "https://app.test"


def _mount(**overrides: Any) -> IngressMountConfig:
    config: dict[str, Any] = {
        "path_prefix": "/live",
        "audience": "app",
        "origins": [ORIGIN],
        "protocols": ["vertebra.livestate.v1"],
        "socket_credentials": False,
        "cookie_credentials": False,
        "recheck_ms": 30000,
        "max_pending": 8,
        "allow_insecure_loopback": False,
    }
    return msgspec.convert({**config, **overrides}, IngressMountConfig)


def _table(case: dict[str, Any]) -> IngressGrantTable:
    now_ms: int = case["now_ms"]
    table = IngressGrantTable(case["mount"]["max_pending"], lambda: now_ms / 1000)
    for grant in case["grants"]:
        table.put_grant(
            hashlib.sha256(grant["ticket"].encode("ascii")).digest(),
            grant["mount"],
            grant["audience"],
            grant["origin"],
            grant["topic"],
            bytes.fromhex(grant["session_hex"]),
            grant["expires_at_ms"],
            grant["session_expires_at_ms"],
        )
    return table


@pytest.mark.parametrize("case", CASES, ids=[case["name"] for case in CASES])
def test_admission_vectors(case: dict[str, Any]) -> None:
    """Every shared vector matches the mount and admits or rejects exactly as the ingress does."""
    mount = msgspec.convert(case["mount"], IngressMountConfig)
    matched = match_ingress_mount([mount], case["path"])
    expect = case["expect"]
    if expect == {"match": False}:
        assert matched is None
        return
    assert matched is not None
    matched_mount, topic = matched
    outcome = admit_upgrade(
        matched_mount,
        topic,
        [(name, value) for name, value in case["headers"]],
        secure=case["secure"],
        bind_is_loopback=case["bind_is_loopback"],
        grants=_table(case),
    )
    if "status" in expect:
        assert outcome == expect["status"]
        return
    assert isinstance(outcome, Admission)
    session_hex = outcome.session.hex() if outcome.session is not None else None
    assert (outcome.topic, outcome.origin, outcome.selected, session_hex) == (
        expect["topic"],
        expect["origin"],
        expect["selected"],
        expect["session_hex"],
    )


def test_binding_mismatch_spends_grant() -> None:
    """A ticket offered for the wrong topic is spent, so the right topic then fails too."""
    table = IngressGrantTable(4, lambda: 1_000.0)
    digest = hashlib.sha256(TICKET.encode("ascii")).digest()
    assert table.put_grant(digest, "/live", "app", ORIGIN, "room-1", b"s", 1_030_000, 1_060_000)
    headers = [("origin", ORIGIN), ("sec-websocket-protocol", f"vertebra.livestate.v1, vertebra.ticket.{TICKET}")]
    mount = _mount()
    assert admit_upgrade(mount, "room-2", headers, secure=True, bind_is_loopback=False, grants=table) == 401
    assert admit_upgrade(mount, "room-1", headers, secure=True, bind_is_loopback=False, grants=table) == 401


@pytest.mark.parametrize(
    ("mount", "headers", "expected"),
    [
        pytest.param(
            _mount(),
            [
                ("Origin", ORIGIN),
                ("Sec-WebSocket-Protocol", f"vertebra.livestate.v1, vertebra.ticket.{TICKET}"),
                ("Authorization", "Bearer token"),
                ("Cookie", "sid=1"),
                ("X-Trace", "abc"),
            ],
            (("origin", ORIGIN), ("x-trace", "abc")),
            id="ticket-drops-credentials",
        ),
        pytest.param(
            _mount(socket_credentials=True, cookie_credentials=True),
            [("Origin", ORIGIN), ("Authorization", "Bearer token"), ("Cookie", "sid=1")],
            (("origin", ORIGIN), ("authorization", "Bearer token"), ("cookie", "sid=1")),
            id="credentials-keep-cookie-with-origin",
        ),
        pytest.param(
            _mount(socket_credentials=True),
            [("Origin", ORIGIN), ("Authorization", "Bearer token"), ("Cookie", "sid=1")],
            (("origin", ORIGIN), ("authorization", "Bearer token")),
            id="credentials-drop-cookie-without-cookie-credentials",
        ),
        pytest.param(
            _mount(socket_credentials=True, cookie_credentials=True),
            [("Authorization", "Bearer token"), ("Cookie", "sid=1"), ("Sec-WebSocket-Protocol", "app.v2")],
            (("authorization", "Bearer token"),),
            id="credentials-drop-cookie-without-origin",
        ),
    ],
)
def test_open_headers_filtering(
    mount: IngressMountConfig, headers: list[tuple[str, str]], expected: tuple[tuple[str, str], ...]
) -> None:
    """Forwarded headers drop the subprotocol header and the credentials the path does not use."""
    table = IngressGrantTable(4, lambda: 1_000.0)
    digest = hashlib.sha256(TICKET.encode("ascii")).digest()
    assert table.put_grant(digest, "/live", "app", ORIGIN, "room-1", b"s", 1_030_000, 1_060_000)
    outcome = admit_upgrade(mount, "room-1", headers, secure=True, bind_is_loopback=False, grants=table)
    assert isinstance(outcome, Admission)
    assert outcome.open_headers == expected


@pytest.mark.parametrize(
    ("path", "expected"),
    [
        ("/live/doc/room-1", ("/live/doc", "room-1")),
        ("/live/doc", ("/live", "doc")),
        ("/live/a/b", None),
        ("/live", None),
        ("/livex/doc", None),
        ("/live/" + "a" * 129, None),
    ],
)
def test_match_ingress_mount_longest_prefix_and_topic(path: str, expected: tuple[str, str] | None) -> None:
    """The longest matching prefix wins, and an invalid topic falls through to shorter prefixes."""
    matched = match_ingress_mount([_mount(), _mount(path_prefix="/live/doc")], path)
    assert (None if matched is None else (matched[0].path_prefix, matched[1])) == expected
