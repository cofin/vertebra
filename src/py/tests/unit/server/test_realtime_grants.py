"""Unit tests for ticket grant insertion from Python into the ingress grant store."""

from __future__ import annotations

import os
import subprocess
import sys

import pytest

_PUT_GRANT = """
import sys

from vertebra._vertebra import realtime_grant_put

digest_len, mount_len, topic_len, session_len = (int(value) for value in sys.argv[1:5])
try:
    stored = realtime_grant_put(
        bytes(digest_len),
        "m" * mount_len,
        "app",
        "https://app.example",
        "t" * topic_len,
        bytes(session_len),
        2**62,
        2**62,
    )
except Exception as exc:
    print(type(exc).__name__, exc, sep="|")
else:
    print("stored" if stored else "refused")
"""


def _put_grant(
    *,
    digest_len: int = 32,
    mount_len: int = 6,
    topic_len: int = 5,
    session_len: int = 64,
    grants_env: str | None = None,
) -> tuple[str, str]:
    """Call `realtime_grant_put` in a fresh interpreter and return the outcome and its message.

    A fresh interpreter starts without a process-wide transport and without a cached grant region.
    """
    env = {
        name: value
        for name, value in os.environ.items()
        if name not in {"VERTEBRA_TRANSPORT_MODE", "VERTEBRA_REALTIME_GRANTS"}
    }
    if grants_env is not None:
        env["VERTEBRA_REALTIME_GRANTS"] = grants_env
    completed = subprocess.run(
        [sys.executable, "-c", _PUT_GRANT, str(digest_len), str(mount_len), str(topic_len), str(session_len)],
        capture_output=True,
        text=True,
        check=True,
        timeout=120,
        env=env,
    )
    outcome, _, message = completed.stdout.strip().partition("|")
    return outcome, message


def test_put_without_store_raises_runtime_error() -> None:
    assert _put_grant() == ("RuntimeError", "no Vertebra ingress grant store is reachable")


@pytest.mark.parametrize(
    ("digest_len", "mount_len", "topic_len", "session_len", "message_part"),
    [
        (31, 6, 5, 64, "digest"),
        (33, 6, 5, 64, "digest"),
        (32, 129, 5, 64, "mount"),
        (32, 6, 129, 64, "topic"),
        (32, 6, 5, 4097, "4097"),
    ],
    ids=["digest-31", "digest-33", "mount-129", "topic-129", "session-4097"],
)
def test_put_validates_digest_and_limits(
    digest_len: int, mount_len: int, topic_len: int, session_len: int, message_part: str
) -> None:
    outcome, message = _put_grant(
        digest_len=digest_len, mount_len=mount_len, topic_len=topic_len, session_len=session_len
    )
    assert outcome == "ValueError"
    assert message_part in message


@pytest.mark.parametrize(
    "grants_env",
    [f"test-rtg-absent-{os.getpid()}:16", "not-a-region-value"],
    ids=["absent-region", "unparsable-value"],
)
def test_put_with_missing_region_raises_runtime_error(grants_env: str) -> None:
    assert _put_grant(grants_env=grants_env) == ("RuntimeError", "no Vertebra ingress grant store is reachable")
