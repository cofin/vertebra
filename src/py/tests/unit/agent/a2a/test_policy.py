"""Tests for fail-closed A2A FileUriPolicy validation and recursive payload sanitization."""

from typing import Any

import pytest

from vertebra.agent.a2a.models import Artifact, DataPart, FileContent, FilePart, Message, TextPart
from vertebra.agent.a2a.policy import DisallowedAction, FileUriPolicy, FileUriPolicyError
from vertebra.agent.providers.types import FileUriPart
from vertebra.agent.providers.types import TextPart as ProviderTextPart

_BLOCKED_URIS: tuple[tuple[str, str], ...] = (
    ("file:///etc/passwd", "file-scheme"),
    ("data:text/plain;base64,SGVsbG8=", "data-scheme"),
    ("javascript:alert(1)", "javascript-scheme"),
    ("ftp://files.example.com/archive.zip", "ftp-scheme"),
    ("jar:https://files.example.com/app.jar!/secret", "jar-scheme"),
    ("http://127.0.0.1/admin", "ipv4-loopback"),
    ("https://[::1]/admin", "ipv6-loopback"),
    ("http://2130706433/admin", "integer-ip"),
    ("http://0x7f000001/admin", "hex-ip"),
    ("https://[::ffff:127.0.0.1]/admin", "ipv4-mapped-ipv6"),
    ("http://169.254.169.254/latest/meta-data/", "aws-metadata"),
    ("http://metadata.google.internal/computeMetadata/v1/", "gcp-metadata"),
    ("http://metadata.goog/computeMetadata/v1/", "gcp-metadata-short"),
    ("https://localhost/internal", "localhost"),
    ("https://service.local/internal", "dot-local"),
    ("https://user:pass@cdn.example.com/file.pdf", "userinfo"),
    ("https://cdn.example.com/public/../secret", "raw-dot-dot"),
    ("https://cdn.example.com/public/%2e%2e/secret", "encoded-dot-dot"),
    ("https://cdn.example.com/public/..\\secret", "backslash-dot-dot"),
    ("https://cdn.example.com/file\nname.txt", "control-char"),
)


@pytest.mark.parametrize(
    ("uri", "case_id"),
    _BLOCKED_URIS,
    ids=[case[1] for case in _BLOCKED_URIS],
)
@pytest.mark.parametrize(
    "policy",
    [
        FileUriPolicy(),
        FileUriPolicy.allow_prefixes("https://cdn.example.com"),
        FileUriPolicy.allow_all(),
    ],
    ids=["default-fail-closed", "allow-prefixes", "allow-all"],
)
def test_file_uri_policy_always_rejects_forbidden_schemes_ssrf_and_traversal(
    uri: str,
    case_id: str,
    policy: FileUriPolicy,
) -> None:
    """Unconditionally reject unsafe schemes, IP literals, metadata hosts, userinfo, and traversal."""
    allowed, reason = policy.check_uri(uri)
    assert not allowed, case_id
    assert reason is not None


@pytest.mark.parametrize(
    "bad_prefix",
    [
        "file:///etc",
        "http://127.0.0.1",
        "https://metadata.google.internal",
        "https://user:pass@cdn.example.com",
        "https://cdn.example.com/../secret",
    ],
)
def test_file_uri_policy_allow_prefixes_rejects_unsafe_prefixes(bad_prefix: str) -> None:
    """Reject unsafe prefixes at policy construction time."""
    with pytest.raises(ValueError):
        FileUriPolicy.allow_prefixes(bad_prefix)


def test_file_uri_policy_allow_prefixes_requires_non_empty() -> None:
    """Require at least one prefix in FileUriPolicy.allow_prefixes."""
    with pytest.raises(ValueError, match="at least one"):
        FileUriPolicy.allow_prefixes()


@pytest.mark.parametrize(
    ("uri", "expected"),
    [
        ("https://good.example", True),
        ("https://good.example/assets/report.pdf", True),
        ("https://good.example?download=1", True),
        ("https://good.example#section", True),
        ("https://good.example.evil.com/assets/report.pdf", False),
        ("https://good.example_evil/assets/report.pdf", False),
        ("gs://trusted-bucket/object.bin", True),
        ("gs://trusted-bucket-evil/object.bin", False),
    ],
)
def test_file_uri_policy_prefix_segment_boundaries(uri: str, expected: bool) -> None:
    """Enforce path, query, and fragment boundaries during allowlist prefix matching."""
    policy = FileUriPolicy.allow_prefixes("https://good.example", "gs://trusted-bucket")
    allowed, _ = policy.check_uri(uri)
    assert allowed is expected


@pytest.mark.parametrize(
    "action",
    [DisallowedAction.PLACEHOLDER, DisallowedAction.DROP, DisallowedAction.REJECT],
)
def test_file_uri_policy_actions_prefix_boundary_and_nested_sanitization(action: DisallowedAction) -> None:
    """Enforce PLACEHOLDER, DROP, and REJECT across FilePart, inline bytes, and nested tool payloads."""
    policy = FileUriPolicy.allow_prefixes("https://good.example/files/", disallowed_action=action)

    inline_only = Message(
        message_id="msg-inline",
        role="user",
        parts=(FilePart(file=FileContent(data="SGVsbG8=", mime_type="text/plain")),),
    )
    assert policy.sanitize_message(inline_only).parts == inline_only.parts

    blocked_only = Message(
        message_id="msg-blocked",
        role="user",
        parts=(FilePart(file=FileContent(uri="https://good.example.evil.com/x.txt")),),
    )
    if action in (DisallowedAction.DROP, DisallowedAction.REJECT):
        with pytest.raises(FileUriPolicyError):
            policy.sanitize_message(blocked_only)
    else:
        sanitized_blocked = policy.sanitize_message(blocked_only)
        assert sanitized_blocked.parts == (TextPart(text="[File URI blocked by policy]"),)

    mixed_payload: dict[str, Any] = {
        "allowed": {"file_uri": "https://good.example/files/ok.txt"},
        "smuggled": {
            "url": "http://169.254.169.254/latest/meta-data/",
            "fileUri": "file:///etc/shadow",
            "fileUrl": "https://good.example/files/%2e%2e/secret",
        },
        "nested_parts": [
            {"kind": "file", "file": {"uri": "javascript:alert(1)"}},
            {"type": "file_uri", "uri": "ftp://evil.example/a"},
            FileUriPart(uri="http://127.0.0.1/local"),
            {"kind": "text", "text": "safe"},
        ],
    }
    mixed_message = Message(
        message_id="msg-mixed",
        role="user",
        parts=(
            TextPart(text="hello"),
            FilePart(file=FileContent(uri="https://good.example/files/ok.pdf")),
            FilePart(file=FileContent(uri="https://untrusted.example/bad.pdf")),
            DataPart(data=mixed_payload),
        ),
        metadata={"file_url": "http://metadata.google.internal/computeMetadata/v1/"},
    )
    artifact = Artifact(
        artifact_id="art-1",
        parts=(
            FilePart(file=FileContent(uri="https://untrusted.example/bad.pdf")),
            DataPart(data={"nested": [{"uri": "file:///etc/passwd"}]}),
        ),
    )

    if action == DisallowedAction.REJECT:
        with pytest.raises(FileUriPolicyError):
            policy.sanitize_message(mixed_message)
        with pytest.raises(FileUriPolicyError):
            policy.sanitize_artifact(artifact)
        return

    sanitized_msg = policy.sanitize_message(mixed_message)
    sanitized_art = policy.sanitize_artifact(artifact)
    data_part = next(part for part in sanitized_msg.parts if isinstance(part, DataPart))
    assert data_part.data["allowed"]["file_uri"] == "https://good.example/files/ok.txt"

    if action == DisallowedAction.PLACEHOLDER:
        assert len(sanitized_msg.parts) == 4
        assert sanitized_msg.parts[2] == TextPart(text="[File URI blocked by policy]")
        assert data_part.data["smuggled"] == {
            "url": "[File URI blocked by policy]",
            "fileUri": "[File URI blocked by policy]",
            "fileUrl": "[File URI blocked by policy]",
        }
        assert data_part.data["nested_parts"] == [
            {"kind": "text", "text": "[File URI blocked by policy]"},
            {"type": "text", "text": "[File URI blocked by policy]"},
            ProviderTextPart(text="[File URI blocked by policy]"),
            {"kind": "text", "text": "safe"},
        ]
        assert sanitized_msg.metadata == {"file_url": "[File URI blocked by policy]"}
        assert sanitized_art.parts[0] == TextPart(text="[File URI blocked by policy]")
    else:
        assert len(sanitized_msg.parts) == 3
        assert data_part.data["smuggled"] == {}
        assert data_part.data["nested_parts"] == [{"kind": "text", "text": "safe"}]
        assert sanitized_msg.metadata == {}
        assert len(sanitized_art.parts) == 1
        assert isinstance(sanitized_art.parts[0], DataPart)
        assert sanitized_art.parts[0].data == {"nested": [{}]}


def test_file_uri_policy_enforces_max_depth() -> None:
    """Fail closed when nested payloads exceed max_depth."""
    policy = FileUriPolicy()
    nested: dict[str, Any] = {"uri": "https://example.com/a"}
    for _ in range(5):
        nested = {"child": nested}
    with pytest.raises(FileUriPolicyError, match="depth"):
        policy.sanitize_value(nested, max_depth=3)


def test_file_uri_policy_double_encoded_dot_segment_and_metadata_depth() -> None:
    """FileUriPolicy rejects double-encoded traversal segments and enforces max_depth through metadata."""
    policy = FileUriPolicy.allow_prefixes("https://cdn.example.com")
    allowed, reason = policy.check_uri("https://cdn.example.com/public/%252e%252e/secret.txt")
    assert allowed is False
    assert reason is not None

    deep_meta: dict[str, Any] = {"leaf": "ok"}
    for _ in range(4):
        deep_meta = {"nested": deep_meta}
    part = TextPart(text="hi", metadata=deep_meta)
    with pytest.raises(FileUriPolicyError, match="depth"):
        policy.sanitize_value(part, max_depth=3)
