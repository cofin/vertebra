"""Unit tests for the framework-neutral sync/async JSON/JSONL/YAML fixture loader."""

import os
from collections.abc import Buffer
from pathlib import Path
from typing import Any

import msgspec
import pytest

import vertebra.testing.fixtures as fixtures_mod
from vertebra.testing import (
    FixtureError,
    load_fixture,
    load_fixture_async,
    open_fixture_async,
    open_fixture_sync,
)
from vertebra.testing.fixtures import FixtureFormat
from vertebra.utils.serializers import decode_json_lines


class UserFixture(msgspec.Struct, frozen=True, gc=False):
    """Typed fixture model for ``load_fixture`` tests."""

    id: int
    name: str
    active: bool = True


def test_fixture_format_type() -> None:
    """Verify ``FixtureFormat`` exports the supported literal values."""
    fmt: FixtureFormat = "jsonl"
    assert fmt == "jsonl"


def test_open_fixture_sync_loads_json_jsonl_yaml_and_yml(tmp_path: Path) -> None:
    """Load JSON, JSONL (ignoring blank lines), YAML, and YML fixtures synchronously."""
    (tmp_path / "sample.json").write_text('{"id": 1, "name": "Ada"}', encoding="utf-8")
    (tmp_path / "events.jsonl").write_text(
        '\n{"id": 1, "name": "first"}\n   \n{"id": 2, "name": "second"}\n',
        encoding="utf-8",
    )
    (tmp_path / "config.yaml").write_text("service: vertebra\nport: 8000\n", encoding="utf-8")
    (tmp_path / "legacy.yml").write_text("items:\n  - alpha\n  - beta\n", encoding="utf-8")
    (tmp_path / "empty.jsonl").write_text("   \n\n", encoding="utf-8")

    assert open_fixture_sync(tmp_path, "sample") == {"id": 1, "name": "Ada"}
    assert open_fixture_sync(str(tmp_path), "events") == [
        {"id": 1, "name": "first"},
        {"id": 2, "name": "second"},
    ]
    assert open_fixture_sync(tmp_path, "config") == {"service": "vertebra", "port": 8000}
    assert open_fixture_sync(tmp_path, "legacy") == {"items": ["alpha", "beta"]}
    assert open_fixture_sync(tmp_path, "empty") == []


def test_open_fixture_handles_utf8_bom_and_nested_paths(tmp_path: Path) -> None:
    """Decode UTF-8 BOM files by default and load fixtures in subdirectories and dotted names."""
    nested = tmp_path / "nested" / "v1"
    nested.mkdir(parents=True)
    (nested / "users.json").write_bytes(b'\xef\xbb\xbf{"name": "Grace"}')
    (tmp_path / "users.v2.yaml").write_text("name: Alan\n", encoding="utf-8")

    assert open_fixture_sync(tmp_path, "nested/v1/users") == {"name": "Grace"}
    assert open_fixture_sync(tmp_path, "users.v2") == {"name": "Alan"}


def test_resolution_priority_and_explicit_extension(tmp_path: Path) -> None:
    """Verify .json > .jsonl > .yaml > .yml priority and exact loading for explicit extensions."""
    (tmp_path / "dup.yml").write_text("source: yml\n", encoding="utf-8")
    assert open_fixture_sync(tmp_path, "dup") == {"source": "yml"}

    (tmp_path / "dup.yaml").write_text("source: yaml\n", encoding="utf-8")
    assert open_fixture_sync(tmp_path, "dup") == {"source": "yaml"}

    (tmp_path / "dup.jsonl").write_text('{"source": "jsonl"}\n', encoding="utf-8")
    assert open_fixture_sync(tmp_path, "dup") == [{"source": "jsonl"}]

    (tmp_path / "dup.json").write_text('{"source": "json"}', encoding="utf-8")
    assert open_fixture_sync(tmp_path, "dup") == {"source": "json"}

    assert open_fixture_sync(tmp_path, "dup.yml") == {"source": "yml"}
    assert open_fixture_sync(tmp_path, "dup.yaml") == {"source": "yaml"}
    assert open_fixture_sync(tmp_path, "dup.jsonl") == [{"source": "jsonl"}]
    assert open_fixture_sync(tmp_path, "dup.json") == {"source": "json"}


class _CustomPathLike:
    """Minimal ``os.PathLike[str]`` wrapper used to verify generic PathLike fixture loading."""

    __slots__ = ("_path",)

    def __init__(self, path: Path) -> None:
        self._path = path

    def __fspath__(self) -> str:
        return str(self._path)


async def test_open_and_load_fixture_async_with_pathlike(tmp_path: Path) -> None:
    """Support arbitrary ``os.PathLike[str]`` directories for raw and typed async fixture loading."""
    (tmp_path / "user.yaml").write_text("id: 7\nname: Katherine\n", encoding="utf-8")
    (tmp_path / "users.jsonl").write_text(
        '{"id": 1, "name": "Ada"}\n{"id": 2, "name": "Grace", "active": false}\n',
        encoding="utf-8",
    )

    pathlike_dir: os.PathLike[str] = _CustomPathLike(tmp_path)
    raw = await open_fixture_async(pathlike_dir, "user")
    assert raw == {"id": 7, "name": "Katherine"}

    user = await load_fixture_async(pathlike_dir, "user", type=UserFixture)
    assert user == UserFixture(id=7, name="Katherine", active=True)

    users = await load_fixture_async(pathlike_dir, "users", type=list[UserFixture])
    assert users == [
        UserFixture(id=1, name="Ada", active=True),
        UserFixture(id=2, name="Grace", active=False),
    ]


def test_load_fixture_msgspec_validation_and_strict_mode(tmp_path: Path) -> None:
    """Validate single structs, list[Struct], strict=False coercion, and strict=True rejection."""
    (tmp_path / "coercible.json").write_text('{"id": "42", "name": "Linus"}', encoding="utf-8")
    (tmp_path / "batch.json").write_text(
        '[{"id": 1, "name": "Ada"}, {"id": 2, "name": "Grace"}]',
        encoding="utf-8",
    )
    (tmp_path / "invalid.json").write_text('{"id": "not-an-int", "name": "Broken"}', encoding="utf-8")

    coerced = load_fixture(tmp_path, "coercible", type=UserFixture)
    assert coerced == UserFixture(id=42, name="Linus", active=True)

    with pytest.raises(FixtureError, match="failed validation"):
        load_fixture(tmp_path, "coercible", type=UserFixture, strict=True)

    batch = load_fixture(tmp_path, "batch", type=list[UserFixture], strict=True)
    assert len(batch) == 2
    assert batch[0].name == "Ada"

    with pytest.raises(FixtureError, match="failed validation"):
        load_fixture(tmp_path, "invalid", type=UserFixture)


@pytest.mark.parametrize(
    "bad_name",
    [
        "",
        "   ",
        ".",
        "../secret",
        "../secret.json",
        "sub/../../secret.json",
        "..\\secret.json",
        "/etc/passwd",
        "users\x00.json",
        "subdir/",
    ],
    ids=[
        "empty",
        "whitespace",
        "dot",
        "parent-no-ext",
        "parent-json",
        "nested-traversal",
        "backslash-traversal",
        "unix-absolute",
        "nul-byte",
        "trailing-slash",
    ],
)
def test_path_confinement_rejects_unsafe_fixture_names(tmp_path: Path, bad_name: str) -> None:
    """Reject traversal tokens, absolute paths, empty names, trailing slashes, and NUL bytes."""
    fixtures_dir = tmp_path / "fixtures"
    fixtures_dir.mkdir()
    outside = tmp_path / "secret.json"
    outside.write_text('{"secret": true}', encoding="utf-8")

    with pytest.raises(FixtureError):
        open_fixture_sync(fixtures_dir, bad_name)


def test_path_confinement_rejects_traversal_absolute_nul_and_escaping_symlinks(tmp_path: Path) -> None:
    """Reject outside absolute paths, NUL bytes in base paths, and symlinks escaping fixtures_path."""
    fixtures_dir = tmp_path / "fixtures"
    fixtures_dir.mkdir()
    outside = tmp_path / "secret.json"
    outside.write_text('{"secret": true}', encoding="utf-8")

    with pytest.raises(FixtureError):
        open_fixture_sync(fixtures_dir, str(outside))

    with pytest.raises(FixtureError):
        open_fixture_sync(f"{fixtures_dir}\x00bad", "sample")

    escaping_link = fixtures_dir / "escape.json"
    escaping_link.symlink_to(outside)
    with pytest.raises(FixtureError, match="escapes"):
        open_fixture_sync(fixtures_dir, "escape.json")
    with pytest.raises(FixtureError, match="escapes"):
        open_fixture_sync(fixtures_dir, "escape")

    inside_target = fixtures_dir / "real.json"
    inside_target.write_text('{"ok": true}', encoding="utf-8")
    safe_link = fixtures_dir / "alias.json"
    safe_link.symlink_to(inside_target)
    assert open_fixture_sync(fixtures_dir, "alias") == {"ok": True}


def test_yaml_uses_safe_load_and_malformed_syntax_raises_fixture_error(tmp_path: Path) -> None:
    """Ensure YAML uses safe_load and malformed JSON, JSONL, or YAML raises FixtureError."""
    (tmp_path / "unsafe.yaml").write_text("!!python/object/apply:os.system ['echo unsafe']\n", encoding="utf-8")
    (tmp_path / "bad.json").write_text("{not valid json", encoding="utf-8")
    (tmp_path / "bad.jsonl").write_text('{"ok": 1}\n{broken}\n', encoding="utf-8")
    (tmp_path / "bad.yaml").write_text("key: [unclosed\n", encoding="utf-8")

    with pytest.raises(FixtureError, match="Invalid YAML"):
        open_fixture_sync(tmp_path, "unsafe")

    with pytest.raises(FixtureError, match="Invalid JSON"):
        open_fixture_sync(tmp_path, "bad.json")

    with pytest.raises(FixtureError, match="Invalid JSONL at line 2"):
        open_fixture_sync(tmp_path, "bad.jsonl")

    with pytest.raises(FixtureError, match="Invalid YAML"):
        open_fixture_sync(tmp_path, "bad.yaml")


def test_missing_fixture_raises_file_not_found_listing_searched_suffixes(tmp_path: Path) -> None:
    """Raise FileNotFoundError listing searched suffixes when an extensionless fixture is missing."""
    with pytest.raises(FileNotFoundError, match=r"\.json, \.jsonl, \.yaml, \.yml"):
        open_fixture_sync(tmp_path, "nonexistent")

    with pytest.raises(FileNotFoundError, match="nonexistent.json"):
        open_fixture_sync(tmp_path, "nonexistent.json")


@pytest.mark.parametrize(
    ("raw_jsonl", "expected"),
    [
        ("", []),
        ("   \n\t\n  ", []),
        (
            '\n{"id": 1, "name": "first"}\n   \n{"id": 2, "name": "second"}\n\n',
            [{"id": 1, "name": "first"}, {"id": 2, "name": "second"}],
        ),
        (
            '{"id": 1}\r\n\r\n{"id": 2}\r\n',
            [{"id": 1}, {"id": 2}],
        ),
    ],
    ids=["empty", "whitespace-only", "blank-lines-around-and-between", "crlf-blank-lines"],
)
def test_jsonl_single_pass_decode_lines(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    raw_jsonl: str,
    expected: list[dict[str, Any]],
) -> None:
    """Parse valid JSONL fixtures in a single C-level decode_json_lines call."""
    (tmp_path / "stream.jsonl").write_text(raw_jsonl, encoding="utf-8")
    call_count = 0

    def _counting_decode_lines(data: Buffer | str, *, type: Any = Any) -> list[Any]:
        nonlocal call_count
        call_count += 1
        return decode_json_lines(data, type=type)

    monkeypatch.setattr(fixtures_mod, "decode_json_lines", _counting_decode_lines)
    assert open_fixture_sync(tmp_path, "stream") == expected
    assert call_count == 1


@pytest.mark.parametrize(
    ("raw_jsonl", "expected_line"),
    [
        ("{broken}\n", 1),
        ('{"ok": 1}\n{broken}\n', 2),
        ('\n{"ok": 1}\n   \n{broken}\n{"ok": 2}\n', 4),
    ],
    ids=["line-1", "line-2", "line-4-after-blanks"],
)
def test_jsonl_malformed_reports_exact_line_number(
    tmp_path: Path,
    raw_jsonl: str,
    expected_line: int,
) -> None:
    """Report the exact 1-based line number when a JSONL fixture contains malformed JSON."""
    (tmp_path / "broken.jsonl").write_text(raw_jsonl, encoding="utf-8")
    with pytest.raises(FixtureError, match=f"Invalid JSONL at line {expected_line}"):
        open_fixture_sync(tmp_path, "broken")


def test_open_fixture_yaml_raises_missing_dependency_when_pyyaml_absent(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Loading a YAML fixture without PyYAML raises MissingDependencyError pointing to pyyaml."""
    import sys

    from vertebra.typing import MissingDependencyError
    from vertebra.utils.module_loader import reset_dependency_cache

    (tmp_path / "cfg.yaml").write_text("key: value\n", encoding="utf-8")
    monkeypatch.setitem(sys.modules, "yaml", None)
    reset_dependency_cache("yaml")
    try:
        with pytest.raises(MissingDependencyError, match="pyyaml") as exc_info:
            open_fixture_sync(tmp_path, "cfg")
        assert "uv add pyyaml" in (exc_info.value.hint or "")
    finally:
        reset_dependency_cache("yaml")
