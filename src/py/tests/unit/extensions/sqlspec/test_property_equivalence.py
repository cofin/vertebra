"""Property-based equivalence tests for SQLSpec parameter rebinding, identifier quoting, and wire codecs."""

import math
import re
from typing import Any, Literal

import msgspec
import pytest
from hypothesis import given, settings
from hypothesis import strategies as st
from sqlspec.core import SQL, ParameterStyle, ParameterStyleConfig, StatementConfig

from vertebra.extensions.sqlspec.adapters.bigquery.core import quote_bigquery_identifier, quote_bigquery_table
from vertebra.extensions.sqlspec.adapters.mssql.core import rewrite_mssql_placeholders
from vertebra.extensions.sqlspec.adapters.sqlite import SQLiteSyncConfig
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.serializers import decode_json, decode_msgpack, encode_json_bytes, encode_msgpack_bytes
from vertebra.utils.text import (
    quote_backtick_identifier,
    quote_bracket_identifier,
    quote_identifier,
    split_qualified_identifier,
    validate_identifier,
)

_HYPOTHESIS_SETTINGS = settings(max_examples=50, deadline=None, derandomize=True, database=None)

_SAFE_INT_STRATEGY = st.integers(min_value=-(2**53) + 1, max_value=(2**53) - 1)
_FINITE_FLOAT_STRATEGY = st.floats(
    min_value=-1e12,
    max_value=1e12,
    allow_nan=False,
    allow_infinity=False,
    allow_subnormal=False,
)
_SURROGATE_CATEGORIES: tuple[Literal["Cs"], ...] = ("Cs",)
_SQL_TEXT_STRATEGY = st.text(
    alphabet=st.characters(blacklist_categories=_SURROGATE_CATEGORIES, blacklist_characters=("\x00",)),
    min_size=0,
    max_size=48,
)
_SCALAR_PARAM_STRATEGY = st.one_of(
    st.none(),
    _SAFE_INT_STRATEGY,
    _FINITE_FLOAT_STRATEGY,
    _SQL_TEXT_STRATEGY,
)
_IDENTIFIER_PART_STRATEGY = st.text(
    alphabet=st.characters(blacklist_categories=("Cs", "Cc"), blacklist_characters=("\x00",)),
    min_size=1,
    max_size=32,
).filter(lambda value: bool(value) and value == value.strip())
_LITERAL_NOISE_STRATEGY = st.sampled_from(
    (
        "plain",
        "has ? qmark",
        "has $1 numeric",
        "has :named_colon",
        "has @named_at",
        "O''Reilly ? :x @y $2",
    )
)


class _NestedLeaf(msgspec.Struct, frozen=True):
    """Nested leaf struct for wire codec round-trip equivalence checks."""

    count: int
    ratio: float
    label: str
    optional_note: str | None


class _NestedEnvelope(msgspec.Struct, frozen=True):
    """Nested envelope struct carrying scalar, binary, and nested fields."""

    item_id: int
    title: str
    tags: tuple[str, ...]
    leaf: _NestedLeaf
    raw_blob: bytes | None = None


class _WireRowStruct(msgspec.Struct, frozen=True):
    """Flat row struct matching the in-memory SQLite wire-equivalence projection."""

    id: int
    name: str
    score: float | None
    note: str | None


def _strip_single_quoted_literals(sql: str) -> str:
    """Remove SQL single-quoted string literals (including escaped ``''``) before inspecting placeholders."""
    out: list[str] = []
    idx = 0
    in_literal = False
    length = len(sql)
    while idx < length:
        ch = sql[idx]
        if in_literal:
            if ch == "'":
                if idx + 1 < length and sql[idx + 1] == "'":
                    idx += 2
                    continue
                in_literal = False
            idx += 1
            continue
        if ch == "'":
            in_literal = True
            out.append("''")
            idx += 1
            continue
        out.append(ch)
        idx += 1
    return "".join(out)


def _statement_config_for_style(target_style: ParameterStyle) -> StatementConfig:
    """Build a non-cached StatementConfig converting qmark inputs into ``target_style``."""
    return StatementConfig(
        parameter_config=ParameterStyleConfig(
            default_parameter_style=ParameterStyle.QMARK,
            supported_parameter_styles={
                ParameterStyle.QMARK,
                ParameterStyle.NUMERIC,
                ParameterStyle.NAMED_COLON,
                ParameterStyle.NAMED_AT,
            },
            default_execution_parameter_style=target_style,
            supported_execution_parameter_styles={target_style},
            preserve_parameter_format=False,
        ),
        enable_caching=False,
    )


@_HYPOTHESIS_SETTINGS
@given(
    params=st.lists(_SCALAR_PARAM_STRATEGY, min_size=1, max_size=8),
    literals=st.lists(_LITERAL_NOISE_STRATEGY, min_size=1, max_size=4),
    target_style=st.sampled_from(
        (
            ParameterStyle.QMARK,
            ParameterStyle.NUMERIC,
            ParameterStyle.NAMED_COLON,
            ParameterStyle.NAMED_AT,
        )
    ),
)
def test_parameter_rebinding_preserves_count_order_and_literals(
    params: list[Any],
    literals: list[str],
    target_style: ParameterStyle,
) -> None:
    """Rebinding qmark SQL into qmark/numeric/named_colon/named_at preserves order and never mutates literals."""
    literal_exprs = [f"'{lit}' AS lit_{idx}" for idx, lit in enumerate(literals)]
    param_exprs = [f"? AS p_{idx}" for idx in range(len(params))]
    source_sql = f"SELECT {', '.join([*literal_exprs, *param_exprs])}"

    config = _statement_config_for_style(target_style)
    compiled_sql, compiled_params = SQL(source_sql, *params, statement_config=config).compile()

    for lit in literals:
        assert f"'{lit}'" in compiled_sql

    stripped_sql = _strip_single_quoted_literals(compiled_sql)
    if target_style is ParameterStyle.QMARK:
        assert stripped_sql.count("?") == len(params)
        assert isinstance(compiled_params, list)
        assert compiled_params == params
    elif target_style is ParameterStyle.NUMERIC:
        placeholders = re.findall(r"\$(\d+)", stripped_sql)
        assert placeholders == [str(i) for i in range(1, len(params) + 1)]
        assert isinstance(compiled_params, list)
        assert compiled_params == params
    elif target_style is ParameterStyle.NAMED_COLON:
        placeholders = re.findall(r":([a-zA-Z_][a-zA-Z0-9_]*)", stripped_sql)
        assert len(placeholders) == len(params)
        assert isinstance(compiled_params, dict)
        assert [compiled_params[name] for name in placeholders] == params
    else:
        placeholders = re.findall(r"@([a-zA-Z_][a-zA-Z0-9_]*)", stripped_sql)
        assert len(placeholders) == len(params)
        assert isinstance(compiled_params, dict)
        assert [compiled_params[name] for name in placeholders] == params


@_HYPOTHESIS_SETTINGS
@given(
    count=st.integers(min_value=0, max_value=10),
    literal=_LITERAL_NOISE_STRATEGY,
    source_kind=st.sampled_from(("qmark", "numeric")),
)
def test_mssql_placeholder_rewrite_preserves_literals_and_count(
    count: int,
    literal: str,
    source_kind: str,
) -> None:
    """T-SQL placeholder rewriting converts ? and $1..$n to @P1..@Pn without touching string literals."""
    if source_kind == "qmark":
        placeholders = [f"? AS c_{idx}" for idx in range(count)]
    else:
        placeholders = [f"${idx + 1} AS c_{idx}" for idx in range(count)]
    columns = [f"'{literal}' AS lit", *placeholders]
    source_sql = f"SELECT {', '.join(columns)}"

    rewritten, found = rewrite_mssql_placeholders(source_sql)
    assert found == count
    assert f"'{literal}'" in rewritten

    stripped = _strip_single_quoted_literals(rewritten)
    assert re.findall(r"@P(\d+)", stripped) == [str(idx + 1) for idx in range(count)]


@_HYPOTHESIS_SETTINGS
@given(identifier=_IDENTIFIER_PART_STRATEGY)
def test_identifier_quoting_roundtrip_across_quote_styles(identifier: str) -> None:
    """Double-quote, backtick, and bracket quoting escape delimiters and round-trip through qualified splitting."""
    double_quoted = quote_identifier(identifier)
    assert double_quoted.startswith('"')
    assert double_quoted.endswith('"')
    assert split_qualified_identifier(double_quoted) == [identifier]

    backtick_quoted = quote_backtick_identifier(identifier)
    assert backtick_quoted.startswith("`")
    assert backtick_quoted.endswith("`")
    assert split_qualified_identifier(backtick_quoted) == [identifier]

    bracket_quoted = quote_bracket_identifier(identifier)
    assert bracket_quoted.startswith("[")
    assert bracket_quoted.endswith("]")
    assert split_qualified_identifier(bracket_quoted) == [identifier]


@_HYPOTHESIS_SETTINGS
@given(parts=st.lists(_IDENTIFIER_PART_STRATEGY, min_size=1, max_size=4))
def test_qualified_identifier_roundtrip_preserves_dot_embedded_parts(parts: list[str]) -> None:
    """Dot-joining quoted identifier segments always splits back into the exact original parts."""
    qualified = ".".join(quote_identifier(part) for part in parts)
    assert split_qualified_identifier(qualified) == parts


@_HYPOTHESIS_SETTINGS
@given(
    prefix=st.text(
        alphabet="abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_",
        min_size=1,
        max_size=12,
    ),
    forbidden=st.sampled_from(
        (
            "\x00",
            "; DROP TABLE users; --",
            '" OR "1"="1',
            "' OR '1'='1",
            "\nSELECT 1",
            "--comment",
            "/*comment*/",
            "`breakout`",
            "[breakout]",
        )
    ),
)
def test_identifier_validation_rejects_null_bytes_and_injection_breakouts(
    prefix: str,
    forbidden: str,
) -> None:
    """Identifier validation rejects null bytes, SQL comment/statement breakouts, and unbalanced quotes."""
    candidate = f"{prefix}{forbidden}"
    with pytest.raises(ValueError, match="Invalid SQL identifier"):
        validate_identifier(candidate)


@_HYPOTHESIS_SETTINGS
@given(
    bad_table=st.sampled_from(
        (
            "",
            "   ",
            "proj.ds.tbl.extra",
            "proj.ds; DROP TABLE x",
            "proj\x00.ds.tbl",
            "proj.`unclosed",
        )
    )
)
def test_bigquery_identifier_and_table_quoting_rejects_invalid_inputs(bad_table: str) -> None:
    """BigQuery table quoting rejects empty, over-qualified, null-byte, and breakout identifiers."""
    with pytest.raises((ImproperConfigurationError, ValueError)):
        quote_bigquery_table(bad_table)
    if not bad_table.strip().strip("`"):
        with pytest.raises(ImproperConfigurationError):
            quote_bigquery_identifier(bad_table)


@_HYPOTHESIS_SETTINGS
@given(
    item_id=_SAFE_INT_STRATEGY,
    name=_SQL_TEXT_STRATEGY,
    score=st.one_of(st.none(), _FINITE_FLOAT_STRATEGY),
    note=st.one_of(st.none(), _SQL_TEXT_STRATEGY),
    raw_blob=st.one_of(st.none(), st.binary(min_size=0, max_size=64)),
)
def test_rust_sqlite_wire_encoding_matches_msgspec_roundtrip(
    item_id: int,
    name: str,
    score: float | None,
    note: str | None,
    raw_blob: bytes | None,
) -> None:
    """Native Rust JSON and MsgPack wire responses match msgspec serialization and Struct hydration."""
    config = SQLiteSyncConfig(path=":memory:", share_pool=False)
    try:
        with config.provide_session() as session:
            session.execute("CREATE TABLE wire_items (id INTEGER, name TEXT, score REAL, note TEXT, raw_blob BLOB)")
            session.execute(
                "INSERT INTO wire_items (id, name, score, note, raw_blob) VALUES (?, ?, ?, ?, ?)",
                (item_id, name, score, note, raw_blob),
            )

            json_resp = session.execute(
                "SELECT id, name, score, note FROM wire_items",
                return_format="json_bytes",
            )
            rust_json_rows = decode_json(json_resp.body)
            py_json_rows = decode_json(encode_json_bytes([{"id": item_id, "name": name, "score": score, "note": note}]))
            assert len(rust_json_rows) == 1
            assert rust_json_rows[0]["id"] == py_json_rows[0]["id"]
            assert rust_json_rows[0]["name"] == py_json_rows[0]["name"]
            assert rust_json_rows[0]["note"] == py_json_rows[0]["note"]
            if score is None:
                assert rust_json_rows[0]["score"] is None
            else:
                assert math.isclose(rust_json_rows[0]["score"], py_json_rows[0]["score"], rel_tol=1e-12, abs_tol=1e-12)

            struct_row = session.select_one(
                "SELECT id, name, score, note FROM wire_items",
                schema_type=_WireRowStruct,
            )
            converted = msgspec.convert(rust_json_rows[0], type=_WireRowStruct)
            assert struct_row.id == converted.id
            assert struct_row.name == converted.name
            assert struct_row.note == converted.note
            if score is None:
                assert struct_row.score is None
            else:
                assert struct_row.score is not None
                assert converted.score is not None
                assert math.isclose(struct_row.score, converted.score, rel_tol=1e-12, abs_tol=1e-12)

            mp_resp = session.execute(
                "SELECT id, name, score, note, raw_blob FROM wire_items",
                return_format="msgpack_bytes",
            )
            rust_mp_rows = msgspec.msgpack.decode(mp_resp.body)
            py_mp_rows = msgspec.msgpack.decode(
                encode_msgpack_bytes(
                    [{"id": item_id, "name": name, "score": score, "note": note, "raw_blob": raw_blob}]
                )
            )
            assert len(rust_mp_rows) == 1
            assert rust_mp_rows[0]["id"] == py_mp_rows[0]["id"]
            assert rust_mp_rows[0]["name"] == py_mp_rows[0]["name"]
            assert rust_mp_rows[0]["note"] == py_mp_rows[0]["note"]
            assert rust_mp_rows[0]["raw_blob"] == py_mp_rows[0]["raw_blob"]
            if score is None:
                assert rust_mp_rows[0]["score"] is None
            else:
                assert math.isclose(rust_mp_rows[0]["score"], py_mp_rows[0]["score"], rel_tol=1e-12, abs_tol=1e-12)
    finally:
        config.close_pool()


@_HYPOTHESIS_SETTINGS
@given(
    item_id=_SAFE_INT_STRATEGY,
    title=_SQL_TEXT_STRATEGY,
    tags=st.lists(_SQL_TEXT_STRATEGY, min_size=0, max_size=5),
    count=_SAFE_INT_STRATEGY,
    ratio=_FINITE_FLOAT_STRATEGY,
    label=_SQL_TEXT_STRATEGY,
    optional_note=st.one_of(st.none(), _SQL_TEXT_STRATEGY),
    raw_blob=st.one_of(st.none(), st.binary(min_size=0, max_size=64)),
)
def test_nested_struct_serializer_matches_msgspec_wire_codecs(
    item_id: int,
    title: str,
    tags: list[str],
    count: int,
    ratio: float,
    label: str,
    optional_note: str | None,
    raw_blob: bytes | None,
) -> None:
    """Vertebra JSON and MsgPack serializers match msgspec round-trip decoding on nested structs."""
    envelope_no_blob = _NestedEnvelope(
        item_id=item_id,
        title=title,
        tags=tuple(tags),
        leaf=_NestedLeaf(count=count, ratio=ratio, label=label, optional_note=optional_note),
        raw_blob=None,
    )
    json_bytes = encode_json_bytes(envelope_no_blob)
    assert decode_json(json_bytes, type=_NestedEnvelope) == msgspec.convert(
        decode_json(json_bytes), type=_NestedEnvelope
    )
    assert decode_json(json_bytes, type=_NestedEnvelope) == envelope_no_blob

    envelope_with_blob = _NestedEnvelope(
        item_id=item_id,
        title=title,
        tags=tuple(tags),
        leaf=_NestedLeaf(count=count, ratio=ratio, label=label, optional_note=optional_note),
        raw_blob=raw_blob,
    )
    mp_bytes = encode_msgpack_bytes(envelope_with_blob)
    assert decode_msgpack(mp_bytes, type=_NestedEnvelope) == msgspec.msgpack.decode(
        mp_bytes,
        type=_NestedEnvelope,
    )
    assert decode_msgpack(mp_bytes, type=_NestedEnvelope) == envelope_with_blob
