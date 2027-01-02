"""Pushdown relational and lakehouse PyArrow Dataset TableProviders for Apache DataFusion."""

import asyncio
import concurrent.futures
import contextlib
import datetime
import inspect
import re
import threading
from collections.abc import Generator, Iterator, Mapping, Sequence
from typing import TYPE_CHECKING, Any, Final, Literal

import msgspec

from vertebra.db.arrow import ArrowCursor
from vertebra.db.driver import AsyncDatabaseDriver, NotSupportedError, SyncDatabaseDriver
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.module_loader import ensure_module, import_optional
from vertebra.utils.text import validate_identifier

if TYPE_CHECKING:

    class _DatasetBase:
        """Type-checking base matching ``pyarrow.dataset.Dataset``."""

else:
    _pyarrow_dataset_mod = import_optional("pyarrow.dataset")
    _DatasetBase = _pyarrow_dataset_mod.Dataset if _pyarrow_dataset_mod is not None else object

__all__ = (
    "RELATIONAL_DIALECT_SPECS",
    "AsyncDriverStreamBridge",
    "LakeTableDataset",
    "RelationalDialectSpec",
    "RelationalPredicateTranslator",
    "RelationalTableDataset",
    "TranslatedFilter",
)

_END_OF_STREAM: Final[object] = object()
_ISO_DATE_RE: Final[re.Pattern[str]] = re.compile(r"^\d{4}-\d{2}-\d{2}$")
_ISO_TIMESTAMP_RE: Final[re.Pattern[str]] = re.compile(
    r"^\d{4}-\d{2}-\d{2}[ T]\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-]\d{2}:?\d{2})?$"
)
_TIMESTAMP_FRAC_RE: Final[re.Pattern[str]] = re.compile(r"\.(\d+)")
_UNSAFE_IN_VALUE_SET_TYPES: Final[frozenset[str]] = frozenset(
    {
        "string",
        "large_string",
        "utf8",
        "large_utf8",
        "string_view",
        "binary",
        "large_binary",
    }
)
_BACKTICK_QUOTE_DIALECTS: Final[frozenset[str]] = frozenset({"bigquery", "spanner", "mysql", "mariadb", "databricks"})
_THREAD_EXECUTION_SCOPE: Final[threading.local] = threading.local()
_COMPARISON_FLIP: Final[dict[str, str]] = {
    "==": "==",
    "!=": "!=",
    "<": ">",
    "<=": ">=",
    ">": "<",
    ">=": "<=",
}
_COMPARISON_SQL: Final[dict[str, str]] = {
    "==": "=",
    "!=": "!=",
    "<": "<",
    "<=": "<=",
    ">": ">",
    ">=": ">=",
}
_STRING_ESCAPES: Final[dict[str, str]] = {
    '"': '"',
    "'": "'",
    "\\": "\\",
    "n": "\n",
    "r": "\r",
    "t": "\t",
}


class RelationalDialectSpec(msgspec.Struct, frozen=True, gc=False):
    """Parameter placeholder and identifier quoting contract for a relational SQL dialect."""

    dialect: str
    """Canonical Vertebra relational dialect name."""

    placeholder_style: Literal["colon_num", "dollar_num", "qmark", "at_named"]
    """SQL bind parameter placeholder syntax for the dialect."""

    quote_dialect: str
    """Dialect key passed to ``quote_dialect_identifier``."""

    @property
    def uses_named_params(self) -> bool:
        """Return True when the dialect expects dictionary-keyed ``@pN`` parameters."""
        return self.placeholder_style == "at_named"

    def format_placeholder(self, index: int) -> str:
        """Return the SQL bind token for zero-based parameter slot ``index``."""
        if self.placeholder_style == "colon_num":
            return f":{index + 1}"
        if self.placeholder_style == "dollar_num":
            return f"${index + 1}"
        if self.placeholder_style == "at_named":
            return f"@p{index}"
        return "?"


RELATIONAL_DIALECT_SPECS: Final[dict[str, RelationalDialectSpec]] = {
    "oracle": RelationalDialectSpec(dialect="oracle", placeholder_style="colon_num", quote_dialect="oracle"),
    "postgres": RelationalDialectSpec(dialect="postgres", placeholder_style="dollar_num", quote_dialect="postgres"),
    "postgresql": RelationalDialectSpec(dialect="postgres", placeholder_style="dollar_num", quote_dialect="postgres"),
    "duckdb": RelationalDialectSpec(dialect="duckdb", placeholder_style="dollar_num", quote_dialect="duckdb"),
    "bigquery": RelationalDialectSpec(dialect="bigquery", placeholder_style="at_named", quote_dialect="bigquery"),
    "bq": RelationalDialectSpec(dialect="bigquery", placeholder_style="at_named", quote_dialect="bigquery"),
    "snowflake": RelationalDialectSpec(dialect="snowflake", placeholder_style="qmark", quote_dialect="snowflake"),
    "spanner": RelationalDialectSpec(dialect="spanner", placeholder_style="at_named", quote_dialect="spanner"),
    "googlesql": RelationalDialectSpec(dialect="spanner", placeholder_style="at_named", quote_dialect="spanner"),
    "spanner+googlesql": RelationalDialectSpec(
        dialect="spanner", placeholder_style="at_named", quote_dialect="spanner"
    ),
    "spangres": RelationalDialectSpec(dialect="spangres", placeholder_style="dollar_num", quote_dialect="spangres"),
    "spanner+spangres": RelationalDialectSpec(
        dialect="spangres", placeholder_style="dollar_num", quote_dialect="spangres"
    ),
}


class TranslatedFilter(msgspec.Struct, frozen=True):
    """Result of translating a ``pyarrow.compute.Expression`` into dialect SQL plus residual filter."""

    where_sql: str
    """Parameterized SQL ``WHERE`` body without the leading ``WHERE`` keyword, or empty string."""

    params: tuple[Any, ...] | dict[str, Any]
    """Ordered positional bind tuple or ``@pN`` dictionary matching ``where_sql``."""

    residual_filter: Any | None = None
    """Original ``pyarrow.compute.Expression`` when any conjunct cannot be pushed down cleanly."""

    residual_columns: tuple[str, ...] = ()
    """Validated schema columns required in SQL ``SELECT`` so PyArrow can evaluate ``residual_filter``."""


class _ExprParseError(ValueError):
    """Internal parse failure signaling fail-closed residual filter fallback."""


class _Token(msgspec.Struct, frozen=True):
    """Lexical token produced from a ``pyarrow.compute.Expression`` string."""

    kind: str
    value: Any


class _ColNode(msgspec.Struct, frozen=True, gc=False):
    """AST node representing a column or identifier reference."""

    name: str


class _LitNode(msgspec.Struct, frozen=True):
    """AST node representing a scalar literal value."""

    value: Any
    kind: str


class _BinNode(msgspec.Struct, frozen=True):
    """AST node representing a binary logical or comparison operator."""

    op: str
    left: Any
    right: Any


class _NotNode(msgspec.Struct, frozen=True):
    """AST node representing unary logical negation."""

    operand: Any


class _NullCheckNode(msgspec.Struct, frozen=True):
    """AST node representing ``is_null`` or ``is_valid``."""

    column: str
    is_null: bool


class _InNode(msgspec.Struct, frozen=True):
    """AST node representing ``is_in`` over a non-null literal value set."""

    column: str
    values: tuple[Any, ...]
    value_type: str = ""
    null_matching_behavior: str = "MATCH"


class _UnsupportedNode(msgspec.Struct, frozen=True):
    """AST node capturing any untranslatable construct and its referenced identifiers."""

    identifiers: tuple[str, ...]


class _ExpressionLexer:
    """Zero-dependency strict lexer for PyArrow ``Expression::ToString()`` output."""

    __slots__ = ("_len", "_pos", "_text")

    def __init__(self, text: str) -> None:
        self._text = text
        self._pos = 0
        self._len = len(text)

    def tokenize(self) -> list[_Token]:
        """Scan the full expression into tokens or raise ``_ExprParseError``."""
        tokens: list[_Token] = []
        while self._pos < self._len:
            ch = self._text[self._pos]
            if ch.isspace():
                self._pos += 1
                continue
            if ch in "(),{}[]:":
                tokens.append(_Token(kind=ch, value=ch))
                self._pos += 1
                continue
            if ch in "=!<>":
                tokens.append(self._scan_operator())
                continue
            if ch == '"':
                tokens.append(self._scan_string())
                continue
            if ch.isdigit() or (ch == "-" and self._pos + 1 < self._len and self._text[self._pos + 1].isdigit()):
                tokens.append(self._scan_number_or_temporal())
                continue
            if ch.isalpha() or ch == "_":
                tokens.append(self._scan_word())
                continue
            msg = f"Unexpected character {ch!r} at offset {self._pos}"
            raise _ExprParseError(msg)
        tokens.append(_Token(kind="EOF", value=None))
        return tokens

    def _scan_operator(self) -> _Token:
        two = self._text[self._pos : self._pos + 2]
        if two in {"==", "!=", "<=", ">="}:
            self._pos += 2
            return _Token(kind="OP", value=two)
        one = self._text[self._pos]
        self._pos += 1
        if one in {"<", ">"}:
            return _Token(kind="OP", value=one)
        if one == "=":
            return _Token(kind="=", value="=")
        msg = f"Unsupported operator {one!r}"
        raise _ExprParseError(msg)

    def _scan_string(self) -> _Token:
        self._pos += 1
        chars: list[str] = []
        while self._pos < self._len:
            ch = self._text[self._pos]
            if ch == '"':
                self._pos += 1
                return _Token(kind="STR", value="".join(chars))
            if ch == "\\":
                self._pos += 1
                if self._pos >= self._len:
                    raise _ExprParseError("Unterminated escape sequence in string literal")
                esc = self._text[self._pos]
                self._pos += 1
                decoded = _STRING_ESCAPES.get(esc)
                if decoded is None:
                    msg = f"Unsupported escape sequence \\{esc} in string literal"
                    raise _ExprParseError(msg)
                chars.append(decoded)
                continue
            chars.append(ch)
            self._pos += 1
        raise _ExprParseError("Unterminated string literal")

    def _scan_number_or_temporal(self) -> _Token:
        start = self._pos
        if self._text[self._pos] == "-":
            self._pos += 1
        while self._pos < self._len and self._text[self._pos].isdigit():
            self._pos += 1
        if (
            self._text[start] != "-"
            and self._pos - start == 4
            and self._pos < self._len
            and self._text[self._pos] == "-"
        ):
            temporal_token = self._try_scan_temporal(start)
            if temporal_token is not None:
                return temporal_token
        is_float = False
        if self._pos < self._len and self._text[self._pos] == ".":
            is_float = True
            self._pos += 1
            while self._pos < self._len and self._text[self._pos].isdigit():
                self._pos += 1
        if self._pos < self._len and self._text[self._pos] in "eE":
            is_float = True
            self._pos += 1
            if self._pos < self._len and self._text[self._pos] in "+-":
                self._pos += 1
            exp_start = self._pos
            while self._pos < self._len and self._text[self._pos].isdigit():
                self._pos += 1
            if self._pos == exp_start:
                raise _ExprParseError("Malformed float exponent")
        raw = self._text[start : self._pos]
        if is_float:
            return _Token(kind="FLOAT", value=float(raw))
        return _Token(kind="INT", value=int(raw))

    def _try_scan_temporal(self, start: int) -> _Token | None:
        end = start
        while end < self._len and (self._text[end].isdigit() or self._text[end] in "-:T.Z+"):
            end += 1
        if end < self._len and self._text[end] == " " and end + 2 < self._len and self._text[end + 1].isdigit():
            time_end = end + 1
            while time_end < self._len and (self._text[time_end].isdigit() or self._text[time_end] in ":.Z+-"):
                time_end += 1
            candidate = self._text[start:time_end]
            if _ISO_TIMESTAMP_RE.match(candidate):
                self._pos = time_end
                return _Token(kind="TIMESTAMP", value=candidate)
        candidate = self._text[start:end]
        if _ISO_TIMESTAMP_RE.match(candidate):
            self._pos = end
            return _Token(kind="TIMESTAMP", value=candidate)
        if _ISO_DATE_RE.match(candidate):
            self._pos = end
            return _Token(kind="DATE", value=candidate)
        return None

    def _scan_word(self) -> _Token:
        start = self._pos
        while self._pos < self._len and (self._text[self._pos].isalnum() or self._text[self._pos] == "_"):
            self._pos += 1
        word = self._text[start : self._pos]
        if word == "and":
            return _Token(kind="AND", value="and")
        if word == "or":
            return _Token(kind="OR", value="or")
        if word == "true":
            return _Token(kind="BOOL", value=True)
        if word == "false":
            return _Token(kind="BOOL", value=False)
        if word == "null":
            return _Token(kind="NULL", value=None)
        return _Token(kind="IDENT", value=word)


class _ExpressionParser:
    """Strict recursive-descent parser for PyArrow ``Expression`` AST nodes."""

    __slots__ = ("_pos", "_tokens")

    def __init__(self, tokens: Sequence[_Token]) -> None:
        self._tokens = tokens
        self._pos = 0

    def parse(self) -> Any:
        """Parse a full expression and ensure all tokens are consumed."""
        node = self._parse_or()
        if self._peek().kind != "EOF":
            msg = f"Unexpected trailing token {self._peek().value!r}"
            raise _ExprParseError(msg)
        return node

    def _peek(self, offset: int = 0) -> _Token:
        idx = self._pos + offset
        if idx >= len(self._tokens):
            return self._tokens[-1]
        return self._tokens[idx]

    def _advance(self) -> _Token:
        tok = self._tokens[self._pos]
        if self._pos < len(self._tokens) - 1:
            self._pos += 1
        return tok

    def _expect(self, kind: str) -> _Token:
        tok = self._peek()
        if tok.kind != kind:
            msg = f"Expected token {kind!r}, found {tok.kind!r}"
            raise _ExprParseError(msg)
        return self._advance()

    def _parse_or(self) -> Any:
        left = self._parse_and()
        while self._peek().kind == "OR":
            self._advance()
            right = self._parse_and()
            left = _BinNode(op="or", left=left, right=right)
        return left

    def _parse_and(self) -> Any:
        left = self._parse_comparison()
        while self._peek().kind == "AND":
            self._advance()
            right = self._parse_comparison()
            left = _BinNode(op="and", left=left, right=right)
        return left

    def _parse_comparison(self) -> Any:
        left = self._parse_primary()
        if self._peek().kind == "OP":
            op = str(self._advance().value)
            right = self._parse_primary()
            return _BinNode(op=op, left=left, right=right)
        return left

    def _parse_primary(self) -> Any:
        tok = self._peek()
        if tok.kind == "(":
            self._advance()
            inner = self._parse_or()
            self._expect(")")
            return inner
        if tok.kind == "IDENT":
            if self._peek(1).kind == "(":
                return self._parse_call()
            self._advance()
            return _ColNode(name=str(tok.value))
        if tok.kind in {"INT", "FLOAT", "STR", "BOOL", "DATE", "TIMESTAMP"}:
            self._advance()
            return _LitNode(value=tok.value, kind=tok.kind)
        if tok.kind == "NULL":
            self._advance()
            return _UnsupportedNode(identifiers=())
        msg = f"Unexpected token {tok.kind!r} ({tok.value!r})"
        raise _ExprParseError(msg)

    def _parse_call(self) -> Any:
        fn_name = str(self._expect("IDENT").value)
        if fn_name in {"invert", "not"}:
            self._expect("(")
            inner = self._parse_or()
            self._expect(")")
            return _NotNode(operand=inner)
        if fn_name == "is_valid":
            self._expect("(")
            arg = self._parse_or()
            self._expect(")")
            if isinstance(arg, _ColNode):
                return _NullCheckNode(column=arg.name, is_null=False)
            return _UnsupportedNode(identifiers=_collect_ast_identifiers(arg))
        if fn_name == "is_null":
            return self._parse_is_null_call()
        if fn_name == "is_in":
            return self._parse_is_in_call()
        identifiers = self._consume_balanced_call_identifiers()
        return _UnsupportedNode(identifiers=identifiers)

    def _parse_is_null_call(self) -> Any:
        self._expect("(")
        arg = self._parse_or()
        if self._peek().kind == ",":
            self._advance()
            if self._peek().kind != "{":
                raise _ExprParseError("Unsupported is_null options syntax")
            self._expect("{")
            if self._peek().kind != "IDENT" or str(self._advance().value) != "nan_is_null":
                raise _ExprParseError("Unsupported is_null option key")
            self._expect("=")
            val_tok = self._peek()
            if val_tok.kind != "BOOL" or val_tok.value is not False:
                raise _ExprParseError("Unsupported nan_is_null value in is_null options")
            self._advance()
            self._expect("}")
        self._expect(")")
        if isinstance(arg, _ColNode):
            return _NullCheckNode(column=arg.name, is_null=True)
        return _UnsupportedNode(identifiers=_collect_ast_identifiers(arg))

    def _parse_is_in_call(self) -> Any:
        self._expect("(")
        arg = self._parse_or()
        if not isinstance(arg, _ColNode) or self._peek().kind != ",":
            raise _ExprParseError("Unsupported is_in target argument")
        self._advance()
        if self._peek().kind != "{":
            raise _ExprParseError("Unsupported is_in options syntax")
        value_type, parsed_values, null_behavior = self._parse_is_in_options()
        self._expect(")")
        if not parsed_values:
            return _UnsupportedNode(identifiers=(arg.name,))
        return _InNode(
            column=arg.name,
            values=tuple(parsed_values),
            value_type=value_type,
            null_matching_behavior=null_behavior,
        )

    def _parse_is_in_options(self) -> tuple[str, list[Any], str]:
        self._expect("{")
        value_type: str | None = None
        values: list[Any] | None = None
        null_behavior = "MATCH"
        while self._peek().kind not in {"}", "EOF"}:
            key_tok = self._peek()
            if key_tok.kind != "IDENT":
                raise _ExprParseError("Malformed is_in options key")
            key = str(self._advance().value)
            if self._peek().kind != "=":
                raise _ExprParseError("Expected '=' in is_in options")
            self._advance()
            if key == "value_set":
                value_type, values = self._parse_value_set()
            elif key == "null_matching_behavior":
                if self._peek().kind != "IDENT":
                    raise _ExprParseError("Malformed null_matching_behavior option")
                behavior = str(self._advance().value)
                if behavior not in {"MATCH", "SKIP", "IGNORE", "EMIT_NULL"}:
                    raise _ExprParseError(f"Unsupported null_matching_behavior {behavior!r}")
                null_behavior = behavior
            else:
                raise _ExprParseError(f"Unsupported is_in option {key!r}")
            if self._peek().kind == ",":
                self._advance()
        if self._peek().kind != "}" or value_type is None or values is None:
            raise _ExprParseError("Incomplete or malformed is_in options block")
        self._advance()
        return value_type, values, null_behavior

    def _parse_value_set(self) -> tuple[str, list[Any]]:
        if self._peek().kind != "IDENT":
            raise _ExprParseError("Missing value_set type identifier")
        value_type = str(self._advance().value).lower()
        if value_type in _UNSAFE_IN_VALUE_SET_TYPES:
            msg = f"Unsafe string or binary is_in value_set type {value_type!r}"
            raise _ExprParseError(msg)
        if self._peek().kind != ":":
            raise _ExprParseError("Expected ':' after value_set type")
        self._advance()
        if self._peek().kind != "[":
            raise _ExprParseError("Expected '[' starting value_set array")
        self._advance()
        items: list[Any] = []
        while self._peek().kind not in {"]", "EOF"}:
            tok = self._peek()
            if tok.kind in {"INT", "FLOAT", "BOOL", "DATE", "TIMESTAMP"}:
                items.append(_LitNode(value=tok.value, kind=tok.kind))
                self._advance()
            else:
                msg = f"Unsupported value_set element token {tok.kind!r}"
                raise _ExprParseError(msg)
            if self._peek().kind == ",":
                self._advance()
        if self._peek().kind != "]":
            raise _ExprParseError("Unterminated value_set array")
        self._advance()
        return value_type, items

    def _consume_balanced_call_identifiers(self) -> tuple[str, ...]:
        self._expect("(")
        idents: list[str] = []
        self._consume_until_close_paren(idents)
        return tuple(idents)

    def _consume_until_close_paren(self, idents: list[str]) -> None:
        depth = 1
        while depth > 0 and self._peek().kind != "EOF":
            tok = self._advance()
            if tok.kind == "{":
                raise _ExprParseError("Unsupported FunctionOptions block in expression")
            if tok.kind == "(":
                depth += 1
            elif tok.kind == ")":
                depth -= 1
            elif tok.kind == "IDENT":
                idents.append(str(tok.value))
        if depth != 0:
            raise _ExprParseError("Unbalanced parentheses in call expression")


class RelationalPredicateTranslator:
    """Zero-dependency strict recursive-descent translator from ``pyarrow.compute.Expression`` to dialect SQL."""

    @staticmethod
    def resolve_dialect_spec(dialect: str) -> RelationalDialectSpec:
        """Return the ``RelationalDialectSpec`` for ``dialect`` or raise ``NotSupportedError``."""
        normalized = dialect.strip().lower()
        spec = RELATIONAL_DIALECT_SPECS.get(normalized)
        if spec is None:
            msg = f"Unsupported relational pushdown dialect {dialect!r}"
            raise NotSupportedError(msg)
        return spec

    @staticmethod
    def quote_qualified_table(table_name: str, dialect: str) -> str:
        """Validate every identifier segment of ``table_name`` and quote it for ``dialect``."""
        spec = RelationalPredicateTranslator.resolve_dialect_spec(dialect)
        cleaned = table_name.strip()
        if not cleaned or "\x00" in cleaned:
            msg = "Relational source table name must not be empty or contain NUL bytes"
            raise ImproperConfigurationError(msg)
        parts = _split_qualified_table_segments(cleaned)
        quoted_parts: list[str] = []
        for part in parts:
            validate_identifier(part)
            quoted_parts.append(_quote_single_column(part, spec.quote_dialect))
        return ".".join(quoted_parts)

    @staticmethod
    def translate(
        filter_expr: Any,
        *,
        schema: Any,
        dialect: str,
    ) -> TranslatedFilter:
        """Translate ``filter_expr`` into dialect-parameterized SQL with fail-closed residual handling."""
        spec = RelationalPredicateTranslator.resolve_dialect_spec(dialect)
        empty_params: tuple[Any, ...] | dict[str, Any] = {} if spec.uses_named_params else ()
        if filter_expr is None:
            return TranslatedFilter(where_sql="", params=empty_params)

        schema_names = tuple(str(name) for name in schema.names)
        schema_set = frozenset(schema_names)
        expr_text = str(filter_expr).strip()
        if not expr_text:
            return TranslatedFilter(
                where_sql="",
                params=empty_params,
                residual_filter=filter_expr,
                residual_columns=schema_names,
            )

        try:
            tokens = _ExpressionLexer(expr_text).tokenize()
            root = _ExpressionParser(tokens).parse()
        except _ExprParseError:
            return TranslatedFilter(
                where_sql="",
                params=empty_params,
                residual_filter=filter_expr,
                residual_columns=schema_names,
            )

        conjuncts = _flatten_and_conjuncts(root)
        pushed_clauses: list[str] = []
        param_values: list[Any] = []
        has_residual = False

        for conjunct in conjuncts:
            trial_params: list[Any] = []
            clause = RelationalPredicateTranslator._emit_node(
                conjunct,
                schema=schema,
                schema_set=schema_set,
                spec=spec,
                param_offset=len(param_values),
                out_params=trial_params,
            )
            if clause is None:
                has_residual = True
            else:
                pushed_clauses.append(clause)
                param_values.extend(trial_params)

        where_sql = " AND ".join(pushed_clauses)
        params: tuple[Any, ...] | dict[str, Any] = (
            {f"p{idx}": val for idx, val in enumerate(param_values)} if spec.uses_named_params else tuple(param_values)
        )
        if not has_residual:
            if _verify_reconstructed_expression(root, filter_expr, schema=schema):
                return TranslatedFilter(where_sql=where_sql, params=params)
            return TranslatedFilter(
                where_sql="",
                params=empty_params,
                residual_filter=filter_expr,
                residual_columns=schema_names,
            )

        all_idents = _collect_ast_identifiers(root)
        residual_cols = tuple(dict.fromkeys(col for col in all_idents if col in schema_set))
        if not residual_cols:
            residual_cols = schema_names
        return TranslatedFilter(
            where_sql=where_sql,
            params=params,
            residual_filter=filter_expr,
            residual_columns=residual_cols,
        )

    @staticmethod
    def _emit_node(
        node: Any,
        *,
        schema: Any,
        schema_set: frozenset[str],
        spec: RelationalDialectSpec,
        param_offset: int,
        out_params: list[Any],
    ) -> str | None:
        if isinstance(node, _BinNode):
            if node.op in {"and", "or"}:
                left_params: list[Any] = []
                left_sql = RelationalPredicateTranslator._emit_node(
                    node.left,
                    schema=schema,
                    schema_set=schema_set,
                    spec=spec,
                    param_offset=param_offset,
                    out_params=left_params,
                )
                if left_sql is None:
                    return None
                right_params: list[Any] = []
                right_sql = RelationalPredicateTranslator._emit_node(
                    node.right,
                    schema=schema,
                    schema_set=schema_set,
                    spec=spec,
                    param_offset=param_offset + len(left_params),
                    out_params=right_params,
                )
                if right_sql is None:
                    return None
                out_params.extend(left_params)
                out_params.extend(right_params)
                keyword = "AND" if node.op == "and" else "OR"
                return f"({left_sql} {keyword} {right_sql})"

            if node.op in _COMPARISON_SQL:
                return RelationalPredicateTranslator._emit_comparison(
                    node,
                    schema=schema,
                    schema_set=schema_set,
                    spec=spec,
                    param_offset=param_offset,
                    out_params=out_params,
                )
            return None

        if isinstance(node, _NotNode):
            return RelationalPredicateTranslator._emit_not(
                node.operand,
                schema=schema,
                schema_set=schema_set,
                spec=spec,
                param_offset=param_offset,
                out_params=out_params,
            )

        if isinstance(node, _NullCheckNode):
            if node.column not in schema_set:
                return None
            quoted = _quote_single_column(node.column, spec.quote_dialect)
            return f"{quoted} IS NULL" if node.is_null else f"{quoted} IS NOT NULL"

        if isinstance(node, _InNode):
            return RelationalPredicateTranslator._emit_in(
                node,
                negated=False,
                schema=schema,
                schema_set=schema_set,
                spec=spec,
                param_offset=param_offset,
                out_params=out_params,
            )

        if isinstance(node, _ColNode):
            if node.name in schema_set:
                field = schema.field(node.name)
                pa = ensure_module("pyarrow", package="pyarrow")
                if pa.types.is_boolean(field.type):
                    quoted = _quote_single_column(node.name, spec.quote_dialect)
                    placeholder = spec.format_placeholder(param_offset)
                    out_params.append(True)
                    return f"{quoted} = {placeholder}"
            return None

        if isinstance(node, _LitNode) and node.kind == "BOOL":
            if "true" in schema_set or "false" in schema_set:
                return None
            return "1 = 1" if node.value is True else "1 = 0"

        return None

    @staticmethod
    def _emit_comparison(
        node: _BinNode,
        *,
        schema: Any,
        schema_set: frozenset[str],
        spec: RelationalDialectSpec,
        param_offset: int,
        out_params: list[Any],
    ) -> str | None:
        if isinstance(node.left, _ColNode) and isinstance(node.right, _LitNode):
            col_name = node.left.name
            lit = node.right
            op = node.op
        elif isinstance(node.left, _LitNode) and isinstance(node.right, _ColNode):
            col_name = node.right.name
            lit = node.left
            op = _COMPARISON_FLIP[node.op]
        else:
            return None

        if col_name not in schema_set:
            return None
        coerced = _coerce_literal_for_field(lit, schema.field(col_name))
        if coerced is _END_OF_STREAM:
            return None
        quoted = _quote_single_column(col_name, spec.quote_dialect)
        placeholder = spec.format_placeholder(param_offset)
        out_params.append(coerced)
        return f"{quoted} {_COMPARISON_SQL[op]} {placeholder}"

    @staticmethod
    def _emit_not(
        operand: Any,
        *,
        schema: Any,
        schema_set: frozenset[str],
        spec: RelationalDialectSpec,
        param_offset: int,
        out_params: list[Any],
    ) -> str | None:
        if isinstance(operand, _InNode):
            if operand.null_matching_behavior != "EMIT_NULL":
                return None
            return RelationalPredicateTranslator._emit_in(
                operand,
                negated=True,
                schema=schema,
                schema_set=schema_set,
                spec=spec,
                param_offset=param_offset,
                out_params=out_params,
            )
        if _contains_non_emit_null_in(operand):
            return None
        if isinstance(operand, _NullCheckNode):
            if operand.column not in schema_set:
                return None
            quoted = _quote_single_column(operand.column, spec.quote_dialect)
            return f"{quoted} IS NOT NULL" if operand.is_null else f"{quoted} IS NULL"
        inner_params: list[Any] = []
        inner_sql = RelationalPredicateTranslator._emit_node(
            operand,
            schema=schema,
            schema_set=schema_set,
            spec=spec,
            param_offset=param_offset,
            out_params=inner_params,
        )
        if inner_sql is None:
            return None
        out_params.extend(inner_params)
        return f"NOT ({inner_sql})"

    @staticmethod
    def _emit_in(
        node: _InNode,
        *,
        negated: bool,
        schema: Any,
        schema_set: frozenset[str],
        spec: RelationalDialectSpec,
        param_offset: int,
        out_params: list[Any],
    ) -> str | None:
        if node.column not in schema_set or not node.values:
            return None
        field = schema.field(node.column)
        coerced_values: list[Any] = []
        for raw_lit in node.values:
            if not isinstance(raw_lit, _LitNode):
                return None
            coerced = _coerce_literal_for_field(raw_lit, field)
            if coerced is _END_OF_STREAM:
                return None
            coerced_values.append(coerced)
        quoted = _quote_single_column(node.column, spec.quote_dialect)
        placeholders = [spec.format_placeholder(param_offset + idx) for idx in range(len(coerced_values))]
        out_params.extend(coerced_values)
        op_sql = "NOT IN" if negated else "IN"
        return f"{quoted} {op_sql} ({', '.join(placeholders)})"


class _ExecutionScope:
    """Per-invocation event-loop binding and cooperative cancellation scope for async bridging."""

    __slots__ = ("cancel_event", "futures", "lock", "loop", "thread_id")

    def __init__(self, loop: asyncio.AbstractEventLoop, thread_id: int) -> None:
        self.loop = loop
        self.thread_id = thread_id
        self.cancel_event = threading.Event()
        self.lock = threading.Lock()
        self.futures: set[concurrent.futures.Future[Any]] = set()

    def track_future(self, future: concurrent.futures.Future[Any]) -> None:
        """Register an in-flight coroutine future for immediate cancellation on scope abort."""
        with self.lock:
            if self.cancel_event.is_set():
                future.cancel()
            else:
                self.futures.add(future)

    def untrack_future(self, future: concurrent.futures.Future[Any]) -> None:
        """Remove a completed future from the active cancellation set."""
        with self.lock:
            self.futures.discard(future)

    def cancel(self) -> None:
        """Mark the scope cancelled and cancel all in-flight futures."""
        self.cancel_event.set()
        with self.lock:
            pending = list(self.futures)
        for fut in pending:
            fut.cancel()


class AsyncDriverStreamBridge:
    """Deadlock-free bridge executing ``AsyncDatabaseDriver`` queries from DataFusion scanner threads."""

    __slots__ = (
        "_bg_loop",
        "_bg_thread",
        "_driver",
        "_lock",
        "_owner_loop",
        "_owner_thread_id",
    )

    def __init__(self, driver: Any) -> None:
        self._driver = driver
        self._lock = threading.Lock()
        self._owner_loop = _current_running_loop()
        self._owner_thread_id = threading.get_ident() if self._owner_loop is not None else None
        self._bg_loop: asyncio.AbstractEventLoop | None = None
        self._bg_thread: threading.Thread | None = None

    @staticmethod
    def create_execution_scope(loop: asyncio.AbstractEventLoop, thread_id: int) -> _ExecutionScope:
        """Create an isolated per-invocation loop and cancellation scope."""
        return _ExecutionScope(loop, thread_id)

    @staticmethod
    def current_scope() -> _ExecutionScope | None:
        """Return the active per-thread execution scope, if bound."""
        scope: Any = getattr(_THREAD_EXECUTION_SCOPE, "current", None)
        return scope if isinstance(scope, _ExecutionScope) else None

    @staticmethod
    @contextlib.contextmanager
    def use_execution_scope(scope: _ExecutionScope) -> Generator[None]:
        """Bind ``scope`` to the current worker thread for the duration of a single execution."""
        prev = getattr(_THREAD_EXECUTION_SCOPE, "current", None)
        _THREAD_EXECUTION_SCOPE.current = scope
        try:
            yield
        finally:
            _THREAD_EXECUTION_SCOPE.current = prev

    def assert_not_same_loop_thread(self) -> None:
        """Raise ``ImproperConfigurationError`` if invoked synchronously on a running event-loop thread."""
        running = _current_running_loop()
        if running is not None:
            msg = (
                "Cannot execute synchronous DataFusionEngine.execute_arrow() against an AsyncDatabaseDriver "
                "on a running asyncio event-loop thread; await engine.aexecute_arrow(...) instead."
            )
            raise ImproperConfigurationError(msg)

    def run_coro(self, coro: Any, *, execution_scope: _ExecutionScope | None = None) -> Any:
        """Submit ``coro`` to the bound external loop or isolated background loop and wait for its result."""
        self.assert_not_same_loop_thread()
        scope = execution_scope if execution_scope is not None else self.current_scope()
        loop = self._resolve_target_loop(scope)
        if not loop.is_running() or loop.is_closed():
            if hasattr(coro, "close"):
                coro.close()
            msg = "Target asyncio event loop is not running"
            raise RuntimeError(msg)
        future = asyncio.run_coroutine_threadsafe(coro, loop)
        if scope is not None:
            scope.track_future(future)
        try:
            return future.result()
        finally:
            if scope is not None:
                scope.untrack_future(future)

    def iter_batches(
        self,
        sql: str,
        params: Any,
        *,
        batch_size: int,
        execution_scope: _ExecutionScope | None = None,
    ) -> Iterator[Any]:
        """Lazily pull Arrow batches from ``self._driver`` and close the remote async stream on exit."""
        self.assert_not_same_loop_thread()
        scope = execution_scope if execution_scope is not None else self.current_scope()
        if scope is not None and scope.cancel_event.is_set():
            return
        loop = self._resolve_target_loop(scope)
        stream_fn = getattr(self._driver, "stream_arrow_batches", None)
        if callable(stream_fn):
            raw_stream = stream_fn(sql, params, batch_size=batch_size)
            if inspect.isawaitable(raw_stream):
                try:
                    aiter_obj: Any = self._submit_coro(lambda: _await_value(raw_stream), loop, scope)
                except concurrent.futures.CancelledError:
                    if scope is not None and scope.cancel_event.is_set():
                        return
                    raise
                except BaseException:
                    close_coro = getattr(raw_stream, "close", None)
                    if callable(close_coro):
                        with contextlib.suppress(RuntimeError):
                            close_coro()
                    raise
            else:
                aiter_obj = raw_stream
            if hasattr(aiter_obj, "__aiter__"):
                aiter_obj = aiter(aiter_obj)
            active_error = False
            try:
                while True:
                    if scope is not None and scope.cancel_event.is_set():
                        break
                    try:
                        item = self._submit_coro(lambda: _anext_or_sentinel(aiter_obj), loop, scope)
                    except concurrent.futures.CancelledError:
                        if scope is not None and scope.cancel_event.is_set():
                            break
                        raise
                    if item is _END_OF_STREAM:
                        break
                    yield item
            except BaseException as exc:
                active_error = not isinstance(exc, GeneratorExit)
                raise
            finally:
                aclose_fn: Any = getattr(aiter_obj, "aclose", None)
                if callable(aclose_fn) and loop.is_running() and not loop.is_closed():
                    close_future: concurrent.futures.Future[Any] | None = None
                    try:
                        close_future = asyncio.run_coroutine_threadsafe(_await_value(aclose_fn()), loop)
                        close_future.result(timeout=5.0)
                    except Exception:
                        if close_future is not None and not close_future.done():
                            close_future.cancel()
                        if not active_error:
                            with contextlib.suppress(
                                RuntimeError,
                                TimeoutError,
                                concurrent.futures.CancelledError,
                            ):
                                raise
            return

        select_arrow_fn: Any = getattr(self._driver, "select_to_arrow", None)
        if callable(select_arrow_fn):
            try:
                cursor = self._submit_coro(lambda: _await_value(select_arrow_fn(sql, params)), loop, scope)
            except concurrent.futures.CancelledError:
                if scope is not None and scope.cancel_event.is_set():
                    return
                raise
            try:
                yield from _iter_batches_from_arrow_object(cursor, batch_size=batch_size)
            finally:
                _close_resource(cursor)
            return

        msg = (
            f"Async relational driver {type(self._driver)!r} does not implement stream_arrow_batches or select_to_arrow"
        )
        raise ImproperConfigurationError(msg)

    def close(self) -> None:
        """Stop any internally owned background event loop thread."""
        with self._lock:
            bg_loop = self._bg_loop
            bg_thread = self._bg_thread
            self._bg_loop = None
            self._bg_thread = None
        if bg_loop is not None and bg_loop.is_running():
            bg_loop.call_soon_threadsafe(bg_loop.stop)
        if bg_thread is not None and bg_thread.is_alive():
            bg_thread.join(timeout=2.0)
        if bg_loop is not None and not bg_loop.is_closed():
            with contextlib.suppress(RuntimeError):
                bg_loop.close()

    @staticmethod
    def _submit_coro(
        coro_factory: Any,
        loop: asyncio.AbstractEventLoop,
        scope: _ExecutionScope | None,
    ) -> Any:
        if scope is not None and scope.cancel_event.is_set():
            raise concurrent.futures.CancelledError
        if not loop.is_running() or loop.is_closed():
            msg = "Target asyncio event loop is not running"
            raise RuntimeError(msg)
        future = asyncio.run_coroutine_threadsafe(coro_factory(), loop)
        if scope is not None:
            scope.track_future(future)
        try:
            return future.result()
        finally:
            if scope is not None:
                scope.untrack_future(future)

    def _resolve_target_loop(self, scope: _ExecutionScope | None) -> asyncio.AbstractEventLoop:
        current_tid = threading.get_ident()
        if scope is not None:
            if not scope.loop.is_running() or scope.loop.is_closed():
                msg = "Bound asyncio event loop is not running"
                raise RuntimeError(msg)
            if scope.thread_id != current_tid:
                return scope.loop
        with self._lock:
            if (
                self._owner_loop is not None
                and self._owner_loop.is_running()
                and not self._owner_loop.is_closed()
                and self._owner_thread_id != current_tid
            ):
                return self._owner_loop
            if self._bg_loop is not None and self._bg_loop.is_running() and not self._bg_loop.is_closed():
                return self._bg_loop
            ready = threading.Event()
            created_loop: list[asyncio.AbstractEventLoop] = []

            def _loop_runner() -> None:
                loop = asyncio.new_event_loop()
                asyncio.set_event_loop(loop)
                created_loop.append(loop)
                ready.set()
                loop.run_forever()

            thread = threading.Thread(target=_loop_runner, name="vtb-df-async-bridge", daemon=True)
            thread.start()
            ready.wait()
            self._bg_loop = created_loop[0]
            self._bg_thread = thread
            return self._bg_loop


class _LazyDatasetScanner:
    """Lazy PyArrow-compatible scanner streaming batches one-by-one for early ``LIMIT`` stop."""

    __slots__ = ("_columns", "_drop_columns", "_projected_schema", "_reader", "_residual_filter")

    def __init__(
        self,
        reader: Any,
        *,
        projected_schema: Any,
        residual_filter: Any | None = None,
        columns: Sequence[str] | None = None,
        drop_columns: bool = False,
    ) -> None:
        self._reader = reader
        self._projected_schema = projected_schema
        self._residual_filter = residual_filter
        self._columns = list(columns) if columns is not None else None
        self._drop_columns = drop_columns

    @property
    def projected_schema(self) -> Any:
        """Return the output Arrow schema produced by this scanner."""
        return self._projected_schema

    def to_batches(self) -> Iterator[Any]:
        """Yield Arrow ``RecordBatch``es lazily and close the underlying reader on early termination."""
        pa = ensure_module("pyarrow", package="pyarrow")
        ds = ensure_module("pyarrow.dataset", package="pyarrow")
        try:
            for batch in self._reader:
                if self._residual_filter is not None:
                    filter_cols = list(batch.schema.names) if self._drop_columns else self._columns
                    batch_reader = pa.RecordBatchReader.from_batches(batch.schema, [batch])
                    batch_scanner = ds.Scanner.from_batches(
                        batch_reader,
                        columns=filter_cols,
                        filter=self._residual_filter,
                        batch_readahead=0,
                        fragment_readahead=0,
                        use_threads=False,
                    )
                    for filtered in batch_scanner.to_batches():
                        if filtered.num_rows > 0:
                            yield filtered.select([]) if self._drop_columns else filtered
                elif self._drop_columns:
                    yield batch.select([])
                else:
                    yield batch
        finally:
            self._reader.close()

    def to_reader(self) -> Any:
        """Wrap ``to_batches()`` in a ``pyarrow.RecordBatchReader``."""
        pa = ensure_module("pyarrow", package="pyarrow")
        return pa.RecordBatchReader.from_batches(self._projected_schema, self.to_batches())

    def to_table(self) -> Any:
        """Materialize all scanned batches into a ``pyarrow.Table``."""
        return self.to_reader().read_all()

    def count_rows(self) -> int:
        """Count matching rows across streamed batches."""
        return sum(int(batch.num_rows) for batch in self.to_batches())


class _RelationalFragment:
    """Plain Python fragment returned by ``RelationalTableDataset.get_fragments``."""

    __slots__ = ("_dataset", "_filter")

    def __init__(self, dataset: "RelationalTableDataset", *, filter_expr: Any = None) -> None:
        self._dataset = dataset
        self._filter = filter_expr

    @property
    def physical_schema(self) -> Any:
        """Return the relational table Arrow schema."""
        return self._dataset.schema

    def scanner(
        self,
        schema: Any = None,
        *,
        columns: Sequence[str] | None = None,
        filter: Any = None,
        batch_size: int | None = None,
        **kwargs: Any,
    ) -> _LazyDatasetScanner:
        """Construct a lazy relational scanner for DataFusion ``DatasetExec``."""
        _ = (schema, kwargs)
        effective_filter = filter if filter is not None else self._filter
        return self._dataset.scanner(columns=columns, filter=effective_filter, batch_size=batch_size)


class RelationalTableDataset(_DatasetBase):
    """Pushdown ``pyarrow.dataset.Dataset`` wrapper executing parameterized SQL over Arrow C Streams."""

    def __init__(
        self,
        driver: Any,
        *,
        table_name: str,
        dialect: str,
        schema: Any,
        batch_size: int = 8192,
        async_bridge: AsyncDriverStreamBridge | None = None,
    ) -> None:
        pa = ensure_module("pyarrow", package="pyarrow")
        ensure_module("pyarrow.dataset", package="pyarrow")
        self._driver = driver
        self._table_name = table_name
        self._dialect = dialect.strip().lower()
        self._spec = RelationalPredicateTranslator.resolve_dialect_spec(self._dialect)
        self._quoted_table = RelationalPredicateTranslator.quote_qualified_table(table_name, self._dialect)
        self._schema = _coerce_arrow_schema(schema, pa)
        self._batch_size = max(1, int(batch_size))
        self._is_async = is_async_driver(driver)
        self._async_bridge = (
            async_bridge if async_bridge is not None else (AsyncDriverStreamBridge(driver) if self._is_async else None)
        )

    @property
    def schema(self) -> Any:
        """Return the Arrow schema of the remote relational table."""
        return self._schema

    @property
    def dialect(self) -> str:
        """Return the normalized SQL dialect of the remote relational table."""
        return self._dialect

    @property
    def table_name(self) -> str:
        """Return the configured source table name."""
        return self._table_name

    @property
    def is_async_driver(self) -> bool:
        """Return True when backed by an ``AsyncDatabaseDriver``."""
        return self._is_async

    @property
    def async_bridge(self) -> AsyncDriverStreamBridge | None:
        """Return the async loop bridge when backed by an async driver."""
        return self._async_bridge

    def get_fragments(self, filter: Any = None) -> list[_RelationalFragment]:
        """Return a single plain-Python fragment capturing the pushed filter expression."""
        return [_RelationalFragment(self, filter_expr=filter)]

    def scanner(
        self,
        *args: Any,
        columns: Sequence[str] | None = None,
        filter: Any = None,
        batch_size: int | None = None,
        **kwargs: Any,
    ) -> _LazyDatasetScanner:
        """Build a lazy relational query plan without executing remote SQL at planning time."""
        _ = (args, kwargs)
        pa = ensure_module("pyarrow", package="pyarrow")
        translated = RelationalPredicateTranslator.translate(filter, schema=self._schema, dialect=self._dialect)
        schema_names = set(self._schema.names)

        if columns is None:
            requested_cols: list[str] = list(self._schema.names)
        else:
            requested_cols = list(columns)
            for col in requested_cols:
                if col not in schema_names:
                    msg = f"Unknown projected column {col!r} for relational table {self._table_name!r}"
                    raise ImproperConfigurationError(msg)

        drop_columns = requested_cols == []
        projected_schema = pa.schema([self._schema.field(col) for col in requested_cols])

        if drop_columns and translated.residual_filter is None:
            select_list = "1"
            sql_schema = pa.schema([pa.field("_vtb_row_marker", pa.int64())])
        else:
            sql_cols = list(requested_cols)
            if translated.residual_filter is not None:
                for col in translated.residual_columns:
                    if col in schema_names and col not in sql_cols:
                        sql_cols.append(col)
            if not sql_cols and self._schema.names:
                sql_cols = [self._schema.names[0]]
            select_list = ", ".join(_quote_single_column(col, self._spec.quote_dialect) for col in sql_cols)
            sql_schema = pa.schema([self._schema.field(col) for col in sql_cols])

        sql = f"SELECT {select_list} FROM {self._quoted_table}"
        if translated.where_sql:
            sql = f"{sql} WHERE {translated.where_sql}"

        effective_batch_size = max(1, int(batch_size)) if batch_size is not None else self._batch_size
        params = translated.params
        captured_scope = self._async_bridge.current_scope() if self._async_bridge is not None else None

        def _lazy_gen() -> Iterator[Any]:
            raw_iter: Iterator[Any] | None = None
            try:
                if self._async_bridge is not None:
                    raw_iter = self._async_bridge.iter_batches(
                        sql,
                        params,
                        batch_size=effective_batch_size,
                        execution_scope=captured_scope,
                    )
                else:
                    raw_iter = _iter_sync_driver_batches(
                        self._driver,
                        sql,
                        params,
                        batch_size=effective_batch_size,
                    )
                for item in raw_iter:
                    try:
                        for batch in _iter_batches_from_arrow_object(
                            item, batch_size=effective_batch_size, schema=sql_schema
                        ):
                            yield _align_batch_to_schema(batch, sql_schema, pa)
                    finally:
                        if isinstance(item, ArrowCursor):
                            _close_resource(item)
            finally:
                if raw_iter is not None:
                    close_iter = getattr(raw_iter, "close", None)
                    if callable(close_iter):
                        close_iter()

        reader = pa.RecordBatchReader.from_batches(sql_schema, _lazy_gen())
        return _LazyDatasetScanner(
            reader,
            projected_schema=projected_schema,
            residual_filter=translated.residual_filter,
            columns=requested_cols,
            drop_columns=drop_columns,
        )


class _LakeFragment:
    """Plain Python fragment returned by ``LakeTableDataset.get_fragments``."""

    __slots__ = ("_dataset", "_filter")

    def __init__(self, dataset: "LakeTableDataset", *, filter_expr: Any = None) -> None:
        self._dataset = dataset
        self._filter = filter_expr

    @property
    def physical_schema(self) -> Any:
        """Return the lake table Arrow schema."""
        return self._dataset.schema

    def scanner(
        self,
        schema: Any = None,
        *,
        columns: Sequence[str] | None = None,
        filter: Any = None,
        batch_size: int | None = None,
        **kwargs: Any,
    ) -> _LazyDatasetScanner:
        """Construct a lazy lakehouse scan for DataFusion ``DatasetExec``."""
        _ = (schema, kwargs)
        effective_filter = filter if filter is not None else self._filter
        return self._dataset.scanner(columns=columns, filter=effective_filter, batch_size=batch_size)


class LakeTableDataset(_DatasetBase):
    """Lazy ``pyarrow.dataset.Dataset`` wrapper exposing ``vertebra.db.lake`` tables to DataFusion."""

    def __init__(
        self,
        lake_table: Any,
        *,
        snapshot_id: int | None = None,
        batch_size: int = 8192,
    ) -> None:
        pa = ensure_module("pyarrow", package="pyarrow")
        ensure_module("pyarrow.dataset", package="pyarrow")
        self._lake_table = lake_table
        self._snapshot_id = snapshot_id
        self._batch_size = max(1, int(batch_size))
        self._schema = _extract_lake_schema(lake_table, pa)

    @property
    def schema(self) -> Any:
        """Return the Arrow schema of the registered lakehouse table."""
        return self._schema

    @property
    def snapshot_id(self) -> int | None:
        """Return the configured snapshot identifier for time-travel reads, if any."""
        return self._snapshot_id

    def get_fragments(self, filter: Any = None) -> list[_LakeFragment]:
        """Return a single plain-Python fragment for DataFusion ``DatasetExec``."""
        return [_LakeFragment(self, filter_expr=filter)]

    def scanner(
        self,
        *args: Any,
        columns: Sequence[str] | None = None,
        filter: Any = None,
        batch_size: int | None = None,
        **kwargs: Any,
    ) -> _LazyDatasetScanner:
        """Construct a lazy lakehouse scanner deferring scan execution until batch iteration."""
        _ = (args, kwargs)
        pa = ensure_module("pyarrow", package="pyarrow")
        schema_names = set(self._schema.names)
        if columns is None:
            requested_cols = list(self._schema.names)
        else:
            requested_cols = list(columns)
            for col in requested_cols:
                if col not in schema_names:
                    msg = f"Unknown projected column {col!r} for lakehouse table"
                    raise ImproperConfigurationError(msg)

        drop_columns = requested_cols == []
        projected_schema = pa.schema([self._schema.field(col) for col in requested_cols])
        scan_cols = (
            list(self._schema.names)
            if filter is not None
            else (requested_cols or ([self._schema.names[0]] if self._schema.names else []))
        )
        scan_schema = pa.schema([self._schema.field(col) for col in scan_cols])
        effective_batch_size = max(1, int(batch_size)) if batch_size is not None else self._batch_size

        def _lazy_gen() -> Iterator[Any]:
            scan_handle: Any = None
            raw_iter: Iterator[Any] | None = None
            try:
                scan_handle = _open_lake_scan(
                    self._lake_table,
                    columns=scan_cols,
                    snapshot_id=self._snapshot_id,
                    batch_size=effective_batch_size,
                )
                raw_iter = _iter_batches_from_arrow_object(
                    scan_handle,
                    batch_size=effective_batch_size,
                    schema=scan_schema,
                )
                for batch in raw_iter:
                    yield _align_batch_to_schema(batch, scan_schema, pa)
            finally:
                if raw_iter is not None:
                    close_iter = getattr(raw_iter, "close", None)
                    if callable(close_iter):
                        close_iter()
                if scan_handle is not None:
                    _close_resource(scan_handle)

        reader = pa.RecordBatchReader.from_batches(scan_schema, _lazy_gen())
        return _LazyDatasetScanner(
            reader,
            projected_schema=projected_schema,
            residual_filter=filter,
            columns=requested_cols,
            drop_columns=drop_columns,
        )


def is_async_driver(driver: Any) -> bool:
    """Return True when ``driver`` exposes asynchronous database execution methods."""
    if isinstance(driver, AsyncDatabaseDriver):
        return True
    if isinstance(driver, SyncDatabaseDriver):
        return False
    stream_fn = getattr(driver, "stream_arrow_batches", None)
    if _is_async_callable(stream_fn) or _has_async_iterable_return_annotation(stream_fn):
        return True
    for attr in ("select_to_arrow", "execute_with_description", "connect", "close"):
        if _is_async_callable(getattr(driver, attr, None)):
            return True
    return False


def introspect_relational_schema_sync(
    driver: Any,
    *,
    table_name: str,
    dialect: str,
    async_bridge: AsyncDriverStreamBridge | None = None,
) -> Any:
    """Introspect the Arrow schema of ``table_name`` via ``SELECT * FROM <table> WHERE 1 = 0``."""
    pa = ensure_module("pyarrow", package="pyarrow")
    quoted = RelationalPredicateTranslator.quote_qualified_table(table_name, dialect)
    sql = f"SELECT * FROM {quoted} WHERE 1 = 0"
    if async_bridge is not None:
        return async_bridge.run_coro(introspect_relational_schema_async(driver, table_name=table_name, dialect=dialect))
    select_arrow_fn = getattr(driver, "select_to_arrow", None)
    if callable(select_arrow_fn):
        cursor = select_arrow_fn(sql, None)
        try:
            return _schema_from_arrow_result(cursor, pa)
        finally:
            _close_resource(cursor)
    exec_desc_fn: Any = getattr(driver, "execute_with_description", None)
    if callable(exec_desc_fn):
        desc_result: Any = exec_desc_fn(sql, None)
        _rows, cols = desc_result
        return pa.schema([pa.field(str(col), pa.string()) for col in cols])
    msg = f"Driver {type(driver)!r} cannot introspect schema for relational table {table_name!r}"
    raise ImproperConfigurationError(msg)


async def introspect_relational_schema_async(
    driver: Any,
    *,
    table_name: str,
    dialect: str,
) -> Any:
    """Asynchronously introspect the Arrow schema of ``table_name`` via ``SELECT * FROM <table> WHERE 1 = 0``."""
    pa = ensure_module("pyarrow", package="pyarrow")
    quoted = RelationalPredicateTranslator.quote_qualified_table(table_name, dialect)
    sql = f"SELECT * FROM {quoted} WHERE 1 = 0"
    select_arrow_fn: Any = getattr(driver, "select_to_arrow", None)
    if callable(select_arrow_fn):
        cursor = await _await_value(select_arrow_fn(sql, None))
        try:
            return _schema_from_arrow_result(cursor, pa)
        finally:
            _close_resource(cursor)
    exec_desc_fn: Any = getattr(driver, "execute_with_description", None)
    if callable(exec_desc_fn):
        desc_result: Any = await _await_value(exec_desc_fn(sql, None))
        _rows, cols = desc_result
        return pa.schema([pa.field(str(col), pa.string()) for col in cols])
    msg = f"Async driver {type(driver)!r} cannot introspect schema for relational table {table_name!r}"
    raise ImproperConfigurationError(msg)


def _current_running_loop() -> asyncio.AbstractEventLoop | None:
    try:
        return asyncio.get_running_loop()
    except RuntimeError:
        return None


async def _await_value(awaitable: Any) -> Any:
    return await awaitable


async def _anext_or_sentinel(aiter_obj: Any) -> Any:
    try:
        return await aiter_obj.__anext__()
    except StopAsyncIteration:
        return _END_OF_STREAM


def _flatten_and_conjuncts(node: Any) -> list[Any]:
    if isinstance(node, _BinNode) and node.op == "and":
        return [*_flatten_and_conjuncts(node.left), *_flatten_and_conjuncts(node.right)]
    return [node]


def _collect_ast_identifiers(node: Any) -> tuple[str, ...]:
    found: list[str] = []
    if isinstance(node, _ColNode):
        found.append(node.name)
    elif isinstance(node, _BinNode):
        found.extend(_collect_ast_identifiers(node.left))
        found.extend(_collect_ast_identifiers(node.right))
    elif isinstance(node, _NotNode):
        found.extend(_collect_ast_identifiers(node.operand))
    elif isinstance(node, (_NullCheckNode, _InNode)):
        found.append(node.column)
    elif isinstance(node, _UnsupportedNode):
        found.extend(node.identifiers)
    return tuple(dict.fromkeys(found))


def _coerce_literal_for_field(lit: _LitNode, field: Any) -> Any:
    pa = ensure_module("pyarrow", package="pyarrow")
    ftype = field.type
    if lit.kind == "BOOL":
        return bool(lit.value) if pa.types.is_boolean(ftype) else _END_OF_STREAM
    if lit.kind == "STR":
        if pa.types.is_string(ftype) or pa.types.is_large_string(ftype) or pa.types.is_string_view(ftype):
            return str(lit.value)
        return _END_OF_STREAM
    if lit.kind == "INT":
        int_val = int(lit.value)
        if pa.types.is_integer(ftype):
            return int_val
        if pa.types.is_floating(ftype):
            if abs(int_val) > (1 << 53):
                return _END_OF_STREAM
            return float(int_val)
        return _END_OF_STREAM
    if lit.kind == "FLOAT":
        if pa.types.is_floating(ftype):
            return float(lit.value)
        return _END_OF_STREAM
    if lit.kind == "DATE":
        if pa.types.is_date(ftype):
            try:
                return datetime.date.fromisoformat(str(lit.value))
            except ValueError:
                return _END_OF_STREAM
        return _END_OF_STREAM
    if lit.kind == "TIMESTAMP":
        if pa.types.is_timestamp(ftype):
            if ftype.unit == "ns":
                return _END_OF_STREAM
            raw_str = str(lit.value)
            frac_match = _TIMESTAMP_FRAC_RE.search(raw_str)
            if frac_match is not None and len(frac_match.group(1)) > 6:
                return _END_OF_STREAM
            raw = raw_str.replace("Z", "+00:00")
            try:
                return datetime.datetime.fromisoformat(raw)
            except ValueError:
                return _END_OF_STREAM
        return _END_OF_STREAM
    return _END_OF_STREAM


def _quote_single_column(col: str, quote_dialect: str) -> str:
    if not col or "\x00" in col:
        msg = f"Invalid relational column identifier {col!r}"
        raise ImproperConfigurationError(msg)
    if quote_dialect.strip().lower() in _BACKTICK_QUOTE_DIALECTS:
        escaped = col.replace("`", "``")
        return f"`{escaped}`"
    escaped = col.replace('"', '""')
    return f'"{escaped}"'


def _split_qualified_table_segments(cleaned: str) -> list[str]:
    parts: list[str] = []
    idx = 0
    length = len(cleaned)
    while True:
        if idx >= length:
            msg = f"Invalid relational table identifier {cleaned!r}: empty identifier segment"
            raise ImproperConfigurationError(msg)
        ch = cleaned[idx]
        if ch in {'"', "`"}:
            quote_char = ch
            idx += 1
            seg_chars: list[str] = []
            closed = False
            while idx < length:
                cur = cleaned[idx]
                if cur == quote_char:
                    if idx + 1 < length and cleaned[idx + 1] == quote_char:
                        msg = f"Invalid relational table identifier {cleaned!r}: internal quote characters are not allowed"
                        raise ImproperConfigurationError(msg)
                    idx += 1
                    closed = True
                    break
                seg_chars.append(cur)
                idx += 1
            if not closed:
                msg = f"Invalid relational table identifier {cleaned!r}: unbalanced quote"
                raise ImproperConfigurationError(msg)
            segment = "".join(seg_chars)
            if not segment:
                msg = f"Invalid relational table identifier {cleaned!r}: empty quoted segment"
                raise ImproperConfigurationError(msg)
            parts.append(segment)
            if idx == length:
                break
            if cleaned[idx] != ".":
                msg = f"Invalid relational table identifier {cleaned!r}: unexpected characters after closing quote"
                raise ImproperConfigurationError(msg)
            idx += 1
            continue

        start = idx
        while idx < length and cleaned[idx] != ".":
            if cleaned[idx] in {'"', "`"}:
                msg = f"Invalid relational table identifier {cleaned!r}: unexpected quote in unquoted segment"
                raise ImproperConfigurationError(msg)
            idx += 1
        segment = cleaned[start:idx]
        if not segment:
            msg = f"Invalid relational table identifier {cleaned!r}: empty dot segment"
            raise ImproperConfigurationError(msg)
        parts.append(segment)
        if idx == length:
            break
        idx += 1
    return parts


def _contains_non_emit_null_in(node: Any) -> bool:
    if isinstance(node, _InNode):
        return node.null_matching_behavior != "EMIT_NULL"
    if isinstance(node, _BinNode):
        return _contains_non_emit_null_in(node.left) or _contains_non_emit_null_in(node.right)
    if isinstance(node, _NotNode):
        return _contains_non_emit_null_in(node.operand)
    return False


def _is_async_callable(fn: Any) -> bool:
    if fn is None:
        return False
    if inspect.isasyncgenfunction(fn) or inspect.iscoroutinefunction(fn):
        return True
    try:
        unwrapped = inspect.unwrap(fn)
    except ValueError:
        unwrapped = fn
    if inspect.isasyncgenfunction(unwrapped) or inspect.iscoroutinefunction(unwrapped):
        return True
    if callable(fn) and not inspect.isfunction(fn) and not inspect.ismethod(fn):
        call_method = type(fn).__call__
        return inspect.isasyncgenfunction(call_method) or inspect.iscoroutinefunction(call_method)
    return False


def _has_async_iterable_return_annotation(fn: Any) -> bool:
    if not callable(fn):
        return False
    annotations = getattr(fn, "__annotations__", None)
    if not isinstance(annotations, Mapping) or "return" not in annotations:
        return False
    ret_ann = annotations["return"]
    ann_text = ret_ann if isinstance(ret_ann, str) else repr(ret_ann)
    return any(token in ann_text for token in ("AsyncIterator", "AsyncIterable", "AsyncGenerator"))


def _resolve_value_set_pa_type(value_type: str, pa: Any) -> Any | None:
    mapping: dict[str, Any] = {
        "int8": pa.int8(),
        "int16": pa.int16(),
        "int32": pa.int32(),
        "int64": pa.int64(),
        "uint8": pa.uint8(),
        "uint16": pa.uint16(),
        "uint32": pa.uint32(),
        "uint64": pa.uint64(),
        "halffloat": pa.float16(),
        "float16": pa.float16(),
        "float": pa.float32(),
        "float32": pa.float32(),
        "double": pa.float64(),
        "float64": pa.float64(),
        "bool": pa.bool_(),
        "boolean": pa.bool_(),
    }
    return mapping.get(value_type.lower())


def _build_scalar_expr(
    lit: _LitNode,
    field: Any | None,
    *,
    use_field_type: bool,
    pa: Any,
    pc: Any,
) -> Any | None:
    if lit.kind == "DATE":
        if field is None:
            return None
        coerced = _coerce_literal_for_field(lit, field)
        if coerced is _END_OF_STREAM:
            return None
        return pc.scalar(pa.scalar(coerced, type=field.type))
    if lit.kind == "TIMESTAMP":
        if field is None:
            return None
        coerced = _coerce_literal_for_field(lit, field)
        if coerced is _END_OF_STREAM:
            return None
        return pc.scalar(pa.scalar(coerced, type=field.type))
    if use_field_type and field is not None:
        coerced = _coerce_literal_for_field(lit, field)
        if coerced is _END_OF_STREAM:
            return None
        return pc.scalar(pa.scalar(coerced, type=field.type))
    return pc.scalar(pa.scalar(lit.value))


def _reconstruct_node_expr(
    node: Any,
    *,
    schema: Any,
    use_field_type: bool,
    pa: Any,
    pc: Any,
) -> Any | None:
    if isinstance(node, _BinNode):
        if node.op in {"and", "or"}:
            left = _reconstruct_node_expr(node.left, schema=schema, use_field_type=use_field_type, pa=pa, pc=pc)
            right = _reconstruct_node_expr(node.right, schema=schema, use_field_type=use_field_type, pa=pa, pc=pc)
            if left is None or right is None:
                return None
            return (left & right) if node.op == "and" else (left | right)
        if node.op in _COMPARISON_SQL:
            if isinstance(node.left, _ColNode) and isinstance(node.right, _LitNode):
                field = schema.field(node.left.name)
                lhs = pc.field(node.left.name)
                rhs = _build_scalar_expr(node.right, field, use_field_type=use_field_type, pa=pa, pc=pc)
            elif isinstance(node.left, _LitNode) and isinstance(node.right, _ColNode):
                field = schema.field(node.right.name)
                lhs = _build_scalar_expr(node.left, field, use_field_type=use_field_type, pa=pa, pc=pc)
                rhs = pc.field(node.right.name)
            else:
                return None
            if rhs is None or lhs is None:
                return None
            if node.op == "==":
                return lhs == rhs
            if node.op == "!=":
                return lhs != rhs
            if node.op == "<":
                return lhs < rhs
            if node.op == "<=":
                return lhs <= rhs
            if node.op == ">":
                return lhs > rhs
            if node.op == ">=":
                return lhs >= rhs
        return None

    if isinstance(node, _NotNode):
        inner = _reconstruct_node_expr(node.operand, schema=schema, use_field_type=use_field_type, pa=pa, pc=pc)
        return ~inner if inner is not None else None

    if isinstance(node, _NullCheckNode):
        field_expr = pc.field(node.column)
        return field_expr.is_null(nan_is_null=False) if node.is_null else field_expr.is_valid()

    if isinstance(node, _InNode):
        if node.null_matching_behavior not in {"MATCH", "SKIP"}:
            return None
        pa_type = _resolve_value_set_pa_type(node.value_type, pa)
        if pa_type is None:
            return None
        field = schema.field(node.column)
        raw_vals: list[Any] = []
        for raw_lit in node.values:
            if not isinstance(raw_lit, _LitNode):
                return None
            coerced = _coerce_literal_for_field(raw_lit, field)
            if coerced is _END_OF_STREAM:
                return None
            raw_vals.append(coerced)
        arr = pa.array(raw_vals, type=pa_type)
        opts = pc.SetLookupOptions(value_set=arr, skip_nulls=(node.null_matching_behavior == "SKIP"))
        return pc.Expression._call("is_in", [pc.field(node.column)], opts)

    if isinstance(node, _ColNode):
        return pc.field(node.name)

    if isinstance(node, _LitNode) and node.kind == "BOOL":
        return pc.scalar(bool(node.value))

    return None


def _verify_reconstructed_expression(root: Any, filter_expr: Any, *, schema: Any) -> bool:
    pa = ensure_module("pyarrow", package="pyarrow")
    pc = ensure_module("pyarrow.compute", package="pyarrow")
    if not isinstance(filter_expr, pc.Expression):
        return False
    try:
        for use_field_type in (True, False):
            reconstructed = _reconstruct_node_expr(
                root,
                schema=schema,
                use_field_type=use_field_type,
                pa=pa,
                pc=pc,
            )
            if reconstructed is not None and bool(reconstructed.equals(filter_expr)):
                return True
    except (TypeError, ValueError, KeyError, AttributeError, OverflowError, RuntimeError, pa.ArrowException):
        return False
    return False


def _iter_sync_driver_batches(
    driver: Any,
    sql: str,
    params: Any,
    *,
    batch_size: int,
) -> Iterator[Any]:
    stream_fn: Any = getattr(driver, "stream_arrow_batches", None)
    if callable(stream_fn):
        raw_iter: Any = stream_fn(sql, params, batch_size=batch_size)
        try:
            yield from raw_iter
        finally:
            close_fn = getattr(raw_iter, "close", None)
            if callable(close_fn):
                close_fn()
        return
    select_arrow_fn: Any = getattr(driver, "select_to_arrow", None)
    if callable(select_arrow_fn):
        cursor = select_arrow_fn(sql, params)
        try:
            yield from _iter_batches_from_arrow_object(cursor, batch_size=batch_size)
        finally:
            _close_resource(cursor)
        return
    msg = f"Relational driver {type(driver)!r} does not implement stream_arrow_batches or select_to_arrow"
    raise ImproperConfigurationError(msg)


def _iter_batches_from_arrow_object(
    obj: Any,
    *,
    batch_size: int,
    schema: Any = None,
) -> Iterator[Any]:
    pa = ensure_module("pyarrow", package="pyarrow")
    if isinstance(obj, pa.RecordBatch):
        yield obj
        return
    if isinstance(obj, pa.RecordBatchReader):
        try:
            yield from obj
        finally:
            obj.close()
        return
    if isinstance(obj, pa.Table):
        yield from obj.to_batches(max_chunksize=batch_size)
        return
    if hasattr(obj, "__arrow_c_stream__"):
        reader = pa.RecordBatchReader.from_stream(obj)
        try:
            yield from reader
        finally:
            reader.close()
        return
    if isinstance(obj, ArrowCursor):
        table = obj.to_arrow_table()
        yield from table.to_batches(max_chunksize=batch_size)
        return
    to_arrow_fn: Any = getattr(obj, "to_arrow_table", None) or getattr(obj, "to_pyarrow", None)
    if callable(to_arrow_fn):
        resolved_table: Any = to_arrow_fn()
        if isinstance(resolved_table, pa.Table):
            yield from resolved_table.to_batches(max_chunksize=batch_size)
            return
    if isinstance(obj, Sequence) and not isinstance(obj, (str, bytes, bytearray)):
        if obj and isinstance(obj[0], Mapping):
            yield pa.RecordBatch.from_pylist(list(obj), schema=schema)
        return
    if isinstance(obj, Iterator):
        try:
            for item in obj:
                yield from _iter_batches_from_arrow_object(item, batch_size=batch_size, schema=schema)
        finally:
            close_fn = getattr(obj, "close", None)
            if callable(close_fn):
                close_fn()
        return
    msg = f"Unsupported Arrow batch payload type: {type(obj)!r}"
    raise TypeError(msg)


def _align_batch_to_schema(batch: Any, target_schema: Any, pa: Any) -> Any:
    if batch.schema == target_schema:
        return batch
    batch_names = set(batch.schema.names)
    if batch.schema.names != target_schema.names and all(name in batch_names for name in target_schema.names):
        batch = batch.select(target_schema.names)
        if batch.schema == target_schema:
            return batch
    if batch.num_columns != len(target_schema):
        msg = f"Batch column count {batch.num_columns} does not match expected schema width {len(target_schema)}"
        raise ImproperConfigurationError(msg)
    arrays: list[Any] = []
    for idx, field in enumerate(target_schema):
        arr = batch.column(idx)
        if arr.type != field.type:
            arr = arr.cast(field.type)
        arrays.append(arr)
    return pa.RecordBatch.from_arrays(arrays, schema=target_schema)


def _coerce_arrow_schema(schema: Any, pa: Any) -> Any:
    if isinstance(schema, pa.Schema):
        return schema
    if hasattr(schema, "__arrow_c_schema__"):
        return pa.schema(schema)
    if isinstance(schema, Sequence):
        return pa.schema(schema)
    msg = f"Unsupported Arrow schema specification: {type(schema)!r}"
    raise ImproperConfigurationError(msg)


def _schema_from_arrow_result(obj: Any, pa: Any) -> Any:
    if isinstance(obj, (pa.Table, pa.RecordBatch, pa.RecordBatchReader)):
        return obj.schema
    if hasattr(obj, "__arrow_c_schema__"):
        with contextlib.suppress(TypeError, ValueError, RuntimeError):
            return pa.schema(obj)
    if hasattr(obj, "__arrow_c_stream__"):
        reader = pa.RecordBatchReader.from_stream(obj)
        try:
            return reader.schema
        finally:
            reader.close()
    to_arrow_fn: Any = getattr(obj, "to_arrow_table", None) or getattr(obj, "to_pyarrow", None)
    if callable(to_arrow_fn):
        resolved: Any = to_arrow_fn()
        return resolved.schema
    msg = f"Cannot extract Arrow schema from {type(obj)!r}"
    raise ImproperConfigurationError(msg)


def _extract_lake_schema(lake_table: Any, pa: Any) -> Any:
    raw_schema = getattr(lake_table, "schema", None)
    if callable(raw_schema):
        raw_schema = raw_schema()
    if raw_schema is not None:
        return _coerce_arrow_schema(raw_schema, pa)
    arrow_schema = getattr(lake_table, "arrow_schema", None)
    if callable(arrow_schema):
        arrow_schema = arrow_schema()
    if arrow_schema is not None:
        return _coerce_arrow_schema(arrow_schema, pa)
    if hasattr(lake_table, "__arrow_c_schema__"):
        return pa.schema(lake_table)
    scan_fn = getattr(lake_table, "scan", None)
    if callable(scan_fn):
        sig = inspect.signature(scan_fn)
        params = sig.parameters
        accepts_kwargs = any(p.kind == inspect.Parameter.VAR_KEYWORD for p in params.values())
        scan_handle = scan_fn(limit=0) if ("limit" in params or accepts_kwargs) else scan_fn()
        try:
            return _schema_from_arrow_result(scan_handle, pa)
        finally:
            _close_resource(scan_handle)
    msg = f"LakeTable {type(lake_table)!r} does not expose an Arrow schema"
    raise ImproperConfigurationError(msg)


def _open_lake_scan(
    lake_table: Any,
    *,
    columns: Sequence[str],
    snapshot_id: int | None,
    batch_size: int,
) -> Any:
    snapshot_applied = False
    scan_fn = getattr(lake_table, "scan", None)
    if callable(scan_fn):
        sig = inspect.signature(scan_fn)
        params = sig.parameters
        accepts_kwargs = any(p.kind == inspect.Parameter.VAR_KEYWORD for p in params.values())
        call_kwargs: dict[str, Any] = {}
        if "columns" in params or accepts_kwargs:
            call_kwargs["columns"] = list(columns)
        if snapshot_id is not None and ("snapshot_id" in params or accepts_kwargs):
            call_kwargs["snapshot_id"] = snapshot_id
            snapshot_applied = True
        if "batch_size" in params or accepts_kwargs:
            call_kwargs["batch_size"] = batch_size
        builder = scan_fn(**call_kwargs)
        select_cols_fn = getattr(builder, "select_columns", None)
        if callable(select_cols_fn) and "columns" not in call_kwargs:
            builder = select_cols_fn(list(columns))
        snapshot_fn = getattr(builder, "snapshot_id", None)
        if callable(snapshot_fn) and snapshot_id is not None and not snapshot_applied:
            builder = snapshot_fn(snapshot_id)
            snapshot_applied = True
        if snapshot_id is not None and not snapshot_applied:
            msg = f"LakeTable {type(lake_table)!r} does not support snapshot_id time-travel scans"
            raise NotSupportedError(msg)
        batch_size_fn = getattr(builder, "batch_size", None)
        if callable(batch_size_fn) and "batch_size" not in call_kwargs:
            builder = batch_size_fn(batch_size)
        if hasattr(builder, "__arrow_c_stream__"):
            return builder
        for terminal in (
            "to_arrow_stream",
            "to_c_stream",
            "to_arrow_batches",
            "to_batches",
            "to_arrow_table",
            "to_pyarrow",
        ):
            term_fn = getattr(builder, terminal, None)
            if callable(term_fn):
                return term_fn()
        return builder

    to_batches_fn = getattr(lake_table, "to_arrow_batches", None)
    if callable(to_batches_fn):
        sig = inspect.signature(to_batches_fn)
        params = sig.parameters
        accepts_kwargs = any(p.kind == inspect.Parameter.VAR_KEYWORD for p in params.values())
        call_kwargs = {}
        if "columns" in params or accepts_kwargs:
            call_kwargs["columns"] = list(columns)
        if snapshot_id is not None and ("snapshot_id" in params or accepts_kwargs):
            call_kwargs["snapshot_id"] = snapshot_id
            snapshot_applied = True
        if "batch_size" in params or accepts_kwargs:
            call_kwargs["batch_size"] = batch_size
        if snapshot_id is not None and not snapshot_applied:
            msg = f"LakeTable {type(lake_table)!r} does not support snapshot_id time-travel scans"
            raise NotSupportedError(msg)
        return to_batches_fn(**call_kwargs)

    to_table_fn = getattr(lake_table, "to_arrow_table", None) or getattr(lake_table, "to_pyarrow", None)
    if callable(to_table_fn):
        sig = inspect.signature(to_table_fn)
        params = sig.parameters
        accepts_kwargs = any(p.kind == inspect.Parameter.VAR_KEYWORD for p in params.values())
        if snapshot_id is not None:
            if "snapshot_id" in params or accepts_kwargs:
                return to_table_fn(snapshot_id=snapshot_id)
            msg = f"LakeTable {type(lake_table)!r} does not support snapshot_id time-travel scans"
            raise NotSupportedError(msg)
        return to_table_fn()
    msg = f"LakeTable {type(lake_table)!r} does not expose scan(), to_arrow_batches(), or to_arrow_table()"
    raise ImproperConfigurationError(msg)


def _close_resource(obj: Any) -> None:
    close_fn = getattr(obj, "close", None) or getattr(obj, "release", None)
    if callable(close_fn):
        with contextlib.suppress(RuntimeError, OSError, BufferError):
            close_fn()
