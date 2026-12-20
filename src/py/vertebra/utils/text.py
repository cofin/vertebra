"""Rust-accelerated text case conversion, slugification, SQL identifier quoting/splitting/validation, and UTF-8 truncation."""

from vertebra._vertebra import (
    camelize,
    kebabize,
    normalize_identifier,
    pascalize,
    quote_backtick_identifier,
    quote_bracket_identifier,
    quote_dialect_identifier,
    quote_identifier,
    slugify,
    snake_case,
    split_qualified_identifier,
    truncate,
    truncate_utf8_bytes,
    validate_identifier,
)

__all__ = (
    "camelize",
    "kebabize",
    "normalize_identifier",
    "pascalize",
    "quote_backtick_identifier",
    "quote_bracket_identifier",
    "quote_dialect_identifier",
    "quote_identifier",
    "slugify",
    "snake_case",
    "split_qualified_identifier",
    "truncate",
    "truncate_utf8_bytes",
    "validate_identifier",
)
