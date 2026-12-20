"""Shared SQL-safe worker-scoped identifier helpers for unit and integration tests."""

import itertools
import re
import secrets
from collections.abc import Iterator
from typing import Final

_IDENT_COUNTER: Final[Iterator[int]] = itertools.count(1)
_IDENT_SEED: Final[int] = secrets.randbits(24)


def _sanitize_worker_id(worker_id: str) -> str:
    """Normalize an xdist worker identifier to lowercase ``[a-z0-9_]``."""
    sanitized = re.sub(r"[^a-z0-9_]+", "_", worker_id.strip().lower()).strip("_")
    return sanitized or "master"


def make_unique_identifier(
    prefix: str,
    stem: str = "tbl",
    *,
    max_len: int = 63,
    uppercase: bool = False,
) -> str:
    """Build a SQL-safe ``<prefix>_<stem>_<hex6>`` identifier bounded by ``max_len``."""
    clean_prefix = re.sub(r"[^A-Za-z0-9_]+", "_", prefix).strip("_")
    if not clean_prefix:
        clean_prefix = "vtb"
    elif not clean_prefix[0].isalpha():
        clean_prefix = f"vtb_{clean_prefix}"

    clean_stem = re.sub(r"[^A-Za-z0-9_]+", "_", stem).strip("_") or "tbl"
    suffix = f"{(_IDENT_SEED + next(_IDENT_COUNTER)) & 0xFFFFFF:06x}"

    stem_budget = max_len - len(clean_prefix) - len(suffix) - 2
    if stem_budget >= 1:
        truncated_stem = clean_stem[:stem_budget].rstrip("_") or "t"
        identifier = f"{clean_prefix}_{truncated_stem}_{suffix}"
    elif len(clean_prefix) + len(suffix) + 1 <= max_len:
        identifier = f"{clean_prefix}_{suffix}"
    else:
        msg = f"max_len={max_len} is too small for prefix {clean_prefix!r} and 6-char hex suffix"
        raise ValueError(msg)

    return identifier.upper() if uppercase else identifier.lower()
