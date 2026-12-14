"""Pure-stdlib RFC 9110 content negotiation helpers for Accept-Encoding and Accept."""

import math
from collections.abc import Sequence

__all__ = (
    "accepts_encoding",
    "negotiate_encoding",
    "negotiate_media_type",
    "parse_qvalue",
    "rank_accepted_encodings",
)

_ENCODING_ALIASES: dict[str, str] = {
    "x-gzip": "gzip",
    "brotli": "br",
}

_DEFAULT_ENCODINGS: tuple[str, ...] = ("zstd", "br", "gzip")


def parse_qvalue(raw: str) -> float | None:
    """Parse an RFC 9110 quality value in ``[0.0, 1.0]``, returning None when invalid."""
    stripped = raw.strip()
    if not stripped or "_" in stripped:
        return None
    try:
        q = float(stripped)
    except ValueError:
        return None
    if not math.isfinite(q) or q < 0.0 or q > 1.0:
        return None
    return q


def rank_accepted_encodings(
    accept_encoding: str | None,
    available: Sequence[str] = _DEFAULT_ENCODINGS,
) -> tuple[str, ...]:
    """Rank available encodings by RFC 9110 q-value descending, breaking ties by server order."""
    if not accept_encoding or not accept_encoding.strip() or not available:
        return ()
    explicit, wildcard = _parse_encoding_scores(accept_encoding)
    scored: list[tuple[float, int, str]] = []
    seen: set[str] = set()
    for index, raw_candidate in enumerate(available):
        canonical = _canonicalize_encoding(raw_candidate)
        if not canonical or canonical in seen:
            continue
        seen.add(canonical)
        if canonical in explicit:
            score = explicit[canonical]
        elif wildcard is not None:
            score = wildcard
        else:
            score = 0.0
        if score > 0.0:
            scored.append((-score, index, canonical))
    scored.sort()
    return tuple(canonical for _, _, canonical in scored)


def negotiate_encoding(
    accept_encoding: str | None,
    available: Sequence[str] = _DEFAULT_ENCODINGS,
) -> str | None:
    """Return the highest-ranked accepted encoding from ``available``, or None."""
    ranked = rank_accepted_encodings(accept_encoding, available)
    return ranked[0] if ranked else None


def accepts_encoding(accept_encoding: str | None, target: str) -> bool:
    """Return True when ``accept_encoding`` permits ``target`` with a positive q-value."""
    canonical = _canonicalize_encoding(target)
    if not canonical:
        return False
    return negotiate_encoding(accept_encoding, (canonical,)) is not None


def negotiate_media_type(
    accept: str | None,
    available: Sequence[str],
    *,
    default: str | None = None,
) -> str | None:
    """Select the preferred media type from ``available`` using RFC 9110 Accept rules."""
    if not accept or not accept.strip() or not available:
        return default
    ranges = _parse_media_ranges(accept)
    if not ranges:
        return default

    winner: str | None = None
    winner_key: tuple[float, tuple[int, int], int] | None = None
    for index, raw_candidate in enumerate(available):
        parsed_candidate = _parse_candidate_media_type(raw_candidate)
        if parsed_candidate is None:
            continue
        cand_type, cand_subtype, cand_params = parsed_candidate
        best_spec: tuple[int, int] | None = None
        best_q = 0.0
        for r_type, r_subtype, r_params, r_q in ranges:
            if r_type == "*" and r_subtype == "*":
                base_spec = 0
            elif r_type == cand_type and r_subtype == "*":
                base_spec = 1
            elif r_type == cand_type and r_subtype == cand_subtype:
                base_spec = 2
            else:
                continue
            if r_params and not all(cand_params.get(key) == val for key, val in r_params.items()):
                continue
            spec = (base_spec, len(r_params))
            if best_spec is None or spec > best_spec:
                best_spec = spec
                best_q = r_q
            elif spec == best_spec:
                best_q = 0.0 if (r_q == 0.0 or best_q == 0.0) else max(best_q, r_q)
        if best_spec is not None and best_q > 0.0:
            rank_key = (best_q, best_spec, -index)
            if winner_key is None or rank_key > winner_key:
                winner_key = rank_key
                winner = raw_candidate
    return winner if winner is not None else default


def _canonicalize_encoding(raw: str) -> str:
    """Normalize an encoding token and map aliases to their canonical content coding."""
    token = raw.strip().lower()
    return _ENCODING_ALIASES.get(token, token)


def _parse_encoding_scores(accept_encoding: str) -> tuple[dict[str, float], float | None]:
    """Parse ``Accept-Encoding`` items into explicit coding scores and an optional wildcard."""
    explicit: dict[str, float] = {}
    wildcard: float | None = None
    for raw_item in accept_encoding.split(","):
        segments = raw_item.split(";")
        token = _canonicalize_encoding(segments[0])
        if not token:
            continue
        q_value: float | None = None
        invalid = False
        for raw_param in segments[1:]:
            trimmed = raw_param.strip()
            if len(trimmed) >= 2 and trimmed[0] in ("q", "Q") and trimmed[1] == "=":
                parsed = parse_qvalue(trimmed[2:])
                if parsed is None:
                    invalid = True
                    break
                if parsed == 0.0 or q_value == 0.0:
                    q_value = 0.0
                else:
                    q_value = parsed if q_value is None else max(q_value, parsed)
        if invalid:
            continue
        score = 1.0 if q_value is None else q_value
        if token == "*":
            if score == 0.0:
                wildcard = 0.0
            elif wildcard != 0.0:
                wildcard = score if wildcard is None else max(wildcard, score)
        elif score == 0.0:
            explicit[token] = 0.0
        elif explicit.get(token) != 0.0:
            prev = explicit.get(token)
            explicit[token] = score if prev is None else max(prev, score)
    return explicit, wildcard


def _parse_media_ranges(
    accept: str,
) -> list[tuple[str, str, dict[str, str], float]]:
    """Parse ``Accept`` header media ranges into ``(type, subtype, params, q)`` tuples."""
    ranges: list[tuple[str, str, dict[str, str], float]] = []
    for raw_item in accept.split(","):
        segments = raw_item.split(";")
        media_type = segments[0].strip().lower()
        type_part, sep, subtype_part = media_type.partition("/")
        type_part = type_part.strip()
        subtype_part = subtype_part.strip()
        if not sep or not type_part or not subtype_part:
            continue
        if type_part == "*" and subtype_part != "*":
            continue
        params: dict[str, str] = {}
        q_value: float | None = None
        invalid = False
        seen_q = False
        for raw_param in segments[1:]:
            trimmed = raw_param.strip()
            if not trimmed:
                continue
            if len(trimmed) >= 2 and trimmed[0] in ("q", "Q") and trimmed[1] == "=":
                parsed = parse_qvalue(trimmed[2:])
                if parsed is None:
                    invalid = True
                    break
                seen_q = True
                if parsed == 0.0 or q_value == 0.0:
                    q_value = 0.0
                else:
                    q_value = parsed if q_value is None else max(q_value, parsed)
            elif not seen_q:
                key, eq, val = trimmed.partition("=")
                if eq:
                    params[key.strip().lower()] = val.strip().strip('"').lower()
        if invalid:
            continue
        ranges.append((type_part, subtype_part, params, 1.0 if q_value is None else q_value))
    return ranges


def _parse_candidate_media_type(
    candidate: str,
) -> tuple[str, str, dict[str, str]] | None:
    """Parse a server candidate media type into ``(type, subtype, params)``."""
    segments = candidate.split(";")
    media_type = segments[0].strip().lower()
    type_part, sep, subtype_part = media_type.partition("/")
    type_part = type_part.strip()
    subtype_part = subtype_part.strip()
    if not sep or not type_part or not subtype_part:
        return None
    params: dict[str, str] = {}
    for raw_param in segments[1:]:
        key, eq, val = raw_param.strip().partition("=")
        if eq:
            params[key.strip().lower()] = val.strip().strip('"').lower()
    return type_part, subtype_part, params
