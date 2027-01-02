---
type: Task
id: "ch15:t02"
chapter_id: ch15-ords-clean-break-and-api
title: "Build vertebra.extensions.ords.server QBE parser, pagination, JSON envelope, and Arrow IPC negotiation"
description: "Implement server-side ORDS REST Data Source support with typed QBE (?q={...}) SQL compilation, limit/offset/orderBy pagination, canonical ORDS JSON envelopes, and Accept: application/vnd.apache.arrow.stream negotiation."
status: stable
state: completed
priority: P2
verification_strategy: behavior_tdd
worksheet_format: full
depends_on:
  - "ch15:t01"
read_set:
  - python/vertebra/framework/routing/router.py
  - python/vertebra/framework/routing/negotiation.py
  - python/vertebra/db/arrow.py
  - python/vertebra/utils/text.py
files:
  - python/vertebra/extensions/ords/server.py
tests:
  - tests/unit/extensions/ords/test_ords_server.py
estimated_loc: 620
plan_revision: 2
plan_commit: "9e85026a8"
claimed_by: "agent:executor"
claimed_at: "2027-01-02T03:05:00Z"
commit: "ae546338e"
last_verified_at: "2027-01-02T04:16:00Z"
last_verified_commit: "ae546338e"
verification_evidence: "ORDS server QBE parser, allowlisted SQL compiler, pagination, canonical JSON envelope, and Arrow IPC negotiation verified via ruff, mypy, pyright, make review-check, and pytest tests/unit/extensions/ords/test_ords_server.py."
sources:
  - id: router-core
    resource: repo:python/vertebra/framework/routing/router.py::Router
    title: "Native Router and route handler primitives"
  - id: router-negotiation
    resource: repo:python/vertebra/framework/routing/negotiation.py::negotiate_media_type
    title: "RFC 9110 Accept header media-type negotiation"
  - id: db-arrow
    resource: repo:python/vertebra/db/arrow.py::ArrowCursor
    title: "ArrowCursor and Arrow IPC stream serialization helpers"
  - id: text-utils
    resource: repo:python/vertebra/utils/text.py::quote_dialect_identifier
    title: "Dialect-aware SQL identifier validation and quoting"
tags:
  - ords
  - qbe
  - pagination
  - arrow-ipc
  - server
---

# `ch15:t02` — Build `vertebra.extensions.ords.server` QBE Parser, Pagination, Envelope & Arrow Negotiation

## Objective & Scope Boundary

Create `python/vertebra/extensions/ords/server.py` (`#730`) so Vertebra servers can expose Oracle ORDS-compatible REST Data Source endpoints over any SQL or Arrow-backed dataset. Deliver a strict, typed ORDS Query-By-Example (`?q={...}`) parser and parameterized SQL compiler, `limit`/`offset`/`orderBy` pagination, canonical ORDS JSON envelopes (`items`, `hasMore`, `limit`, `offset`, `count`, `links`), and `Accept: application/vnd.apache.arrow.stream` Arrow IPC content negotiation [^router-negotiation].

Out of scope: outbound ORDS client HTTP requests and Duality View CRUD (`ch15:t03`).

## Bounded Read Manifest

- `python/vertebra/framework/routing/router.py` — `Router` and route registration conventions [^router-core].
- `python/vertebra/framework/routing/negotiation.py` — `negotiate_media_type` for `Accept` header handling [^router-negotiation].
- `python/vertebra/db/arrow.py` — `ArrowCursor` and Arrow IPC stream encoding [^db-arrow].
- `python/vertebra/utils/text.py` — `validate_identifier` and `quote_dialect_identifier` [^text-utils].
- Note: final `python/vertebra/extensions/ords/__init__.py` re-exports are consolidated in `ch15:t04` to avoid parallel write-set overlap with `ch15:t03`.

## Symbol & Signature Contracts

Reference `chapters/ch15-ords-clean-break-and-api/spec.md` Section 2.2:

- **`ORDSQueryError(ValueError)`**: carries `message: str`, `status_code: int = 400`, `code: str = "ORDS-00400"` for malformed `?q=`, disallowed columns/operators, or invalid pagination bounds.
- **`ORDSOrderSpec(msgspec.Struct, frozen=True, gc=False)`**: `column: str`, `direction: Literal["ASC", "DESC"] = "ASC"`.
- **`ORDSQBEQuery(msgspec.Struct, frozen=True)`**: typed AST root containing `predicates: tuple[ORDSPredicateNode, ...]`, `order_by: tuple[ORDSOrderSpec, ...]`, and `compile_sql(*, dialect: Literal["oracle", "postgres", "sqlite", "duckdb"] = "oracle", column_map: Mapping[str, str] | None = None) -> CompiledQBEQuery`.
- **`CompiledQBEQuery(msgspec.Struct, frozen=True)`**: `where_sql: str`, `order_by_sql: str`, `params: tuple[Any, ...] | dict[str, Any]` (`dict` with `:p0..` for `oracle`; positional `tuple` with `$1..` for `postgres`/`duckdb` and `?` for `sqlite`).
- **`parse_ords_qbe(raw_q: str | Mapping[str, Any], *, allowed_columns: frozenset[str] | Mapping[str, str], max_depth: int = 8, max_nodes: int = 64) -> ORDSQBEQuery`**:
  - Supports `$eq`, `$ne`, `$lt`, `$lte`, `$gt`, `$gte`, `$like`, `$instr`, `$between`, `$and`, `$or`, `$orderby`, plus shorthand `{"col": value}` (`$eq` or `IS NULL` when `value is None`) and `{"col": {"$null": true | false}}`.
  - `$orderby` accepts both string directions (`"ASC"` / `"DESC"`, case-insensitive) and Oracle ORDS numeric directions (`1` -> `"ASC"`, `-1` -> `"DESC"`), rejecting booleans (`bool` subclasses `int`) and any other direction values with `ORDSQueryError` (HTTP `400`).
  - Rejects non-scalar operands (`dict`, `list`) on comparison operators (`$eq`, `$ne`, `$lt`, `$lte`, `$gt`, `$gte`), `$like`, `$instr`, shorthand `{"col": value}` (lists or unrecognized non-operator mappings), and `$between` bounds (both bounds must be non-null scalars) with `ORDSQueryError` (HTTP `400`).
- **`ORDSPagination(msgspec.Struct, frozen=True, gc=False)`**: `limit: int`, `offset: int`, `order_by: tuple[ORDSOrderSpec, ...] = ()`.
- **`parse_ords_pagination(query_params: Mapping[str, str], *, allowed_columns: frozenset[str] | Mapping[str, str], default_limit: int = 25, max_limit: int = 1000) -> ORDSPagination`**: parses `limit`, `offset`, and `orderBy` (e.g. `orderBy=created_at:desc,id:asc`). When a request supplies BOTH `?q={"$orderby": ...}` and the `orderBy=...` query parameter, both are validated against `allowed_columns` (failing closed with `ORDSQueryError` on invalid columns/directions in either), and `orderBy=...` takes explicit precedence over `?q={"$orderby": ...}` (`?q={"$orderby": ...}` applies whenever `orderBy` is absent).
- **`ORDSLink(msgspec.Struct, frozen=True, gc=False)`**: `rel: str`, `href: str`.
- **`ORDSResponseEnvelope(msgspec.Struct, frozen=True)`**: `items: list[dict[str, Any]]`, `hasMore: bool`, `limit: int`, `offset: int`, `count: int`, `links: list[ORDSLink]`.
- **`build_ords_envelope(items: Sequence[Mapping[str, Any]], *, limit: int, offset: int, has_more: bool, base_url: str, query_params: Mapping[str, str] | None = None) -> ORDSResponseEnvelope`**: emits `self`, `first`, optional `prev` (`offset > 0`), and optional `next` (`has_more is True`).
- **`ORDSCollectionConfig(msgspec.Struct, frozen=True, kw_only=True)`**: `path: str`, `table: str`, `allowed_columns: frozenset[str]`, `dialect: Literal["oracle", "postgres", "sqlite", "duckdb"] = "oracle"`, `key_column: str | None = None`, `default_limit: int = 25`, `max_limit: int = 1000`, `max_qbe_depth: int = 8`, `max_qbe_nodes: int = 64`.
- **`ORDSCollectionHandler`** & **`build_ords_router(config: ORDSCollectionConfig, *, executor: Callable[..., Awaitable[Any]]) -> Router`**:
  - Negotiates `Accept` across `("application/json", "application/vnd.apache.arrow.stream")` via `negotiate_media_type` [^router-negotiation].
  - Fetches `limit + 1` rows to set `hasMore` accurately without `COUNT(*)`, slices to `limit`, and returns either canonical ORDS JSON (`application/json`) or Arrow IPC stream bytes (`application/vnd.apache.arrow.stream` with `X-ORDS-Has-More`, `X-ORDS-Limit`, `X-ORDS-Offset`, `X-ORDS-Count` headers).

## Edge Cases & Error Semantics

| Scenario | Required Behavior |
| --- | --- |
| Unknown column name in `?q=` or `orderBy` / `$orderby` | Raise `ORDSQueryError` (HTTP `400`); never interpolate unvalidated identifiers. |
| Unknown `$operator` (e.g. `$where`, `$regex`) or malformed JSON in `?q=` | Raise `ORDSQueryError` (HTTP `400`). |
| `$between` value is not a 2-element list, or `$and`/`$or` is empty or non-list | Raise `ORDSQueryError` (HTTP `400`). |
| Non-scalar operand (`dict`/`list`) passed to comparison (`$eq`/`$ne`/`$lt`/`$lte`/`$gt`/`$gte`), `$like`, `$instr`, shorthand `{"col": [...]}`, or `$between` bounds | Raise `ORDSQueryError` (HTTP `400`). |
| `$orderby` numeric `1`/`-1` vs `'ASC'`/`'DESC'` vs invalid value (`0`, `2`, `True`, `"RANDOM"`) | Map `1` / `"ASC"` -> `"ASC"` and `-1` / `"DESC"` -> `"DESC"`; reject booleans and all other values with `ORDSQueryError` (HTTP `400`). |
| Both `?q={"$orderby": ...}` and `orderBy=...` query parameter supplied on the same request | Validate both against `allowed_columns` (failing closed with `ORDSQueryError` if either is invalid), then apply `orderBy=...` with explicit precedence over `?q={"$orderby": ...}`. |
| Nested `$and`/`$or` exceeds `max_depth` or total AST nodes exceed `max_nodes` | Raise `ORDSQueryError` (HTTP `400`). |
| `$instr` across dialects | Compiles to `INSTR(<col>, :pN) > 0` (`oracle`/`sqlite`), `STRPOS(<col>, $N) > 0` (`postgres`/`duckdb`). |
| `limit <= 0`, `limit > max_limit`, `offset < 0`, or non-integer pagination params | Raise `ORDSQueryError` (HTTP `400`). |
| `offset > 0` and `offset < limit` | `prev` link clamps `offset=0` so navigation never produces negative offsets. |
| `Accept: application/vnd.apache.arrow.stream` with 0 matching rows | Return valid zero-row Arrow IPC stream with schema (or empty schema) and `X-ORDS-Count: 0`, `X-ORDS-Has-More: false`. |
| `Accept: text/xml` (neither JSON nor Arrow acceptable) | Return HTTP `406 Not Acceptable`. |

## Public-Seam Test Blueprint

- `tests/unit/extensions/ords/test_ords_server.py`:
  - Parametrized QBE parser & SQL compiler tests across all 12 operators (`$eq`, `$ne`, `$lt`, `$lte`, `$gt`, `$gte`, `$like`, `$instr`, `$between`, `$and`, `$or`, `$orderby` with both `'ASC'`/`'DESC'` and numeric `1`/`-1`) and all 4 dialects (`oracle`, `postgres`, `sqlite`, `duckdb`), asserting exact placeholders and zero raw literal interpolation.
  - Security/negative tests: unknown column, SQL injection payload inside column/value, unknown operator, non-scalar (`dict`/`list`) operands on comparison/`$like`/`$instr`/`$between` bounds, boolean/invalid `$orderby` directions, bad `$between` length, empty `$and`, depth overflow, node-count overflow, and out-of-range `limit`/`offset`.
  - Ordering precedence test: passing both `?q={"$orderby": {"id": 1}}` and `orderBy=created_at:desc` resolves to `ORDER BY "created_at" DESC` while rejecting an invalid column in either `?q={"$orderby": ...}` or `orderBy=...` with HTTP `400`.
  - Envelope link-generation tests (`offset=0` no `prev`, `offset=10` `limit=25` `prev` clamps to `0`, `hasMore=True` emits `next` preserving `q`, `hasMore=False` omits `next`).
  - End-to-end handler tests over a real in-memory SQLite executor (and Arrow-table executor) verifying JSON envelope output, `Accept: application/vnd.apache.arrow.stream` IPC decoding via `pyarrow.ipc.open_stream`, `q`-value tie-breaking (`application/vnd.apache.arrow.stream;q=0.9, application/json;q=0.5`), and HTTP `406` on incompatible `Accept`.

## Verification

```bash
uv run --no-sync ruff check python/vertebra/extensions/ords/server.py tests/unit/extensions/ords/test_ords_server.py && uv run --no-sync pytest tests/unit/extensions/ords/test_ords_server.py -q --tb=short
```

## Acceptance Criteria

1. `parse_ords_qbe` parses all required ORDS QBE operators (`$eq`, `$ne`, `$lt`, `$lte`, `$gt`, `$gte`, `$like`, `$instr`, `$between`, `$and`, `$or`, `$orderby` with `'ASC'`/`'DESC'` and numeric `1`/`-1`), rejects non-scalar operands on comparison/`$like`/`$instr`/`$between`, and compiles dialect-parameterized SQL with strict allowlist enforcement.
2. `parse_ords_pagination` and `build_ords_envelope` produce valid ORDS `items`, `hasMore`, `limit`, `offset`, `count`, and `links` payloads with explicit `orderBy=` precedence over `?q={"$orderby": ...}`.
3. `ORDSCollectionHandler` / `build_ords_router` negotiates `Accept: application/vnd.apache.arrow.stream` into valid Arrow IPC streams and rejects unsupported media types with `406`.
4. All negative/injection/bound-overflow tests pass with `ORDSQueryError` / HTTP `400`.

## Notes & Discoveries

- Use `vertebra.framework.routing.negotiation.negotiate_media_type` rather than hand-rolling `Accept` header string matching so RFC 9110 `q`-values and wildcards behave consistently with the rest of the framework.

[^router-core]: `python/vertebra/framework/routing/router.py::Router`
[^router-negotiation]: `python/vertebra/framework/routing/negotiation.py::negotiate_media_type`
[^db-arrow]: `python/vertebra/db/arrow.py::ArrowCursor`
[^text-utils]: `python/vertebra/utils/text.py::quote_dialect_identifier`
