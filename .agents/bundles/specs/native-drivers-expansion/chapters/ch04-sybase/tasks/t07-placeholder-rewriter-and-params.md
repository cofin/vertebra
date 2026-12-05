---
type: Task
id: "ch04-sybase:t07"
chapter_id: ch04-sybase
title: "Implement placeholder rewriter and Python parameter encoder"
description: "Create params.rs rewriting ?, :name, and @name placeholders into TDS 5.0 dynamic ? syntax and converting Python values into SybaseParam."
worksheet_format: compact
status: draft
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch04-sybase:t05"
read_set:
  - "src/rs/vertebra-mssql/src/params.rs:1-100"
  - "src/rs/vertebra-sybase/src/codecs/mod.rs:1-80"
files:
  - src/rs/vertebra-sybase/src/params.rs
tests:
  - src/rs/vertebra-sybase/src/params.rs
estimated_loc: 220
plan_revision: 2
plan_commit: 1e737c47
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: null
last_verified_commit: null
verification_evidence: null
created_at: "2026-12-05T19:45:00Z"
updated_at: "2026-12-05T19:45:00Z"
commit: null
sources:
  - id: mssql-params
    resource: src/rs/vertebra-mssql/src/params.rs
    title: "Reference Python parameter conversion and sequence/mapping dispatch"
tags:
  - sybase
  - rust
  - params
  - sql
---

# Implement placeholder rewriter and Python parameter encoder

## Objective & Scope Boundary

Implement `src/rs/vertebra-sybase/src/params.rs` to rewrite SQL placeholders into TDS `5.0` `TDS_DYNAMIC` positional `?` markers and convert Python scalar values to `SybaseParam`. Include inline `#[cfg(test)] mod tests`.

## Bounded Read Manifest

- `src/rs/vertebra-mssql/src/params.rs:1-100`
- `src/rs/vertebra-sybase/src/codecs/mod.rs:1-80`

## Contracts & Edge Cases

- `pub enum SybaseParam`: `Null`, `Bool(bool)`, `Int64(i64)`, `Float64(f64)`, `Decimal(SybaseDecimal)`, `String(String)`, `Bytes(Vec<u8>)`, `Date(NaiveDate)`, `Time(NaiveTime)`, `DateTime(NaiveDateTime)`.
- `pub struct RewrittenSql { pub sql: String, pub param_count: usize, pub named_order: Vec<String> }`.
- `pub fn rewrite_sybase_placeholders(sql: &str) -> (String, usize)` and `pub fn rewrite_sybase_sql(sql: &str) -> RewrittenSql`:
  - Single-pass scanner skipping single-quoted literals (handling doubled `''`), double-quoted identifiers (`""`), bracketed identifiers (`[name]`), line comments (`-- ...\n`), and block comments (`/* ... */`).
  - Pass positional `?` through unchanged while incrementing `param_count`.
  - Rewrite named `:ident` and single-`@` `@ident` markers to `?` and record `ident` in `named_order`. Skip double-`@` ASE global variables such as `@@spid` and `@@version`.
  - Reject mixing positional `?` with named placeholders via `SybaseError::programming` inside `prepare_sql_and_params`.
- `pub fn py_any_to_sybase_param(obj: &Bound<'_, PyAny>) -> Result<SybaseParam, SybaseError>`:
  - Convert `None`, `bool` (checked before `int`), `int` (`i64` overflow raises `DataError`), and `float` (reject `NaN`/`Infinity` with `DataError`). Convert `decimal.Decimal` (reject `NaN`, `Infinity`, scale above precision, or precision above `38`), `str`, `bytes`, and `bytearray` (using `with_critical_section` for free-threaded safety). Convert `datetime.datetime` (checked before `date`), `datetime.date`, and `datetime.time`.
- `pub fn prepare_sql_and_params(sql: &str, params: &Bound<'_, PyAny>) -> Result<(String, Vec<SybaseParam>), SybaseError>`:
  - Reject `str` or `bytes` passed as top-level parameter containers.
  - Validate exact length for sequences and check missing keys for mappings (`dict` / `Mapping`).
  - Provide `prepare_many_sql_and_params` for `executemany`.

## Test Matrix

| Case | Input | Expected Output / Error |
| --- | --- | --- |
| Positional `?` | `"SELECT ? + ?"` | `("SELECT ? + ?", 2)` |
| Named `:id` and `@name` | `"WHERE id = :id AND n = @name"` | `("WHERE id = ? AND n = ?", 2)`, `["id", "name"]` |
| Preserve `@@version` | `"SELECT @@version, :x"` | `("SELECT @@version, ?", 1)` |
| Ignore inside quotes/comments | `"SELECT '?', :a -- :b\n/* ? */"` | `("SELECT '?', ? -- :b\n/* ? */", 1)` |
| Mixed positional and named | `"SELECT ?, :a"` with params | `Err(ProgrammingError)` |
| Missing named key | `"SELECT :id"` with `{}` | `Err(ProgrammingError)` |
| Reject `str` container | `params = "abc"` | `Err(ProgrammingError)` |
| `NaN` float | `float("nan")` | `Err(DataError)` |

## Verification

Check Rust 2024 formatting. Compiled tests run in `t15`.

```bash
rustfmt --edition 2024 --check src/rs/vertebra-sybase/src/params.rs
```

## Acceptance Criteria

- [ ] `rewrite_sybase_placeholders` preserves `@@` ASE globals, literals, identifiers, and comments.
- [ ] `bytearray` extraction uses `pyo3::sync::critical_section::with_critical_section`.
- [ ] Parameter count mismatches, missing keys, and non-finite floats raise canonical errors.
- [ ] Inline `#[cfg(test)] mod tests` covers all eight matrix rows.
