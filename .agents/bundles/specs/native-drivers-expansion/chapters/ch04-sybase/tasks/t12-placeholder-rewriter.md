---
type: Task
id: "ch04-sybase:t12"
chapter_id: ch04-sybase
title: "Implement the Sybase placeholder rewriter and SybaseParam"
description: "Create params.rs defining SybaseParam and rewriting ?, :name, and @name placeholders to positional ? markers outside literals and comments."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch04-sybase:t05"
  - "ch04-sybase:t09"
read_set:
  - "src/rs/vertebra-mssql/src/params.rs:1-100"
files:
  - src/rs/vertebra-sybase/src/params.rs
  - src/rs/vertebra-sybase/src/lib.rs
tests:
  - src/rs/vertebra-sybase/src/params.rs
estimated_loc: 240
plan_revision: 4
plan_commit: a75234db
last_reviewed_commit: null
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
updated_at: "2026-12-06T03:45:00Z"
commit: null
sources:
  - id: mssql-params
    resource: src/rs/vertebra-mssql/src/params.rs
    title: "Reference Python parameter conversion"
tags:
  - sybase
  - rust
  - params
  - sql
---

# Implement the Sybase placeholder rewriter and SybaseParam

## Objective & Scope Boundary

Rewrite SQL placeholders for `TDS_DYNAMIC` and define the parameter value enum, with inline tests. Add `mod params;` to `lib.rs`. Python value conversion lands in `t13`. [^mssql-params]

## Bounded Read Manifest

- `src/rs/vertebra-mssql/src/params.rs:1-100`

## Contracts & Edge Cases

- `pub enum SybaseParam`: `Null`, `Bool`, `Int64`, `Float64`, `Decimal(SybaseDecimal)`, `String`, `Bytes`, `Date`, `Time`, `DateTime`.
- `pub struct RewrittenSql { pub sql: String, pub param_count: usize, pub named_order: Vec<String>, pub has_positional: bool }`.
- `pub fn rewrite_sybase_sql(sql: &str) -> RewrittenSql` and `pub fn rewrite_sybase_placeholders(sql: &str) -> (String, usize)`:
  - One pass that skips single-quoted literals (doubled `''`), double-quoted identifiers, bracketed identifiers, `--` line comments, and `/* */` block comments.
  - Positional `?` passes through and counts.
  - `:ident` and single `@ident` become `?` and record `ident`; `@@spid`, `@@version`, and other `@@` globals stay unchanged.
- `pub fn ensure_single_style(rewritten: &RewrittenSql) -> Result<(), SybaseError>` rejects mixed positional and named markers with `SybaseError::programming`.

## Test Matrix

| Case | Input | Expected Output / Error |
| --- | --- | --- |
| Positional | `"SELECT ? + ?"` | `("SELECT ? + ?", 2)` |
| Named | `"WHERE id = :id AND n = @name"` | `?` twice, `["id", "name"]` |
| Globals kept | `"SELECT @@version, :x"` | `("SELECT @@version, ?", 1)` |
| Literals and comments | `"SELECT '?', :a -- :b\n/* ? */"` | Only `:a` rewritten |
| Mixed styles | `"SELECT ?, :a"` | `Err(Programming)` |

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-sybase --lib params:: --quiet
```

## Acceptance Criteria

- [ ] The rewriter preserves `@@` globals, literals, quoted identifiers, and comments.
- [ ] `cargo test --lib params::` passes with all five matrix rows.

[^mssql-params]: `src/rs/vertebra-mssql/src/params.rs` — Reference Python parameter conversion.
