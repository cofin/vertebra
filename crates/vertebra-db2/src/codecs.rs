//! IBM Db2 DRDA SQL type taxonomy, column metadata, cell/parameter value enums, upstream value
//! conversions, temporal text parsers, and `?` placeholder counting.

use chrono::{Datelike, NaiveDate, NaiveDateTime, NaiveTime, Timelike};

use crate::errors::Db2Error;

/// Canonical IBM Db2 LUW SQL column type derived from DRDA SQLDA metadata.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Db2SqlType {
    Boolean,
    SmallInt,
    Integer,
    BigInt,
    Real,
    Double,
    Decimal { precision: u8, scale: u8 },
    DecFloat,
    Char,
    VarChar,
    Graphic,
    VarGraphic,
    Clob,
    DbClob,
    Binary,
    VarBinary,
    Blob,
    Date,
    Time,
    Timestamp { scale: u8 },
    Xml,
    Unknown(u16),
}

impl Db2SqlType {
    /// Human-readable SQL type name for PEP 249 `cursor.description`.
    pub const fn type_name(self) -> &'static str {
        match self {
            Self::Boolean => "BOOLEAN",
            Self::SmallInt => "SMALLINT",
            Self::Integer => "INTEGER",
            Self::BigInt => "BIGINT",
            Self::Real => "REAL",
            Self::Double => "DOUBLE",
            Self::Decimal { .. } => "DECIMAL",
            Self::DecFloat => "DECFLOAT",
            Self::Char => "CHAR",
            Self::VarChar => "VARCHAR",
            Self::Graphic => "GRAPHIC",
            Self::VarGraphic => "VARGRAPHIC",
            Self::Clob => "CLOB",
            Self::DbClob => "DBCLOB",
            Self::Binary => "BINARY",
            Self::VarBinary => "VARBINARY",
            Self::Blob => "BLOB",
            Self::Date => "DATE",
            Self::Time => "TIME",
            Self::Timestamp { .. } => "TIMESTAMP",
            Self::Xml => "XML",
            Self::Unknown(_) => "UNKNOWN",
        }
    }
}

/// Metadata for one result column returned by a DRDA query.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Db2ColumnMeta {
    pub name: String,
    pub sql_type: Db2SqlType,
    pub nullable: bool,
    pub display_size: Option<usize>,
    pub precision: Option<u8>,
    pub scale: Option<u8>,
}

impl Db2ColumnMeta {
    /// Build [`Db2ColumnMeta`] from an upstream DRDA [`ColumnDescription`].
    pub fn from_upstream(col: &justybase_db2::network::ddm::ColumnDescription) -> Self {
        Self::from_upstream_with_casing(col, false)
    }

    /// Build [`Db2ColumnMeta`] from an upstream DRDA [`ColumnDescription`], folding ASCII
    /// column names to lowercase when `lowercase` is enabled.
    pub fn from_upstream_with_casing(
        col: &justybase_db2::network::ddm::ColumnDescription,
        lowercase: bool,
    ) -> Self {
        let sql_type = db2_sql_type_from_drda(col.sql_type, col.length, col.precision, col.scale);
        let display_size = usize::try_from(col.length).ok().filter(|&n| n > 0);
        let precision = match sql_type {
            Db2SqlType::Decimal { precision, .. } => Some(precision),
            _ => u8::try_from(col.precision).ok().filter(|&p| p > 0),
        };
        let scale = match sql_type {
            Db2SqlType::Decimal { scale, .. } | Db2SqlType::Timestamp { scale } => Some(scale),
            _ => u8::try_from(col.scale).ok().filter(|&s| s > 0),
        };
        Self {
            name: if lowercase {
                col.name.to_ascii_lowercase()
            } else {
                col.name.clone()
            },
            sql_type,
            nullable: col.nullable,
            display_size,
            precision,
            scale,
        }
    }
}

/// Owned decoded Db2 result cell value.
#[derive(Clone, Debug, PartialEq)]
pub enum Db2CellValue {
    Null,
    Bool(bool),
    Int64(i64),
    Float64(f64),
    Decimal(String),
    String(String),
    Bytes(Vec<u8>),
    Date(NaiveDate),
    Time(NaiveTime),
    Timestamp(NaiveDateTime),
    Lob(justybase_db2::Db2LobValue),
}

/// Owned positional bind parameter value (`?`).
#[derive(Clone, Debug, PartialEq)]
pub enum Db2Param {
    Null,
    Bool(bool),
    Int64(i64),
    Float64(f64),
    Decimal(String),
    String(String),
    Bytes(Vec<u8>),
    Date(NaiveDate),
    Time(NaiveTime),
    Timestamp(NaiveDateTime),
}

/// Map a DRDA SQLDA type code, length, precision, and scale to [`Db2SqlType`].
pub fn db2_sql_type_from_drda(
    sql_type: u16,
    length: u64,
    precision: u16,
    scale: u16,
) -> Db2SqlType {
    let base = sql_type & 0xfffe;
    match base {
        384 => Db2SqlType::Date,
        388 => Db2SqlType::Time,
        392 => Db2SqlType::Timestamp {
            scale: u8::try_from(scale).unwrap_or(6),
        },
        404 => Db2SqlType::Blob,
        408 => Db2SqlType::Clob,
        412 => Db2SqlType::DbClob,
        448 | 456 => Db2SqlType::VarChar,
        452 => Db2SqlType::Char,
        464 | 472 => Db2SqlType::VarGraphic,
        468 => Db2SqlType::Graphic,
        480 => {
            if length == 4 {
                Db2SqlType::Real
            } else {
                Db2SqlType::Double
            }
        }
        484 | 504 => Db2SqlType::Decimal {
            precision: u8::try_from(precision).unwrap_or(31),
            scale: u8::try_from(scale).unwrap_or(0),
        },
        492 => Db2SqlType::BigInt,
        496 => Db2SqlType::Integer,
        500 => Db2SqlType::SmallInt,
        908 => Db2SqlType::VarBinary,
        912 => Db2SqlType::Binary,
        988 => Db2SqlType::Xml,
        996 => Db2SqlType::DecFloat,
        2436 => Db2SqlType::Boolean,
        other => Db2SqlType::Unknown(other),
    }
}

/// Parse a Db2 `DATE` text representation (`YYYY-MM-DD`, `MM/DD/YYYY`, or `DD.MM.YYYY`).
pub(crate) fn parse_db2_date(raw: &str, col_name: &str) -> Result<NaiveDate, Db2Error> {
    let trimmed = raw.trim();
    for fmt in ["%Y-%m-%d", "%m/%d/%Y", "%d.%m.%Y"] {
        if let Ok(date) = NaiveDate::parse_from_str(trimmed, fmt) {
            return Ok(date);
        }
    }
    Err(Db2Error::data(format!(
        "malformed Db2 DATE value `{trimmed}` in column `{col_name}`"
    )))
}

/// Parse a Db2 `TIME` text representation (`HH:MM:SS[.f]` or `HH.MM.SS[.f]`).
pub(crate) fn parse_db2_time(raw: &str, col_name: &str) -> Result<NaiveTime, Db2Error> {
    let trimmed = raw.trim();
    for fmt in ["%H:%M:%S%.f", "%H:%M:%S", "%H.%M.%S%.f", "%H.%M.%S"] {
        if let Ok(time) = NaiveTime::parse_from_str(trimmed, fmt) {
            return Ok(time);
        }
    }
    Err(Db2Error::data(format!(
        "malformed Db2 TIME value `{trimmed}` in column `{col_name}`"
    )))
}

fn truncate_timestamp_fraction(trimmed: &str) -> std::borrow::Cow<'_, str> {
    let bytes = trimmed.as_bytes();
    if bytes.len() <= 29 {
        return std::borrow::Cow::Borrowed(trimmed);
    }
    if let Some(dot_idx) = trimmed.rfind('.') {
        let frac = &trimmed[dot_idx + 1..];
        if frac.len() > 9 && frac.bytes().all(|b| b.is_ascii_digit()) {
            let mut shortened = String::with_capacity(dot_idx + 1 + 9);
            shortened.push_str(&trimmed[..dot_idx + 1]);
            shortened.push_str(&frac[..9]);
            return std::borrow::Cow::Owned(shortened);
        }
    }
    std::borrow::Cow::Borrowed(trimmed)
}

/// Parse a Db2 `TIMESTAMP` text representation (`YYYY-MM-DD-HH.MM.SS[.ffffff]` or ISO forms).
pub(crate) fn parse_db2_timestamp(raw: &str, col_name: &str) -> Result<NaiveDateTime, Db2Error> {
    let trimmed = raw.trim();
    let normalized = truncate_timestamp_fraction(trimmed);
    let candidate = normalized.as_ref();
    for fmt in [
        "%Y-%m-%d-%H.%M.%S%.f",
        "%Y-%m-%d-%H.%M.%S",
        "%Y-%m-%d %H:%M:%S%.f",
        "%Y-%m-%d %H:%M:%S",
        "%Y-%m-%dT%H:%M:%S%.f",
        "%Y-%m-%dT%H:%M:%S",
        "%Y-%m-%d %H.%M.%S%.f",
        "%Y-%m-%d %H.%M.%S",
    ] {
        if let Ok(dt) = NaiveDateTime::parse_from_str(candidate, fmt) {
            return Ok(dt);
        }
    }
    Err(Db2Error::data(format!(
        "malformed Db2 TIMESTAMP value `{trimmed}` in column `{col_name}`"
    )))
}

/// Convert a borrowed upstream [`justybase_db2::Db2ValueRef`] into an owned [`Db2CellValue`].
pub fn cell_from_upstream(
    value: &justybase_db2::Db2ValueRef<'_>,
    column: &Db2ColumnMeta,
) -> Result<Db2CellValue, Db2Error> {
    match value {
        justybase_db2::Db2ValueRef::Null => Ok(Db2CellValue::Null),
        justybase_db2::Db2ValueRef::Boolean(b) => Ok(Db2CellValue::Bool(*b)),
        justybase_db2::Db2ValueRef::Integer(i) => Ok(Db2CellValue::Int64(*i)),
        justybase_db2::Db2ValueRef::Float(f) => Ok(Db2CellValue::Float64(*f)),
        justybase_db2::Db2ValueRef::Decimal(s) => Ok(Db2CellValue::Decimal((*s).to_string())),
        justybase_db2::Db2ValueRef::Text(s) => match column.sql_type {
            Db2SqlType::Date => Ok(Db2CellValue::Date(parse_db2_date(s, &column.name)?)),
            Db2SqlType::Time => Ok(Db2CellValue::Time(parse_db2_time(s, &column.name)?)),
            Db2SqlType::Timestamp { .. } => Ok(Db2CellValue::Timestamp(parse_db2_timestamp(
                s,
                &column.name,
            )?)),
            Db2SqlType::Decimal { .. } | Db2SqlType::DecFloat => {
                Ok(Db2CellValue::Decimal((*s).to_string()))
            }
            _ => Ok(Db2CellValue::String((*s).to_string())),
        },
        justybase_db2::Db2ValueRef::Bytes(b) => Ok(Db2CellValue::Bytes((*b).to_vec())),
        justybase_db2::Db2ValueRef::Lob(lob) => Ok(Db2CellValue::Lob(*lob)),
        justybase_db2::Db2ValueRef::ProgressiveLobReference { .. } => {
            Err(Db2Error::not_supported(format!(
                "progressive LOB reference in column `{}` is not supported for row materialization; use stream_lob",
                column.name
            )))
        }
    }
}

/// Convert a local [`Db2Param`] into an upstream [`justybase_db2::Db2Value`].
pub fn param_to_upstream(param: &Db2Param) -> justybase_db2::Db2Value {
    match param {
        Db2Param::Null => justybase_db2::Db2Value::Null,
        Db2Param::Bool(b) => justybase_db2::Db2Value::Boolean(*b),
        Db2Param::Int64(i) => justybase_db2::Db2Value::Integer(*i),
        Db2Param::Float64(f) => justybase_db2::Db2Value::Float(*f),
        Db2Param::Decimal(s) => justybase_db2::Db2Value::Decimal(s.clone()),
        Db2Param::String(s) => justybase_db2::Db2Value::Text(s.clone()),
        Db2Param::Bytes(b) => justybase_db2::Db2Value::Bytes(b.clone()),
        Db2Param::Date(d) => justybase_db2::Db2Value::Text(format!(
            "{:04}-{:02}-{:02}",
            d.year(),
            d.month(),
            d.day()
        )),
        Db2Param::Time(t) => justybase_db2::Db2Value::Text(format!(
            "{:02}:{:02}:{:02}",
            t.hour(),
            t.minute(),
            t.second()
        )),
        Db2Param::Timestamp(dt) => {
            let micros = dt.nanosecond() / 1_000;
            justybase_db2::Db2Value::Text(format!(
                "{:04}-{:02}-{:02} {:02}:{:02}:{:02}.{micros:06}",
                dt.year(),
                dt.month(),
                dt.day(),
                dt.hour(),
                dt.minute(),
                dt.second(),
            ))
        }
    }
}

/// Count unquoted `?` positional parameter markers in a SQL statement, skipping single-quoted
/// literals (with `''` escapes), double-quoted identifiers (with `""` escapes), `--` line
/// comments, and `/* ... */` block comments.
pub fn count_qmark_placeholders(sql: &str) -> usize {
    let bytes = sql.as_bytes();
    let len = bytes.len();
    let mut i = 0usize;
    let mut count = 0usize;

    while i < len {
        match bytes[i] {
            b'\'' => {
                i += 1;
                while i < len {
                    if bytes[i] == b'\'' {
                        if i + 1 < len && bytes[i + 1] == b'\'' {
                            i += 2;
                        } else {
                            i += 1;
                            break;
                        }
                    } else {
                        i += 1;
                    }
                }
            }
            b'"' => {
                i += 1;
                while i < len {
                    if bytes[i] == b'"' {
                        if i + 1 < len && bytes[i + 1] == b'"' {
                            i += 2;
                        } else {
                            i += 1;
                            break;
                        }
                    } else {
                        i += 1;
                    }
                }
            }
            b'-' if i + 1 < len && bytes[i + 1] == b'-' => {
                i += 2;
                while i < len && bytes[i] != b'\n' {
                    i += 1;
                }
            }
            b'/' if i + 1 < len && bytes[i + 1] == b'*' => {
                i += 2;
                while i + 1 < len {
                    if bytes[i] == b'*' && bytes[i + 1] == b'/' {
                        i += 2;
                        break;
                    }
                    i += 1;
                }
                if i + 1 == len {
                    i = len;
                }
            }
            b'?' => {
                count += 1;
                i += 1;
            }
            _ => {
                i += 1;
            }
        }
    }

    count
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::errors::Db2ErrorKind;

    fn col(name: &str, sql_type: Db2SqlType) -> Db2ColumnMeta {
        Db2ColumnMeta {
            name: name.to_string(),
            sql_type,
            nullable: true,
            display_size: None,
            precision: None,
            scale: None,
        }
    }

    #[test]
    fn test_db2_sql_type_from_drda_matrix() {
        assert_eq!(db2_sql_type_from_drda(384, 10, 0, 0), Db2SqlType::Date);
        assert_eq!(db2_sql_type_from_drda(385, 10, 0, 0), Db2SqlType::Date);
        assert_eq!(db2_sql_type_from_drda(388, 8, 0, 0), Db2SqlType::Time);
        assert_eq!(
            db2_sql_type_from_drda(393, 26, 0, 6),
            Db2SqlType::Timestamp { scale: 6 }
        );
        assert_eq!(db2_sql_type_from_drda(404, 0, 0, 0), Db2SqlType::Blob);
        assert_eq!(db2_sql_type_from_drda(409, 0, 0, 0), Db2SqlType::Clob);
        assert_eq!(db2_sql_type_from_drda(412, 0, 0, 0), Db2SqlType::DbClob);
        assert_eq!(db2_sql_type_from_drda(448, 255, 0, 0), Db2SqlType::VarChar);
        assert_eq!(db2_sql_type_from_drda(457, 255, 0, 0), Db2SqlType::VarChar);
        assert_eq!(db2_sql_type_from_drda(452, 10, 0, 0), Db2SqlType::Char);
        assert_eq!(
            db2_sql_type_from_drda(464, 100, 0, 0),
            Db2SqlType::VarGraphic
        );
        assert_eq!(
            db2_sql_type_from_drda(473, 100, 0, 0),
            Db2SqlType::VarGraphic
        );
        assert_eq!(db2_sql_type_from_drda(468, 10, 0, 0), Db2SqlType::Graphic);
        assert_eq!(db2_sql_type_from_drda(480, 4, 0, 0), Db2SqlType::Real);
        assert_eq!(db2_sql_type_from_drda(481, 8, 0, 0), Db2SqlType::Double);
        assert_eq!(
            db2_sql_type_from_drda(484, 0, 18, 4),
            Db2SqlType::Decimal {
                precision: 18,
                scale: 4
            }
        );
        assert_eq!(
            db2_sql_type_from_drda(505, 0, 10, 2),
            Db2SqlType::Decimal {
                precision: 10,
                scale: 2
            }
        );
        assert_eq!(db2_sql_type_from_drda(492, 8, 0, 0), Db2SqlType::BigInt);
        assert_eq!(db2_sql_type_from_drda(497, 4, 0, 0), Db2SqlType::Integer);
        assert_eq!(db2_sql_type_from_drda(500, 2, 0, 0), Db2SqlType::SmallInt);
        assert_eq!(db2_sql_type_from_drda(908, 64, 0, 0), Db2SqlType::VarBinary);
        assert_eq!(db2_sql_type_from_drda(913, 16, 0, 0), Db2SqlType::Binary);
        assert_eq!(db2_sql_type_from_drda(988, 0, 0, 0), Db2SqlType::Xml);
        assert_eq!(db2_sql_type_from_drda(996, 16, 0, 0), Db2SqlType::DecFloat);
        assert_eq!(db2_sql_type_from_drda(2436, 1, 0, 0), Db2SqlType::Boolean);
        assert_eq!(
            db2_sql_type_from_drda(9999, 0, 0, 0),
            Db2SqlType::Unknown(9998)
        );
    }

    #[test]
    fn test_cell_from_upstream_parses_temporal_text() {
        let d = cell_from_upstream(
            &justybase_db2::Db2ValueRef::Text("2026-12-08"),
            &col("d", Db2SqlType::Date),
        )
        .expect("date");
        assert_eq!(
            d,
            Db2CellValue::Date(NaiveDate::from_ymd_opt(2026, 12, 8).expect("valid date"))
        );

        let t = cell_from_upstream(
            &justybase_db2::Db2ValueRef::Text("14.30.05"),
            &col("t", Db2SqlType::Time),
        )
        .expect("db2 dotted time");
        assert_eq!(
            t,
            Db2CellValue::Time(NaiveTime::from_hms_opt(14, 30, 5).expect("valid time"))
        );

        let ts_db2 = cell_from_upstream(
            &justybase_db2::Db2ValueRef::Text("2026-12-08-14.30.05.123456"),
            &col("ts", Db2SqlType::Timestamp { scale: 6 }),
        )
        .expect("db2 timestamp");
        let expected_ts = NaiveDate::from_ymd_opt(2026, 12, 8)
            .expect("d")
            .and_hms_micro_opt(14, 30, 5, 123_456)
            .expect("ts");
        assert_eq!(ts_db2, Db2CellValue::Timestamp(expected_ts));

        let ts_iso = cell_from_upstream(
            &justybase_db2::Db2ValueRef::Text("2026-12-08T14:30:05.123456"),
            &col("ts", Db2SqlType::Timestamp { scale: 6 }),
        )
        .expect("iso timestamp");
        assert_eq!(ts_iso, Db2CellValue::Timestamp(expected_ts));

        let bad = cell_from_upstream(
            &justybase_db2::Db2ValueRef::Text("not-a-date"),
            &col("created_at", Db2SqlType::Date),
        )
        .expect_err("bad date");
        assert_eq!(bad.kind, Db2ErrorKind::Data);
        assert!(bad.message.contains("created_at"));
    }

    #[test]
    fn test_cell_from_upstream_widens_integer_and_copies_lob_metadata() {
        let int_val = cell_from_upstream(
            &justybase_db2::Db2ValueRef::Integer(42),
            &col("n", Db2SqlType::SmallInt),
        )
        .expect("int");
        assert_eq!(int_val, Db2CellValue::Int64(42));

        let float_val = cell_from_upstream(
            &justybase_db2::Db2ValueRef::Float(3.5),
            &col("f", Db2SqlType::Real),
        )
        .expect("float");
        assert_eq!(float_val, Db2CellValue::Float64(3.5));

        let unknown_val = cell_from_upstream(
            &justybase_db2::Db2ValueRef::Text("opaque"),
            &col("u", Db2SqlType::Unknown(7776)),
        )
        .expect("unknown text");
        assert_eq!(unknown_val, Db2CellValue::String("opaque".to_string()));
    }

    #[test]
    fn test_cell_from_upstream_rejects_progressive_reference() {
        let err = cell_from_upstream(
            &justybase_db2::Db2ValueRef::ProgressiveLobReference {
                length: 1024,
                reference: 7,
            },
            &col("payload", Db2SqlType::Blob),
        )
        .expect_err("progressive lob ref");
        assert_eq!(err.kind, Db2ErrorKind::NotSupported);
        assert!(err.message.contains("payload"));
    }

    #[test]
    fn test_param_to_upstream_binds_temporals_as_text() {
        let d = NaiveDate::from_ymd_opt(2026, 1, 15).expect("date");
        assert_eq!(
            param_to_upstream(&Db2Param::Date(d)),
            justybase_db2::Db2Value::Text("2026-01-15".to_string())
        );

        let t = NaiveTime::from_hms_nano_opt(9, 8, 7, 123_456_789).expect("time");
        assert_eq!(
            param_to_upstream(&Db2Param::Time(t)),
            justybase_db2::Db2Value::Text("09:08:07".to_string())
        );

        let ts = d.and_hms_nano_opt(9, 8, 7, 123_456_789).expect("ts");
        assert_eq!(
            param_to_upstream(&Db2Param::Timestamp(ts)),
            justybase_db2::Db2Value::Text("2026-01-15 09:08:07.123456".to_string())
        );

        assert_eq!(
            param_to_upstream(&Db2Param::Decimal("12.34".to_string())),
            justybase_db2::Db2Value::Decimal("12.34".to_string())
        );
        assert_eq!(
            param_to_upstream(&Db2Param::Int64(-7)),
            justybase_db2::Db2Value::Integer(-7)
        );
    }

    #[test]
    fn test_count_qmark_skips_literals_identifiers_and_comments() {
        let sql = r#"
            SELECT '?' AS "col?name", 'it''s ?' -- comment ?
            /* block ? comment */
            FROM t WHERE a = ? AND b = ? AND c = '?'
        "#;
        assert_eq!(count_qmark_placeholders(sql), 2);
        assert_eq!(
            count_qmark_placeholders("SELECT 1 FROM SYSIBM.SYSDUMMY1"),
            0
        );
        assert_eq!(count_qmark_placeholders("SELECT ? /* unterminated ?"), 1);
    }
}
