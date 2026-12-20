//! Encode DuckDB rows on the worker before reattaching to Python.
use arrow_array::temporal_conversions as time;
use duckdb::types::{TimeUnit, Value as DuckValue};
use vertebra_db::wire_encode::{
    RowWireEncoder, WireCell, WireCellSink, WireOutputFormat, encode_rows, validate_json,
    write_json_cell,
};

use crate::inner::ColumnHint;

pub(crate) struct DuckRowsWireEncoder<'a> {
    columns: &'a [String],
    rows: &'a [Vec<DuckValue>],
    column_hints: &'a [ColumnHint],
}

impl DuckRowsWireEncoder<'_> {
    fn encode_row_with<S: WireCellSink + ?Sized>(
        &self,
        row_idx: usize,
        sink: &mut S,
    ) -> Result<(), String> {
        for (idx, value) in self.rows[row_idx].iter().enumerate() {
            if let DuckValue::Text(text) = value
                && self.column_hints.get(idx) == Some(&ColumnHint::Json)
            {
                // DuckDB accepts extensions to JSON such as NaN.
                sink.write_cell(idx, WireCell::JsonText(text.as_bytes()))?;
            } else {
                emit(value, |cell| sink.write_cell(idx, cell))?;
            }
        }
        Ok(())
    }
}

impl RowWireEncoder for DuckRowsWireEncoder<'_> {
    fn column_names(&self) -> &[String] {
        self.columns
    }

    fn row_count(&self) -> usize {
        self.rows.len()
    }

    fn encode_row(&self, row_idx: usize, sink: &mut dyn WireCellSink) -> Result<(), String> {
        self.encode_row_with(row_idx, sink)
    }

    fn encode_row_into<S: WireCellSink>(&self, row_idx: usize, sink: &mut S) -> Result<(), String> {
        self.encode_row_with(row_idx, sink)
    }
}

pub(crate) fn encode_duck_rows(
    columns: &[String],
    rows: &[Vec<DuckValue>],
    column_hints: &[ColumnHint],
    format: WireOutputFormat,
) -> Result<Vec<u8>, String> {
    encode_rows(
        &DuckRowsWireEncoder {
            columns,
            rows,
            column_hints,
        },
        format,
    )
}

/// Only an absent row returns None. SQL NULL produces the JSON literal null.
pub(crate) fn extract_raw_json_value(
    mut rows: Vec<Vec<DuckValue>>,
    col_count: usize,
) -> Result<Option<Vec<u8>>, String> {
    if col_count != 1 || rows.len() > 1 {
        return Err("Expected one column and at most one row for a JSON value".into());
    }
    let Some(mut row) = rows.pop() else {
        return Ok(None);
    };
    let data = match row.pop() {
        Some(DuckValue::Text(text)) => {
            validate_json(text.as_bytes())?;
            text.into_bytes()
        }
        Some(value) => {
            let mut data = Vec::new();
            write_nested(&mut data, &value)?;
            data
        }
        None => return Err("Expected one JSON column".into()),
    };
    Ok(Some(data))
}

fn emit(
    value: &DuckValue,
    write: impl FnOnce(WireCell<'_>) -> Result<(), String>,
) -> Result<(), String> {
    let text;
    let mut json;
    let cell = match value {
        DuckValue::Null => WireCell::Null,
        DuckValue::Boolean(v) => WireCell::Bool(*v),
        DuckValue::TinyInt(v) => WireCell::I64(i64::from(*v)),
        DuckValue::SmallInt(v) => WireCell::I64(i64::from(*v)),
        DuckValue::Int(v) => WireCell::I64(i64::from(*v)),
        DuckValue::BigInt(v) => WireCell::I64(*v),
        DuckValue::UTinyInt(v) => WireCell::U64(u64::from(*v)),
        DuckValue::USmallInt(v) => WireCell::U64(u64::from(*v)),
        DuckValue::UInt(v) => WireCell::U64(u64::from(*v)),
        DuckValue::UBigInt(v) => WireCell::U64(*v),
        DuckValue::HugeInt(v) => {
            if let Ok(i) = i64::try_from(*v) {
                WireCell::I64(i)
            } else if let Ok(i) = u64::try_from(*v) {
                WireCell::U64(i)
            } else {
                text = v.to_string();
                WireCell::DecimalStr(&text)
            }
        }
        DuckValue::UHugeInt(v) => {
            if let Ok(i) = u64::try_from(*v) {
                WireCell::U64(i)
            } else {
                text = v.to_string();
                WireCell::DecimalStr(&text)
            }
        }
        DuckValue::Float(v) => WireCell::F64(f64::from(*v)),
        DuckValue::Double(v) => WireCell::F64(*v),
        DuckValue::Decimal(v) => {
            text = v.to_string();
            WireCell::DecimalStr(&text)
        }
        // DuckDB's default Arrow export represents UUID as canonical text.
        DuckValue::Text(s) | DuckValue::Enum(s) => WireCell::Str(s),
        DuckValue::Blob(bytes) | DuckValue::Geometry(bytes) => WireCell::Bytes(bytes),
        DuckValue::Date32(days) => {
            let date = time::date32_to_datetime(*days).ok_or("DuckDB date out of range")?;
            text = date.date().to_string();
            WireCell::DateIso(&text)
        }
        DuckValue::Time64(unit, raw) => {
            let time = match unit {
                TimeUnit::Second => i32::try_from(*raw).ok().and_then(time::time32s_to_time),
                TimeUnit::Millisecond => i32::try_from(*raw).ok().and_then(time::time32ms_to_time),
                TimeUnit::Microsecond => time::time64us_to_time(*raw),
                TimeUnit::Nanosecond => time::time64ns_to_time(*raw),
            }
            .ok_or("DuckDB time out of range")?;
            text = time.to_string();
            WireCell::DateIso(&text)
        }
        DuckValue::Timestamp(unit, raw) => {
            let timestamp = match unit {
                TimeUnit::Second => time::timestamp_s_to_datetime(*raw),
                TimeUnit::Millisecond => time::timestamp_ms_to_datetime(*raw),
                TimeUnit::Microsecond => time::timestamp_us_to_datetime(*raw),
                TimeUnit::Nanosecond => time::timestamp_ns_to_datetime(*raw),
            }
            .ok_or("DuckDB timestamp out of range")?;
            text = format!("{timestamp:?}");
            WireCell::DateIso(&text)
        }
        DuckValue::Interval {
            months,
            days,
            nanos,
        } => {
            text = format!(r#"{{"months":{months},"days":{days},"nanos":{nanos}}}"#);
            WireCell::RawJson(text.as_bytes())
        }
        DuckValue::List(_) | DuckValue::Array(_) | DuckValue::Struct(_) | DuckValue::Map(_) => {
            json = Vec::new();
            write_nested(&mut json, value)?;
            WireCell::RawJson(&json)
        }
        DuckValue::Union(inner) => return emit(inner, write),
        _ => return Err("Unsupported DuckDB wire type".into()),
    };
    write(cell)
}

fn write_nested(out: &mut Vec<u8>, value: &DuckValue) -> Result<(), String> {
    match value {
        DuckValue::List(items) | DuckValue::Array(items) => {
            out.push(b'[');
            for (idx, item) in items.iter().enumerate() {
                if idx != 0 {
                    out.push(b',');
                }
                write_nested(out, item)?;
            }
            out.push(b']');
        }
        DuckValue::Struct(fields) => {
            out.push(b'{');
            for (idx, (name, item)) in fields.iter().enumerate() {
                if idx != 0 {
                    out.push(b',');
                }
                write_json_cell(out, WireCell::Str(name))?;
                out.push(b':');
                write_nested(out, item)?;
            }
            out.push(b'}');
        }
        DuckValue::Map(entries) => {
            out.push(b'{');
            for (idx, (key, item)) in entries.iter().enumerate() {
                if idx != 0 {
                    out.push(b',');
                }
                emit(key, |cell| match cell {
                    WireCell::Bool(_) | WireCell::I64(_) | WireCell::U64(_) | WireCell::F64(_) => {
                        out.push(b'"');
                        write_json_cell(out, cell)?;
                        out.push(b'"');
                        Ok(())
                    }
                    WireCell::Null | WireCell::RawJson(_) | WireCell::JsonText(_) => {
                        Err("DuckDB map keys must be scalars".into())
                    }
                    _ => write_json_cell(out, cell),
                })?;
                out.push(b':');
                write_nested(out, item)?;
            }
            out.push(b'}');
        }
        DuckValue::Union(inner) => return write_nested(out, inner),
        _ => return emit(value, |cell| write_json_cell(out, cell)),
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::AtomicBool;

    use duckdb::Connection;

    use super::*;
    use crate::exec::query_rows_on_conn;
    use crate::inner::BoundParams;
    use WireOutputFormat::{JsonBytes, MsgPackBytes};

    #[test]
    fn test_duck_wire_encode_json_and_msgpack_all_types() {
        let mut conn = Connection::open_in_memory().unwrap();
        let sql = r#"SELECT true AS b, -1 AS i, 3::UBIGINT AS u, 1.5::DOUBLE AS f,
            NULL AS n, 'abc'::BLOB AS bin, '12345678-1234-5678-1234-567812345678'::UUID AS id,
            '{"x" : 1}'::JSON AS j, '{}' AS txt, 12.30::DECIMAL(4,2) AS d,
            DATE '1970-01-02' AS day, TIME '10:15:00' AS t,
            TIMESTAMP '2025-01-01 10:15:00' AS ts, [{'x': 1}] AS l, MAP([1], ['a']) AS m"#;
        let result = query_rows_on_conn(
            &mut conn,
            sql,
            &BoundParams::Empty,
            &Arc::new(AtomicBool::new(false)),
            true,
        )
        .unwrap();
        let encode = |format| {
            encode_duck_rows(&result.columns, &result.rows, &result.column_hints, format).unwrap()
        };
        assert_eq!(
            String::from_utf8(encode(JsonBytes)).unwrap(),
            concat!(
                r#"[{"b":true,"i":-1,"u":3,"f":1.5,"n":null,"bin":"YWJj","#,
                r#""id":"12345678-1234-5678-1234-567812345678","j":{"x" : 1},"txt":"{}","#,
                r#""d":"12.30","day":"1970-01-02","t":"10:15:00","ts":"2025-01-01T10:15:00","#,
                r#""l":[{"x":1}],"m":{"1":"a"}}]"#
            )
        );
        let mp = encode(MsgPackBytes);
        assert!(mp.starts_with(b"\x91\x8f\xa1b\xc3\xa1i\xff\xa1u\x03"));
        assert!(mp.windows(8).any(|part| part == b"\xa3bin\xc4\x03ab"));
        assert!(mp.windows(6).any(|part| part == b"\xa1j\x81\xa1x\x01"));
        assert_eq!(encode_duck_rows(&[], &[], &[], JsonBytes).unwrap(), b"[]");
        assert_eq!(
            encode_duck_rows(&[], &[], &[], MsgPackBytes).unwrap(),
            [0x90]
        );
    }

    #[test]
    fn raw_value_preserves_text_and_rejects_invalid_json() {
        let text = String::from(" [1.00] ");
        let ptr = text.as_ptr();
        let row = vec![DuckValue::Text(text)];
        let encoded = extract_raw_json_value(vec![row], 1).unwrap().unwrap();
        assert_eq!(encoded, b" [1.00] ");
        assert_eq!(encoded.as_ptr(), ptr);
        assert_eq!(extract_raw_json_value(vec![], 1).unwrap(), None);
        assert_eq!(
            extract_raw_json_value(vec![vec![DuckValue::Null]], 1)
                .unwrap()
                .unwrap(),
            b"null"
        );
        assert!(extract_raw_json_value(vec![vec![DuckValue::Null; 2]], 2).is_err());
        assert!(
            extract_raw_json_value(vec![vec![DuckValue::Null], vec![DuckValue::Null]], 1).is_err()
        );
        let rows = vec![vec![DuckValue::Text("true,false".into())]];
        for format in [JsonBytes, MsgPackBytes] {
            assert!(encode_duck_rows(&["j".into()], &rows, &[ColumnHint::Json], format).is_err());
        }
        assert!(extract_raw_json_value(rows, 1).is_err());
    }
}
