//! Encode decoded PostgreSQL results without projecting cells through Python.

use serde_json::json;
use vertebra_db::civil::{format_iso_date, format_iso_time_us, format_iso_timestamp_us};
use vertebra_db::wire_encode::{
    RowWireEncoder, WireCell, WireCellSink, WireOutputFormat, encode_rows, validate_json,
    write_json_cell,
};

use crate::python_values::{
    MICROS_PER_DAY, PY_DATE_MAX_PG_DAYS, PY_DATE_MIN_PG_DAYS, PY_TS_MAX_PG_MICROS,
    PY_TS_MIN_PG_MICROS,
};
use crate::result::{
    PG_DATE_NEG_INF, PG_DATE_POS_INF, PG_TIME_MAX_MICROS, PG_TS_NEG_INF, PG_TS_POS_INF, PgValue,
    QueryResult, TemporalKind, VectorKind,
};

const PG_EPOCH_UNIX_DAY_OFFSET: i64 = 10_957;

struct PgResultWireEncoder<'a> {
    result: &'a QueryResult,
}

impl PgResultWireEncoder<'_> {
    fn encode_row_with<S: WireCellSink + ?Sized>(
        &self,
        row_idx: usize,
        sink: &mut S,
    ) -> Result<(), String> {
        for (index, value) in self.result.rows[row_idx].iter().enumerate() {
            emit(value, |cell| sink.write_cell(index, cell))?;
        }
        Ok(())
    }
}

impl RowWireEncoder for PgResultWireEncoder<'_> {
    fn column_names(&self) -> &[String] {
        &[]
    }

    fn column_count(&self) -> usize {
        self.result.columns.len()
    }

    fn column_name(&self, idx: usize) -> &str {
        self.result.columns[idx].name.as_str()
    }

    fn row_count(&self) -> usize {
        self.result.rows.len()
    }

    fn encode_row(&self, row_idx: usize, sink: &mut dyn WireCellSink) -> Result<(), String> {
        self.encode_row_with(row_idx, sink)
    }

    fn encode_row_into<S: WireCellSink>(&self, row_idx: usize, sink: &mut S) -> Result<(), String> {
        self.encode_row_with(row_idx, sink)
    }
}

pub(crate) fn encode_pg_result(
    result: &QueryResult,
    format: WireOutputFormat,
) -> Result<Vec<u8>, String> {
    let encoder = PgResultWireEncoder { result };
    encode_rows(&encoder, format)
}

/// SQL NULL is the JSON literal null. Only an absent row returns None.
pub(crate) fn extract_raw_json_value(result: QueryResult) -> Result<Option<Vec<u8>>, String> {
    let mut rows = result.rows.into_iter();
    let Some(row) = rows.next() else {
        return Ok(None);
    };
    if rows.len() != 0 {
        return Err("expected a single JSON row".into());
    }
    let [cell]: [PgValue; 1] = row
        .try_into()
        .map_err(|_| "expected a single JSON column")?;
    let encoded = match cell {
        PgValue::Json(data) => data,
        PgValue::Text(text) => {
            validate_json(text.as_bytes())?;
            text.into_bytes()
        }
        value => {
            let mut out = Vec::new();
            emit(&value, |cell| write_json_cell(&mut out, cell))?;
            out
        }
    };
    Ok(Some(encoded))
}

/// Borrow ordinary cells directly. Temporary strings and structured values
/// live only for the call to the destination sink.
fn emit(
    value: &PgValue,
    write: impl FnOnce(WireCell<'_>) -> Result<(), String>,
) -> Result<(), String> {
    let text;
    let date_stack;
    let time_stack;
    let ts_stack;
    let mut ts_tz_buf = [0u8; 37];
    let object;
    let cell = match value {
        PgValue::Null => WireCell::Null,
        PgValue::Bool(v) => WireCell::Bool(*v),
        PgValue::Int2(v) => WireCell::I64(i64::from(*v)),
        PgValue::Int4(v) => WireCell::I64(i64::from(*v)),
        PgValue::Int8(v) => WireCell::I64(*v),
        PgValue::Float4(v) => WireCell::F64(f64::from(*v)),
        PgValue::Float8(v) => WireCell::F64(*v),
        PgValue::Text(s) => WireCell::Str(s),
        PgValue::Bytes(bytes) => WireCell::Bytes(bytes),
        PgValue::Uuid(uuid) => WireCell::Uuid(*uuid),
        PgValue::Json(raw) => WireCell::RawJson(raw),
        PgValue::Numeric(number) => {
            text = number.to_canonical_string();
            WireCell::DecimalStr(&text)
        }
        PgValue::Date(days) if (PY_DATE_MIN_PG_DAYS..=PY_DATE_MAX_PG_DAYS).contains(days) => {
            date_stack = format_iso_date(i64::from(*days) + PG_EPOCH_UNIX_DAY_OFFSET);
            WireCell::DateIso(date_stack.as_str())
        }
        PgValue::Time(us) if (0..PG_TIME_MAX_MICROS).contains(us) => {
            time_stack = format_iso_time_us(*us);
            WireCell::DateIso(time_stack.as_str())
        }
        PgValue::Timestamp(us) if (PY_TS_MIN_PG_MICROS..PY_TS_MAX_PG_MICROS).contains(us) => {
            ts_stack = format_iso_timestamp_us(*us + PG_EPOCH_UNIX_DAY_OFFSET * MICROS_PER_DAY);
            WireCell::DateIso(ts_stack.as_str())
        }
        PgValue::TimestampTz(us) if (PY_TS_MIN_PG_MICROS..PY_TS_MAX_PG_MICROS).contains(us) => {
            let ts = format_iso_timestamp_us(*us + PG_EPOCH_UNIX_DAY_OFFSET * MICROS_PER_DAY);
            let len = ts.len();
            ts_tz_buf[..len].copy_from_slice(ts.as_bytes());
            ts_tz_buf[len] = b'Z';
            let iso = std::str::from_utf8(&ts_tz_buf[..=len]).map_err(|e| e.to_string())?;
            WireCell::DateIso(iso)
        }
        _ => {
            object = wrapper_json(value)?;
            WireCell::RawJson(&object)
        }
    };
    write(cell)
}

fn special_time(kind: &str, value: i64, special: &str) -> serde_json::Value {
    json!({"kind":kind, "value":value, "special":special, "wire_text":null, "date_style":null, "time_zone":null})
}

/// Mirror the lossless Pg* wrappers exported by the Python driver.
fn wrapper_json(value: &PgValue) -> Result<Vec<u8>, String> {
    let object = match value {
        PgValue::Date(days) => special_time(
            "date",
            i64::from(*days),
            match *days {
                PG_DATE_POS_INF => "positive_infinity",
                PG_DATE_NEG_INF => "negative_infinity",
                _ => "out_of_range",
            },
        ),
        PgValue::Time(us) => special_time("time", *us, "end_of_day"),
        PgValue::Timestamp(us) | PgValue::TimestampTz(us) => {
            let kind = if matches!(value, PgValue::TimestampTz(_)) {
                "timestamptz"
            } else {
                "timestamp"
            };
            special_time(
                kind,
                *us,
                match *us {
                    PG_TS_POS_INF => "positive_infinity",
                    PG_TS_NEG_INF => "negative_infinity",
                    _ => "out_of_range",
                },
            )
        }
        PgValue::TemporalText {
            kind,
            wire_text,
            date_style,
            time_zone,
        } => {
            let kind = match kind {
                TemporalKind::Date => "date",
                TemporalKind::Time => "time",
                TemporalKind::Timestamp => "timestamp",
                TemporalKind::TimestampTz => "timestamptz",
            };
            json!({"kind":kind, "value":null, "special":"wire_text", "wire_text":wire_text, "date_style":date_style, "time_zone":time_zone})
        }
        PgValue::Interval {
            months,
            days,
            microseconds,
        } => json!({"months":months, "days":days, "microseconds":microseconds}),
        PgValue::Vector { values, kind } => {
            let (name, values) = match kind {
                VectorKind::Vector => (
                    "vector",
                    values.iter().copied().map(f64::from).collect::<Vec<_>>(),
                ),
                VectorKind::HalfVec => (
                    "halfvec",
                    values
                        .iter()
                        .map(|v| half::f16::from_f32(*v).to_f64())
                        .collect::<Vec<_>>(),
                ),
            };
            json!({"values":values, "kind":name})
        }
        PgValue::BitString { data, bit_length } => {
            let mut out = format!("{{\"bit_length\":{bit_length},\"data\":").into_bytes();
            write_json_cell(&mut out, WireCell::Bytes(data))?;
            out.push(b'}');
            return Ok(out);
        }
        PgValue::Array {
            values,
            dimensions,
            lower_bounds,
            element_oid,
        } => {
            return with_values(
                json!({"dimensions":dimensions,"lower_bounds":lower_bounds,"element_oid":element_oid}),
                values,
            );
        }
        PgValue::Composite {
            type_oid,
            field_names,
            field_oids,
            values,
        } => {
            return with_values(
                json!({"type_oid":type_oid,"field_names":field_names,"field_oids":field_oids}),
                values,
            );
        }
        _ => unreachable!("scalar cells are emitted directly"),
    };
    serde_json::to_vec(&object).map_err(|e| e.to_string())
}

fn with_values(metadata: serde_json::Value, values: &[PgValue]) -> Result<Vec<u8>, String> {
    let mut out = serde_json::to_vec(&metadata).map_err(|e| e.to_string())?;
    out.pop();
    out.extend_from_slice(br#","values":["#);
    for (i, value) in values.iter().enumerate() {
        if i != 0 {
            out.push(b',');
        }
        if let PgValue::Json(raw) = value
            && raw.trim_ascii() == b"null"
        {
            out.extend_from_slice(br#"{"value":null}"#);
        } else {
            emit(value, |cell| write_json_cell(&mut out, cell))?;
        }
    }
    out.extend_from_slice(b"]}");
    Ok(out)
}

#[cfg(all(test, feature = "pyo3"))]
mod tests {
    use super::*;
    use crate::codecs::json::decode_jsonb_binary;
    use crate::cursor::{rows_to_python_structs, rows_to_python_tuples_with_mode};
    use crate::python_values::JsonDecodeMode;
    use crate::{CodecContext, Column, Format, PgNumeric, TransactionStatus};
    use pyo3::prelude::*;
    use pyo3::types::PyBytes;

    fn result(columns: &[&str], rows: Vec<Vec<PgValue>>) -> QueryResult {
        let columns = columns
            .iter()
            .map(|name| Column::try_new(*name, 25, Format::Binary, -1, 0, 0).unwrap())
            .collect();
        QueryResult::try_new(columns, rows, 0, "SELECT", TransactionStatus::Idle).unwrap()
    }

    #[test]
    fn jsonb_uuid_and_binary_preserve_their_wire_types() {
        let context = CodecContext::default();
        assert!(decode_jsonb_binary(b"\x02{}", &context).is_err());
        let raw = decode_jsonb_binary(b"\x01{\"x\" : 42}", &context).unwrap();
        let result = result(
            &["id", "name", "uuid", "doc", "blob", "missing"],
            vec![vec![
                PgValue::Int8(7),
                PgValue::Text("café".into()),
                PgValue::Uuid([0xab; 16]),
                PgValue::Json(raw),
                PgValue::Bytes(vec![0xff]),
                PgValue::Null,
            ]],
        );
        let json = encode_pg_result(&result, WireOutputFormat::JsonBytes).unwrap();
        assert_eq!(json, r#"[{"id":7,"name":"café","uuid":"abababab-abab-abab-abab-abababababab","doc":{"x" : 42},"blob":"/w==","missing":null}]"#.as_bytes());
        let packed = encode_pg_result(&result, WireOutputFormat::MsgPackBytes).unwrap();
        Python::attach(|py| {
            let msgpack = py.import("msgspec").unwrap().getattr("msgpack").unwrap();
            let decoded = msgpack
                .call_method1("decode", (PyBytes::new(py, &packed),))
                .unwrap();
            let row = decoded.get_item(0).unwrap();
            assert_eq!(
                row.get_item("doc")
                    .unwrap()
                    .get_item("x")
                    .unwrap()
                    .extract::<i64>()
                    .unwrap(),
                42
            );
            assert_eq!(
                row.get_item("uuid").unwrap().extract::<String>().unwrap(),
                "abababab-abab-abab-abab-abababababab"
            );
            assert_eq!(
                row.get_item("blob")
                    .unwrap()
                    .cast::<PyBytes>()
                    .unwrap()
                    .as_bytes(),
                &[0xff]
            );
            assert!(row.get_item("missing").unwrap().is_none());
        });
    }

    #[test]
    fn raw_json_value_checks_cardinality_and_text() {
        let scalar = |value| extract_raw_json_value(result(&["value"], vec![vec![value]]));
        assert_eq!(
            extract_raw_json_value(result(&["x"], vec![])).unwrap(),
            None
        );
        assert_eq!(scalar(PgValue::Null).unwrap().unwrap(), b"null");
        let data = b" [42] ".to_vec();
        let original = data.as_ptr();
        let body = scalar(PgValue::Json(data)).unwrap().unwrap();
        assert_eq!(body, b" [42] ");
        assert_eq!(body.as_ptr(), original);
        assert_eq!(
            scalar(PgValue::Text("true".into())).unwrap().unwrap(),
            b"true"
        );
        assert_eq!(scalar(PgValue::Int8(5)).unwrap().unwrap(), b"5");
        assert!(scalar(PgValue::Float8(f64::NAN)).is_err());
        assert!(scalar(PgValue::Text("true,false".into())).is_err());
        assert!(extract_raw_json_value(result(&["x"], vec![vec![PgValue::Null]; 2])).is_err());
        assert!(extract_raw_json_value(result(&["x", "y"], vec![vec![PgValue::Null; 2]])).is_err());
    }

    #[test]
    fn raw_projection_preserves_json_null_and_uuid() {
        Python::attach(|py| {
            let raw = b" null ";
            let result = result(
                &["doc", "id"],
                vec![vec![PgValue::Json(raw.to_vec()), PgValue::Uuid([0xab; 16])]],
            );
            let rows =
                rows_to_python_tuples_with_mode(py, &result, JsonDecodeMode::Decode).unwrap();
            assert!(rows.get_item(0).unwrap().get_item(0).unwrap().is_none());
            let rows = rows_to_python_tuples_with_mode(py, &result, JsonDecodeMode::Raw).unwrap();
            let row = rows.get_item(0).unwrap();
            let doc = row.get_item(0).unwrap();
            assert!(
                doc.is_instance(&py.import("msgspec").unwrap().getattr("Raw").unwrap())
                    .unwrap()
            );
            assert_eq!(
                pyo3::buffer::PyBuffer::<u8>::get(&doc)
                    .unwrap()
                    .to_vec(py)
                    .unwrap(),
                raw
            );
            let model = py
                .import("msgspec")
                .unwrap()
                .call_method1("defstruct", ("Record", ["id", "doc"]))
                .unwrap();
            let structs = rows_to_python_structs(py, &result, &model, JsonDecodeMode::Raw).unwrap();
            let obj = structs.get_item(0).unwrap();
            assert!(obj.getattr("doc").unwrap().eq(doc).unwrap());
            assert_eq!(
                obj.getattr("id")
                    .unwrap()
                    .getattr("int")
                    .unwrap()
                    .extract::<u128>()
                    .unwrap(),
                u128::from_be_bytes([0xab; 16])
            );
        });
    }

    #[test]
    fn postgres_wrappers_match_msgspec_json() {
        let row = vec![
            PgValue::Numeric(
                PgNumeric::from_decimal_parts(false, &[1, 2, 3, 0], -2, false).unwrap(),
            ),
            PgValue::Date(0),
            PgValue::Time(12_000),
            PgValue::Timestamp(-1),
            PgValue::TimestampTz(120_000),
            PgValue::Date(i32::MAX),
            PgValue::Time(86_400_000_000),
            PgValue::TemporalText {
                kind: TemporalKind::TimestampTz,
                wire_text: "2026-04-01 12:00:00 CDT".into(),
                date_style: "ISO".into(),
                time_zone: "CST".into(),
            },
            PgValue::Interval {
                months: 3,
                days: -1,
                microseconds: 20,
            },
            PgValue::BitString {
                data: vec![128],
                bit_length: 1,
            },
            PgValue::Vector {
                values: vec![1.25, 2.3],
                kind: VectorKind::Vector,
            },
            PgValue::Array {
                values: vec![PgValue::Int4(1), PgValue::Null],
                dimensions: vec![2],
                lower_bounds: vec![1],
                element_oid: 23,
            },
            PgValue::Composite {
                type_oid: 555,
                field_names: vec!["a".into()],
                field_oids: vec![23],
                values: vec![PgValue::Int4(42)],
            },
        ];
        Python::attach(|py| {
            let encoder = py
                .import("msgspec")
                .unwrap()
                .getattr("json")
                .unwrap()
                .getattr("encode")
                .unwrap();
            for cell in row {
                let value = crate::pg_value_to_python(py, &cell).unwrap();
                let python = encoder.call1((value,)).unwrap();
                let actual = extract_raw_json_value(result(&["x"], vec![vec![cell]]))
                    .unwrap()
                    .unwrap();
                assert_eq!(
                    serde_json::from_slice::<serde_json::Value>(&actual).unwrap(),
                    serde_json::from_slice::<serde_json::Value>(
                        python.cast::<PyBytes>().unwrap().as_bytes()
                    )
                    .unwrap()
                );
            }
        });
    }
}
