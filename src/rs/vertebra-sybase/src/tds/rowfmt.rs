//! TDS 5.0 `ROWFMT`, `ROWFMT2`, `PARAMFMT`, `PARAMFMT2`, `ROW`, and `PARAMS` decoders.

use crate::codecs::temporal::decode_column_value;
use crate::codecs::text::decode_lob_from_cursor;
use crate::codecs::{SybaseCellValue, SybaseColumnMeta, SybaseTypeId};
use crate::errors::SybaseError;

/// Column status flag indicating each `ROW` value carries a 1-byte leading column status.
pub const TDS_ROW_COLUMNSTATUS: u32 = 0x08;
/// Column status flag indicating the column permits SQL `NULL`.
pub const TDS_ROW_NULLALLOWED: u32 = 0x20;

fn read_u8(cursor: &mut &[u8]) -> Result<u8, SybaseError> {
    let Some((&first, rest)) = cursor.split_first() else {
        return Err(SybaseError::protocol(
            "unexpected end of TDS format/row buffer",
        ));
    };
    *cursor = rest;
    Ok(first)
}

fn read_u16_le(cursor: &mut &[u8]) -> Result<u16, SybaseError> {
    if cursor.len() < 2 {
        return Err(SybaseError::protocol(
            "truncated u16 in TDS format/row buffer",
        ));
    }
    let val = u16::from_le_bytes([cursor[0], cursor[1]]);
    *cursor = &cursor[2..];
    Ok(val)
}

fn read_u32_le(cursor: &mut &[u8]) -> Result<u32, SybaseError> {
    if cursor.len() < 4 {
        return Err(SybaseError::protocol(
            "truncated u32 in TDS format/row buffer",
        ));
    }
    let val = u32::from_le_bytes([cursor[0], cursor[1], cursor[2], cursor[3]]);
    *cursor = &cursor[4..];
    Ok(val)
}

fn read_exact<'a>(cursor: &mut &'a [u8], len: usize) -> Result<&'a [u8], SybaseError> {
    if cursor.len() < len {
        return Err(SybaseError::protocol(format!(
            "truncated TDS payload: need {len} bytes, have {}",
            cursor.len()
        )));
    }
    let slice = &cursor[..len];
    *cursor = &cursor[len..];
    Ok(slice)
}

fn read_u8_string(cursor: &mut &[u8]) -> Result<String, SybaseError> {
    let len = usize::from(read_u8(cursor)?);
    let raw = read_exact(cursor, len)?;
    std::str::from_utf8(raw)
        .map(str::to_string)
        .map_err(|e| SybaseError::data(format!("invalid UTF-8 in TDS identifier: {e}")))
}

fn decode_type_descriptor(
    cursor: &mut &[u8],
    data_type: SybaseTypeId,
    read_lob_table_name: bool,
) -> Result<(u32, u8, u8), SybaseError> {
    match data_type {
        SybaseTypeId::Null => Ok((0, 0, 0)),
        SybaseTypeId::Bit | SybaseTypeId::Int1 | SybaseTypeId::SInt1 => Ok((1, 0, 0)),
        SybaseTypeId::Int2 | SybaseTypeId::UInt2 => Ok((2, 0, 0)),
        SybaseTypeId::Int4
        | SybaseTypeId::UInt4
        | SybaseTypeId::Flt4
        | SybaseTypeId::Money4
        | SybaseTypeId::Date
        | SybaseTypeId::Time
        | SybaseTypeId::DateTime4 => Ok((4, 0, 0)),
        SybaseTypeId::Int8
        | SybaseTypeId::UInt8
        | SybaseTypeId::Flt8
        | SybaseTypeId::Money
        | SybaseTypeId::DateTime => Ok((8, 0, 0)),
        SybaseTypeId::IntN
        | SybaseTypeId::UIntN
        | SybaseTypeId::FltN
        | SybaseTypeId::MoneyN
        | SybaseTypeId::DateN
        | SybaseTypeId::TimeN
        | SybaseTypeId::DateTimeN
        | SybaseTypeId::Char
        | SybaseTypeId::VarChar
        | SybaseTypeId::Binary
        | SybaseTypeId::VarBinary => {
            let max_len = u32::from(read_u8(cursor)?);
            Ok((max_len, 0, 0))
        }
        SybaseTypeId::DecimalN | SybaseTypeId::NumericN => {
            let max_len = u32::from(read_u8(cursor)?);
            let precision = read_u8(cursor)?;
            let scale = read_u8(cursor)?;
            Ok((max_len, precision, scale))
        }
        SybaseTypeId::BigDateTimeN | SybaseTypeId::BigTimeN => {
            let max_len = u32::from(read_u8(cursor)?);
            let precision = read_u8(cursor)?;
            Ok((max_len, precision, 0))
        }
        SybaseTypeId::LongChar | SybaseTypeId::LongBinary => {
            let max_len = read_u32_le(cursor)?;
            Ok((max_len, 0, 0))
        }
        SybaseTypeId::Text | SybaseTypeId::UniText | SybaseTypeId::Image => {
            let max_len = read_u32_le(cursor)?;
            if read_lob_table_name {
                let tbl_len = usize::from(read_u16_le(cursor)?);
                let _ = read_exact(cursor, tbl_len)?;
            }
            Ok((max_len, 0, 0))
        }
    }
}

fn skip_locale(cursor: &mut &[u8]) -> Result<(), SybaseError> {
    let locale_len = usize::from(read_u8(cursor)?);
    let _ = read_exact(cursor, locale_len)?;
    Ok(())
}

/// Decode a `TDS_ROWFMT` (`0xEE`) token body.
pub fn decode_rowfmt(mut body: &[u8]) -> Result<Vec<SybaseColumnMeta>, SybaseError> {
    let num_cols = usize::from(read_u16_le(&mut body)?);
    let mut cols = Vec::with_capacity(num_cols);
    for _ in 0..num_cols {
        let name = read_u8_string(&mut body)?;
        let status = u32::from(read_u8(&mut body)?);
        let usertype = read_u32_le(&mut body)?;
        let data_type = SybaseTypeId::try_from(read_u8(&mut body)?)?;
        let (max_len, precision, scale) = decode_type_descriptor(&mut body, data_type, true)?;
        skip_locale(&mut body)?;
        cols.push(SybaseColumnMeta {
            label: name.clone(),
            name,
            catalog: String::new(),
            schema: String::new(),
            table: String::new(),
            status,
            usertype,
            data_type,
            max_len,
            precision,
            scale,
            nullable: (status & TDS_ROW_NULLALLOWED) != 0,
        });
    }
    Ok(cols)
}

/// Decode a wide `TDS_ROWFMT2` (`0x61`) token body carrying label, catalog, schema, table, and name.
pub fn decode_rowfmt2(mut body: &[u8]) -> Result<Vec<SybaseColumnMeta>, SybaseError> {
    let num_cols = usize::from(read_u16_le(&mut body)?);
    let mut cols = Vec::with_capacity(num_cols);
    for _ in 0..num_cols {
        let label = read_u8_string(&mut body)?;
        let catalog = read_u8_string(&mut body)?;
        let schema = read_u8_string(&mut body)?;
        let table = read_u8_string(&mut body)?;
        let name = read_u8_string(&mut body)?;
        let status = read_u32_le(&mut body)?;
        let usertype = read_u32_le(&mut body)?;
        let data_type = SybaseTypeId::try_from(read_u8(&mut body)?)?;
        let (max_len, precision, scale) = decode_type_descriptor(&mut body, data_type, true)?;
        skip_locale(&mut body)?;
        cols.push(SybaseColumnMeta {
            name,
            label,
            catalog,
            schema,
            table,
            status,
            usertype,
            data_type,
            max_len,
            precision,
            scale,
            nullable: (status & TDS_ROW_NULLALLOWED) != 0,
        });
    }
    Ok(cols)
}

/// Decode a `TDS_PARAMFMT` (`0xEC`, `wide = false`) or `TDS_PARAMFMT2` (`0x20`, `wide = true`) body.
pub fn decode_paramfmt(mut body: &[u8], wide: bool) -> Result<Vec<SybaseColumnMeta>, SybaseError> {
    let num_params = usize::from(read_u16_le(&mut body)?);
    let mut params = Vec::with_capacity(num_params);
    for _ in 0..num_params {
        let name = read_u8_string(&mut body)?;
        let status = if wide {
            read_u32_le(&mut body)?
        } else {
            u32::from(read_u8(&mut body)?)
        };
        let usertype = read_u32_le(&mut body)?;
        let data_type = SybaseTypeId::try_from(read_u8(&mut body)?)?;
        let (max_len, precision, scale) = decode_type_descriptor(&mut body, data_type, false)?;
        skip_locale(&mut body)?;
        params.push(SybaseColumnMeta {
            label: name.clone(),
            name,
            catalog: String::new(),
            schema: String::new(),
            table: String::new(),
            status,
            usertype,
            data_type,
            max_len,
            precision,
            scale,
            nullable: (status & TDS_ROW_NULLALLOWED) != 0,
        });
    }
    Ok(params)
}

pub(crate) fn empty_cell_for_column(col: &SybaseColumnMeta) -> SybaseCellValue {
    match col.data_type {
        SybaseTypeId::Char
        | SybaseTypeId::VarChar
        | SybaseTypeId::LongChar
        | SybaseTypeId::Text
        | SybaseTypeId::UniText => SybaseCellValue::String(String::new()),
        SybaseTypeId::LongBinary if col.is_unicode_binary() => {
            SybaseCellValue::String(String::new())
        }
        SybaseTypeId::Image if col.is_unitext_image() => SybaseCellValue::String(String::new()),
        SybaseTypeId::Binary
        | SybaseTypeId::VarBinary
        | SybaseTypeId::LongBinary
        | SybaseTypeId::Image => SybaseCellValue::Bytes(Vec::new()),
        _ => SybaseCellValue::Null,
    }
}

/// Decode one `TDS_ROW` (`0xD1`) or `TDS_PARAMS` (`0xD7`) tuple from `cursor`.
pub fn decode_row(
    cursor: &mut &[u8],
    columns: &[SybaseColumnMeta],
) -> Result<Vec<SybaseCellValue>, SybaseError> {
    let mut row = Vec::with_capacity(columns.len());
    for col in columns {
        if (col.status & TDS_ROW_COLUMNSTATUS) != 0 {
            match read_u8(cursor)? {
                0x00 => {}
                0x01 => {
                    row.push(SybaseCellValue::Null);
                    continue;
                }
                0x02 => {
                    row.push(empty_cell_for_column(col));
                    continue;
                }
                other => {
                    return Err(SybaseError::protocol(format!(
                        "invalid TDS column status byte 0x{other:02X}"
                    )));
                }
            }
        }

        let cell = match col.data_type {
            SybaseTypeId::Null => SybaseCellValue::Null,
            SybaseTypeId::Bit | SybaseTypeId::Int1 | SybaseTypeId::SInt1 => {
                let raw = read_exact(cursor, 1)?;
                decode_column_value(col, raw)?
            }
            SybaseTypeId::Int2 | SybaseTypeId::UInt2 => {
                let raw = read_exact(cursor, 2)?;
                decode_column_value(col, raw)?
            }
            SybaseTypeId::Int4
            | SybaseTypeId::UInt4
            | SybaseTypeId::Flt4
            | SybaseTypeId::Money4
            | SybaseTypeId::Date
            | SybaseTypeId::Time
            | SybaseTypeId::DateTime4 => {
                let raw = read_exact(cursor, 4)?;
                decode_column_value(col, raw)?
            }
            SybaseTypeId::Int8
            | SybaseTypeId::UInt8
            | SybaseTypeId::Flt8
            | SybaseTypeId::Money
            | SybaseTypeId::DateTime => {
                let raw = read_exact(cursor, 8)?;
                decode_column_value(col, raw)?
            }
            SybaseTypeId::IntN
            | SybaseTypeId::UIntN
            | SybaseTypeId::FltN
            | SybaseTypeId::MoneyN
            | SybaseTypeId::DecimalN
            | SybaseTypeId::NumericN
            | SybaseTypeId::DateN
            | SybaseTypeId::TimeN
            | SybaseTypeId::DateTimeN
            | SybaseTypeId::BigDateTimeN
            | SybaseTypeId::BigTimeN
            | SybaseTypeId::Char
            | SybaseTypeId::VarChar
            | SybaseTypeId::Binary
            | SybaseTypeId::VarBinary => {
                let len = usize::from(read_u8(cursor)?);
                let raw = read_exact(cursor, len)?;
                decode_column_value(col, raw)?
            }
            SybaseTypeId::LongChar | SybaseTypeId::LongBinary => {
                let len = read_u32_le(cursor)? as usize;
                let raw = read_exact(cursor, len)?;
                decode_column_value(col, raw)?
            }
            SybaseTypeId::Text | SybaseTypeId::UniText | SybaseTypeId::Image => {
                decode_lob_from_cursor(cursor, col)?
            }
        };
        row.push(cell);
    }
    Ok(row)
}

#[cfg(test)]
mod tests {
    use chrono::{NaiveDate, NaiveTime};

    use super::*;
    use crate::codecs::SybaseDecimal;
    use crate::codecs::temporal::{encode_bigdatetime, encode_bigtime};
    use crate::errors::SybaseErrorKind;

    fn push_u8_str(buf: &mut Vec<u8>, s: &str) {
        buf.push(s.len() as u8);
        buf.extend_from_slice(s.as_bytes());
    }

    #[test]
    fn nine_column_select_types_decodes_all_values() {
        let mut fmt = Vec::new();
        fmt.extend_from_slice(&9_u16.to_le_bytes());

        // 1. Int4 = 7
        push_u8_str(&mut fmt, "n");
        fmt.push(0x00);
        fmt.extend_from_slice(&0_u32.to_le_bytes());
        fmt.push(SybaseTypeId::Int4 as u8);
        fmt.push(0);

        // 2. NumericN(10, 2) = -12.34
        push_u8_str(&mut fmt, "dec");
        fmt.push(0x20);
        fmt.extend_from_slice(&0_u32.to_le_bytes());
        fmt.push(SybaseTypeId::NumericN as u8);
        fmt.extend_from_slice(&[6, 10, 2]);
        fmt.push(0);

        // 3. Money = -1.0000
        push_u8_str(&mut fmt, "m");
        fmt.push(0x00);
        fmt.extend_from_slice(&0_u32.to_le_bytes());
        fmt.push(SybaseTypeId::Money as u8);
        fmt.push(0);

        // 4. LongBinary usertype 34 (UNICHAR) = "hé"
        push_u8_str(&mut fmt, "u");
        fmt.push(0x20);
        fmt.extend_from_slice(&34_u32.to_le_bytes());
        fmt.push(SybaseTypeId::LongBinary as u8);
        fmt.extend_from_slice(&20_u32.to_le_bytes());
        fmt.push(0);

        // 5. Image usertype 36 (UNITEXT as IMAGE) = "x"
        push_u8_str(&mut fmt, "ut");
        fmt.push(0x20);
        fmt.extend_from_slice(&36_u32.to_le_bytes());
        fmt.push(SybaseTypeId::Image as u8);
        fmt.extend_from_slice(&1024_u32.to_le_bytes());
        fmt.extend_from_slice(&0_u16.to_le_bytes());
        fmt.push(0);

        // 6. BigDateTimeN = 2026-12-05 12:34:56.789012
        push_u8_str(&mut fmt, "bdt");
        fmt.push(0x20);
        fmt.extend_from_slice(&0_u32.to_le_bytes());
        fmt.push(SybaseTypeId::BigDateTimeN as u8);
        fmt.extend_from_slice(&[8, 6]);
        fmt.push(0);

        // 7. BigTimeN = 12:34:56.123456
        push_u8_str(&mut fmt, "bt");
        fmt.push(0x20);
        fmt.extend_from_slice(&0_u32.to_le_bytes());
        fmt.push(SybaseTypeId::BigTimeN as u8);
        fmt.extend_from_slice(&[8, 6]);
        fmt.push(0);

        // 8. IntN = NULL
        push_u8_str(&mut fmt, "nil");
        fmt.push(0x20);
        fmt.extend_from_slice(&0_u32.to_le_bytes());
        fmt.push(SybaseTypeId::IntN as u8);
        fmt.push(4);
        fmt.push(0);

        // 9. Bit = true
        push_u8_str(&mut fmt, "flag");
        fmt.push(0x00);
        fmt.extend_from_slice(&0_u32.to_le_bytes());
        fmt.push(SybaseTypeId::Bit as u8);
        fmt.push(0);

        let cols = decode_rowfmt(&fmt).unwrap();
        assert_eq!(cols.len(), 9);
        assert!(cols[4].is_unitext_image());

        let expected_dt = NaiveDate::from_ymd_opt(2026, 12, 5)
            .unwrap()
            .and_hms_micro_opt(12, 34, 56, 789_012)
            .unwrap();
        let expected_t = NaiveTime::from_hms_micro_opt(12, 34, 56, 123_456).unwrap();

        let mut row_bytes = Vec::new();
        row_bytes.extend_from_slice(&7_i32.to_le_bytes());
        row_bytes.extend_from_slice(&[3, 0x01, 0x04, 0xD2]);
        row_bytes.extend_from_slice(&(-1_i32).to_le_bytes());
        row_bytes.extend_from_slice(&0xFFFF_D8F0_u32.to_le_bytes());

        let he_utf16: Vec<u8> = "hé".encode_utf16().flat_map(u16::to_le_bytes).collect();
        row_bytes.extend_from_slice(&(he_utf16.len() as u32).to_le_bytes());
        row_bytes.extend_from_slice(&he_utf16);

        let x_utf16: Vec<u8> = "x".encode_utf16().flat_map(u16::to_le_bytes).collect();
        row_bytes.push(16);
        row_bytes.extend_from_slice(&[0xAA; 16]);
        row_bytes.extend_from_slice(&[0xBB; 8]);
        row_bytes.extend_from_slice(&(x_utf16.len() as u32).to_le_bytes());
        row_bytes.extend_from_slice(&x_utf16);

        row_bytes.push(8);
        row_bytes.extend_from_slice(&encode_bigdatetime(expected_dt).unwrap());

        row_bytes.push(8);
        row_bytes.extend_from_slice(&encode_bigtime(expected_t));

        row_bytes.push(0);
        row_bytes.push(1);

        let mut cursor = &row_bytes[..];
        let values = decode_row(&mut cursor, &cols).unwrap();
        assert!(cursor.is_empty());
        assert_eq!(
            values,
            vec![
                SybaseCellValue::Int64(7),
                SybaseCellValue::Decimal(SybaseDecimal::new(-1234, 10, 2).unwrap()),
                SybaseCellValue::Decimal(SybaseDecimal::new(-10_000, 19, 4).unwrap()),
                SybaseCellValue::String("hé".to_string()),
                SybaseCellValue::String("x".to_string()),
                SybaseCellValue::DateTime(expected_dt),
                SybaseCellValue::Time(expected_t),
                SybaseCellValue::Null,
                SybaseCellValue::Bool(true),
            ]
        );
    }

    #[test]
    fn rowfmt2_preserves_distinct_label_and_name() {
        let mut body = Vec::new();
        body.extend_from_slice(&1_u16.to_le_bytes());
        push_u8_str(&mut body, "display_alias");
        push_u8_str(&mut body, "appdb");
        push_u8_str(&mut body, "dbo");
        push_u8_str(&mut body, "items");
        push_u8_str(&mut body, "item_id");
        body.extend_from_slice(&TDS_ROW_NULLALLOWED.to_le_bytes());
        body.extend_from_slice(&0_u32.to_le_bytes());
        body.push(SybaseTypeId::Int4 as u8);
        body.push(0);

        let cols = decode_rowfmt2(&body).unwrap();
        assert_eq!(cols.len(), 1);
        assert_eq!(cols[0].label, "display_alias");
        assert_eq!(cols[0].name, "item_id");
        assert_eq!(cols[0].catalog, "appdb");
        assert_eq!(cols[0].schema, "dbo");
        assert_eq!(cols[0].table, "items");
        assert!(cols[0].nullable);
    }

    #[test]
    fn column_status_prefix_handles_null_and_empty() {
        let col = SybaseColumnMeta {
            name: "s".to_string(),
            label: "s".to_string(),
            catalog: String::new(),
            schema: String::new(),
            table: String::new(),
            status: TDS_ROW_COLUMNSTATUS | TDS_ROW_NULLALLOWED,
            usertype: 0,
            data_type: SybaseTypeId::VarChar,
            max_len: 10,
            precision: 0,
            scale: 0,
            nullable: true,
        };

        let null_row = [0x01_u8];
        let mut c1 = &null_row[..];
        assert_eq!(
            decode_row(&mut c1, std::slice::from_ref(&col)).unwrap(),
            vec![SybaseCellValue::Null]
        );

        let empty_row = [0x02_u8];
        let mut c2 = &empty_row[..];
        assert_eq!(
            decode_row(&mut c2, std::slice::from_ref(&col)).unwrap(),
            vec![SybaseCellValue::String(String::new())]
        );
    }

    #[test]
    fn paramfmt_and_params_decode_encrypt4_shape() {
        let mut pfmt = Vec::new();
        pfmt.extend_from_slice(&3_u16.to_le_bytes());

        // INT4
        pfmt.push(0);
        pfmt.push(0);
        pfmt.extend_from_slice(&0_u32.to_le_bytes());
        pfmt.push(SybaseTypeId::Int4 as u8);
        pfmt.push(0);

        // LONGBINARY #1
        pfmt.push(0);
        pfmt.push(0);
        pfmt.extend_from_slice(&0_u32.to_le_bytes());
        pfmt.push(SybaseTypeId::LongBinary as u8);
        pfmt.extend_from_slice(&512_u32.to_le_bytes());
        pfmt.push(0);

        // LONGBINARY #2
        pfmt.push(0);
        pfmt.push(0);
        pfmt.extend_from_slice(&0_u32.to_le_bytes());
        pfmt.push(SybaseTypeId::LongBinary as u8);
        pfmt.extend_from_slice(&64_u32.to_le_bytes());
        pfmt.push(0);

        let cols = decode_paramfmt(&pfmt, false).unwrap();
        assert_eq!(cols.len(), 3);

        let mut params_wire = Vec::new();
        params_wire.extend_from_slice(&1_i32.to_le_bytes());
        params_wire.extend_from_slice(&3_u32.to_le_bytes());
        params_wire.extend_from_slice(b"key");
        params_wire.extend_from_slice(&4_u32.to_le_bytes());
        params_wire.extend_from_slice(b"nonc");

        let mut cur = &params_wire[..];
        let vals = decode_row(&mut cur, &cols).unwrap();
        assert_eq!(
            vals,
            vec![
                SybaseCellValue::Int64(1),
                SybaseCellValue::Bytes(b"key".to_vec()),
                SybaseCellValue::Bytes(b"nonc".to_vec()),
            ]
        );
    }

    #[test]
    fn unknown_type_byte_returns_protocol_error() {
        let mut body = Vec::new();
        body.extend_from_slice(&1_u16.to_le_bytes());
        push_u8_str(&mut body, "bad");
        body.push(0);
        body.extend_from_slice(&0_u32.to_le_bytes());
        body.push(0x99);
        body.push(0);

        let err = decode_rowfmt(&body).unwrap_err();
        assert_eq!(err.kind, SybaseErrorKind::Operational);
    }
}
