//! TDS 5.0 client request encoders (`TDS_LANGUAGE`, `TDS_DYNAMIC`, `PARAMFMT`, and `PARAMS`).

use crate::codecs::SybaseTypeId;
use crate::codecs::numeric::{encode_numeric, numeric_storage_len};
use crate::codecs::temporal::{encode_bigdatetime, encode_bigtime, encode_date};
use crate::errors::SybaseError;
use crate::params::SybaseParam;
use crate::tds::rowfmt::TDS_ROW_NULLALLOWED;

/// Token byte for `TDS_LANGUAGE`.
pub const TDS_TOKEN_LANGUAGE: u8 = 0x21;
/// Token byte for `TDS_PARAMFMT`.
pub const TDS_TOKEN_PARAMFMT: u8 = 0xEC;
/// Token byte for `TDS_PARAMFMT2`.
pub const TDS_TOKEN_PARAMFMT2: u8 = 0x20;
/// Token byte for `TDS_PARAMS`.
pub const TDS_TOKEN_PARAMS: u8 = 0xD7;
/// Token byte for `TDS_DYNAMIC`.
pub const TDS_TOKEN_DYNAMIC: u8 = 0xE7;
/// Token byte for `TDS_DYNAMIC2`.
pub const TDS_TOKEN_DYNAMIC2: u8 = 0x62;

/// TDS 5.0 usertype for UTF-16LE `UNIVARCHAR` carried over `LONGBINARY`.
const USERTYPE_UNIVARCHAR: u32 = 35;

/// `TDS_DYNAMIC` operation: prepare statement.
pub const TDS_DYN_PREPARE: u8 = 1;
/// `TDS_DYNAMIC` operation: execute prepared statement.
pub const TDS_DYN_EXEC: u8 = 2;
/// `TDS_DYNAMIC` operation: deallocate prepared statement.
pub const TDS_DYN_DEALLOC: u8 = 4;

/// Encode a `TDS_LANGUAGE` (`0x21`) request token.
pub fn encode_language_request(sql: &str, has_params: bool) -> Vec<u8> {
    let body_len = 1 + sql.len();
    let mut out = Vec::with_capacity(5 + body_len);
    out.push(TDS_TOKEN_LANGUAGE);
    out.extend_from_slice(&(body_len as u32).to_le_bytes());
    out.push(u8::from(has_params));
    out.extend_from_slice(sql.as_bytes());
    out
}

/// Encode a parameterized `TDS_LANGUAGE` (`has_params = true`) request with named `@p0`, `@p1`, ...
/// `TDS_PARAMFMT` / `TDS_PARAMS` tokens.
pub fn encode_language_params_request(
    sql: &str,
    params: &[SybaseParam],
    wide: bool,
) -> Result<Vec<u8>, SybaseError> {
    let mut out = encode_language_request(sql, true);
    let block = encode_param_block_with_names(params, wide, true)?;
    out.extend_from_slice(&block);
    Ok(out)
}

/// Encode `TDS_PARAMFMT` / `TDS_PARAMFMT2` followed immediately by `TDS_PARAMS` (`0xD7`).
pub fn encode_param_block(params: &[SybaseParam], wide: bool) -> Result<Vec<u8>, SybaseError> {
    encode_param_block_with_names(params, wide, false)
}

/// Encode `TDS_PARAMFMT` / `TDS_PARAMFMT2` + `TDS_PARAMS`, naming parameters `@p0`, `@p1`, ...
/// when `named` is `true` (required by parameterized `TDS_LANGUAGE` commands).
pub fn encode_param_block_with_names(
    params: &[SybaseParam],
    wide: bool,
    named: bool,
) -> Result<Vec<u8>, SybaseError> {
    let param_count = u16::try_from(params.len())
        .map_err(|_| SybaseError::protocol("Sybase parameter count exceeds u16::MAX"))?;

    let mut fmt_body = Vec::with_capacity(2 + params.len() * 16);
    fmt_body.extend_from_slice(&param_count.to_le_bytes());

    let mut data_body = Vec::with_capacity(params.len() * 16);

    for (idx, param) in params.iter().enumerate() {
        if named {
            let name = format!("@p{idx}");
            fmt_body.push(name.len() as u8);
            fmt_body.extend_from_slice(name.as_bytes());
        } else {
            fmt_body.push(0);
        }
        if wide {
            fmt_body.extend_from_slice(&TDS_ROW_NULLALLOWED.to_le_bytes());
        } else {
            fmt_body.push(TDS_ROW_NULLALLOWED as u8);
        }
        let usertype = match param {
            SybaseParam::String(s) if !s.is_ascii() => USERTYPE_UNIVARCHAR,
            _ => 0_u32,
        };
        fmt_body.extend_from_slice(&usertype.to_le_bytes());

        match param {
            SybaseParam::Null => {
                fmt_body.push(SybaseTypeId::VarChar as u8);
                fmt_body.push(1);
                fmt_body.push(0);
                data_body.push(0);
            }
            SybaseParam::Bool(b) => {
                fmt_body.push(SybaseTypeId::Bit as u8);
                fmt_body.push(0);
                data_body.push(u8::from(*b));
            }
            SybaseParam::Int64(n) => {
                fmt_body.push(SybaseTypeId::IntN as u8);
                fmt_body.push(8);
                fmt_body.push(0);
                data_body.push(8);
                data_body.extend_from_slice(&n.to_le_bytes());
            }
            SybaseParam::Float64(f) => {
                fmt_body.push(SybaseTypeId::FltN as u8);
                fmt_body.push(8);
                fmt_body.push(0);
                data_body.push(8);
                data_body.extend_from_slice(&f.to_le_bytes());
            }
            SybaseParam::Decimal(dec) => {
                let wire = encode_numeric(dec)?;
                let max_len = numeric_storage_len(dec.precision)? as u8;
                fmt_body.push(SybaseTypeId::NumericN as u8);
                fmt_body.push(max_len);
                fmt_body.push(dec.precision);
                fmt_body.push(dec.scale);
                fmt_body.push(0);
                data_body.push(wire.len() as u8);
                data_body.extend_from_slice(&wire);
            }
            SybaseParam::String(s) => {
                if s.is_ascii() {
                    let bytes = s.as_bytes();
                    let len_u32 = u32::try_from(bytes.len()).map_err(|_| {
                        SybaseError::data("string parameter exceeds u32::MAX bytes")
                    })?;
                    fmt_body.push(SybaseTypeId::LongChar as u8);
                    fmt_body.extend_from_slice(&len_u32.max(1).to_le_bytes());
                    fmt_body.push(0);
                    data_body.extend_from_slice(&len_u32.to_le_bytes());
                    data_body.extend_from_slice(bytes);
                } else {
                    let mut utf16_bytes = Vec::with_capacity(s.len() * 2);
                    for unit in s.encode_utf16() {
                        utf16_bytes.extend_from_slice(&unit.to_le_bytes());
                    }
                    let len_u32 = u32::try_from(utf16_bytes.len()).map_err(|_| {
                        SybaseError::data("unicode string parameter exceeds u32::MAX bytes")
                    })?;
                    fmt_body.push(SybaseTypeId::LongBinary as u8);
                    fmt_body.extend_from_slice(&len_u32.max(2).to_le_bytes());
                    fmt_body.push(0);
                    data_body.extend_from_slice(&len_u32.to_le_bytes());
                    data_body.extend_from_slice(&utf16_bytes);
                }
            }
            SybaseParam::Bytes(b) => {
                let len_u32 = u32::try_from(b.len())
                    .map_err(|_| SybaseError::data("binary parameter exceeds u32::MAX bytes"))?;
                fmt_body.push(SybaseTypeId::LongBinary as u8);
                fmt_body.extend_from_slice(&len_u32.max(1).to_le_bytes());
                fmt_body.push(0);
                data_body.extend_from_slice(&len_u32.to_le_bytes());
                data_body.extend_from_slice(b);
            }
            SybaseParam::Date(d) => {
                let wire = encode_date(*d)?;
                fmt_body.push(SybaseTypeId::DateN as u8);
                fmt_body.push(4);
                fmt_body.push(0);
                data_body.push(4);
                data_body.extend_from_slice(&wire);
            }
            SybaseParam::Time(t) => {
                let wire = encode_bigtime(*t);
                fmt_body.push(SybaseTypeId::BigTimeN as u8);
                fmt_body.push(8);
                fmt_body.push(6);
                fmt_body.push(0);
                data_body.push(8);
                data_body.extend_from_slice(&wire);
            }
            SybaseParam::DateTime(dt) => {
                let wire = encode_bigdatetime(*dt)?;
                fmt_body.push(SybaseTypeId::BigDateTimeN as u8);
                fmt_body.push(8);
                fmt_body.push(6);
                fmt_body.push(0);
                data_body.push(8);
                data_body.extend_from_slice(&wire);
            }
        }
    }

    let mut out = Vec::with_capacity(5 + fmt_body.len() + 1 + data_body.len());
    if wide {
        out.push(TDS_TOKEN_PARAMFMT2);
        out.extend_from_slice(&(fmt_body.len() as u32).to_le_bytes());
    } else {
        let len_u16 = u16::try_from(fmt_body.len()).map_err(|_| {
            SybaseError::protocol("TDS_PARAMFMT body exceeds u16::MAX; use wide PARAMFMT2")
        })?;
        out.push(TDS_TOKEN_PARAMFMT);
        out.extend_from_slice(&len_u16.to_le_bytes());
    }
    out.extend_from_slice(&fmt_body);
    out.push(TDS_TOKEN_PARAMS);
    out.extend_from_slice(&data_body);
    Ok(out)
}

/// Encode a `TDS_DYNAMIC` (`0xE7`) or `TDS_DYNAMIC2` (`0x62`) prepare (`op = 1`) request.
pub fn encode_dynamic_prepare(id: &str, sql: &str, wide: bool) -> Vec<u8> {
    let stmt = format!("create proc {id} as {sql}");
    let id_bytes = id.as_bytes();
    let stmt_bytes = stmt.as_bytes();
    let mut body = Vec::with_capacity(3 + id_bytes.len() + 4 + stmt_bytes.len());
    body.push(TDS_DYN_PREPARE);
    body.push(0);
    body.push(id_bytes.len() as u8);
    body.extend_from_slice(id_bytes);
    if wide {
        body.extend_from_slice(&(stmt_bytes.len() as u32).to_le_bytes());
    } else {
        body.extend_from_slice(&(stmt_bytes.len() as u16).to_le_bytes());
    }
    body.extend_from_slice(stmt_bytes);

    let mut out = Vec::with_capacity(5 + body.len());
    if wide {
        out.push(TDS_TOKEN_DYNAMIC2);
        out.extend_from_slice(&(body.len() as u32).to_le_bytes());
    } else {
        out.push(TDS_TOKEN_DYNAMIC);
        out.extend_from_slice(&(body.len() as u16).to_le_bytes());
    }
    out.extend_from_slice(&body);
    out
}

/// Encode a `TDS_DYNAMIC` / `TDS_DYNAMIC2` execute (`op = 2`) request with optional parameters.
pub fn encode_dynamic_exec(
    id: &str,
    params: &[SybaseParam],
    wide: bool,
) -> Result<Vec<u8>, SybaseError> {
    let id_bytes = id.as_bytes();
    let has_params = !params.is_empty();
    let mut body = Vec::with_capacity(3 + id_bytes.len());
    body.push(TDS_DYN_EXEC);
    body.push(u8::from(has_params));
    body.push(id_bytes.len() as u8);
    body.extend_from_slice(id_bytes);

    let mut out = Vec::with_capacity(5 + body.len());
    if wide {
        out.push(TDS_TOKEN_DYNAMIC2);
        out.extend_from_slice(&(body.len() as u32).to_le_bytes());
    } else {
        out.push(TDS_TOKEN_DYNAMIC);
        out.extend_from_slice(&(body.len() as u16).to_le_bytes());
    }
    out.extend_from_slice(&body);

    if has_params {
        let param_block = encode_param_block(params, wide)?;
        out.extend_from_slice(&param_block);
    }
    Ok(out)
}

/// Encode a `TDS_DYNAMIC` / `TDS_DYNAMIC2` deallocate (`op = 4`) request.
pub fn encode_dynamic_dealloc(id: &str, wide: bool) -> Vec<u8> {
    let id_bytes = id.as_bytes();
    let mut body = Vec::with_capacity(3 + id_bytes.len());
    body.push(TDS_DYN_DEALLOC);
    body.push(0);
    body.push(id_bytes.len() as u8);
    body.extend_from_slice(id_bytes);

    let mut out = Vec::with_capacity(5 + body.len());
    if wide {
        out.push(TDS_TOKEN_DYNAMIC2);
        out.extend_from_slice(&(body.len() as u32).to_le_bytes());
    } else {
        out.push(TDS_TOKEN_DYNAMIC);
        out.extend_from_slice(&(body.len() as u16).to_le_bytes());
    }
    out.extend_from_slice(&body);
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::codecs::SybaseCellValue;
    use crate::tds::rowfmt::{decode_paramfmt, decode_row};

    #[test]
    fn language_request_encodes_token_length_status_and_sql() {
        let req = encode_language_request("SELECT 1", false);
        assert_eq!(req[0], TDS_TOKEN_LANGUAGE);
        assert_eq!(u32::from_le_bytes([req[1], req[2], req[3], req[4]]), 9);
        assert_eq!(req[5], 0);
        assert_eq!(&req[6..], b"SELECT 1");
    }

    #[test]
    fn language_params_request_encodes_has_params_and_named_params() {
        let sql = "INSERT INTO items (id, tag) VALUES (@p0, @p1)";
        let params = [SybaseParam::Int64(7), SybaseParam::String("ok".to_string())];

        for (wide, expected_fmt_tok) in [(false, TDS_TOKEN_PARAMFMT), (true, TDS_TOKEN_PARAMFMT2)] {
            let req = encode_language_params_request(sql, &params, wide).unwrap();
            assert_eq!(req[0], TDS_TOKEN_LANGUAGE);
            let lang_len = u32::from_le_bytes([req[1], req[2], req[3], req[4]]) as usize;
            assert_eq!(lang_len, 1 + sql.len());
            assert_eq!(req[5], 1);
            assert_eq!(&req[6..6 + sql.len()], sql.as_bytes());

            let rest = &req[5 + lang_len..];
            assert_eq!(rest[0], expected_fmt_tok);
            let (pfmt_len, header_len) = if wide {
                (
                    u32::from_le_bytes([rest[1], rest[2], rest[3], rest[4]]) as usize,
                    5,
                )
            } else {
                (u16::from_le_bytes([rest[1], rest[2]]) as usize, 3)
            };
            let cols = decode_paramfmt(&rest[header_len..header_len + pfmt_len], wide).unwrap();
            let names: Vec<&str> = cols.iter().map(|c| c.name.as_str()).collect();
            assert_eq!(names, vec!["@p0", "@p1"]);

            let params_tok = &rest[header_len + pfmt_len..];
            assert_eq!(params_tok[0], TDS_TOKEN_PARAMS);
            let mut cursor = &params_tok[1..];
            let decoded = decode_row(&mut cursor, &cols).unwrap();
            assert!(cursor.is_empty());
            assert_eq!(
                decoded,
                vec![
                    SybaseCellValue::Int64(7),
                    SybaseCellValue::String("ok".to_string()),
                ]
            );
        }
    }

    #[test]
    fn dynamic_prepare_and_dealloc_encode_op_and_create_proc() {
        let prep = encode_dynamic_prepare("vtb_d1", "SELECT ?", false);
        assert_eq!(prep[0], TDS_TOKEN_DYNAMIC);
        let len = u16::from_le_bytes([prep[1], prep[2]]) as usize;
        assert_eq!(prep.len(), 3 + len);
        assert_eq!(prep[3], TDS_DYN_PREPARE);
        assert_eq!(prep[5], 6);
        assert_eq!(&prep[6..12], b"vtb_d1");
        let stmt_len = u16::from_le_bytes([prep[12], prep[13]]) as usize;
        assert_eq!(&prep[14..14 + stmt_len], b"create proc vtb_d1 as SELECT ?");

        let dealloc = encode_dynamic_dealloc("vtb_d1", false);
        assert_eq!(dealloc[0], TDS_TOKEN_DYNAMIC);
        assert_eq!(dealloc[3], TDS_DYN_DEALLOC);
        assert_eq!(&dealloc[6..12], b"vtb_d1");
    }

    #[test]
    fn dynamic_exec_with_params_round_trips_through_decoders() {
        let exec = encode_dynamic_exec(
            "vtb_d1",
            &[SybaseParam::Int64(1), SybaseParam::String("a".to_string())],
            false,
        )
        .unwrap();
        assert_eq!(exec[0], TDS_TOKEN_DYNAMIC);
        let dyn_len = u16::from_le_bytes([exec[1], exec[2]]) as usize;
        assert_eq!(exec[3], TDS_DYN_EXEC);
        assert_eq!(exec[4], 1);

        let rest = &exec[3 + dyn_len..];
        assert_eq!(rest[0], TDS_TOKEN_PARAMFMT);
        let pfmt_len = u16::from_le_bytes([rest[1], rest[2]]) as usize;
        let fmt_body = &rest[3..3 + pfmt_len];
        let cols = decode_paramfmt(fmt_body, false).unwrap();
        assert_eq!(cols.len(), 2);

        let params_tok = &rest[3 + pfmt_len..];
        assert_eq!(params_tok[0], TDS_TOKEN_PARAMS);
        let mut cursor = &params_tok[1..];
        let decoded = decode_row(&mut cursor, &cols).unwrap();
        assert!(cursor.is_empty());
        assert_eq!(
            decoded,
            vec![
                SybaseCellValue::Int64(1),
                SybaseCellValue::String("a".to_string()),
            ]
        );
    }

    #[test]
    fn long_binary_parameter_uses_u32_length() {
        let payload = vec![0x5A_u8; 300];
        let block = encode_param_block(&[SybaseParam::Bytes(payload.clone())], true).unwrap();
        assert_eq!(block[0], TDS_TOKEN_PARAMFMT2);
        let pfmt_len = u32::from_le_bytes([block[1], block[2], block[3], block[4]]) as usize;
        let cols = decode_paramfmt(&block[5..5 + pfmt_len], true).unwrap();
        assert_eq!(cols[0].data_type, SybaseTypeId::LongBinary);
        assert_eq!(cols[0].max_len, 300);

        let params_tok = &block[5 + pfmt_len..];
        assert_eq!(params_tok[0], TDS_TOKEN_PARAMS);
        let wire_len =
            u32::from_le_bytes([params_tok[1], params_tok[2], params_tok[3], params_tok[4]]);
        assert_eq!(wire_len, 300);
        assert_eq!(&params_tok[5..], payload.as_slice());
    }
}
