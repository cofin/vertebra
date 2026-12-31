//! TDS 5.0 568-byte login record and `TDS_CAPABILITY` token encoder.

use crate::config::SybaseClientConfig;
use crate::errors::SybaseError;

/// Exact byte length of the fixed TDS 5.0 login record preceding `TDS_CAPABILITY`.
pub const TDS_LOGIN_RECORD_LEN: usize = 568;
/// Token byte for `TDS_CAPABILITY`.
pub const TDS_TOKEN_CAPABILITY: u8 = 0xE2;
/// `lseclogin` flag requesting ENCRYPT4 RSA password encryption negotiation.
pub const TDS_SEC_LOG_ENCRYPT4_FLAGS: u8 = 0xA1;
/// `LOGINACK` status indicating login succeeded.
pub const TDS_LOG_SUCCEED: u8 = 5;
/// `LOGINACK` status indicating login failed.
pub const TDS_LOG_FAIL: u8 = 6;
/// `LOGINACK` status indicating extended security negotiation follows.
pub const TDS_LOG_NEGOTIATE: u8 = 7;

const REQ_CAP_MASK_LEN: usize = 14;
const RESP_CAP_MASK_LEN: usize = 10;

/// Request capability bit numbers requested by this client.
pub const RELIED_ON_REQ_CAPABILITIES: &[usize] = &[
    1,  // TDS_REQ_LANG
    7,  // TDS_REQ_DYNF
    8,  // TDS_REQ_MSG
    9,  // TDS_REQ_PARAM
    24, // TDS_DATA_NUM
    27, // TDS_DATA_DEC
    28, // TDS_DATA_LCHAR
    29, // TDS_DATA_LBIN
    40, // TDS_CON_INBAND
    47, // TDS_PROTO_DYNAMIC
    51, // TDS_DATA_INT8
    59, // TDS_WIDETABLES
    71, // TDS_DATA_DATE
    72, // TDS_DATA_TIME
    80, // TDS_DATA_UNITEXT
    93, // TDS_DATA_BIGDATETIME
    94, // TDS_DATA_USECS
];

const fn build_req_capability_mask() -> [u8; REQ_CAP_MASK_LEN] {
    const CAPS: &[usize] = &[
        1,  // TDS_REQ_LANG
        7,  // TDS_REQ_DYNF
        8,  // TDS_REQ_MSG
        9,  // TDS_REQ_PARAM
        10, // TDS_DATA_INT1
        11, // TDS_DATA_INT2
        12, // TDS_DATA_INT4
        13, // TDS_DATA_BIT
        14, // TDS_DATA_CHAR
        15, // TDS_DATA_VCHAR
        16, // TDS_DATA_BIN
        17, // TDS_DATA_VBIN
        18, // TDS_DATA_MNY8
        19, // TDS_DATA_MNY4
        20, // TDS_DATA_DATE8
        21, // TDS_DATA_DATE4
        22, // TDS_DATA_FLT4
        23, // TDS_DATA_FLT8
        24, // TDS_DATA_NUM
        25, // TDS_DATA_TEXT
        26, // TDS_DATA_IMAGE
        27, // TDS_DATA_DEC
        28, // TDS_DATA_LCHAR
        29, // TDS_DATA_LBIN
        30, // TDS_DATA_INTN
        31, // TDS_DATA_DATETIMEN
        32, // TDS_DATA_MONEYN
        40, // TDS_CON_INBAND
        47, // TDS_PROTO_DYNAMIC
        51, // TDS_DATA_INT8
        52, // TDS_DATA_UINT2
        53, // TDS_DATA_UINT4
        54, // TDS_DATA_UINT8
        55, // TDS_DATA_UINTN
        59, // TDS_WIDETABLES
        71, // TDS_DATA_DATE
        72, // TDS_DATA_TIME
        80, // TDS_DATA_UNITEXT
        93, // TDS_DATA_BIGDATETIME
        94, // TDS_DATA_USECS
    ];
    let mut mask = [0u8; REQ_CAP_MASK_LEN];
    let mut i = 0;
    while i < CAPS.len() {
        let cap = CAPS[i];
        let byte_idx = REQ_CAP_MASK_LEN - 1 - (cap / 8);
        mask[byte_idx] |= 1u8 << (cap % 8);
        i += 1;
    }
    mask
}

/// Request capability bitmask sent in `TDS_CAPABILITY` (`0x01` block).
pub const TDS_REQ_CAPABILITY_MASK: [u8; REQ_CAP_MASK_LEN] = build_req_capability_mask();

/// Response capability bitmask sent in `TDS_CAPABILITY` (`0x02` block, all zero = accept all).
pub const TDS_RESP_CAPABILITY_MASK: [u8; RESP_CAP_MASK_LEN] = [0u8; RESP_CAP_MASK_LEN];

fn write_padded(
    buf: &mut Vec<u8>,
    field_name: &str,
    value: &str,
    width: usize,
) -> Result<(), SybaseError> {
    let bytes = value.as_bytes();
    if bytes.len() > width {
        return Err(SybaseError::config(format!(
            "Sybase login field `{field_name}` length {} exceeds TDS 5.0 limit {width}",
            bytes.len()
        )));
    }
    buf.extend_from_slice(bytes);
    buf.resize(buf.len() + (width - bytes.len()), 0);
    buf.push(bytes.len() as u8);
    Ok(())
}

fn truncate_utf8_bytes(value: &str, max_bytes: usize) -> &str {
    if value.len() <= max_bytes {
        return value;
    }
    let mut end = max_bytes;
    while end > 0 && !value.is_char_boundary(end) {
        end -= 1;
    }
    &value[..end]
}

fn crate_version_bytes() -> [u8; 4] {
    let mut parts = env!("CARGO_PKG_VERSION").split('.').map(|part| {
        part.split('-')
            .next()
            .and_then(|digits| digits.parse::<u8>().ok())
            .unwrap_or(0)
    });
    [
        parts.next().unwrap_or(0),
        parts.next().unwrap_or(0),
        parts.next().unwrap_or(0),
        0,
    ]
}

fn local_hostname() -> String {
    let raw = std::env::var("HOSTNAME")
        .or_else(|_| std::env::var("COMPUTERNAME"))
        .unwrap_or_else(|_| "localhost".to_string());
    truncate_utf8_bytes(&raw, 30).to_string()
}

/// Encode the `TDS_CAPABILITY` (`0xE2`) token carrying request (`0x01`) and response (`0x02`) masks.
pub fn encode_capability_token() -> Vec<u8> {
    let body_len = 2 + TDS_REQ_CAPABILITY_MASK.len() + 2 + TDS_RESP_CAPABILITY_MASK.len();
    let mut out = Vec::with_capacity(3 + body_len);
    out.push(TDS_TOKEN_CAPABILITY);
    out.extend_from_slice(&(body_len as u16).to_le_bytes());
    out.push(0x01);
    out.push(TDS_REQ_CAPABILITY_MASK.len() as u8);
    out.extend_from_slice(&TDS_REQ_CAPABILITY_MASK);
    out.push(0x02);
    out.push(TDS_RESP_CAPABILITY_MASK.len() as u8);
    out.extend_from_slice(&TDS_RESP_CAPABILITY_MASK);
    out
}

/// Encode the 568-byte TDS 5.0 login record followed immediately by `TDS_CAPABILITY`.
///
/// When `request_encryption` is `true`, `lpw` is written empty and `lseclogin` is set to `0xA1`.
pub fn encode_login_packet(
    config: &SybaseClientConfig,
    request_encryption: bool,
) -> Result<Vec<u8>, SybaseError> {
    let cap_token = encode_capability_token();
    let mut buf = Vec::with_capacity(TDS_LOGIN_RECORD_LEN + cap_token.len());

    let hostname = local_hostname();
    write_padded(&mut buf, "lhostname", &hostname, 30)?;
    write_padded(&mut buf, "lusername", &config.user, 30)?;
    let wire_pw = if request_encryption {
        ""
    } else {
        config.password.as_str()
    };
    write_padded(&mut buf, "lpw", wire_pw, 30)?;
    let pid_str = std::process::id().to_string();
    write_padded(&mut buf, "lhostproc", truncate_utf8_bytes(&pid_str, 30), 30)?;

    buf.extend_from_slice(&[3, 1, 6, 10, 9]);
    buf.extend_from_slice(&[1, 1, 0, 0]);
    buf.extend_from_slice(&[0; 4]);
    buf.extend_from_slice(&[0; 3]);

    write_padded(&mut buf, "lappname", &config.application_name, 30)?;
    write_padded(
        &mut buf,
        "lservname",
        truncate_utf8_bytes(&config.host, 30),
        30,
    )?;
    if request_encryption {
        write_padded(&mut buf, "lrempw", "", 255)?;
    } else {
        let pw_bytes = config.password.as_bytes();
        let rem_len = 2 + pw_bytes.len();
        if rem_len > 255 {
            return Err(SybaseError::config(
                "Sybase password length exceeds TDS 5.0 remote password buffer limit",
            ));
        }
        buf.push(0);
        buf.push(pw_bytes.len() as u8);
        buf.extend_from_slice(pw_bytes);
        buf.resize(buf.len() + (255 - rem_len), 0);
        buf.push(rem_len as u8);
    }

    buf.extend_from_slice(&[5, 0, 0, 0]);
    write_padded(&mut buf, "lprogname", "vertebra", 10)?;
    buf.extend_from_slice(&crate_version_bytes());
    buf.extend_from_slice(&[0, 13, 17]);

    write_padded(&mut buf, "llanguage", "", 30)?;
    buf.push(1);
    buf.extend_from_slice(&[0, 0]);
    buf.push(if request_encryption {
        TDS_SEC_LOG_ENCRYPT4_FLAGS
    } else {
        0x00
    });
    buf.extend_from_slice(&[0, 0]);
    buf.extend_from_slice(&[0; 6]);
    buf.extend_from_slice(&[0; 2]);

    write_padded(&mut buf, "lcharset", &config.charset, 30)?;
    buf.push(1);

    let pkt_str = config.packet_size.to_string();
    write_padded(&mut buf, "lpacketsize", &pkt_str, 6)?;
    buf.extend_from_slice(&[0; 4]);

    debug_assert_eq!(buf.len(), TDS_LOGIN_RECORD_LEN);
    buf.extend_from_slice(&cap_token);
    Ok(buf)
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use super::*;
    use crate::errors::SybaseErrorKind;

    #[test]
    fn login_record_is_568_bytes_with_exact_field_offsets() {
        let cfg = SybaseClientConfig::from_dsn("sybase://sa:plainpw@db.local/master").unwrap();
        let pkt = encode_login_packet(&cfg, false).unwrap();

        assert_eq!(pkt[TDS_LOGIN_RECORD_LEN], TDS_TOKEN_CAPABILITY);
        assert_eq!(&pkt[458..462], &[5, 0, 0, 0]);
        assert_eq!(&pkt[525..529], b"utf8");
        assert_eq!(pkt[555], 4);
        assert_eq!(&pkt[557..561], b"2048");
        assert_eq!(pkt[563], 4);
        assert_eq!(pkt[514], 0x00);
        assert_eq!(&pkt[62..69], b"plainpw");
        assert_eq!(pkt[92], 7);
    }

    #[test]
    fn encryption_request_sets_flag_and_omits_password_bytes() {
        let cfg = SybaseClientConfig::from_dsn("sybase://sa:SecretPass99@db.local/master").unwrap();
        let pkt = encode_login_packet(&cfg, true).unwrap();

        assert_eq!(pkt[514], TDS_SEC_LOG_ENCRYPT4_FLAGS);
        assert_eq!(pkt[92], 0);
        assert!(pkt[62..92].iter().all(|&b| b == 0));
        assert!(
            !pkt.windows(b"SecretPass99".len())
                .any(|w| w == b"SecretPass99")
        );
    }

    #[test]
    fn overlong_field_returns_interface_error() {
        let cfg = SybaseClientConfig {
            user: "a".repeat(31),
            ..SybaseClientConfig::default()
        };
        let err = encode_login_packet(&cfg, false).unwrap_err();
        assert_eq!(err.kind, SybaseErrorKind::Interface);
    }

    #[test]
    fn capability_token_sets_every_relied_on_bit() {
        let cap = encode_capability_token();
        assert_eq!(cap[0], TDS_TOKEN_CAPABILITY);
        let body_len = u16::from_le_bytes([cap[1], cap[2]]) as usize;
        assert_eq!(cap.len(), 3 + body_len);
        assert_eq!(cap[3], 0x01);
        let req_len = usize::from(cap[4]);
        let req_mask = &cap[5..5 + req_len];

        for &cap_num in RELIED_ON_REQ_CAPABILITIES {
            let byte_idx = req_len - 1 - (cap_num / 8);
            let bit_mask = 1u8 << (cap_num % 8);
            assert_ne!(
                req_mask[byte_idx] & bit_mask,
                0,
                "capability {cap_num} must be set at byte {byte_idx} mask 0x{bit_mask:02X}"
            );
        }
    }

    #[test]
    fn golden_login_fixture_offsets_when_present() {
        let fixture_path =
            Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/login_plain_client.bin");
        if !fixture_path.exists() {
            return;
        }
        let raw = std::fs::read(fixture_path).expect("read login_plain_client.bin");
        let mut payload = Vec::new();
        let mut pos = 0;
        while pos + 8 <= raw.len() {
            let pkt_len = u16::from_be_bytes([raw[pos + 2], raw[pos + 3]]) as usize;
            payload.extend_from_slice(&raw[pos + 8..pos + pkt_len]);
            pos += pkt_len;
        }
        assert!(payload.len() > TDS_LOGIN_RECORD_LEN);
        assert_eq!(&payload[458..462], &[5, 0, 0, 0]);
        assert_eq!(payload[TDS_LOGIN_RECORD_LEN], TDS_TOKEN_CAPABILITY);
    }
}
