//! Built-in PostgreSQL type OIDs, wire format codes, sentinel constants, and Arrow target-kind enums.

use super::error::PgCodecError;

/// PostgreSQL `BOOL` type OID (`16`).
pub const BOOL_OID: u32 = 16;
/// PostgreSQL `BYTEA` type OID (`17`).
pub const BYTEA_OID: u32 = 17;
/// PostgreSQL `NAME` type OID (`19`).
pub const NAME_OID: u32 = 19;
/// PostgreSQL `INT8` (`BIGINT`) type OID (`20`).
pub const INT8_OID: u32 = 20;
/// PostgreSQL `INT2` (`SMALLINT`) type OID (`21`).
pub const INT2_OID: u32 = 21;
/// PostgreSQL `INT4` (`INTEGER`) type OID (`23`).
pub const INT4_OID: u32 = 23;
/// PostgreSQL `REGPROC` procedure OID (`24`, unsigned 32-bit in binary format).
pub const REGPROC_OID: u32 = 24;
/// PostgreSQL `TEXT` type OID (`25`).
pub const TEXT_OID: u32 = 25;
/// PostgreSQL `OID` type OID (`26`).
pub const OID_OID: u32 = 26;
/// PostgreSQL `XID` transaction ID OID (`28`, unsigned 32-bit).
pub const XID_OID: u32 = 28;
/// PostgreSQL `CID` command ID OID (`29`, unsigned 32-bit).
pub const CID_OID: u32 = 29;
/// PostgreSQL `JSON` type OID (`114`).
pub const JSON_OID: u32 = 114;
/// PostgreSQL `XML` type OID (`142`, UTF-8 XML document).
pub const XML_OID: u32 = 142;
/// PostgreSQL `BOX` type OID (`603`).
pub const BOX_OID: u32 = 603;
/// PostgreSQL `FLOAT4` (`REAL`) type OID (`700`).
pub const FLOAT4_OID: u32 = 700;
/// PostgreSQL `FLOAT8` (`DOUBLE PRECISION`) type OID (`701`).
pub const FLOAT8_OID: u32 = 701;
/// PostgreSQL `UNKNOWN` literal type OID (`705`, UTF-8 string literal).
pub const UNKNOWN_OID: u32 = 705;
/// PostgreSQL `BPCHAR` (`CHAR(n)`) type OID (`1042`).
pub const BPCHAR_OID: u32 = 1042;
/// PostgreSQL `VARCHAR` type OID (`1043`).
pub const VARCHAR_OID: u32 = 1043;
/// PostgreSQL `DATE` type OID (`1082`).
pub const DATE_OID: u32 = 1082;
/// PostgreSQL `TIME WITHOUT TIME ZONE` type OID (`1083`).
pub const TIME_OID: u32 = 1083;
/// PostgreSQL `TIMESTAMP WITHOUT TIME ZONE` type OID (`1114`).
pub const TIMESTAMP_OID: u32 = 1114;
/// PostgreSQL `TIMESTAMP WITH TIME ZONE` type OID (`1184`).
pub const TIMESTAMPTZ_OID: u32 = 1184;
/// PostgreSQL `INTERVAL` type OID (`1186`).
pub const INTERVAL_OID: u32 = 1186;
/// PostgreSQL `BIT` type OID (`1560`).
pub const BIT_OID: u32 = 1560;
/// PostgreSQL `VARBIT` type OID (`1562`).
pub const VARBIT_OID: u32 = 1562;
/// PostgreSQL `NUMERIC` type OID (`1700`).
pub const NUMERIC_OID: u32 = 1700;
/// PostgreSQL anonymous `record` type OID (`2249`).
pub const RECORD_OID: u32 = 2249;
/// PostgreSQL `UUID` type OID (`2950`).
pub const UUID_OID: u32 = 2950;
/// PostgreSQL `JSONB` type OID (`3802`).
pub const JSONB_OID: u32 = 3802;

/// PostgreSQL `_xml` array OID (`143`).
pub const XML_ARRAY_OID: u32 = 143;
/// PostgreSQL `_json` array OID (`199`).
pub const JSON_ARRAY_OID: u32 = 199;
/// PostgreSQL `_bool` array OID (`1000`).
pub const BOOL_ARRAY_OID: u32 = 1000;
/// PostgreSQL `_bytea` array OID (`1001`).
pub const BYTEA_ARRAY_OID: u32 = 1001;
/// PostgreSQL `_char` / `_name` legacy array OID (`1002`).
pub const CHAR_ARRAY_OID: u32 = 1002;
/// PostgreSQL `_name` array OID (`1003`).
pub const NAME_ARRAY_OID: u32 = 1003;
/// PostgreSQL `_int2` array OID (`1005`).
pub const INT2_ARRAY_OID: u32 = 1005;
/// PostgreSQL `_int4` array OID (`1007`).
pub const INT4_ARRAY_OID: u32 = 1007;
/// PostgreSQL `_regproc` array OID (`1008`).
pub const REGPROC_ARRAY_OID: u32 = 1008;
/// PostgreSQL `_text` array OID (`1009`).
pub const TEXT_ARRAY_OID: u32 = 1009;
/// PostgreSQL `_xid` array OID (`1011`).
pub const XID_ARRAY_OID: u32 = 1011;
/// PostgreSQL `_cid` array OID (`1012`).
pub const CID_ARRAY_OID: u32 = 1012;
/// PostgreSQL `_bpchar` array OID (`1014`).
pub const BPCHAR_ARRAY_OID: u32 = 1014;
/// PostgreSQL `_varchar` array OID (`1015`).
pub const VARCHAR_ARRAY_OID: u32 = 1015;
/// PostgreSQL `_int8` array OID (`1016`).
pub const INT8_ARRAY_OID: u32 = 1016;
/// PostgreSQL `_box` array OID (`1020`, `delimiter = b';'`).
pub const BOX_ARRAY_OID: u32 = 1020;
/// PostgreSQL `_float4` array OID (`1021`).
pub const FLOAT4_ARRAY_OID: u32 = 1021;
/// PostgreSQL `_float8` array OID (`1022`).
pub const FLOAT8_ARRAY_OID: u32 = 1022;
/// PostgreSQL `_oid` array OID (`1028`).
pub const OID_ARRAY_OID: u32 = 1028;
/// PostgreSQL `_timestamp` array OID (`1115`).
pub const TIMESTAMP_ARRAY_OID: u32 = 1115;
/// PostgreSQL `_date` array OID (`1182`).
pub const DATE_ARRAY_OID: u32 = 1182;
/// PostgreSQL `_time` array OID (`1183`).
pub const TIME_ARRAY_OID: u32 = 1183;
/// PostgreSQL `_timestamptz` array OID (`1185`).
pub const TIMESTAMPTZ_ARRAY_OID: u32 = 1185;
/// PostgreSQL `_interval` array OID (`1187`).
pub const INTERVAL_ARRAY_OID: u32 = 1187;
/// PostgreSQL `_numeric` array OID (`1231`).
pub const NUMERIC_ARRAY_OID: u32 = 1231;
/// PostgreSQL `_bit` array OID (`1561`).
pub const BIT_ARRAY_OID: u32 = 1561;
/// PostgreSQL `_varbit` array OID (`1563`).
pub const VARBIT_ARRAY_OID: u32 = 1563;
/// PostgreSQL `_record` array OID (`2287`).
pub const RECORD_ARRAY_OID: u32 = 2287;
/// PostgreSQL `_uuid` array OID (`2951`).
pub const UUID_ARRAY_OID: u32 = 2951;
/// PostgreSQL `_jsonb` array OID (`3807`).
pub const JSONB_ARRAY_OID: u32 = 3807;

/// Maximum valid PostgreSQL `TIME` value (`24:00:00.000000` in microseconds).
pub const PG_TIME_MAX_MICROS: i64 = 86_400_000_000;
/// Positive infinity sentinel for PostgreSQL `DATE` (`i32::MAX`).
pub const PG_DATE_POS_INF: i32 = i32::MAX;
/// Negative infinity sentinel for PostgreSQL `DATE` (`i32::MIN`).
pub const PG_DATE_NEG_INF: i32 = i32::MIN;
/// Positive infinity sentinel for PostgreSQL `TIMESTAMP` and `TIMESTAMPTZ` (`i64::MAX`).
pub const PG_TS_POS_INF: i64 = i64::MAX;
/// Negative infinity sentinel for PostgreSQL `TIMESTAMP` and `TIMESTAMPTZ` (`i64::MIN`).
pub const PG_TS_NEG_INF: i64 = i64::MIN;
/// Positive infinity sentinel triple `(months, days, microseconds)` for PostgreSQL 18 `INTERVAL`.
pub const PG_INTERVAL_POS_INF: (i32, i32, i64) = (i32::MAX, i32::MAX, i64::MAX);
/// Negative infinity sentinel triple `(months, days, microseconds)` for PostgreSQL 18 `INTERVAL`.
pub const PG_INTERVAL_NEG_INF: (i32, i32, i64) = (i32::MIN, i32::MIN, i64::MIN);

/// Days separating the Unix epoch (`1970-01-01`) from the PostgreSQL epoch (`2000-01-01`).
pub const UNIX_TO_PG_EPOCH_DAYS: i64 = 10_957;
/// Microseconds separating the Unix epoch (`1970-01-01T00:00:00Z`) from the PostgreSQL epoch (`2000-01-01T00:00:00Z`).
pub const UNIX_TO_PG_EPOCH_MICROS: i128 = 946_684_800_000_000;
/// Milliseconds per calendar day (`86_400_000`).
pub const MILLIS_PER_DAY: i64 = 86_400_000;

/// Default per-field wire payload ceiling (`16 MiB`).
pub const DEFAULT_MAX_FIELD_BYTES: usize = 16 * 1024 * 1024;
/// Default container/JSON recursion ceiling (`32`).
pub const DEFAULT_MAX_NESTING_DEPTH: usize = 32;

/// PostgreSQL wire format code (`0` = text, `1` = binary).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i16)]
pub enum Format {
    /// Text wire representation (`0`).
    Text = 0,
    /// Binary wire representation (`1`).
    Binary = 1,
}

impl Format {
    /// Parse a wire format code (`0` or `1`).
    pub fn from_code(code: i16) -> Result<Self, PgCodecError> {
        match code {
            0 => Ok(Self::Text),
            1 => Ok(Self::Binary),
            other => Err(PgCodecError::Protocol(format!(
                "invalid PostgreSQL column format code {other}"
            ))),
        }
    }

    /// Return the wire integer code (`0` or `1`).
    pub const fn code(self) -> i16 {
        self as i16
    }
}

/// Arbitrary-precision PostgreSQL `NUMERIC` value in base-10000 digit groups.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PgNumeric {
    /// Finite decimal value with base-10000 `digits` (`0..=9999`), base-10000 `weight`, and display scale `dscale`.
    Finite {
        negative: bool,
        weight: i16,
        dscale: u16,
        digits: Vec<i16>,
    },
    /// Quiet `NaN`.
    NaN,
    /// Positive `Infinity`.
    PosInf,
    /// Negative `-Infinity`.
    NegInf,
}

impl PgNumeric {
    /// Construct a [`PgNumeric`] from base-10 digits and a base-10 exponent (matching Python `Decimal.as_tuple()`).
    pub fn from_decimal_parts(
        negative: bool,
        base10_digits: &[u8],
        exponent: i32,
        signaling_nan: bool,
    ) -> Result<Self, PgCodecError> {
        super::numeric::numeric_from_decimal_parts(negative, base10_digits, exponent, signaling_nan)
    }

    /// Render the exact canonical decimal string preserving `dscale` trailing zeros.
    pub fn to_canonical_string(&self) -> String {
        super::numeric::encode_numeric_text(self)
    }
}

/// Discriminant for PostgreSQL temporal types.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TemporalKind {
    /// PostgreSQL `DATE` (`OID 1082`).
    Date,
    /// PostgreSQL `TIME` (`OID 1083`).
    Time,
    /// PostgreSQL `TIMESTAMP WITHOUT TIME ZONE` (`OID 1114`).
    Timestamp,
    /// PostgreSQL `TIMESTAMP WITH TIME ZONE` (`OID 1184`).
    TimestampTz,
}

/// Discriminant for `pgvector` vector types.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum VectorKind {
    /// 32-bit float `vector`.
    Vector,
    /// 16-bit IEEE-754 float `halfvec`.
    HalfVec,
}

/// Arrow dictionary key integer type discriminant.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DictKeyType {
    Int8,
    Int16,
    Int32,
    Int64,
    UInt8,
    UInt16,
    UInt32,
    UInt64,
}

/// Target PostgreSQL wire encoding kind for Arrow integer arrays.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IntTargetKind {
    Int2,
    Int4,
    Int8,
    OidU32,
    Numeric,
}

/// Target PostgreSQL wire encoding kind for Arrow floating-point arrays.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FloatTargetKind {
    Float4,
    Float8,
}

/// Target PostgreSQL wire encoding kind for Arrow UTF-8 string arrays.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StringTargetKind {
    Text,
    Json,
    NumericDecimal,
}

/// Target PostgreSQL wire encoding kind for Arrow binary arrays.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BinaryTargetKind {
    Bytea,
    Uuid,
}

/// Target PostgreSQL temporal kind for lossless `StructArray` temporal encodings.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TemporalStructTarget {
    Date,
    Timestamp,
    TimestampTz,
}

/// Look up the built-in PostgreSQL array OID corresponding to a scalar element OID.
pub const fn array_oid_for_element(element_oid: u32) -> Option<u32> {
    match element_oid {
        BOOL_OID => Some(BOOL_ARRAY_OID),
        BYTEA_OID => Some(BYTEA_ARRAY_OID),
        NAME_OID => Some(NAME_ARRAY_OID),
        INT8_OID => Some(INT8_ARRAY_OID),
        INT2_OID => Some(INT2_ARRAY_OID),
        INT4_OID => Some(INT4_ARRAY_OID),
        REGPROC_OID => Some(REGPROC_ARRAY_OID),
        TEXT_OID => Some(TEXT_ARRAY_OID),
        OID_OID => Some(OID_ARRAY_OID),
        XID_OID => Some(XID_ARRAY_OID),
        CID_OID => Some(CID_ARRAY_OID),
        JSON_OID => Some(JSON_ARRAY_OID),
        XML_OID => Some(XML_ARRAY_OID),
        BOX_OID => Some(BOX_ARRAY_OID),
        FLOAT4_OID => Some(FLOAT4_ARRAY_OID),
        FLOAT8_OID => Some(FLOAT8_ARRAY_OID),
        BPCHAR_OID => Some(BPCHAR_ARRAY_OID),
        VARCHAR_OID => Some(VARCHAR_ARRAY_OID),
        DATE_OID => Some(DATE_ARRAY_OID),
        TIME_OID => Some(TIME_ARRAY_OID),
        TIMESTAMP_OID => Some(TIMESTAMP_ARRAY_OID),
        TIMESTAMPTZ_OID => Some(TIMESTAMPTZ_ARRAY_OID),
        INTERVAL_OID => Some(INTERVAL_ARRAY_OID),
        BIT_OID => Some(BIT_ARRAY_OID),
        VARBIT_OID => Some(VARBIT_ARRAY_OID),
        NUMERIC_OID => Some(NUMERIC_ARRAY_OID),
        RECORD_OID => Some(RECORD_ARRAY_OID),
        UUID_OID => Some(UUID_ARRAY_OID),
        JSONB_OID => Some(JSONB_ARRAY_OID),
        _ => None,
    }
}
