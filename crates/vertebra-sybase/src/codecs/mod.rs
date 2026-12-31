//! Sybase TDS 5.0 type identifiers, column metadata, cell values, and wire codecs.

use chrono::{NaiveDate, NaiveDateTime, NaiveTime};

use crate::errors::SybaseError;

pub mod numeric;
pub mod temporal;
pub mod text;

/// Sybase TDS 5.0 wire type identifiers.
#[repr(u8)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SybaseTypeId {
    Null = 0x1F,
    Image = 0x22,
    Text = 0x23,
    VarBinary = 0x25,
    IntN = 0x26,
    VarChar = 0x27,
    Binary = 0x2D,
    Char = 0x2F,
    Int1 = 0x30,
    Date = 0x31,
    Bit = 0x32,
    Time = 0x33,
    Int2 = 0x34,
    Int4 = 0x38,
    DateTime4 = 0x3A,
    Flt4 = 0x3B,
    Money = 0x3C,
    DateTime = 0x3D,
    Flt8 = 0x3E,
    UInt2 = 0x41,
    UInt4 = 0x42,
    UInt8 = 0x43,
    UIntN = 0x44,
    DecimalN = 0x6A,
    NumericN = 0x6C,
    FltN = 0x6D,
    MoneyN = 0x6E,
    DateTimeN = 0x6F,
    Money4 = 0x7A,
    DateN = 0x7B,
    TimeN = 0x93,
    UniText = 0xAE,
    LongChar = 0xAF,
    SInt1 = 0xB0,
    BigDateTimeN = 0xBB,
    BigTimeN = 0xBC,
    Int8 = 0xBF,
    LongBinary = 0xE1,
}

impl TryFrom<u8> for SybaseTypeId {
    type Error = SybaseError;

    fn try_from(value: u8) -> Result<Self, Self::Error> {
        match value {
            0x1F => Ok(Self::Null),
            0x22 => Ok(Self::Image),
            0x23 => Ok(Self::Text),
            0x25 => Ok(Self::VarBinary),
            0x26 => Ok(Self::IntN),
            0x27 => Ok(Self::VarChar),
            0x2D => Ok(Self::Binary),
            0x2F => Ok(Self::Char),
            0x30 => Ok(Self::Int1),
            0x31 => Ok(Self::Date),
            0x32 => Ok(Self::Bit),
            0x33 => Ok(Self::Time),
            0x34 => Ok(Self::Int2),
            0x38 => Ok(Self::Int4),
            0x3A => Ok(Self::DateTime4),
            0x3B => Ok(Self::Flt4),
            0x3C => Ok(Self::Money),
            0x3D => Ok(Self::DateTime),
            0x3E => Ok(Self::Flt8),
            0x41 => Ok(Self::UInt2),
            0x42 => Ok(Self::UInt4),
            0x43 => Ok(Self::UInt8),
            0x44 => Ok(Self::UIntN),
            0x6A => Ok(Self::DecimalN),
            0x6C => Ok(Self::NumericN),
            0x6D => Ok(Self::FltN),
            0x6E => Ok(Self::MoneyN),
            0x6F => Ok(Self::DateTimeN),
            0x7A => Ok(Self::Money4),
            0x7B => Ok(Self::DateN),
            0x93 => Ok(Self::TimeN),
            0xAE => Ok(Self::UniText),
            0xAF => Ok(Self::LongChar),
            0xB0 => Ok(Self::SInt1),
            0xBB => Ok(Self::BigDateTimeN),
            0xBC => Ok(Self::BigTimeN),
            0xBF => Ok(Self::Int8),
            0xE1 => Ok(Self::LongBinary),
            other => Err(SybaseError::protocol(format!(
                "unknown Sybase TDS 5.0 data type 0x{other:02X}"
            ))),
        }
    }
}

/// Metadata describing a single Sybase result column or parameter.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SybaseColumnMeta {
    pub name: String,
    pub label: String,
    pub catalog: String,
    pub schema: String,
    pub table: String,
    pub status: u32,
    pub usertype: u32,
    pub data_type: SybaseTypeId,
    pub max_len: u32,
    pub precision: u8,
    pub scale: u8,
    pub nullable: bool,
}

impl SybaseColumnMeta {
    /// Return `true` when this column is `UNICHAR` (usertype `34`) or `UNIVARCHAR` (usertype `35`)
    /// carried over `LONGBINARY`.
    pub const fn is_unicode_binary(&self) -> bool {
        matches!(self.data_type, SybaseTypeId::LongBinary) && matches!(self.usertype, 34 | 35)
    }

    /// Return `true` when this column is `UNITEXT` carried over `IMAGE` (usertype `36`).
    pub const fn is_unitext_image(&self) -> bool {
        matches!(self.data_type, SybaseTypeId::Image) && self.usertype == 36
    }
}

/// Exact fixed-point decimal value (`precision` in `1..=38`, `scale <= precision`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SybaseDecimal {
    pub mantissa: i128,
    pub precision: u8,
    pub scale: u8,
}

impl SybaseDecimal {
    /// Construct a validated [`SybaseDecimal`].
    pub fn new(mantissa: i128, precision: u8, scale: u8) -> Result<Self, SybaseError> {
        if !(1..=38).contains(&precision) {
            return Err(SybaseError::data(format!(
                "Sybase decimal precision {precision} out of range 1..=38"
            )));
        }
        if scale > precision {
            return Err(SybaseError::data(format!(
                "Sybase decimal scale {scale} exceeds precision {precision}"
            )));
        }
        Ok(Self {
            mantissa,
            precision,
            scale,
        })
    }

    /// Format this exact decimal with its declared scale.
    pub fn format_decimal(&self) -> String {
        if self.scale == 0 {
            return self.mantissa.to_string();
        }
        let sign = if self.mantissa < 0 { "-" } else { "" };
        let abs = self.mantissa.unsigned_abs();
        let divisor = 10_u128.pow(u32::from(self.scale));
        let int_part = abs / divisor;
        let frac_part = abs % divisor;
        format!(
            "{sign}{int_part}.{frac_part:0pad$}",
            pad = usize::from(self.scale)
        )
    }
}

/// Decoded Sybase cell value owned independently of any wire buffer.
#[derive(Clone, Debug, PartialEq)]
pub enum SybaseCellValue {
    Null,
    Bool(bool),
    Int64(i64),
    UInt64(u64),
    Float32(f32),
    Float64(f64),
    Decimal(SybaseDecimal),
    String(String),
    Bytes(Vec<u8>),
    Date(NaiveDate),
    Time(NaiveTime),
    DateTime(NaiveDateTime),
}

/// Complete decoded result set returned by a Sybase statement.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct SybaseQueryResult {
    pub columns: Vec<SybaseColumnMeta>,
    pub rows: Vec<Vec<SybaseCellValue>>,
    pub rows_affected: i64,
    pub return_status: Option<i32>,
    pub warnings: Vec<String>,
}
