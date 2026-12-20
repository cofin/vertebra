//! Arrow-to-Python scalar and batch conversion helpers.

use std::collections::HashMap;

use arrow_array::types::{
    Int8Type, Int16Type, Int32Type, Int64Type, UInt8Type, UInt16Type, UInt32Type, UInt64Type,
};
use arrow_array::{
    Array, BinaryArray, BinaryViewArray, BooleanArray, Date32Array, Date64Array, Decimal128Array,
    Decimal256Array, DictionaryArray, DurationMicrosecondArray, DurationMillisecondArray,
    DurationNanosecondArray, DurationSecondArray, FixedSizeBinaryArray, FixedSizeListArray,
    Float16Array, Float32Array, Float64Array, Int8Array, Int16Array, Int32Array, Int64Array,
    IntervalDayTimeArray, IntervalMonthDayNanoArray, IntervalYearMonthArray, LargeBinaryArray,
    LargeListArray, LargeStringArray, ListArray, MapArray, NullArray, RecordBatch, StringArray,
    StringViewArray, StructArray, Time32MillisecondArray, Time32SecondArray,
    Time64MicrosecondArray, Time64NanosecondArray, TimestampMicrosecondArray,
    TimestampMillisecondArray, TimestampNanosecondArray, TimestampSecondArray, UInt8Array,
    UInt16Array, UInt32Array, UInt64Array,
};
use pyo3::IntoPyObjectExt;
use pyo3::exceptions::{PyNotImplementedError, PyOverflowError, PyValueError};
use pyo3::ffi;
use pyo3::prelude::*;
use pyo3::types::{
    PyBool, PyBytes, PyDate, PyDateTime, PyDelta, PyDict, PyList, PyString, PyTime, PyTuple,
    PyTzInfo,
};
use vertebra_db::civil::{MICROS_PER_DAY, civil_from_days};

const MIN_PY_EPOCH_DAYS: i64 = -719_162;
const MAX_PY_EPOCH_DAYS: i64 = 2_932_896;

pub(super) struct PyArrowDecodeHelpers<'py> {
    decimal_cls: Option<Bound<'py, PyAny>>,
    utc_tz: Option<Bound<'py, PyTzInfo>>,
    zoneinfo_cls: Option<Bound<'py, PyAny>>,
    tz_cache: HashMap<String, Bound<'py, PyAny>>,
}

enum TimestampTz<'py> {
    Naive,
    Utc,
    Zone(Bound<'py, PyAny>),
}

impl<'py> PyArrowDecodeHelpers<'py> {
    pub(super) fn new() -> Self {
        Self {
            decimal_cls: None,
            utc_tz: None,
            zoneinfo_cls: None,
            tz_cache: HashMap::new(),
        }
    }

    fn decimal_cls(&mut self, py: Python<'py>) -> PyResult<&Bound<'py, PyAny>> {
        if self.decimal_cls.is_none() {
            let cls = py
                .import(pyo3::intern!(py, "decimal"))?
                .getattr(pyo3::intern!(py, "Decimal"))?;
            self.decimal_cls = Some(cls);
        }
        Ok(self.decimal_cls.as_ref().expect("initialized"))
    }

    fn utc_tz(&mut self, py: Python<'py>) -> PyResult<Bound<'py, PyTzInfo>> {
        if let Some(ref utc) = self.utc_tz {
            return Ok(utc.clone());
        }
        let utc = PyTzInfo::utc(py)?.to_owned();
        self.utc_tz = Some(utc.clone());
        Ok(utc)
    }

    fn date_from_days(py: Python<'py>, days: i64) -> PyResult<Bound<'py, PyAny>> {
        if !(MIN_PY_EPOCH_DAYS..=MAX_PY_EPOCH_DAYS).contains(&days) {
            return Err(PyValueError::new_err(format!(
                "Arrow date days {days} out of Python date range"
            )));
        }
        let (year, month, day) = civil_from_days(days);
        Ok(PyDate::new(py, year as i32, month as u8, day as u8)?.into_any())
    }

    fn time_from_us(py: Python<'py>, total_us: i64) -> PyResult<Bound<'py, PyAny>> {
        if !(0..MICROS_PER_DAY).contains(&total_us) {
            return Err(PyValueError::new_err(format!(
                "Arrow time microseconds {total_us} out of range"
            )));
        }
        let secs = (total_us / 1_000_000) as u32;
        let us = (total_us % 1_000_000) as u32;
        Ok(PyTime::new(
            py,
            (secs / 3_600) as u8,
            ((secs % 3_600) / 60) as u8,
            (secs % 60) as u8,
            us,
            None,
        )?
        .into_any())
    }

    fn timedelta_from_days_us(py: Python<'py>, days: i64, us: i64) -> PyResult<Bound<'py, PyAny>> {
        let total_secs = us.div_euclid(1_000_000);
        let rem_us = us.rem_euclid(1_000_000) as i32;
        let extra_days = total_secs.div_euclid(86_400);
        let rem_secs = total_secs.rem_euclid(86_400) as i32;
        let norm_days = days
            .checked_add(extra_days)
            .and_then(|d| i32::try_from(d).ok())
            .ok_or_else(|| PyOverflowError::new_err("Arrow timedelta days overflow"))?;
        Ok(PyDelta::new(py, norm_days, rem_secs, rem_us, true)?.into_any())
    }

    fn resolve_tzinfo(&mut self, py: Python<'py>, tz: &str) -> PyResult<Bound<'py, PyAny>> {
        if let Some(cached) = self.tz_cache.get(tz) {
            return Ok(cached.clone());
        }
        if let Some(rest) = tz.strip_prefix('+').or_else(|| tz.strip_prefix('-')) {
            let sign: i32 = if tz.starts_with('-') { -1 } else { 1 };
            let (hh_s, mm_s) = match rest.split_once(':') {
                Some((h, m)) => (h, m),
                None if rest.len() == 4 => (&rest[..2], &rest[2..]),
                None if rest.len() == 2 => (rest, "00"),
                _ => ("", ""),
            };
            if let (Ok(hh), Ok(mm)) = (hh_s.parse::<i32>(), mm_s.parse::<i32>()) {
                let total_secs = sign
                    .checked_mul(
                        hh.saturating_mul(3_600)
                            .saturating_add(mm.saturating_mul(60)),
                    )
                    .ok_or_else(|| PyValueError::new_err("Arrow timezone offset overflow"))?;
                let delta = PyDelta::new(py, 0, total_secs, 0, true)?;
                let tz_obj = PyTzInfo::fixed_offset(py, delta)?.into_any();
                self.tz_cache.insert(tz.to_owned(), tz_obj.clone());
                return Ok(tz_obj);
            }
        }
        if self.zoneinfo_cls.is_none() {
            let cls = py
                .import(pyo3::intern!(py, "zoneinfo"))?
                .getattr(pyo3::intern!(py, "ZoneInfo"))?;
            self.zoneinfo_cls = Some(cls);
        }
        let tz_obj = self
            .zoneinfo_cls
            .as_ref()
            .expect("initialized")
            .call1((tz,))?;
        self.tz_cache.insert(tz.to_owned(), tz_obj.clone());
        Ok(tz_obj)
    }

    fn resolve_timestamp_tz(
        &mut self,
        py: Python<'py>,
        tz: Option<&str>,
    ) -> PyResult<TimestampTz<'py>> {
        let Some(tz_str) = tz.filter(|s| !s.is_empty()) else {
            return Ok(TimestampTz::Naive);
        };
        if tz_str.eq_ignore_ascii_case("UTC")
            || tz_str == "Z"
            || tz_str == "+00:00"
            || tz_str == "+0000"
        {
            return Ok(TimestampTz::Utc);
        }
        Ok(TimestampTz::Zone(self.resolve_tzinfo(py, tz_str)?))
    }

    fn timestamp_from_days_us_tz(
        &mut self,
        py: Python<'py>,
        days: i64,
        rem_us: i64,
        tz: &TimestampTz<'py>,
    ) -> PyResult<Bound<'py, PyAny>> {
        if !(MIN_PY_EPOCH_DAYS..=MAX_PY_EPOCH_DAYS).contains(&days) {
            return Err(PyValueError::new_err(format!(
                "Arrow timestamp days {days} out of Python datetime range"
            )));
        }
        let (year, month, day) = civil_from_days(days);
        let total_secs = (rem_us / 1_000_000) as u32;
        let us = (rem_us % 1_000_000) as u32;
        let (hour, min, sec) = (
            (total_secs / 3_600) as u8,
            ((total_secs % 3_600) / 60) as u8,
            (total_secs % 60) as u8,
        );
        match tz {
            TimestampTz::Naive => Ok(PyDateTime::new(
                py,
                year as i32,
                month as u8,
                day as u8,
                hour,
                min,
                sec,
                us,
                None,
            )?
            .into_any()),
            TimestampTz::Utc => {
                let utc = self.utc_tz(py)?;
                Ok(PyDateTime::new(
                    py,
                    year as i32,
                    month as u8,
                    day as u8,
                    hour,
                    min,
                    sec,
                    us,
                    Some(&utc),
                )?
                .into_any())
            }
            TimestampTz::Zone(tz_obj) => {
                let utc = self.utc_tz(py)?;
                let dt_utc = PyDateTime::new(
                    py,
                    year as i32,
                    month as u8,
                    day as u8,
                    hour,
                    min,
                    sec,
                    us,
                    Some(&utc),
                )?;
                dt_utc.call_method1(pyo3::intern!(py, "astimezone"), (tz_obj,))
            }
        }
    }
}

enum DictKeys<'a> {
    Int8(&'a Int8Array),
    Int16(&'a Int16Array),
    Int32(&'a Int32Array),
    Int64(&'a Int64Array),
    UInt8(&'a UInt8Array),
    UInt16(&'a UInt16Array),
    UInt32(&'a UInt32Array),
    UInt64(&'a UInt64Array),
}

impl DictKeys<'_> {
    #[inline]
    fn is_null(&self, row: usize) -> bool {
        match self {
            Self::Int8(a) => a.is_null(row),
            Self::Int16(a) => a.is_null(row),
            Self::Int32(a) => a.is_null(row),
            Self::Int64(a) => a.is_null(row),
            Self::UInt8(a) => a.is_null(row),
            Self::UInt16(a) => a.is_null(row),
            Self::UInt32(a) => a.is_null(row),
            Self::UInt64(a) => a.is_null(row),
        }
    }

    #[inline]
    fn key_index(&self, row: usize) -> PyResult<usize> {
        match self {
            Self::Int8(a) => usize::try_from(a.value(row))
                .map_err(|_| PyValueError::new_err("negative Arrow dictionary key")),
            Self::Int16(a) => usize::try_from(a.value(row))
                .map_err(|_| PyValueError::new_err("negative Arrow dictionary key")),
            Self::Int32(a) => usize::try_from(a.value(row))
                .map_err(|_| PyValueError::new_err("negative Arrow dictionary key")),
            Self::Int64(a) => usize::try_from(a.value(row))
                .map_err(|_| PyValueError::new_err("negative Arrow dictionary key")),
            Self::UInt8(a) => Ok(usize::from(a.value(row))),
            Self::UInt16(a) => Ok(usize::from(a.value(row))),
            Self::UInt32(a) => usize::try_from(a.value(row))
                .map_err(|_| PyValueError::new_err("Arrow dictionary key overflow")),
            Self::UInt64(a) => usize::try_from(a.value(row))
                .map_err(|_| PyValueError::new_err("Arrow dictionary key overflow")),
        }
    }
}

enum ColumnReader<'a, 'py> {
    Null,
    Boolean(&'a BooleanArray),
    Int8(&'a Int8Array),
    Int16(&'a Int16Array),
    Int32(&'a Int32Array),
    Int64(&'a Int64Array),
    UInt8(&'a UInt8Array),
    UInt16(&'a UInt16Array),
    UInt32(&'a UInt32Array),
    UInt64(&'a UInt64Array),
    Float16(&'a Float16Array),
    Float32(&'a Float32Array),
    Float64(&'a Float64Array),
    Utf8(&'a StringArray),
    LargeUtf8(&'a LargeStringArray),
    Utf8View(&'a StringViewArray),
    Binary(&'a BinaryArray),
    LargeBinary(&'a LargeBinaryArray),
    BinaryView(&'a BinaryViewArray),
    FixedSizeBinary(&'a FixedSizeBinaryArray),
    Decimal128(&'a Decimal128Array),
    Decimal256(&'a Decimal256Array),
    Date32(&'a Date32Array),
    Date64(&'a Date64Array),
    Time32Second(&'a Time32SecondArray),
    Time32Millisecond(&'a Time32MillisecondArray),
    Time64Microsecond(&'a Time64MicrosecondArray),
    Time64Nanosecond(&'a Time64NanosecondArray),
    TimestampSecond(&'a TimestampSecondArray, TimestampTz<'py>),
    TimestampMillisecond(&'a TimestampMillisecondArray, TimestampTz<'py>),
    TimestampMicrosecond(&'a TimestampMicrosecondArray, TimestampTz<'py>),
    TimestampNanosecond(&'a TimestampNanosecondArray, TimestampTz<'py>),
    DurationSecond(&'a DurationSecondArray),
    DurationMillisecond(&'a DurationMillisecondArray),
    DurationMicrosecond(&'a DurationMicrosecondArray),
    DurationNanosecond(&'a DurationNanosecondArray),
    IntervalDayTime(&'a IntervalDayTimeArray),
    IntervalYearMonth(&'a IntervalYearMonthArray),
    IntervalMonthDayNano(&'a IntervalMonthDayNanoArray),
    List(&'a ListArray, Box<ColumnReader<'a, 'py>>),
    LargeList(&'a LargeListArray, Box<ColumnReader<'a, 'py>>),
    FixedSizeList(&'a FixedSizeListArray, Box<ColumnReader<'a, 'py>>),
    Struct {
        array: &'a StructArray,
        fields: Vec<(Bound<'py, PyString>, ColumnReader<'a, 'py>)>,
    },
    Map {
        array: &'a MapArray,
        keys: Box<ColumnReader<'a, 'py>>,
        vals: Box<ColumnReader<'a, 'py>>,
    },
    Dictionary {
        keys: DictKeys<'a>,
        values_len: usize,
        values: Box<ColumnReader<'a, 'py>>,
    },
    Unsupported(&'a dyn Array),
}

impl<'a, 'py> ColumnReader<'a, 'py> {
    fn try_new(
        py: Python<'py>,
        arr: &'a dyn Array,
        helpers: &mut PyArrowDecodeHelpers<'py>,
    ) -> PyResult<Self> {
        let any = arr.as_any();
        if any.is::<NullArray>() {
            return Ok(Self::Null);
        }
        macro_rules! try_simple {
            ($(($ty:ty, $var:ident)),+ $(,)?) => {
                $(if let Some(a) = any.downcast_ref::<$ty>() { return Ok(Self::$var(a)); })+
            };
        }
        try_simple!(
            (BooleanArray, Boolean),
            (Int8Array, Int8),
            (Int16Array, Int16),
            (Int32Array, Int32),
            (Int64Array, Int64),
            (UInt8Array, UInt8),
            (UInt16Array, UInt16),
            (UInt32Array, UInt32),
            (UInt64Array, UInt64),
            (Float16Array, Float16),
            (Float32Array, Float32),
            (Float64Array, Float64),
            (StringArray, Utf8),
            (LargeStringArray, LargeUtf8),
            (StringViewArray, Utf8View),
            (BinaryArray, Binary),
            (LargeBinaryArray, LargeBinary),
            (BinaryViewArray, BinaryView),
            (FixedSizeBinaryArray, FixedSizeBinary),
            (Decimal128Array, Decimal128),
            (Decimal256Array, Decimal256),
            (Date32Array, Date32),
            (Date64Array, Date64),
            (Time32SecondArray, Time32Second),
            (Time32MillisecondArray, Time32Millisecond),
            (Time64MicrosecondArray, Time64Microsecond),
            (Time64NanosecondArray, Time64Nanosecond),
            (DurationSecondArray, DurationSecond),
            (DurationMillisecondArray, DurationMillisecond),
            (DurationMicrosecondArray, DurationMicrosecond),
            (DurationNanosecondArray, DurationNanosecond),
            (IntervalDayTimeArray, IntervalDayTime),
            (IntervalYearMonthArray, IntervalYearMonth),
            (IntervalMonthDayNanoArray, IntervalMonthDayNano),
        );
        macro_rules! try_ts {
            ($(($ty:ty, $var:ident)),+ $(,)?) => {
                $(if let Some(a) = any.downcast_ref::<$ty>() {
                    let tz = if a.null_count() < a.len() {
                        helpers.resolve_timestamp_tz(py, a.timezone())?
                    } else {
                        TimestampTz::Naive
                    };
                    return Ok(Self::$var(a, tz));
                })+
            };
        }
        try_ts!(
            (TimestampSecondArray, TimestampSecond),
            (TimestampMillisecondArray, TimestampMillisecond),
            (TimestampMicrosecondArray, TimestampMicrosecond),
            (TimestampNanosecondArray, TimestampNanosecond),
        );
        macro_rules! try_list {
            ($(($ty:ty, $var:ident)),+ $(,)?) => {
                $(if let Some(a) = any.downcast_ref::<$ty>() {
                    let child = Self::try_new(py, a.values().as_ref(), helpers)?;
                    return Ok(Self::$var(a, Box::new(child)));
                })+
            };
        }
        try_list!(
            (ListArray, List),
            (LargeListArray, LargeList),
            (FixedSizeListArray, FixedSizeList),
        );
        if let Some(a) = any.downcast_ref::<StructArray>() {
            let mut fields = Vec::with_capacity(a.num_columns());
            for (field, col) in a.fields().iter().zip(a.columns().iter()) {
                fields.push((
                    PyString::new(py, field.name()),
                    Self::try_new(py, col.as_ref(), helpers)?,
                ));
            }
            return Ok(Self::Struct { array: a, fields });
        }
        if let Some(a) = any.downcast_ref::<MapArray>() {
            let keys = Self::try_new(py, a.keys().as_ref(), helpers)?;
            let vals = Self::try_new(py, a.values().as_ref(), helpers)?;
            return Ok(Self::Map {
                array: a,
                keys: Box::new(keys),
                vals: Box::new(vals),
            });
        }
        macro_rules! try_dict {
            ($(($key_ty:ty, $var:ident)),+ $(,)?) => {
                $(if let Some(a) = any.downcast_ref::<DictionaryArray<$key_ty>>() {
                    let values_arr = a.values().as_ref();
                    let values = Self::try_new(py, values_arr, helpers)?;
                    return Ok(Self::Dictionary {
                        keys: DictKeys::$var(a.keys()),
                        values_len: values_arr.len(),
                        values: Box::new(values),
                    });
                })+
            };
        }
        try_dict!(
            (Int8Type, Int8),
            (Int16Type, Int16),
            (Int32Type, Int32),
            (Int64Type, Int64),
            (UInt8Type, UInt8),
            (UInt16Type, UInt16),
            (UInt32Type, UInt32),
            (UInt64Type, UInt64),
        );
        Ok(Self::Unsupported(arr))
    }

    #[inline]
    fn read(
        &self,
        py: Python<'py>,
        row: usize,
        helpers: &mut PyArrowDecodeHelpers<'py>,
    ) -> PyResult<Bound<'py, PyAny>> {
        macro_rules! guard_null {
            ($a:expr) => {
                if $a.is_null(row) {
                    return Ok(py.None().into_bound(py));
                }
            };
        }
        match self {
            Self::Null => Ok(py.None().into_bound(py)),
            Self::Boolean(a) => {
                guard_null!(a);
                Ok(PyBool::new(py, a.value(row)).to_owned().into_any())
            }
            Self::Int8(a) => read_primitive(py, *a, row),
            Self::Int16(a) => read_primitive(py, *a, row),
            Self::Int32(a) => read_primitive(py, *a, row),
            Self::Int64(a) => read_primitive(py, *a, row),
            Self::UInt8(a) => read_primitive(py, *a, row),
            Self::UInt16(a) => read_primitive(py, *a, row),
            Self::UInt32(a) => read_primitive(py, *a, row),
            Self::UInt64(a) => read_primitive(py, *a, row),
            Self::Float16(a) => {
                guard_null!(a);
                Ok(f32::from(a.value(row)).into_pyobject(py)?.into_any())
            }
            Self::Float32(a) => read_primitive(py, *a, row),
            Self::Float64(a) => read_primitive(py, *a, row),
            Self::Utf8(a) => {
                guard_null!(a);
                Ok(PyString::new(py, a.value(row)).into_any())
            }
            Self::LargeUtf8(a) => {
                guard_null!(a);
                Ok(PyString::new(py, a.value(row)).into_any())
            }
            Self::Utf8View(a) => {
                guard_null!(a);
                Ok(PyString::new(py, a.value(row)).into_any())
            }
            Self::Binary(a) => {
                guard_null!(a);
                Ok(PyBytes::new(py, a.value(row)).into_any())
            }
            Self::LargeBinary(a) => {
                guard_null!(a);
                Ok(PyBytes::new(py, a.value(row)).into_any())
            }
            Self::BinaryView(a) => {
                guard_null!(a);
                Ok(PyBytes::new(py, a.value(row)).into_any())
            }
            Self::FixedSizeBinary(a) => {
                guard_null!(a);
                Ok(PyBytes::new(py, a.value(row)).into_any())
            }
            Self::Decimal128(a) => {
                guard_null!(a);
                helpers.decimal_cls(py)?.call1((a.value_as_string(row),))
            }
            Self::Decimal256(a) => {
                guard_null!(a);
                helpers.decimal_cls(py)?.call1((a.value_as_string(row),))
            }
            Self::Date32(a) => {
                guard_null!(a);
                PyArrowDecodeHelpers::date_from_days(py, i64::from(a.value(row)))
            }
            Self::Date64(a) => {
                guard_null!(a);
                PyArrowDecodeHelpers::date_from_days(py, a.value(row).div_euclid(86_400_000))
            }
            Self::Time32Second(a) => {
                guard_null!(a);
                PyArrowDecodeHelpers::time_from_us(py, i64::from(a.value(row)) * 1_000_000)
            }
            Self::Time32Millisecond(a) => {
                guard_null!(a);
                PyArrowDecodeHelpers::time_from_us(py, i64::from(a.value(row)) * 1_000)
            }
            Self::Time64Microsecond(a) => {
                guard_null!(a);
                PyArrowDecodeHelpers::time_from_us(py, a.value(row))
            }
            Self::Time64Nanosecond(a) => {
                guard_null!(a);
                PyArrowDecodeHelpers::time_from_us(py, a.value(row).div_euclid(1_000))
            }
            Self::TimestampSecond(a, tz) => {
                guard_null!(a);
                let v = a.value(row);
                helpers.timestamp_from_days_us_tz(
                    py,
                    v.div_euclid(86_400),
                    v.rem_euclid(86_400) * 1_000_000,
                    tz,
                )
            }
            Self::TimestampMillisecond(a, tz) => {
                guard_null!(a);
                let v = a.value(row);
                helpers.timestamp_from_days_us_tz(
                    py,
                    v.div_euclid(86_400_000),
                    v.rem_euclid(86_400_000) * 1_000,
                    tz,
                )
            }
            Self::TimestampMicrosecond(a, tz) => {
                guard_null!(a);
                let v = a.value(row);
                helpers.timestamp_from_days_us_tz(
                    py,
                    v.div_euclid(MICROS_PER_DAY),
                    v.rem_euclid(MICROS_PER_DAY),
                    tz,
                )
            }
            Self::TimestampNanosecond(a, tz) => {
                guard_null!(a);
                let v = a.value(row).div_euclid(1_000);
                helpers.timestamp_from_days_us_tz(
                    py,
                    v.div_euclid(MICROS_PER_DAY),
                    v.rem_euclid(MICROS_PER_DAY),
                    tz,
                )
            }
            Self::DurationSecond(a) => {
                guard_null!(a);
                let v = a.value(row);
                PyArrowDecodeHelpers::timedelta_from_days_us(
                    py,
                    v.div_euclid(86_400),
                    v.rem_euclid(86_400) * 1_000_000,
                )
            }
            Self::DurationMillisecond(a) => {
                guard_null!(a);
                let v = a.value(row);
                PyArrowDecodeHelpers::timedelta_from_days_us(
                    py,
                    v.div_euclid(86_400_000),
                    v.rem_euclid(86_400_000) * 1_000,
                )
            }
            Self::DurationMicrosecond(a) => {
                guard_null!(a);
                let v = a.value(row);
                PyArrowDecodeHelpers::timedelta_from_days_us(
                    py,
                    v.div_euclid(MICROS_PER_DAY),
                    v.rem_euclid(MICROS_PER_DAY),
                )
            }
            Self::DurationNanosecond(a) => {
                guard_null!(a);
                let v = a.value(row).div_euclid(1_000);
                PyArrowDecodeHelpers::timedelta_from_days_us(
                    py,
                    v.div_euclid(MICROS_PER_DAY),
                    v.rem_euclid(MICROS_PER_DAY),
                )
            }
            Self::IntervalDayTime(a) => {
                guard_null!(a);
                let v = a.value(row);
                PyArrowDecodeHelpers::timedelta_from_days_us(
                    py,
                    i64::from(v.days),
                    i64::from(v.milliseconds) * 1_000,
                )
            }
            Self::IntervalYearMonth(a) => {
                guard_null!(a);
                Ok((a.value(row), 0i32, 0i64).into_pyobject(py)?.into_any())
            }
            Self::IntervalMonthDayNano(a) => {
                guard_null!(a);
                let v = a.value(row);
                if v.months == 0 {
                    return PyArrowDecodeHelpers::timedelta_from_days_us(
                        py,
                        i64::from(v.days),
                        v.nanoseconds / 1_000,
                    );
                }
                Ok((v.months, v.days, v.nanoseconds)
                    .into_pyobject(py)?
                    .into_any())
            }
            Self::List(a, child) => {
                guard_null!(a);
                let offsets = a.offsets();
                let start = usize::try_from(offsets[row])
                    .map_err(|_| PyValueError::new_err("negative Arrow list offset"))?;
                let end = usize::try_from(offsets[row + 1])
                    .map_err(|_| PyValueError::new_err("negative Arrow list offset"))?;
                read_list_range(py, child, start, end, helpers)
            }
            Self::LargeList(a, child) => {
                guard_null!(a);
                let offsets = a.offsets();
                let start = usize::try_from(offsets[row])
                    .map_err(|_| PyValueError::new_err("negative Arrow large list offset"))?;
                let end = usize::try_from(offsets[row + 1])
                    .map_err(|_| PyValueError::new_err("negative Arrow large list offset"))?;
                read_list_range(py, child, start, end, helpers)
            }
            Self::FixedSizeList(a, child) => {
                guard_null!(a);
                let start = a.value_offset_at(row);
                let width = usize::try_from(a.value_length())
                    .map_err(|_| PyValueError::new_err("negative Arrow fixed-size list width"))?;
                read_list_range(py, child, start, start + width, helpers)
            }
            Self::Struct { array, fields } => {
                guard_null!(array);
                let dict = PyDict::new(py);
                for (name, child) in fields {
                    dict.set_item(name, child.read(py, row, helpers)?)?;
                }
                Ok(dict.into_any())
            }
            Self::Map { array, keys, vals } => {
                guard_null!(array);
                let offsets = array.offsets();
                let start = usize::try_from(offsets[row])
                    .map_err(|_| PyValueError::new_err("negative Arrow map offset"))?;
                let end = usize::try_from(offsets[row + 1])
                    .map_err(|_| PyValueError::new_err("negative Arrow map offset"))?;
                let out = new_uninit_pylist(py, end.saturating_sub(start))?;
                for (dst, idx) in (start..end).enumerate() {
                    let pair = PyTuple::new(
                        py,
                        [keys.read(py, idx, helpers)?, vals.read(py, idx, helpers)?],
                    )?;
                    // SAFETY: `out` has `end - start` slots, `dst < end - start`, and `into_ptr()`
                    // transfers ownership to `PyList_SET_ITEM`.
                    unsafe {
                        ffi::PyList_SET_ITEM(out.as_ptr(), dst as isize, pair.into_ptr());
                    }
                }
                Ok(out.into_any())
            }
            Self::Dictionary {
                keys,
                values_len,
                values,
            } => {
                if keys.is_null(row) {
                    return Ok(py.None().into_bound(py));
                }
                let idx = keys.key_index(row)?;
                if idx >= *values_len {
                    return Err(PyValueError::new_err(
                        "Arrow dictionary key index out of bounds",
                    ));
                }
                values.read(py, idx, helpers)
            }
            Self::Unsupported(arr) => {
                guard_null!(arr);
                Err(PyNotImplementedError::new_err(format!(
                    "ArrowCursor.to_pylist does not support Arrow data type {:?}",
                    arr.data_type()
                )))
            }
        }
    }
}

#[inline]
fn read_primitive<'py, T>(
    py: Python<'py>,
    arr: &arrow_array::PrimitiveArray<T>,
    row: usize,
) -> PyResult<Bound<'py, PyAny>>
where
    T: arrow_array::ArrowPrimitiveType,
    T::Native: IntoPyObject<'py>,
    PyErr: From<<T::Native as IntoPyObject<'py>>::Error>,
{
    if arr.is_null(row) {
        return Ok(py.None().into_bound(py));
    }
    arr.value(row).into_bound_py_any(py)
}

#[inline]
fn new_uninit_pylist(py: Python<'_>, len: usize) -> PyResult<Bound<'_, PyList>> {
    let list_len =
        isize::try_from(len).map_err(|_| PyValueError::new_err("Python list length overflow"))?;
    // SAFETY: `py` witnesses the attached thread state and `list_len >= 0`.
    let ptr = unsafe { ffi::PyList_New(list_len) };
    if ptr.is_null() {
        return Err(PyErr::fetch(py));
    }
    // SAFETY: `ptr` is a non-null owned `PyList` with NULL-initialized slots; CPython's
    // `list_dealloc` safely handles NULL entries if dropped early on error.
    Ok(unsafe { Bound::from_owned_ptr(py, ptr).cast_into_unchecked::<PyList>() })
}

fn read_list_range<'py>(
    py: Python<'py>,
    child: &ColumnReader<'_, 'py>,
    start: usize,
    end: usize,
    helpers: &mut PyArrowDecodeHelpers<'py>,
) -> PyResult<Bound<'py, PyAny>> {
    let out = new_uninit_pylist(py, end.saturating_sub(start))?;
    for (dst, idx) in (start..end).enumerate() {
        let val = child.read(py, idx, helpers)?;
        // SAFETY: `out` has `end - start` slots, `dst < end - start`, and `into_ptr()`
        // transfers ownership to `PyList_SET_ITEM`.
        unsafe {
            ffi::PyList_SET_ITEM(out.as_ptr(), dst as isize, val.into_ptr());
        }
    }
    Ok(out.into_any())
}

fn build_column_readers<'a, 'py>(
    py: Python<'py>,
    batch: &'a RecordBatch,
    helpers: &mut PyArrowDecodeHelpers<'py>,
) -> PyResult<Vec<ColumnReader<'a, 'py>>> {
    batch
        .columns()
        .iter()
        .map(|col| ColumnReader::try_new(py, col.as_ref(), helpers))
        .collect()
}

pub(super) fn pylist_from_vec<'py, T>(
    py: Python<'py>,
    items: Vec<Bound<'py, T>>,
) -> PyResult<Bound<'py, PyList>> {
    let out = new_uninit_pylist(py, items.len())?;
    for (idx, item) in items.into_iter().enumerate() {
        // SAFETY: `out` has `items.len()` slots, `idx < items.len()`, and `into_ptr()`
        // transfers ownership to `PyList_SET_ITEM`.
        unsafe {
            ffi::PyList_SET_ITEM(out.as_ptr(), idx as isize, item.into_ptr());
        }
    }
    Ok(out)
}

pub(super) fn concat_pylists<'py>(
    py: Python<'py>,
    lists: Vec<Bound<'py, PyList>>,
) -> PyResult<Bound<'py, PyList>> {
    let total = lists.iter().try_fold(0usize, |acc, list| {
        acc.checked_add(list.len())
            .ok_or_else(|| PyValueError::new_err("Python list length overflow"))
    })?;
    let out = new_uninit_pylist(py, total)?;
    let mut dst = 0isize;
    for list in lists {
        for item in list.iter() {
            // SAFETY: `out` has `total` slots, `dst < total`, and `into_ptr()` transfers
            // one owned reference to `PyList_SET_ITEM`.
            unsafe {
                ffi::PyList_SET_ITEM(out.as_ptr(), dst, item.into_ptr());
            }
            dst += 1;
        }
    }
    Ok(out)
}

const PYLIST_SIGNAL_CHECK_INTERVAL: usize = 4096;
pub(super) const PYLIST_BATCH_SIGNAL_CHECK_MASK: usize = 1023;
pub(super) const MAX_PYLIST_ROWS: usize =
    (isize::MAX as usize) / core::mem::size_of::<*mut ffi::PyObject>();

pub(super) fn append_record_batch_to_pylist<'py>(
    py: Python<'py>,
    batch: &RecordBatch,
    col_keys: &[Bound<'py, PyString>],
    helpers: &mut PyArrowDecodeHelpers<'py>,
    out: &mut Vec<Bound<'py, PyDict>>,
    processed_rows: &mut usize,
) -> PyResult<()> {
    let num_rows = batch.num_rows();
    if num_rows == 0 {
        return Ok(());
    }
    let readers = build_column_readers(py, batch, helpers)?;
    out.reserve(num_rows);
    for row in 0..num_rows {
        if *processed_rows > 0 && (*processed_rows & (PYLIST_SIGNAL_CHECK_INTERVAL - 1)) == 0 {
            py.detach(|| ());
            py.check_signals()?;
        }
        let dict = PyDict::new(py);
        for (key, reader) in col_keys.iter().zip(readers.iter()) {
            dict.set_item(key, reader.read(py, row, helpers)?)?;
        }
        out.push(dict);
        *processed_rows += 1;
    }
    Ok(())
}

pub(super) fn build_record_batch_tuples<'py>(
    py: Python<'py>,
    batch: &RecordBatch,
    helpers: &mut PyArrowDecodeHelpers<'py>,
) -> PyResult<Bound<'py, PyList>> {
    let num_rows = batch.num_rows();
    if num_rows == 0 {
        return Ok(PyList::empty(py));
    }
    let readers = build_column_readers(py, batch, helpers)?;
    let tuple_len = isize::try_from(readers.len())
        .map_err(|_| PyValueError::new_err("Python tuple length overflow"))?;
    let out = new_uninit_pylist(py, num_rows)?;
    for row in 0..num_rows {
        if (row & (PYLIST_SIGNAL_CHECK_INTERVAL - 1)) == 0 {
            py.check_signals()?;
        }
        // SAFETY: `py` witnesses the attached thread state and `tuple_len >= 0`.
        let tuple_ptr = unsafe { ffi::PyTuple_New(tuple_len) };
        if tuple_ptr.is_null() {
            return Err(PyErr::fetch(py));
        }
        // SAFETY: `tuple_ptr` is a non-null owned `PyTuple` with NULL-initialized slots;
        // CPython's `tupledealloc` safely skips NULL entries if dropped early on error.
        let tuple =
            unsafe { Bound::from_owned_ptr(py, tuple_ptr).cast_into_unchecked::<PyTuple>() };
        for (col_idx, reader) in readers.iter().enumerate() {
            let val = reader.read(py, row, helpers)?;
            // SAFETY: `tuple` has `tuple_len` slots, `col_idx < readers.len()`, and `into_ptr()`
            // transfers ownership to `PyTuple_SET_ITEM`.
            unsafe {
                ffi::PyTuple_SET_ITEM(tuple.as_ptr(), col_idx as isize, val.into_ptr());
            }
        }
        // SAFETY: `out` has `num_rows` slots, `row < num_rows`, and `into_ptr()`
        // transfers ownership to `PyList_SET_ITEM`.
        unsafe {
            ffi::PyList_SET_ITEM(out.as_ptr(), row as isize, tuple.into_ptr());
        }
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::builder::{
        FixedSizeBinaryBuilder, FixedSizeListBuilder, Int32Builder, LargeListBuilder,
        LargeStringBuilder, ListBuilder, MapBuilder, StringBuilder, StringDictionaryBuilder,
        StringViewBuilder,
    };
    use arrow_array::types::{Int32Type, IntervalDayTime, IntervalMonthDayNano};
    use arrow_array::{
        ArrayRef, BinaryArray, BooleanArray, Date32Array, Date64Array, Decimal128Array,
        DurationMicrosecondArray, Float32Array, Float64Array, Int8Array, Int16Array, Int32Array,
        Int64Array, IntervalDayTimeArray, IntervalMonthDayNanoArray, IntervalYearMonthArray,
        NullArray, RecordBatch, StringArray, StructArray, Time32MillisecondArray,
        Time32SecondArray, Time64MicrosecondArray, Time64NanosecondArray,
        TimestampMicrosecondArray, TimestampMillisecondArray, TimestampNanosecondArray,
        TimestampSecondArray, UInt8Array, UInt16Array, UInt32Array, UInt64Array,
    };
    use pyo3::prelude::*;
    use pyo3::types::{PyDate, PyDateTime, PyDelta, PyDict, PyString, PyTime};

    use super::{
        PyArrowDecodeHelpers, append_record_batch_to_pylist, build_record_batch_tuples,
        concat_pylists, pylist_from_vec,
    };

    #[test]
    fn arrow_py_hydrates_scalars_temporals_timezones_and_nested_types() {
        Python::initialize();
        Python::attach(|py| {
            let mut list_b = ListBuilder::new(Int32Builder::new());
            list_b.append_value([Some(10), None]);
            list_b.append_null();

            let mut large_list_b = LargeListBuilder::new(Int32Builder::new());
            large_list_b.append_value([Some(20)]);
            large_list_b.append_null();

            let mut fsl_b = FixedSizeListBuilder::new(Int32Builder::new(), 2);
            fsl_b.values().append_slice(&[1, 2]);
            fsl_b.append(true);
            fsl_b.values().append_slice(&[0, 0]);
            fsl_b.append(false);

            let mut map_b = MapBuilder::new(None, StringBuilder::new(), Int32Builder::new());
            map_b.keys().append_value("k");
            map_b.values().append_value(9);
            map_b.append(true).unwrap();
            map_b.append(false).unwrap();

            let mut dict_b = StringDictionaryBuilder::<Int32Type>::new();
            dict_b.append_value("alpha");
            dict_b.append_null();

            let mut fsb_b = FixedSizeBinaryBuilder::new(2);
            fsb_b.append_value(b"ab").unwrap();
            fsb_b.append_null();

            let mut large_str_b = LargeStringBuilder::new();
            large_str_b.append_value("large");
            large_str_b.append_null();

            let mut view_str_b = StringViewBuilder::new();
            view_str_b.append_value("view-long-string-here");
            view_str_b.append_null();

            let struct_arr = StructArray::from(
                RecordBatch::try_from_iter(vec![(
                    "x",
                    Arc::new(Int32Array::from(vec![Some(7), None])) as ArrayRef,
                )])
                .unwrap(),
            );

            let batch = RecordBatch::try_from_iter(vec![
                ("null_c", Arc::new(NullArray::new(2)) as ArrayRef),
                (
                    "bool_c",
                    Arc::new(BooleanArray::from(vec![Some(true), None])) as ArrayRef,
                ),
                (
                    "i8_c",
                    Arc::new(Int8Array::from(vec![Some(-8), None])) as ArrayRef,
                ),
                (
                    "i16_c",
                    Arc::new(Int16Array::from(vec![Some(-16), None])) as ArrayRef,
                ),
                (
                    "i32_c",
                    Arc::new(Int32Array::from(vec![Some(-32), None])) as ArrayRef,
                ),
                (
                    "i64_c",
                    Arc::new(Int64Array::from(vec![Some(-64), None])) as ArrayRef,
                ),
                (
                    "u8_c",
                    Arc::new(UInt8Array::from(vec![Some(8), None])) as ArrayRef,
                ),
                (
                    "u16_c",
                    Arc::new(UInt16Array::from(vec![Some(16), None])) as ArrayRef,
                ),
                (
                    "u32_c",
                    Arc::new(UInt32Array::from(vec![Some(32), None])) as ArrayRef,
                ),
                (
                    "u64_c",
                    Arc::new(UInt64Array::from(vec![Some(64), None])) as ArrayRef,
                ),
                (
                    "f32_c",
                    Arc::new(Float32Array::from(vec![Some(1.5), None])) as ArrayRef,
                ),
                (
                    "f64_c",
                    Arc::new(Float64Array::from(vec![Some(2.25), None])) as ArrayRef,
                ),
                (
                    "str_c",
                    Arc::new(StringArray::from(vec![Some("hi"), None])) as ArrayRef,
                ),
                ("lstr_c", Arc::new(large_str_b.finish()) as ArrayRef),
                ("vstr_c", Arc::new(view_str_b.finish()) as ArrayRef),
                (
                    "bin_c",
                    Arc::new(BinaryArray::from_opt_vec(vec![Some(b"xy"), None])) as ArrayRef,
                ),
                ("fsb_c", Arc::new(fsb_b.finish()) as ArrayRef),
                (
                    "dec_c",
                    Arc::new(
                        Decimal128Array::from(vec![Some(1234), None])
                            .with_precision_and_scale(10, 2)
                            .unwrap(),
                    ) as ArrayRef,
                ),
                (
                    "date32_c",
                    Arc::new(Date32Array::from(vec![Some(-1), Some(19_782)])) as ArrayRef,
                ),
                (
                    "date64_c",
                    Arc::new(Date64Array::from(vec![Some(-86_400_000), None])) as ArrayRef,
                ),
                (
                    "time32s_c",
                    Arc::new(Time32SecondArray::from(vec![Some(3661), None])) as ArrayRef,
                ),
                (
                    "time32ms_c",
                    Arc::new(Time32MillisecondArray::from(vec![Some(1_500), None])) as ArrayRef,
                ),
                (
                    "time64us_c",
                    Arc::new(Time64MicrosecondArray::from(vec![Some(1_000_042), None])) as ArrayRef,
                ),
                (
                    "time64ns_c",
                    Arc::new(Time64NanosecondArray::from(vec![Some(2_000_005_000), None]))
                        as ArrayRef,
                ),
                (
                    "ts_naive",
                    Arc::new(TimestampSecondArray::from(vec![Some(-1), None])) as ArrayRef,
                ),
                (
                    "ts_utc",
                    Arc::new(
                        TimestampMillisecondArray::from(vec![Some(1_500), None])
                            .with_timezone("UTC"),
                    ) as ArrayRef,
                ),
                (
                    "ts_fixed",
                    Arc::new(
                        TimestampMicrosecondArray::from(vec![Some(0), None])
                            .with_timezone("+05:30"),
                    ) as ArrayRef,
                ),
                (
                    "ts_iana",
                    Arc::new(
                        TimestampNanosecondArray::from(vec![Some(0), Some(17_000_000_000_000_000)])
                            .with_timezone("America/New_York"),
                    ) as ArrayRef,
                ),
                (
                    "dur_us",
                    Arc::new(DurationMicrosecondArray::from(vec![Some(-1_500_000), None]))
                        as ArrayRef,
                ),
                (
                    "int_dt",
                    Arc::new(IntervalDayTimeArray::from(vec![
                        Some(IntervalDayTime::new(1, 500)),
                        None,
                    ])) as ArrayRef,
                ),
                (
                    "int_ym",
                    Arc::new(IntervalYearMonthArray::from(vec![Some(14), None])) as ArrayRef,
                ),
                (
                    "int_mdn",
                    Arc::new(IntervalMonthDayNanoArray::from(vec![
                        Some(IntervalMonthDayNano::new(0, 2, 3_000)),
                        Some(IntervalMonthDayNano::new(1, 2, 3)),
                    ])) as ArrayRef,
                ),
                ("list_c", Arc::new(list_b.finish()) as ArrayRef),
                ("llist_c", Arc::new(large_list_b.finish()) as ArrayRef),
                ("fsl_c", Arc::new(fsl_b.finish()) as ArrayRef),
                ("struct_c", Arc::new(struct_arr) as ArrayRef),
                ("map_c", Arc::new(map_b.finish()) as ArrayRef),
                ("dict_c", Arc::new(dict_b.finish()) as ArrayRef),
            ])
            .unwrap();

            let col_keys: Vec<Bound<'_, PyString>> = batch
                .schema()
                .fields()
                .iter()
                .map(|f| PyString::new(py, f.name()))
                .collect();
            let mut helpers = PyArrowDecodeHelpers::new();
            let mut rows = Vec::new();
            let mut processed = 0usize;
            append_record_batch_to_pylist(
                py,
                &batch,
                &col_keys,
                &mut helpers,
                &mut rows,
                &mut processed,
            )
            .unwrap();
            assert_eq!(processed, 2);
            assert!(helpers.tz_cache.contains_key("+05:30"));
            assert!(helpers.tz_cache.contains_key("America/New_York"));
            assert_eq!(helpers.tz_cache.len(), 2);

            let pylist = pylist_from_vec(py, rows).unwrap();
            let r0 = pylist.get_item(0).unwrap().cast_into::<PyDict>().unwrap();
            let r1 = pylist.get_item(1).unwrap().cast_into::<PyDict>().unwrap();
            let iso = |d: &Bound<'_, PyDict>, key: &str| -> String {
                d.get_item(key)
                    .unwrap()
                    .unwrap()
                    .call_method0("isoformat")
                    .unwrap()
                    .extract()
                    .unwrap()
            };

            assert!(r0.get_item("null_c").unwrap().unwrap().is_none());
            assert!(
                r0.get_item("date32_c")
                    .unwrap()
                    .unwrap()
                    .is_instance_of::<PyDate>()
            );
            assert_eq!(iso(&r0, "date32_c"), "1969-12-31");
            assert_eq!(iso(&r1, "date32_c"), "2024-02-29");
            assert!(
                r0.get_item("time32s_c")
                    .unwrap()
                    .unwrap()
                    .is_instance_of::<PyTime>()
            );
            assert_eq!(iso(&r0, "time32s_c"), "01:01:01");
            assert!(
                r0.get_item("ts_naive")
                    .unwrap()
                    .unwrap()
                    .is_instance_of::<PyDateTime>()
            );
            assert_eq!(iso(&r0, "ts_naive"), "1969-12-31T23:59:59");
            assert_eq!(iso(&r0, "ts_utc"), "1970-01-01T00:00:01.500000+00:00");
            assert_eq!(iso(&r0, "ts_fixed"), "1970-01-01T05:30:00+05:30");
            assert_eq!(iso(&r0, "ts_iana"), "1969-12-31T19:00:00-05:00");
            assert!(
                r0.get_item("dur_us")
                    .unwrap()
                    .unwrap()
                    .is_instance_of::<PyDelta>()
            );
            assert_eq!(
                r0.get_item("dict_c")
                    .unwrap()
                    .unwrap()
                    .extract::<String>()
                    .unwrap(),
                "alpha"
            );
            assert!(r1.get_item("dict_c").unwrap().unwrap().is_none());

            let tuples_a = build_record_batch_tuples(py, &batch, &mut helpers).unwrap();
            let tuples_b = build_record_batch_tuples(py, &batch, &mut helpers).unwrap();
            assert_eq!(
                concat_pylists(py, vec![tuples_a, tuples_b]).unwrap().len(),
                4
            );
        });
    }

    #[test]
    fn arrow_py_rejects_out_of_range_dates_and_times() {
        Python::initialize();
        Python::attach(|py| {
            assert!(PyArrowDecodeHelpers::date_from_days(py, -719_163).is_err());
            assert!(PyArrowDecodeHelpers::date_from_days(py, 2_932_897).is_err());
            assert!(PyArrowDecodeHelpers::date_from_days(py, -719_162).is_ok());
            assert!(PyArrowDecodeHelpers::date_from_days(py, 2_932_896).is_ok());
            assert!(PyArrowDecodeHelpers::time_from_us(py, -1).is_err());
            assert!(PyArrowDecodeHelpers::time_from_us(py, 86_400_000_000).is_err());
        });
    }
}
