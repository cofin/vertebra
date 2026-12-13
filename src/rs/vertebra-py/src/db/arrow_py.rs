//! Arrow-to-Python scalar and batch conversion helpers.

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
use pyo3::exceptions::{PyNotImplementedError, PyValueError};
use pyo3::ffi;
use pyo3::prelude::*;
use pyo3::types::{PyBool, PyBytes, PyDict, PyList, PyString};

const UNIX_EPOCH_ORDINAL: i64 = 719_163;

pub(super) struct PyArrowDecodeHelpers<'py> {
    decimal_cls: Option<Bound<'py, PyAny>>,
    date_cls: Option<Bound<'py, PyAny>>,
    time_cls: Option<Bound<'py, PyAny>>,
    timedelta_cls: Option<Bound<'py, PyAny>>,
    epoch_naive: Option<Bound<'py, PyAny>>,
    epoch_utc: Option<Bound<'py, PyAny>>,
    timezone_cls: Option<Bound<'py, PyAny>>,
    zoneinfo_cls: Option<Bound<'py, PyAny>>,
}

impl<'py> PyArrowDecodeHelpers<'py> {
    pub(super) fn new() -> Self {
        Self {
            decimal_cls: None,
            date_cls: None,
            time_cls: None,
            timedelta_cls: None,
            epoch_naive: None,
            epoch_utc: None,
            timezone_cls: None,
            zoneinfo_cls: None,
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

    fn ensure_datetime(&mut self, py: Python<'py>) -> PyResult<()> {
        if self.date_cls.is_none() {
            let dt_mod = py.import(pyo3::intern!(py, "datetime"))?;
            let dt_cls = dt_mod.getattr(pyo3::intern!(py, "datetime"))?;
            let tz_cls = dt_mod.getattr(pyo3::intern!(py, "timezone"))?;
            let utc = tz_cls.getattr(pyo3::intern!(py, "utc"))?;
            let epoch_naive = dt_cls.call1((1970, 1, 1))?;
            let kwargs = PyDict::new(py);
            kwargs.set_item(pyo3::intern!(py, "tzinfo"), &utc)?;
            let epoch_utc = dt_cls.call((1970, 1, 1), Some(&kwargs))?;
            self.date_cls = Some(dt_mod.getattr(pyo3::intern!(py, "date"))?);
            self.time_cls = Some(dt_mod.getattr(pyo3::intern!(py, "time"))?);
            self.timedelta_cls = Some(dt_mod.getattr(pyo3::intern!(py, "timedelta"))?);
            self.epoch_naive = Some(epoch_naive);
            self.epoch_utc = Some(epoch_utc);
            self.timezone_cls = Some(tz_cls);
        }
        Ok(())
    }

    fn date_from_days(&mut self, py: Python<'py>, days: i64) -> PyResult<Bound<'py, PyAny>> {
        self.ensure_datetime(py)?;
        let ordinal = UNIX_EPOCH_ORDINAL
            .checked_add(days)
            .ok_or_else(|| PyValueError::new_err("Arrow date ordinal overflow"))?;
        self.date_cls
            .as_ref()
            .expect("initialized")
            .call_method1(pyo3::intern!(py, "fromordinal"), (ordinal,))
    }

    fn time_from_us(&mut self, py: Python<'py>, total_us: i64) -> PyResult<Bound<'py, PyAny>> {
        self.ensure_datetime(py)?;
        let secs = total_us.div_euclid(1_000_000);
        let us = total_us.rem_euclid(1_000_000);
        let hour = secs / 3_600;
        let min = (secs % 3_600) / 60;
        let sec = secs % 60;
        self.time_cls
            .as_ref()
            .expect("initialized")
            .call1((hour, min, sec, us))
    }

    fn timedelta_from_days_us(
        &mut self,
        py: Python<'py>,
        days: i64,
        us: i64,
    ) -> PyResult<Bound<'py, PyAny>> {
        self.ensure_datetime(py)?;
        self.timedelta_cls
            .as_ref()
            .expect("initialized")
            .call1((days, 0, us))
    }

    fn resolve_tzinfo(&mut self, py: Python<'py>, tz: &str) -> PyResult<Bound<'py, PyAny>> {
        self.ensure_datetime(py)?;
        if let Some(rest) = tz.strip_prefix('+').or_else(|| tz.strip_prefix('-')) {
            let sign: i64 = if tz.starts_with('-') { -1 } else { 1 };
            let (hh_s, mm_s) = match rest.split_once(':') {
                Some((h, m)) => (h, m),
                None if rest.len() == 4 => (&rest[..2], &rest[2..]),
                None if rest.len() == 2 => (rest, "00"),
                _ => ("", ""),
            };
            if let (Ok(hh), Ok(mm)) = (hh_s.parse::<i64>(), mm_s.parse::<i64>()) {
                let total_secs = sign * (hh * 3_600 + mm * 60);
                let delta = self
                    .timedelta_cls
                    .as_ref()
                    .expect("initialized")
                    .call1((0, total_secs, 0))?;
                return self
                    .timezone_cls
                    .as_ref()
                    .expect("initialized")
                    .call1((delta,));
            }
        }
        if self.zoneinfo_cls.is_none() {
            let cls = py
                .import(pyo3::intern!(py, "zoneinfo"))?
                .getattr(pyo3::intern!(py, "ZoneInfo"))?;
            self.zoneinfo_cls = Some(cls);
        }
        self.zoneinfo_cls
            .as_ref()
            .expect("initialized")
            .call1((tz,))
    }

    fn timestamp_from_days_us(
        &mut self,
        py: Python<'py>,
        days: i64,
        rem_us: i64,
        tz: Option<&str>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let delta = self.timedelta_from_days_us(py, days, rem_us)?;
        if let Some(tz_str) = tz.filter(|s| !s.is_empty()) {
            let dt_utc = self
                .epoch_utc
                .as_ref()
                .expect("initialized")
                .call_method1(pyo3::intern!(py, "__add__"), (delta,))?;
            if tz_str.eq_ignore_ascii_case("UTC")
                || tz_str == "Z"
                || tz_str == "+00:00"
                || tz_str == "+0000"
            {
                return Ok(dt_utc);
            }
            let tz_obj = self.resolve_tzinfo(py, tz_str)?;
            return dt_utc.call_method1(pyo3::intern!(py, "astimezone"), (tz_obj,));
        }
        self.epoch_naive
            .as_ref()
            .expect("initialized")
            .call_method1(pyo3::intern!(py, "__add__"), (delta,))
    }
}

pub(super) fn arrow_array_value_to_py<'py>(
    py: Python<'py>,
    arr: &dyn Array,
    row: usize,
    helpers: &mut PyArrowDecodeHelpers<'py>,
) -> PyResult<Bound<'py, PyAny>> {
    if arr.as_any().is::<NullArray>() || arr.is_null(row) {
        return Ok(py.None().into_bound(py));
    }
    if let Some(a) = arr.as_any().downcast_ref::<BooleanArray>() {
        return Ok(PyBool::new(py, a.value(row)).to_owned().into_any());
    }
    macro_rules! try_into_py {
        ($($ty:ty),+ $(,)?) => {
            $(
                if let Some(a) = arr.as_any().downcast_ref::<$ty>() {
                    return Ok(a.value(row).into_pyobject(py)?.into_any());
                }
            )+
        };
    }
    try_into_py!(
        Int8Array,
        Int16Array,
        Int32Array,
        Int64Array,
        UInt8Array,
        UInt16Array,
        UInt32Array,
        UInt64Array,
        Float32Array,
        Float64Array,
    );
    if let Some(a) = arr.as_any().downcast_ref::<Float16Array>() {
        return Ok(f32::from(a.value(row)).into_pyobject(py)?.into_any());
    }
    macro_rules! try_str {
        ($($ty:ty),+ $(,)?) => {
            $(
                if let Some(a) = arr.as_any().downcast_ref::<$ty>() {
                    return Ok(PyString::new(py, a.value(row)).into_any());
                }
            )+
        };
    }
    try_str!(StringArray, LargeStringArray, StringViewArray);
    macro_rules! try_bytes {
        ($($ty:ty),+ $(,)?) => {
            $(
                if let Some(a) = arr.as_any().downcast_ref::<$ty>() {
                    return Ok(PyBytes::new(py, a.value(row)).into_any());
                }
            )+
        };
    }
    try_bytes!(
        BinaryArray,
        LargeBinaryArray,
        BinaryViewArray,
        FixedSizeBinaryArray,
    );
    macro_rules! try_decimal {
        ($($ty:ty),+ $(,)?) => {
            $(
                if let Some(a) = arr.as_any().downcast_ref::<$ty>() {
                    return helpers.decimal_cls(py)?.call1((a.value_as_string(row),));
                }
            )+
        };
    }
    try_decimal!(Decimal128Array, Decimal256Array);
    if let Some(a) = arr.as_any().downcast_ref::<Date32Array>() {
        return helpers.date_from_days(py, i64::from(a.value(row)));
    }
    if let Some(a) = arr.as_any().downcast_ref::<Date64Array>() {
        return helpers.date_from_days(py, a.value(row).div_euclid(86_400_000));
    }
    if let Some(a) = arr.as_any().downcast_ref::<Time32SecondArray>() {
        return helpers.time_from_us(py, i64::from(a.value(row)) * 1_000_000);
    }
    if let Some(a) = arr.as_any().downcast_ref::<Time32MillisecondArray>() {
        return helpers.time_from_us(py, i64::from(a.value(row)) * 1_000);
    }
    if let Some(a) = arr.as_any().downcast_ref::<Time64MicrosecondArray>() {
        return helpers.time_from_us(py, a.value(row));
    }
    if let Some(a) = arr.as_any().downcast_ref::<Time64NanosecondArray>() {
        return helpers.time_from_us(py, a.value(row).div_euclid(1_000));
    }
    macro_rules! try_temporal {
        ($method:ident, $has_tz:tt, $(($ty:ty, $day_div:expr, $us_mul:expr, $pre_div:expr)),+ $(,)?) => {
            $(
                if let Some(a) = arr.as_any().downcast_ref::<$ty>() {
                    let v = a.value(row).div_euclid($pre_div);
                    let days = v.div_euclid($day_div);
                    let us = v.rem_euclid($day_div) * $us_mul;
                    return try_temporal!(@call helpers, $method, py, days, us, a, $has_tz);
                }
            )+
        };
        (@call $helpers:ident, $method:ident, $py:ident, $days:ident, $us:ident, $a:ident, true) => {
            $helpers.$method($py, $days, $us, $a.timezone())
        };
        (@call $helpers:ident, $method:ident, $py:ident, $days:ident, $us:ident, $_a:ident, false) => {
            $helpers.$method($py, $days, $us)
        };
    }
    try_temporal!(
        timestamp_from_days_us,
        true,
        (TimestampSecondArray, 86_400, 1_000_000, 1),
        (TimestampMillisecondArray, 86_400_000, 1_000, 1),
        (TimestampMicrosecondArray, 86_400_000_000, 1, 1),
        (TimestampNanosecondArray, 86_400_000_000, 1, 1_000),
    );
    try_temporal!(
        timedelta_from_days_us,
        false,
        (DurationSecondArray, 86_400, 1_000_000, 1),
        (DurationMillisecondArray, 86_400_000, 1_000, 1),
        (DurationMicrosecondArray, 86_400_000_000, 1, 1),
        (DurationNanosecondArray, 86_400_000_000, 1, 1_000),
    );
    if let Some(a) = arr.as_any().downcast_ref::<IntervalDayTimeArray>() {
        let v = a.value(row);
        return helpers.timedelta_from_days_us(
            py,
            i64::from(v.days),
            i64::from(v.milliseconds) * 1_000,
        );
    }
    if let Some(a) = arr.as_any().downcast_ref::<IntervalYearMonthArray>() {
        return Ok((a.value(row), 0i32, 0i64).into_pyobject(py)?.into_any());
    }
    if let Some(a) = arr.as_any().downcast_ref::<IntervalMonthDayNanoArray>() {
        let v = a.value(row);
        if v.months == 0 {
            return helpers.timedelta_from_days_us(py, i64::from(v.days), v.nanoseconds / 1_000);
        }
        return Ok((v.months, v.days, v.nanoseconds)
            .into_pyobject(py)?
            .into_any());
    }
    macro_rules! try_list {
        ($($ty:ty),+ $(,)?) => {
            $(
                if let Some(a) = arr.as_any().downcast_ref::<$ty>() {
                    let child = a.value(row);
                    let out = PyList::empty(py);
                    for i in 0..child.len() {
                        out.append(arrow_array_value_to_py(py, child.as_ref(), i, helpers)?)?;
                    }
                    return Ok(out.into_any());
                }
            )+
        };
    }
    try_list!(ListArray, LargeListArray, FixedSizeListArray);
    if let Some(a) = arr.as_any().downcast_ref::<StructArray>() {
        let dict = PyDict::new(py);
        for (field, col) in a.fields().iter().zip(a.columns().iter()) {
            let val = arrow_array_value_to_py(py, col.as_ref(), row, helpers)?;
            dict.set_item(field.name(), val)?;
        }
        return Ok(dict.into_any());
    }
    if let Some(a) = arr.as_any().downcast_ref::<MapArray>() {
        let entries = a.value(row);
        let keys_col = entries.column(0);
        let vals_col = entries.column(1);
        let out = PyList::empty(py);
        for i in 0..entries.len() {
            let k = arrow_array_value_to_py(py, keys_col.as_ref(), i, helpers)?;
            let v = arrow_array_value_to_py(py, vals_col.as_ref(), i, helpers)?;
            out.append((k, v))?;
        }
        return Ok(out.into_any());
    }
    let mut dict_lookup = |idx: usize, values: &dyn Array| -> PyResult<Bound<'py, PyAny>> {
        if idx >= values.len() {
            return Err(PyValueError::new_err(
                "Arrow dictionary key index out of bounds",
            ));
        }
        arrow_array_value_to_py(py, values, idx, helpers)
    };
    macro_rules! try_dict {
        ($err:expr; $($key_ty:ty),+ $(,)?) => {
            $(
                if let Some(a) = arr.as_any().downcast_ref::<DictionaryArray<$key_ty>>() {
                    let idx = usize::try_from(a.keys().value(row))
                        .map_err(|_| PyValueError::new_err($err))?;
                    return dict_lookup(idx, a.values().as_ref());
                }
            )+
        };
    }
    try_dict!("negative Arrow dictionary key"; Int8Type, Int16Type, Int32Type, Int64Type);
    try_dict!("Arrow dictionary key overflow"; UInt8Type, UInt16Type, UInt32Type, UInt64Type);
    Err(PyNotImplementedError::new_err(format!(
        "ArrowCursor.to_pylist does not support Arrow data type {:?}",
        arr.data_type()
    )))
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
    out: &Bound<'py, PyList>,
    processed_rows: &mut usize,
) -> PyResult<()> {
    let cols = batch.columns();
    for row in 0..batch.num_rows() {
        if *processed_rows > 0 && (*processed_rows & (PYLIST_SIGNAL_CHECK_INTERVAL - 1)) == 0 {
            py.detach(|| ());
            py.check_signals()?;
        }
        let dict = PyDict::new(py);
        for (key, col) in col_keys.iter().zip(cols.iter()) {
            let val = arrow_array_value_to_py(py, col.as_ref(), row, helpers)?;
            dict.set_item(key, val)?;
        }
        out.append(dict)?;
        *processed_rows += 1;
    }
    Ok(())
}
