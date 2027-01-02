//! Delegate Arrow wire encoding to pure-Rust `vertebra_db::arrow_wire`.

use vertebra_db::wire_encode::WireOutputFormat;

use super::arrow_ipc::GuardedIpcReader;

pub(super) use vertebra_db::arrow_wire::parse_fixed_offset_secs;

pub(super) fn encode(
    reader: GuardedIpcReader,
    format: WireOutputFormat,
) -> Result<Vec<u8>, String> {
    vertebra_db::arrow_wire::encode_reader_to_wire(reader, format)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::builder::{Int32Builder, ListBuilder};
    use arrow_array::{
        ArrayRef, BooleanArray, Date32Array, Date64Array, Decimal128Array, Int64Array, RecordBatch,
        StringArray, StructArray, TimestampMicrosecondArray, TimestampMillisecondArray,
        TimestampNanosecondArray, TimestampSecondArray,
    };
    use arrow_ipc::writer::StreamWriter;
    use vertebra_db::wire_encode::WireOutputFormat;

    use super::{encode, parse_fixed_offset_secs};
    use crate::db::arrow_ipc::{OwnedArrowIpcSlice, open_lazy_arrow_ipc_stream};
    use crate::db::cursor::ArrowBacking;

    fn encode_batches(
        batches: &[RecordBatch],
        format: WireOutputFormat,
    ) -> Result<Vec<u8>, String> {
        let mut buf = Vec::new();
        {
            let mut writer = StreamWriter::try_new(&mut buf, &batches[0].schema()).unwrap();
            for batch in batches {
                writer.write(batch).unwrap();
            }
            writer.finish().unwrap();
        }
        let slice = OwnedArrowIpcSlice::try_new(
            ArrowBacking::Bytes(Arc::<[u8]>::from(buf.as_slice())),
            buf.len(),
        )?;
        let reader = open_lazy_arrow_ipc_stream(slice, false, None)?;
        encode(reader, format)
    }

    #[test]
    fn arrow_wire_formats_dates_timestamps_and_nested_values_identically() {
        let mut tags = ListBuilder::new(Int32Builder::new());
        tags.append_value([Some(1), None, Some(3)]);
        tags.append_null();

        let nested = StructArray::from(
            RecordBatch::try_from_iter(vec![(
                "ok",
                Arc::new(BooleanArray::from(vec![Some(true), None])) as ArrayRef,
            )])
            .unwrap(),
        );

        let batch = RecordBatch::try_from_iter(vec![
            (
                "id",
                Arc::new(Int64Array::from(vec![Some(1), Some(2)])) as ArrayRef,
            ),
            (
                "d32",
                Arc::new(Date32Array::from(vec![Some(-1), Some(19_782)])) as ArrayRef,
            ),
            (
                "d64",
                Arc::new(Date64Array::from(vec![Some(0), None])) as ArrayRef,
            ),
            (
                "ts_s",
                Arc::new(TimestampSecondArray::from(vec![Some(-1), None])) as ArrayRef,
            ),
            (
                "ts_ms",
                Arc::new(
                    TimestampMillisecondArray::from(vec![Some(1_500), None]).with_timezone("UTC"),
                ) as ArrayRef,
            ),
            (
                "ts_us",
                Arc::new(
                    TimestampMicrosecondArray::from(vec![Some(1_000_042), None])
                        .with_timezone("+05:30"),
                ) as ArrayRef,
            ),
            (
                "ts_ns",
                Arc::new(
                    TimestampNanosecondArray::from(vec![Some(1), None]).with_timezone("-05:00"),
                ) as ArrayRef,
            ),
            (
                "dec",
                Arc::new(
                    Decimal128Array::from(vec![Some(1203), None])
                        .with_precision_and_scale(10, 2)
                        .unwrap(),
                ) as ArrayRef,
            ),
            (
                "name",
                Arc::new(StringArray::from(vec![Some("café"), None])) as ArrayRef,
            ),
            ("tags", Arc::new(tags.finish()) as ArrayRef),
            ("nested", Arc::new(nested) as ArrayRef),
        ])
        .unwrap();

        let json_bytes =
            encode_batches(std::slice::from_ref(&batch), WireOutputFormat::JsonBytes).unwrap();
        let val: serde_json::Value = serde_json::from_slice(&json_bytes).unwrap();
        assert_eq!(
            val,
            serde_json::json!([
                {
                    "id": 1,
                    "d32": "1969-12-31",
                    "d64": "1970-01-01",
                    "ts_s": "1969-12-31T23:59:59",
                    "ts_ms": "1970-01-01T00:00:01.500+00:00",
                    "ts_us": "1970-01-01T05:30:01.000042+05:30",
                    "ts_ns": "1969-12-31T19:00:00.000000001-05:00",
                    "dec": "12.03",
                    "name": "café",
                    "tags": [1, null, 3],
                    "nested": {"ok": true}
                },
                {
                    "id": 2,
                    "d32": "2024-02-29",
                    "d64": null,
                    "ts_s": null,
                    "ts_ms": null,
                    "ts_us": null,
                    "ts_ns": null,
                    "dec": null,
                    "name": null,
                    "tags": null,
                    "nested": {"ok": null}
                }
            ])
        );

        let mp_bytes = encode_batches(&[batch], WireOutputFormat::MsgPackBytes).unwrap();
        assert!(!mp_bytes.is_empty());
    }

    #[test]
    fn arrow_wire_rejects_invalid_timezone() {
        for bad in [
            "Invalid/Zone_Name",
            "+-5:-5",
            "++5:+5",
            "+-5-5",
            "+aéa",
            "+😀",
            "+24:00",
            "+05:60",
            "-24:00",
            "+5:00",
            "+",
        ] {
            let batch = RecordBatch::try_from_iter(vec![(
                "ts",
                Arc::new(TimestampMicrosecondArray::from(vec![Some(0)]).with_timezone(bad))
                    as ArrayRef,
            )])
            .unwrap();
            let err = encode_batches(&[batch], WireOutputFormat::JsonBytes).unwrap_err();
            assert!(
                err.contains("Invalid Arrow timezone"),
                "unexpected error for {bad:?}: {err}"
            );
        }

        assert_eq!(parse_fixed_offset_secs("+05:30"), Some(19_800));
        assert_eq!(parse_fixed_offset_secs("-0530"), Some(-19_800));
        assert_eq!(parse_fixed_offset_secs("+02"), Some(7_200));
        assert_eq!(parse_fixed_offset_secs("-23:59"), Some(-86_340));
    }
}
