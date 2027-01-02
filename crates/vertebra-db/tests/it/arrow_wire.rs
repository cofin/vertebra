use std::borrow::Cow;
use std::io::Cursor;
use std::sync::Arc;

use arrow_array::builder::{Int32Builder, ListBuilder};
use arrow_array::{
    ArrayRef, BinaryArray, BooleanArray, Date32Array, Date64Array, Decimal128Array, Float64Array,
    Int64Array, RecordBatch, RecordBatchIterator, StringArray, StructArray,
    TimestampMicrosecondArray, TimestampMillisecondArray, TimestampNanosecondArray,
    TimestampSecondArray, UInt32Array,
};
use arrow_ipc::reader::StreamReader;
use arrow_schema::{DataType, Field, Schema};
use tokio::sync::mpsc;
use vertebra_db::arrow_stream::{ChannelArrowStreamSource, VecArrowStreamSource};
use vertebra_db::arrow_wire::{
    ArrowWireFormat, ArrowWireTranscoder, DEFAULT_WIRE_CHUNK_BYTES, JsonEnvelope,
    encode_reader_to_wire,
};
use vertebra_db::cancel::TransportError;
use vertebra_db::wire_encode::WireOutputFormat;

fn rich_batch(start_id: i64) -> RecordBatch {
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

    RecordBatch::try_from_iter(vec![
        (
            "id",
            Arc::new(Int64Array::from(vec![Some(start_id), Some(start_id + 1)])) as ArrayRef,
        ),
        (
            "u32v",
            Arc::new(UInt32Array::from(vec![Some(7), None])) as ArrayRef,
        ),
        (
            "f64v",
            Arc::new(Float64Array::from(vec![Some(1.5), Some(-2.25)])) as ArrayRef,
        ),
        (
            "bin",
            Arc::new(BinaryArray::from(vec![Some(&b"ab"[..]), None])) as ArrayRef,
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
            Arc::new(TimestampMillisecondArray::from(vec![Some(1_500), None]).with_timezone("UTC"))
                as ArrayRef,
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
            Arc::new(TimestampNanosecondArray::from(vec![Some(1), None]).with_timezone("-05:00"))
                as ArrayRef,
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
    .unwrap()
}

fn decode_mp_len(bytes: &[u8], pos: &mut usize) -> usize {
    let b = bytes[*pos];
    *pos += 1;
    if (b & 0xf0) == 0x90 {
        return usize::from(b & 0x0f);
    }
    if (b & 0xf0) == 0x80 {
        return usize::from(b & 0x0f);
    }
    match b {
        0xdc | 0xde => {
            let n = u16::from_be_bytes([bytes[*pos], bytes[*pos + 1]]) as usize;
            *pos += 2;
            n
        }
        0xdd | 0xdf => {
            let n = u32::from_be_bytes([
                bytes[*pos],
                bytes[*pos + 1],
                bytes[*pos + 2],
                bytes[*pos + 3],
            ]) as usize;
            *pos += 4;
            n
        }
        other => panic!("unexpected msgpack container byte 0x{other:02x}"),
    }
}

#[test]
fn five_format_fidelity_matrix_multi_batch_and_empty_intermediate() {
    let b1 = rich_batch(1);
    let schema = b1.schema();
    let empty = RecordBatch::new_empty(Arc::clone(&schema));
    let b2 = rich_batch(3);
    let batches = vec![b1, empty, b2];

    // 1. JsonArray
    let mut json_out = Vec::new();
    let mut json_tx =
        ArrowWireTranscoder::new(Arc::clone(&schema), ArrowWireFormat::JsonArray, 256).unwrap();
    let reader = RecordBatchIterator::new(batches.clone().into_iter().map(Ok), Arc::clone(&schema));
    let rows = json_tx
        .transcode_reader(reader, &mut |chunk| {
            json_out.extend_from_slice(chunk);
            Ok(())
        })
        .unwrap();
    assert_eq!(rows, 4);
    assert_eq!(json_tx.rows_written(), 4);
    let json_val: serde_json::Value = serde_json::from_slice(&json_out).unwrap();
    let arr = json_val.as_array().unwrap();
    assert_eq!(arr.len(), 4);
    assert_eq!(arr[0]["id"], 1);
    assert_eq!(arr[0]["bin"], "YWI=");
    assert_eq!(arr[0]["d32"], "1969-12-31");
    assert_eq!(arr[0]["ts_ms"], "1970-01-01T00:00:01.500+00:00");
    assert_eq!(arr[0]["ts_us"], "1970-01-01T05:30:01.000042+05:30");
    assert_eq!(arr[0]["ts_ns"], "1969-12-31T19:00:00.000000001-05:00");
    assert_eq!(arr[0]["dec"], "12.03");
    assert_eq!(arr[0]["name"], "café");
    assert_eq!(arr[0]["tags"], serde_json::json!([1, null, 3]));
    assert_eq!(arr[0]["nested"], serde_json::json!({"ok": true}));
    assert_eq!(arr[2]["id"], 3);
    assert_eq!(arr[3]["id"], 4);

    // Parity with encode_reader_to_wire(JsonBytes)
    let reader_compat =
        RecordBatchIterator::new(batches.clone().into_iter().map(Ok), Arc::clone(&schema));
    let compat_json = encode_reader_to_wire(reader_compat, WireOutputFormat::JsonBytes).unwrap();
    assert_eq!(compat_json, json_out);

    // 2. NdJson
    let mut ndjson_out = Vec::new();
    let mut ndjson_tx =
        ArrowWireTranscoder::new(Arc::clone(&schema), ArrowWireFormat::NdJson, 256).unwrap();
    let reader = RecordBatchIterator::new(batches.clone().into_iter().map(Ok), Arc::clone(&schema));
    assert_eq!(
        ndjson_tx
            .transcode_reader(reader, &mut |c| {
                ndjson_out.extend_from_slice(c);
                Ok(())
            })
            .unwrap(),
        4
    );
    let ndjson_str = std::str::from_utf8(&ndjson_out).unwrap();
    let lines: Vec<&str> = ndjson_str.lines().collect();
    assert_eq!(lines.len(), 4);
    for (idx, line) in lines.iter().enumerate() {
        let parsed: serde_json::Value = serde_json::from_str(line).unwrap();
        assert_eq!(parsed, arr[idx]);
    }

    // 3. EnvelopedJson (with and without count_field)
    for count_field in [None, Some(Cow::Borrowed("count"))] {
        let mut env_out = Vec::new();
        let mut env_tx = ArrowWireTranscoder::new(
            Arc::clone(&schema),
            ArrowWireFormat::EnvelopedJson(JsonEnvelope {
                prefix: Cow::Borrowed("{\"data\":"),
                suffix: Cow::Borrowed("}"),
                count_field: count_field.clone(),
            }),
            256,
        )
        .unwrap();
        let reader =
            RecordBatchIterator::new(batches.clone().into_iter().map(Ok), Arc::clone(&schema));
        env_tx
            .transcode_reader(reader, &mut |c| {
                env_out.extend_from_slice(c);
                Ok(())
            })
            .unwrap();
        let parsed: serde_json::Value = serde_json::from_slice(&env_out).unwrap();
        assert_eq!(parsed["data"], json_val);
        if count_field.is_some() {
            assert_eq!(parsed["count"], 4);
        } else {
            assert!(parsed.get("count").is_none());
        }
    }

    // 4. MsgPackArray & MsgPackStream parity with encode_reader_to_wire(MsgPackBytes)
    let mut mp_arr_out = Vec::new();
    let mut mp_arr_tx = ArrowWireTranscoder::new(
        Arc::clone(&schema),
        ArrowWireFormat::MsgPackArray { expected_rows: 4 },
        256,
    )
    .unwrap();
    let reader = RecordBatchIterator::new(batches.clone().into_iter().map(Ok), Arc::clone(&schema));
    mp_arr_tx
        .transcode_reader(reader, &mut |c| {
            mp_arr_out.extend_from_slice(c);
            Ok(())
        })
        .unwrap();

    let mut mp_stream_out = Vec::new();
    let mut mp_stream_tx =
        ArrowWireTranscoder::new(Arc::clone(&schema), ArrowWireFormat::MsgPackStream, 256).unwrap();
    let reader = RecordBatchIterator::new(batches.clone().into_iter().map(Ok), Arc::clone(&schema));
    mp_stream_tx
        .transcode_reader(reader, &mut |c| {
            mp_stream_out.extend_from_slice(c);
            Ok(())
        })
        .unwrap();

    let mut pos = 0;
    assert_eq!(decode_mp_len(&mp_arr_out, &mut pos), 4);
    assert_eq!(&mp_arr_out[pos..], mp_stream_out.as_slice());

    let reader_mp_compat =
        RecordBatchIterator::new(batches.clone().into_iter().map(Ok), Arc::clone(&schema));
    let compat_mp =
        encode_reader_to_wire(reader_mp_compat, WireOutputFormat::MsgPackBytes).unwrap();
    assert_eq!(compat_mp, mp_arr_out);

    // 5. ArrowIpcStream
    let mut ipc_out = Vec::new();
    let mut ipc_tx =
        ArrowWireTranscoder::new(Arc::clone(&schema), ArrowWireFormat::ArrowIpcStream, 512)
            .unwrap();
    let reader = RecordBatchIterator::new(batches.into_iter().map(Ok), Arc::clone(&schema));
    assert_eq!(
        ipc_tx
            .transcode_reader(reader, &mut |c| {
                ipc_out.extend_from_slice(c);
                Ok(())
            })
            .unwrap(),
        4
    );
    let ipc_reader = StreamReader::try_new(Cursor::new(ipc_out), None).unwrap();
    assert_eq!(ipc_reader.schema(), schema);
    let decoded_batches: Vec<RecordBatch> = ipc_reader.map(|r| r.unwrap()).collect();
    let decoded_rows: usize = decoded_batches.iter().map(RecordBatch::num_rows).sum();
    assert_eq!(decoded_rows, 4);
}

#[test]
fn bounded_chunk_streaming_emits_progressively_before_tail() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("payload", DataType::Utf8, false),
    ]));
    let chunk_limit = 4096;
    let payload_str = "x".repeat(256);

    let mut tx =
        ArrowWireTranscoder::new(Arc::clone(&schema), ArrowWireFormat::NdJson, chunk_limit)
            .unwrap();
    let mut out = Vec::new();
    let mut chunks_during_batches = 0usize;
    let mut max_chunk_len = 0usize;

    tx.write_head(&mut |c| {
        max_chunk_len = max_chunk_len.max(c.len());
        out.extend_from_slice(c);
        Ok(())
    })
    .unwrap();

    for batch_idx in 0..220i64 {
        let ids: Vec<i64> = (0..32).map(|r| batch_idx * 32 + r).collect();
        let payloads: Vec<&str> = vec![payload_str.as_str(); 32];
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(ids)),
                Arc::new(StringArray::from(payloads)),
            ],
        )
        .unwrap();
        tx.write_batch(&batch, &mut |c| {
            chunks_during_batches += 1;
            max_chunk_len = max_chunk_len.max(c.len());
            out.extend_from_slice(c);
            Ok(())
        })
        .unwrap();
    }

    assert!(
        chunks_during_batches > 200,
        "expected progressive chunks before write_tail, got {chunks_during_batches}"
    );
    assert!(
        max_chunk_len <= chunk_limit,
        "chunk size {max_chunk_len} exceeded chunk_limit {chunk_limit}"
    );

    tx.write_tail(&mut |c| {
        max_chunk_len = max_chunk_len.max(c.len());
        out.extend_from_slice(c);
        Ok(())
    })
    .unwrap();

    assert!(out.len() > 1_500_000, "expected multi-MiB output");
    let lines: Vec<&str> = std::str::from_utf8(&out).unwrap().lines().collect();
    assert_eq!(lines.len(), 220 * 32);
    let first: serde_json::Value = serde_json::from_str(lines[0]).unwrap();
    let last: serde_json::Value = serde_json::from_str(lines[lines.len() - 1]).unwrap();
    assert_eq!(first["id"], 0);
    assert_eq!(last["id"], 220 * 32 - 1);
}

#[test]
fn zero_row_streams_and_error_paths() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("f", DataType::Float64, true),
    ]));

    // Zero-row streams for all formats
    let run_empty = |fmt: ArrowWireFormat| -> Vec<u8> {
        let mut tx =
            ArrowWireTranscoder::new(Arc::clone(&schema), fmt, DEFAULT_WIRE_CHUNK_BYTES).unwrap();
        let mut out = Vec::new();
        let reader = RecordBatchIterator::new(
            std::iter::empty::<Result<RecordBatch, arrow_schema::ArrowError>>(),
            Arc::clone(&schema),
        );
        assert_eq!(
            tx.transcode_reader(reader, &mut |c| {
                out.extend_from_slice(c);
                Ok(())
            })
            .unwrap(),
            0
        );
        out
    };

    assert_eq!(run_empty(ArrowWireFormat::JsonArray), b"[]");
    assert_eq!(run_empty(ArrowWireFormat::NdJson), b"");
    assert_eq!(
        run_empty(ArrowWireFormat::EnvelopedJson(JsonEnvelope {
            prefix: Cow::Borrowed("{\"rows\":"),
            suffix: Cow::Borrowed("}"),
            count_field: None,
        })),
        br#"{"rows":[]}"#
    );
    assert_eq!(
        run_empty(ArrowWireFormat::EnvelopedJson(JsonEnvelope {
            prefix: Cow::Borrowed("{\"rows\":"),
            suffix: Cow::Borrowed("}"),
            count_field: Some(Cow::Borrowed("total")),
        })),
        br#"{"rows":[],"total":0}"#
    );
    assert_eq!(
        run_empty(ArrowWireFormat::MsgPackArray { expected_rows: 0 }),
        vec![0x90]
    );
    assert_eq!(run_empty(ArrowWireFormat::MsgPackStream), b"");
    let empty_ipc = run_empty(ArrowWireFormat::ArrowIpcStream);
    let ipc_reader = StreamReader::try_new(Cursor::new(empty_ipc), None).unwrap();
    assert_eq!(ipc_reader.schema(), schema);
    assert_eq!(ipc_reader.count(), 0);

    // chunk_limit == 0 rejected
    assert!(ArrowWireTranscoder::new(Arc::clone(&schema), ArrowWireFormat::JsonArray, 0).is_err());

    // Out-of-order lifecycle calls rejected
    let sample_batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(vec![1])),
            Arc::new(Float64Array::from(vec![Some(1.0)])),
        ],
    )
    .unwrap();
    let mut tx =
        ArrowWireTranscoder::new(Arc::clone(&schema), ArrowWireFormat::JsonArray, 64).unwrap();
    assert!(tx.write_batch(&sample_batch, &mut |_| Ok(())).is_err());
    assert!(tx.write_tail(&mut |_| Ok(())).is_err());
    tx.write_head(&mut |_| Ok(())).unwrap();
    assert!(tx.write_head(&mut |_| Ok(())).is_err());
    tx.write_tail(&mut |_| Ok(())).unwrap();
    assert!(tx.write_batch(&sample_batch, &mut |_| Ok(())).is_err());
    assert!(tx.write_tail(&mut |_| Ok(())).is_err());

    // MsgPackArray count mismatch (too few and too many)
    let mut mp_under = ArrowWireTranscoder::new(
        Arc::clone(&schema),
        ArrowWireFormat::MsgPackArray { expected_rows: 2 },
        64,
    )
    .unwrap();
    mp_under.write_head(&mut |_| Ok(())).unwrap();
    mp_under
        .write_batch(&sample_batch, &mut |_| Ok(()))
        .unwrap();
    assert!(mp_under.write_tail(&mut |_| Ok(())).is_err());

    let mut mp_over = ArrowWireTranscoder::new(
        Arc::clone(&schema),
        ArrowWireFormat::MsgPackArray { expected_rows: 0 },
        64,
    )
    .unwrap();
    mp_over.write_head(&mut |_| Ok(())).unwrap();
    assert!(mp_over.write_batch(&sample_batch, &mut |_| Ok(())).is_err());

    // NaN / Inf rejection in JSON
    for bad_f in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
        let nan_batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(vec![1])),
                Arc::new(Float64Array::from(vec![Some(bad_f)])),
            ],
        )
        .unwrap();
        let mut nan_tx =
            ArrowWireTranscoder::new(Arc::clone(&schema), ArrowWireFormat::JsonArray, 64).unwrap();
        nan_tx.write_head(&mut |_| Ok(())).unwrap();
        assert!(nan_tx.write_batch(&nan_batch, &mut |_| Ok(())).is_err());
    }

    // Invalid timezone rejection
    let bad_tz_batch = RecordBatch::try_from_iter(vec![(
        "ts",
        Arc::new(TimestampMicrosecondArray::from(vec![Some(0)]).with_timezone("Invalid/Zone"))
            as ArrayRef,
    )])
    .unwrap();
    let mut tz_tx =
        ArrowWireTranscoder::new(bad_tz_batch.schema(), ArrowWireFormat::JsonArray, 64).unwrap();
    tz_tx.write_head(&mut |_| Ok(())).unwrap();
    assert!(tz_tx.write_batch(&bad_tz_batch, &mut |_| Ok(())).is_err());

    // Batch schema mismatch (wrong column count and wrong column type)
    let wrong_count = RecordBatch::try_from_iter(vec![(
        "id",
        Arc::new(Int64Array::from(vec![1])) as ArrayRef,
    )])
    .unwrap();
    let wrong_type = RecordBatch::try_from_iter(vec![
        ("id", Arc::new(Int64Array::from(vec![1])) as ArrayRef),
        ("f", Arc::new(StringArray::from(vec!["nope"])) as ArrayRef),
    ])
    .unwrap();
    let mut s_tx =
        ArrowWireTranscoder::new(Arc::clone(&schema), ArrowWireFormat::JsonArray, 64).unwrap();
    s_tx.write_head(&mut |_| Ok(())).unwrap();
    assert!(s_tx.write_batch(&wrong_count, &mut |_| Ok(())).is_err());
    assert!(s_tx.write_batch(&wrong_type, &mut |_| Ok(())).is_err());
}

#[tokio::test]
async fn transcode_stream_consumes_arrow_stream_source_and_propagates_errors() {
    let b1 = rich_batch(10);
    let schema = b1.schema();
    let b2 = rich_batch(12);

    let mut vec_src = VecArrowStreamSource::new(Arc::clone(&schema), vec![b1.clone(), b2]);
    let mut tx =
        ArrowWireTranscoder::new(Arc::clone(&schema), ArrowWireFormat::JsonArray, 256).unwrap();
    let mut out = Vec::new();
    let rows = tx
        .transcode_stream(&mut vec_src, &mut |c| {
            out.extend_from_slice(c);
            Ok(())
        })
        .await
        .unwrap();
    assert_eq!(rows, 4);
    let val: serde_json::Value = serde_json::from_slice(&out).unwrap();
    assert_eq!(val.as_array().unwrap().len(), 4);
    assert_eq!(val[0]["id"], 10);
    assert_eq!(val[3]["id"], 13);

    let (ch_tx, ch_rx) = mpsc::channel(2);
    ch_tx.send(Ok(b1)).await.unwrap();
    ch_tx.send(Err(TransportError::Cancelled)).await.unwrap();
    drop(ch_tx);

    let mut chan_src = ChannelArrowStreamSource::new(Arc::clone(&schema), ch_rx, None);
    let mut err_tx =
        ArrowWireTranscoder::new(Arc::clone(&schema), ArrowWireFormat::NdJson, 256).unwrap();
    let err = err_tx
        .transcode_stream(&mut chan_src, &mut |_| Ok(()))
        .await
        .unwrap_err();
    assert!(
        err.to_ascii_lowercase().contains("cancel"),
        "expected cancellation error propagation, got: {err}"
    );
}

#[test]
fn msgpack_array16_json_control_escaping_and_oversized_chunk_shrink_and_rollback() {
    // 1. MsgPack array16 (0xdc) when row count > 15
    let ids: Vec<i64> = (0..20).collect();
    let batch20 =
        RecordBatch::try_from_iter(vec![("id", Arc::new(Int64Array::from(ids)) as ArrayRef)])
            .unwrap();
    let schema20 = batch20.schema();
    let mut mp_out = Vec::new();
    let mut mp_tx = ArrowWireTranscoder::new(
        Arc::clone(&schema20),
        ArrowWireFormat::MsgPackArray { expected_rows: 20 },
        64,
    )
    .unwrap();
    let reader = RecordBatchIterator::new(vec![Ok(batch20)], schema20);
    assert_eq!(
        mp_tx
            .transcode_reader(reader, &mut |c| {
                mp_out.extend_from_slice(c);
                Ok(())
            })
            .unwrap(),
        20
    );
    assert_eq!(mp_out[0], 0xdc, "expected MsgPack array16 marker 0xdc");
    assert_eq!(u16::from_be_bytes([mp_out[1], mp_out[2]]), 20);
    let mut pos = 0;
    assert_eq!(decode_mp_len(&mp_out, &mut pos), 20);
    assert_eq!(pos, 3);

    // 2. JSON control-character escaping (\x00..\x1f, '"', '\\')
    let mut all_controls = String::new();
    for b in 0u8..=0x1f {
        all_controls.push(char::from(b));
    }
    all_controls.push_str(r#"quote"backslash\end"#);
    let esc_batch = RecordBatch::try_from_iter(vec![(
        "text",
        Arc::new(StringArray::from(vec![all_controls.as_str()])) as ArrayRef,
    )])
    .unwrap();
    let esc_schema = esc_batch.schema();
    let mut esc_out = Vec::new();
    let mut esc_tx =
        ArrowWireTranscoder::new(Arc::clone(&esc_schema), ArrowWireFormat::JsonArray, 64).unwrap();
    let esc_reader = RecordBatchIterator::new(vec![Ok(esc_batch)], esc_schema);
    esc_tx
        .transcode_reader(esc_reader, &mut |c| {
            esc_out.extend_from_slice(c);
            Ok(())
        })
        .unwrap();
    assert!(
        esc_out.iter().all(|&b| b >= 0x20),
        "raw JSON output must not contain unescaped ASCII control bytes"
    );
    let esc_val: serde_json::Value = serde_json::from_slice(&esc_out).unwrap();
    assert_eq!(esc_val[0]["text"], all_controls);

    // 3. Oversized row (> 4 * chunk_limit) flushes in bounded chunks and shrinks scratch cleanly
    let chunk_limit = 64usize;
    let huge = "a".repeat(chunk_limit * 6);
    let shrink_batch = RecordBatch::try_from_iter(vec![(
        "v",
        Arc::new(StringArray::from(vec![huge.as_str(), "small"])) as ArrayRef,
    )])
    .unwrap();
    let mut shrink_tx =
        ArrowWireTranscoder::new(shrink_batch.schema(), ArrowWireFormat::NdJson, chunk_limit)
            .unwrap();
    let mut shrink_out = Vec::new();
    let mut max_chunk = 0usize;
    shrink_tx
        .transcode_reader(
            RecordBatchIterator::new(vec![Ok(shrink_batch.clone())], shrink_batch.schema()),
            &mut |c| {
                max_chunk = max_chunk.max(c.len());
                shrink_out.extend_from_slice(c);
                Ok(())
            },
        )
        .unwrap();
    assert!(max_chunk <= chunk_limit);
    let lines: Vec<&str> = std::str::from_utf8(&shrink_out).unwrap().lines().collect();
    assert_eq!(lines.len(), 2);
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(lines[0]).unwrap()["v"],
        huge
    );
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(lines[1]).unwrap()["v"],
        "small"
    );

    // 4. Row error rollback prevents partial corrupt JSON from leaking before write_tail
    let bad_batch = RecordBatch::try_from_iter(vec![
        ("id", Arc::new(Int64Array::from(vec![10, 20])) as ArrayRef),
        (
            "val",
            Arc::new(Float64Array::from(vec![2.5, f64::INFINITY])) as ArrayRef,
        ),
    ])
    .unwrap();
    let mut rb_tx =
        ArrowWireTranscoder::new(bad_batch.schema(), ArrowWireFormat::JsonArray, 4096).unwrap();
    let mut rb_out = Vec::new();
    rb_tx
        .write_head(&mut |c| {
            rb_out.extend_from_slice(c);
            Ok(())
        })
        .unwrap();
    assert!(
        rb_tx
            .write_batch(&bad_batch, &mut |c| {
                rb_out.extend_from_slice(c);
                Ok(())
            })
            .is_err()
    );
    rb_tx
        .write_tail(&mut |c| {
            rb_out.extend_from_slice(c);
            Ok(())
        })
        .unwrap();
    let rb_val: serde_json::Value = serde_json::from_slice(&rb_out).unwrap();
    assert_eq!(rb_val, serde_json::json!([{"id": 10, "val": 2.5}]));
}
