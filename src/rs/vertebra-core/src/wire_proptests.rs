//! Property-based round-trip and corruption-rejection tests for `vertebra-core` wire codecs.

use proptest::prelude::*;

use crate::dbrpc::{DBRPC_HEADER_SIZE, DBRPC_VERSION, DbRpcError, DbRpcHeader, DbRpcOp};
use crate::ipc::{MAX_PUBSUB_MESSAGE_BYTES, decode_pubsub_message, encode_pubsub_message};
use crate::proto::{
    WIRE_TYPE_LENGTH_DELIMITED, WIRE_TYPE_VARINT, put_bytes_field, put_varint, put_varint_field,
    read_length_delimited, read_tag, read_varint, skip_field,
};
use crate::protocol::codec::CompressionCodec;
use crate::protocol::flags;

fn arb_dbrpc_op() -> impl Strategy<Value = DbRpcOp> {
    prop_oneof![
        Just(DbRpcOp::Execute),
        Just(DbRpcOp::ExecuteMany),
        Just(DbRpcOp::Begin),
        Just(DbRpcOp::Commit),
        Just(DbRpcOp::Rollback),
        Just(DbRpcOp::Savepoint),
        Just(DbRpcOp::FetchChunk),
        Just(DbRpcOp::Cancel),
        Just(DbRpcOp::Close),
        Just(DbRpcOp::ReleaseSavepoint),
        Just(DbRpcOp::RollbackToSavepoint),
    ]
}

fn arb_compression_codec() -> impl Strategy<Value = CompressionCodec> {
    prop_oneof![
        Just(CompressionCodec::None),
        Just(CompressionCodec::Lz4),
        Just(CompressionCodec::Zstd),
    ]
}

proptest! {
    #![proptest_config(ProptestConfig {
        cases: 128,
        failure_persistence: None,
        ..ProptestConfig::default()
    })]

    #[test]
    fn dbrpc_header_roundtrip_identity(
        op in arb_dbrpc_op(),
        request_id in any::<u64>(),
        lease_slot in any::<u32>(),
        lease_generation in any::<u64>(),
    ) {
        let header = DbRpcHeader::new(op, request_id, lease_slot, lease_generation);
        let encoded = header.encode();
        prop_assert_eq!(encoded.len(), DBRPC_HEADER_SIZE);

        let decoded = DbRpcHeader::decode(&encoded).expect("valid encoded header must decode");
        prop_assert_eq!(decoded, header);

        let mut dst = [0u8; DBRPC_HEADER_SIZE];
        let written = header.encode_into(&mut dst).expect("23-byte buffer must fit");
        prop_assert_eq!(written, DBRPC_HEADER_SIZE);
        prop_assert_eq!(dst, encoded);
    }

    #[test]
    fn dbrpc_header_rejects_truncated_buffers(
        op in arb_dbrpc_op(),
        request_id in any::<u64>(),
        lease_slot in any::<u32>(),
        lease_generation in any::<u64>(),
        trunc_len in 0usize..DBRPC_HEADER_SIZE,
    ) {
        let header = DbRpcHeader::new(op, request_id, lease_slot, lease_generation);
        let encoded = header.encode();
        let err = DbRpcHeader::decode(&encoded[..trunc_len])
            .expect_err("truncated DBRPC header must fail");
        prop_assert_eq!(
            err,
            DbRpcError::Truncated {
                expected: DBRPC_HEADER_SIZE,
                actual: trunc_len,
            }
        );

        let mut small_dst = vec![0u8; trunc_len];
        let encode_err = header
            .encode_into(&mut small_dst)
            .expect_err("undersized destination must fail");
        prop_assert_eq!(
            encode_err,
            DbRpcError::Truncated {
                expected: DBRPC_HEADER_SIZE,
                actual: trunc_len,
            }
        );
    }

    #[test]
    fn dbrpc_header_rejects_corrupted_version_and_op(
        op in arb_dbrpc_op(),
        request_id in any::<u64>(),
        lease_slot in any::<u32>(),
        lease_generation in any::<u64>(),
        bad_version in any::<u16>().prop_filter("must differ from active version", |v| *v != DBRPC_VERSION),
        bad_op in prop_oneof![Just(0u8), 12u8..=u8::MAX],
    ) {
        let mut ver_corrupted = DbRpcHeader::new(op, request_id, lease_slot, lease_generation).encode();
        ver_corrupted[0..2].copy_from_slice(&bad_version.to_le_bytes());
        prop_assert_eq!(
            DbRpcHeader::decode(&ver_corrupted),
            Err(DbRpcError::UnsupportedVersion(bad_version))
        );

        let mut op_corrupted = DbRpcHeader::new(op, request_id, lease_slot, lease_generation).encode();
        op_corrupted[2] = bad_op;
        prop_assert_eq!(
            DbRpcHeader::decode(&op_corrupted),
            Err(DbRpcError::InvalidOp(bad_op))
        );
    }

    #[test]
    fn proto_varint_roundtrip_and_truncation_rejection(value in any::<u64>()) {
        let mut buf = Vec::new();
        put_varint(&mut buf, value);
        prop_assert!(!buf.is_empty() && buf.len() <= 10);

        let mut pos = 0usize;
        let decoded = read_varint(&buf, &mut pos).expect("encoded varint must decode");
        prop_assert_eq!(decoded, value);
        prop_assert_eq!(pos, buf.len());

        for cut in 0..buf.len() {
            let mut trunc_pos = 0usize;
            prop_assert!(
                read_varint(&buf[..cut], &mut trunc_pos).is_err(),
                "truncated varint at {cut}/{} must fail",
                buf.len()
            );
        }
    }

    #[test]
    fn proto_framed_fields_roundtrip_skip_and_reject_truncation(
        varint_field in 1u32..=536_870_911u32,
        varint_val in any::<u64>(),
        bytes_field in 1u32..=536_870_911u32,
        payload in proptest::collection::vec(any::<u8>(), 0..=256),
        bad_wire_type in prop_oneof![Just(3u8), Just(4u8), Just(6u8), Just(7u8)],
    ) {
        let mut buf = Vec::new();
        put_varint_field(&mut buf, varint_field, varint_val);
        put_bytes_field(&mut buf, bytes_field, &payload);

        let mut pos = 0usize;
        let (f1, w1) = read_tag(&buf, &mut pos).expect("decode first tag");
        prop_assert_eq!((f1, w1), (varint_field, WIRE_TYPE_VARINT));
        prop_assert_eq!(read_varint(&buf, &mut pos).expect("decode varint field"), varint_val);

        let (f2, w2) = read_tag(&buf, &mut pos).expect("decode second tag");
        prop_assert_eq!((f2, w2), (bytes_field, WIRE_TYPE_LENGTH_DELIMITED));
        let decoded_payload = read_length_delimited(&buf, &mut pos).expect("decode bytes field");
        prop_assert_eq!(decoded_payload, payload.as_slice());
        prop_assert_eq!(pos, buf.len());

        let mut skip_pos = 0usize;
        let (_, sw1) = read_tag(&buf, &mut skip_pos).expect("read tag 1 for skip");
        skip_field(&buf, &mut skip_pos, sw1).expect("skip varint field");
        let (_, sw2) = read_tag(&buf, &mut skip_pos).expect("read tag 2 for skip");
        skip_field(&buf, &mut skip_pos, sw2).expect("skip bytes field");
        prop_assert_eq!(skip_pos, buf.len());

        let mut single_bytes = Vec::new();
        put_bytes_field(&mut single_bytes, bytes_field, &payload);
        if !payload.is_empty() {
            let cut = single_bytes.len() - 1;
            let mut trunc_pos = 0usize;
            let (_, tw) = read_tag(&single_bytes[..cut], &mut trunc_pos).expect("tag still intact");
            prop_assert_eq!(tw, WIRE_TYPE_LENGTH_DELIMITED);
            prop_assert!(read_length_delimited(&single_bytes[..cut], &mut trunc_pos).is_err());
        }

        let mut bad_pos = 0usize;
        prop_assert!(skip_field(&buf, &mut bad_pos, bad_wire_type).is_err());
    }

    #[test]
    fn pubsub_frame_roundtrip_and_truncation_rejection(
        topic in "[a-zA-Z0-9._:/-]{0,64}",
        payload in proptest::collection::vec(any::<u8>(), 0..=256),
        idempotency_key in proptest::option::of("[a-zA-Z0-9_-]{1,32}"),
    ) {
        let encoded = encode_pubsub_message(
            &topic,
            &payload,
            idempotency_key.as_deref(),
            MAX_PUBSUB_MESSAGE_BYTES,
        )
        .expect("valid pubsub frame must encode");

        let (dec_topic, dec_payload, dec_key) =
            decode_pubsub_message(&encoded).expect("valid pubsub frame must decode");
        prop_assert_eq!(dec_topic, topic.as_str());
        prop_assert_eq!(dec_payload, payload.as_slice());
        prop_assert_eq!(dec_key, idempotency_key.as_deref());

        let header_and_meta_len = 4 + topic.len() + idempotency_key.as_ref().map_or(0, String::len);
        for cut in 0..header_and_meta_len {
            prop_assert!(
                decode_pubsub_message(&encoded[..cut]).is_none(),
                "truncated pubsub header/metadata at {cut}/{header_and_meta_len} must return None"
            );
        }
    }

    #[test]
    fn compression_codec_flags_roundtrip_and_preserve_unrelated_bits(
        codec in arb_compression_codec(),
        base_flags in any::<u32>(),
    ) {
        let applied = codec.apply_to_flags(base_flags);
        prop_assert_eq!(CompressionCodec::from_flags(applied), codec);

        let preserved_mask = !(flags::COMPRESSED | (0b11 << 6));
        prop_assert_eq!(applied & preserved_mask, base_flags & preserved_mask);
    }
}

#[cfg(feature = "compression")]
proptest! {
    #![proptest_config(ProptestConfig {
        cases: 64,
        failure_persistence: None,
        ..ProptestConfig::default()
    })]

    #[test]
    fn compression_codec_payload_roundtrip_and_corrupt_rejection(
        codec in arb_compression_codec(),
        payload in proptest::collection::vec(any::<u8>(), 0..=2048),
    ) {
        let compressed = crate::protocol::codec::compress(&payload, codec);
        let decompressed = crate::protocol::codec::decompress(&compressed, codec)
            .expect("compressed payload must decompress");
        prop_assert_eq!(decompressed, payload);

        if codec != CompressionCodec::None {
            let corrupt = b"\x00\xff\x00\xffnot-a-valid-frame";
            prop_assert!(crate::protocol::codec::decompress(corrupt, codec).is_err());
        }
    }
}
