//! Reusable `proptest` strategies for SQL identifiers, savepoint names, UTF-8 text, and wire frames.

use proptest::prelude::*;

/// Strategy generating valid unquoted SQL identifiers (`[A-Za-z_][A-Za-z0-9_]{0,31}`).
pub fn arb_sql_identifier() -> impl Strategy<Value = String> {
    "[A-Za-z_][A-Za-z0-9_]{0,31}"
}

/// Strategy generating valid DBRPC broker savepoint names (`[A-Za-z_][A-Za-z0-9_]{0,62}`).
pub fn arb_savepoint_name() -> impl Strategy<Value = String> {
    "[A-Za-z_][A-Za-z0-9_]{0,62}"
}

/// Strategy generating malformed savepoint names that must be rejected by broker validation.
pub fn arb_invalid_savepoint_name() -> impl Strategy<Value = String> {
    prop_oneof![
        Just(String::new()),
        "[0-9][A-Za-z0-9_]{0,15}",
        " [A-Za-z_][A-Za-z0-9_]{0,15}",
        "[A-Za-z_][A-Za-z0-9_]{0,15} ",
        "[A-Za-z_][A-Za-z0-9_]{0,8}; DROP TABLE x",
        "[A-Za-z_][A-Za-z0-9_]{0,8}' OR '1'='1",
        "[a-z]{65,96}",
    ]
}

/// Strategy generating arbitrary UTF-8 strings including empty, ASCII, and multi-byte text.
pub fn arb_utf8_text() -> impl Strategy<Value = String> {
    prop_oneof![Just(String::new()), "[ -~]{0,128}", "\\PC{0,128}",]
}

/// Strategy generating arbitrary wire payload byte buffers (`0..=4096` bytes).
pub fn arb_wire_payload_bytes() -> impl Strategy<Value = Vec<u8>> {
    prop::collection::vec(any::<u8>(), 0..=4096)
}

/// Strategy generating `(op_code, request_id, lease_slot, lease_generation)` tuples for DBRPC headers.
pub fn arb_dbrpc_header_fields() -> impl Strategy<Value = (u8, u64, u32, u64)> {
    (1u8..=9u8, any::<u64>(), 0u32..1024u32, any::<u64>())
}
