//! Generic broker-pinning conformance traits, contract runners, and `broker_pinning_suite!` macro.

use vertebra_core::dbrpc::{DBRPC_VERSION, DbRpcOp};
use vertebra_db::BrokerPoolBackend;
pub use vertebra_db::dbrpc_test_codec::{
    BrokerContractOptions, CANONICAL_ERROR_CLASSES, DecodedResponse,
    assert_broker_concurrent_slot_pinning_and_begin_race,
    assert_broker_higher_gen_eviction_contract, assert_broker_tx_pinning_contract,
    assert_broker_v2_wire_contract, decode_response, decode_response_status,
    decode_single_int_rows, encode_request_frame, encode_request_frame_with_chunk_rows,
    encode_request_frame_with_named_params, encode_request_frame_with_params,
};

/// Base fixture trait for broker-pinning conformance suites.
pub trait BrokerPinningFixture: Sized {
    type Backend: BrokerPoolBackend + Sync;

    /// Start any backing server/database and open a broker pool ready for conformance testing.
    fn open() -> Self;

    /// Borrow the underlying [`BrokerPoolBackend`].
    fn backend(&self) -> &Self::Backend;

    /// Return the opened `pool_id`.
    fn pool_id(&self) -> u64;

    /// Return capability flags for this database backend.
    fn options(&self) -> BrokerContractOptions {
        BrokerContractOptions::default()
    }

    /// Whether the opened pool supports concurrent multi-slot pinning (`pool_size >= 2`).
    fn supports_multi_connection(&self) -> bool {
        true
    }
}

/// Extension trait for fixtures that can inject a dirty/broken connection failure during a transaction.
pub trait FaultInjectableFixture: BrokerPinningFixture {
    /// Execute a request on `(pool_id, slot, generation)` that faults or drops the underlying
    /// connection, returning the encoded DBRPC v2 error response frame.
    fn trigger_dirty_error(&self, pool_id: u64, slot: u32, generation: u64) -> Vec<u8>;

    /// Optional backend-specific post-assertion verifying the dirty connection was discarded.
    fn assert_dirty_conn_discarded(&self) {}
}

/// Extension trait for fixtures that support per-lease out-of-band query cancellation.
pub trait CancellableFixture: BrokerPinningFixture {
    /// SQL statement recognized by the mock server or backend as a slow/cancellable query.
    fn slow_query_sql(&self) -> &'static str;

    /// Block until `count` slow queries have entered execution on the backend.
    fn wait_slow_queries_entered(&self, count: usize);

    /// Release any remaining blocked slow queries so they complete normally.
    fn release_slow_queries(&self);

    /// Check the driver-specific error class and SQLSTATE when available.
    fn assert_cancel_error(&self, _response: &[u8]) {}

    /// Optional backend-specific post-assertion verifying cancellation targeted only the cancelled slot.
    fn assert_cancel_targeted_only_cancelled_slot(&self) {}
}

/// Run the full DBRPC v2 wire, transaction pinning, higher-generation eviction, and (when enabled)
/// concurrent multi-slot pinning + `Begin` race contract against `fixture`.
pub fn assert_broker_full_pinning_contract<F: BrokerPinningFixture>(fixture: &F) {
    let backend = fixture.backend();
    let pool_id = fixture.pool_id();
    let opts = fixture.options();

    assert_broker_v2_wire_contract(backend, pool_id, &opts);
    assert_broker_tx_pinning_contract(backend, pool_id, &opts);
    assert_broker_higher_gen_eviction_contract(backend, pool_id, 0, 6, &opts);
    if fixture.supports_multi_connection() {
        assert_broker_concurrent_slot_pinning_and_begin_race(backend, pool_id, 2, 3, 4, &opts);
    }
}

/// Verify that a broken/dirty connection encountered mid-transaction is evicted and its pool
/// capacity is restored so a subsequent higher-generation transaction succeeds cleanly.
pub fn assert_broker_dirty_conn_discard<F: FaultInjectableFixture>(fixture: &F) {
    let backend = fixture.backend();
    let pool_id = fixture.pool_id();
    let opts = fixture.options();

    let begin1 = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Begin, 400, 0, 1, None, None),
        )
        .expect("begin gen=1");
    assert_eq!(decode_response_status(&begin1), (0, None));

    let dirty_resp = fixture.trigger_dirty_error(pool_id, 0, 1);
    let dirty_decoded = decode_response(&dirty_resp);
    assert_ne!(
        dirty_decoded.status, 0,
        "dirty/broken connection operation must return an error response"
    );

    let begin2 = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Begin, 402, 0, 2, None, None),
        )
        .expect("begin gen=2 after dirty discard");
    assert_eq!(decode_response_status(&begin2), (0, None));

    let probe = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Execute, 403, 0, 2, Some(opts.probe_sql), None),
        )
        .expect("probe execute gen=2");
    assert_eq!(decode_response_status(&probe), (0, None));

    let commit2 = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Commit, 404, 0, 2, None, None),
        )
        .expect("commit gen=2");
    assert_eq!(decode_response_status(&commit2), (0, None));

    fixture.assert_dirty_conn_discarded();
}

/// Verify per-lease `Cancel` isolation across two concurrently executing pinned slots and stale
/// generation fencing on `Cancel`.
pub fn assert_broker_per_lease_cancel_and_fencing<F: CancellableFixture>(fixture: &F) {
    let backend = fixture.backend();
    let pool_id = fixture.pool_id();
    let slow_sql = fixture.slow_query_sql();

    for (req_id, slot) in [(500, 0u32), (501, 1u32)] {
        let resp = backend
            .execute(
                pool_id,
                &encode_request_frame(DbRpcOp::Begin, req_id, slot, 2, None, None),
            )
            .expect("begin pinned slot");
        assert_eq!(decode_response_status(&resp), (0, None));
    }

    struct ReleaseSlowQueriesGuard<'a, F: CancellableFixture>(&'a F);

    impl<F: CancellableFixture> Drop for ReleaseSlowQueriesGuard<'_, F> {
        fn drop(&mut self) {
            self.0.release_slow_queries();
        }
    }

    std::thread::scope(|scope| {
        // Drop inside the scope closure so blocked mock queries are woken before
        // `std::thread::scope` joins `handle_a` and `handle_b` on assertion panic.
        let release_guard = ReleaseSlowQueriesGuard(fixture);
        let handle_a = scope.spawn(|| {
            backend
                .execute(
                    pool_id,
                    &encode_request_frame(DbRpcOp::Execute, 502, 0, 2, Some(slow_sql), None),
                )
                .expect("slot 0 slow execute")
        });
        let handle_b = scope.spawn(|| {
            backend
                .execute(
                    pool_id,
                    &encode_request_frame(DbRpcOp::Execute, 503, 1, 2, Some(slow_sql), None),
                )
                .expect("slot 1 slow execute")
        });

        fixture.wait_slow_queries_entered(2);

        let stale_cancel = decode_response(
            &backend
                .execute(
                    pool_id,
                    &encode_request_frame(DbRpcOp::Cancel, 504, 0, 1, None, None),
                )
                .expect("stale cancel frame"),
        );
        assert_eq!(stale_cancel.status, 1, "stale Cancel must fail");
        assert_eq!(
            stale_cancel.err_class.as_deref(),
            Some("OperationalError"),
            "stale Cancel must report OperationalError"
        );
        assert!(
            stale_cancel
                .err_msg
                .as_deref()
                .unwrap_or_default()
                .contains("stale lease generation"),
            "stale Cancel must report stale lease generation"
        );

        let cancel_slot0 = backend
            .execute(
                pool_id,
                &encode_request_frame(DbRpcOp::Cancel, 505, 0, 2, None, None),
            )
            .expect("slot 0 cancel");
        assert_eq!(decode_response_status(&cancel_slot0), (0, None));

        let resp_a = handle_a.join().expect("slot 0 thread join");
        fixture.assert_cancel_error(&resp_a);
        let (status_a, msg_a) = decode_response_status(&resp_a);
        assert_ne!(status_a, 0, "slot 0 query must fail after targeted Cancel");
        assert!(
            msg_a.unwrap_or_default().to_lowercase().contains("cancel"),
            "slot 0 error should indicate cancellation"
        );
        assert!(
            !handle_b.is_finished(),
            "slot 1 slow query must remain unaffected by slot 0 Cancel"
        );

        drop(release_guard);

        let resp_b = handle_b.join().expect("slot 1 thread join");
        assert_eq!(decode_response_status(&resp_b), (0, None));
    });

    let commit_b = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Commit, 506, 1, 2, None, None),
        )
        .expect("commit slot 1");
    assert_eq!(decode_response_status(&commit_b), (0, None));

    let rb_slot0 = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Rollback, 507, 0, 2, None, None),
        )
        .expect("rollback slot 0");
    assert_eq!(decode_response_status(&rb_slot0), (0, None));

    fixture.assert_cancel_targeted_only_cancelled_slot();
}

/// Verify offline/pre-dispatch fencing invariants (header validation, zero-generation `Begin`,
/// `Rollback` with savepoint name, and malformed savepoint names).
pub fn assert_broker_offline_fencing<B: BrokerPoolBackend>(
    backend: &B,
    pool_id: u64,
    opts: &BrokerContractOptions,
) {
    let mut v1_frame =
        encode_request_frame(DbRpcOp::Execute, 9501, 0, 1, Some(opts.probe_sql), None);
    v1_frame[0..2].copy_from_slice(&1u16.to_le_bytes());
    assert!(
        backend.execute(pool_id, &v1_frame).is_err(),
        "v1 frame must be rejected before pool dispatch"
    );

    let mut trailing =
        encode_request_frame(DbRpcOp::Execute, 9502, 0, 1, Some(opts.probe_sql), None);
    trailing.push(0x00);
    assert!(
        backend.execute(pool_id, &trailing).is_err(),
        "trailing bytes must be rejected before pool dispatch"
    );

    let mut mismatched =
        encode_request_frame(DbRpcOp::Execute, 9503, 0, 1, Some(opts.probe_sql), None);
    mismatched[11..15].copy_from_slice(&9u32.to_le_bytes());
    assert!(
        backend.execute(pool_id, &mismatched).is_err(),
        "mismatched header lease_slot must be rejected"
    );

    assert!(
        backend
            .execute(
                pool_id,
                &encode_request_frame(DbRpcOp::Begin, 9504, 0, 0, None, None),
            )
            .is_err(),
        "BEGIN with lease_generation=0 must be rejected"
    );

    let rb_named = decode_response(
        &backend
            .execute(
                pool_id,
                &encode_request_frame(DbRpcOp::Rollback, 9505, 0, 1, None, Some("sp_forbidden")),
            )
            .expect("rollback with savepoint returns encoded error"),
    );
    assert_eq!(rb_named.status, 1);
    assert_eq!(rb_named.version, DBRPC_VERSION);
    assert_eq!(rb_named.err_class.as_deref(), Some("ProgrammingError"));

    if opts.supports_savepoints {
        for (idx, bad_name) in ["", " sp1", "1bad", "sp;DROP TABLE x"]
            .into_iter()
            .enumerate()
        {
            let req_id = 9510 + idx as u64;
            let raw = backend
                .execute(
                    pool_id,
                    &encode_request_frame(DbRpcOp::Savepoint, req_id, 0, 1, None, Some(bad_name)),
                )
                .expect("malformed savepoint returns encoded error");
            let resp = decode_response(&raw);
            assert_eq!(resp.status, 1);
            assert_eq!(resp.version, DBRPC_VERSION);
            assert_eq!(resp.request_id, req_id);
            assert_eq!(resp.err_class.as_deref(), Some("ProgrammingError"));
        }
    }
}

/// Generate standardized broker-pinning `#[test]` functions for a [`BrokerPinningFixture`].
///
/// # Forms
/// - `broker_pinning_suite!(fixture = MyFixture);`
/// - `broker_pinning_suite!(fixture = MyFixture, dirty_conn = true);`
/// - `broker_pinning_suite!(fixture = MyFixture, cancel = true);`
/// - `broker_pinning_suite!(fixture = MyFixture, dirty_conn = true, cancel = true);`
#[macro_export]
macro_rules! broker_pinning_suite {
    (fixture = $fixture:ty $(,)?) => {
        #[test]
        fn broker_full_pinning_contract() {
            let fixture = <$fixture as $crate::broker::BrokerPinningFixture>::open();
            $crate::broker::assert_broker_full_pinning_contract(&fixture);
        }

        #[test]
        fn broker_offline_fencing() {
            let fixture = <$fixture as $crate::broker::BrokerPinningFixture>::open();
            let opts = $crate::broker::BrokerPinningFixture::options(&fixture);
            $crate::broker::assert_broker_offline_fencing(
                $crate::broker::BrokerPinningFixture::backend(&fixture),
                $crate::broker::BrokerPinningFixture::pool_id(&fixture),
                &opts,
            );
        }
    };
    (fixture = $fixture:ty, dirty_conn = true $(,)?) => {
        $crate::broker_pinning_suite!(fixture = $fixture);

        #[test]
        fn broker_dirty_conn_discard() {
            let fixture = <$fixture as $crate::broker::BrokerPinningFixture>::open();
            $crate::broker::assert_broker_dirty_conn_discard(&fixture);
        }
    };
    (fixture = $fixture:ty, cancel = true $(,)?) => {
        $crate::broker_pinning_suite!(fixture = $fixture);

        #[test]
        fn broker_per_lease_cancel_and_fencing() {
            let fixture = <$fixture as $crate::broker::BrokerPinningFixture>::open();
            $crate::broker::assert_broker_per_lease_cancel_and_fencing(&fixture);
        }
    };
    (fixture = $fixture:ty, dirty_conn = true, cancel = true $(,)?) => {
        $crate::broker_pinning_suite!(fixture = $fixture);

        #[test]
        fn broker_dirty_conn_discard() {
            let fixture = <$fixture as $crate::broker::BrokerPinningFixture>::open();
            $crate::broker::assert_broker_dirty_conn_discard(&fixture);
        }

        #[test]
        fn broker_per_lease_cancel_and_fencing() {
            let fixture = <$fixture as $crate::broker::BrokerPinningFixture>::open();
            $crate::broker::assert_broker_per_lease_cancel_and_fencing(&fixture);
        }
    };
}
