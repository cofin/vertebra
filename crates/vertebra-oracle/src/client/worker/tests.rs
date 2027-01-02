use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use tokio::sync::oneshot;
use vertebra_db::sync_util::lock_state;

use super::{
    OracleBreakHandle, OracleWorkerHandle, PendingSessionless, ReplyChannel, WorkerCommand,
    WorkerEnvelope, WorkerReply, build_out_binds_payload, command_may_open_txn,
};
use crate::client::{BindArgs, OutBindSpec, OutBindsPayload};
use crate::config::{OracleClientConfig, RawOracleOptions};
use crate::errors::OracleError;
use crate::types::{OracleCellValue, OracleColumn};

#[test]
fn worker_zero_io_spawn_session_attr_staging_and_break_handle_lifecycle() {
    let cfg = OracleClientConfig::validate(RawOracleOptions {
        host: "localhost".to_owned(),
        ..Default::default()
    })
    .expect("valid oracle config");
    let worker = OracleWorkerHandle::spawn(cfg).expect("zero-I/O worker spawn");
    assert!(!worker.has_worker_thread());
    assert!(!worker.is_closed());
    assert!(!worker.is_in_transaction());

    worker.stage_session_attrs(
        Some("tenant-42".to_owned()),
        Some("vtb-test".to_owned()),
        Some("unit".to_owned()),
        None,
    );

    worker
        .dispatch_sync(WorkerCommand::Begin)
        .expect("begin marks worker in transaction without socket I/O");
    assert!(worker.is_in_transaction());
    assert!(!worker.has_worker_thread());
    worker
        .dispatch_sync(WorkerCommand::Commit)
        .expect("commit clears transaction flag on unconnected session");
    assert!(!worker.is_in_transaction());
    worker.close_sync().expect("close worker");
    assert!(worker.is_closed());

    let break_handle = Arc::new(OracleBreakHandle::new());
    let cb_fired = Arc::new(AtomicBool::new(false));
    let cb_flag = Arc::clone(&cb_fired);
    break_handle.set_callback(Some(Arc::new(move || {
        cb_flag.store(true, Ordering::SeqCst);
    })));
    break_handle.begin_operation();
    let bh_for_cancel = Arc::clone(&break_handle);
    let canceller = thread::spawn(move || {
        thread::sleep(Duration::from_millis(25));
        bh_for_cancel.break_execution();
    });
    let res = break_handle.wait_or_cancelled(Duration::from_secs(2));
    canceller.join().expect("join canceller");
    assert!(cb_fired.load(Ordering::SeqCst));
    assert!(matches!(res, Err(OracleError::Server { code: 1013, .. })));
    break_handle.end_operation();
    assert!(!break_handle.is_cancelled());
}

fn spawn_unconnected_worker() -> OracleWorkerHandle {
    let cfg = OracleClientConfig::validate(RawOracleOptions {
        host: "localhost".to_owned(),
        ..Default::default()
    })
    .expect("valid oracle config");
    OracleWorkerHandle::spawn(cfg).expect("zero-I/O worker spawn")
}

#[test]
fn reset_with_timeout_skips_rollback_on_clean_worker() {
    let worker = spawn_unconnected_worker();
    worker
        .reset_with_timeout(Duration::from_secs(2))
        .expect("reset on fresh worker succeeds without round trip");
    assert_eq!(worker.reset_rollbacks(), 0);
    assert!(!worker.is_in_transaction());
    worker.close_sync().expect("close worker");
}

#[test]
fn reset_with_timeout_rolls_back_abandoned_transaction_and_clears_dirty_state() {
    let worker = spawn_unconnected_worker();
    worker
        .dispatch_sync(WorkerCommand::Begin)
        .expect("begin marks worker in transaction");
    assert!(worker.is_in_transaction());

    worker
        .reset_with_timeout(Duration::from_secs(2))
        .expect("reset rolls back abandoned transaction");
    assert_eq!(worker.reset_rollbacks(), 1);
    assert!(!worker.is_in_transaction());

    worker
        .reset_with_timeout(Duration::from_secs(2))
        .expect("subsequent reset on now-clean worker skips rollback");
    assert_eq!(worker.reset_rollbacks(), 1);

    lock_state(&worker.session).may_have_open_txn = true;
    worker
        .reset_with_timeout(Duration::from_secs(2))
        .expect("reset rolls back when may_have_open_txn is set without explicit begin");
    assert_eq!(worker.reset_rollbacks(), 2);
    worker.close_sync().expect("close worker");
}

#[test]
fn reset_with_timeout_skips_rollback_after_commit_or_rollback() {
    let worker = spawn_unconnected_worker();
    worker
        .dispatch_sync(WorkerCommand::Begin)
        .expect("begin transaction");
    worker
        .dispatch_sync(WorkerCommand::Commit)
        .expect("commit clears dirty transaction state");
    worker
        .reset_with_timeout(Duration::from_secs(2))
        .expect("reset after commit skips rollback");
    assert_eq!(worker.reset_rollbacks(), 0);
    assert!(!worker.is_in_transaction());

    worker
        .dispatch_sync(WorkerCommand::Begin)
        .expect("begin second transaction");
    worker
        .dispatch_sync(WorkerCommand::Rollback)
        .expect("rollback clears dirty transaction state");
    worker
        .reset_with_timeout(Duration::from_secs(2))
        .expect("reset after rollback skips rollback");
    assert_eq!(worker.reset_rollbacks(), 0);
    assert!(!worker.is_in_transaction());
    worker.close_sync().expect("close worker");
}

#[test]
fn reset_with_timeout_runs_through_worker_channel_after_queued_commands() {
    let worker = spawn_unconnected_worker();
    let tx = worker.ensure_worker_sender_for_test();
    let (reply_tx, reply_rx) = oneshot::channel();
    worker.break_handle.begin_operation();
    tx.send(WorkerEnvelope {
        cmd: WorkerCommand::Begin,
        reply: ReplyChannel::Async(reply_tx),
    })
    .expect("enqueue begin on worker channel");

    worker
        .reset_with_timeout(Duration::from_secs(2))
        .expect("reset drains behind queued begin");
    assert!(reply_rx.blocking_recv().expect("begin reply").is_ok());
    assert_eq!(worker.reset_rollbacks(), 1);
    assert!(!worker.is_in_transaction());
    worker.close_sync().expect("close worker");
}

#[test]
fn note_autocommit_clears_dirty_flag_only_when_statement_and_commit_succeed() {
    let worker = spawn_unconnected_worker();
    let cases = [
        (false, false, true),
        (false, true, true),
        (true, false, true),
        (true, true, false),
    ];
    let mut expected_rollbacks = 0usize;
    for (statement_ok, commit_ok, expected_dirty) in cases {
        {
            let mut session = lock_state(&worker.session);
            session.may_have_open_txn = true;
            session.note_autocommit(statement_ok, commit_ok);
            assert_eq!(
                session.may_have_open_txn, expected_dirty,
                "unexpected dirty state for statement_ok={statement_ok}, commit_ok={commit_ok}"
            );
        }
        worker
            .reset_with_timeout(Duration::from_secs(2))
            .expect("reset after note_autocommit");
        if expected_dirty {
            expected_rollbacks += 1;
        }
        assert_eq!(worker.reset_rollbacks(), expected_rollbacks);
    }
    worker.close_sync().expect("close worker");
}

#[test]
fn command_may_open_txn_classifies_every_worker_command() {
    assert!(!command_may_open_txn(&WorkerCommand::Connect));
    assert!(!command_may_open_txn(&WorkerCommand::Ping));
    assert!(!command_may_open_txn(&WorkerCommand::Commit));
    assert!(!command_may_open_txn(&WorkerCommand::Rollback));
    assert!(!command_may_open_txn(&WorkerCommand::Close));
    assert!(!command_may_open_txn(&WorkerCommand::ResetIfDirty));
    assert!(!command_may_open_txn(&WorkerCommand::SuspendSessionless));
    assert!(!command_may_open_txn(
        &WorkerCommand::SetTransactionPriority("HIGH".to_owned())
    ));
    assert!(!command_may_open_txn(&WorkerCommand::Describe {
        sql: "SELECT 1 FROM dual".to_owned(),
        lowercase_column_names: true,
    }));

    assert!(command_may_open_txn(&WorkerCommand::Begin));
    assert!(command_may_open_txn(&WorkerCommand::BeginSessionless {
        txid: None,
        timeout: 60,
        defer_round_trip: true,
    }));
    assert!(command_may_open_txn(&WorkerCommand::ResumeSessionless {
        txid: b"tx-1".to_vec(),
        timeout: 60,
        defer_round_trip: true,
    }));
    assert!(command_may_open_txn(&WorkerCommand::Savepoint(
        "sp1".to_owned()
    )));
    assert!(command_may_open_txn(&WorkerCommand::RollbackToSavepoint(
        "sp1".to_owned()
    )));
    assert!(command_may_open_txn(&WorkerCommand::Query {
        sql: "SELECT 1 FROM dual".to_owned(),
        params: BindArgs::Positional(Vec::new()),
        out_binds: OutBindSpec::None,
        fetch_decimals: false,
        lowercase_column_names: true,
        max_rows: None,
    }));
    assert!(command_may_open_txn(&WorkerCommand::Execute {
        sql: "INSERT INTO t VALUES (1)".to_owned(),
        params: BindArgs::Positional(Vec::new()),
        out_binds: OutBindSpec::None,
        fetch_decimals: false,
        lowercase_column_names: true,
        suspend_on_success: false,
    }));
    assert!(command_may_open_txn(&WorkerCommand::ExecuteMany {
        sql: "INSERT INTO t VALUES (:1)".to_owned(),
        params_seq: Vec::new(),
    }));
    assert!(command_may_open_txn(&WorkerCommand::QueryArrow {
        sql: "SELECT 1 FROM dual".to_owned(),
        params: BindArgs::Positional(Vec::new()),
        batch_size: 1024,
        lowercase_column_names: true,
        force_shm: None,
    }));
    assert!(command_may_open_txn(&WorkerCommand::PipelineBatch {
        ops: Vec::new(),
        continue_on_error: false,
    }));
}

#[test]
fn reset_with_timeout_rolls_back_after_async_begin() {
    let worker = Arc::new(spawn_unconnected_worker());
    assert!(!worker.has_worker_thread());
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("tokio runtime");

    rt.block_on(async {
        worker
            .dispatch_async_raw(WorkerCommand::Begin)
            .await
            .expect("async begin succeeds");
    });
    assert!(worker.has_worker_thread());
    assert!(worker.is_in_transaction());

    worker
        .reset_with_timeout(Duration::from_secs(2))
        .expect("reset rolls back after async begin");
    assert_eq!(worker.reset_rollbacks(), 1);
    assert!(!worker.is_in_transaction());

    worker.close_sync().expect("close worker");
}

#[test]
fn reset_with_timeout_rolls_back_behind_queued_async_command() {
    use std::future::Future;
    use std::task::{Context, Poll, Waker};

    let worker = Arc::new(spawn_unconnected_worker());
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("tokio runtime");

    rt.block_on(async {
        let mut begin_fut = Box::pin(worker.dispatch_async_raw(WorkerCommand::Begin));
        let mut cx = Context::from_waker(Waker::noop());
        let initial_poll = begin_fut.as_mut().poll(&mut cx);

        let worker_for_reset = Arc::clone(&worker);
        tokio::task::spawn_blocking(move || {
            worker_for_reset.reset_with_timeout(Duration::from_secs(2))
        })
        .await
        .expect("blocking reset task joined")
        .expect("reset drains behind queued async begin");

        assert_eq!(worker.reset_rollbacks(), 1);
        assert!(!worker.is_in_transaction());

        if matches!(initial_poll, Poll::Pending) {
            begin_fut.await.expect("queued async begin completed");
        }
    });

    worker.close_sync().expect("close worker");
}

#[test]
fn close_command_disarms_break_handle_and_ignores_stale_cancel() {
    let worker = spawn_unconnected_worker();
    worker.break_handle.begin_operation();
    worker.break_handle.break_execution();
    assert!(worker.break_handle.is_cancelled());

    worker
        .dispatch_sync(WorkerCommand::Close)
        .expect("close succeeds even when cancelled bit was set");
    assert!(worker.is_closed());
    assert!(!worker.break_handle.is_cancelled());
    assert!(!worker.break_handle.is_in_flight());

    worker
        .dispatch_sync(WorkerCommand::Close)
        .expect("second close is idempotent");
    assert!(!worker.break_handle.is_cancelled());
    assert!(!worker.break_handle.is_in_flight());
}

#[test]
fn stale_cancel_flag_does_not_poison_reset_or_subsequent_commands() {
    let worker = spawn_unconnected_worker();
    worker
        .dispatch_sync(WorkerCommand::Begin)
        .expect("begin marks worker in transaction");
    assert!(worker.is_in_transaction());

    worker.break_handle.begin_operation();
    worker.break_handle.break_execution();
    assert!(worker.break_handle.is_cancelled());
    worker.break_handle.end_operation();
    assert!(!worker.break_handle.is_cancelled());

    worker.break_handle.begin_operation();
    worker.break_handle.break_execution();
    let cancelled_res = lock_state(&worker.session).handle_command(WorkerCommand::Ping);
    assert!(matches!(
        cancelled_res,
        Err(OracleError::Server { code: 1013, .. })
    ));

    worker.break_handle.begin_operation();
    worker.break_handle.break_execution();
    worker
        .reset_with_timeout(Duration::from_secs(2))
        .expect("ResetIfDirty clears stale cancel bit and rolls back dirty session");
    assert_eq!(worker.reset_rollbacks(), 1);
    assert!(!worker.is_in_transaction());
    assert!(!worker.break_handle.is_cancelled());

    worker
        .dispatch_sync(WorkerCommand::Begin)
        .expect("subsequent begin after cancel succeeds without ORA-01013");
    assert!(worker.is_in_transaction());
    worker
        .dispatch_sync(WorkerCommand::Commit)
        .expect("commit clears transaction");
    worker.close_sync().expect("close worker");
}

#[test]
fn out_bind_spec_named_preserves_insertion_order_and_omitted_columns() {
    let spec = OutBindSpec::Named(vec![
        (":second".to_owned(), "NUMBER".to_owned()),
        ("FIRST".to_owned(), "VARCHAR2".to_owned()),
        ("omitted".to_owned(), "NUMBER".to_owned()),
    ]);

    let payload = build_out_binds_payload(
        &spec,
        vec!["first".to_owned(), "SECOND".to_owned()],
        vec![
            OracleCellValue::Str("Ada".to_owned()),
            OracleCellValue::Int(42),
        ],
    );
    match payload {
        OutBindsPayload::Named(pairs) => {
            assert_eq!(pairs.len(), 3);
            assert_eq!(pairs[0].0, "second");
            assert!(matches!(pairs[0].1, OracleCellValue::Int(42)));
            assert_eq!(pairs[1].0, "FIRST");
            assert!(matches!(pairs[1].1, OracleCellValue::Str(ref s) if s == "Ada"));
            assert_eq!(pairs[2].0, "omitted");
            assert!(matches!(pairs[2].1, OracleCellValue::Null));
        }
        other => panic!("expected Named payload, got {other:?}"),
    }

    let empty_meta = build_out_binds_payload(&spec, Vec::new(), Vec::new());
    match empty_meta {
        OutBindsPayload::Named(pairs) => {
            let keys: Vec<&str> = pairs.iter().map(|(k, _)| k.as_str()).collect();
            assert_eq!(keys, vec!["second", "FIRST", "omitted"]);
            assert!(
                pairs
                    .iter()
                    .all(|(_, v)| matches!(v, OracleCellValue::Null))
            );
        }
        other => {
            panic!("expected Named payload when metadata omits all columns, got {other:?}")
        }
    }
}

#[test]
fn sessionless_begin_resume_suspend_and_priority_state_transitions() {
    let worker = spawn_unconnected_worker();

    let generated_reply = worker
        .dispatch_sync(WorkerCommand::BeginSessionless {
            txid: None,
            timeout: 60,
            defer_round_trip: true,
        })
        .expect("deferred begin with generated txid succeeds");
    let generated_txid = match generated_reply {
        WorkerReply::Bytes(b) => b,
        _ => panic!("expected Bytes reply"),
    };
    assert_eq!(generated_txid.len(), 16);
    assert!(worker.is_in_transaction());
    {
        let session = lock_state(&worker.session);
        assert_eq!(
            session.pending_sessionless,
            Some(PendingSessionless::Begin {
                txid: generated_txid,
                timeout: 60,
            })
        );
        assert!(session.may_have_open_txn);
    }

    worker
        .dispatch_sync(WorkerCommand::SuspendSessionless)
        .expect("suspend clears deferred sessionless transaction");
    assert!(!worker.is_in_transaction());
    {
        let session = lock_state(&worker.session);
        assert_eq!(session.pending_sessionless, None);
        assert!(!session.may_have_open_txn);
    }
    worker
        .reset_with_timeout(Duration::from_secs(2))
        .expect("reset after suspend does not roll back");
    assert_eq!(worker.reset_rollbacks(), 0);

    let closed_listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind port");
    let closed_port = closed_listener.local_addr().expect("local addr").port();
    drop(closed_listener);
    let closed_cfg = OracleClientConfig::validate(RawOracleOptions {
        host: "127.0.0.1".to_owned(),
        port: i32::from(closed_port),
        connect_timeout: 0.5,
        ..Default::default()
    })
    .expect("valid closed-port oracle config");
    let resume_worker = OracleWorkerHandle::spawn(closed_cfg).expect("zero-I/O worker spawn");

    let custom_txid = b"custom-sessionless-tx-1".to_vec();
    let resumed_reply = resume_worker
        .dispatch_sync(WorkerCommand::ResumeSessionless {
            txid: custom_txid.clone(),
            timeout: 0,
            defer_round_trip: true,
        })
        .expect("deferred resume with timeout=0 succeeds");
    match resumed_reply {
        WorkerReply::Bytes(b) => assert_eq!(b, custom_txid),
        _ => panic!("expected Bytes reply"),
    }
    assert!(resume_worker.is_in_transaction());
    {
        let session = lock_state(&resume_worker.session);
        assert_eq!(
            session.pending_sessionless,
            Some(PendingSessionless::Resume {
                txid: custom_txid,
                timeout: 0,
            })
        );
    }
    let commit_res = resume_worker.dispatch_sync(WorkerCommand::Commit);
    assert!(
        commit_res.is_err(),
        "commit with deferred resume must attempt server attach instead of no-op"
    );
    let rollback_res = resume_worker.dispatch_sync(WorkerCommand::Rollback);
    assert!(
        rollback_res.is_err(),
        "rollback with deferred resume must attempt server attach instead of no-op"
    );
    resume_worker
        .dispatch_sync(WorkerCommand::SuspendSessionless)
        .expect("suspend clears deferred resume when unconnected");
    assert!(!resume_worker.is_in_transaction());
    {
        let session = lock_state(&resume_worker.session);
        assert_eq!(session.pending_sessionless, None);
    }
    resume_worker.close_sync().expect("close resume worker");

    let begin_worker = spawn_unconnected_worker();
    begin_worker
        .dispatch_sync(WorkerCommand::BeginSessionless {
            txid: Some(b"tx-start-noop".to_vec()),
            timeout: 60,
            defer_round_trip: true,
        })
        .expect("deferred begin succeeds");
    begin_worker
        .dispatch_sync(WorkerCommand::Commit)
        .expect("commit with deferred begin remains a local no-op when unconnected");
    assert!(!begin_worker.is_in_transaction());
    begin_worker.close_sync().expect("close begin worker");

    worker
        .dispatch_sync(WorkerCommand::SetTransactionPriority(" medium ".to_owned()))
        .expect("priority staged when unconnected");
    {
        let session = lock_state(&worker.session);
        assert_eq!(session.pending_txn_priority.as_deref(), Some("MEDIUM"));
    }
    worker
        .reset_with_timeout(Duration::from_secs(2))
        .expect("ResetIfDirty clears staged transaction priority");
    {
        let session = lock_state(&worker.session);
        assert_eq!(session.pending_txn_priority, None);
        assert_eq!(session.applied_txn_priority, None);
    }

    for bad_txid in [Vec::new(), vec![b'x'; 65]] {
        let begin_res = worker.dispatch_sync(WorkerCommand::BeginSessionless {
            txid: Some(bad_txid.clone()),
            timeout: 10,
            defer_round_trip: true,
        });
        assert!(matches!(begin_res, Err(OracleError::Config(_))));

        let resume_res = worker.dispatch_sync(WorkerCommand::ResumeSessionless {
            txid: bad_txid,
            timeout: 10,
            defer_round_trip: true,
        });
        assert!(matches!(resume_res, Err(OracleError::Config(_))));
    }

    let zero_timeout_res = worker.dispatch_sync(WorkerCommand::BeginSessionless {
        txid: Some(b"tx-valid".to_vec()),
        timeout: 0,
        defer_round_trip: true,
    });
    assert!(matches!(zero_timeout_res, Err(OracleError::Config(_))));

    let bad_prio_res =
        worker.dispatch_sync(WorkerCommand::SetTransactionPriority("URGENT".to_owned()));
    assert!(matches!(bad_prio_res, Err(OracleError::Config(_))));

    worker.close_sync().expect("close worker");
}

#[test]
fn reset_with_timeout_fires_break_handle_before_closing_on_timeout() {
    use std::sync::Condvar;

    let worker = Arc::new(spawn_unconnected_worker());
    let gate = Arc::new((Mutex::new(false), Condvar::new()));
    let cb_fired = Arc::new(AtomicBool::new(false));

    let gate_cb = Arc::clone(&gate);
    let fired_cb = Arc::clone(&cb_fired);
    worker.break_handle.set_callback(Some(Arc::new(move || {
        fired_cb.store(true, Ordering::SeqCst);
        let (lock, cvar) = &*gate_cb;
        let mut released = lock_state(lock);
        *released = true;
        cvar.notify_all();
    })));

    let session_lock_ready = Arc::new((Mutex::new(false), Condvar::new()));
    let worker_holder = Arc::clone(&worker);
    let ready_holder = Arc::clone(&session_lock_ready);
    let gate_holder = Arc::clone(&gate);
    let holder = thread::spawn(move || {
        let _session_guard = lock_state(&worker_holder.session);
        {
            let (lock, cvar) = &*ready_holder;
            let mut ready = lock_state(lock);
            *ready = true;
            cvar.notify_all();
        }
        let (lock, cvar) = &*gate_holder;
        let mut released = lock_state(lock);
        while !*released {
            let (next, res) = cvar
                .wait_timeout(released, Duration::from_secs(2))
                .unwrap_or_else(|e| e.into_inner());
            released = next;
            if res.timed_out() {
                break;
            }
        }
    });

    {
        let (lock, cvar) = &*session_lock_ready;
        let mut ready = lock_state(lock);
        while !*ready {
            ready = cvar.wait(ready).unwrap_or_else(|e| e.into_inner());
        }
    }

    let err = worker
        .reset_with_timeout(Duration::from_millis(20))
        .expect_err("reset must time out while session mutex is held");
    assert!(matches!(err, OracleError::Transport { .. }));
    assert!(
        cb_fired.load(Ordering::SeqCst),
        "close_sync must see break_handle armed on timeout and invoke callback"
    );
    assert!(worker.is_closed());
    assert!(!worker.break_handle.is_in_flight());
    holder.join().expect("holder thread joined");
}

#[test]
fn stage_and_clear_session_attrs_stages_empty_string_resets() {
    let worker = spawn_unconnected_worker();
    worker.stage_session_attrs(
        Some("tenant-42".to_owned()),
        Some("apex-app".to_owned()),
        Some("page-1".to_owned()),
        Some("ecid-99".to_owned()),
    );
    let staged = worker.pending_session_attrs().expect("staged attrs");
    assert_eq!(staged.client_identifier.as_deref(), Some("tenant-42"));
    assert_eq!(staged.module.as_deref(), Some("apex-app"));
    assert_eq!(staged.action.as_deref(), Some("page-1"));
    assert_eq!(staged.ecid.as_deref(), Some("ecid-99"));

    worker.stage_session_attrs(
        Some(String::new()),
        Some(String::new()),
        Some(String::new()),
        Some(String::new()),
    );
    let cleared = worker
        .pending_session_attrs()
        .expect("empty-string clears must remain staged for flush");
    assert_eq!(cleared.client_identifier.as_deref(), Some(""));
    assert_eq!(cleared.module.as_deref(), Some(""));
    assert_eq!(cleared.action.as_deref(), Some(""));
    assert_eq!(cleared.ecid.as_deref(), Some(""));

    worker.stage_session_attrs(Some("tenant-77".to_owned()), None, None, None);
    let partial = worker
        .pending_session_attrs()
        .expect("partial update must preserve previously staged empty clears");
    assert_eq!(partial.client_identifier.as_deref(), Some("tenant-77"));
    assert_eq!(partial.module.as_deref(), Some(""));
    assert_eq!(partial.action.as_deref(), Some(""));
    assert_eq!(partial.ecid.as_deref(), Some(""));

    worker.stage_session_attrs(
        Some(String::new()),
        Some(String::new()),
        Some(String::new()),
        Some(String::new()),
    );
    let cleared_all = worker
        .pending_session_attrs()
        .expect("stage_session_attrs with empty strings must stage explicit resets");
    assert_eq!(cleared_all.client_identifier.as_deref(), Some(""));
    assert_eq!(cleared_all.module.as_deref(), Some(""));
    assert_eq!(cleared_all.action.as_deref(), Some(""));
    assert_eq!(cleared_all.ecid.as_deref(), Some(""));

    worker.close_sync().expect("close worker");
}

#[test]
fn ecid_dirty_tracking_untagged_pool_reset_and_new_purity_reset() {
    let worker = spawn_unconnected_worker();
    worker.reset_untagged_session_attrs();
    assert!(
        worker.pending_session_attrs().is_none(),
        "clean worker must skip staging resets on untagged pool return"
    );

    worker.stage_session_attrs(None, None, None, Some("ecid-req-1".to_owned()));
    worker.reset_untagged_session_attrs();
    let reset_from_pending = worker
        .pending_session_attrs()
        .expect("dirty staged ecid must stage empty-string clear on untagged pool return");
    assert_eq!(reset_from_pending.ecid.as_deref(), Some(""));
    assert_eq!(reset_from_pending.client_identifier, None);

    {
        let active = lock_state(&worker.session).active_session_attrs.clone();
        let mut guard = lock_state(&active);
        guard.ecid = Some("ecid-active-2".to_owned());
        guard.module = Some("mod-active".to_owned());
    }
    *lock_state(&lock_state(&worker.session).pending_session_attrs) = None;
    worker.reset_for_new_purity();
    assert_eq!(worker.active_session_attrs().ecid, None);
    let new_purity_pending = worker
        .pending_session_attrs()
        .expect("reset_for_new_purity must stage empty clears for previously active attrs");
    assert_eq!(new_purity_pending.ecid.as_deref(), Some(""));
    assert_eq!(new_purity_pending.module.as_deref(), Some(""));
    assert_eq!(new_purity_pending.client_identifier, None);
    worker.close_sync().expect("close worker");

    let cfg_with_default = OracleClientConfig::validate(RawOracleOptions {
        host: "localhost".to_owned(),
        ecid: Some("pool-default-ecid".to_owned()),
        ..Default::default()
    })
    .expect("valid cfg with default ecid");
    let worker_default = OracleWorkerHandle::spawn(cfg_with_default).expect("spawn worker");
    {
        let active_arc = lock_state(&worker_default.session)
            .active_session_attrs
            .clone();
        let pending_arc = lock_state(&worker_default.session)
            .pending_session_attrs
            .clone();
        lock_state(&active_arc).ecid = Some("pool-default-ecid".to_owned());
        *lock_state(&pending_arc) = None;
    }
    worker_default.reset_untagged_session_attrs();
    assert!(
        worker_default.pending_session_attrs().is_none(),
        "matching pool default ecid must skip staging reset"
    );

    worker_default.stage_session_attrs(None, None, None, Some("request-override-ecid".to_owned()));
    worker_default.reset_untagged_session_attrs();
    let restored = worker_default
        .pending_session_attrs()
        .expect("overridden ecid must stage restoration to pool default");
    assert_eq!(restored.ecid.as_deref(), Some("pool-default-ecid"));
    worker_default.close_sync().expect("close default worker");
}

#[test]
fn describe_rejects_ddl_dml_plsql_locally_without_socket_io_and_column_char_length_defaults() {
    let closed_listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind port");
    let closed_port = closed_listener.local_addr().expect("local addr").port();
    drop(closed_listener);
    let cfg = OracleClientConfig::validate(RawOracleOptions {
        host: "127.0.0.1".to_owned(),
        port: i32::from(closed_port),
        connect_timeout: 0.5,
        ..Default::default()
    })
    .expect("valid closed-port config");
    let worker = OracleWorkerHandle::spawn(cfg).expect("zero-I/O worker spawn");

    for forbidden in [
        "DROP TABLE users",
        "CREATE TABLE t (id NUMBER)",
        "ALTER SESSION SET TIME_ZONE = '+00:00'",
        "INSERT INTO t VALUES (1)",
        "BEGIN NULL; END;",
        "/* hint */ -- comment\nTRUNCATE TABLE t",
    ] {
        let err = worker
            .describe_sync(forbidden, true)
            .expect_err("non-query SQL must be rejected locally before dialing");
        assert!(
            matches!(err, OracleError::Interface(_)),
            "expected Interface error for {forbidden:?}, got {err:?}"
        );
        assert!(
            !worker.may_have_open_txn(),
            "describe must never mark may_have_open_txn"
        );
    }

    let default_col = OracleColumn::new(
        "id".to_owned(),
        "NUMBER".to_owned(),
        2,
        Some(22),
        Some(10),
        Some(0),
        false,
    );
    assert_eq!(default_col.char_length, None);

    let char_col = OracleColumn::new(
        "name".to_owned(),
        "VARCHAR2".to_owned(),
        1,
        Some(40),
        None,
        None,
        true,
    )
    .with_char_length(Some(40));
    assert_eq!(char_col.char_length, Some(40));

    worker.close_sync().expect("close worker");
}

#[tokio::test]
async fn describe_async_rejects_ddl_locally_without_socket_io() {
    let closed_listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind port");
    let closed_port = closed_listener.local_addr().expect("local addr").port();
    drop(closed_listener);
    let cfg = OracleClientConfig::validate(RawOracleOptions {
        host: "127.0.0.1".to_owned(),
        port: i32::from(closed_port),
        connect_timeout: 0.5,
        ..Default::default()
    })
    .expect("valid closed-port config");
    let worker = OracleWorkerHandle::spawn(cfg).expect("zero-I/O worker spawn");

    let err = worker
        .describe_async("DROP TABLE users", true)
        .await
        .expect_err("describe_async must reject DDL locally before dialing");
    assert!(
        matches!(err, OracleError::Interface(_)),
        "expected Interface error, got {err:?}"
    );
    assert!(
        !worker.may_have_open_txn(),
        "describe_async must never mark may_have_open_txn"
    );
    worker
        .dispatch_async_raw(WorkerCommand::Close)
        .await
        .expect("close worker");
}
