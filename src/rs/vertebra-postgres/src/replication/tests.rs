use super::py_bridge::{
    ReplicationInFlightGuard, ReplicationNextControl, resolve_replication_py_types,
};
use crate::async_client::POSTGRES_COMPLETION_DRAINER_ATTR;
use crate::errors::postgres_error_to_py;
use crate::result::PgValue;
use pyo3::prelude::*;
use std::ffi::CString;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};
use vertebra_db::py_async::spawn_rust_db_task_with_attr_and_future;

use bytes::Bytes;
use pyo3::types::{PyCFunction, PyDict, PyList, PyTuple};

use super::*;

fn sample_relation() -> Arc<PgOutputRelationSchema> {
    Arc::new(PgOutputRelationSchema {
        relation_oid: 16384,
        namespace: "public".to_string(),
        name: "events".to_string(),
        replica_identity: b'f',
        columns: Arc::from(vec![
            PgOutputColumn {
                is_key: true,
                name: "id".to_string(),
                type_oid: 23,
                type_modifier: -1,
            },
            PgOutputColumn {
                is_key: false,
                name: "payload".to_string(),
                type_oid: 17,
                type_modifier: -1,
            },
            PgOutputColumn {
                is_key: false,
                name: "note".to_string(),
                type_oid: 25,
                type_modifier: -1,
            },
        ]),
    })
}

fn sample_dedup(ordinal: u64) -> ReplicationDedupKey {
    ReplicationDedupKey {
        system_identifier: "7399123456789".to_string(),
        slot: "vtb_slot".to_string(),
        begin_final_lsn: 0x1_0000_0040,
        transaction_ordinal: ordinal,
        stream_xid: None,
    }
}

#[test]
fn lossless_stream_event_conversion_preserves_toast_bytes_and_schema() {
    Python::initialize();
    Python::attach(|py| {
        let rel = sample_relation();
        let toast_sentinel = resolve_replication_py_types(py)
            .unwrap()
            .pg_unchanged_toast
            .clone_ref(py);

        let events = [
            ReplicationStreamEvent::Control {
                identity: VerifiedReplicationIdentity {
                    system_identifier: "7399123456789".to_string(),
                    timeline: 1,
                    database: "appdb".to_string(),
                    slot: "vtb_slot".to_string(),
                    publication_fingerprint: "abcd1234".to_string(),
                    confirmed_flush_lsn: 0x100,
                    restart_lsn: 0x80,
                },
                acknowledged_lsn: 0x100,
                generation: 1,
            },
            ReplicationStreamEvent::Record {
                generation: 1,
                record: ReplicationRecord::Begin {
                    dedup: sample_dedup(0),
                    xid: 42,
                    begin_final_lsn: 0x1_0000_0040,
                    commit_time_pg_us: 123_456,
                },
            },
            ReplicationStreamEvent::Record {
                generation: 1,
                record: ReplicationRecord::Insert {
                    dedup: sample_dedup(1),
                    xid: 42,
                    relation: Arc::clone(&rel),
                    new_tuple: vec![
                        PgOutputTupleValue::Value(PgValue::Int4(7)),
                        PgOutputTupleValue::Value(PgValue::Bytes(b"\x00\xffraw".to_vec())),
                        PgOutputTupleValue::Null,
                    ],
                },
            },
            ReplicationStreamEvent::Record {
                generation: 1,
                record: ReplicationRecord::Update {
                    dedup: sample_dedup(2),
                    xid: 42,
                    relation: Arc::clone(&rel),
                    old_kind: Some(OldTupleKind::Key),
                    old_tuple: Some(vec![
                        PgOutputTupleValue::Value(PgValue::Int4(7)),
                        PgOutputTupleValue::UnchangedToast,
                        PgOutputTupleValue::Null,
                    ]),
                    new_tuple: vec![
                        PgOutputTupleValue::Value(PgValue::Int4(7)),
                        PgOutputTupleValue::UnchangedToast,
                        PgOutputTupleValue::Value(PgValue::Text("updated".to_string())),
                    ],
                },
            },
            ReplicationStreamEvent::Record {
                generation: 1,
                record: ReplicationRecord::Delete {
                    dedup: sample_dedup(3),
                    xid: 42,
                    relation: Arc::clone(&rel),
                    old_kind: OldTupleKind::Full,
                    old_tuple: vec![
                        PgOutputTupleValue::Value(PgValue::Int4(7)),
                        PgOutputTupleValue::Null,
                        PgOutputTupleValue::Value(PgValue::Text("bye".to_string())),
                    ],
                },
            },
            ReplicationStreamEvent::Record {
                generation: 1,
                record: ReplicationRecord::Truncate {
                    dedup: sample_dedup(4),
                    xid: 42,
                    relations: vec![Arc::clone(&rel)],
                    cascade: true,
                    restart_identity: false,
                },
            },
            ReplicationStreamEvent::Record {
                generation: 1,
                record: ReplicationRecord::Message {
                    dedup: Some(sample_dedup(5)),
                    xid: Some(42),
                    transactional: true,
                    message_lsn: 0x1_0000_0050,
                    prefix: "cdc".to_string(),
                    content: Bytes::from_static(b"\x01\x02\xfe\xff"),
                },
            },
            ReplicationStreamEvent::Record {
                generation: 1,
                record: ReplicationRecord::Commit {
                    dedup: sample_dedup(6),
                    xid: 42,
                    flags: 0,
                    commit_lsn: 0x1_0000_0060,
                    commit_end_lsn: 0x1_0000_0080,
                    commit_time_pg_us: 123_999,
                    origin_name: Some("origin_a".to_string()),
                    origin_lsn: Some(0x900),
                },
            },
        ];

        let py_records: Vec<Py<PyAny>> = events
            .iter()
            .map(|ev| replication_stream_event_to_python(py, ev).unwrap())
            .collect();

        let locals = PyDict::new(py);
        locals
            .set_item("records", PyList::new(py, py_records).unwrap())
            .unwrap();
        locals.set_item("toast_sentinel", toast_sentinel).unwrap();

        let script = CString::new(concat!(
            "kinds = [r.kind for r in records]\n",
            "assert kinds == ['control', 'begin', 'insert', 'update', 'delete', 'truncate', 'message', 'commit']\n",
            "assert records[0].payload['identity'].slot == 'vtb_slot'\n",
            "assert records[0].commit_end_lsn is None and records[0].generation == 1\n",
            "assert records[2].payload['new_tuple']['payload'] == b'\\x00\\xffraw'\n",
            "assert records[2].payload['relation']['columns'][1]['type_oid'] == 17\n",
            "assert records[3].payload['old_kind'] == 'key'\n",
            "assert records[3].payload['old_tuple']['payload'] is toast_sentinel\n",
            "assert records[3].payload['new_tuple']['payload'] is toast_sentinel\n",
            "assert records[4].payload['old_kind'] == 'full'\n",
            "assert records[5].payload['cascade'] is True\n",
            "assert records[6].payload['content'] == b'\\x01\\x02\\xfe\\xff'\n",
            "assert records[7].commit_end_lsn == 0x1_0000_0080\n",
            "assert records[7].payload['origin_name'] == 'origin_a'\n",
        ))
        .unwrap();
        py.run(&script, None, Some(&locals)).unwrap();
    });
}

#[test]
fn replication_next_control_retires_cancelled_future_before_next_claim() {
    Python::initialize();
    let released = Arc::new(AtomicBool::new(false));
    let released_bg = Arc::clone(&released);

    Python::attach(|py| {
        let ctl = ReplicationNextControl::new();
        let ctl_spawn = Arc::clone(&ctl);
        let spawn_cancelled =
            PyCFunction::new_closure(py, None, None, move |args: &Bound<'_, PyTuple>, _| {
                let (id, guard) = ctl_spawn.try_claim(args.py())?;
                let flag = Arc::clone(&released_bg);
                let aw = spawn_rust_db_task_with_attr_and_future(
                    args.py(),
                    async move {
                        tokio::time::sleep(Duration::from_secs(5)).await;
                        Ok::<(u64, ReplicationInFlightGuard), PostgresError>((id, guard))
                    },
                    move |py, _fut, (done_id, guard)| {
                        flag.store(true, Ordering::SeqCst);
                        drop(guard);
                        Ok(done_id.into_pyobject(py)?.into_any().unbind())
                    },
                    postgres_error_to_py,
                    POSTGRES_COMPLETION_DRAINER_ATTR,
                )?;
                ctl_spawn.attach_future(id, aw.future_handle(args.py()));
                Bound::new(args.py(), aw).map(Bound::unbind)
            })
            .unwrap();

        let ctl_check = Arc::clone(&ctl);
        let check_overlap =
            PyCFunction::new_closure(py, None, None, move |args: &Bound<'_, PyTuple>, _| {
                let _ = ctl_check.try_claim(args.py())?;
                PyResult::Ok(())
            })
            .unwrap();

        let globals = PyDict::new(py);
        globals.set_item("spawn_next", spawn_cancelled).unwrap();
        globals.set_item("check_overlap", check_overlap).unwrap();
        let script = CString::new(concat!(
            "import asyncio\n",
            "async def main():\n",
            "    aw = spawn_next()\n",
            "    overlap_failed = False\n",
            "    try:\n",
            "        check_overlap()\n",
            "    except Exception:\n",
            "        overlap_failed = True\n",
            "    assert overlap_failed\n",
            "    del aw\n",
            "    check_overlap()\n",
            "asyncio.run(main())\n",
        ))
        .unwrap();
        py.run(&script, Some(&globals), None).unwrap();

        py.detach(|| {
            let deadline = Instant::now() + Duration::from_secs(1);
            while !released.load(Ordering::SeqCst)
                && ctl
                    .state
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .in_flight
                    .contains(&1)
                && Instant::now() < deadline
            {
                std::thread::sleep(Duration::from_millis(5));
            }
        });
        assert!(
            ctl.state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .in_flight
                .is_empty()
        );
    });
}
