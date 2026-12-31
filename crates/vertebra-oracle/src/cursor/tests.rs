use pyo3::prelude::*;
use pyo3::types::PyTuple;

use super::{
    CursorState, cells_to_tuple, cursor_interface_err, cursor_programming_err, describe_columns,
    rows_to_tuples,
};
use crate::errors::OracleError;
use crate::types::OracleColumn;

fn make_row(py: Python<'_>, value: i64) -> Py<PyTuple> {
    PyTuple::new(py, [value]).expect("row tuple").unbind()
}

fn make_desc(py: Python<'_>) -> Py<PyTuple> {
    let cols = vec![OracleColumn::new(
        "ID".to_owned(),
        "NUMBER".to_owned(),
        2,
        None,
        None,
        None,
        true,
    )];
    describe_columns(py, &cols, true).expect("describe_columns")
}

#[test]
fn cursor_state_fresh_and_fetch_without_result_set() {
    Python::initialize();
    Python::attach(|py| {
        let mut state = CursorState::new();
        assert_eq!(state.rowcount, -1);
        assert_eq!(state.arraysize, 1);
        assert!(state.description.is_none());
        assert!(state.lastrowid.is_none());
        assert!(!state.executed);
        assert!(!state.closed);

        assert!(state.fetchone(py).expect("fetchone").is_none());
        assert!(
            state
                .fetchmany(py, None)
                .expect("fetchmany")
                .bind(py)
                .is_empty()
        );
        assert!(state.fetchall(py).expect("fetchall").bind(py).is_empty());

        state.store(None, Vec::new(), 3, None);
        assert_eq!(state.rowcount, 3);
        assert!(state.description.is_none());
        assert!(state.lastrowid.is_none());
        assert!(state.executed);
        assert!(state.fetchone(py).expect("fetchone after DML").is_none());
        assert!(
            state
                .fetchall(py)
                .expect("fetchall after DML")
                .bind(py)
                .is_empty()
        );
    });
}

#[test]
fn cursor_state_empty_result_set_and_fetch_pagination() {
    Python::initialize();
    Python::attach(|py| {
        let mut state = CursorState::new();
        let desc = make_desc(py);
        state.store(Some(desc.clone_ref(py)), Vec::new(), 0, None);
        assert!(state.description.is_some());
        assert!(
            state
                .fetchall(py)
                .expect("empty fetchall")
                .bind(py)
                .is_empty()
        );

        let rows: Vec<Py<PyTuple>> = (1..=5).map(|v| make_row(py, v)).collect();
        state.store(Some(desc.clone_ref(py)), rows, 5, None);
        state.set_arraysize(py, 2).expect("set_arraysize");
        assert_eq!(state.arraysize, 2);
        assert!(
            state
                .fetchmany(py, Some(0))
                .expect("fetchmany(0)")
                .bind(py)
                .is_empty()
        );

        let batch1 = state.fetchmany(py, None).expect("batch1");
        let batch2 = state.fetchmany(py, None).expect("batch2");
        let batch3 = state.fetchmany(py, None).expect("batch3");
        let batch4 = state.fetchmany(py, None).expect("batch4");
        assert_eq!(batch1.bind(py).len(), 2);
        assert_eq!(batch2.bind(py).len(), 2);
        assert_eq!(batch3.bind(py).len(), 1);
        assert!(batch4.bind(py).is_empty());

        let rows2: Vec<Py<PyTuple>> = (10..=14).map(|v| make_row(py, v)).collect();
        state.store(Some(desc), rows2, 5, None);
        let first = state
            .fetchone(py)
            .expect("fetchone")
            .expect("first row present");
        assert_eq!(
            first
                .bind(py)
                .get_item(0)
                .expect("item 0")
                .extract::<i64>()
                .expect("extract i64"),
            10
        );
        let rest = state.fetchall(py).expect("fetchall remainder");
        assert_eq!(rest.bind(py).len(), 4);
        assert!(
            state
                .fetchall(py)
                .expect("exhausted fetchall")
                .bind(py)
                .is_empty()
        );
    });
}

#[test]
fn cursor_state_close_clear_and_invalid_arraysize() {
    Python::initialize();
    Python::attach(|py| {
        let mut state = CursorState::new();
        let err = state
            .set_arraysize(py, 0)
            .expect_err("arraysize 0 must fail");
        assert_eq!(
            err.get_type(py)
                .name()
                .expect("type name")
                .to_str()
                .expect("str"),
            "ProgrammingError"
        );

        let desc = make_desc(py);
        state.store(Some(desc), vec![make_row(py, 1)], 1, None);
        state.clear_result();
        assert!(state.description.is_none());
        assert_eq!(state.rowcount, -1);
        assert!(state.lastrowid.is_none());
        assert!(state.rows.is_empty());

        state.close();
        state.close();
        let closed_err = state.fetchone(py).expect_err("closed fetchone must fail");
        assert_eq!(
            closed_err
                .get_type(py)
                .name()
                .expect("type name")
                .to_str()
                .expect("str"),
            "InterfaceError"
        );
    });
}

#[test]
fn describe_columns_respects_lowercase_flag_and_pep249_shape() {
    Python::initialize();
    Python::attach(|py| {
        let cols = vec![
            OracleColumn::new(
                "ID".to_owned(),
                "NUMBER".to_owned(),
                2,
                None,
                None,
                None,
                false,
            ),
            OracleColumn::new(
                "LABEL".to_owned(),
                "VARCHAR2".to_owned(),
                1,
                Some(64),
                None,
                None,
                true,
            ),
        ];

        let lower = describe_columns(py, &cols, true).expect("describe lowercase");
        let lower_bound = lower.bind(py);
        assert_eq!(lower_bound.len(), 2);
        let c0 = lower_bound
            .get_item(0)
            .expect("c0")
            .cast_into::<PyTuple>()
            .expect("tuple");
        assert_eq!(c0.len(), 7);
        assert_eq!(
            c0.get_item(0)
                .expect("name")
                .extract::<String>()
                .expect("str"),
            "id"
        );
        assert_eq!(
            c0.get_item(1)
                .expect("type_name")
                .extract::<String>()
                .expect("str"),
            "NUMBER"
        );
        for idx in 2..7 {
            assert!(c0.get_item(idx).expect("slot").is_none());
        }

        let upper = describe_columns(py, &cols, false).expect("describe uppercase");
        let upper_bound = upper.bind(py);
        assert_eq!(upper_bound.len(), 2);
        let u0 = upper_bound
            .get_item(0)
            .expect("u0")
            .cast_into::<PyTuple>()
            .expect("tuple");
        assert_eq!(u0.len(), 7);
        assert_eq!(
            u0.get_item(0)
                .expect("name")
                .extract::<String>()
                .expect("str"),
            "ID"
        );
        assert_eq!(
            u0.get_item(1)
                .expect("type_name")
                .extract::<String>()
                .expect("str"),
            "NUMBER"
        );
        for idx in 2..7 {
            assert!(u0.get_item(idx).expect("slot").is_none());
        }
    });
}

#[test]
fn tuple_builders_pack_converted_python_cells() {
    Python::initialize();
    Python::attach(|py| {
        let single = cells_to_tuple(
            py,
            vec![
                42_i64.into_pyobject(py).expect("i64").into_any().unbind(),
                "ok".into_pyobject(py).expect("str").into_any().unbind(),
            ],
        )
        .expect("cells_to_tuple");
        let sb = single.bind(py);
        assert_eq!(sb.len(), 2);
        assert_eq!(
            sb.get_item(0).expect("0").extract::<i64>().expect("i64"),
            42
        );
        assert_eq!(
            sb.get_item(1).expect("1").extract::<String>().expect("str"),
            "ok"
        );

        let rows = rows_to_tuples(
            py,
            vec![
                vec![1_i64.into_pyobject(py).expect("i64").into_any().unbind()],
                vec![2_i64.into_pyobject(py).expect("i64").into_any().unbind()],
            ],
            |_py, cell| Ok(cell),
        )
        .expect("rows_to_tuples");
        assert_eq!(rows.len(), 2);
        assert_eq!(
            rows[1]
                .bind(py)
                .get_item(0)
                .expect("0")
                .extract::<i64>()
                .expect("i64"),
            2
        );
    });
}

#[test]
fn cursor_state_error_helpers_and_ora_00001_attributes() {
    Python::initialize();
    Python::attach(|py| {
        let iface = cursor_interface_err(py, "x");
        assert_eq!(
            iface
                .get_type(py)
                .name()
                .expect("name")
                .to_str()
                .expect("str"),
            "InterfaceError"
        );
        assert_eq!(
            iface.value(py).str().expect("str").to_str().expect("str"),
            "x"
        );

        let prog = cursor_programming_err(py, "x");
        assert_eq!(
            prog.get_type(py)
                .name()
                .expect("name")
                .to_str()
                .expect("str"),
            "ProgrammingError"
        );
        assert_eq!(
            prog.value(py).str().expect("str").to_str().expect("str"),
            "x"
        );

        let dup = OracleError::Server {
            code: 1,
            message: "ORA-00001: unique constraint violated".to_owned(),
        }
        .to_py_err(py);
        let dup_val = dup.value(py);
        assert_eq!(
            dup_val
                .get_type()
                .name()
                .expect("name")
                .to_str()
                .expect("str"),
            "IntegrityError"
        );
        assert_eq!(
            dup_val
                .getattr("sqlstate")
                .expect("sqlstate")
                .extract::<Option<String>>()
                .expect("extract")
                .as_deref(),
            Some("23505")
        );
        assert_eq!(
            dup_val
                .getattr("vendor_code")
                .expect("vendor_code")
                .extract::<Option<i32>>()
                .expect("extract"),
            Some(1)
        );
    });
}

#[test]
fn cursor_bind_coercion_named_colon_strip_typed_param_and_errors() {
    use pyo3::types::PyDict;

    use super::{coerce_bind_args, coerce_bind_seq};
    use crate::client::BindArgs;
    use crate::types::{OracleCellValue, OracleValueOptions};

    Python::initialize();
    Python::attach(|py| {
        let opts = OracleValueOptions::default();

        let named = PyDict::new(py);
        named.set_item("a", 1_i64).expect("set a");
        named.set_item(":b", 2_i64).expect("set :b");
        let parsed = coerce_bind_args(py, Some(named.as_any()), opts).expect("named binds");
        match parsed {
            BindArgs::Named(pairs) => {
                assert_eq!(pairs.len(), 2);
                assert_eq!(pairs[0].0, "a");
                assert_eq!(pairs[1].0, "b");
                assert!(matches!(pairs[0].1, OracleCellValue::Int(1)));
                assert!(matches!(pairs[1].1, OracleCellValue::Int(2)));
            }
            BindArgs::Positional(_) => panic!("expected Named binds"),
        }

        let locals = PyDict::new(py);
        py.run(
            c"class TypedParameter:\n    def __init__(self, value):\n        self.value = value\ntp = TypedParameter(42)\n",
            None,
            Some(&locals),
        )
        .expect("define TypedParameter");
        let tp = locals.get_item("tp").expect("get").expect("tp");
        let seq = PyTuple::new(py, [tp]).expect("tuple");
        let unwrapped = coerce_bind_args(py, Some(seq.as_any()), opts).expect("unwrapped");
        match unwrapped {
            BindArgs::Positional(vals) => {
                assert_eq!(vals.len(), 1);
                assert!(matches!(vals[0], OracleCellValue::Int(42)));
            }
            BindArgs::Named(_) => panic!("expected Positional binds"),
        }

        let bad_str = pyo3::types::PyString::new(py, "not-a-seq");
        let str_err =
            coerce_bind_args(py, Some(bad_str.as_any()), opts).expect_err("str params must fail");
        assert_eq!(
            str_err
                .get_type(py)
                .name()
                .expect("name")
                .to_str()
                .expect("str"),
            "InterfaceError"
        );

        let bad_key = PyDict::new(py);
        bad_key.set_item(123_i64, "v").expect("set int key");
        let key_err =
            coerce_bind_args(py, Some(bad_key.as_any()), opts).expect_err("int dict key must fail");
        assert_eq!(
            key_err
                .get_type(py)
                .name()
                .expect("name")
                .to_str()
                .expect("str"),
            "InterfaceError"
        );

        let many = PyTuple::new(
            py,
            [
                PyTuple::new(py, [1_i64]).expect("r1"),
                PyTuple::new(py, [2_i64]).expect("r2"),
                PyTuple::new(py, [3_i64]).expect("r3"),
            ],
        )
        .expect("many");
        let coerced_many = coerce_bind_seq(py, many.as_any(), opts).expect("executemany binds");
        assert_eq!(coerced_many.len(), 3);
    });
}

#[test]
fn cursor_store_reply_matrix_select_decimal_uuid_ddl_dml_returning_plsql_and_session() {
    use super::{OutBindVars, build_execute_command, store_reply};
    use crate::client::{
        BindArgs, OutBindSpec, OutBindsPayload, WorkerCommand, WorkerQueryOutcome, WorkerReply,
        statement_facts,
    };
    use crate::types::{OracleCellValue, OracleValueOptions};

    Python::initialize();
    Python::attach(|py| {
        let opts = OracleValueOptions::default();
        let mut state = CursorState::new();

        let select_sql = "SELECT 1 AS a, 'x' AS b FROM dual";
        let facts = statement_facts(select_sql);
        assert!(matches!(
            build_execute_command(
                select_sql.to_owned(),
                BindArgs::Positional(Vec::new()),
                OutBindSpec::None,
                facts,
                opts,
                true,
            ),
            WorkerCommand::Query { .. }
        ));

        let outcome = WorkerQueryOutcome {
            columns: vec![
                OracleColumn::new(
                    "A".to_owned(),
                    "NUMBER".to_owned(),
                    2,
                    None,
                    None,
                    None,
                    true,
                ),
                OracleColumn::new(
                    "B".to_owned(),
                    "VARCHAR2".to_owned(),
                    1,
                    Some(1),
                    None,
                    None,
                    true,
                ),
            ],
            rows: vec![vec![
                OracleCellValue::Int(1),
                OracleCellValue::Str("x".to_owned()),
            ]],
            rowcount: 1,
            out_binds: OutBindsPayload::None,
            lastrowid: None,
            fetch_decimals: false,
        };
        store_reply(
            py,
            &mut state,
            WorkerReply::QueryOutcome(outcome),
            facts,
            opts,
            true,
            &OutBindSpec::None,
            &OutBindVars::None,
        )
        .expect("store select");
        assert!(!state.touches_session_context);
        assert!(state.out_binds.is_none());
        let desc = state.description.as_ref().expect("desc").bind(py);
        assert_eq!(
            desc.get_item(0)
                .expect("c0")
                .get_item(0)
                .expect("name")
                .extract::<String>()
                .expect("str"),
            "a"
        );
        let rows = state.fetchall(py).expect("fetchall");
        let rows_list = rows.bind(py);
        assert_eq!(rows_list.len(), 1);
        assert_eq!(
            rows_list
                .get_item(0)
                .expect("row 0")
                .get_item(0)
                .expect("0")
                .extract::<i64>()
                .expect("int"),
            1
        );

        let dec_opts = OracleValueOptions {
            fetch_decimals: true,
            ..OracleValueOptions::default()
        };
        let dec_outcome = WorkerQueryOutcome {
            columns: vec![OracleColumn::new(
                "V".to_owned(),
                "NUMBER".to_owned(),
                2,
                None,
                None,
                None,
                true,
            )],
            rows: vec![vec![OracleCellValue::Int(5)]],
            rowcount: 1,
            out_binds: OutBindsPayload::None,
            lastrowid: None,
            fetch_decimals: true,
        };
        store_reply(
            py,
            &mut state,
            WorkerReply::QueryOutcome(dec_outcome),
            statement_facts("SELECT 5 FROM dual"),
            dec_opts,
            false,
            &OutBindSpec::None,
            &OutBindVars::None,
        )
        .expect("store decimal");
        let upper_desc = state.description.as_ref().expect("desc").bind(py);
        assert_eq!(
            upper_desc
                .get_item(0)
                .expect("c0")
                .get_item(0)
                .expect("name")
                .extract::<String>()
                .expect("str"),
            "V"
        );
        let dec_row = state.fetchone(py).expect("fetchone").expect("row");
        let dec_cell = dec_row.bind(py).get_item(0).expect("cell");
        assert_eq!(
            dec_cell
                .get_type()
                .name()
                .expect("name")
                .to_str()
                .expect("str"),
            "Decimal"
        );
        assert_eq!(dec_cell.str().expect("str").to_str().expect("str"), "5");

        let uuid_bytes: Vec<u8> = (0u8..16u8).collect();
        let uuid_outcome = WorkerQueryOutcome {
            columns: vec![OracleColumn::new(
                "ID".to_owned(),
                "RAW".to_owned(),
                23,
                Some(16),
                None,
                None,
                false,
            )],
            rows: vec![vec![OracleCellValue::Bytes(uuid_bytes.clone())]],
            rowcount: 1,
            out_binds: OutBindsPayload::None,
            lastrowid: None,
            fetch_decimals: false,
        };
        store_reply(
            py,
            &mut state,
            WorkerReply::QueryOutcome(uuid_outcome),
            statement_facts("SELECT id FROM t"),
            opts,
            true,
            &OutBindSpec::None,
            &OutBindVars::None,
        )
        .expect("store uuid");
        let uuid_row = state.fetchone(py).expect("fetchone").expect("row");
        let uuid_cell = uuid_row.bind(py).get_item(0).expect("cell");
        assert_eq!(
            uuid_cell
                .get_type()
                .name()
                .expect("name")
                .to_str()
                .expect("str"),
            "UUID"
        );
        assert_eq!(
            uuid_cell
                .getattr("bytes")
                .expect("bytes")
                .extract::<Vec<u8>>()
                .expect("vec"),
            uuid_bytes
        );

        let ddl_facts = statement_facts("CREATE TABLE t (id NUMBER)");
        assert!(matches!(
            build_execute_command(
                "CREATE TABLE t (id NUMBER)".to_owned(),
                BindArgs::Positional(Vec::new()),
                OutBindSpec::None,
                ddl_facts,
                opts,
                true,
            ),
            WorkerCommand::Execute { .. }
        ));
        store_reply(
            py,
            &mut state,
            WorkerReply::QueryOutcome(WorkerQueryOutcome {
                columns: Vec::new(),
                rows: Vec::new(),
                rowcount: 0,
                out_binds: OutBindsPayload::None,
                lastrowid: None,
                fetch_decimals: false,
            }),
            ddl_facts,
            opts,
            true,
            &OutBindSpec::None,
            &OutBindVars::None,
        )
        .expect("store ddl");
        assert!(state.description.is_none());
        assert_eq!(state.rowcount, 0);

        let returning_facts =
            statement_facts("INSERT INTO t (id) VALUES (1) RETURNING id INTO :out_id");
        store_reply(
            py,
            &mut state,
            WorkerReply::QueryOutcome(WorkerQueryOutcome {
                columns: vec![OracleColumn::new(
                    "ID".to_owned(),
                    "NUMBER".to_owned(),
                    2,
                    None,
                    None,
                    None,
                    false,
                )],
                rows: vec![vec![OracleCellValue::Int(1)]],
                rowcount: 1,
                out_binds: OutBindsPayload::None,
                lastrowid: None,
                fetch_decimals: false,
            }),
            returning_facts,
            opts,
            true,
            &OutBindSpec::None,
            &OutBindVars::None,
        )
        .expect("store dml returning");
        assert!(state.description.is_some());
        assert_eq!(state.rowcount, 1);

        let sess_facts = statement_facts("BEGIN DBMS_SESSION.SET_IDENTIFIER('u1'); END;");
        store_reply(
            py,
            &mut state,
            WorkerReply::RowCount(0),
            sess_facts,
            opts,
            true,
            &OutBindSpec::None,
            &OutBindVars::None,
        )
        .expect("store session block");
        assert!(state.description.is_none());
        assert!(state.touches_session_context);
    });
}

#[test]
fn cursor_out_binds_matrix_named_positional_returning_hints_and_case_insensitive() {
    use pyo3::types::PyDict;

    use super::{
        OracleOutBindVar, build_execute_command, coerce_bind_seq, prepare_bind_args_and_out_binds,
        store_reply,
    };
    use crate::client::{
        BindArgs, OutBindSpec, OutBindsPayload, WorkerCommand, WorkerQueryOutcome, WorkerReply,
        statement_facts,
    };
    use crate::types::{OracleCellValue, OracleValueOptions};

    Python::initialize();
    Python::attach(|py| {
        let opts = OracleValueOptions::default();

        let var_num = Py::new(
            py,
            OracleOutBindVar::new(
                py,
                "NUMBER".into_pyobject(py).expect("str").into_any().unbind(),
                0,
                1,
                None,
            )
            .expect("var"),
        )
        .expect("py var");
        let named_params = PyDict::new(py);
        named_params.set_item("a", 41_i64).expect("set a");
        named_params
            .set_item(":out", var_num.bind(py))
            .expect("set out");

        let (bind_args, out_spec, out_vars) =
            prepare_bind_args_and_out_binds(py, Some(named_params.as_any()), None, opts, false)
                .expect("prepare named");
        match bind_args {
            BindArgs::Named(ref pairs) => {
                assert_eq!(pairs.len(), 1);
                assert_eq!(pairs[0].0, "a");
            }
            BindArgs::Positional(_) => panic!("expected Named"),
        }
        match &out_spec {
            OutBindSpec::Named(hints) => {
                assert_eq!(hints, &vec![("out".to_owned(), "NUMBER".to_owned())]);
            }
            _ => panic!("expected Named OutBindSpec"),
        }

        let select_facts = statement_facts("SELECT 1 FROM dual");
        assert!(matches!(
            build_execute_command(
                "SELECT 1 FROM dual".to_owned(),
                bind_args,
                out_spec.clone(),
                select_facts,
                opts,
                true,
            ),
            WorkerCommand::Execute { .. }
        ));

        let mut state = CursorState::new();
        let plsql_facts = statement_facts("BEGIN :out := :a + 1; END;");
        store_reply(
            py,
            &mut state,
            WorkerReply::QueryOutcome(WorkerQueryOutcome {
                columns: Vec::new(),
                rows: Vec::new(),
                rowcount: 0,
                out_binds: OutBindsPayload::Named(vec![(
                    ":out".to_owned(),
                    OracleCellValue::Int(42),
                )]),
                lastrowid: None,
                fetch_decimals: false,
            }),
            plsql_facts,
            opts,
            true,
            &out_spec,
            &out_vars,
        )
        .expect("store named out_bind");
        assert_eq!(
            var_num
                .borrow(py)
                .getvalue(py, 0)
                .expect("getvalue")
                .extract::<i64>(py)
                .expect("i64"),
            42
        );
        let ob_dict = state
            .out_binds
            .as_ref()
            .expect("out_binds")
            .bind(py)
            .cast::<PyDict>()
            .expect("dict");
        assert_eq!(
            ob_dict
                .get_item("out")
                .expect("get")
                .expect("val")
                .extract::<i64>()
                .expect("i64"),
            42
        );
        let synth_rows = state.fetchall(py).expect("fetchall");
        let synth_list = synth_rows.bind(py);
        assert_eq!(synth_list.len(), 1);
        assert_eq!(
            synth_list
                .get_item(0)
                .expect("row 0")
                .get_item(0)
                .expect("0")
                .extract::<i64>()
                .expect("i64"),
            42
        );
        let synth_desc = state.description.as_ref().expect("desc").bind(py);
        assert_eq!(
            synth_desc
                .get_item(0)
                .expect("c0")
                .get_item(0)
                .expect("name")
                .extract::<String>()
                .expect("str"),
            "out"
        );

        let var_upper = Py::new(
            py,
            OracleOutBindVar::new(
                py,
                "STRING".into_pyobject(py).expect("str").into_any().unbind(),
                0,
                1,
                None,
            )
            .expect("var"),
        )
        .expect("py var");
        let case_params = PyDict::new(py);
        case_params
            .set_item("OUT", var_upper.bind(py))
            .expect("set OUT");
        let explicit_hints = PyDict::new(py);
        explicit_hints.set_item("out", "NUMBER").expect("set hint");
        let (_, case_spec, case_vars) = prepare_bind_args_and_out_binds(
            py,
            Some(case_params.as_any()),
            Some(explicit_hints.as_any()),
            opts,
            false,
        )
        .expect("prepare case");
        match &case_spec {
            OutBindSpec::Named(hints) => {
                assert_eq!(hints, &vec![("out".to_owned(), "NUMBER".to_owned())]);
            }
            _ => panic!("expected Named OutBindSpec"),
        }
        store_reply(
            py,
            &mut state,
            WorkerReply::QueryOutcome(WorkerQueryOutcome {
                columns: Vec::new(),
                rows: Vec::new(),
                rowcount: 1,
                out_binds: OutBindsPayload::Named(vec![(
                    "out".to_owned(),
                    OracleCellValue::DecimalStr("99".to_owned()),
                )]),
                lastrowid: None,
                fetch_decimals: false,
            }),
            statement_facts("INSERT INTO t (name) VALUES ('a') RETURNING id INTO :OUT"),
            opts,
            true,
            &case_spec,
            &case_vars,
        )
        .expect("store case-insensitive");
        assert_eq!(
            var_upper
                .borrow(py)
                .getvalue(py, 0)
                .expect("getvalue")
                .extract::<i64>(py)
                .expect("i64"),
            99
        );

        let var_pos = Py::new(
            py,
            OracleOutBindVar::new(
                py,
                "NUMBER".into_pyobject(py).expect("str").into_any().unbind(),
                0,
                1,
                None,
            )
            .expect("var"),
        )
        .expect("py var");
        let pos_params = PyTuple::new(
            py,
            [
                10_i64.into_pyobject(py).expect("i64").into_any(),
                var_pos.bind(py).clone().into_any(),
            ],
        )
        .expect("pos_params");
        let (pos_binds, pos_spec, pos_vars) =
            prepare_bind_args_and_out_binds(py, Some(pos_params.as_any()), None, opts, false)
                .expect("prepare pos");
        match pos_binds {
            BindArgs::Positional(vals) => assert_eq!(vals.len(), 1),
            BindArgs::Named(_) => panic!("expected Positional"),
        }
        store_reply(
            py,
            &mut state,
            WorkerReply::QueryOutcome(WorkerQueryOutcome {
                columns: Vec::new(),
                rows: Vec::new(),
                rowcount: 1,
                out_binds: OutBindsPayload::Positional(vec![OracleCellValue::Int(77)]),
                lastrowid: None,
                fetch_decimals: false,
            }),
            statement_facts("INSERT INTO t (v) VALUES (:1) RETURNING id INTO :2"),
            opts,
            true,
            &pos_spec,
            &pos_vars,
        )
        .expect("store pos");
        assert_eq!(
            var_pos
                .borrow(py)
                .getvalue(py, 0)
                .expect("getvalue")
                .extract::<i64>(py)
                .expect("i64"),
            77
        );
        let ob_tup = state
            .out_binds
            .as_ref()
            .expect("out_binds")
            .bind(py)
            .cast::<PyTuple>()
            .expect("tuple");
        assert_eq!(ob_tup.len(), 1);
        assert_eq!(
            ob_tup
                .get_item(0)
                .expect("0")
                .extract::<i64>()
                .expect("i64"),
            77
        );
        let pos_desc = state.description.as_ref().expect("desc").bind(py);
        assert_eq!(
            pos_desc
                .get_item(0)
                .expect("c0")
                .get_item(0)
                .expect("name")
                .extract::<String>()
                .expect("str"),
            "out_1"
        );

        let bad_many = PyTuple::new(py, [pos_params]).expect("bad_many");
        let err = coerce_bind_seq(py, bad_many.as_any(), opts)
            .expect_err("executemany must reject out-bind vars");
        assert_eq!(
            err.get_type(py)
                .name()
                .expect("name")
                .to_str()
                .expect("str"),
            "NotSupportedError"
        );

        let locals = PyDict::new(py);
        py.run(
            c"class DuckVar:\n    def __init__(self, tc):\n        self.type_code = tc\n        self.seen = None\n    def setvalue(self, pos, val):\n        self.seen = (pos, val)\ndv = DuckVar('BLOB')\n",
            None,
            Some(&locals),
        )
        .expect("define DuckVar");
        let dv = locals.get_item("dv").expect("get").expect("dv");
        let duck_params = PyDict::new(py);
        duck_params.set_item("b", &dv).expect("set b");
        let (_, duck_spec, duck_vars) =
            prepare_bind_args_and_out_binds(py, Some(duck_params.as_any()), None, opts, false)
                .expect("prepare duck");
        match &duck_spec {
            OutBindSpec::Named(hints) => {
                assert_eq!(hints, &vec![("b".to_owned(), "BLOB".to_owned())]);
            }
            _ => panic!("expected Named OutBindSpec"),
        }
        store_reply(
            py,
            &mut state,
            WorkerReply::QueryOutcome(WorkerQueryOutcome {
                columns: Vec::new(),
                rows: Vec::new(),
                rowcount: 0,
                out_binds: OutBindsPayload::Named(vec![(
                    "b".to_owned(),
                    OracleCellValue::Bytes(vec![1, 2, 3]),
                )]),
                lastrowid: None,
                fetch_decimals: false,
            }),
            statement_facts("BEGIN :b := HEXTORAW('010203'); END;"),
            opts,
            true,
            &duck_spec,
            &duck_vars,
        )
        .expect("store duck");
        let seen = dv.getattr("seen").expect("seen");
        assert_eq!(
            seen.get_item(0)
                .expect("pos")
                .extract::<usize>()
                .expect("usize"),
            0
        );
        assert_eq!(
            seen.get_item(1)
                .expect("val")
                .extract::<Vec<u8>>()
                .expect("bytes"),
            vec![1, 2, 3]
        );
    });
}

#[test]
fn cursor_bind_fast_path_exact_empty_subclass_and_out_bind() {
    use pyo3::types::{PyDict, PyList, PyTuple};

    use super::{OracleOutBindVar, OutBindVars, prepare_bind_args_and_out_binds};
    use crate::client::{BindArgs, OutBindSpec};
    use crate::types::{OracleCellValue, OracleValueOptions};

    Python::initialize();
    Python::attach(|py| {
        let opts = OracleValueOptions::default();

        let exact_tuple = PyTuple::new(
            py,
            [
                1_i64.into_pyobject(py).expect("i64").into_any(),
                "a".into_pyobject(py).expect("str").into_any(),
            ],
        )
        .expect("tuple");
        let exact_list = PyList::new(
            py,
            [
                1_i64.into_pyobject(py).expect("i64").into_any(),
                "a".into_pyobject(py).expect("str").into_any(),
            ],
        )
        .expect("list");
        let (tup_binds, tup_spec, tup_vars) =
            prepare_bind_args_and_out_binds(py, Some(exact_tuple.as_any()), None, opts, false)
                .expect("exact tuple");
        let (list_binds, list_spec, list_vars) =
            prepare_bind_args_and_out_binds(py, Some(exact_list.as_any()), None, opts, false)
                .expect("exact list");
        assert!(matches!(tup_spec, OutBindSpec::None));
        assert!(matches!(list_spec, OutBindSpec::None));
        assert!(matches!(tup_vars, OutBindVars::None));
        assert!(matches!(list_vars, OutBindVars::None));
        match (&tup_binds, &list_binds) {
            (BindArgs::Positional(tv), BindArgs::Positional(lv)) => {
                assert_eq!(tv.len(), 2);
                assert_eq!(lv.len(), 2);
                assert!(matches!(tv[0], OracleCellValue::Int(1)));
                assert!(matches!(lv[0], OracleCellValue::Int(1)));
                assert!(matches!(&tv[1], OracleCellValue::Str(s) if s == "a"));
                assert!(matches!(&lv[1], OracleCellValue::Str(s) if s == "a"));
            }
            _ => panic!("expected Positional for both exact tuple and list"),
        }

        let exact_dict = PyDict::new(py);
        exact_dict.set_item("a", 1_i64).expect("set a");
        exact_dict.set_item(":b", 2_i64).expect("set :b");
        let (dict_binds, _, _) =
            prepare_bind_args_and_out_binds(py, Some(exact_dict.as_any()), None, opts, false)
                .expect("exact dict");
        match dict_binds {
            BindArgs::Named(pairs) => {
                let keys: Vec<&str> = pairs.iter().map(|(k, _)| k.as_str()).collect();
                assert_eq!(keys, vec!["a", "b"]);
                assert!(matches!(pairs[0].1, OracleCellValue::Int(1)));
                assert!(matches!(pairs[1].1, OracleCellValue::Int(2)));
            }
            BindArgs::Positional(_) => panic!("expected Named for exact dict"),
        }

        let empty_tuple = PyTuple::empty(py);
        let empty_list = PyList::empty(py);
        let empty_dict = PyDict::new(py);
        for empty_param in [
            Some(empty_tuple.as_any()),
            Some(empty_list.as_any()),
            Some(empty_dict.as_any()),
            None,
        ] {
            let (binds, spec, vars) =
                prepare_bind_args_and_out_binds(py, empty_param, None, opts, false)
                    .expect("empty container");
            assert!(matches!(binds, BindArgs::Positional(ref v) if v.is_empty()));
            assert!(matches!(spec, OutBindSpec::None));
            assert!(matches!(vars, OutBindVars::None));
        }

        let locals = PyDict::new(py);
        py.run(
            c"from collections import OrderedDict, namedtuple\nfrom types import MappingProxyType\nPair = namedtuple('Pair', ['x', 'y'])\nnt = Pair(1, 'a')\nod = OrderedDict([('a', 1), (':b', 2)])\nmp = MappingProxyType({'a': 1, ':b': 2})\n",
            None,
            Some(&locals),
        )
        .expect("build subclasses");
        let nt = locals.get_item("nt").expect("get").expect("nt");
        let (nt_binds, _, _) =
            prepare_bind_args_and_out_binds(py, Some(&nt), None, opts, false).expect("namedtuple");
        assert!(matches!(nt_binds, BindArgs::Positional(ref v) if v.len() == 2));

        let od = locals.get_item("od").expect("get").expect("od");
        let (od_binds, _, _) =
            prepare_bind_args_and_out_binds(py, Some(&od), None, opts, false).expect("OrderedDict");
        match od_binds {
            BindArgs::Named(pairs) => {
                let keys: Vec<&str> = pairs.iter().map(|(k, _)| k.as_str()).collect();
                assert_eq!(keys, vec!["a", "b"]);
            }
            BindArgs::Positional(_) => panic!("expected Named for OrderedDict"),
        }

        let mp = locals.get_item("mp").expect("get").expect("mp");
        let (mp_binds, _, _) = prepare_bind_args_and_out_binds(py, Some(&mp), None, opts, false)
            .expect("MappingProxyType");
        match mp_binds {
            BindArgs::Named(pairs) => {
                let keys: Vec<&str> = pairs.iter().map(|(k, _)| k.as_str()).collect();
                assert_eq!(keys, vec!["a", "b"]);
            }
            BindArgs::Positional(_) => panic!("expected Named for MappingProxyType"),
        }

        let text = "abc".into_pyobject(py).expect("str");
        let err = prepare_bind_args_and_out_binds(py, Some(text.as_any()), None, opts, false)
            .err()
            .expect("str must fail");
        assert_eq!(
            err.get_type(py)
                .name()
                .expect("name")
                .to_str()
                .expect("str"),
            "InterfaceError"
        );
        assert_eq!(
            err.value(py).to_string(),
            "Oracle bind parameters must be a Sequence or Mapping, not str/bytes"
        );

        let out_var = Py::new(
            py,
            OracleOutBindVar::new(
                py,
                "NUMBER".into_pyobject(py).expect("str").into_any().unbind(),
                0,
                1,
                None,
            )
            .expect("var"),
        )
        .expect("py var");
        let out_tuple = PyTuple::new(py, [out_var.bind(py).clone().into_any()]).expect("tuple");
        let (out_binds, out_spec, out_vars) =
            prepare_bind_args_and_out_binds(py, Some(out_tuple.as_any()), None, opts, false)
                .expect("out-bind tuple");
        assert!(matches!(out_binds, BindArgs::Positional(ref v) if v.is_empty()));
        assert!(matches!(out_spec, OutBindSpec::Positional(ref h) if h == &["NUMBER"]));
        assert!(matches!(out_vars, OutBindVars::Positional(ref v) if v.len() == 1));
    });
}

#[test]
fn cursor_single_call_shapers_matrix_select_case_ddl_dml_out_binds_and_session() {
    use pyo3::types::{PyDict, PyList, PyTuple};

    use super::{
        BuiltReply, OracleOutBindVar, OutBindVars, build_reply, prepare_execute, reply_dicts,
        reply_dml, reply_first_value, reply_rows_and_names,
    };
    use crate::client::{
        OutBindSpec, OutBindsPayload, WorkerQueryOutcome, WorkerReply, statement_facts,
    };
    use crate::types::{OracleCellValue, OracleColumn, OracleValueOptions};

    Python::initialize();
    Python::attach(|py| {
        let opts = OracleValueOptions::default();

        let make_select_outcome = || WorkerQueryOutcome {
            columns: vec![
                OracleColumn::new(
                    "A".to_owned(),
                    "NUMBER".to_owned(),
                    2,
                    None,
                    None,
                    None,
                    false,
                ),
                OracleColumn::new(
                    "B".to_owned(),
                    "VARCHAR2".to_owned(),
                    1,
                    Some(10),
                    None,
                    None,
                    false,
                ),
            ],
            rows: vec![
                vec![
                    OracleCellValue::Int(1),
                    OracleCellValue::Str("x".to_owned()),
                ],
                vec![
                    OracleCellValue::Int(2),
                    OracleCellValue::Str("y".to_owned()),
                ],
            ],
            rowcount: 2,
            out_binds: OutBindsPayload::None,
            lastrowid: None,
            fetch_decimals: false,
        };
        let select_facts = statement_facts("SELECT a, b FROM t");

        let built_rows = build_reply(
            py,
            WorkerReply::QueryOutcome(make_select_outcome()),
            select_facts,
            opts,
            true,
            &OutBindSpec::None,
            &OutBindVars::None,
        )
        .expect("build select");
        let shaped_rows = reply_rows_and_names(py, built_rows).expect("rows_and_names");
        let pair = shaped_rows.bind(py).cast::<PyTuple>().expect("pair");
        let rows_list = pair
            .get_item(0)
            .expect("rows")
            .cast_into::<PyList>()
            .expect("list");
        let names_tup = pair
            .get_item(1)
            .expect("names")
            .cast_into::<PyTuple>()
            .expect("tuple");
        assert_eq!(rows_list.len(), 2);
        assert_eq!(
            rows_list
                .get_item(0)
                .expect("r0")
                .extract::<(i64, String)>()
                .expect("r0 tup"),
            (1, "x".to_owned())
        );
        assert_eq!(
            rows_list
                .get_item(1)
                .expect("r1")
                .extract::<(i64, String)>()
                .expect("r1 tup"),
            (2, "y".to_owned())
        );
        assert_eq!(
            names_tup.extract::<(String, String)>().expect("names"),
            ("a".to_owned(), "b".to_owned())
        );

        let built_dicts = build_reply(
            py,
            WorkerReply::QueryOutcome(make_select_outcome()),
            select_facts,
            opts,
            true,
            &OutBindSpec::None,
            &OutBindVars::None,
        )
        .expect("build dicts");
        let shaped_dicts = reply_dicts(py, built_dicts).expect("reply_dicts");
        let dicts_list = shaped_dicts.bind(py).cast::<PyList>().expect("list");
        assert_eq!(dicts_list.len(), 2);
        let d0 = dicts_list
            .get_item(0)
            .expect("d0")
            .cast_into::<PyDict>()
            .expect("dict");
        assert_eq!(
            d0.get_item("a")
                .expect("a")
                .expect("v")
                .extract::<i64>()
                .expect("i64"),
            1
        );
        assert_eq!(
            d0.get_item("b")
                .expect("b")
                .expect("v")
                .extract::<String>()
                .expect("str"),
            "x"
        );
        let d1 = dicts_list
            .get_item(1)
            .expect("d1")
            .cast_into::<PyDict>()
            .expect("dict");
        assert_eq!(
            d1.get_item("a")
                .expect("a")
                .expect("v")
                .extract::<i64>()
                .expect("i64"),
            2
        );
        assert_eq!(
            d1.get_item("b")
                .expect("b")
                .expect("v")
                .extract::<String>()
                .expect("str"),
            "y"
        );

        let dup_outcome = WorkerQueryOutcome {
            columns: vec![
                OracleColumn::new(
                    "A".to_owned(),
                    "NUMBER".to_owned(),
                    2,
                    None,
                    None,
                    None,
                    false,
                ),
                OracleColumn::new(
                    "A".to_owned(),
                    "NUMBER".to_owned(),
                    2,
                    None,
                    None,
                    None,
                    false,
                ),
            ],
            rows: vec![vec![OracleCellValue::Int(1), OracleCellValue::Int(9)]],
            rowcount: 1,
            out_binds: OutBindsPayload::None,
            lastrowid: None,
            fetch_decimals: false,
        };
        let built_dup = build_reply(
            py,
            WorkerReply::QueryOutcome(dup_outcome),
            select_facts,
            opts,
            true,
            &OutBindSpec::None,
            &OutBindVars::None,
        )
        .expect("build dup");
        let dup_dicts = reply_dicts(py, built_dup).expect("dup dicts");
        let dup_d0 = dup_dicts
            .bind(py)
            .cast::<PyList>()
            .expect("list")
            .get_item(0)
            .expect("d0")
            .cast_into::<PyDict>()
            .expect("dict");
        assert_eq!(
            dup_d0
                .get_item("a")
                .expect("a")
                .expect("v")
                .extract::<i64>()
                .expect("i64"),
            9
        );

        let built_val = build_reply(
            py,
            WorkerReply::QueryOutcome(make_select_outcome()),
            select_facts,
            opts,
            true,
            &OutBindSpec::None,
            &OutBindVars::None,
        )
        .expect("build val");
        let shaped_val = reply_first_value(py, built_val).expect("reply_first_value");
        assert_eq!(shaped_val.extract::<i64>(py).expect("i64"), 1);

        let empty_cell_built = BuiltReply {
            description: None,
            rows: vec![PyTuple::empty(py).unbind()],
            rowcount: 1,
            lastrowid: None,
            out_binds: None,
            touches_session_context: false,
        };
        let none_val = reply_first_value(py, empty_cell_built).expect("empty cell row");
        assert!(none_val.is_none(py));

        let built_upper = build_reply(
            py,
            WorkerReply::QueryOutcome(make_select_outcome()),
            select_facts,
            opts,
            false,
            &OutBindSpec::None,
            &OutBindVars::None,
        )
        .expect("build upper");
        let upper_pair = reply_rows_and_names(py, built_upper).expect("upper");
        let upper_names = upper_pair
            .bind(py)
            .cast::<PyTuple>()
            .expect("pair")
            .get_item(1)
            .expect("names")
            .extract::<(String, String)>()
            .expect("names");
        assert_eq!(upper_names, ("A".to_owned(), "B".to_owned()));

        let ddl_facts = statement_facts("CREATE TABLE t (id NUMBER)");
        let make_ddl = || {
            build_reply(
                py,
                WorkerReply::QueryOutcome(WorkerQueryOutcome {
                    columns: Vec::new(),
                    rows: Vec::new(),
                    rowcount: 0,
                    out_binds: OutBindsPayload::None,
                    lastrowid: None,
                    fetch_decimals: false,
                }),
                ddl_facts,
                opts,
                true,
                &OutBindSpec::None,
                &OutBindVars::None,
            )
            .expect("build ddl")
        };
        let ddl_rows = reply_rows_and_names(py, make_ddl()).expect("ddl rows");
        let ddl_pair = ddl_rows.bind(py).cast::<PyTuple>().expect("pair");
        assert_eq!(ddl_pair.get_item(0).expect("0").len().expect("len"), 0);
        assert_eq!(ddl_pair.get_item(1).expect("1").len().expect("len"), 0);

        let ddl_dicts = reply_dicts(py, make_ddl()).expect("ddl dicts");
        assert_eq!(ddl_dicts.bind(py).len().expect("len"), 0);

        let ddl_err = reply_first_value(py, make_ddl()).expect_err("ddl must raise NotFoundError");
        assert_eq!(
            ddl_err
                .get_type(py)
                .name()
                .expect("name")
                .to_str()
                .expect("str"),
            "NotFoundError"
        );
        assert_eq!(ddl_err.value(py).to_string(), "Query returned no rows");

        let ddl_dml = reply_dml(py, make_ddl()).expect("ddl dml");
        let ddl_dml_tup = ddl_dml.bind(py).cast::<PyTuple>().expect("tuple");
        assert_eq!(
            ddl_dml_tup
                .get_item(0)
                .expect("0")
                .extract::<i64>()
                .expect("i64"),
            0
        );
        assert!(ddl_dml_tup.get_item(1).expect("1").is_none());
        assert!(ddl_dml_tup.get_item(2).expect("2").is_none());
        assert!(
            !ddl_dml_tup
                .get_item(3)
                .expect("3")
                .extract::<bool>()
                .expect("bool")
        );

        let dml_built = build_reply(
            py,
            WorkerReply::RowCount(2),
            statement_facts("UPDATE t SET v = 1"),
            opts,
            true,
            &OutBindSpec::None,
            &OutBindVars::None,
        )
        .expect("build dml");
        let dml_res = reply_dml(py, dml_built).expect("reply_dml");
        let dml_tup = dml_res.bind(py).cast::<PyTuple>().expect("tuple");
        assert_eq!(
            dml_tup
                .get_item(0)
                .expect("0")
                .extract::<i64>()
                .expect("i64"),
            2
        );
        assert!(dml_tup.get_item(1).expect("1").is_none());
        assert!(dml_tup.get_item(2).expect("2").is_none());
        assert!(
            !dml_tup
                .get_item(3)
                .expect("3")
                .extract::<bool>()
                .expect("bool")
        );

        let var_out = Py::new(
            py,
            OracleOutBindVar::new(
                py,
                "NUMBER".into_pyobject(py).expect("str").into_any().unbind(),
                0,
                1,
                None,
            )
            .expect("var"),
        )
        .expect("py var");
        let out_params = PyDict::new(py);
        out_params
            .set_item("out", var_out.bind(py))
            .expect("set out");
        let prepared_out = prepare_execute(
            py,
            "BEGIN :out := 99; END;",
            Some(out_params.as_any()),
            None,
            opts,
            true,
        )
        .expect("prepare out");
        let out_built = build_reply(
            py,
            WorkerReply::QueryOutcome(WorkerQueryOutcome {
                columns: Vec::new(),
                rows: Vec::new(),
                rowcount: 0,
                out_binds: OutBindsPayload::Named(vec![(
                    "out".to_owned(),
                    OracleCellValue::Int(99),
                )]),
                lastrowid: None,
                fetch_decimals: false,
            }),
            prepared_out.facts,
            prepared_out.options,
            prepared_out.lowercase,
            &prepared_out.out_spec,
            &prepared_out.out_vars,
        )
        .expect("build out");
        let out_dml = reply_dml(py, out_built).expect("out dml");
        let out_dml_tup = out_dml.bind(py).cast::<PyTuple>().expect("tuple");
        let out_dict = out_dml_tup
            .get_item(2)
            .expect("2")
            .cast_into::<PyDict>()
            .expect("dict");
        assert_eq!(
            out_dict
                .get_item("out")
                .expect("out")
                .expect("v")
                .extract::<i64>()
                .expect("i64"),
            99
        );
        assert_eq!(
            var_out
                .borrow(py)
                .getvalue(py, 0)
                .expect("getvalue")
                .extract::<i64>(py)
                .expect("i64"),
            99
        );

        let sess_built = build_reply(
            py,
            WorkerReply::RowCount(0),
            statement_facts("BEGIN DBMS_SESSION.SET_IDENTIFIER(:v); END;"),
            opts,
            true,
            &OutBindSpec::None,
            &OutBindVars::None,
        )
        .expect("build session");
        let sess_dml = reply_dml(py, sess_built).expect("session dml");
        let sess_tup = sess_dml.bind(py).cast::<PyTuple>().expect("tuple");
        assert!(
            sess_tup
                .get_item(3)
                .expect("3")
                .extract::<bool>()
                .expect("bool")
        );
    });
}

#[test]
fn async_cursor_fetch_and_close_return_completed_ready_awaitable_and_raise_at_call() {
    use std::sync::{Arc, PoisonError};

    use pyo3::exceptions::PyStopIteration;

    use super::AsyncOracleCursor;
    use crate::client::OracleWorkerHandle;
    use crate::config::{OracleClientConfig, RawOracleOptions};
    use crate::types::OracleValueOptions;

    fn drive_ready(py: Python<'_>, aw: &Bound<'_, PyAny>) -> Py<PyAny> {
        assert_eq!(
            aw.get_type()
                .name()
                .expect("type name")
                .to_str()
                .expect("utf8"),
            "ReadyAwaitable"
        );
        let iter = aw.call_method0("__await__").expect("__await__");
        let next_fn = py
            .import("builtins")
            .expect("builtins")
            .getattr("next")
            .expect("next");
        let stop_err = next_fn
            .call1((iter,))
            .expect_err("first next must raise StopIteration without yielding");
        assert!(stop_err.is_instance_of::<PyStopIteration>(py));
        stop_err
            .value(py)
            .getattr("value")
            .expect("StopIteration.value")
            .unbind()
    }

    Python::initialize();
    let cfg = OracleClientConfig::validate(RawOracleOptions {
        host: "localhost".to_owned(),
        ..Default::default()
    })
    .expect("valid oracle config");
    let worker = Arc::new(OracleWorkerHandle::spawn(cfg).expect("zero-I/O worker spawn"));

    Python::attach(|py| {
        let cursor = AsyncOracleCursor::new(
            Arc::clone(&worker),
            OracleValueOptions::default(),
            true,
            false,
        );
        {
            let mut state = cursor
                .core
                .state
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            state.store(
                Some(make_desc(py)),
                vec![make_row(py, 10), make_row(py, 20), make_row(py, 30)],
                -1,
                None,
            );
        }

        let aw_all = cursor.fetchall(py).expect("fetchall");
        let all_val = drive_ready(py, aw_all.bind(py).as_any());
        assert_eq!(
            all_val.extract::<Vec<(i64,)>>(py).expect("rows"),
            vec![(10,), (20,), (30,)]
        );

        {
            let mut state = cursor
                .core
                .state
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            state.store(
                Some(make_desc(py)),
                vec![make_row(py, 1), make_row(py, 2), make_row(py, 3)],
                -1,
                None,
            );
        }

        let aw_one = cursor.fetchone(py).expect("fetchone");
        let one_val = drive_ready(py, aw_one.bind(py).as_any());
        assert_eq!(one_val.extract::<(i64,)>(py).expect("row"), (1,));

        let aw_many = cursor.fetchmany(py, Some(2)).expect("fetchmany");
        let many_val = drive_ready(py, aw_many.bind(py).as_any());
        assert_eq!(
            many_val.extract::<Vec<(i64,)>>(py).expect("rows"),
            vec![(2,), (3,)]
        );

        let aw_none = cursor.fetchone(py).expect("fetchone exhausted");
        let none_val = drive_ready(py, aw_none.bind(py).as_any());
        assert!(none_val.is_none(py));

        let bad_size_err = cursor
            .fetchmany(py, Some(-1))
            .expect_err("negative fetchmany size must fail at call");
        assert_eq!(
            bad_size_err
                .get_type(py)
                .name()
                .expect("name")
                .to_str()
                .expect("str"),
            "ProgrammingError"
        );

        let aw_close = cursor.close(py).expect("close");
        let close_val = drive_ready(py, aw_close.bind(py).as_any());
        assert!(close_val.is_none(py));

        let closed_err = cursor
            .fetchall(py)
            .expect_err("fetchall on closed cursor must fail at call");
        assert_eq!(
            closed_err
                .get_type(py)
                .name()
                .expect("name")
                .to_str()
                .expect("str"),
            "InterfaceError"
        );
    });

    worker.close_sync().expect("close worker");
}

#[test]
fn callable_identifier_validation_accepts_valid_and_rejects_injection() {
    use super::validate_oracle_callable_name;

    for valid in [
        "my_proc",
        "pkg.my_proc",
        "schema.pkg.my_proc",
        "\"MySchema\".\"MyProc\"",
        "HR.EMP_PKG.CALC_BONUS$1",
    ] {
        assert!(
            validate_oracle_callable_name(valid, true).is_ok(),
            "{valid} should be valid"
        );
    }

    for invalid in [
        "",
        "   ",
        "my_proc; DROP TABLE t",
        "pkg.proc()",
        "pkg..proc",
        ".proc",
        "proc.",
        "a.b.c.d",
        "123proc",
        "\"\"",
        "proc\0evil",
        "pkg.proc -- comment",
    ] {
        assert!(
            matches!(
                validate_oracle_callable_name(invalid, true),
                Err(OracleError::InvalidIdentifier(_))
            ),
            "{invalid} should be rejected"
        );
    }

    assert!(validate_oracle_callable_name("p_out", false).is_ok());
    assert!(validate_oracle_callable_name("pkg.p_out", false).is_err());
}

#[test]
fn in_out_bind_var_and_callable_lowering_with_outconverter() {
    use pyo3::exceptions::PyTypeError;
    use pyo3::types::{PyDict, PyList, PyString, PyTuple};

    use super::{
        OracleOutBindVar, build_callfunc_result, build_callproc_result, build_reply,
        prepare_bind_args_and_out_binds, prepare_callable, store_reply,
    };
    use crate::client::{
        BindArgs, OutBindsPayload, WorkerCommand, WorkerQueryOutcome, WorkerReply,
    };
    use crate::types::{OracleCellValue, OracleValueOptions};

    Python::initialize();
    Python::attach(|py| {
        let opts = OracleValueOptions::default();
        let builtins = py.import("builtins").expect("builtins");
        let str_type = builtins.getattr("str").expect("str");
        let int_type = builtins.getattr("int").expect("int");

        let in_out_var = Py::new(
            py,
            OracleOutBindVar::new(
                py,
                "VARCHAR2"
                    .into_pyobject(py)
                    .expect("str")
                    .into_any()
                    .unbind(),
                0,
                1,
                Some(
                    py.eval(c"lambda v: f'conv:{v}'", None, None)
                        .expect("lambda")
                        .unbind(),
                ),
            )
            .expect("var"),
        )
        .expect("py var");
        in_out_var
            .borrow(py)
            .setvalue(
                py,
                0,
                "seed".into_pyobject(py).expect("seed").into_any().unbind(),
            )
            .expect("set seed");

        let named = PyDict::new(py);
        named.set_item("p_in", 7_i64).expect("set p_in");
        named
            .set_item("p_io", in_out_var.bind(py))
            .expect("set p_io");
        let (bind_args, out_spec, out_vars) =
            prepare_bind_args_and_out_binds(py, Some(named.as_any()), None, opts, false)
                .expect("prepare in out");
        match bind_args {
            BindArgs::Named(pairs) => {
                assert!(pairs.iter().any(
                    |(k, v)| k == "p_io" && matches!(v, OracleCellValue::Str(s) if s == "seed")
                ));
            }
            BindArgs::Positional(_) => panic!("expected Named binds"),
        }

        let mut state = CursorState::new();
        store_reply(
            py,
            &mut state,
            WorkerReply::QueryOutcome(WorkerQueryOutcome {
                columns: Vec::new(),
                rows: Vec::new(),
                rowcount: 0,
                out_binds: OutBindsPayload::Named(vec![
                    ("p_in".to_owned(), OracleCellValue::Int(7)),
                    (
                        "p_io".to_owned(),
                        OracleCellValue::Str("updated".to_owned()),
                    ),
                ]),
                lastrowid: None,
                fetch_decimals: false,
            }),
            crate::client::statement_facts("BEGIN demo(:p_in, :p_io); END;"),
            opts,
            true,
            &out_spec,
            &out_vars,
        )
        .expect("store in out reply");
        assert_eq!(
            in_out_var
                .borrow(py)
                .getvalue(py, 0)
                .expect("getvalue")
                .extract::<String>(py)
                .expect("str"),
            "conv:updated"
        );
        let out_dict = state
            .out_binds
            .as_ref()
            .expect("out_binds")
            .bind(py)
            .cast::<PyDict>()
            .expect("dict");
        assert_eq!(out_dict.len(), 1);
        assert_eq!(
            out_dict
                .get_item("p_io")
                .expect("get")
                .expect("present")
                .extract::<String>()
                .expect("str"),
            "conv:updated"
        );

        let kw_out_var = Py::new(
            py,
            OracleOutBindVar::new(py, int_type.clone().unbind(), 0, 1, None).expect("kw var"),
        )
        .expect("py kw var");
        let params_list = PyList::new(
            py,
            [
                42_i64.into_pyobject(py).expect("42").into_any(),
                in_out_var.bind(py).clone().into_any(),
            ],
        )
        .expect("params");
        let kw_dict = PyDict::new(py);
        kw_dict
            .set_item("p_total", kw_out_var.bind(py))
            .expect("kw");
        let prep_proc = prepare_callable(
            py,
            "hr.demo_pkg.calc",
            None,
            Some(params_list.as_any()),
            Some(kw_dict.as_any()),
            opts,
            true,
        )
        .expect("prepare callproc");
        let WorkerCommand::Execute { ref sql, .. } = prep_proc.prepared.cmd else {
            panic!("expected Execute");
        };
        assert_eq!(
            sql,
            "BEGIN hr.demo_pkg.calc(:vtb_p1, :vtb_p2, p_total => :vtb_kw1); END;"
        );
        store_reply(
            py,
            &mut state,
            WorkerReply::QueryOutcome(WorkerQueryOutcome {
                columns: Vec::new(),
                rows: Vec::new(),
                rowcount: 0,
                out_binds: OutBindsPayload::Named(vec![
                    ("vtb_p2".to_owned(), OracleCellValue::Str("done".to_owned())),
                    ("vtb_kw1".to_owned(), OracleCellValue::Int(99)),
                ]),
                lastrowid: None,
                fetch_decimals: false,
            }),
            prep_proc.prepared.facts,
            opts,
            true,
            &prep_proc.prepared.out_spec,
            &prep_proc.prepared.out_vars,
        )
        .expect("store callproc");
        let proc_res =
            build_callproc_result(py, prep_proc.positional_plan, state.out_binds.as_ref())
                .expect("proc result");
        assert_eq!(
            proc_res
                .bind(py)
                .get_item(0)
                .expect("0")
                .extract::<i64>()
                .expect("42"),
            42
        );
        assert_eq!(
            proc_res
                .bind(py)
                .get_item(1)
                .expect("1")
                .extract::<String>()
                .expect("s"),
            "conv:done"
        );
        assert_eq!(
            kw_out_var
                .borrow(py)
                .getvalue(py, 0)
                .expect("kw getvalue")
                .extract::<i64>(py)
                .expect("99"),
            99
        );

        let fn_params = PyTuple::new(py, [5_i64]).expect("fn params");
        let prep_fn = prepare_callable(
            py,
            "hr.demo_pkg.greet",
            Some(&str_type),
            Some(fn_params.as_any()),
            None,
            opts,
            true,
        )
        .expect("prepare callfunc");
        let WorkerCommand::Execute { ref sql, .. } = prep_fn.prepared.cmd else {
            panic!("expected Execute");
        };
        assert_eq!(sql, "BEGIN :vtb_ret := hr.demo_pkg.greet(:vtb_p1); END;");
        store_reply(
            py,
            &mut state,
            WorkerReply::QueryOutcome(WorkerQueryOutcome {
                columns: Vec::new(),
                rows: Vec::new(),
                rowcount: 0,
                out_binds: OutBindsPayload::Named(vec![(
                    "vtb_ret".to_owned(),
                    OracleCellValue::Str("hello".to_owned()),
                )]),
                lastrowid: None,
                fetch_decimals: false,
            }),
            prep_fn.prepared.facts,
            opts,
            true,
            &prep_fn.prepared.out_spec,
            &prep_fn.prepared.out_vars,
        )
        .expect("store callfunc");
        let ret_var = prep_fn.return_var.expect("ret var");
        let fn_val = build_callfunc_result(py, &ret_var, state.out_binds.as_ref())
            .expect("fn result")
            .extract::<String>(py)
            .expect("str");
        assert_eq!(fn_val, "hello");

        let prepare_with_return_type = |return_type: &Bound<'_, PyAny>| {
            prepare_callable(
                py,
                "hr.demo_pkg.greet",
                Some(return_type),
                None,
                None,
                opts,
                true,
            )
            .map(|_| ())
        };
        for accepted in ["NUMBER", "db_type_varchar", " timestamp_tz ", "Clob"] {
            let name = PyString::new(py, accepted);
            prepare_with_return_type(name.as_any())
                .unwrap_or_else(|_| panic!("return_type {accepted} must be accepted"));
        }
        let unknown_name = PyString::new(py, "NOT_A_TYPE");
        let unknown_err = prepare_with_return_type(unknown_name.as_any())
            .expect_err("unknown return_type name must fail");
        assert_eq!(
            unknown_err
                .get_type(py)
                .name()
                .expect("type name")
                .to_str()
                .expect("str"),
            "ProgrammingError"
        );
        let complex_type = builtins.getattr("complex").expect("complex");
        let unsupported_type_err =
            prepare_with_return_type(&complex_type).expect_err("unsupported Python type must fail");
        assert_eq!(
            unsupported_type_err
                .get_type(py)
                .name()
                .expect("type name")
                .to_str()
                .expect("str"),
            "ProgrammingError"
        );
        let unnamed_value = builtins
            .getattr("object")
            .expect("object")
            .call0()
            .expect("object()");
        let unnamed_err =
            prepare_with_return_type(&unnamed_value).expect_err("value naming no type must fail");
        assert!(unnamed_err.is_instance_of::<PyTypeError>(py));

        let call_counter = PyList::empty(py);
        let globals = PyDict::new(py);
        globals.set_item("calls", &call_counter).expect("calls");
        let counting_conv = py
            .eval(
                c"lambda v: (calls.append(v), f'once:{v}')[1]",
                Some(&globals),
                None,
            )
            .expect("counting conv");
        let once_var = Py::new(
            py,
            OracleOutBindVar::new(
                py,
                str_type.clone().unbind(),
                64,
                1,
                Some(counting_conv.unbind()),
            )
            .expect("once var"),
        )
        .expect("once py");
        let once_params =
            PyList::new(py, [once_var.bind(py).clone().into_any()]).expect("once params");
        let prep_once = prepare_callable(
            py,
            "hr.demo_pkg.echo",
            None,
            Some(once_params.as_any()),
            None,
            opts,
            true,
        )
        .expect("prepare once");
        let WorkerCommand::Execute {
            sql: ref once_sql, ..
        } = prep_once.prepared.cmd
        else {
            panic!("expected Execute");
        };
        assert!(once_sql.contains(":vtb_p1"));
        assert!(!once_sql.contains(":_"));
        let built_once = build_reply(
            py,
            WorkerReply::QueryOutcome(WorkerQueryOutcome {
                columns: Vec::new(),
                rows: Vec::new(),
                rowcount: 0,
                out_binds: OutBindsPayload::Named(vec![(
                    "vtb_p1".to_owned(),
                    OracleCellValue::Str("payload".to_owned()),
                )]),
                lastrowid: None,
                fetch_decimals: false,
            }),
            prep_once.prepared.facts,
            opts,
            true,
            &prep_once.prepared.out_spec,
            &prep_once.prepared.out_vars,
        )
        .expect("build once");
        let once_res =
            build_callproc_result(py, prep_once.positional_plan, built_once.out_binds.as_ref())
                .expect("once result");
        assert_eq!(
            once_res
                .bind(py)
                .get_item(0)
                .expect("item 0")
                .extract::<String>()
                .expect("str"),
            "once:payload"
        );
        assert_eq!(call_counter.len(), 1);
    });
}

#[test]
fn rowfactory_drops_state_lock_before_invoking_python_and_validates_callable() {
    use std::sync::{Arc, PoisonError};

    use super::SyncOracleCursor;
    use crate::client::OracleWorkerHandle;
    use crate::config::{OracleClientConfig, RawOracleOptions};
    use crate::types::OracleValueOptions;

    let cfg = OracleClientConfig::validate(RawOracleOptions::default()).expect("cfg");
    let worker = Arc::new(OracleWorkerHandle::spawn(cfg).expect("worker"));

    Python::initialize();
    Python::attach(|py| {
        let cursor = Py::new(
            py,
            SyncOracleCursor::new(
                Arc::clone(&worker),
                OracleValueOptions::default(),
                true,
                false,
            ),
        )
        .expect("cursor");
        {
            let mut state = cursor
                .get()
                .core
                .state
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            state.store(
                Some(make_desc(py)),
                vec![make_row(py, 10), make_row(py, 20)],
                -1,
                None,
            );
        }

        let bad = cursor
            .get()
            .set_rowfactory(Some(123_i64.into_pyobject(py).expect("int").into_any()));
        assert!(bad.is_err());

        let globals = pyo3::types::PyDict::new(py);
        globals.set_item("cur", cursor.bind(py)).expect("set cur");
        let factory = py
            .eval(
                c"lambda *args: {cur.description[0][0]: args[0]}",
                Some(&globals),
                None,
            )
            .expect("factory");
        cursor
            .get()
            .set_rowfactory(Some(factory))
            .expect("set rowfactory");

        let one = cursor
            .get()
            .fetchone(py)
            .expect("fetchone")
            .expect("row")
            .extract::<std::collections::HashMap<String, i64>>(py)
            .expect("map");
        assert_eq!(one.get("id").copied(), Some(10));

        let rest = cursor
            .get()
            .fetchall(py)
            .expect("fetchall")
            .bind(py)
            .extract::<Vec<std::collections::HashMap<String, i64>>>()
            .expect("vec map");
        assert_eq!(rest.len(), 1);
        assert_eq!(rest[0].get("id").copied(), Some(20));

        cursor.get().set_rowfactory(None).expect("clear rowfactory");
        assert!(cursor.get().rowfactory(py).is_none());
    });

    worker.close_sync().expect("close worker");
}

#[test]
fn shape_reply_single_call_direct_shapes_matrix() {
    use pyo3::types::{PyDict, PyList, PyTuple};

    use super::{OutBindVars, ReplyShape, shape_reply};
    use crate::client::{
        OutBindSpec, OutBindsPayload, WorkerQueryOutcome, WorkerReply, statement_facts,
    };
    use crate::types::{OracleCellValue, OracleColumn, OracleValueOptions};

    Python::initialize();
    Python::attach(|py| {
        let opts = OracleValueOptions::default();
        let make_outcome = || WorkerQueryOutcome {
            columns: vec![
                OracleColumn::new(
                    "ID".to_owned(),
                    "NUMBER".to_owned(),
                    2,
                    None,
                    None,
                    None,
                    false,
                ),
                OracleColumn::new(
                    "NAME".to_owned(),
                    "VARCHAR2".to_owned(),
                    1,
                    Some(16),
                    None,
                    None,
                    false,
                ),
                OracleColumn::new(
                    "ID".to_owned(),
                    "NUMBER".to_owned(),
                    2,
                    None,
                    None,
                    None,
                    false,
                ),
            ],
            rows: vec![
                vec![
                    OracleCellValue::Int(1),
                    OracleCellValue::Str("first".to_owned()),
                    OracleCellValue::Int(10),
                ],
                vec![
                    OracleCellValue::Int(2),
                    OracleCellValue::Str("second".to_owned()),
                    OracleCellValue::Int(20),
                ],
            ],
            rowcount: 2,
            out_binds: OutBindsPayload::None,
            lastrowid: Some("AAABBB".to_owned()),
            fetch_decimals: false,
        };
        let query_facts = statement_facts("SELECT id, name, id FROM items");

        let dicts = shape_reply(
            py,
            WorkerReply::QueryOutcome(make_outcome()),
            query_facts,
            opts,
            true,
            &OutBindSpec::None,
            &OutBindVars::None,
            ReplyShape::Dicts,
        )
        .expect("shape dicts");
        let dicts_list = dicts.bind(py).cast::<PyList>().expect("list");
        assert_eq!(dicts_list.len(), 2);
        let d0 = dicts_list
            .get_item(0)
            .expect("d0")
            .cast_into::<PyDict>()
            .expect("dict");
        assert_eq!(
            d0.get_item("id")
                .unwrap()
                .unwrap()
                .extract::<i64>()
                .unwrap(),
            10
        );
        assert_eq!(
            d0.get_item("name")
                .unwrap()
                .unwrap()
                .extract::<String>()
                .unwrap(),
            "first"
        );

        let first_val = shape_reply(
            py,
            WorkerReply::QueryOutcome(make_outcome()),
            query_facts,
            opts,
            true,
            &OutBindSpec::None,
            &OutBindVars::None,
            ReplyShape::FirstValue,
        )
        .expect("shape first value");
        assert_eq!(first_val.extract::<i64>(py).unwrap(), 1);

        let tuple_names = shape_reply(
            py,
            WorkerReply::QueryOutcome(make_outcome()),
            query_facts,
            opts,
            false,
            &OutBindSpec::None,
            &OutBindVars::None,
            ReplyShape::RowsAndNames { list_names: false },
        )
        .expect("shape rows and tuple names");
        let pair_tup = tuple_names.bind(py).cast::<PyTuple>().expect("pair");
        let rows_tup = pair_tup
            .get_item(0)
            .expect("rows")
            .cast_into::<PyList>()
            .expect("rows list");
        assert_eq!(rows_tup.len(), 2);
        assert_eq!(
            rows_tup
                .get_item(0)
                .unwrap()
                .extract::<(i64, String, i64)>()
                .unwrap(),
            (1, "first".to_owned(), 10)
        );
        assert_eq!(
            rows_tup
                .get_item(1)
                .unwrap()
                .extract::<(i64, String, i64)>()
                .unwrap(),
            (2, "second".to_owned(), 20)
        );
        let names_tup = pair_tup
            .get_item(1)
            .expect("names")
            .cast_into::<PyTuple>()
            .expect("tuple");
        assert_eq!(
            names_tup.extract::<(String, String, String)>().unwrap(),
            ("ID".to_owned(), "NAME".to_owned(), "ID".to_owned())
        );

        let list_names = shape_reply(
            py,
            WorkerReply::QueryOutcome(make_outcome()),
            query_facts,
            opts,
            true,
            &OutBindSpec::None,
            &OutBindVars::None,
            ReplyShape::RowsAndNames { list_names: true },
        )
        .expect("shape rows and list names");
        let pair_list = list_names.bind(py).cast::<PyTuple>().expect("pair");
        let rows_list = pair_list
            .get_item(0)
            .expect("rows")
            .cast_into::<PyList>()
            .expect("rows list");
        assert_eq!(rows_list.len(), 2);
        assert_eq!(
            rows_list
                .get_item(0)
                .unwrap()
                .extract::<(i64, String, i64)>()
                .unwrap(),
            (1, "first".to_owned(), 10)
        );
        let names_list = pair_list
            .get_item(1)
            .expect("names")
            .cast_into::<PyList>()
            .expect("list");
        assert_eq!(
            names_list.extract::<Vec<String>>().unwrap(),
            vec!["id".to_owned(), "name".to_owned(), "id".to_owned()]
        );

        let mut empty_outcome = make_outcome();
        empty_outcome.rows.clear();
        let empty_first = shape_reply(
            py,
            WorkerReply::QueryOutcome(empty_outcome),
            query_facts,
            opts,
            true,
            &OutBindSpec::None,
            &OutBindVars::None,
            ReplyShape::FirstValue,
        );
        assert!(empty_first.is_err());

        let dml = shape_reply(
            py,
            WorkerReply::QueryOutcome(make_outcome()),
            statement_facts("BEGIN DBMS_SESSION.SET_IDENTIFIER('u1'); END;"),
            opts,
            true,
            &OutBindSpec::None,
            &OutBindVars::None,
            ReplyShape::Dml,
        )
        .expect("shape dml");
        let (rc, rid, obs, touches): (i64, Option<String>, Option<Py<PyAny>>, bool) =
            dml.extract(py).expect("dml tuple");
        assert_eq!(rc, 2);
        assert_eq!(rid.as_deref(), Some("AAABBB"));
        assert!(obs.is_none());
        assert!(touches);

        let missing_err = shape_reply(
            py,
            WorkerReply::RowCount(0),
            query_facts,
            opts,
            true,
            &OutBindSpec::None,
            &OutBindVars::None,
            ReplyShape::FirstValue,
        )
        .expect_err("empty RowCount must raise NotFoundError");
        assert_eq!(
            missing_err.get_type(py).name().unwrap().to_str().unwrap(),
            "NotFoundError"
        );
    });
}
