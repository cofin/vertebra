"""Unit tests for Oracle codecs, binds, OSON, vectors, embeddings, UUIDs, and TNS wire helpers."""

import datetime
import uuid
from decimal import Decimal
from typing import Any

import msgspec
import pytest

import vertebra.db.adapters.oracle.core as oracle_core_mod
from tests._support.sql_adapters.oracle import StubAsyncOracleClient, StubSyncOracleClient
from vertebra._vertebra import VectorBatchView, VectorView
from vertebra.db.adapters.oracle import (
    AsyncOracleDriver,
    OracleEmbeddingPushdown,
    SyncOracleDriver,
)
from vertebra.db.adapters.oracle import _native as _oracle
from vertebra.db.adapters.oracle.config import (
    OracleConfig,
    OracleDriverFeatures,
)
from vertebra.db.adapters.oracle.core import OracleCore
from vertebra.db.driver import (
    DataError,
)


async def test_async_pool_releases_and_evicts_unborrowed_client() -> None:
    pool = _oracle.AsyncOraclePool(host="nonexistent.invalid", min_size=0, max_size=1)
    client = _oracle.AsyncOracleClient(host="nonexistent.invalid")
    try:
        await pool.release(client)
        assert pool.size == 0
        released_closed = client.closed
        assert not released_closed
        await pool.evict(client)
        assert client.closed
    finally:
        await client.close()
        await pool.close()
    assert pool.closed
    await pool.close()


def test_oracle_column_query_result_and_pipeline_outcome_pyclasses() -> None:
    """Verify OracleColumn, OracleQueryResult, and OraclePipelineOutcome PyO3 classes and immutability."""
    col = _oracle.OracleColumn("id", "NUMBER", 2, 22, 10, 0, False)
    assert col.name == "id"
    assert col.type_code == 2
    assert col.type_name == "NUMBER"
    assert col.oracle_type == "NUMBER"
    assert col.db_size == 22
    assert col.precision == 10
    assert col.scale == 0
    assert col.nullable is False

    res = _oracle.OracleQueryResult([col], [(1,)], rowcount=1, out_binds=(42,), lastrowid="AAAR3sAAEAAAACXAAA")
    assert len(res) == 1
    assert res.is_empty() is False
    assert res.rowcount == 1
    assert res.lastrowid == "AAAR3sAAEAAAACXAAA"
    assert res.out_binds == (42,)
    assert len(res.columns) == 1
    assert res.columns[0].name == "id"
    assert res.rows == [(1,)]
    assert res.to_dicts() == [{"id": 1}]

    outcome = _oracle.OraclePipelineOutcome("completed", res)
    assert outcome.status == "completed"
    assert outcome.result is not None
    assert outcome.error is None

    empty_res = _oracle.OracleQueryResult([col], [], rowcount=0)
    assert len(empty_res) == 0
    assert empty_res.is_empty() is True

    attr_name = "name"
    with pytest.raises(AttributeError):
        setattr(col, attr_name, "x")


@pytest.mark.parametrize(
    ("raw_val", "col_type", "expected_val"),
    [
        (42, "NUMBER", 42),
        (Decimal("12345.67"), "NUMBER", Decimal("12345.67")),
        (3.14159, "BINARY_DOUBLE", 3.14159),
        ("hello UTF-8 \u2603", "VARCHAR2", "hello UTF-8 \u2603"),
        (b"\x00\x01\x02\xff", "RAW", b"\x00\x01\x02\xff"),
        (True, "BOOLEAN", True),
        (False, "BOOLEAN", False),
        (datetime.date(2026, 11, 9), "DATE", datetime.date(2026, 11, 9)),
        (
            datetime.datetime(2026, 11, 9, 14, 30, 45, 123456),
            "TIMESTAMP",
            datetime.datetime(2026, 11, 9, 14, 30, 45, 123456),
        ),
        (
            datetime.datetime(
                2026,
                11,
                9,
                14,
                30,
                45,
                123000,
                tzinfo=datetime.timezone(datetime.timedelta(hours=5, minutes=30)),
            ),
            "TIMESTAMP WITH TIME ZONE",
            datetime.datetime(
                2026,
                11,
                9,
                14,
                30,
                45,
                123000,
                tzinfo=datetime.timezone(datetime.timedelta(hours=5, minutes=30)),
            ),
        ),
        ("inline clob payload", "CLOB", "inline clob payload"),
        (b"inline blob payload", "BLOB", b"inline blob payload"),
    ],
)
def test_oracle_scalar_and_temporal_codecs_roundtrip(
    raw_val: Any,
    col_type: str,
    expected_val: Any,
) -> None:
    """Verify scalar, temporal, boolean, and inline LOB round-trip coercion."""
    features = OracleDriverFeatures(fetch_decimals=(col_type == "NUMBER" and isinstance(raw_val, Decimal)))
    coerced_bind = OracleCore.coerce_bind_parameter(raw_val, features=features)
    decoded_cell = OracleCore.coerce_row_cell(coerced_bind, col_type, features=features)
    assert decoded_cell == expected_val
    assert type(decoded_cell) is type(expected_val)
    if isinstance(expected_val, datetime.datetime) and expected_val.tzinfo is not None:
        assert decoded_cell.utcoffset() == datetime.timedelta(hours=5, minutes=30)


def test_oracle_oson_codec_roundtrip_and_invalid_magic() -> None:
    """Verify OSON 0xFF 'J' 'Z' 0x01 round-trip and DataError on corrupted header."""
    payload = {"tenant": "acme", "scores": [1, 2, 3]}
    encoded = OracleCore.encode_oson(payload)
    assert encoded.startswith(b"\xffJZ\x01")
    decoded = OracleCore.decode_oson(encoded)
    assert decoded == payload

    with pytest.raises((DataError, ValueError)):
        OracleCore.decode_oson(b"\xffJZ\x99corrupted")


@pytest.mark.parametrize(
    ("dtype", "values", "expected_dtype_name", "expected_dims", "expected_list"),
    [
        ("FLOAT32", [1.5, -2.25, 3.0], "float32", 3, [1.5, -2.25, 3.0]),
        ("FLOAT64", [1.125, -0.5], "float64", 2, [1.125, -0.5]),
        ("INT8", [-128, 0, 127], "int8", 3, [-128, 0, 127]),
        ("BINARY", b"\xaa\x55", "binary", 16, [170, 85]),
    ],
)
def test_oracle_vector_codec_all_dtypes_and_return_formats(
    dtype: Any,
    values: Any,
    expected_dtype_name: str,
    expected_dims: int,
    expected_list: list[Any],
) -> None:
    """Verify Oracle 26ai 0xDB 0x01 VECTOR codec across all dtypes and return formats."""
    encoded = OracleCore.encode_vector(values, dtype=dtype)
    assert encoded.startswith(OracleCore.ORACLE_VECTOR_MAGIC)
    assert OracleCore.ORACLE_VECTOR_MAGIC == b"\xdb\x01"

    vv = OracleCore.decode_vector(encoded, return_format="vector_view")
    assert isinstance(vv, VectorView)
    assert vv.dtype == expected_dtype_name
    assert vv.dimensions == expected_dims
    if expected_dtype_name in ("float32", "int8"):
        assert vv.to_list() == expected_list

    as_list = OracleCore.decode_vector(encoded, return_format="list")
    assert as_list == expected_list

    as_bytes = OracleCore.decode_vector(encoded, return_format="bytes")
    assert isinstance(as_bytes, bytes)
    assert len(as_bytes) > 0


def test_oracle_uuid_raw16_feature_toggle() -> None:
    """Verify RAW(16) <-> uuid.UUID conversion governed by enable_uuid_binary."""
    u = uuid.uuid4()
    enabled = OracleDriverFeatures(enable_uuid_binary=True)
    disabled = OracleDriverFeatures(enable_uuid_binary=False)

    bound_bytes = OracleCore.coerce_bind_parameter(u, features=enabled)
    assert isinstance(bound_bytes, bytes)
    assert len(bound_bytes) == 16
    assert bound_bytes == u.bytes

    hydrated = OracleCore.coerce_row_cell(u.bytes, "RAW", features=enabled)
    assert isinstance(hydrated, uuid.UUID)
    assert hydrated == u

    raw_passthrough = OracleCore.coerce_row_cell(u.bytes, "RAW", features=disabled)
    assert isinstance(raw_passthrough, bytes)
    assert raw_passthrough == u.bytes


@pytest.mark.parametrize(
    ("sql", "params", "is_mapping"),
    [
        (
            "SELECT :1 AS id, :2 AS name, :3 AS uid_raw, :4 AS doc, :5 AS emb FROM DUAL",
            (
                42,
                "Ada",
                uuid.UUID("12345678-1234-5678-1234-567812345678"),
                {"role": "admin"},
                VectorView.from_f32([1.0, 2.0], False),
            ),
            False,
        ),
        (
            "SELECT :id AS id, :name AS name, :uid_raw AS uid_raw, :doc AS doc, :emb AS emb FROM DUAL",
            {
                "id": 42,
                ":name": "Ada",
                ":uid_raw": uuid.UUID("12345678-1234-5678-1234-567812345678"),
                "doc": {"role": "admin"},
                "emb": VectorView.from_f32([1.0, 2.0], False),
            },
            True,
        ),
    ],
)
async def test_oracle_positional_and_named_bind_lowering(
    sql: str,
    params: Any,
    is_mapping: bool,
) -> None:
    """Verify positional (:1..:n) and named (:name / id) bind lowering and cell hydration."""
    expected_uuid = uuid.UUID("12345678-1234-5678-1234-567812345678")
    oson_bytes = OracleCore.encode_oson({"role": "admin"})
    vec_bytes = OracleCore.encode_vector([1.0, 2.0], dtype="FLOAT32")
    cols = [
        _oracle.OracleColumn("ID", "NUMBER"),
        _oracle.OracleColumn("NAME", "VARCHAR2"),
        _oracle.OracleColumn("UID_RAW", "RAW", db_size=16),
        _oracle.OracleColumn("DOC", "JSON"),
        _oracle.OracleColumn("EMB", "VECTOR"),
    ]
    canned = _oracle.OracleQueryResult(cols, [(42, "Ada", expected_uuid.bytes, oson_bytes, vec_bytes)], rowcount=1)
    vv_cfg = OracleConfig(driver_features=OracleDriverFeatures(vector_return_format="vector_view"))

    sync_stub = StubSyncOracleClient()
    sync_stub.queued_results.append(canned)
    sync_driver = SyncOracleDriver(vv_cfg, client=sync_stub)
    rows = sync_driver.select(sql, params)
    assert len(rows) == 1
    row = rows[0]
    assert row["id"] == 42
    assert row["name"] == "Ada"
    assert row["uid_raw"] == expected_uuid
    assert row["doc"] == {"role": "admin"}
    assert isinstance(row["emb"], VectorView)
    assert row["emb"].to_list() == [1.0, 2.0]

    assert sync_stub.calls[0][0] == "fetch_dicts"
    assert sync_stub.cursor_calls == []
    query_calls = [payload for method, payload in sync_stub.calls if method == "query"]
    assert len(query_calls) == 1
    coerced = query_calls[0]["params"]
    if is_mapping:
        assert set(coerced.keys()) == {"id", "name", "uid_raw", "doc", "emb"}
        assert coerced["uid_raw"] == expected_uuid.bytes
        assert coerced["doc"].startswith(b"\xffJZ\x01")
        assert coerced["emb"].startswith(b"\xdb\x01")
    else:
        assert coerced[2] == expected_uuid.bytes
        assert coerced[3].startswith(b"\xffJZ\x01")
        assert coerced[4].startswith(b"\xdb\x01")
    sync_driver.close()

    async_stub = StubAsyncOracleClient()
    async_stub.queued_results.append(canned)
    async_driver = AsyncOracleDriver(vv_cfg, client=async_stub)
    async_rows = await async_driver.select(sql, params)
    assert len(async_rows) == 1
    assert async_rows[0]["uid_raw"] == expected_uuid
    assert async_rows[0]["doc"] == {"role": "admin"}
    assert isinstance(async_rows[0]["emb"], VectorView)
    assert async_rows[0]["emb"].to_list() == [1.0, 2.0]
    await async_driver.close()


async def test_oracle_dml_returning_into_single_round_trip() -> None:
    """Verify DML ... RETURNING ... INTO routes via execute() once and projects out_binds."""
    dml_sql = "INSERT INTO items (name) VALUES (:name) RETURNING id, name INTO :id, :name"
    cols = [_oracle.OracleColumn("ID", "NUMBER"), _oracle.OracleColumn("NAME", "VARCHAR2")]

    sync_stub = StubSyncOracleClient()
    sync_stub.queued_results.extend(
        [
            _oracle.OracleQueryResult(cols, [], rowcount=1, out_binds={"id": 101, "name": "widget"}),
            _oracle.OracleQueryResult(cols, [], rowcount=1, out_binds=(102, "gadget")),
        ]
    )
    sync_driver = SyncOracleDriver(client=sync_stub)
    first = sync_driver.select_one(dml_sql, {"name": "widget"})
    assert first == {"id": 101, "name": "widget"}
    tuples = sync_driver.execute_tuples(dml_sql, {"name": "gadget"})
    assert tuples == [(102, "gadget")]
    assert [c[0] for c in sync_stub.calls] == ["fetch_rows", "execute", "fetch_rows", "execute"]
    assert sync_stub.cursor_calls == []
    sync_driver.close()

    async_stub = StubAsyncOracleClient()
    async_stub.queued_results.extend(
        [
            _oracle.OracleQueryResult(cols, [], rowcount=1, out_binds={"id": 101, "name": "widget"}),
            _oracle.OracleQueryResult(cols, [], rowcount=1, out_binds={"id": 102, "name": "gadget"}),
        ]
    )
    async_driver = AsyncOracleDriver(client=async_stub)
    assert await async_driver.select_one(dml_sql, {"name": "widget"}) == {"id": 101, "name": "widget"}
    assert await async_driver.exec_returning(dml_sql, {"name": "gadget"}) == [{"id": 102, "name": "gadget"}]
    assert [c[0] for c in async_stub.calls] == ["fetch_rows", "execute", "fetch_dicts", "execute"]
    assert async_stub.cursor_calls == []
    await async_driver.close()


def test_oracle_tns_connect_and_data_packets_roundtrip() -> None:
    """Verify `encode_tns_connect_packet` and `encode_tns_data_packet` encode exact TNS wire frames."""
    descriptor = (
        "(DESCRIPTION=(ADDRESS=(PROTOCOL=TCP)(HOST=localhost)(PORT=1521))(CONNECT_DATA=(SERVICE_NAME=FREEPDB1)))"
    )
    connect_pkt = OracleCore.encode_tns_connect_packet(descriptor)
    pkt_type, flags, payload = OracleCore.decode_tns_packet(connect_pkt)
    assert pkt_type == 1
    assert flags == 0
    assert payload == descriptor.encode("utf-8")
    assert len(connect_pkt) == 58 + len(payload)

    data_pkt = OracleCore.encode_tns_data_packet(0x0040, b"hello")
    data_type, data_flags, data_payload = OracleCore.decode_tns_packet(data_pkt)
    assert data_type == 6
    assert data_flags == 0x0040
    assert data_payload == b"hello"
    assert len(data_pkt) == 15


def test_oracle_core_decode_oson_narrowed_catch(monkeypatch: pytest.MonkeyPatch) -> None:
    """Convert JSON ValueError and TypeError inside OSON frames to DataError while propagating unexpected errors."""
    bad_json_frame = OracleCore.encode_oson_payload(b"{not-valid-json")
    with pytest.raises(DataError, match="Invalid JSON payload inside OSON frame"):
        OracleCore.decode_oson(bad_json_frame)

    def _type_error(data: Any) -> Any:
        _ = data
        msg = "bad json buffer type"
        raise TypeError(msg)

    monkeypatch.setattr(oracle_core_mod, "decode_json", _type_error)
    with pytest.raises(DataError, match="Invalid JSON payload inside OSON frame"):
        OracleCore.decode_oson(OracleCore.encode_oson_payload(b"{}"))

    def _boom(data: Any) -> Any:
        _ = data
        msg = "unexpected decoder failure"
        raise RuntimeError(msg)

    monkeypatch.setattr(oracle_core_mod, "decode_json", _boom)
    with pytest.raises(RuntimeError, match="unexpected decoder failure"):
        OracleCore.decode_oson(OracleCore.encode_oson_payload(b"{}"))


def test_oracle_embedding_pushdown_extracts_native_vector_view_bytes_and_sequence() -> None:
    """Verify _extract_vector unwraps VectorView, ORACLE_VECTOR_MAGIC bytes, and tuple rows."""
    vec_view = VectorBatchView.from_f32_rows([[0.25, -0.5, 1.0]], normalize=False)[0]
    raw_bytes = OracleCore.encode_vector_f32([0.25, -0.5, 1.0])
    expected = [0.25, -0.5, 1.0]

    assert OracleEmbeddingPushdown._extract_vector(vec_view, 3) == expected
    assert OracleEmbeddingPushdown._extract_vector({"vec": vec_view}, 3) == expected
    assert OracleEmbeddingPushdown._extract_vector({"embed_vector": vec_view}, 3) == expected
    assert OracleEmbeddingPushdown._extract_vector({"EMBED_VECTOR": raw_bytes}, 3) == expected
    assert OracleEmbeddingPushdown._extract_vector((raw_bytes,), 3) == expected
    assert OracleEmbeddingPushdown._extract_vector(([0.25, -0.5, 1.0],), 3) == expected

    with pytest.raises(DataError, match="Oracle embedding row has no valid vector"):
        OracleEmbeddingPushdown._extract_vector({"vec": [0.25, -0.5]}, 3)

    with pytest.raises(DataError, match="Oracle embedding row has no valid vector"):
        OracleEmbeddingPushdown._extract_vector({"vec": [0.25, -0.5, 1.0, 2.0]}, 3)

    with pytest.raises(DataError, match="Oracle embedding row has no valid vector"):
        OracleEmbeddingPushdown._extract_vector({"vec": [True, False, 1.0]}, 3)

    with pytest.raises(DataError, match="Oracle embedding row has no valid vector"):
        OracleEmbeddingPushdown._extract_vector({"vec": "not-json"}, 3)


async def test_oracle_embedding_pushdown_batch_vectors_and_similarity_search() -> None:
    """Verify embed_documents and similarity_search unwrap and bind native VectorView over protocol doubles."""
    v1 = VectorBatchView.from_f32_rows([[0.25, -0.5, 1.0]], normalize=False)[0]
    v2 = VectorBatchView.from_f32_rows([[0.5, 0.25, -0.75]], normalize=False)[0]

    assert OracleEmbeddingPushdown._extract_batch_vectors(
        [{"utl_to_embeddings": [v1, v2]}],
        2,
        3,
    ) == [[0.25, -0.5, 1.0], [0.5, 0.25, -0.75]]
    assert OracleEmbeddingPushdown._extract_batch_vectors(
        [
            {"embed_data": {"embed_vector": [0.25, -0.5, 1.0]}},
            {"EMBED_DATA": {"EMBED_VECTOR": "[0.5, 0.25, -0.75]"}},
        ],
        2,
        3,
    ) == [[0.25, -0.5, 1.0], [0.5, 0.25, -0.75]]

    async_stub = StubAsyncOracleClient()
    async_stub.queued_results.extend(
        [
            _oracle.OracleQueryResult(
                [_oracle.OracleColumn("UTL_TO_EMBEDDINGS", "VECTOR")],
                [([v1, v2],)],
                rowcount=1,
            ),
            _oracle.OracleQueryResult(
                [_oracle.OracleColumn("ID", "NUMBER"), _oracle.OracleColumn("DISTANCE", "BINARY_DOUBLE")],
                [(1, 0.05)],
                rowcount=1,
            ),
        ]
    )
    async with AsyncOracleDriver(client=async_stub) as driver:
        pushdown = OracleEmbeddingPushdown(
            driver,
            dimensions=3,
            provider="custom",
            normalize=False,
        )
        batch = await pushdown.embed_documents(["alpha", "beta"], normalize=False)
        assert isinstance(batch, VectorBatchView)
        assert len(batch) == 2
        assert batch[0].to_list() == [0.25, -0.5, 1.0]
        assert batch[1].to_list() == [0.5, 0.25, -0.75]

        rows = await pushdown.similarity_search(
            v1,
            table="docs",
            embedding_column="embedding",
            top_k=5,
            metric="cosine",
        )
        assert rows == [{"id": 1, "distance": 0.05}]
        query_calls = [payload for kind, payload in async_stub.calls if kind == "query"]
        assert "DBMS_VECTOR.UTL_TO_EMBEDDINGS" in query_calls[0]["sql"]
        search_call = query_calls[1]
        assert "VECTOR_DISTANCE(embedding, TO_VECTOR(:query_vector), COSINE)" in search_call["sql"]
        assert search_call["params"]["top_k"] == 5
        assert msgspec.json.decode(search_call["params"]["query_vector"]) == [0.25, -0.5, 1.0]


@pytest.mark.parametrize(
    ("descriptor", "expected_host", "expected_port", "expected_service", "expected_protocol"),
    [
        pytest.param(
            "oracle://app:secret@db.example.com:1521/ORCLPDB1",
            "db.example.com",
            1521,
            "ORCLPDB1",
            "TCP",
            id="oracle",
        ),
        pytest.param(
            "oracle+vertebra://app:secret@db.example.com:1521/ORCLPDB1",
            "db.example.com",
            1521,
            "ORCLPDB1",
            "TCP",
            id="oracle-vertebra",
        ),
        pytest.param(
            "oracle+vertebra_async://app:secret@db.example.com:1521/ORCLPDB1",
            "db.example.com",
            1521,
            "ORCLPDB1",
            "TCP",
            id="oracle-vertebra-async",
        ),
        pytest.param(
            "tcps://app:secret@db.example.com:1522/ORCLPDB1",
            "db.example.com",
            1522,
            "ORCLPDB1",
            "TCPS",
            id="tcps",
        ),
        pytest.param(
            "tcp://db.example.com:1521/FREEPDB1",
            "db.example.com",
            1521,
            "FREEPDB1",
            "TCP",
            id="tcp",
        ),
    ],
)
def test_parse_tns_descriptor_fields_easy_connect_schemes(
    descriptor: str,
    expected_host: str,
    expected_port: int,
    expected_service: str,
    expected_protocol: str,
) -> None:
    """Verify Easy Connect URL parsing strips sync and async Vertebra Oracle schemes cleanly."""
    parsed = OracleCore.parse_tns_descriptor_fields(descriptor)
    assert parsed == {
        "host": expected_host,
        "port": expected_port,
        "service_name": expected_service,
        "protocol": expected_protocol,
    }
