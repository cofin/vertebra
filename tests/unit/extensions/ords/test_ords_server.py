"""Unit tests for vertebra.extensions.ords.server QBE compilation, pagination, envelopes, and Arrow IPC."""

import sqlite3
from typing import Any

import pyarrow as pa
import pyarrow.ipc as pa_ipc
import pytest

from vertebra._vertebra import ArrowCursor as NativeArrowCursor
from vertebra._vertebra import Request
from vertebra.extensions.ords.server import (
    ARROW_STREAM_MEDIA_TYPE,
    JSON_MEDIA_TYPE,
    ORDSCollectionConfig,
    ORDSCollectionHandler,
    ORDSDialect,
    ORDSQueryError,
    build_ords_envelope,
    build_ords_router,
    parse_ords_pagination,
    parse_ords_qbe,
)
from vertebra.utils.serializers import decode_json

_ALLOWED_COLS = frozenset({"id", "name", "status", "amount", "created_at", "notes"})


@pytest.mark.parametrize("dialect", ["oracle", "postgres", "sqlite", "duckdb"])
def test_qbe_compile_all_operators_and_dialects(dialect: ORDSDialect) -> None:
    """Compile every supported QBE operator across all 4 dialects with strict parameterization."""
    qbe_payload = {
        "$and": [
            {"status": "OPEN"},
            {"amount": {"$gt": 10, "$lte": 500}},
            {"id": {"$ne": 99, "$gte": 1, "$lt": 1000}},
            {"name": {"$like": "Acme%", "$instr": "Corp"}},
            {"created_at": {"$between": ["2026-01-01", "2026-12-31"]}},
            {"notes": {"$null": False}},
        ],
        "$or": [
            {"status": {"$eq": "PENDING"}},
            {"notes": None},
        ],
        "$orderby": {"created_at": -1, "id": 1},
    }
    parsed = parse_ords_qbe(qbe_payload, allowed_columns=_ALLOWED_COLS)
    compiled = parsed.compile_sql(dialect=dialect)

    assert "Acme%" not in compiled.where_sql
    assert "2026-01-01" not in compiled.where_sql
    assert "OPEN" not in compiled.where_sql
    assert "BETWEEN" in compiled.where_sql
    assert "IS NOT NULL" in compiled.where_sql
    assert "IS NULL" in compiled.where_sql
    assert " OR " in compiled.where_sql
    assert compiled.order_by_sql == '"created_at" DESC, "id" ASC'

    if dialect in ("oracle", "sqlite"):
        assert "INSTR(" in compiled.where_sql
    else:
        assert "STRPOS(" in compiled.where_sql

    if dialect == "oracle":
        assert isinstance(compiled.params, dict)
        assert ":p0" in compiled.where_sql
        assert len(compiled.params) == 11
    elif dialect in ("postgres", "duckdb"):
        assert isinstance(compiled.params, tuple)
        assert "$1" in compiled.where_sql
        assert "$11" in compiled.where_sql
        assert len(compiled.params) == 11
    else:
        assert isinstance(compiled.params, tuple)
        assert compiled.where_sql.count("?") == 11
        assert len(compiled.params) == 11


def test_qbe_orderby_accepts_string_and_numeric_directions() -> None:
    """$orderby maps ASC/DESC (case-insensitive) and 1/-1 cleanly while rejecting invalid directions."""
    parsed = parse_ords_qbe(
        {"$orderby": {"id": "desc", "name": "ASC", "amount": 1, "created_at": -1}},
        allowed_columns=_ALLOWED_COLS,
    )
    assert [(o.column, o.direction) for o in parsed.order_by] == [
        ("id", "DESC"),
        ("name", "ASC"),
        ("amount", "ASC"),
        ("created_at", "DESC"),
    ]


@pytest.mark.parametrize(
    "bad_q",
    [
        "{not-json",
        "[]",
        {"unknown_col": 1},
        {"id; DROP TABLE users": 1},
        {"$where": "1=1"},
        {"id": {"$regex": ".*"}},
        {"id": [1, 2, 3]},
        {"id": {"not_an_op": 1}},
        {"id": {"$eq": {"nested": 1}}},
        {"id": {"$ne": [1, 2]}},
        {"amount": {"$gt": {"x": 1}}},
        {"amount": {"$lte": [10]}},
        {"amount": {"$lt": None}},
        {"amount": {"$lt": True}},
        {"amount": {"$gte": False}},
        {"name": {"$like": ["a"]}},
        {"name": {"$like": 123}},
        {"name": {"$like": True}},
        {"name": {"$instr": {"k": "v"}}},
        {"name": {"$instr": 42}},
        {"name": {"$instr": False}},
        {"name": {"$like": None}},
        {"amount": {"$between": [1]}},
        {"amount": {"$between": [1, 2, 3]}},
        {"amount": {"$between": [1, None]}},
        {"amount": {"$between": [True, 10]}},
        {"amount": {"$between": [1, False]}},
        {"amount": {"$between": [{"a": 1}, 2]}},
        {"notes": {"$null": "true"}},
        {"$and": []},
        {"$or": {"id": 1}},
        {"$orderby": {}},
        {"$orderby": {"id": True}},
        {"$orderby": {"id": False}},
        {"$orderby": {"id": 0}},
        {"$orderby": {"id": 2}},
        {"$orderby": {"id": "RANDOM"}},
        {"$orderby": {"unknown_col": "ASC"}},
        {"$and": [{"$orderby": {"id": 1}}]},
    ],
)
def test_qbe_rejects_injection_unknown_ops_non_scalars_and_bad_orderby(bad_q: Any) -> None:
    """Malformed, non-scalar, unallowlisted, or unknown-operator QBE inputs raise ORDSQueryError (400)."""
    with pytest.raises(ORDSQueryError) as exc_info:
        parse_ords_qbe(bad_q, allowed_columns=_ALLOWED_COLS)
    assert exc_info.value.status_code == 400


def test_qbe_rejects_depth_and_node_overflow() -> None:
    """Nested $and/$or past max_depth or total nodes past max_nodes fail closed with ORDSQueryError."""
    deep: dict[str, Any] = {"id": 1}
    for _ in range(5):
        deep = {"$and": [deep]}
    with pytest.raises(ORDSQueryError, match="depth"):
        parse_ords_qbe(deep, allowed_columns=_ALLOWED_COLS, max_depth=3)

    wide = {"$and": [{"id": idx} for idx in range(10)]}
    with pytest.raises(ORDSQueryError, match="predicate count"):
        parse_ords_qbe(wide, allowed_columns=_ALLOWED_COLS, max_nodes=5)


def test_pagination_and_envelope_links_and_bounds() -> None:
    """parse_ords_pagination validates bounds and build_ords_envelope clamps prev and preserves q."""
    pag = parse_ords_pagination(
        {"limit": "25", "offset": "10", "orderBy": "created_at:desc,id:asc"},
        allowed_columns=_ALLOWED_COLS,
    )
    assert pag.limit == 25
    assert pag.offset == 10
    assert [(o.column, o.direction) for o in pag.order_by] == [("created_at", "DESC"), ("id", "ASC")]

    for bad_params in (
        {"limit": "0"},
        {"limit": "-5"},
        {"limit": "1001"},
        {"limit": "1_000"},
        {"limit": "+10"},
        {"limit": "\u0661\u0660"},
        {"limit": "abc"},
        {"offset": "-1"},
        {"offset": str(1 << 63)},
        {"offset": "1_000"},
        {"offset": "xyz"},
        {"orderBy": ""},
        {"orderBy": "unknown:asc"},
        {"orderBy": "id:sideways"},
        {"orderBy": "id:asc,id:desc"},
        {"orderBy": ",".join(["id:asc"] * (len(_ALLOWED_COLS) + 1))},
    ):
        with pytest.raises(ORDSQueryError) as exc_info:
            parse_ords_pagination(bad_params, allowed_columns=_ALLOWED_COLS, max_limit=1000)
        assert exc_info.value.status_code == 400

    env_first = build_ords_envelope(
        [{"id": 1}],
        limit=25,
        offset=0,
        has_more=False,
        base_url="https://api.example.com/ords/hr/orders",
    )
    assert [link.rel for link in env_first.links] == ["self", "first"]
    assert env_first.hasMore is False
    assert env_first.count == 1

    env_mid = build_ords_envelope(
        [{"id": 2}],
        limit=25,
        offset=10,
        has_more=True,
        base_url="https://api.example.com/ords/hr/orders",
        query_params={"q": '{"status":"OPEN"}', "offset": "10", "limit": "25"},
    )
    links_by_rel = {link.rel: link.href for link in env_mid.links}
    assert set(links_by_rel) == {"self", "first", "prev", "next"}
    assert "offset=0" in links_by_rel["prev"]
    assert "offset=35" in links_by_rel["next"]
    assert "q=%7B%22status%22%3A%22OPEN%22%7D" in links_by_rel["next"]


async def test_ords_collection_handler_sqlite_json_arrow_ordering_precedence_and_406() -> None:
    """End-to-end SQLite executor verifies JSON envelopes, Arrow IPC streams, orderBy precedence, and 406."""
    conn = sqlite3.connect(":memory:")
    conn.row_factory = sqlite3.Row
    conn.execute("CREATE TABLE orders (id INTEGER PRIMARY KEY, name TEXT, status TEXT, amount REAL, created_at TEXT)")
    conn.executemany(
        "INSERT INTO orders (id, name, status, amount, created_at) VALUES (?, ?, ?, ?, ?)",
        [
            (1, "Alpha Corp", "OPEN", 100.0, "2026-01-01"),
            (2, "Beta Corp", "OPEN", 250.0, "2026-02-01"),
            (3, "Gamma LLC", "CLOSED", 400.0, "2026-03-01"),
            (4, "Delta Corp", "OPEN", 300.0, "2026-04-01"),
        ],
    )
    conn.commit()
    executed_sql: list[tuple[str, Any]] = []

    async def sqlite_executor(sql: str, params: tuple[Any, ...] | dict[str, Any]) -> list[dict[str, Any]]:
        executed_sql.append((sql, params))
        assert isinstance(params, tuple)
        cur = conn.execute(sql, params)
        return [dict(row) for row in cur.fetchall()]

    cfg = ORDSCollectionConfig(
        path="/ords/hr/orders",
        table="orders",
        allowed_columns=frozenset({"id", "name", "status", "amount", "created_at"}),
        dialect="sqlite",
        key_column="id",
    )
    handler = ORDSCollectionHandler(cfg, executor=sqlite_executor)

    resp = await handler.handle(
        query_params={
            "q": '{"status":"OPEN","$orderby":{"id":1}}',
            "orderBy": "created_at:desc",
            "limit": "2",
            "offset": "0",
        },
        accept="application/json",
        base_url="https://api.example.com/ords/hr/orders",
    )
    assert resp.status == 200
    body = decode_json(resp.body)
    assert body["hasMore"] is True
    assert body["count"] == 2
    assert [row["id"] for row in body["items"]] == [4, 2]
    assert 'ORDER BY "created_at" DESC' in executed_sql[-1][0]

    bad_q_order = await handler.handle(
        query_params={"q": '{"$orderby":{"secret_col":1}}', "orderBy": "id:asc"},
        accept="application/json",
    )
    assert bad_q_order.status == 400

    bad_param_order = await handler.handle(
        query_params={"q": '{"$orderby":{"id":1}}', "orderBy": "secret_col:asc"},
        accept="application/json",
    )
    assert bad_param_order.status == 400

    arrow_resp = await handler.handle(
        query_params={"q": '{"name":{"$instr":"Corp"}}', "orderBy": "id:asc", "limit": "2", "offset": "0"},
        accept="application/vnd.apache.arrow.stream;q=0.9, application/json;q=0.5",
    )
    assert arrow_resp.status == 200
    headers = {k.decode().lower(): v.decode() for k, v in arrow_resp.headers}
    assert headers["content-type"] == ARROW_STREAM_MEDIA_TYPE
    assert headers["x-ords-has-more"] == "true"
    assert headers["x-ords-limit"] == "2"
    assert headers["x-ords-offset"] == "0"
    assert headers["x-ords-count"] == "2"
    table = pa_ipc.open_stream(pa.py_buffer(arrow_resp.body)).read_all()
    assert table.num_rows == 2
    assert table.column("id").to_pylist() == [1, 2]

    empty_arrow = await handler.handle(
        query_params={"q": '{"status":"NONE"}'},
        accept=ARROW_STREAM_MEDIA_TYPE,
    )
    assert empty_arrow.status == 200
    empty_headers = {k.decode().lower(): v.decode() for k, v in empty_arrow.headers}
    assert empty_headers["x-ords-count"] == "0"
    assert empty_headers["x-ords-has-more"] == "false"
    empty_table = pa_ipc.open_stream(pa.py_buffer(empty_arrow.body)).read_all()
    assert empty_table.num_rows == 0

    not_acceptable = await handler.handle(accept="text/xml")
    assert not_acceptable.status == 406

    req = Request.from_parts(
        "GET",
        "/ords/hr/orders?limit=1&offset=0",
        headers=[("accept", JSON_MEDIA_TYPE), ("host", "api.example.com")],
    )
    req_resp = await handler(req)
    assert req_resp.status == 200
    req_body = decode_json(req_resp.body)
    assert req_body["count"] == 1
    assert req_body["hasMore"] is True
    assert req_body["links"][0]["href"].startswith("http://api.example.com/ords/hr/orders?")

    router = build_ords_router(cfg, executor=sqlite_executor)
    assert len(router.routes) == 1
    assert router.routes[0].path == "/ords/hr/orders"
    conn.close()


async def test_ords_collection_handler_accepts_pyarrow_table_executor() -> None:
    """ORDSCollectionHandler slices PyArrow tables directly for both JSON and Arrow IPC output."""
    pa_table = pa.table({"id": [1, 2, 3], "status": ["OPEN", "OPEN", "OPEN"]})

    async def arrow_executor(_sql: str, _params: Any) -> pa.Table:
        return pa_table

    cfg = ORDSCollectionConfig(
        path="/ords/hr/items",
        table="items",
        allowed_columns=frozenset({"id", "status"}),
        dialect="postgres",
    )
    handler = ORDSCollectionHandler(cfg, executor=arrow_executor)

    arrow_resp = await handler.handle(query_params={"limit": "2"}, accept=ARROW_STREAM_MEDIA_TYPE)
    assert arrow_resp.status == 200
    headers = {k.decode().lower(): v.decode() for k, v in arrow_resp.headers}
    assert headers["x-ords-has-more"] == "true"
    assert headers["x-ords-count"] == "2"
    decoded = pa_ipc.open_stream(pa.py_buffer(arrow_resp.body)).read_all()
    assert decoded.column("id").to_pylist() == [1, 2]

    json_resp = await handler.handle(query_params={"limit": "2"}, accept=JSON_MEDIA_TYPE)
    assert json_resp.status == 200
    assert decode_json(json_resp.body)["items"] == [{"id": 1, "status": "OPEN"}, {"id": 2, "status": "OPEN"}]


async def test_ords_collection_handler_accepts_native_arrow_cursor_and_blocks_host_injection() -> None:
    """Native ArrowCursor works for JSON/Arrow responses and invalid Host headers fall back to relative paths."""
    pa_table = pa.table({"id": [10, 20, 30], "status": ["OPEN", "CLOSED", "OPEN"]})
    sink = pa.BufferOutputStream()
    with pa_ipc.new_stream(sink, pa_table.schema) as writer:
        writer.write_table(pa_table)
    ipc_bytes = sink.getvalue().to_pybytes()

    async def native_cursor_executor(_sql: str, _params: Any) -> NativeArrowCursor:
        return NativeArrowCursor.from_ipc_bytes(ipc_bytes)

    cfg = ORDSCollectionConfig(
        path="/ords/hr/items",
        table="items",
        allowed_columns=frozenset({"id", "status"}),
        dialect="postgres",
    )
    handler = ORDSCollectionHandler(cfg, executor=native_cursor_executor)

    arrow_resp = await handler.handle(query_params={"limit": "2"}, accept=ARROW_STREAM_MEDIA_TYPE)
    assert arrow_resp.status == 200
    decoded_table = pa_ipc.open_stream(pa.py_buffer(arrow_resp.body)).read_all()
    assert decoded_table.column("id").to_pylist() == [10, 20]

    for bad_host in ("evil.com/phish?x=1", "evil.com@good.com", "evil.com#frag", "evil.com:99999"):
        malicious_req = Request.from_parts(
            "GET",
            "/ords/hr/items?limit=2&offset=0",
            headers=[("accept", JSON_MEDIA_TYPE), ("host", bad_host)],
        )
        resp = await handler(malicious_req)
        assert resp.status == 200
        body = decode_json(resp.body)
        assert body["items"] == [{"id": 10, "status": "OPEN"}, {"id": 20, "status": "CLOSED"}]
        assert all(link["href"].startswith("/ords/hr/items?") for link in body["links"])
        assert all("evil.com" not in link["href"] for link in body["links"])

    pinned_cfg = ORDSCollectionConfig(
        path="/ords/hr/items",
        table="items",
        allowed_columns=frozenset({"id", "status"}),
        dialect="postgres",
        public_base_url="https://public.example.com",
    )
    pinned_handler = ORDSCollectionHandler(pinned_cfg, executor=native_cursor_executor)
    spoofed_req = Request.from_parts(
        "GET",
        "/ords/hr/items?limit=1",
        headers=[("accept", JSON_MEDIA_TYPE), ("host", "attacker.example.com")],
    )
    pinned_resp = await pinned_handler(spoofed_req)
    pinned_body = decode_json(pinned_resp.body)
    assert all(link["href"].startswith("https://public.example.com/ords/hr/items?") for link in pinned_body["links"])

    for bad_base in ("ftp://example.com", "https://evil.com/extra", "https://evil.com?q=1"):
        with pytest.raises(ValueError, match="public_base_url"):
            ORDSCollectionConfig(
                path="/ords/hr/items",
                table="items",
                allowed_columns=frozenset({"id"}),
                public_base_url=bad_base,
            )
