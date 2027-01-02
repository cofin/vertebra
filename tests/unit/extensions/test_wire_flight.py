"""Unit and PyArrow Flight / Flight SQL loopback tests for ``vertebra.extensions.wire.flight``."""

import asyncio
import base64
import datetime
import ipaddress
import pathlib
import sys
import time
from typing import Any, cast

import msgspec
import pytest

import vertebra.extensions.wire as wire_pkg
from vertebra.extensions.wire import (
    FlightAuthConfig,
    FlightConfig,
    FlightServer,
    FlightSqlServer,
    FlightTlsConfig,
    ensure_native_module,
)
from vertebra.typing import MissingDependencyError
from vertebra.utils.module_loader import reset_dependency_cache
from vertebra.utils.serializers import encode_json


def _pb_varint(value: int) -> bytes:
    out = bytearray()
    n = value
    while True:
        chunk = n & 0x7F
        n >>= 7
        if n:
            out.append(chunk | 0x80)
        else:
            out.append(chunk)
            break
    return bytes(out)


def _pb_bytes(field_num: int, payload: bytes) -> bytes:
    return _pb_varint((field_num << 3) | 2) + _pb_varint(len(payload)) + payload


def _pb_str(field_num: int, text: str) -> bytes:
    return _pb_bytes(field_num, text.encode("utf-8"))


def _pb_bool(field_num: int, flag: bool) -> bytes:
    return _pb_varint((field_num << 3) | 0) + _pb_varint(1 if flag else 0)


def _pb_any(type_url: str, value: bytes) -> bytes:
    return _pb_str(1, type_url) + _pb_bytes(2, value)


def _pb_unpack_any_field(data: bytes, target_field: int) -> bytes:
    idx = 0
    while idx < len(data):
        tag = 0
        shift = 0
        while True:
            byte = data[idx]
            idx += 1
            tag |= (byte & 0x7F) << shift
            if not (byte & 0x80):
                break
            shift += 7
        field_num = tag >> 3
        wire_type = tag & 0x07
        if wire_type == 2:
            length = 0
            shift = 0
            while True:
                byte = data[idx]
                idx += 1
                length |= (byte & 0x7F) << shift
                if not (byte & 0x80):
                    break
                shift += 7
            chunk = data[idx : idx + length]
            idx += length
            if field_num == target_field:
                return chunk
        elif wire_type == 0:
            while data[idx] & 0x80:
                idx += 1
            idx += 1
        else:
            break
    return b""


def test_wire_package_lazy_exports_include_flight_symbols() -> None:
    """Verify PEP 562 lazy exports expose all Arrow Flight and Flight SQL symbols."""
    names = dir(wire_pkg)
    for expected in (
        "FlightAuthConfig",
        "FlightConfig",
        "FlightServer",
        "FlightSqlServer",
        "FlightTlsConfig",
    ):
        assert expected in names
        assert getattr(wire_pkg, expected) is not None


def test_flight_configs_validate_freeze_and_redact_secrets() -> None:
    """Verify Flight configs validate bounds, freeze attributes, and redact JWKS secrets."""
    secret_jwks = '{"keys":[{"kty":"EC","kid":"secret-kid-999","x":"secret-x"}]}'
    auth = FlightAuthConfig(static_jwks_json=secret_jwks, issuers=("https://idp.example",))
    assert "secret-kid-999" not in repr(auth)
    assert "secret-x" not in repr(auth)
    assert "has_static_jwks=True" in repr(auth)

    tls = FlightTlsConfig(cert_path="/tmp/server.crt", key_path="/tmp/server.key")
    cfg = FlightConfig(host="127.0.0.1", port=0, tls=tls, auth=auth)
    assert "secret-kid-999" not in repr(cfg)
    assert "tls=True" in repr(cfg)

    with pytest.raises(AttributeError):
        cast("Any", cfg).port = 9000

    with pytest.raises(ValueError, match="enable_h2c"):
        FlightConfig(host="127.0.0.1", port=0)

    with pytest.raises(ValueError, match="max_decoding_message_size"):
        FlightConfig(enable_h2c=True, max_decoding_message_size=128)

    with pytest.raises(ValueError, match="max_encoding_message_size"):
        FlightConfig(enable_h2c=True, max_encoding_message_size=128)

    with pytest.raises(ValueError, match="stream_buffer_batches"):
        FlightConfig(enable_h2c=True, stream_buffer_batches=0)

    with pytest.raises(ValueError, match="max_prepared_statements"):
        FlightConfig(enable_h2c=True, max_prepared_statements=0)

    with pytest.raises(ValueError, match="cert_path"):
        FlightTlsConfig(cert_path="  ", key_path="/tmp/server.key")

    with pytest.raises(ValueError, match="jwks_uri"):
        FlightAuthConfig()

    with pytest.raises(ValueError, match="jwks_uri"):
        FlightAuthConfig(jwks_uri="   ", static_jwks_json=secret_jwks)

    with pytest.raises(ValueError, match="static_jwks_json"):
        FlightAuthConfig(jwks_uri="https://idp.example/jwks.json", static_jwks_json="  ")

    with pytest.raises(msgspec.ValidationError):
        msgspec.convert({"port": "not-an-int", "enable_h2c": True}, FlightConfig)


def test_flight_servers_missing_native_wheel_and_stop_before_start(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify FlightServer and FlightSqlServer handle missing native wheels and early stop cleanly."""
    flight_server = FlightServer(FlightConfig(port=0, enable_h2c=True))
    assert flight_server.local_addr is None
    assert flight_server.is_running is False
    flight_server.stop_sync()
    assert "FlightServer(" in repr(flight_server)

    sql_server = FlightSqlServer(FlightConfig(port=0, enable_h2c=True))
    assert sql_server.local_addr is None
    assert sql_server.is_running is False
    sql_server.stop_sync()
    assert "FlightSqlServer(" in repr(sql_server)

    module_name = "vertebra.extensions.wire._native"
    monkeypatch.setitem(sys.modules, module_name, None)
    reset_dependency_cache(module_name)
    try:
        with pytest.raises(MissingDependencyError) as exc_info:
            ensure_native_module()
        assert exc_info.value.install_package == "vertebra-core[wire]"

        with pytest.raises(MissingDependencyError) as fs_exc:
            flight_server.start_sync()
        assert fs_exc.value.install_package == "vertebra-core[wire]"

        with pytest.raises(MissingDependencyError) as sql_exc:
            sql_server.start_sync()
        assert sql_exc.value.install_package == "vertebra-core[wire]"
    finally:
        reset_dependency_cache(module_name)


def _generate_mtls_files(
    tmp_path: pathlib.Path,
) -> tuple[pathlib.Path, pathlib.Path, pathlib.Path, bytes, bytes, bytes]:
    """Generate a test CA, localhost server cert/key, and client cert/key for TLS and mTLS tests."""
    from cryptography import x509
    from cryptography.hazmat.primitives import hashes, serialization
    from cryptography.hazmat.primitives.asymmetric import ec
    from cryptography.x509.oid import ExtendedKeyUsageOID, NameOID

    now = datetime.datetime.now(datetime.UTC)

    ca_key = ec.generate_private_key(ec.SECP256R1())
    ca_name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "Vertebra PyTest CA")])
    ca_cert = (
        x509.CertificateBuilder()
        .subject_name(ca_name)
        .issuer_name(ca_name)
        .public_key(ca_key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - datetime.timedelta(minutes=5))
        .not_valid_after(now + datetime.timedelta(days=1))
        .add_extension(x509.BasicConstraints(ca=True, path_length=None), critical=True)
        .sign(ca_key, hashes.SHA256())
    )

    srv_key = ec.generate_private_key(ec.SECP256R1())
    srv_cert = (
        x509.CertificateBuilder()
        .subject_name(x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "localhost")]))
        .issuer_name(ca_name)
        .public_key(srv_key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - datetime.timedelta(minutes=5))
        .not_valid_after(now + datetime.timedelta(days=1))
        .add_extension(
            x509.SubjectAlternativeName(
                [
                    x509.DNSName("localhost"),
                    x509.IPAddress(ipaddress.IPv4Address("127.0.0.1")),
                ]
            ),
            critical=False,
        )
        .add_extension(x509.ExtendedKeyUsage([ExtendedKeyUsageOID.SERVER_AUTH]), critical=False)
        .sign(ca_key, hashes.SHA256())
    )

    cli_key = ec.generate_private_key(ec.SECP256R1())
    cli_cert = (
        x509.CertificateBuilder()
        .subject_name(x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "pyarrow-mtls-client")]))
        .issuer_name(ca_name)
        .public_key(cli_key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - datetime.timedelta(minutes=5))
        .not_valid_after(now + datetime.timedelta(days=1))
        .add_extension(x509.ExtendedKeyUsage([ExtendedKeyUsageOID.CLIENT_AUTH]), critical=False)
        .sign(ca_key, hashes.SHA256())
    )

    ca_pem = ca_cert.public_bytes(serialization.Encoding.PEM)
    srv_cert_pem = srv_cert.public_bytes(serialization.Encoding.PEM)
    srv_key_pem = srv_key.private_bytes(
        encoding=serialization.Encoding.PEM,
        format=serialization.PrivateFormat.PKCS8,
        encryption_algorithm=serialization.NoEncryption(),
    )
    cli_cert_pem = cli_cert.public_bytes(serialization.Encoding.PEM)
    cli_key_pem = cli_key.private_bytes(
        encoding=serialization.Encoding.PEM,
        format=serialization.PrivateFormat.PKCS8,
        encryption_algorithm=serialization.NoEncryption(),
    )

    ca_path = tmp_path / "ca.pem"
    srv_cert_path = tmp_path / "flight.crt"
    srv_key_path = tmp_path / "flight.key"
    ca_path.write_bytes(ca_pem)
    srv_cert_path.write_bytes(srv_cert_pem)
    srv_key_path.write_bytes(srv_key_pem)
    return (ca_path, srv_cert_path, srv_key_path, ca_pem, cli_cert_pem, cli_key_pem)


def _generate_es256_jwks_and_token(sub: str) -> tuple[str, str]:
    """Generate an ES256 static JWKS JSON document and signed Bearer JWT."""
    from cryptography.hazmat.primitives import hashes
    from cryptography.hazmat.primitives.asymmetric import ec
    from cryptography.hazmat.primitives.asymmetric.utils import decode_dss_signature

    key = ec.generate_private_key(ec.SECP256R1())
    pub_nums = key.public_key().public_numbers()
    x_b64 = base64.urlsafe_b64encode(pub_nums.x.to_bytes(32, "big")).rstrip(b"=").decode()
    y_b64 = base64.urlsafe_b64encode(pub_nums.y.to_bytes(32, "big")).rstrip(b"=").decode()
    jwks_json = encode_json(
        {
            "keys": [
                {
                    "kty": "EC",
                    "crv": "P-256",
                    "alg": "ES256",
                    "use": "sig",
                    "kid": "py-k1",
                    "x": x_b64,
                    "y": y_b64,
                }
            ]
        }
    )

    header_b64 = (
        base64.urlsafe_b64encode(encode_json({"alg": "ES256", "typ": "JWT", "kid": "py-k1"}).encode())
        .rstrip(b"=")
        .decode()
    )
    payload_b64 = (
        base64.urlsafe_b64encode(encode_json({"sub": sub, "exp": int(time.time()) + 600}).encode())
        .rstrip(b"=")
        .decode()
    )
    signing_input = f"{header_b64}.{payload_b64}".encode()
    der_sig = key.sign(signing_input, ec.ECDSA(hashes.SHA256()))
    r, s = decode_dss_signature(der_sig)
    raw_sig = r.to_bytes(32, "big") + s.to_bytes(32, "big")
    sig_b64 = base64.urlsafe_b64encode(raw_sig).rstrip(b"=").decode()
    return (jwks_json, f"{header_b64}.{payload_b64}.{sig_b64}")


def test_native_pyarrow_flight_h2c_tls_mtls_and_jwks_roundtrip(tmp_path: pathlib.Path) -> None:
    """Verify compiled ``FlightServerHandle`` interops over h2c, TLS, mTLS, and JWKS auth."""
    native = pytest.importorskip("vertebra.extensions.wire._native")
    if not hasattr(native, "FlightServerHandle"):
        pytest.skip("vertebra.extensions.wire._native built without flight feature")
    pa = pytest.importorskip("pyarrow")
    pa_flight = pytest.importorskip("pyarrow.flight")
    pytest.importorskip("cryptography")

    received_puts: list[int] = []
    seen_principals: list[dict[str, Any]] = []
    table_schema = pa.schema([("id", pa.int64()), ("label", pa.string())])

    def _do_get(ticket: bytes, principal: dict[str, Any]) -> Any:
        seen_principals.append(principal)
        if ticket == b"tuple":
            return ([("id", "int64"), ("label", "utf8")], [(7, "from-tuple")])
        return pa.table({"id": [1, 2, 3], "label": ["a", "b", "c"]}, schema=table_schema)

    def _get_flight_info(descriptor: dict[str, Any], _principal: dict[str, Any]) -> dict[str, Any]:
        return {
            "path": descriptor["path"] or ["analytics", "events"],
            "schema": table_schema,
            "ticket": b"events",
            "total_records": 3,
        }

    def _list_flights(_criteria: bytes, _principal: dict[str, Any]) -> list[dict[str, Any]]:
        return [{"path": ["analytics", "events"], "schema": table_schema, "ticket": b"events", "total_records": 3}]

    def _do_put(_desc: dict[str, Any] | None, ipc_bytes: bytes, _principal: dict[str, Any]) -> bytes:
        table = pa.ipc.open_stream(ipc_bytes).read_all()
        received_puts.append(table.num_rows)
        return f"ingested={table.num_rows}".encode()

    def _do_exchange(_desc: dict[str, Any] | None, ipc_bytes: bytes, _principal: dict[str, Any]) -> Any:
        table = pa.ipc.open_stream(ipc_bytes).read_all()
        return pa.table({"doubled": [v * 2 for v in table.column("id").to_pylist()]})

    def _list_actions(_principal: dict[str, Any]) -> list[tuple[str, str]]:
        return [("ping", "Echo payload")]

    def _do_action(action_type: str, body: bytes, _principal: dict[str, Any]) -> bytes:
        return f"{action_type}:{body.decode()}".encode()

    def _handshake(payload: bytes, _metadata: dict[str, str]) -> tuple[bytes, dict[str, str]]:
        return (b"hs:" + payload, {"x-handshake": "ok"})

    ca_path, srv_cert_path, srv_key_path, ca_pem, cli_cert_pem, cli_key_pem = _generate_mtls_files(tmp_path)
    jwks_json, valid_jwt = _generate_es256_jwks_and_token("py-analyst")

    async def _exercise_core(config: FlightConfig, use_tls: bool, use_mtls: bool, bearer: str | None) -> None:
        server = FlightServer(
            config,
            do_get_callback=_do_get,
            get_flight_info_callback=_get_flight_info,
            list_flights_callback=_list_flights,
            do_put_callback=_do_put,
            do_exchange_callback=_do_exchange,
            list_actions_callback=_list_actions,
            do_action_callback=_do_action,
            handshake_callback=_handshake,
        )
        async with server as active:
            assert active.local_addr is not None
            _, port_str = active.local_addr.rsplit(":", 1)
            if use_tls:
                kwargs: dict[str, Any] = {"tls_root_certs": ca_pem}
                if use_mtls:
                    kwargs["cert_chain"] = cli_cert_pem
                    kwargs["private_key"] = cli_key_pem
                client = pa_flight.FlightClient(f"grpc+tls://localhost:{port_str}", **kwargs)
            else:
                client = pa_flight.FlightClient(f"grpc+tcp://127.0.0.1:{port_str}")
            options = (
                pa_flight.FlightCallOptions(headers=[(b"authorization", f"Bearer {bearer}".encode())])
                if bearer is not None
                else None
            )
            try:
                if bearer is not None:
                    with pytest.raises(pa_flight.FlightUnauthenticatedError):
                        list(client.list_flights())

                flights = list(client.list_flights(options=options))
                assert len(flights) == 1
                assert flights[0].total_records == 3

                info = client.get_flight_info(
                    pa_flight.FlightDescriptor.for_path("analytics", "events"),
                    options=options,
                )
                assert info.schema.names == ["id", "label"]

                schema_res = client.get_schema(
                    pa_flight.FlightDescriptor.for_path("analytics", "events"),
                    options=options,
                )
                assert schema_res.schema.names == ["id", "label"]

                tbl = client.do_get(pa_flight.Ticket(b"events"), options=options).read_all()
                assert tbl.to_pydict() == {"id": [1, 2, 3], "label": ["a", "b", "c"]}

                tuple_tbl = client.do_get(pa_flight.Ticket(b"tuple"), options=options).read_all()
                assert tuple_tbl.to_pydict() == {"id": [7], "label": ["from-tuple"]}

                put_table = pa.table({"id": [10, 20], "label": ["x", "y"]}, schema=table_schema)
                writer, meta_reader = client.do_put(
                    pa_flight.FlightDescriptor.for_path("ingest"),
                    table_schema,
                    options=options,
                )
                writer.write_table(put_table)
                writer.done_writing()
                meta = meta_reader.read()
                writer.close()
                assert meta is not None
                assert meta.to_pybytes() == b"ingested=2"

                ex_writer, ex_reader = client.do_exchange(
                    pa_flight.FlightDescriptor.for_command(b"double"),
                    options=options,
                )
                ex_writer.begin(table_schema)
                ex_writer.write_table(put_table)
                ex_writer.done_writing()
                ex_table = ex_reader.read_all()
                ex_writer.close()
                assert ex_table.to_pydict() == {"doubled": [20, 40]}

                actions = list(client.list_actions(options=options))
                assert [(a.type, a.description) for a in actions] == [("ping", "Echo payload")]

                act_results = [
                    r.body.to_pybytes() for r in client.do_action(pa_flight.Action("ping", b"ok"), options=options)
                ]
                assert act_results == [b"ping:ok"]
            finally:
                client.close()

    asyncio.run(_exercise_core(FlightConfig(host="127.0.0.1", port=0, enable_h2c=True), False, False, None))
    asyncio.run(
        _exercise_core(
            FlightConfig(
                host="127.0.0.1",
                port=0,
                tls=FlightTlsConfig(
                    cert_path=str(srv_cert_path),
                    key_path=str(srv_key_path),
                    client_ca_path=str(ca_path),
                ),
                auth=FlightAuthConfig(static_jwks_json=jwks_json, algorithms=("ES256",)),
            ),
            True,
            True,
            valid_jwt,
        )
    )
    assert received_puts == [2, 2]
    mtls_principals = [p for p in seen_principals if p.get("subject") == "py-analyst"]
    assert len(mtls_principals) >= 1
    assert mtls_principals[0]["mtls_subject_cn"] == "pyarrow-mtls-client"


def test_native_flight_sql_all_7_commands_auth_and_async_rejection() -> None:
    """Verify compiled ``FlightSqlServerHandle`` handles all 7 Flight SQL commands, JWKS auth, and async rejection."""
    native = pytest.importorskip("vertebra.extensions.wire._native")
    if not hasattr(native, "FlightSqlServerHandle"):
        pytest.skip("vertebra.extensions.wire._native built without flight feature")
    pa = pytest.importorskip("pyarrow")
    pa_flight = pytest.importorskip("pyarrow.flight")
    pytest.importorskip("cryptography")

    jwks_json, valid_jwt = _generate_es256_jwks_and_token("sql-analyst")
    query_calls: list[str] = []

    def _query(sql: str, params_ipc: bytes | None, _principal: dict[str, Any]) -> Any:
        query_calls.append(sql)
        mult = 1
        if params_ipc is not None:
            params_tbl = pa.ipc.open_stream(params_ipc).read_all()
            if params_tbl.num_rows > 0:
                mult = int(params_tbl.column(0)[0].as_py())
        return pa.table({"id": [10 * mult, 20 * mult], "sql_echo": [sql, "ok"]})

    async def _bad_async_sql(_sql: str, _params: bytes | None, _principal: dict[str, Any]) -> Any:
        return ([("id", "int64")], [(1,)])

    async def _run_flight_sql() -> None:
        bad_sql = FlightSqlServer(
            FlightConfig(host="127.0.0.1", port=0, enable_h2c=True),
            query_callback=_bad_async_sql,
        )
        async with bad_sql as active_bad:
            assert active_bad.local_addr is not None
            _, port_str = active_bad.local_addr.rsplit(":", 1)
            client = pa_flight.FlightClient(f"grpc+tcp://127.0.0.1:{port_str}")
            try:
                stmt_any = _pb_any(
                    "type.googleapis.com/arrow.flight.protocol.sql.CommandStatementQuery",
                    _pb_str(1, "SELECT 1"),
                )
                with pytest.raises((pa_flight.FlightError, pa.ArrowInvalid), match="synchronous"):
                    client.get_flight_info(pa_flight.FlightDescriptor.for_command(stmt_any))
            finally:
                client.close()

        sql_server = FlightSqlServer(
            FlightConfig(
                host="127.0.0.1",
                port=0,
                enable_h2c=True,
                auth=FlightAuthConfig(static_jwks_json=jwks_json, algorithms=("ES256",)),
            ),
            query_callback=_query,
            catalogs=("analytics",),
            schemas=(("analytics", "public"),),
            tables=(
                {
                    "catalog": "analytics",
                    "schema": None,
                    "name": "events",
                    "table_type": None,
                    "arrow_schema": pa.schema([("id", pa.int64())]),
                },
            ),
            table_types=("TABLE", "VIEW"),
        )
        async with sql_server as active_sql:
            assert active_sql.local_addr is not None
            _, port_str = active_sql.local_addr.rsplit(":", 1)
            client = pa_flight.FlightClient(f"grpc+tcp://127.0.0.1:{port_str}")
            opts = pa_flight.FlightCallOptions(headers=[(b"authorization", f"Bearer {valid_jwt}".encode())])
            try:
                with pytest.raises(pa_flight.FlightUnauthenticatedError):
                    list(client.list_actions())

                actions = [a.type for a in client.list_actions(options=opts)]
                assert "CreatePreparedStatement" in actions
                assert "ClosePreparedStatement" in actions

                stmt_any = _pb_any(
                    "type.googleapis.com/arrow.flight.protocol.sql.CommandStatementQuery",
                    _pb_str(1, "SELECT * FROM events"),
                )
                stmt_info = client.get_flight_info(pa_flight.FlightDescriptor.for_command(stmt_any), options=opts)
                stmt_tbl = client.do_get(stmt_info.endpoints[0].ticket, options=opts).read_all()
                assert stmt_tbl.to_pydict() == {"id": [10, 20], "sql_echo": ["SELECT * FROM events", "ok"]}
                assert query_calls.count("SELECT * FROM events") == 1

                forged_ticket = _pb_any(
                    "type.googleapis.com/arrow.flight.protocol.sql.TicketStatementQuery",
                    _pb_bytes(1, b"SELECT 999"),
                )
                with pytest.raises((pa_flight.FlightError, pa.ArrowKeyError), match="not found"):
                    client.do_get(pa_flight.Ticket(forged_ticket), options=opts).read_all()

                create_any = _pb_any(
                    "type.googleapis.com/arrow.flight.protocol.sql.ActionCreatePreparedStatementRequest",
                    _pb_str(1, "SELECT $1"),
                )
                create_results = list(
                    client.do_action(pa_flight.Action("CreatePreparedStatement", create_any), options=opts)
                )
                result_inner = _pb_unpack_any_field(create_results[0].body.to_pybytes(), 2)
                handle = _pb_unpack_any_field(result_inner, 1)
                assert len(handle) == 32

                prep_any = _pb_any(
                    "type.googleapis.com/arrow.flight.protocol.sql.CommandPreparedStatementQuery",
                    _pb_bytes(1, handle),
                )
                param_tbl = pa.table({"p1": pa.array([4], type=pa.int64())})
                put_writer, put_meta = client.do_put(
                    pa_flight.FlightDescriptor.for_command(prep_any),
                    param_tbl.schema,
                    options=opts,
                )
                put_writer.write_table(param_tbl)
                put_writer.done_writing()
                _ = put_meta.read()
                put_writer.close()

                query_calls.clear()
                prep_info = client.get_flight_info(pa_flight.FlightDescriptor.for_command(prep_any), options=opts)
                prep_tbl = client.do_get(prep_info.endpoints[0].ticket, options=opts).read_all()
                assert prep_tbl.to_pydict() == {"id": [40, 80], "sql_echo": ["SELECT $1", "ok"]}
                assert query_calls == ["SELECT $1"]

                close_any = _pb_any(
                    "type.googleapis.com/arrow.flight.protocol.sql.ActionClosePreparedStatementRequest",
                    _pb_bytes(1, handle),
                )
                list(client.do_action(pa_flight.Action("ClosePreparedStatement", close_any), options=opts))

                for type_url, body, expected_cols in (
                    ("type.googleapis.com/arrow.flight.protocol.sql.CommandGetCatalogs", b"", 1),
                    ("type.googleapis.com/arrow.flight.protocol.sql.CommandGetDbSchemas", b"", 2),
                    ("type.googleapis.com/arrow.flight.protocol.sql.CommandGetTables", _pb_bool(5, True), 5),
                    ("type.googleapis.com/arrow.flight.protocol.sql.CommandGetTables", _pb_bool(5, False), 4),
                    ("type.googleapis.com/arrow.flight.protocol.sql.CommandGetTableTypes", b"", 1),
                    ("type.googleapis.com/arrow.flight.protocol.sql.CommandGetSqlInfo", b"", 2),
                ):
                    cmd_any = _pb_any(type_url, body)
                    fi = client.get_flight_info(pa_flight.FlightDescriptor.for_command(cmd_any), options=opts)
                    tbl = client.do_get(fi.endpoints[0].ticket, options=opts).read_all()
                    assert tbl.num_columns == expected_cols
                    assert tbl.num_rows >= 1
            finally:
                client.close()

    asyncio.run(_run_flight_sql())


def test_native_flight_sql_adbc_interop(tmp_path: pathlib.Path) -> None:
    """Verify optional ADBC Flight SQL client interoperability over h2c and TLS when installed."""
    native = pytest.importorskip("vertebra.extensions.wire._native")
    if not hasattr(native, "FlightSqlServerHandle"):
        pytest.skip("vertebra.extensions.wire._native built without flight feature")
    pa = pytest.importorskip("pyarrow")
    adbc_dbapi = pytest.importorskip("adbc_driver_flightsql.dbapi")
    pytest.importorskip("cryptography")

    def _query(sql: str, _params_ipc: bytes | None, _principal: dict[str, Any]) -> Any:
        return pa.table({"id": [10, 20], "sql_echo": [sql, "ok"]})

    _, srv_cert_path, srv_key_path, ca_pem, _, _ = _generate_mtls_files(tmp_path)

    async def _run_adbc(use_tls: bool) -> None:
        cfg = (
            FlightConfig(
                host="127.0.0.1",
                port=0,
                tls=FlightTlsConfig(cert_path=str(srv_cert_path), key_path=str(srv_key_path)),
            )
            if use_tls
            else FlightConfig(host="127.0.0.1", port=0, enable_h2c=True)
        )
        server = FlightSqlServer(cfg, query_callback=_query)
        async with server as active:
            assert active.local_addr is not None
            _, port_str = active.local_addr.rsplit(":", 1)
            uri = f"grpc+tls://localhost:{port_str}" if use_tls else f"grpc+tcp://127.0.0.1:{port_str}"
            db_kwargs = {"adbc.flight.sql.client_option.tls_root_certs": ca_pem.decode()} if use_tls else {}
            with adbc_dbapi.connect(uri, db_kwargs=db_kwargs) as conn, conn.cursor() as cur:
                cur.execute("SELECT 1")
                assert cur.fetchall() == [(10, "SELECT 1"), (20, "ok")]

    asyncio.run(_run_adbc(use_tls=False))
    asyncio.run(_run_adbc(use_tls=True))
