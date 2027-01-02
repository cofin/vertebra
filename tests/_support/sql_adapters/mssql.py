"""Shared loopback TDS wire helpers for MSSQL adapter unit tests."""

import contextlib
import socket
import struct
import threading
import time
import uuid
from typing import Any

__all__ = (
    "LoopbackTdsServer",
    "TdsWireBuilder",
)


class TdsWireBuilder:
    """TDS 7.4 wire frame builder for deterministic loopback server responses."""

    @staticmethod
    def build_packet(pkt_type: int, status: int, payload: bytes) -> bytes:
        """Frame `payload` with an 8-byte TDS packet header."""
        total_len = 8 + len(payload)
        header = struct.pack(">BBHHBB", pkt_type, status, total_len, 0, 1, 0)
        return header + payload

    @classmethod
    def prelogin_not_sup_response(cls) -> bytes:
        """Build a `TabularResult` (`0x04`) Prelogin response with `ENCRYPT_NOT_SUP` (`0x02`)."""
        body = bytes(
            [
                0x00,
                0x00,
                0x10,
                0x00,
                0x06,
                0x01,
                0x00,
                0x16,
                0x00,
                0x01,
                0x02,
                0x00,
                0x17,
                0x00,
                0x01,
                0xFF,
                16,
                0,
                0x03,
                0xE8,
                0,
                0,
                0x02,
                0x00,
            ]
        )
        return cls.build_packet(0x04, 0x01, body)

    @staticmethod
    def _utf16_b_varchar(text: str) -> bytes:
        encoded = text.encode("utf-16-le")
        return struct.pack("B", len(text)) + encoded

    @staticmethod
    def _utf16_us_varchar(text: str) -> bytes:
        encoded = text.encode("utf-16-le")
        return struct.pack("<H", len(text)) + encoded

    @classmethod
    def loginack_token(cls) -> bytes:
        """Build a TDS 7.4 `LOGINACK` (`0xAD`) token."""
        prog = cls._utf16_b_varchar("Microsoft SQL Server")
        val = bytes([1, 0x74, 0x00, 0x00, 0x04]) + prog + bytes([0xE8, 0x03, 0x00, 0x10])
        return bytes([0xAD]) + struct.pack("<H", len(val)) + val

    @staticmethod
    def done_token(status: int, cur_cmd: int, rows: int) -> bytes:
        """Build a TDS `DONE` (`0xFD`) token."""
        return bytes([0xFD]) + struct.pack("<HHQ", status, cur_cmd, rows)

    @staticmethod
    def doneinproc_token(status: int, cur_cmd: int, rows: int) -> bytes:
        """Build a TDS `DONEINPROC` (`0xFF`) token."""
        return bytes([0xFF]) + struct.pack("<HHQ", status, cur_cmd, rows)

    @staticmethod
    def doneproc_token(status: int, cur_cmd: int, rows: int) -> bytes:
        """Build a TDS `DONEPROC` (`0xFE`) token."""
        return bytes([0xFE]) + struct.pack("<HHQ", status, cur_cmd, rows)

    @classmethod
    def error_token(cls, number: int, state: int, class_code: int, message: str) -> bytes:
        """Build a TDS `ERROR` (`0xAA`) token."""
        body = (
            struct.pack("<IBB", number, state, class_code)
            + cls._utf16_us_varchar(message)
            + cls._utf16_b_varchar("loopback-sql")
            + cls._utf16_b_varchar("sp_executesql")
            + struct.pack("<I", 1)
        )
        return bytes([0xAA]) + struct.pack("<H", len(body)) + body

    @classmethod
    def login_success_packet(cls) -> bytes:
        """Build a complete `LOGIN7` acknowledgement packet."""
        tokens = cls.loginack_token() + cls.done_token(0x0000, 0, 0)
        return cls.build_packet(0x04, 0x01, tokens)

    @classmethod
    def select_int_response(cls, col_name: str, value: int) -> bytes:
        """Build a single-column `Int4` result set packet."""
        tokens = (
            bytes([0x81])
            + struct.pack("<H", 1)
            + struct.pack("<IHB", 0, 0x08, 0x38)
            + cls._utf16_b_varchar(col_name)
            + bytes([0xD1])
            + struct.pack("<i", value)
            + cls.done_token(0x0010, 0xC1, 1)
        )
        return cls.build_packet(0x04, 0x01, tokens)

    @classmethod
    def select_items_response(cls, rows: list[tuple[int, str]]) -> bytes:
        """Build a two-column `(id: Int8, label: NVarchar)` result set packet."""
        colmeta = (
            bytes([0x81])
            + struct.pack("<H", 2)
            + struct.pack("<IHB", 0, 0x08, 0x7F)
            + cls._utf16_b_varchar("id")
            + struct.pack("<IHBH", 0, 0x08, 0xE7, 256)
            + bytes([0x09, 0x04, 0xD0, 0x00, 0x34])
            + cls._utf16_b_varchar("label")
        )
        row_tokens = bytearray()
        for item_id, label in rows:
            utf16 = label.encode("utf-16-le")
            row_tokens.append(0xD1)
            row_tokens.extend(struct.pack("<q", item_id))
            row_tokens.extend(struct.pack("<H", len(utf16)))
            row_tokens.extend(utf16)
        tokens = (
            colmeta + bytes(row_tokens) + cls.doneinproc_token(0x0010, 0xC1, len(rows)) + cls.doneproc_token(0, 0, 0)
        )
        return cls.build_packet(0x04, 0x01, tokens)

    @classmethod
    def select_int_nvarchar_response(cls, col1: str, col2: str, rows: list[tuple[int, str]]) -> bytes:
        """Build a two-column `(col1: Int4, col2: NVarchar)` result set packet."""
        colmeta = (
            bytes([0x81])
            + struct.pack("<H", 2)
            + struct.pack("<IHB", 0, 0x08, 0x38)
            + cls._utf16_b_varchar(col1)
            + struct.pack("<IHBH", 0, 0x08, 0xE7, 256)
            + bytes([0x09, 0x04, 0xD0, 0x00, 0x34])
            + cls._utf16_b_varchar(col2)
        )
        row_tokens = bytearray()
        for int_val, str_val in rows:
            utf16 = str_val.encode("utf-16-le")
            row_tokens.append(0xD1)
            row_tokens.extend(struct.pack("<i", int_val))
            row_tokens.extend(struct.pack("<H", len(utf16)))
            row_tokens.extend(utf16)
        tokens = (
            colmeta + bytes(row_tokens) + cls.doneinproc_token(0x0010, 0xC1, len(rows)) + cls.doneproc_token(0, 0, 0)
        )
        return cls.build_packet(0x04, 0x01, tokens)

    @classmethod
    def select_str_response(cls, col_name: str, value: str) -> bytes:
        """Build a single-column `NVarchar` result set packet."""
        colmeta = (
            bytes([0x81])
            + struct.pack("<H", 1)
            + struct.pack("<IHBH", 0, 0x08, 0xE7, 256)
            + bytes([0x09, 0x04, 0xD0, 0x00, 0x34])
            + cls._utf16_b_varchar(col_name)
        )
        utf16 = value.encode("utf-16-le")
        row_token = bytes([0xD1]) + struct.pack("<H", len(utf16)) + utf16
        tokens = colmeta + row_token + cls.doneinproc_token(0x0010, 0xC1, 1) + cls.doneproc_token(0, 0, 0)
        return cls.build_packet(0x04, 0x01, tokens)

    @classmethod
    def select_int_rows_response(cls, col_name: str, values: list[int]) -> bytes:
        """Build a single-column `Int4` result set packet with zero or more rows."""
        colmeta = (
            bytes([0x81]) + struct.pack("<H", 1) + struct.pack("<IHB", 0, 0x08, 0x38) + cls._utf16_b_varchar(col_name)
        )
        row_tokens = bytearray()
        for val in values:
            row_tokens.append(0xD1)
            row_tokens.extend(struct.pack("<i", val))
        tokens = (
            colmeta + bytes(row_tokens) + cls.doneinproc_token(0x0010, 0xC1, len(values)) + cls.doneproc_token(0, 0, 0)
        )
        return cls.build_packet(0x04, 0x01, tokens)

    @classmethod
    def multi_result_response(cls) -> bytes:
        """Build a packet containing two result sets to verify only the first is stored."""
        first_meta = (
            bytes([0x81]) + struct.pack("<H", 1) + struct.pack("<IHB", 0, 0x08, 0x38) + cls._utf16_b_varchar("first_id")
        )
        first_rows = bytes([0xD1]) + struct.pack("<i", 10) + bytes([0xD1]) + struct.pack("<i", 20)
        second_meta = (
            bytes([0x81])
            + struct.pack("<H", 1)
            + struct.pack("<IHB", 0, 0x08, 0x38)
            + cls._utf16_b_varchar("second_id")
        )
        second_rows = bytes([0xD1]) + struct.pack("<i", 99)
        tokens = (
            first_meta
            + first_rows
            + cls.doneinproc_token(0x0011, 0xC1, 2)
            + second_meta
            + second_rows
            + cls.doneinproc_token(0x0010, 0xC1, 1)
            + cls.doneproc_token(0, 0, 0)
        )
        return cls.build_packet(0x04, 0x01, tokens)

    @classmethod
    def select_typed_arrow_response(cls) -> bytes:
        """Build a 3-column (`Decimaln`, `Timen(7)`, `Guid`) TDS 7.4 result set with negatives and NULLs."""
        colmeta = (
            bytes([0x81])
            + struct.pack("<H", 3)
            + struct.pack("<IHBBBB", 0, 0x09, 0x6A, 17, 18, 4)
            + cls._utf16_b_varchar("amount")
            + struct.pack("<IHBB", 0, 0x09, 0x29, 7)
            + cls._utf16_b_varchar("event_time")
            + struct.pack("<IHBB", 0, 0x09, 0x24, 16)
            + cls._utf16_b_varchar("item_id")
        )
        u1 = uuid.UUID("01020304-0506-0708-090a-0b0c0d0e0f10")
        u2 = uuid.UUID("f1e2d3c4-b5a6-9788-7766-554433221100")

        rows_spec: list[tuple[tuple[int, int] | None, int | None, uuid.UUID | None]] = [
            ((1, 123_456_789), 452_961_234_567, u1),
            ((0, 98_765_432), 863_999_999_999, u2),
            (None, None, None),
        ]
        row_tokens = bytearray()
        for dec_val, ticks_100ns, uid in rows_spec:
            row_tokens.append(0xD1)
            if dec_val is None:
                row_tokens.append(0)
            else:
                sign, mag = dec_val
                row_tokens.extend(struct.pack("<BBI", 5, sign, mag))
            if ticks_100ns is None:
                row_tokens.append(0)
            else:
                row_tokens.extend(struct.pack("<BIB", 5, ticks_100ns & 0xFFFF_FFFF, ticks_100ns >> 32))
            if uid is None:
                row_tokens.append(0)
            else:
                row_tokens.append(16)
                row_tokens.extend(uid.bytes_le)

        tokens = (
            colmeta
            + bytes(row_tokens)
            + cls.doneinproc_token(0x0010, 0xC1, len(rows_spec))
            + cls.doneproc_token(0, 0, 0)
        )
        return cls.build_packet(0x04, 0x01, tokens)


class LoopbackTdsServer:
    """In-process TCP TDS 7.4 loopback server for exercising `SyncMSSQLDriver` and `AsyncMSSQLDriver`."""

    def __init__(
        self,
        *,
        reject_login_predicate: Any = None,
        close_after_query: bool = False,
        fail_begin: bool = False,
    ) -> None:
        self._sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._sock.bind(("127.0.0.1", 0))
        self._sock.listen(16)
        self.port: int = int(self._sock.getsockname()[1])
        self._stop = threading.Event()
        self._reject_login_predicate = reject_login_predicate
        self._close_after_query = close_after_query
        self.fail_begin = fail_begin
        self.release_slow = threading.Event()
        self.slow_started = threading.Event()
        self.committed_rows: list[int] = []
        self.received_logins: list[bytes] = []
        self.received_packet_types: list[int] = []
        self.received_payloads: list[tuple[int, bytes]] = []
        self.received_tx_requests: list[int] = []
        self._thread = threading.Thread(target=self._serve, daemon=True)
        self._thread.start()

    def has_wire_text(self, needle: str) -> bool:
        """Return whether ``needle`` appeared UTF-16-LE encoded in any received TDS payload."""
        raw = needle.encode("utf-16-le")
        return any(raw in payload for _, payload in self.received_payloads)

    @property
    def dsn(self) -> str:
        """Return the loopback `mssql://` DSN with `encrypt=not_supported`."""
        return f"mssql://sa:Passw0rd@127.0.0.1:{self.port}/master?encrypt=not_supported"

    def close(self) -> None:
        """Stop the accept loop and close the listening socket."""
        self._stop.set()
        with contextlib.suppress(OSError):
            self._sock.close()

    @staticmethod
    def _read_packet(conn: socket.socket) -> tuple[int, int, bytes] | None:
        header = bytearray()
        while len(header) < 8:
            chunk = conn.recv(8 - len(header))
            if not chunk:
                return None
            header.extend(chunk)
        pkt_type, status, total_len = struct.unpack(">BBH", header[:4])
        body_len = max(0, total_len - 8)
        body = bytearray()
        while len(body) < body_len:
            chunk = conn.recv(body_len - len(body))
            if not chunk:
                return None
            body.extend(chunk)
        return pkt_type, status, bytes(body)

    @classmethod
    def _read_message(cls, conn: socket.socket) -> tuple[int, bytes] | None:
        first = cls._read_packet(conn)
        if first is None:
            return None
        pkt_type, status, body = first
        full = bytearray(body)
        while (status & 0x01) == 0:
            nxt = cls._read_packet(conn)
            if nxt is None:
                return None
            _, status, body = nxt
            full.extend(body)
        return pkt_type, bytes(full)

    def _serve(self) -> None:
        while not self._stop.is_set():
            try:
                conn, _ = self._sock.accept()
            except OSError:
                break
            threading.Thread(target=self._handle_client, args=(conn,), daemon=True).start()

    def _handle_client(self, conn: socket.socket) -> None:
        with conn:
            pre = self._read_message(conn)
            if pre is None or pre[0] != 0x12:
                return
            conn.sendall(TdsWireBuilder.prelogin_not_sup_response())
            login = self._read_message(conn)
            if login is None or login[0] != 0x10:
                return
            self.received_logins.append(login[1])
            if self._reject_login_predicate is not None and self._reject_login_predicate(login[1]):
                err = TdsWireBuilder.error_token(18456, 1, 14, "Login failed for user 'entra_user'")
                done = TdsWireBuilder.done_token(0x0002, 0, 0)
                conn.sendall(TdsWireBuilder.build_packet(0x04, 0x01, err + done))
                return
            conn.sendall(TdsWireBuilder.login_success_packet())

            in_tx = False
            pending_rows: list[int] = []

            while not self._stop.is_set():
                msg = self._read_message(conn)
                if msg is None:
                    break
                pkt_type, payload = msg
                self.received_packet_types.append(pkt_type)
                self.received_payloads.append((pkt_type, payload))
                utf16_text = payload.decode("utf-16-le", errors="ignore")

                if pkt_type == 0x06:
                    conn.sendall(
                        TdsWireBuilder.build_packet(
                            0x04,
                            0x01,
                            TdsWireBuilder.done_token(0x0020, 0, 0),
                        )
                    )
                    continue

                if pkt_type == 0x07:
                    conn.sendall(
                        TdsWireBuilder.build_packet(
                            0x04,
                            0x01,
                            TdsWireBuilder.done_token(0x0010, 0xF0, 2),
                        )
                    )
                    continue

                if pkt_type == 0x0E:
                    req_type = struct.unpack("<H", payload[22:24])[0] if len(payload) >= 24 else 0
                    self.received_tx_requests.append(req_type)
                    if req_type == 5 and self.fail_begin:
                        err = TdsWireBuilder.error_token(3902, 1, 16, "BEGIN TRANSACTION failed")
                        done = TdsWireBuilder.done_token(0x0002, 0, 0)
                        conn.sendall(TdsWireBuilder.build_packet(0x04, 0x01, err + done))
                        continue
                    resp = bytearray()
                    if req_type == 5:
                        in_tx = True
                        resp.extend([0xE3, 11, 0, 8, 8])
                        resp.extend(struct.pack("<Q", 0x1122334455667788))
                        resp.append(0)
                    elif req_type == 7:
                        self.committed_rows.extend(pending_rows)
                        pending_rows.clear()
                        in_tx = False
                        resp.extend([0xE3, 11, 0, 9, 0, 8])
                        resp.extend(struct.pack("<Q", 0x1122334455667788))
                    elif req_type == 8:
                        pending_rows.clear()
                        in_tx = False
                        resp.extend([0xE3, 11, 0, 10, 0, 8])
                        resp.extend(struct.pack("<Q", 0x1122334455667788))
                    resp.extend(TdsWireBuilder.done_token(0x0000, 0, 0))
                    conn.sendall(TdsWireBuilder.build_packet(0x04, 0x01, bytes(resp)))
                    continue

                if "SELECT TOP 0" in utf16_text or "INSERT BULK" in utf16_text:
                    colmeta = (
                        bytes([0x81])
                        + struct.pack("<H", 2)
                        + struct.pack("<IHB", 0, 0x08, 0x7F)
                        + TdsWireBuilder._utf16_b_varchar("id")
                        + struct.pack("<IHBH", 0, 0x09, 0xE7, 256)
                        + bytes([0x09, 0x04, 0xD0, 0x00, 0x34])
                        + TdsWireBuilder._utf16_b_varchar("label")
                        + TdsWireBuilder.done_token(0x0000, 0, 0)
                    )
                    conn.sendall(TdsWireBuilder.build_packet(0x04, 0x01, colmeta))
                elif "SELECT 1 AS a, N'x' AS b" in utf16_text:
                    conn.sendall(TdsWireBuilder.select_int_nvarchar_response("a", "b", [(1, "x")]))
                elif "SELECT 1 AS a, 2 AS b" in utf16_text:
                    colmeta = (
                        bytes([0x81])
                        + struct.pack("<H", 2)
                        + struct.pack("<IHB", 0, 0x08, 0x38)
                        + TdsWireBuilder._utf16_b_varchar("a")
                        + struct.pack("<IHB", 0, 0x08, 0x38)
                        + TdsWireBuilder._utf16_b_varchar("b")
                    )
                    row_token = bytes([0xD1]) + struct.pack("<ii", 1, 2)
                    tokens = (
                        colmeta
                        + row_token
                        + TdsWireBuilder.doneinproc_token(0x0010, 0xC1, 1)
                        + TdsWireBuilder.doneproc_token(0, 0, 0)
                    )
                    conn.sendall(TdsWireBuilder.build_packet(0x04, 0x01, tokens))
                elif "SELECT 1 AS a" in utf16_text:
                    conn.sendall(TdsWireBuilder.select_int_response("a", 1))
                elif "SELECT @P1 AS a" in utf16_text:
                    conn.sendall(TdsWireBuilder.select_int_response("a", 5))
                elif "UPDATE two_rows" in utf16_text:
                    tokens = TdsWireBuilder.doneinproc_token(0x0010, 0xC1, 2) + TdsWireBuilder.doneproc_token(0, 0, 0)
                    conn.sendall(TdsWireBuilder.build_packet(0x04, 0x01, tokens))
                elif "SELECT 1 WHERE 1 = 0" in utf16_text:
                    conn.sendall(TdsWireBuilder.select_int_rows_response("c", []))
                elif "SELECT 'output' AS output" in utf16_text:
                    conn.sendall(TdsWireBuilder.select_str_response("output", "output"))
                elif "SELECT @P1 + @P2" in utf16_text:
                    conn.sendall(TdsWireBuilder.select_int_response("sum", 3))
                elif "CREATE TABLE #t" in utf16_text:
                    conn.sendall(TdsWireBuilder.build_packet(0x04, 0x01, TdsWireBuilder.done_token(0x0000, 0, 0)))
                elif "INSERT INTO #three" in utf16_text:
                    tokens = TdsWireBuilder.doneinproc_token(0x0010, 0xC1, 3) + TdsWireBuilder.doneproc_token(0, 0, 0)
                    conn.sendall(TdsWireBuilder.build_packet(0x04, 0x01, tokens))
                elif "OUTPUT inserted.id" in utf16_text:
                    conn.sendall(TdsWireBuilder.select_int_rows_response("id", [101, 102]))
                elif "SELECT_MULTI" in utf16_text:
                    conn.sendall(TdsWireBuilder.multi_result_response())
                elif "SELEC 1" in utf16_text:
                    err = TdsWireBuilder.error_token(102, 1, 15, "Incorrect syntax near 'SELEC'")
                    done = TdsWireBuilder.done_token(0x0002, 0xC1, 0)
                    conn.sendall(TdsWireBuilder.build_packet(0x04, 0x01, err + done))
                elif "INSERT INTO #lazy_t" in utf16_text:
                    if in_tx:
                        pending_rows.append(1)
                    else:
                        self.committed_rows.append(1)
                    tokens = TdsWireBuilder.doneinproc_token(0x0010, 0xC1, 1) + TdsWireBuilder.doneproc_token(0, 0, 0)
                    conn.sendall(TdsWireBuilder.build_packet(0x04, 0x01, tokens))
                elif "SELECT COUNT(*) AS cnt FROM #lazy_t" in utf16_text:
                    total = len(self.committed_rows) + len(pending_rows)
                    conn.sendall(TdsWireBuilder.select_int_response("cnt", total))
                elif "SLOW_CURSOR_HOLD" in utf16_text:
                    self.slow_started.set()
                    self.release_slow.wait(timeout=5.0)
                    conn.sendall(TdsWireBuilder.select_int_response("slow", 1))
                elif "SELECT 1" in utf16_text:
                    conn.sendall(TdsWireBuilder.select_int_response("probe", 1))
                    if self._close_after_query:
                        break
                elif "RAISE_DUP" in utf16_text:
                    err = TdsWireBuilder.error_token(2627, 1, 14, "Violation of PRIMARY KEY constraint")
                    done = TdsWireBuilder.done_token(0x0002, 0xC1, 0)
                    conn.sendall(TdsWireBuilder.build_packet(0x04, 0x01, err + done))
                elif "RAISE_DEADLOCK" in utf16_text:
                    err = TdsWireBuilder.error_token(1205, 51, 13, "Transaction was deadlocked")
                    done = TdsWireBuilder.done_token(0x0002, 0xC1, 0)
                    conn.sendall(TdsWireBuilder.build_packet(0x04, 0x01, err + done))
                elif "RAISE_LOCK_TIMEOUT" in utf16_text:
                    err = TdsWireBuilder.error_token(1222, 56, 16, "Lock request time out period exceeded")
                    done = TdsWireBuilder.done_token(0x0002, 0xC1, 0)
                    conn.sendall(TdsWireBuilder.build_packet(0x04, 0x01, err + done))
                elif "RAISE_SYNTAX" in utf16_text:
                    err = TdsWireBuilder.error_token(208, 1, 16, "Invalid object name 'missing_tbl'")
                    done = TdsWireBuilder.done_token(0x0002, 0xC1, 0)
                    conn.sendall(TdsWireBuilder.build_packet(0x04, 0x01, err + done))
                elif "SELECT_TYPED_ARROW" in utf16_text:
                    conn.sendall(TdsWireBuilder.select_typed_arrow_response())
                elif "SELECT_EMPTY" in utf16_text:
                    conn.sendall(TdsWireBuilder.select_items_response([]))
                elif "SELECT_ITEMS" in utf16_text:
                    conn.sendall(TdsWireBuilder.select_items_response([(1, "alpha"), (2, "beta")]))
                elif "WAIT_FOR_CANCEL" in utf16_text:
                    deadline = time.monotonic() + 2.0
                    while time.monotonic() < deadline:
                        nxt = self._read_message(conn)
                        if nxt is not None and nxt[0] == 0x06:
                            self.received_packet_types.append(0x06)
                            conn.sendall(
                                TdsWireBuilder.build_packet(
                                    0x04,
                                    0x01,
                                    TdsWireBuilder.done_token(0x0020, 0xC1, 0),
                                )
                            )
                            break
                else:
                    tokens = TdsWireBuilder.doneinproc_token(0x0010, 0xC1, 1) + TdsWireBuilder.doneproc_token(0, 0, 1)
                    conn.sendall(TdsWireBuilder.build_packet(0x04, 0x01, tokens))
