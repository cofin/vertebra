"""Shared sync and async readable/writable object storage file handles."""

import contextlib
import io
import warnings
from collections import deque
from collections.abc import AsyncIterator, Buffer, Iterator, Mapping
from typing import TYPE_CHECKING, Self, cast

if TYPE_CHECKING:
    from typing import TypedDict

    from vertebra.storage import AsyncObjectStore, SyncObjectStore
    from vertebra.storage._native import (
        AsyncMultipartUpload,
        AsyncStreamReader,
        SyncMultipartUpload,
        SyncStreamReader,
    )
    from vertebra.storage._native import ObjectMeta as NativeObjectMeta
    from vertebra.storage.config import PutResult

    class _MultipartKwargs(TypedDict):
        content_type: str | None
        attributes: dict[str, str] | None
        if_not_exists: bool
        if_match: str | None
        if_none_match: str | None
        checksum: bool
        expected_sha256: str | None
        expected_crc32c: str | None
        expected_md5: str | None
        kms_key_name: str | None


__all__ = (
    "AsyncReadableFile",
    "AsyncWritableFile",
    "SyncReadableFile",
    "SyncWritableFile",
)


class _ByteChunkQueue:
    """Linear-time FIFO byte buffer backed by a deque of immutable chunks and a head read offset."""

    __slots__ = ("_chunks", "_offset", "_size")

    def __init__(self) -> None:
        self._chunks: deque[bytes] = deque()
        self._offset = 0
        self._size = 0

    def __len__(self) -> int:
        return self._size

    def __bool__(self) -> bool:
        return self._size > 0

    def append(self, buf: Buffer) -> int:
        """Append bytes from any PEP 3118 buffer in O(len(buf)) time and return the byte count."""
        if type(buf) is bytes:
            count = len(buf)
            if count:
                self._chunks.append(buf)
                self._size += count
            return count
        with memoryview(buf) as view:
            count = view.nbytes
            if count:
                self._chunks.append(view.tobytes())
                self._size += count
        return count

    def take(self, size: int) -> bytes:
        """Pop and return up to ``size`` bytes from the front of the queue in linear time."""
        if size <= 0 or self._size == 0:
            return b""
        chunks, offset = self._chunks, self._offset
        remaining = min(size, self._size)
        head = chunks[0]
        avail = len(head) - offset
        if avail >= remaining:
            end = offset + remaining
            out = head if offset == 0 and end == len(head) else head[offset:end]
            if end == len(head):
                chunks.popleft()
                self._offset = 0
            else:
                self._offset = end
            self._size -= remaining
            return out
        parts: list[bytes] = []
        taken = 0
        while taken < remaining:
            head = chunks[0]
            avail = len(head) - offset
            need = remaining - taken
            if avail <= need:
                parts.append(head if offset == 0 else head[offset:])
                chunks.popleft()
                offset = 0
                taken += avail
            else:
                parts.append(head[offset : offset + need])
                offset += need
                taken += need
        self._offset = offset
        self._size -= taken
        return b"".join(parts)

    def drain_into(self, out: list[bytes]) -> None:
        """Move all currently buffered chunks into ``out`` and reset the queue."""
        if self._size == 0:
            return
        head = self._chunks.popleft()
        out.append(head if self._offset == 0 else head[self._offset :])
        if self._chunks:
            out.extend(self._chunks)
            self._chunks.clear()
        self._offset = 0
        self._size = 0

    def clear(self) -> None:
        """Discard all buffered chunks."""
        self._chunks.clear()
        self._offset = 0
        self._size = 0


class _ReadableFileMixin[
    StoreT: SyncObjectStore | AsyncObjectStore,
    ReaderT: SyncStreamReader | AsyncStreamReader,
]:
    """Shared cursor, range-seek, and read-ahead validation helpers for readable object handles."""

    if not TYPE_CHECKING:
        __slots__ = ()

    _buf: bytes
    _buf_start: int
    _chunk_size: int
    _closed: bool
    _expected_sha256: str | None
    _key: str
    _pos: int
    _read_ahead: int
    _size: int | None
    _store: StoreT
    _stream_buf: _ByteChunkQueue
    _stream_eof: bool
    _stream_reader: ReaderT | None

    @property
    def closed(self) -> bool:
        """Return True if the file handle has been closed."""
        return self._closed

    def readable(self) -> bool:
        """Return True indicating this stream supports reading."""
        return True

    def seekable(self) -> bool:
        """Return True indicating this stream supports random access seeking."""
        return True

    def writable(self) -> bool:
        """Return False indicating this stream is read-only."""
        return False

    def tell(self) -> int:
        """Return the current cursor byte offset."""
        self._ensure_open()
        return self._pos

    def seek(self, offset: int, whence: int = io.SEEK_SET) -> int:
        """Move the read cursor to a new byte offset and return the updated position."""
        self._ensure_open()
        if whence == io.SEEK_SET:
            target = offset
        elif whence == io.SEEK_CUR:
            target = self._pos + offset
        elif whence == io.SEEK_END:
            if self._size is None:
                raise ValueError(f"Seeking relative to SEEK_END on {type(self).__name__} requires known size")
            target = self._size + offset
        else:
            raise ValueError(f"Invalid whence value: {whence}")
        if target < 0:
            raise ValueError(f"Negative seek position: {target}")
        clamped = min(target, self._size) if self._size is not None else target
        if self._expected_sha256 is not None:
            if clamped not in {0, self._pos}:
                raise io.UnsupportedOperation(
                    "Random-access seek to non-zero offset is not supported when expected_sha256 is set"
                )
            if clamped == 0:
                reader, self._stream_reader = self._stream_reader, None
                if reader is not None:
                    reader.close()
                self._stream_buf.clear()
                self._stream_eof = False
        self._pos = clamped
        return self._pos

    def _init_readable(
        self,
        store: StoreT,
        key: str,
        *,
        size: int | None,
        chunk_size: int,
        read_ahead: int,
        expected_sha256: str | None,
    ) -> None:
        if chunk_size < 1:
            raise ValueError("chunk_size must be >= 1")
        if read_ahead < 0:
            raise ValueError("read_ahead must be >= 0")
        store._validate_expected_hex("expected_sha256", expected_sha256, 64)
        self._store = store
        self._key = key
        self._size = size
        self._chunk_size = chunk_size
        self._read_ahead = read_ahead
        self._expected_sha256 = expected_sha256
        self._buf = b""
        self._buf_start = 0
        self._pos = 0
        self._stream_buf = _ByteChunkQueue()
        self._stream_eof = False
        self._stream_reader = None
        self._closed = False

    def _validate_read_at(self, offset: int, length: int) -> None:
        self._ensure_open()
        if self._expected_sha256 is not None:
            raise io.UnsupportedOperation("Random-access read_at is not supported when expected_sha256 is set")
        if offset < 0 or length < 0:
            raise ValueError("offset and length must be non-negative")

    def _ensure_open(self) -> None:
        if self._closed:
            raise ValueError(f"I/O operation on closed {type(self).__name__}")

    def _detach_buffers(self) -> ReaderT | None:
        self._closed = True
        self._buf = b""
        self._stream_buf.clear()
        reader, self._stream_reader = self._stream_reader, None
        return reader

    def _open_stream_reader(self) -> ReaderT:
        if self._stream_reader is None:
            self._stream_reader = cast(
                "ReaderT",
                self._store._require_native().get_stream(
                    self._store._key(self._key),
                    chunk_size=self._chunk_size,
                    expected_sha256=self._expected_sha256,
                ),
            )
        return self._stream_reader

    def _plan_range_read(self, total_size: int, size: int | None) -> tuple[bytes | None, int, int]:
        """Return ``(cached_slice, fetch_len, return_len)`` for a range read against ``total_size``."""
        if size == 0 or self._pos >= total_size:
            return b"", 0, 0
        remaining = total_size - self._pos
        length = remaining if (size is None or size < 0) else min(size, remaining)
        if length <= 0:
            return b"", 0, 0
        offset = self._pos - self._buf_start
        if self._read_ahead == 0 or length >= self._read_ahead:
            return None, length, length
        if offset >= 0 and offset + length <= len(self._buf):
            data = self._buf[offset : offset + length]
            self._pos += len(data)
            return data, 0, 0
        return None, min(self._read_ahead, remaining), length

    def _commit_range_read(self, fetched: bytes, length: int) -> bytes:
        """Store a read-ahead window when applicable, advance cursor, and return ``length`` bytes."""
        if self._read_ahead == 0 or length >= self._read_ahead:
            self._pos += len(fetched)
            return fetched
        self._buf = fetched
        self._buf_start = self._pos
        data = fetched[:length]
        self._pos += len(data)
        return data


class SyncReadableFile(_ReadableFileMixin["SyncObjectStore", "SyncStreamReader"], io.RawIOBase):
    """Seekable synchronous read-only file-like object backed by SyncObjectStore range and stream reads."""

    __slots__ = (
        "_buf",
        "_buf_start",
        "_chunk_size",
        "_closed",
        "_expected_sha256",
        "_key",
        "_pos",
        "_read_ahead",
        "_size",
        "_store",
        "_stream_buf",
        "_stream_eof",
        "_stream_reader",
    )

    def __init__(
        self,
        store: "SyncObjectStore",
        key: str,
        *,
        size: int | None = None,
        chunk_size: int = 65536,
        read_ahead: int = 4_194_304,
        expected_sha256: str | None = None,
    ) -> None:
        super().__init__()
        self._init_readable(
            store, key, size=size, chunk_size=chunk_size, read_ahead=read_ahead, expected_sha256=expected_sha256
        )
        self._size = store.head(key).size if size is None else size

    @property
    def size(self) -> int:
        """Return total object byte size."""
        if self._size is None:
            msg = "Readable object size is not initialized"
            raise RuntimeError(msg)
        return self._size

    def __enter__(self) -> Self:
        """Enter the context manager and return self."""
        return self

    def __exit__(self, exc_type: object, exc_val: object, exc_tb: object) -> None:
        """Close the handle when exiting the context manager."""
        _ = (exc_type, exc_val, exc_tb)
        self.close()

    def __iter__(self) -> Iterator[bytes]:
        """Yield byte chunks from the current cursor position to EOF without buffering the full object."""
        self._ensure_open()
        if self._pos == 0 and self._expected_sha256 is None:
            for buf in self._store.get_stream(self._key, chunk_size=self._chunk_size):
                self._ensure_open()
                chunk = bytes(buf)
                if chunk:
                    self._pos += len(chunk)
                    yield chunk
            return
        while chunk := self.read(self._chunk_size):
            yield chunk

    def read(self, size: int | None = -1) -> bytes:
        """Read up to size bytes starting at the current cursor position."""
        self._ensure_open()
        if self._expected_sha256 is not None:
            return self._read_verified(size)
        cached, fetch_len, length = self._plan_range_read(self.size, size)
        if cached is not None:
            return cached
        return self._commit_range_read(self._store.get_range(self._key, self._pos, fetch_len), length)

    def readinto(self, b: Buffer) -> int:
        """Read bytes directly into a writable buffer and return the byte count."""
        self._ensure_open()
        view = memoryview(b).cast("B")
        if len(view) == 0:
            return 0
        data = self.read(len(view))
        count = len(data)
        view[:count] = data
        return count

    def read_at(self, offset: int, length: int) -> bytes:
        """Read length bytes at offset without mutating the stream cursor or read-ahead window."""
        self._validate_read_at(offset, length)
        total_size = self.size
        if offset >= total_size or length == 0:
            return b""
        return self._store.get_range(self._key, offset, min(length, total_size - offset))

    def close(self) -> None:
        """Mark the file handle as closed and release the read-ahead window."""
        reader = self._detach_buffers()
        if reader is not None:
            reader.close()
        super().close()

    def _read_verified(self, size: int | None) -> bytes:
        if size == 0 or self._stream_eof:
            return b""
        reader = self._open_stream_reader()
        if size is None or size < 0:
            chunks: list[bytes] = []
            self._stream_buf.drain_into(chunks)
            while (buf := reader.next_chunk()) is not None:
                chunks.append(bytes(buf))
            self._stream_eof = True
            data = b"".join(chunks)
            self._pos += len(data)
            return data
        while len(self._stream_buf) < size:
            buf = reader.next_chunk()
            if buf is None:
                self._stream_eof = True
                break
            self._stream_buf.append(buf)
        data = self._stream_buf.take(size)
        if not self._stream_buf and not self._stream_eof and self._pos + len(data) >= self.size:
            while (extra := reader.next_chunk()) is not None:
                self._stream_buf.append(extra)
            if not self._stream_buf:
                self._stream_eof = True
        self._pos += len(data)
        return data


class AsyncReadableFile(_ReadableFileMixin["AsyncObjectStore", "AsyncStreamReader"]):
    """Seekable asynchronous read-only stream backed by AsyncObjectStore range and stream reads."""

    __slots__ = (
        "_buf",
        "_buf_start",
        "_chunk_size",
        "_closed",
        "_expected_sha256",
        "_key",
        "_pos",
        "_read_ahead",
        "_size",
        "_store",
        "_stream_buf",
        "_stream_eof",
        "_stream_reader",
    )

    def __init__(
        self,
        store: "AsyncObjectStore",
        key: str,
        *,
        size: int | None = None,
        chunk_size: int = 65536,
        read_ahead: int = 4_194_304,
        expected_sha256: str | None = None,
    ) -> None:
        self._init_readable(
            store, key, size=size, chunk_size=chunk_size, read_ahead=read_ahead, expected_sha256=expected_sha256
        )

    @property
    def size(self) -> int | None:
        """Return total object byte size when resolved."""
        return self._size

    async def __aenter__(self) -> Self:
        """Enter the async context manager and return self."""
        return self

    async def __aexit__(self, exc_type: object, exc_val: object, exc_tb: object) -> None:
        """Close the handle when exiting the async context manager."""
        _ = (exc_type, exc_val, exc_tb)
        await self.aclose()

    async def __aiter__(self) -> AsyncIterator[bytes]:
        """Asynchronously yield byte chunks from the current cursor position to EOF."""
        self._ensure_open()
        if self._pos == 0 and self._expected_sha256 is None:
            async for buf in self._store.get_stream(self._key, chunk_size=self._chunk_size):
                self._ensure_open()
                chunk = bytes(buf)
                if chunk:
                    self._pos += len(chunk)
                    yield chunk
            if self._size is None:
                self._size = self._pos
            return
        while chunk := await self.read(self._chunk_size):
            yield chunk

    async def read(self, size: int | None = -1) -> bytes:
        """Asynchronously read up to size bytes starting at the current cursor position."""
        self._ensure_open()
        if self._expected_sha256 is not None:
            return await self._read_verified(size)
        if size == 0:
            return b""
        total_size = await self._ensure_size()
        cached, fetch_len, length = self._plan_range_read(total_size, size)
        if cached is not None:
            return cached
        return self._commit_range_read(await self._store.get_range(self._key, self._pos, fetch_len), length)

    async def readinto(self, b: Buffer) -> int:
        """Asynchronously read bytes into a writable buffer and return the byte count."""
        self._ensure_open()
        view = memoryview(b).cast("B")
        if len(view) == 0:
            return 0
        data = await self.read(len(view))
        count = len(data)
        view[:count] = data
        return count

    async def read_at(self, offset: int, length: int) -> bytes:
        """Asynchronously read length bytes at offset without mutating the stream cursor or read-ahead window."""
        self._validate_read_at(offset, length)
        if length == 0:
            return b""
        total_size = await self._ensure_size()
        if offset >= total_size:
            return b""
        return await self._store.get_range(self._key, offset, min(length, total_size - offset))

    async def aclose(self) -> None:
        """Asynchronously close any active native stream reader and mark the file handle closed."""
        reader = self._detach_buffers()
        if reader is not None:
            await reader.aclose()

    def close(self) -> None:
        """Close any active native stream reader and mark the file handle as closed."""
        reader = self._detach_buffers()
        if reader is not None:
            reader.close()

    async def _ensure_size(self) -> int:
        if self._size is None:
            self._size = (await self._store.head(self._key)).size
        return self._size

    async def _read_verified(self, size: int | None) -> bytes:
        if size == 0 or self._stream_eof:
            return b""
        reader = self._open_stream_reader()
        if size is None or size < 0:
            chunks: list[bytes] = []
            self._stream_buf.drain_into(chunks)
            while (buf := await reader.next_chunk()) is not None:
                chunks.append(bytes(buf))
            self._stream_eof = True
            data = b"".join(chunks)
            self._pos += len(data)
            if self._size is None:
                self._size = self._pos
            return data
        while len(self._stream_buf) < size:
            buf = await reader.next_chunk()
            if buf is None:
                self._stream_eof = True
                break
            self._stream_buf.append(buf)
        data = self._stream_buf.take(size)
        if (
            not self._stream_buf
            and self._size is not None
            and not self._stream_eof
            and self._pos + len(data) >= self._size
        ):
            while (extra := await reader.next_chunk()) is not None:
                self._stream_buf.append(extra)
            if not self._stream_buf:
                self._stream_eof = True
        self._pos += len(data)
        if self._stream_eof and self._size is None:
            self._size = self._pos
        return data


class _WritableFileMixin[
    StoreT: SyncObjectStore | AsyncObjectStore,
    UploadT: SyncMultipartUpload | AsyncMultipartUpload,
]:
    """Shared buffer setup, digest validation, and multipart-option packing for writable object handles."""

    if not TYPE_CHECKING:
        __slots__ = ()

    _buffer: _ByteChunkQueue
    _closed: bool
    _key: str
    _part_size: int
    _result: "PutResult | None"
    _store: StoreT
    _upload: UploadT | None
    _upload_kwargs: "_MultipartKwargs"
    _written: int

    @property
    def closed(self) -> bool:
        """Return True once the writer has been completed or aborted."""
        return self._closed

    @property
    def result(self) -> "PutResult | None":
        """Return the completed upload metadata, or None until a successful close."""
        return self._result

    def readable(self) -> bool:
        """Return False indicating this stream is write-only."""
        return False

    def seekable(self) -> bool:
        """Return False indicating this stream only appends."""
        return False

    def writable(self) -> bool:
        """Return True indicating this stream supports writing."""
        return True

    def tell(self) -> int:
        """Return the total number of bytes accepted by ``write``."""
        self._ensure_open()
        return self._written

    def _init_writable(
        self,
        store: StoreT,
        key: str,
        *,
        content_type: str | None,
        attributes: Mapping[str, str] | None,
        part_size: int,
        if_not_exists: bool,
        if_match: str | None,
        if_none_match: str | None,
        checksum: bool,
        expected_sha256: str | None,
        expected_crc32c: str | None,
        expected_md5: str | None,
        kms_key_name: str | None = None,
    ) -> None:
        self._closed = True
        self._upload = None
        if part_size <= 0:
            raise ValueError("part_size must be > 0")
        self._store = store
        self._key = store._key(key)
        store._validate_expected_digests(
            expected_sha256=expected_sha256, expected_crc32c=expected_crc32c, expected_md5=expected_md5
        )
        self._part_size = part_size
        self._upload_kwargs = {
            "content_type": content_type,
            "attributes": {str(k): str(v) for k, v in attributes.items()} if attributes is not None else None,
            "if_not_exists": if_not_exists,
            "if_match": if_match,
            "if_none_match": if_none_match,
            "checksum": checksum,
            "expected_sha256": expected_sha256,
            "expected_crc32c": expected_crc32c,
            "expected_md5": expected_md5,
            "kms_key_name": kms_key_name,
        }
        self._buffer = _ByteChunkQueue()
        self._written = 0
        self._result = None
        self._closed = False

    def _ensure_open(self) -> None:
        if self._closed:
            raise ValueError(f"I/O operation on closed {type(self).__name__}")

    def _append_buffer(self, b: Buffer) -> int:
        self._ensure_open()
        count = self._buffer.append(b)
        self._written += count
        return count

    def _detach_abort(self) -> UploadT | None:
        if self._closed:
            return None
        self._closed = True
        self._buffer.clear()
        upload, self._upload = self._upload, None
        return upload

    def _finalize_result(self, native_meta: "NativeObjectMeta") -> None:
        self._upload = None
        self._closed = True
        self._result = self._store._native_to_put_result(native_meta)


class SyncWritableFile(_WritableFileMixin["SyncObjectStore", "SyncMultipartUpload"], io.RawIOBase):
    """Write-only synchronous stream uploading buffered ``part_size`` slices through a native multipart upload."""

    __slots__ = (
        "_buffer",
        "_closed",
        "_key",
        "_part_size",
        "_result",
        "_store",
        "_upload",
        "_upload_kwargs",
        "_written",
    )

    def __init__(
        self,
        store: "SyncObjectStore",
        key: str,
        *,
        content_type: str | None = None,
        attributes: Mapping[str, str] | None = None,
        part_size: int = 8_388_608,
        if_not_exists: bool = False,
        if_match: str | None = None,
        if_none_match: str | None = None,
        checksum: bool = False,
        expected_sha256: str | None = None,
        expected_crc32c: str | None = None,
        expected_md5: str | None = None,
        kms_key_name: str | None = None,
    ) -> None:
        super().__init__()
        self._init_writable(
            store,
            key,
            content_type=content_type,
            attributes=attributes,
            part_size=part_size,
            if_not_exists=if_not_exists,
            if_match=if_match,
            if_none_match=if_none_match,
            checksum=checksum,
            expected_sha256=expected_sha256,
            expected_crc32c=expected_crc32c,
            expected_md5=expected_md5,
            kms_key_name=kms_key_name,
        )

    def __enter__(self) -> Self:
        """Enter the context manager and return self."""
        return self

    def __exit__(self, exc_type: object, exc_val: object, exc_tb: object) -> None:
        """Complete the upload on success or abort when an exception escapes."""
        _ = (exc_val, exc_tb)
        if exc_type is None:
            self.close()
        else:
            self.abort()

    def __del__(self) -> None:
        """Abort an unclosed upload on collection so a partial object is never committed."""
        if not self._closed:
            with contextlib.suppress(Exception):
                self.abort()

    def write(self, b: Buffer, /) -> int:
        """Copy a buffer into the rolling part buffer, upload every full part, and return the byte count."""
        count = self._append_buffer(b)
        try:
            while len(self._buffer) >= self._part_size:
                self._ensure_upload().write_part(self._buffer.take(self._part_size))
        except BaseException:
            self.abort()
            raise
        return count

    def close(self) -> None:
        """Upload the buffered tail and complete the multipart upload, aborting if completion fails."""
        if self._closed:
            return
        try:
            upload = self._ensure_upload()
            if self._buffer:
                upload.write_part(self._buffer.take(self._part_size))
            native_meta = upload.complete()
        except BaseException:
            self.abort()
            raise
        self._finalize_result(native_meta)
        super().close()

    def abort(self) -> None:
        """Discard buffered bytes and abort the multipart upload without committing an object."""
        if self._closed:
            return
        upload = self._detach_abort()
        if upload is not None:
            with contextlib.suppress(Exception):
                upload.abort()
        super().close()

    def _ensure_upload(self) -> "SyncMultipartUpload":
        if self._upload is None:
            self._upload = self._store._require_native().create_multipart(self._key, **self._upload_kwargs)
        return self._upload


class AsyncWritableFile(_WritableFileMixin["AsyncObjectStore", "AsyncMultipartUpload"]):
    """Write-only asynchronous stream uploading buffered ``part_size`` slices through a native multipart upload."""

    __slots__ = (
        "_buffer",
        "_closed",
        "_key",
        "_part_size",
        "_result",
        "_store",
        "_upload",
        "_upload_kwargs",
        "_written",
    )

    def __init__(
        self,
        store: "AsyncObjectStore",
        key: str,
        *,
        content_type: str | None = None,
        attributes: Mapping[str, str] | None = None,
        part_size: int = 8_388_608,
        if_not_exists: bool = False,
        if_match: str | None = None,
        if_none_match: str | None = None,
        checksum: bool = False,
        expected_sha256: str | None = None,
        expected_crc32c: str | None = None,
        expected_md5: str | None = None,
        kms_key_name: str | None = None,
    ) -> None:
        self._init_writable(
            store,
            key,
            content_type=content_type,
            attributes=attributes,
            part_size=part_size,
            if_not_exists=if_not_exists,
            if_match=if_match,
            if_none_match=if_none_match,
            checksum=checksum,
            expected_sha256=expected_sha256,
            expected_crc32c=expected_crc32c,
            expected_md5=expected_md5,
            kms_key_name=kms_key_name,
        )

    async def __aenter__(self) -> Self:
        """Enter the async context manager and return self."""
        return self

    async def __aexit__(self, exc_type: object, exc_val: object, exc_tb: object) -> None:
        """Complete the upload on success or abort when an exception escapes."""
        _ = (exc_val, exc_tb)
        if exc_type is None:
            await self.aclose()
        else:
            await self.abort()

    def __del__(self) -> None:
        """Warn when an open writer is collected, since a finalizer cannot await the native abort."""
        if not self._closed:
            warnings.warn(
                f"AsyncWritableFile for {self._key!r} was garbage collected without aclose() or abort(); "
                "the multipart upload was never completed or aborted",
                ResourceWarning,
                stacklevel=2,
                source=self,
            )

    async def flush(self) -> None:
        """Validate that the writer is open; buffered bytes stay pending until a full part or ``aclose()``."""
        self._ensure_open()

    async def write(self, b: Buffer, /) -> int:
        """Copy a buffer into the rolling part buffer, upload every full part, and return the byte count."""
        count = self._append_buffer(b)
        try:
            while len(self._buffer) >= self._part_size:
                upload = await self._ensure_upload()
                await upload.write_part(self._buffer.take(self._part_size))
        except BaseException:
            await self.abort()
            raise
        return count

    async def aclose(self) -> "PutResult | None":
        """Upload the buffered tail, complete the multipart upload, and return its metadata."""
        if self._closed:
            return self._result
        try:
            upload = await self._ensure_upload()
            if self._buffer:
                await upload.write_part(self._buffer.take(self._part_size))
            native_meta = await upload.complete()
        except BaseException:
            await self.abort()
            raise
        self._finalize_result(native_meta)
        return self._result

    async def abort(self) -> None:
        """Discard buffered bytes and abort the multipart upload without committing an object."""
        upload = self._detach_abort()
        if upload is not None:
            with contextlib.suppress(Exception):
                await upload.abort()

    async def _ensure_upload(self) -> "AsyncMultipartUpload":
        if self._upload is None:
            upload: AsyncMultipartUpload = await self._store._require_native().create_multipart(
                self._key, **self._upload_kwargs
            )
            self._upload = upload
            return upload
        return self._upload
