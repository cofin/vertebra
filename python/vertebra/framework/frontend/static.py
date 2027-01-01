"""Native static file and SPA serving plugins with Rust offload emission and Python fallback."""

import html
import os
import re
import urllib.parse
from collections.abc import Callable, Generator, Iterator, Mapping, Sequence
from pathlib import Path
from typing import TYPE_CHECKING, Any, BinaryIO, ClassVar, Final, Literal

import msgspec

from vertebra._vertebra import Headers, Request, Response
from vertebra.framework.exceptions import NotFoundException
from vertebra.framework.frontend.assets import (
    AssetManifest,
    EarlyHintsSpec,
    is_fingerprinted_asset,
    is_protected_build_metadata_path,
)
from vertebra.framework.plugins import InitPlugin
from vertebra.framework.routing.negotiation import rank_accepted_encodings
from vertebra.framework.routing.router import Route
from vertebra.server.offload import PENDING_STREAM, StaticMountOffloadSpec, register_middleware_stream_response
from vertebra.utils.concurrency import run_sync
from vertebra.utils.weak_cache import CopyOnWriteBoundedCache

if TYPE_CHECKING:
    from vertebra.framework.app import Vertebra
    from vertebra.framework.config import AppConfig
    from vertebra.framework.middleware.pipeline import NextHandler

__all__ = (
    "SPAConfig",
    "SPAPlugin",
    "StaticFilesConfig",
    "StaticFilesPlugin",
)

_ROOT_ID_RE = re.compile(r"[A-Za-z][A-Za-z0-9:._-]*")

_SUPPORTED_ENCODINGS: tuple[str, ...] = ("zstd", "br", "gzip")

_ENCODING_SUFFIXES: dict[str, str] = {
    "zstd": ".zst",
    "br": ".br",
    "gzip": ".gz",
}

_MIME_TYPES: Final[dict[str, str]] = {
    ".html": "text/html; charset=utf-8",
    ".htm": "text/html; charset=utf-8",
    ".js": "application/javascript",
    ".mjs": "application/javascript",
    ".css": "text/css",
    ".json": "application/json",
    ".map": "application/json",
    ".webmanifest": "application/manifest+json",
    ".wasm": "application/wasm",
    ".txt": "text/plain; charset=utf-8",
    ".xml": "application/xml",
    ".svg": "image/svg+xml",
    ".png": "image/png",
    ".jpg": "image/jpeg",
    ".jpeg": "image/jpeg",
    ".gif": "image/gif",
    ".webp": "image/webp",
    ".avif": "image/avif",
    ".ico": "image/x-icon",
    ".woff2": "font/woff2",
    ".woff": "font/woff",
    ".ttf": "font/ttf",
    ".otf": "font/otf",
    ".mp4": "video/mp4",
    ".webm": "video/webm",
    ".mp3": "audio/mpeg",
    ".pdf": "application/pdf",
}


class _BlockedStaticPath(Exception):
    """Raised when a static path request violates traversal, symlink, or protected metadata rules."""


def _normalize_url_prefix(raw: str, *, field_name: str, owner: str = "StaticFilesConfig") -> str:
    """Validate and normalize a URL prefix to ``/`` or ``/<segments>`` without trailing slash."""
    if not raw or any(ch.isspace() for ch in raw):
        msg = f"{owner} {field_name} must be a non-empty URL path without whitespace, got {raw!r}"
        raise ValueError(msg)
    if "//" in raw or ".." in raw or "?" in raw or "#" in raw or "\x00" in raw:
        msg = f"{owner} {field_name} contains disallowed characters or segments: {raw!r}"
        raise ValueError(msg)
    stripped = raw.strip("/")
    return f"/{stripped}" if stripped else "/"


def _validate_index_file(index_file: str) -> str:
    """Validate that an SPA ``index_file`` is a clean relative path without traversal or NUL bytes."""
    if not index_file or index_file.strip() != index_file:
        msg = f"SPAConfig index_file must be a non-empty relative filename without surrounding whitespace, got {index_file!r}"
        raise ValueError(msg)
    if (
        index_file.startswith("/")
        or index_file.endswith("/")
        or "\\" in index_file
        or "\x00" in index_file
        or "//" in index_file
        or "?" in index_file
        or "#" in index_file
    ):
        msg = f"SPAConfig index_file must be a clean relative filename without leading slash, backslash, or NUL: {index_file!r}"
        raise ValueError(msg)
    for segment in index_file.split("/"):
        if not segment or segment in (".", "..") or ":" in segment:
            msg = f"SPAConfig index_file contains disallowed path segment: {index_file!r}"
            raise ValueError(msg)
    return index_file


def _normalize_exclude_prefixes(raw_excludes: Any, *, owner: str) -> tuple[str, ...]:
    """Validate and normalize a sequence of excluded URL prefixes."""
    if isinstance(raw_excludes, str):
        msg = f"{owner} exclude_prefixes must be a sequence of path prefixes, not a single string"
        raise TypeError(msg)
    return tuple(_normalize_url_prefix(prefix, field_name="exclude_prefixes", owner=owner) for prefix in raw_excludes)


def _validate_cache_ages(immutable_max_age: int, default_max_age: int, *, owner: str) -> None:
    """Validate that static cache max-age durations are non-negative."""
    if immutable_max_age < 0:
        msg = f"{owner} immutable_max_age must be >= 0"
        raise ValueError(msg)
    if default_max_age < 0:
        msg = f"{owner} default_max_age must be >= 0"
        raise ValueError(msg)


class StaticFilesConfig(msgspec.Struct, frozen=True, kw_only=True):
    """Immutable configuration for native static file serving and Rust offload."""

    path: str = "/static"
    directories: tuple[Path | str, ...] = ()
    html_mode: bool = False
    send_as_attachment: bool = False
    follow_symlinks: bool = False
    allow_dotfiles: bool = False
    headers: dict[str, str] = msgspec.field(default_factory=dict)
    exclude_prefixes: tuple[str, ...] = ()
    precompressed: bool = True
    immutable_max_age: int = 31_536_000
    default_max_age: int = 0

    def __post_init__(self) -> None:
        """Validate path prefixes, coerce directories, and enforce cache duration bounds."""
        msgspec.structs.force_setattr(self, "path", _normalize_url_prefix(self.path, field_name="path"))
        raw_dirs: Any = self.directories
        if isinstance(raw_dirs, (str, Path)):
            msg = "StaticFilesConfig directories must be a sequence of directory paths, not a single path"
            raise TypeError(msg)
        coerced_dirs = tuple(Path(directory) for directory in raw_dirs)
        if not coerced_dirs:
            msg = "StaticFilesConfig directories must contain at least one directory"
            raise ValueError(msg)
        msgspec.structs.force_setattr(self, "directories", coerced_dirs)
        msgspec.structs.force_setattr(
            self,
            "exclude_prefixes",
            _normalize_exclude_prefixes(self.exclude_prefixes, owner="StaticFilesConfig"),
        )
        _validate_cache_ages(self.immutable_max_age, self.default_max_age, owner="StaticFilesConfig")

    def to_offload_spec(self) -> StaticMountOffloadSpec:
        """Convert this configuration into a framework-neutral Rust static mount offload spec."""
        return StaticMountOffloadSpec(
            path_prefix=self.path,
            directories=tuple(str(Path(d).resolve()) for d in self.directories),
            html_mode=self.html_mode,
            send_as_attachment=self.send_as_attachment,
            headers=dict(self.headers),
            follow_symlinks=self.follow_symlinks,
            allow_dotfiles=self.allow_dotfiles,
            exclude_prefixes=self.exclude_prefixes,
            precompressed=self.precompressed,
            immutable_max_age=self.immutable_max_age,
            default_max_age=self.default_max_age,
        )


def _match_prefix(req_path: str, prefix: str) -> str | None:
    """Match ``req_path`` against ``prefix`` at a segment boundary and return the relative path."""
    if not req_path.startswith("/"):
        return None
    if prefix == "/":
        return req_path[1:]
    if req_path == prefix:
        return ""
    if req_path.startswith(f"{prefix}/"):
        return req_path[len(prefix) + 1 :]
    return None


def _is_excluded(req_path: str, exclude_prefixes: tuple[str, ...]) -> bool:
    """Return True when ``req_path`` matches any exclusion prefix at a segment boundary."""
    return any(_match_prefix(req_path, prefix) is not None for prefix in exclude_prefixes)


def _canonical_static_path(prefix: str, normalized_rel: str) -> str:
    """Build the canonical decoded URL path from a mount prefix and validated relative path."""
    if not normalized_rel:
        return prefix
    if prefix == "/":
        return f"/{normalized_rel}"
    return f"{prefix}/{normalized_rel}"


def _has_blocked_dotfile_segment(rel_path: str) -> bool:
    """Return True when any path segment starts with ``.`` other than a root-level ``.well-known`` segment."""
    return any(
        segment.startswith(".") and not (index == 0 and segment.lower() == ".well-known")
        for index, segment in enumerate(rel_path.split("/"))
    )


def _validate_and_decode_rel_path(raw_rel_path: str, *, allow_dotfiles: bool = False) -> str:
    """Validate both raw and percent-decoded relative static paths before filesystem resolution."""
    if "\x00" in raw_rel_path or "\\" in raw_rel_path:
        raise _BlockedStaticPath(raw_rel_path)
    raw_lower = raw_rel_path.lower()
    if "%00" in raw_lower or "%2f" in raw_lower or "%5c" in raw_lower:
        raise _BlockedStaticPath(raw_rel_path)
    if is_protected_build_metadata_path(raw_rel_path):
        raise _BlockedStaticPath(raw_rel_path)

    decoded = urllib.parse.unquote(raw_rel_path)
    if "\x00" in decoded or "\\" in decoded:
        raise _BlockedStaticPath(raw_rel_path)
    cleaned = decoded.strip("/")
    if not cleaned:
        return ""
    if len(cleaned) >= 2 and cleaned[0].isalpha() and cleaned[1] == ":":
        raise _BlockedStaticPath(raw_rel_path)
    for segment in cleaned.split("/"):
        if not segment or segment in (".", "..") or ":" in segment:
            raise _BlockedStaticPath(raw_rel_path)
    if not allow_dotfiles and _has_blocked_dotfile_segment(cleaned):
        raise _BlockedStaticPath(raw_rel_path)
    if is_protected_build_metadata_path(cleaned):
        raise _BlockedStaticPath(raw_rel_path)
    return cleaned


def _is_target_blocked_dotfile(real_path: Path, canonical_root: Path) -> bool:
    """Return True when a resolved filesystem path targets a dotfile outside root-level ``.well-known``."""
    try:
        rel_parts = real_path.relative_to(canonical_root).parts
    except ValueError:
        try:
            common_ancestor = Path(os.path.commonpath((canonical_root, real_path)))
            tail_parts = real_path.relative_to(common_ancestor).parts
        except ValueError:
            tail_parts = real_path.parts
        return any(part.startswith(".") for part in tail_parts)
    return any(
        part.startswith(".") and not (index == 0 and part.lower() == ".well-known")
        for index, part in enumerate(rel_parts)
    )


def _is_target_protected_metadata(real_path: Path, canonical_root: Path) -> bool:
    """Return True when a resolved filesystem path points to protected build metadata."""
    try:
        rel = real_path.relative_to(canonical_root).as_posix()
    except ValueError:
        if any(part.lower() == ".vertebra" for part in real_path.parts):
            return True
        if is_protected_build_metadata_path(real_path.name):
            return True
        parent_name = real_path.parent.name
        if parent_name and ":" not in parent_name:
            return is_protected_build_metadata_path(f"{parent_name}/{real_path.name}")
        return False
    return is_protected_build_metadata_path(rel)


def _resolve_safe_file(
    directories: tuple[Path, ...],
    rel_path: str,
    *,
    follow_symlinks: bool,
    allow_dotfiles: bool = False,
    pre_resolved: bool = False,
    pre_validated: bool = False,
) -> tuple[Path, Path, str, Path] | None:
    """Resolve a validated relative path against configured directories with symlink confinement."""
    normalized_rel = (
        rel_path if pre_validated else _validate_and_decode_rel_path(rel_path, allow_dotfiles=allow_dotfiles)
    )
    if not normalized_rel:
        return None
    for directory in directories:
        canonical_root = directory if pre_resolved else directory.resolve()
        logical_path = canonical_root / normalized_rel
        try:
            real_path = logical_path.resolve(strict=False)
        except (OSError, RuntimeError) as exc:
            raise _BlockedStaticPath(rel_path) from exc
        if not follow_symlinks and not real_path.is_relative_to(canonical_root):
            raise _BlockedStaticPath(rel_path)
        if not allow_dotfiles and _is_target_blocked_dotfile(real_path, canonical_root):
            raise _BlockedStaticPath(rel_path)
        if _is_target_protected_metadata(real_path, canonical_root):
            raise _BlockedStaticPath(rel_path)
        if real_path.is_file():
            return logical_path, real_path, normalized_rel, canonical_root
    return None


def _validate_sidecar_candidate(
    candidate: Path,
    canonical_root: Path,
    *,
    follow_symlinks: bool,
    allow_dotfiles: bool = False,
) -> Path | None:
    """Resolve and verify symlink confinement, dotfile policy, and protected metadata rules for a sidecar file."""
    if not candidate.exists() and not candidate.is_symlink():
        return None
    try:
        resolved = candidate.resolve(strict=False)
    except (OSError, RuntimeError):
        return None
    if not follow_symlinks and not resolved.is_relative_to(canonical_root):
        return None
    if not allow_dotfiles and _is_target_blocked_dotfile(resolved, canonical_root):
        return None
    if _is_target_protected_metadata(resolved, canonical_root):
        return None
    if resolved.is_file():
        return resolved
    return None


def _negotiate_sidecar(
    real_path: Path,
    logical_path: Path,
    canonical_root: Path,
    accept_encoding: str | None,
    *,
    follow_symlinks: bool = False,
    allow_dotfiles: bool = False,
) -> tuple[Path, str] | None:
    """Select the highest-priority accepted precompressed sidecar by RFC 9110 q-value and zstd > br > gzip order."""
    if not accept_encoding:
        return None
    for encoding in rank_accepted_encodings(accept_encoding, _SUPPORTED_ENCODINGS):
        suffix = _ENCODING_SUFFIXES[encoding]
        logical_candidate = Path(f"{logical_path}{suffix}")
        verified = _validate_sidecar_candidate(
            logical_candidate,
            canonical_root,
            follow_symlinks=follow_symlinks,
            allow_dotfiles=allow_dotfiles,
        )
        if verified is not None:
            return verified, encoding
        if follow_symlinks and real_path != logical_path:
            real_candidate = Path(f"{real_path}{suffix}")
            verified_real = _validate_sidecar_candidate(
                real_candidate,
                canonical_root,
                follow_symlinks=True,
                allow_dotfiles=allow_dotfiles,
            )
            if verified_real is not None:
                return verified_real, encoding
    return None


def _mime_type_for(path: Path) -> str:
    """Return the Content-Type for a static asset from the explicit extension table."""
    return _MIME_TYPES.get(path.suffix.lower(), "application/octet-stream")


def _normalize_etag(tag: str) -> str:
    """Strip weak ETag prefix and surrounding quotes for weak comparison."""
    cleaned = tag.strip()
    if cleaned.startswith(("W/", "w/")):
        cleaned = cleaned[2:].strip()
    if len(cleaned) >= 2 and cleaned[0] == '"' and cleaned[-1] == '"':
        cleaned = cleaned[1:-1]
    return cleaned


def _etag_matches(if_none_match: str, etag: str) -> bool:
    """Return True when ``if_none_match`` weak-matches ``etag``."""
    target = _normalize_etag(etag)
    if not target:
        return False
    for candidate in if_none_match.split(","):
        token = candidate.strip()
        if token == "*":
            return True
        if _normalize_etag(token) == target:
            return True
    return False


def _append_vary_token(existing: str | None, token: str) -> str:
    """Merge ``token`` into a comma-separated HTTP Vary header without duplicates."""
    if not existing:
        return token
    parts = [part.strip() for part in existing.split(",") if part.strip()]
    lowered = {part.lower() for part in parts}
    if "*" in lowered or token.lower() in lowered:
        return existing
    return ", ".join([*parts, token])


def _parse_byte_range(
    header_value: str,
    file_size: int,
) -> tuple[int, int] | Literal["unsatisfiable"] | None:
    """Parse a single HTTP byte ``Range`` header against ``file_size``.

    Returns:
        ``(start, end)`` inclusive bounds for ``206 Partial Content``,
        ``"unsatisfiable"`` for ``416 Range Not Satisfiable``, or ``None`` when
        the header uses a non-``bytes`` unit, multiple ranges, or malformed syntax
        and should be ignored per RFC 9110 §14.1.2.
    """
    stripped = header_value.strip()
    if "=" not in stripped:
        return None
    unit, _, spec = stripped.partition("=")
    if unit.strip().lower() != "bytes":
        return None
    range_spec = spec.strip()
    if not range_spec or "," in range_spec or "-" not in range_spec:
        return None
    start_str, _, end_str = range_spec.partition("-")
    if not start_str and not end_str:
        return None
    if start_str and not (start_str.isascii() and start_str.isdigit()):
        return None
    if end_str and not (end_str.isascii() and end_str.isdigit()):
        return None
    if file_size <= 0:
        return "unsatisfiable"
    if not start_str:
        suffix_len = int(end_str)
        if suffix_len == 0:
            return "unsatisfiable"
        return max(0, file_size - suffix_len), file_size - 1
    start = int(start_str)
    if start >= file_size:
        return "unsatisfiable"
    if not end_str:
        return start, file_size - 1
    end = int(end_str)
    if start > end:
        return "unsatisfiable"
    return start, min(end, file_size - 1)


class _FileRangeStream(Generator[bytes, None, None]):
    """Chunked binary file generator backed by an eagerly opened file handle."""

    __slots__ = ("_chunk_size", "_fh", "_remaining")

    def __init__(self, fh: BinaryIO, length: int, chunk_size: int = 65536) -> None:
        self._fh = fh
        self._remaining = length
        self._chunk_size = chunk_size

    def send(self, value: None) -> bytes:
        del value
        if self._remaining <= 0 or self._fh.closed:
            self.close()
            raise StopIteration
        chunk = self._fh.read(min(self._chunk_size, self._remaining))
        if not chunk:
            self.close()
            raise StopIteration
        self._remaining -= len(chunk)
        return chunk

    def throw(
        self,
        typ: Any,
        val: Any = None,
        tb: Any = None,
    ) -> bytes:
        self.close()
        if val is None:
            if isinstance(typ, BaseException):
                raise typ.with_traceback(tb) if tb is not None else typ
            raise typ()
        if isinstance(val, BaseException):
            raise val.with_traceback(tb) if tb is not None else val
        exc = typ(val)
        raise exc.with_traceback(tb) if tb is not None else exc

    def close(self) -> None:
        if not self._fh.closed:
            self._fh.close()


def _stream_file_range(
    path: Path,
    start: int,
    length: int,
    chunk_size: int = 65536,
) -> Iterator[bytes]:
    """Open ``path`` eagerly and yield bounded byte chunks covering ``[start, start + length)``."""
    fh = path.open("rb")
    if length <= 0:
        fh.close()
        return iter(())
    try:
        if start > 0:
            fh.seek(start)
    except Exception:
        fh.close()
        raise
    return _FileRangeStream(fh, length, chunk_size=chunk_size)


_SPA_SHELL_CACHE_MAX = 64
_SPA_SHELL_CACHE_MAX_BYTES = 512 * 1024
_SPA_SHELL_CACHE: CopyOnWriteBoundedCache[tuple[Path, int, int, int, int, str | None], tuple[bytes, str]] = (
    CopyOnWriteBoundedCache(maxsize=_SPA_SHELL_CACHE_MAX)
)
_PRELOAD_ERROR_RECOVERY_SCRIPT: Final[str] = (
    "window.addEventListener('vite:preloadError',function(e){"
    "if(e.defaultPrevented)return;"
    "var k='__vertebra_preload_reload_at',n=Date.now(),l=0,p=null;"
    "try{p=sessionStorage.getItem(k);l=Number(p||'0');}catch(_){return;}"
    "if(!l||Math.abs(n-l)>10000){"
    "try{sessionStorage.setItem(k,String(n));}catch(_){return;}"
    "try{window.location.reload();e.preventDefault();}catch(_){"
    "try{p!==null?sessionStorage.setItem(k,p):sessionStorage.removeItem(k);}catch(__){}"
    "}"
    "}});"
)


def _build_static_headers(
    config: "StaticFilesConfig | SPAConfig",
    logical_path: Path,
    rel_path: str,
    etag: str,
    content_encoding: str | None,
    *,
    allow_immutable: bool,
    vary_accept: bool = False,
) -> dict[str, str]:
    """Assemble response headers for a static asset or cached SPA index shell."""
    if allow_immutable and is_fingerprinted_asset(rel_path):
        cache_control = f"public, max-age={config.immutable_max_age}, immutable"
    elif config.default_max_age > 0:
        cache_control = f"public, max-age={config.default_max_age}"
    else:
        cache_control = "public, max-age=0, must-revalidate"

    header_map: dict[str, str] = {
        "content-type": _mime_type_for(logical_path),
        "etag": etag,
        "cache-control": cache_control,
        "accept-ranges": "bytes",
    }
    if config.precompressed:
        header_map["vary"] = "Accept-Encoding"
    if vary_accept:
        existing_vary = header_map.get("vary")
        header_map["vary"] = _append_vary_token(existing_vary, "Accept") if existing_vary else "Accept"
    if content_encoding is not None:
        header_map["content-encoding"] = content_encoding
    if isinstance(config, StaticFilesConfig) and config.send_as_attachment:
        safe_name = logical_path.name.replace("\\", "_").replace('"', "_")
        header_map["content-disposition"] = f'attachment; filename="{safe_name}"'

    for raw_name, raw_value in config.headers.items():
        lower_name = raw_name.strip().lower()
        if not lower_name:
            continue
        if lower_name == "vary":
            merged_vary = raw_value
            if config.precompressed:
                merged_vary = _append_vary_token(merged_vary, "Accept-Encoding")
            if vary_accept:
                merged_vary = _append_vary_token(merged_vary, "Accept")
            header_map["vary"] = merged_vary
        else:
            header_map[lower_name] = raw_value
    return header_map


def _format_etag(file_size: int, mtime_secs: int, content_encoding: str | None) -> str:
    """Format a weak HTTP ETag from file size, mtime seconds, and optional content encoding."""
    if content_encoding is not None:
        return f'W/"{file_size:x}-{mtime_secs:x}-{content_encoding}"'
    return f'W/"{file_size:x}-{mtime_secs:x}"'


def _finalize_stream_response(
    result: "Response | tuple[int, list[tuple[str, str]], Iterator[bytes]]",
    request_id: int,
) -> Response:
    """Register a deferred file stream on the event loop or return an already-built ``Response``."""
    if isinstance(result, Response):
        return result
    status_code, headers, stream = result
    try:
        return register_middleware_stream_response(status_code, headers, stream, request_id)
    except BaseException:
        if isinstance(stream, _FileRangeStream):
            stream.close()
        raise


def _prepare_file_response(
    request: Request,
    logical_path: Path,
    real_path: Path,
    rel_path: str,
    *,
    config: "StaticFilesConfig | SPAConfig",
    canonical_root: Path,
    allow_immutable: bool = True,
    cache_small_body: bool = False,
    vary_accept: bool = False,
    defer_stream: bool = False,
) -> "Response | tuple[int, list[tuple[str, str]], Iterator[bytes]]":
    """Perform blocking stat/open/seek/cache work and either return a ``Response`` or a deferred stream tuple.

    Raises:
        NotFoundException: The asset disappears before it can be stat-ed or read.
    """
    served_path = real_path
    content_encoding: str | None = None

    if config.precompressed:
        sidecar = _negotiate_sidecar(
            real_path,
            logical_path,
            canonical_root,
            request.headers.get("accept-encoding"),
            follow_symlinks=config.follow_symlinks,
            allow_dotfiles=config.allow_dotfiles,
        )
        if sidecar is not None:
            served_path, content_encoding = sidecar

    try:
        stat_result = served_path.stat()
    except OSError as exc:
        raise NotFoundException from exc

    file_size = stat_result.st_size
    range_header = request.headers.get("range")
    cached_body: bytes | None = None
    etag: str | None = None

    use_shell_cache = cache_small_body and range_header is None and file_size <= _SPA_SHELL_CACHE_MAX_BYTES
    if use_shell_cache:
        cache_key = (
            served_path,
            stat_result.st_dev,
            stat_result.st_ino,
            stat_result.st_mtime_ns,
            file_size,
            content_encoding,
        )
        hit = _SPA_SHELL_CACHE.get(cache_key)
        if hit is not None:
            cached_body, etag = hit

    if etag is None:
        etag = _format_etag(file_size, max(0, int(stat_result.st_mtime)), content_encoding)

    header_map = _build_static_headers(
        config,
        logical_path,
        rel_path,
        etag,
        content_encoding,
        allow_immutable=allow_immutable,
        vary_accept=vary_accept,
    )

    if_none_match = request.headers.get("if-none-match")
    if if_none_match is not None and _etag_matches(if_none_match, etag):
        return Response(304, b"", list(header_map.items()), request.request_id)

    is_head = request.method.upper() == "HEAD"
    if cached_body is not None:
        header_map["content-length"] = str(len(cached_body))
        return Response(200, b"" if is_head else cached_body, list(header_map.items()), request.request_id)

    if use_shell_cache and not is_head:
        try:
            with served_path.open("rb") as fh:
                fd_stat = os.fstat(fh.fileno())
                if fd_stat.st_size <= _SPA_SHELL_CACHE_MAX_BYTES:
                    fd_key = (
                        served_path,
                        fd_stat.st_dev,
                        fd_stat.st_ino,
                        fd_stat.st_mtime_ns,
                        fd_stat.st_size,
                        content_encoding,
                    )
                    fd_hit = _SPA_SHELL_CACHE.get(fd_key)
                    if fd_hit is not None:
                        cached_body, fd_etag = fd_hit
                    else:
                        cached_body = fh.read()
                        fd_etag = _format_etag(fd_stat.st_size, max(0, int(fd_stat.st_mtime)), content_encoding)
                        if len(cached_body) == fd_stat.st_size:
                            _SPA_SHELL_CACHE.set(fd_key, (cached_body, fd_etag))
                else:
                    file_size = fd_stat.st_size
                    fd_etag = _format_etag(file_size, max(0, int(fd_stat.st_mtime)), content_encoding)
        except OSError as exc:
            raise NotFoundException from exc
        if fd_etag != etag:
            header_map["etag"] = fd_etag
            if if_none_match is not None and _etag_matches(if_none_match, fd_etag):
                return Response(304, b"", list(header_map.items()), request.request_id)
        if cached_body is not None:
            header_map["content-length"] = str(len(cached_body))
            return Response(200, cached_body, list(header_map.items()), request.request_id)

    parsed_range = _parse_byte_range(range_header, file_size) if range_header is not None else None
    if parsed_range == "unsatisfiable":
        unsatisfiable_headers = [
            ("content-range", f"bytes */{file_size}"),
            ("accept-ranges", "bytes"),
            ("content-length", "0"),
        ]
        return Response(416, b"", unsatisfiable_headers, request.request_id)

    status_code = 200
    range_start = 0
    stream_length = file_size
    if isinstance(parsed_range, tuple):
        range_start, end = parsed_range
        stream_length = end - range_start + 1
        status_code = 206
        header_map["content-range"] = f"bytes {range_start}-{end}/{file_size}"

    header_map["content-length"] = str(stream_length)
    if is_head:
        return Response(status_code, b"", list(header_map.items()), request.request_id)
    try:
        stream = _stream_file_range(served_path, range_start, stream_length)
    except OSError as exc:
        raise NotFoundException from exc
    header_list = list(header_map.items())
    if defer_stream:
        return status_code, header_list, stream
    try:
        return register_middleware_stream_response(
            status_code,
            header_list,
            stream,
            request.request_id,
        )
    except BaseException:
        if isinstance(stream, _FileRangeStream):
            stream.close()
        raise


def _match_static_request_path(
    req_path: str,
    mount_path: str,
    exclude_prefixes: tuple[str, ...],
    *,
    allow_dotfiles: bool = False,
) -> tuple[str, str] | None:
    """Match, validate, and check exclusions for a static/SPA request path, returning ``(cleaned, canonical_path)``."""
    raw_rel = _match_prefix(req_path, mount_path)
    if raw_rel is None or _is_excluded(req_path, exclude_prefixes):
        return None
    try:
        cleaned = _validate_and_decode_rel_path(raw_rel, allow_dotfiles=allow_dotfiles)
    except _BlockedStaticPath as exc:
        raise NotFoundException from exc
    canonical_path = _canonical_static_path(mount_path, cleaned)
    if _is_excluded(canonical_path, exclude_prefixes):
        return None
    return cleaned, canonical_path


def _serve_disk_spa_index(
    request: Request,
    directories: tuple[Path, ...],
    config: "SPAConfig",
    defer_stream: bool = False,
) -> "Response | tuple[int, list[tuple[str, str]], Iterator[bytes]] | None":
    """Resolve and serve the configured disk SPA index file using the non-nonce shell cache."""
    try:
        index_resolved = _resolve_safe_file(
            directories,
            config.index_file,
            follow_symlinks=config.follow_symlinks,
            allow_dotfiles=config.allow_dotfiles,
            pre_resolved=True,
        )
    except _BlockedStaticPath as exc:
        raise NotFoundException from exc
    if index_resolved is None:
        return None
    logical_path, real_path, resolved_rel, canonical_root = index_resolved
    return _prepare_file_response(
        request,
        logical_path,
        real_path,
        resolved_rel,
        config=config,
        canonical_root=canonical_root,
        allow_immutable=False,
        cache_small_body=True,
        vary_accept=True,
        defer_stream=defer_stream,
    )


class _StaticFilesMiddleware:
    """Python fallback static file middleware.

    The middleware resolver drops it from any app whose static files Rust serves.
    """

    __slots__ = ("_config", "_directories")
    rust_offloaded: ClassVar[bool] = True

    def __init__(self, config: StaticFilesConfig) -> None:
        """Bind a validated ``StaticFilesConfig`` and pre-resolve canonical directory roots."""
        self._config = config
        self._directories: tuple[Path, ...] = tuple(Path(d).resolve() for d in config.directories)

    async def __call__(self, request: Request, call_next: "NextHandler") -> Response:
        """Serve matching static files or delegate non-matching requests to ``call_next``.

        Raises:
            NotFoundException: The path is blocked, targets protected metadata, or vanishes before it is read.
        """
        if request.method.upper() not in ("GET", "HEAD"):
            return await call_next(request)
        req_path = request.path.split("?", 1)[0]
        matched = _match_static_request_path(
            req_path,
            self._config.path,
            self._config.exclude_prefixes,
            allow_dotfiles=self._config.allow_dotfiles,
        )
        if matched is None:
            return await call_next(request)
        normalized_rel, _ = matched

        defer_stream = PENDING_STREAM.get() is not None
        prepared = await run_sync(self._resolve_and_prepare, request, normalized_rel, defer_stream)
        if prepared is None:
            return await call_next(request)
        return _finalize_stream_response(prepared, request.request_id)

    def _resolve_and_prepare(
        self,
        request: Request,
        normalized_rel: str,
        defer_stream: bool,
    ) -> "Response | tuple[int, list[tuple[str, str]], Iterator[bytes]] | None":
        try:
            resolved = _resolve_safe_file(
                self._directories,
                normalized_rel,
                follow_symlinks=self._config.follow_symlinks,
                allow_dotfiles=self._config.allow_dotfiles,
                pre_resolved=True,
                pre_validated=True,
            )
            if resolved is None and self._config.html_mode:
                index_rel = f"{normalized_rel}/index.html" if normalized_rel else "index.html"
                resolved = _resolve_safe_file(
                    self._directories,
                    index_rel,
                    follow_symlinks=self._config.follow_symlinks,
                    allow_dotfiles=self._config.allow_dotfiles,
                    pre_resolved=True,
                )
        except _BlockedStaticPath as exc:
            raise NotFoundException from exc

        if resolved is None:
            return None

        logical_path, real_path, resolved_rel, canonical_root = resolved
        return _prepare_file_response(
            request,
            logical_path,
            real_path,
            resolved_rel,
            config=self._config,
            canonical_root=canonical_root,
            defer_stream=defer_stream,
        )


class StaticFilesPlugin(InitPlugin):
    """Native Vertebra plugin serving static files via Rust offload or Python fallback middleware."""

    __slots__ = ("_config",)

    def __init__(self, config: StaticFilesConfig) -> None:
        """Initialize the plugin with a validated ``StaticFilesConfig``."""
        self._config = config

    @property
    def config(self) -> StaticFilesConfig:
        """Return the immutable static files configuration."""
        return self._config

    def on_app_init(self, app_config: "AppConfig") -> "AppConfig":
        """Register the Rust static mount spec and Python fallback middleware without adding routes."""
        app_config.static_mounts.append(self._config.to_offload_spec())
        app_config.middleware.append(_StaticFilesMiddleware(self._config))
        return app_config


class SPAConfig(msgspec.Struct, frozen=True, kw_only=True):
    """Immutable configuration for native Single Page Application serving and Rust offload."""

    directory: Path | str
    path: str = "/"
    index_file: str = "index.html"
    exclude_prefixes: tuple[str, ...] = ()
    follow_symlinks: bool = False
    allow_dotfiles: bool = False
    headers: dict[str, str] = msgspec.field(default_factory=dict)
    precompressed: bool = True
    immutable_max_age: int = 31_536_000
    default_max_age: int = 0
    manifest: AssetManifest | Path | str | None = None
    entry: str | None = None
    asset_url: str | None = None
    title: str = "Vertebra"
    root_id: str = "app"
    csp_nonce: str | Callable[[Request], str | None] | None = None
    emit_early_hints: bool = True
    preload_dynamic: bool = False
    preload_error_recovery: bool = False

    def __post_init__(self) -> None:
        """Validate path prefixes, index file, root id, cache durations, and coerce directory."""
        msgspec.structs.force_setattr(self, "directory", Path(self.directory))
        msgspec.structs.force_setattr(
            self,
            "path",
            _normalize_url_prefix(self.path, field_name="path", owner="SPAConfig"),
        )
        _validate_index_file(self.index_file)
        msgspec.structs.force_setattr(
            self,
            "exclude_prefixes",
            _normalize_exclude_prefixes(self.exclude_prefixes, owner="SPAConfig"),
        )
        _validate_cache_ages(self.immutable_max_age, self.default_max_age, owner="SPAConfig")
        if not _ROOT_ID_RE.fullmatch(self.root_id):
            msg = f"SPAConfig root_id must match ^[A-Za-z][A-Za-z0-9:._-]*$, got {self.root_id!r}"
            raise ValueError(msg)

    def to_offload_spec(self) -> StaticMountOffloadSpec:
        """Convert this SPA configuration into a Rust static mount offload spec."""
        offloads_html = self.manifest is None and self.index_file == "index.html"
        effective_exclude = self.exclude_prefixes
        if self.manifest is not None:
            index_exclude = f"/{self.index_file}" if self.path == "/" else f"{self.path}/{self.index_file}"
            if index_exclude not in effective_exclude:
                effective_exclude = (*effective_exclude, index_exclude)
        return StaticMountOffloadSpec(
            path_prefix=self.path,
            directories=(str(Path(self.directory).resolve()),),
            html_mode=offloads_html,
            send_as_attachment=False,
            headers=dict(self.headers),
            follow_symlinks=self.follow_symlinks,
            allow_dotfiles=self.allow_dotfiles,
            exclude_prefixes=effective_exclude,
            precompressed=self.precompressed,
            immutable_max_age=self.immutable_max_age,
            default_max_age=self.default_max_age,
        )


def _header_values(headers: Mapping[str, str] | Headers, name: str) -> list[str]:
    """Return all header values matching ``name`` case-insensitively."""
    if isinstance(headers, Headers):
        return headers.get_all(name)
    target = name.lower()
    return [value for key, value in headers.items() if key.lower() == target]


def _parse_accept_q(segments: list[str]) -> float | None:
    """Parse an RFC 9110 ``q`` parameter from a media-range parameter slice."""
    for param in segments[1:]:
        trimmed = param.strip()
        if len(trimmed) >= 2 and trimmed[0] in ("q", "Q") and trimmed[1] == "=":
            try:
                return float(trimmed[2:].strip())
            except ValueError:
                return None
    return 1.0


def _accepts_html_root(accept_values: list[str]) -> bool:
    """Return True when root ``/`` accepts HTML per RFC 9110 specificity (`text/html` > `text/*` > `*/*`)."""
    raw_ranges = [part.strip() for value in accept_values for part in value.split(",") if part.strip()]
    if not raw_ranges:
        return True
    best_specificity = -1
    best_q = 0.0
    for media_range in raw_ranges:
        segments = media_range.split(";")
        media_type = segments[0].strip().lower()
        if media_type == "text/html":
            specificity = 2
        elif media_type == "text/*":
            specificity = 1
        elif media_type == "*/*":
            specificity = 0
        else:
            continue
        q_val = _parse_accept_q(segments)
        if q_val is None:
            continue
        if specificity > best_specificity or (specificity == best_specificity and q_val > best_q):
            best_specificity = specificity
            best_q = q_val
    return best_specificity >= 0 and best_q > 0.0


def _accepts_spa_fallback(cleaned_rel: str, headers: Mapping[str, str] | Headers) -> bool:
    """Return True when a request path and headers qualify for HTML SPA fallback, matching Rust ingress."""
    trimmed = cleaned_rel.strip("/")
    sec_fetch_values = _header_values(headers, "sec-fetch-dest")
    if not trimmed:
        if sec_fetch_values:
            dest = sec_fetch_values[0].strip().lower()
            if dest and dest not in {"document", "frame", "iframe", "navigate"}:
                return False
        return _accepts_html_root(_header_values(headers, "accept"))
    last_segment = trimmed.rsplit("/", 1)[-1]
    if "." in last_segment:
        return False
    if sec_fetch_values:
        return sec_fetch_values[0].strip().lower() in {"document", "frame", "iframe"}
    has_positive_html = False
    for accept_value in _header_values(headers, "accept"):
        for media_range in accept_value.split(","):
            segments = media_range.split(";")
            if segments[0].strip().lower() != "text/html":
                continue
            q_val = _parse_accept_q(segments)
            if q_val is None:
                continue
            if q_val <= 0.0:
                return False
            has_positive_html = True
    return has_positive_html


class _SPAMiddleware:
    """Python fallback SPA middleware.

    The middleware resolver drops it from any app whose SPA files Rust serves.
    """

    __slots__ = ("_config", "_directories", "_manifest", "_mounts", "_offloads_html")
    rust_offloaded: ClassVar[bool] = True

    def __init__(self, plugin: "SPAPlugin") -> None:
        """Bind an initialized ``SPAPlugin`` for Python fallback serving."""
        self._mounts: Sequence[tuple[str, Any, str]] | None = None
        self._config = plugin.config
        self._manifest = plugin.manifest
        self._offloads_html = self._manifest is None and self._config.index_file == "index.html"
        self._directories: tuple[Path, ...] = (Path(self._config.directory).resolve(),)

    def bind_app(self, app: "Vertebra") -> None:
        """Bind the owning ``Vertebra`` application's live mount registry for mount-prefix detection."""
        self._mounts = app._mounts

    async def __call__(self, request: Request, call_next: "NextHandler") -> Response:
        """Serve matching SPA static assets and the disk SPA HTML fallback.

        Raises:
            NotFoundException: The path or disk index is blocked, targets protected metadata, or vanishes before
                it is read.
        """
        if request.method.upper() not in ("GET", "HEAD"):
            return await call_next(request)
        req_path = request.path.split("?", 1)[0]
        matched = _match_static_request_path(
            req_path,
            self._config.path,
            self._config.exclude_prefixes,
            allow_dotfiles=self._config.allow_dotfiles,
        )
        if matched is None:
            return await call_next(request)
        cleaned, canonical_path = matched

        defer_stream = PENDING_STREAM.get() is not None
        if cleaned and not (self._manifest is not None and cleaned == self._config.index_file):
            prepared = await run_sync(self._resolve_and_prepare, request, cleaned, defer_stream)
            if prepared is not None:
                return _finalize_stream_response(prepared, request.request_id)

        response = await call_next(request)
        if not self._offloads_html:
            return response
        if (
            response.status != 404
            or request.handler_id != 0
            or bool(request.state.get("_vertebra_mount_matched", False))
            or self._matches_registered_mount(request, req_path, canonical_path)
            or not _accepts_spa_fallback(cleaned, request.headers)
        ):
            return response

        index_prepared = await run_sync(
            _serve_disk_spa_index,
            request,
            self._directories,
            self._config,
            defer_stream,
        )
        if index_prepared is None:
            return response
        return _finalize_stream_response(index_prepared, request.request_id)

    def _resolve_and_prepare(
        self,
        request: Request,
        cleaned: str,
        defer_stream: bool,
    ) -> "Response | tuple[int, list[tuple[str, str]], Iterator[bytes]] | None":
        try:
            resolved = _resolve_safe_file(
                self._directories,
                cleaned,
                follow_symlinks=self._config.follow_symlinks,
                allow_dotfiles=self._config.allow_dotfiles,
                pre_resolved=True,
                pre_validated=True,
            )
        except _BlockedStaticPath as exc:
            raise NotFoundException from exc
        if resolved is None:
            return None
        logical_path, real_path, resolved_rel, canonical_root = resolved
        return _prepare_file_response(
            request,
            logical_path,
            real_path,
            resolved_rel,
            config=self._config,
            canonical_root=canonical_root,
            defer_stream=defer_stream,
        )

    def _matches_registered_mount(self, request: Request, req_path: str, canonical_path: str) -> bool:
        """Return True when ``req_path`` or ``canonical_path`` falls under any registered app mount."""
        mounts: Sequence[tuple[str, Any, str]] = (
            self._mounts if self._mounts is not None else getattr(getattr(request, "app", None), "mounts", ())
        )
        for raw_prefix, _, _ in mounts:
            stripped = str(raw_prefix).strip("/")
            mount_prefix = f"/{stripped}" if stripped else "/"
            if _match_prefix(req_path, mount_prefix) is not None or (
                canonical_path != req_path and _match_prefix(canonical_path, mount_prefix) is not None
            ):
                return True
        return False


class SPAPlugin(InitPlugin):
    """Native Vertebra plugin serving Single Page Applications with optional AssetManifest shells."""

    __slots__ = ("_cached_shell", "_canonical_dirs", "_config", "_manifest", "_offloads_html", "_resolved_entry")

    def __init__(self, config: SPAConfig) -> None:
        """Initialize the SPA plugin, loading and validating any configured ``AssetManifest``."""
        self._config = config
        manifest: AssetManifest | None
        if config.manifest is None:
            manifest = None
        elif isinstance(config.manifest, AssetManifest):
            manifest = config.manifest
        else:
            manifest = AssetManifest.from_file(config.manifest)

        resolved_entry: str | None = None
        if manifest is not None:
            if config.entry is None:
                entry_keys = [key for key, item in manifest.entries.items() if item.is_entry]
                if not entry_keys:
                    msg = "SPAConfig manifest contains no entrypoint (isEntry=true); specify SPAConfig.entry explicitly"
                    raise ValueError(msg)
                if len(entry_keys) > 1:
                    msg = (
                        f"SPAConfig manifest contains multiple entrypoints ({entry_keys!r}); "
                        "specify SPAConfig.entry explicitly"
                    )
                    raise ValueError(msg)
                resolved_entry = entry_keys[0]
            else:
                stripped = config.entry.strip()
                clean = stripped.lstrip("/")
                if stripped in manifest.entries:
                    resolved_entry = stripped
                elif clean in manifest.entries:
                    resolved_entry = clean
                else:
                    msg = f"SPAConfig entry {config.entry!r} not found in AssetManifest"
                    raise ValueError(msg)

        self._manifest = manifest
        self._resolved_entry = resolved_entry
        self._offloads_html = self._manifest is None and config.index_file == "index.html"
        self._canonical_dirs: tuple[Path, ...] = (Path(config.directory).resolve(),)
        self._cached_shell: tuple[bytes, EarlyHintsSpec] | None = None

    @property
    def config(self) -> SPAConfig:
        """Return the immutable SPA configuration."""
        return self._config

    @property
    def manifest(self) -> AssetManifest | None:
        """Return the loaded ``AssetManifest`` when configured, or ``None``."""
        return self._manifest

    def render_shell(self, *, csp_nonce: str | None = None) -> tuple[bytes, EarlyHintsSpec]:
        """Render the HTML5 shell document and Early Hints specification from the configured manifest."""
        if self._manifest is None or self._resolved_entry is None:
            msg = "SPAPlugin.render_shell requires SPAConfig.manifest"
            raise RuntimeError(msg)
        if not csp_nonce and self._cached_shell is not None:
            return self._cached_shell
        asset_url = (
            self._config.asset_url
            if self._config.asset_url is not None
            else ("/" if self._config.path == "/" else f"{self._config.path}/")
        )
        resolved = self._manifest.resolve_entry(
            self._resolved_entry,
            asset_url=asset_url,
            csp_nonce=csp_nonce,
            preload_dynamic=self._config.preload_dynamic,
        )
        tags_html = resolved.to_html()
        recovery_tag = ""
        if self._config.preload_error_recovery:
            nonce_attr = f' nonce="{html.escape(csp_nonce, quote=True)}"' if csp_nonce else ""
            recovery_tag = f"\n<script{nonce_attr}>{_PRELOAD_ERROR_RECOVERY_SCRIPT}</script>"
        head_tags = f"{recovery_tag}\n{tags_html}" if tags_html else recovery_tag
        doc = (
            "<!doctype html>\n"
            '<html lang="en">\n'
            "<head>\n"
            '<meta charset="utf-8">\n'
            '<meta name="viewport" content="width=device-width, initial-scale=1">\n'
            f"<title>{html.escape(self._config.title, quote=True)}</title>{head_tags}\n"
            "</head>\n"
            "<body>\n"
            f'<div id="{html.escape(self._config.root_id, quote=True)}"></div>\n'
            "</body>\n"
            "</html>\n"
        )
        result = (doc.encode("utf-8"), resolved.early_hints)
        if not csp_nonce:
            self._cached_shell = result
        return result

    def on_app_init(self, app_config: "AppConfig") -> "AppConfig":
        """Register the Rust offload spec, Python fallback middleware, and dynamic shell routes when needed."""
        app_config.static_mounts.append(self._config.to_offload_spec())
        middleware = _SPAMiddleware(self)
        app_config.middleware.append(middleware)
        app_config.on_app_ready.append(middleware.bind_app)
        if not self._offloads_html:
            app_config.on_app_ready.append(self._register_dynamic_routes)
        return app_config

    def _register_dynamic_routes(self, app: "Vertebra") -> None:
        """Register internal GET and HEAD fallback routes after user routes are registered."""
        mount_path = self._config.path
        catchall_path = "/{spa_path:path}" if mount_path == "/" else f"{mount_path}/{{spa_path:path}}"
        existing_routes = app.routes
        for method in ("GET", "HEAD"):
            for route_path in (mount_path, catchall_path):
                if not any(
                    route.path == route_path and route.method.upper() in {method, "ANY"} for route in existing_routes
                ):
                    app.register(
                        Route(
                            method=method,
                            path=route_path,
                            handler=self._handle_dynamic_shell,
                            include_in_schema=False,
                        )
                    )

    def _handle_dynamic_shell(self, request: Request) -> Response:
        """Render a manifest shell or serve a custom disk index file for eligible SPA fallback requests."""
        req_path = request.path.split("?", 1)[0]
        matched = _match_static_request_path(
            req_path,
            self._config.path,
            self._config.exclude_prefixes,
            allow_dotfiles=self._config.allow_dotfiles,
        )
        if matched is None:
            raise NotFoundException
        cleaned, _ = matched

        is_manifest_index = self._manifest is not None and cleaned == self._config.index_file
        if not is_manifest_index and not _accepts_spa_fallback(cleaned, request.headers):
            raise NotFoundException

        if self._manifest is not None:
            raw_nonce = self._config.csp_nonce
            nonce = raw_nonce(request) if callable(raw_nonce) else raw_nonce
            body, early_hints = self.render_shell(csp_nonce=nonce)
            header_map: dict[str, str] = {
                "content-type": "text/html; charset=utf-8",
                "cache-control": "public, max-age=0, must-revalidate",
                "vary": "Accept",
            }
            for raw_name, raw_value in self._config.headers.items():
                lower_name = raw_name.strip().lower()
                if not lower_name:
                    continue
                if lower_name == "vary":
                    header_map["vary"] = _append_vary_token(raw_value, "Accept")
                else:
                    header_map[lower_name] = raw_value
            if self._config.emit_early_hints and early_hints.links:
                header_map["link"] = early_hints.to_link_header()
                request.state["early_hints"] = early_hints
            header_map["content-length"] = str(len(body))
            return Response(
                200,
                b"" if request.method.upper() == "HEAD" else body,
                list(header_map.items()),
                request.request_id,
            )

        index_response = _serve_disk_spa_index(request, self._canonical_dirs, self._config)
        if index_response is None:
            raise NotFoundException
        return _finalize_stream_response(index_response, request.request_id)
