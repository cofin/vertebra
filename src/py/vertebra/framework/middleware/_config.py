"""Immutable middleware configuration value objects with Rust offload conversion."""

from __future__ import annotations

from typing import Any, Literal

import msgspec

from vertebra.server._offload import (
    AllowedHostsOffloadSpec,
    CompressionOffloadSpec,
    CorsOffloadSpec,
    ProxyHeadersOffloadSpec,
)

__all__ = (
    "AllowedHostsConfig",
    "CORSConfig",
    "CompressionBackend",
    "CompressionConfig",
    "ProxyHeadersConfig",
)

type CompressionBackend = Literal["gzip", "brotli", "zstd"]


class CORSConfig(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Cross-Origin Resource Sharing policy offloaded to Rust or enforced in Python fallback."""

    allow_origins: tuple[str, ...] = ("*",)
    allow_methods: tuple[str, ...] = ("*",)
    allow_headers: tuple[str, ...] = ("*",)
    allow_credentials: bool = False
    expose_headers: tuple[str, ...] = ()
    max_age: int = 600
    allow_origin_regex: str | None = None

    def __post_init__(self) -> None:
        """Normalize sequence fields and reject insecure wildcard credential configurations."""
        for field_name in ("allow_origins", "allow_methods", "allow_headers", "expose_headers"):
            raw = getattr(self, field_name)
            if not isinstance(raw, tuple):
                msgspec.structs.force_setattr(self, field_name, tuple(raw))
        if self.allow_credentials and "*" in self.allow_origins:
            msg = "CORSConfig cannot set allow_credentials=True when '*' is in allow_origins"
            raise ValueError(msg)
        if self.max_age < 0:
            msg = "CORSConfig max_age must be >= 0"
            raise ValueError(msg)

    def to_offload_spec(self) -> CorsOffloadSpec:
        """Convert this configuration into a framework-neutral Rust offload specification."""
        return CorsOffloadSpec(
            allow_origins=self.allow_origins,
            allow_methods=self.allow_methods,
            allow_headers=self.allow_headers,
            allow_credentials=self.allow_credentials,
            expose_headers=self.expose_headers,
            max_age=self.max_age,
            allow_origin_regex=self.allow_origin_regex,
        )


class CompressionConfig(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """HTTP response compression policy offloaded to Rust or enforced in Python fallback."""

    backend: CompressionBackend = "gzip"
    minimum_size: int = 500
    gzip_compression_level: int = 6
    brotli_quality: int = 4
    zstd_compression_level: int = 3
    exclude_content_types: tuple[str, ...] = ()
    exclude_paths: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        """Normalize sequence fields and validate codec bounds."""
        for field_name in ("exclude_content_types", "exclude_paths"):
            raw = getattr(self, field_name)
            if not isinstance(raw, tuple):
                msgspec.structs.force_setattr(self, field_name, tuple(raw))
        if self.backend not in ("gzip", "brotli", "zstd"):
            msg = f"Unsupported compression backend {self.backend!r}"
            raise ValueError(msg)
        if self.minimum_size < 0:
            msg = "CompressionConfig minimum_size must be >= 0"
            raise ValueError(msg)
        if not 0 <= self.gzip_compression_level <= 9:
            msg = "CompressionConfig gzip_compression_level must be between 0 and 9"
            raise ValueError(msg)
        if not 0 <= self.brotli_quality <= 11:
            msg = "CompressionConfig brotli_quality must be between 0 and 11"
            raise ValueError(msg)
        if not 1 <= self.zstd_compression_level <= 22:
            msg = "CompressionConfig zstd_compression_level must be between 1 and 22"
            raise ValueError(msg)

    def to_offload_spec(self) -> CompressionOffloadSpec:
        """Convert this configuration into a framework-neutral Rust offload specification."""
        exclude_patterns: list[str] = []
        excluded_paths: list[str] = []
        for raw in self.exclude_paths:
            trimmed = raw.strip()
            if not trimmed:
                continue
            if trimmed.endswith("*"):
                prefix = trimmed[:-1]
                if prefix:
                    exclude_patterns.append(prefix)
            elif trimmed.endswith("/") and len(trimmed) > 1:
                exclude_patterns.append(trimmed)
            else:
                excluded_paths.append(trimmed)
        return CompressionOffloadSpec(
            backend=self.backend,
            minimum_size=self.minimum_size,
            gzip_compress_level=self.gzip_compression_level,
            brotli_quality=self.brotli_quality,
            zstd_level=self.zstd_compression_level,
            exclude_patterns=tuple(exclude_patterns),
            exclude_opt_key=None,
            excluded_paths=tuple(excluded_paths),
            exclude_content_types=self.exclude_content_types,
        )


class ProxyHeadersConfig(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Reverse-proxy forwarding trust and header-stripping policy."""

    trusted_hosts: tuple[str, ...] = ()
    trusted_proxy_hops: int | None = None
    strip_untrusted: bool = True

    def __post_init__(self) -> None:
        """Normalize trusted_hosts and validate hop bounds."""
        raw_hosts: Any = self.trusted_hosts
        if not isinstance(raw_hosts, tuple):
            msgspec.structs.force_setattr(self, "trusted_hosts", tuple(raw_hosts))
        if self.trusted_proxy_hops is not None and self.trusted_proxy_hops < 0:
            msg = "ProxyHeadersConfig trusted_proxy_hops must be >= 0"
            raise ValueError(msg)

    def to_offload_spec(self) -> ProxyHeadersOffloadSpec:
        """Convert this configuration into a framework-neutral Rust offload specification."""
        return ProxyHeadersOffloadSpec(
            trusted_hosts=self.trusted_hosts,
            trusted_proxy_hops=self.trusted_proxy_hops,
            strip_untrusted=self.strip_untrusted,
        )


class AllowedHostsConfig(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Incoming HTTP Host header validation and www-redirect policy."""

    allowed_hosts: tuple[str, ...] = ("*",)
    exclude_paths: tuple[str, ...] = ()
    www_redirect: bool = True
    redirect_domains: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        """Normalize sequence fields into immutable tuples."""
        for field_name in ("allowed_hosts", "exclude_paths", "redirect_domains"):
            raw = getattr(self, field_name)
            if not isinstance(raw, tuple):
                msgspec.structs.force_setattr(self, field_name, tuple(raw))

    def to_offload_spec(self) -> AllowedHostsOffloadSpec:
        """Convert this configuration into a framework-neutral Rust offload specification."""
        return AllowedHostsOffloadSpec(
            allowed_hosts=self.allowed_hosts,
            exclude_paths=self.exclude_paths,
            www_redirect=self.www_redirect,
            redirect_domains=self.redirect_domains,
        )
