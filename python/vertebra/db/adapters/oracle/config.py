"""Oracle connection configuration, TNS connect descriptors, Cloud Wallets, and 26ai feature flags."""

import io
import zipfile
from collections.abc import Callable, Mapping
from pathlib import Path
from typing import Any, ClassVar, Final, Self
from urllib.parse import unquote, urlparse

import msgspec

from vertebra.db.adapters.oracle.core import (
    ORACLE_DIALECT_TAG,
    OracleCore,
)
from vertebra.db.driver._common import BaseDatabaseConfig, redact_dsn
from vertebra.typing import FrozenBaseStruct, ImproperConfigurationError
from vertebra.utils.text import validate_identifier

__all__ = (
    "DEFAULT_ORACLE_DSN",
    "OracleConfig",
    "OracleConnectDescriptor",
    "OracleDRCPConfig",
    "OracleDriverFeatures",
    "OracleSessionAttrs",
    "OracleTopologyConfig",
    "OracleWallet",
    "parse_tnsnames_ora",
    "resolve_tns_alias",
)

DEFAULT_ORACLE_DSN: Final[str] = "oracle://localhost:1521/FREEPDB1"
_MAX_WALLET_ZIP_ENTRIES: Final[int] = 64
_MAX_WALLET_ENTRY_BYTES: Final[int] = 1_048_576
_MAX_WALLET_TOTAL_BYTES: Final[int] = 4_194_304
_REDACTED_DSN_QUERY_KEYS: Final[frozenset[str]] = frozenset(
    {"password", "wallet_password", "access_token", "token", "client_secret"}
)


def _redact_oracle_dsn(dsn: str) -> str:
    """Return ``dsn`` with embedded URI or Easy Connect credentials and secret query parameters redacted."""
    if "://" in dsn:
        return redact_dsn(dsn, redacted_query_keys=_REDACTED_DSN_QUERY_KEYS, token="<redacted>")
    if "@" in dsn:
        userinfo, _, rest = dsn.partition("@")
        if "/" in userinfo:
            user, _, _ = userinfo.partition("/")
            return f"{user}/<redacted>@{rest}"
    return dsn


class OracleConnectDescriptor(FrozenBaseStruct, frozen=True, gc=False):
    """Structured representation of an Oracle TNS `(DESCRIPTION=...)` connect descriptor."""

    host: str = "localhost"
    """Database listener hostname or IP address."""
    port: int = 1521
    """Oracle Net Listener TCP/TCPS port (`1521` standard, `1522` mTLS wallet)."""
    service_name: str | None = "FREEPDB1"
    """Pluggable database (PDB) or service name (`SERVICE_NAME`)."""
    sid: str | None = None
    """Legacy Oracle System Identifier (`SID`) when `service_name` is not used."""
    security_cert_dn: str | None = None
    """Expected server certificate Distinguished Name (`SSL_SERVER_CERT_DN`) for TCPS verification."""
    retry_count: int = 0
    """Number of TNS connection retry attempts (`RETRY_COUNT`)."""
    retry_delay: int = 0
    """Delay in seconds between TNS connection retry attempts (`RETRY_DELAY`)."""
    transport_connect_timeout: int = 0
    """Socket connection establishment timeout in seconds (`TRANSPORT_CONNECT_TIMEOUT`)."""
    protocol: str = "TCP"
    """TNS transport protocol (`"TCP"` or `"TCPS"`)."""
    server_mode: str = "DEDICATED"
    """Oracle server process architecture (`"DEDICATED"`, `"SHARED"`, or `"POOLED"` for DRCP/PRCP)."""

    def to_tns_descriptor(self) -> str:
        """Render the connect descriptor as a canonical TNS `(DESCRIPTION=...)` string."""
        opts = ""
        if self.transport_connect_timeout > 0:
            opts += f"(TRANSPORT_CONNECT_TIMEOUT={self.transport_connect_timeout})"
        if self.retry_count > 0:
            opts += f"(RETRY_COUNT={self.retry_count})"
        if self.retry_delay > 0:
            opts += f"(RETRY_DELAY={self.retry_delay})"

        address = f"(ADDRESS=(PROTOCOL={self.protocol})(HOST={self.host})(PORT={self.port}))"
        if self.sid and not self.service_name:
            target = f"(SID={self.sid})"
        else:
            svc = self.service_name or "FREEPDB1"
            target = f"(SERVICE_NAME={svc})"
        connect_data = f"(CONNECT_DATA=(SERVER={self.server_mode}){target})"

        security = ""
        if self.security_cert_dn:
            security = f'(SECURITY=(SSL_SERVER_CERT_DN="{self.security_cert_dn}"))'

        return f"(DESCRIPTION={opts}{address}{connect_data}{security})"

    @classmethod
    def from_tns_descriptor(cls, descriptor: str) -> Self:
        """Parse a TNS `(DESCRIPTION=...)` string or Easy Connect string into `OracleConnectDescriptor`."""
        parsed = OracleCore.parse_tns_descriptor_fields(descriptor)
        return cls(**parsed)

    @staticmethod
    def parse_tnsnames_ora(contents: str) -> dict[str, str]:
        """Parse a `tnsnames.ora` file into a dictionary mapping upper-cased aliases to TNS descriptors."""
        return OracleCore.parse_tnsnames_ora(contents)

    @classmethod
    def resolve_tns_alias(cls, contents: str, alias: str) -> Self | None:
        """Resolve a TNS alias from `tnsnames.ora` contents into an `OracleConnectDescriptor`."""
        resolved = OracleCore.resolve_tns_alias_raw(contents, alias)
        if resolved is None:
            return None
        return cls.from_tns_descriptor(resolved)


def parse_tnsnames_ora(contents: str) -> dict[str, str]:
    """Parse `tnsnames.ora` text into a mapping of alias names to TNS connect descriptors."""
    return OracleConnectDescriptor.parse_tnsnames_ora(contents)


def resolve_tns_alias(contents: str, alias: str) -> OracleConnectDescriptor | None:
    """Resolve an alias in `tnsnames.ora` text into a structured `OracleConnectDescriptor`."""
    return OracleConnectDescriptor.resolve_tns_alias(contents, alias)


class OracleWallet(FrozenBaseStruct, frozen=True):
    """In-memory representation of an Oracle Autonomous Database Cloud Wallet."""

    tnsnames_ora: str = ""
    """Raw UTF-8 text of `tnsnames.ora` mapping service aliases to TNS descriptors."""
    sqlnet_ora: str = ""
    """Raw UTF-8 text of `sqlnet.ora` specifying wallet and SSL settings."""
    ewallet_pem: bytes = b""
    """Raw PEM-encoded client certificate and private key bundle (`ewallet.pem`)."""
    cwallet_sso: bytes = b""
    """Raw auto-login SSO wallet payload (`cwallet.sso`)."""
    aliases: dict[str, str] = msgspec.field(default_factory=dict)
    """Parsed mapping of TNS alias names to canonical `(DESCRIPTION=...)` strings."""

    @classmethod
    def from_zip_bytes(cls, data: bytes) -> Self:
        """Extract `tnsnames.ora`, `sqlnet.ora`, `ewallet.pem`, and `cwallet.sso` from a `.zip` byte buffer."""
        try:
            with zipfile.ZipFile(io.BytesIO(data), "r") as zf:
                infos = zf.infolist()
                if len(infos) > _MAX_WALLET_ZIP_ENTRIES:
                    msg = (
                        f"Oracle wallet zip archive exceeds maximum entry count "
                        f"({len(infos)} > {_MAX_WALLET_ZIP_ENTRIES})"
                    )
                    raise ImproperConfigurationError(msg)
                tnsnames = ""
                sqlnet = ""
                ewallet = b""
                cwallet = b""
                total_bytes = 0
                for info in infos:
                    if info.is_dir():
                        continue
                    remaining = _MAX_WALLET_TOTAL_BYTES - total_bytes
                    read_limit = min(_MAX_WALLET_ENTRY_BYTES, remaining)
                    with zf.open(info, "r") as member:
                        content = member.read(read_limit + 1)
                    if len(content) > _MAX_WALLET_ENTRY_BYTES:
                        msg = (
                            f"Oracle wallet zip entry {info.filename!r} exceeds maximum uncompressed size "
                            f"({_MAX_WALLET_ENTRY_BYTES} bytes)"
                        )
                        raise ImproperConfigurationError(msg)
                    total_bytes += len(content)
                    if total_bytes > _MAX_WALLET_TOTAL_BYTES:
                        msg = (
                            "Oracle wallet zip archive exceeds maximum total uncompressed size "
                            f"({_MAX_WALLET_TOTAL_BYTES} bytes)"
                        )
                        raise ImproperConfigurationError(msg)
                    basename = Path(info.filename).name.lower()
                    if basename == "tnsnames.ora":
                        tnsnames = content.decode("utf-8", errors="replace")
                    elif basename == "sqlnet.ora":
                        sqlnet = content.decode("utf-8", errors="replace")
                    elif basename == "ewallet.pem":
                        ewallet = content
                    elif basename == "cwallet.sso":
                        cwallet = content
                aliases = OracleConnectDescriptor.parse_tnsnames_ora(tnsnames) if tnsnames else {}
                return cls(
                    tnsnames_ora=tnsnames,
                    sqlnet_ora=sqlnet,
                    ewallet_pem=ewallet,
                    cwallet_sso=cwallet,
                    aliases=aliases,
                )
        except (zipfile.BadZipFile, zipfile.LargeZipFile) as exc:
            raise ImproperConfigurationError(f"Invalid Oracle wallet zip archive: {exc}") from exc

    @classmethod
    def from_path(cls, path: str | Path) -> Self:
        """Load an Oracle wallet from a `.zip` file path or an extracted wallet directory."""
        resolved = Path(path)
        if not resolved.exists():
            raise ImproperConfigurationError(f"Oracle wallet path does not exist: {resolved}")
        if resolved.is_file():
            raw_bytes = resolved.read_bytes()
            if raw_bytes.startswith(b"PK"):
                return cls.from_zip_bytes(raw_bytes)
            suffix = resolved.suffix.lower()
            if suffix == ".pem":
                return cls(ewallet_pem=raw_bytes)
            if suffix in {".sso", ".p12"} or raw_bytes[:4] in {b"\xa1\xf8\x4e\x37", b"\x37\x4e\xf8\xa1"}:
                return cls(cwallet_sso=raw_bytes)
            return cls.from_zip_bytes(raw_bytes)

        tns_file = resolved / "tnsnames.ora"
        sqlnet_file = resolved / "sqlnet.ora"
        pem_file = resolved / "ewallet.pem"
        sso_file = resolved / "cwallet.sso"
        tnsnames = tns_file.read_text(encoding="utf-8") if tns_file.exists() else ""
        sqlnet = sqlnet_file.read_text(encoding="utf-8") if sqlnet_file.exists() else ""
        ewallet = pem_file.read_bytes() if pem_file.exists() else b""
        cwallet = sso_file.read_bytes() if sso_file.exists() else b""
        aliases = OracleConnectDescriptor.parse_tnsnames_ora(tnsnames) if tnsnames else {}
        return cls(
            tnsnames_ora=tnsnames,
            sqlnet_ora=sqlnet,
            ewallet_pem=ewallet,
            cwallet_sso=cwallet,
            aliases=aliases,
        )

    def resolve_alias(self, alias: str) -> OracleConnectDescriptor | None:
        """Resolve a TNS service alias defined in this wallet's `tnsnames.ora`."""
        return OracleConnectDescriptor.resolve_tns_alias(self.tnsnames_ora, alias)

    def __repr__(self) -> str:
        """Return a redacted representation omitting raw PEM private keys and SSO wallet bytes."""
        return (
            f"OracleWallet(tnsnames_ora_len={len(self.tnsnames_ora)!r}, "
            f"sqlnet_ora_len={len(self.sqlnet_ora)!r}, "
            f"ewallet_pem={'<redacted>' if self.ewallet_pem else None!r}, "
            f"cwallet_sso={'<redacted>' if self.cwallet_sso else None!r}, "
            f"aliases={sorted(self.aliases)!r})"
        )


class OracleSessionAttrs(FrozenBaseStruct, frozen=True, gc=False):
    """Zero-RTT piggybacked Two-Task Common (TTC) end-to-end session tracing attributes."""

    client_identifier: str | None = None
    """Application user or tenant identifier (`V$SESSION.CLIENT_IDENTIFIER`)."""
    module: str | None = None
    """Application subsystem or service name (`V$SESSION.MODULE`)."""
    action: str | None = None
    """Current operation or route handler name (`V$SESSION.ACTION`)."""
    ecid: str | None = None
    """Execution Context ID (`V$SESSION.ECID`) for distributed trace correlation."""

    def encode_ttc_piggyback(self) -> bytes:
        """Encode TTC `0x11` piggyback session attribute frame."""
        return OracleCore.encode_ttc_session_attrs(
            client_identifier=self.client_identifier,
            module=self.module,
            action=self.action,
            ecid=self.ecid,
        )


class OracleTopologyConfig(FrozenBaseStruct, frozen=True, gc=False):
    """Multi-host RAC and Data Guard `(ADDRESS_LIST=...)` topology configuration for Oracle."""

    hosts: tuple[str, ...] = ("localhost",)
    """Ordered tuple of Oracle RAC or Data Guard listener hostnames."""
    port: int = 1521
    """Oracle Net Listener port across the topology hosts."""
    service_name: str = "FREEPDB1"
    """Target Oracle service name across the topology."""
    load_balance: bool = True
    """When True, include `(LOAD_BALANCE=ON)` in the `(ADDRESS_LIST=...)` block."""
    failover: bool = True
    """When True, include `(FAILOVER=ON)` in the `(ADDRESS_LIST=...)` block."""
    protocol: str = "TCP"
    """Transport protocol (`"TCP"` or `"TCPS"`)."""

    def to_tns_descriptor(self) -> str:
        """Render a multi-host `(DESCRIPTION=(ADDRESS_LIST=...)(CONNECT_DATA=...))` TNS string."""
        load_balance_clause = "(LOAD_BALANCE=ON)" if self.load_balance else "(LOAD_BALANCE=OFF)"
        failover_clause = "(FAILOVER=ON)" if self.failover else "(FAILOVER=OFF)"
        addrs = "".join(f"(ADDRESS=(PROTOCOL={self.protocol})(HOST={h})(PORT={self.port}))" for h in self.hosts)
        return (
            f"(DESCRIPTION=(ADDRESS_LIST={load_balance_clause}{failover_clause}{addrs})"
            f"(CONNECT_DATA=(SERVICE_NAME={self.service_name})))"
        )


class OracleDriverFeatures(FrozenBaseStruct, frozen=True, gc=False):
    """Oracle driver feature flags for 26ai `VECTOR`, `OSON`, Arrow PyCapsules, and Direct Path loads."""

    enable_numpy_vectors: bool = True
    """When True, register `DB_TYPE_VECTOR` input/output type handlers converting `numpy.ndarray` and `array.array`."""
    vector_return_format: str = "list"
    """Return format for `VECTOR` columns (`"list"`, `"numpy"`, or `"array"`)."""
    enable_lowercase_column_names: bool = True
    """When True, normalize unquoted uppercase Oracle column names to lowercase in result dictionaries."""
    enable_uuid_binary: bool = True
    """When True, bind and decode `RAW(16)` columns as `uuid.UUID` objects."""
    enable_direct_path_load: bool = True
    """When True, use Oracle Direct Path Load or batched `executemany` on `load_from_arrow`."""
    arraysize: int = 100
    """Cursor `arraysize` controlling the number of rows fetched per network round-trip."""
    prefetchrows: int = 102
    """Cursor `prefetchrows` piggybacked onto initial `EXECUTE` packets."""
    fetch_lobs: bool = False
    """When False, inline `CLOB`/`BLOB` values directly as `str`/`bytes` without secondary LOB locator round-trips."""
    fetch_decimals: bool = False
    """When True, decode `NUMBER` columns as `decimal.Decimal` instead of `int`/`float`."""
    enable_session_tracing: bool = True
    """When True, piggyback `CLIENT_IDENTIFIER`, `MODULE`, `ACTION`, and `ECID` on TTC frames."""


class OracleDRCPConfig(FrozenBaseStruct, frozen=True, gc=False):
    """Database Resident Connection Pooling (DRCP) session tagging and purity configuration."""

    cclass: str | None = None
    """DRCP connection class name (`ATTR_CONNECTION_CLASS`) isolating session pools."""
    purity: str = "SELF"
    """DRCP session purity (`"SELF"` to reuse pooled sessions or `"NEW"` for a clean process)."""
    connection_tag: str | None = None
    """Optional session state tag (`"KEY=VALUE;..."`) requested on pool checkout."""


class OracleConfig(BaseDatabaseConfig, frozen=True):
    """Configuration for the Oracle driver backed by the native `vertebra.db.adapters.oracle._native` module."""

    dialect: ClassVar[str] = "oracle"
    dialect_tag: ClassVar[int] = ORACLE_DIALECT_TAG
    url_schemes: ClassVar[tuple[str, ...]] = ("oracle",)
    driver_module: ClassVar[str] = "vertebra.db.adapters.oracle.driver"
    sync_driver_name: ClassVar[str] = "SyncOracleDriver"
    async_driver_name: ClassVar[str] = "AsyncOracleDriver"

    dsn: str = DEFAULT_ORACLE_DSN
    """Easy Connect string, TNS `(DESCRIPTION=...)` descriptor, or `oracle://` URI."""
    host: str = "localhost"
    """Oracle Net Listener hostname when `dsn` or `wallet_path` is not used."""
    port: int = 1521
    """Oracle Net Listener port (`1521` TCP, `1522` TCPS wallet)."""
    service_name: str = "FREEPDB1"
    """Target Oracle Pluggable Database (PDB) or service name."""
    sid: str | None = None
    """Optional legacy Oracle System Identifier (`SID`) when `service_name` is not used."""
    connect_descriptor_str: str | None = None
    """Optional explicit TNS `(DESCRIPTION=...)` connect descriptor overriding `dsn` and `host`."""
    user: str = "system"
    """Database username for O5LOGON authentication."""
    password: str = ""
    """Database password for O5LOGON authentication."""
    proxy_user: str | None = None
    """Optional Oracle proxy target username (`user[proxy_user]`) authenticated via `Config::set_proxy_user`."""
    session_timezone: str | None = None
    """Optional Oracle `SESSIONTIMEZONE` (`None` defaults to `'+00:00'`, `'inherit'` skips `ALTER SESSION`, or `[+-]HH:MM` / IANA region)."""
    wallet_path: str | None = None
    """Optional path to an Oracle Cloud Wallet `.zip` archive or extracted wallet directory."""
    wallet_password: str | None = None
    """Optional password decrypting an encrypted Oracle SEPS wallet (`ewallet.p12`)."""
    pem_cert_data: bytes | None = None
    """Optional in-memory PEM certificate and private key bundle (`ewallet.pem`) bytes."""
    tns_admin: str | None = None
    """Optional directory containing `tnsnames.ora`, `sqlnet.ora`, and SEPS wallet files."""
    wallet_zip: str | Path | bytes | None = None
    """Optional in-memory `.zip` bytes or path to an Oracle Autonomous Database Cloud Wallet archive."""
    tns_alias: str | None = None
    """Optional TNS alias resolved from the wallet's `tnsnames.ora` (e.g. `"mydb_high"`)."""
    edition: str | None = None
    """Optional Oracle Edition-Based Redefinition (`ORA$BASE`) edition name."""
    topology: OracleTopologyConfig | None = None
    """Optional multi-host RAC or Data Guard `(ADDRESS_LIST=...)` topology configuration."""
    drcp: OracleDRCPConfig = msgspec.field(default_factory=OracleDRCPConfig)
    """Database Resident Connection Pooling (`cclass`, `purity`, `connection_tag`) settings."""
    auth_mode: str = "password"
    """Authentication mode (`"password"`, `"token"`, or `"external"` for SEPS wallets)."""
    externalauth: bool = False
    """Enable external SEPS wallet authentication via `cwallet.sso` or `ewallet.p12`."""
    access_token: str | None = None
    """Optional static IAM or OAuth2 bearer access token when `auth_mode="token"`."""
    token_auth_options: dict[str, str] | None = None
    """Optional token provider options passed to `GcpTokenCache` when `auth_mode="token"`."""
    session_callback: Callable[..., Any] | str | None = None
    """Optional callable or PL/SQL procedure name invoked on newly created or tag-mismatched sessions."""
    protocol: str | None = None
    """Optional Oracle Net transport protocol override (`"tcp"` or `"tcps"`)."""
    ssl_server_dn_match: bool | None = None
    """Optional override controlling TLS server certificate distinguished name verification."""
    ssl_server_cert_dn: str | None = None
    """Optional expected TLS server certificate distinguished name."""
    tcp_connect_timeout: float | None = None
    """Optional TCP connect timeout in seconds overriding descriptor defaults."""
    retry_count: int | None = None
    """Optional transparent TNS connect retry count."""
    retry_delay: int | None = None
    """Optional delay in seconds between TNS connect retries."""
    homogeneous: bool = True
    """Whether all pooled Oracle sessions authenticate with identical credentials."""
    timeout: float | None = None
    """Optional idle session timeout in seconds for pooled connections."""
    wait_timeout: float | None = None
    """Optional pool borrow wait timeout in milliseconds."""
    max_lifetime_session: float | None = None
    """Optional maximum pooled session lifetime in seconds."""
    ping_interval: float | None = None
    """Optional idle interval in seconds before checkout liveness pings."""
    driver_features: OracleDriverFeatures = msgspec.field(default_factory=OracleDriverFeatures)
    """Oracle 26ai `VECTOR`, `OSON`, Arrow, and Direct Path driver feature configuration."""
    client_identifier: str | None = None
    """Initial zero-RTT `V$SESSION.CLIENT_IDENTIFIER` tracing attribute."""
    module: str | None = None
    """Initial zero-RTT `V$SESSION.MODULE` tracing attribute."""
    action: str | None = None
    """Initial zero-RTT `V$SESSION.ACTION` tracing attribute."""
    ecid: str | None = None
    """Initial zero-RTT `V$SESSION.ECID` distributed execution context identifier."""
    context_namespace: str = "USERENV"
    """Default VPD application context namespace (`"USERENV"` uses `DBMS_SESSION.SET_IDENTIFIER`)."""
    context_package_proc: str | None = None
    """Optional trusted PL/SQL procedure (`"<SCHEMA>.<PKG>.<PROC>"` or `"<PKG>.<PROC>"`) setting VPD context."""
    context_clear_proc: str | None = None
    """Optional trusted PL/SQL procedure (`"<SCHEMA>.<PKG>.<CLEAR_PROC>"` or `"<PKG>.<CLEAR_PROC>"`) clearing VPD context."""
    pool_min_size: int = 1
    """Minimum number of pooled sessions maintained per worker."""
    pool_max_size: int = 10
    """Maximum number of pooled sessions permitted per worker."""
    statement_cache_size: int = 256
    """Maximum number of compiled statements cached in the shared-memory statement cache."""
    enable_reset_relay: bool = True
    """Route TCP sessions through the in-process TNS relay that recovers from reset markers; False connects directly."""
    broker: Any = None
    """Optional shared-memory `DatabaseBroker` coordinating cross-worker connection and statement leases."""
    tls_profile: str = "compatible"
    """TLS profile; only `compatible` is available for Oracle connections and `strict` is rejected."""

    def __post_init__(self) -> None:
        """Validate Oracle endpoints, external auth mode, and session callback configuration."""
        msgspec.structs.force_setattr(self, "tls_profile", OracleCore.normalize_tls_profile(self.tls_profile))
        host_norm = self.host.strip().lower()
        if host_norm in ("memory", ":memory:"):
            raise ImproperConfigurationError(
                f"Oracle host {self.host!r} is unsupported; configure a real Oracle listener hostname."
            )
        for field_name, raw_val in (("dsn", self.dsn), ("connect_descriptor_str", self.connect_descriptor_str)):
            if not raw_val:
                continue
            trimmed = raw_val.strip()
            lower = trimmed.lower()
            if (
                lower in (":memory:", "memory", "oracle://memory", "oracle+thin://memory")
                or lower.startswith(
                    (
                        "memory://",
                        "oracle://memory/",
                        "oracle://memory:",
                        "oracle+thin://memory/",
                        "oracle+thin://memory:",
                    )
                )
                or "://:memory:" in lower
            ):
                raise ImproperConfigurationError(
                    f"Oracle {field_name} {trimmed!r} is unsupported; configure a real Oracle TNS or EZConnect endpoint."
                )
        if self.externalauth and self.auth_mode.strip().lower() == "token":
            raise ImproperConfigurationError("Oracle externalauth=True cannot be combined with auth_mode='token'.")
        if self.externalauth and self.auth_mode != "external":
            msgspec.structs.force_setattr(self, "auth_mode", "external")
        if self.session_callback is not None:
            if isinstance(self.session_callback, str):
                try:
                    validate_identifier(self.session_callback, "session_callback", allow_dots=True)
                except ValueError as exc:
                    raise ImproperConfigurationError(
                        f"Invalid Oracle session_callback procedure name {self.session_callback!r}: {exc}"
                    ) from exc
            elif not callable(self.session_callback):
                raise ImproperConfigurationError(
                    "Oracle session_callback must be a callable, a PL/SQL procedure name string, or None."
                )

    def __repr__(self) -> str:
        """Return a redacted representation omitting passwords, wallet secrets, PEM/zip bytes, and tokens."""
        wallet_zip_repr: Any = "<redacted>" if isinstance(self.wallet_zip, (bytes, bytearray)) else self.wallet_zip
        token_opt_keys = sorted(self.token_auth_options) if self.token_auth_options is not None else None
        return (
            f"OracleConfig(dsn={_redact_oracle_dsn(self.dsn)!r}, host={self.host!r}, port={self.port!r}, "
            f"service_name={self.service_name!r}, sid={self.sid!r}, user={self.user!r}, "
            f"password={'<redacted>' if self.password else None!r}, proxy_user={self.proxy_user!r}, "
            f"session_timezone={self.session_timezone!r}, auth_mode={self.auth_mode!r}, "
            f"externalauth={self.externalauth!r}, wallet_path={self.wallet_path!r}, "
            f"wallet_password={'<redacted>' if self.wallet_password else None!r}, "
            f"pem_cert_data={'<redacted>' if self.pem_cert_data else None!r}, "
            f"wallet_zip={wallet_zip_repr!r}, tns_alias={self.tns_alias!r}, "
            f"access_token={'<redacted>' if self.access_token else None!r}, "
            f"token_auth_option_keys={token_opt_keys!r}, tls_profile={self.tls_profile!r}, "
            f"pool_min_size={self.pool_min_size!r}, pool_max_size={self.pool_max_size!r}, "
            f"enable_reset_relay={self.enable_reset_relay!r})"
        )

    def connect_descriptor(self) -> OracleConnectDescriptor:
        """Resolve the effective `OracleConnectDescriptor` in strict 4-tier priority order."""
        if self.connect_descriptor_str:
            return OracleConnectDescriptor.from_tns_descriptor(self.connect_descriptor_str)
        if isinstance(self.wallet_zip, (bytes, bytearray)):
            wallet = OracleWallet.from_zip_bytes(bytes(self.wallet_zip))
            alias = self.tns_alias or self.service_name
            resolved = wallet.resolve_alias(alias)
            if resolved is not None:
                return resolved
        elif self.wallet_zip is not None:
            wallet = OracleWallet.from_path(self.wallet_zip)
            alias = self.tns_alias or self.service_name
            resolved = wallet.resolve_alias(alias)
            if resolved is not None:
                return resolved
        if self.wallet_path:
            wallet = OracleWallet.from_path(self.wallet_path)
            alias = self.tns_alias or self.service_name
            resolved = wallet.resolve_alias(alias)
            if resolved is not None:
                return resolved
        if self.topology is not None:
            return OracleConnectDescriptor.from_tns_descriptor(self.topology.to_tns_descriptor())
        has_host_or_service_override = (
            self.host != "localhost" or self.port != 1521 or self.service_name != "FREEPDB1" or self.sid is not None
        )
        if self.dsn and (self.dsn != DEFAULT_ORACLE_DSN or not has_host_or_service_override):
            return OracleConnectDescriptor.from_tns_descriptor(self.dsn)
        effective_service_name: str | None = (
            None if (self.sid is not None and self.service_name == "FREEPDB1") else self.service_name
        )
        return OracleConnectDescriptor(
            host=self.host,
            port=self.port,
            service_name=effective_service_name,
            sid=self.sid,
            security_cert_dn=self.ssl_server_cert_dn,
            retry_count=int(self.retry_count) if self.retry_count is not None else 0,
            retry_delay=int(self.retry_delay) if self.retry_delay is not None else 0,
            transport_connect_timeout=(
                max(1, int(self.tcp_connect_timeout))
                if self.tcp_connect_timeout is not None and self.tcp_connect_timeout > 0
                else 0
            ),
            protocol=(self.protocol or "TCP").upper(),
        )

    def derive_pool(
        self,
        *,
        service_name: str | None = None,
        edition: str | None = None,
    ) -> Self:
        """Derive a secondary `OracleConfig` targeting a sibling PDB service or EBR edition."""
        target_svc = service_name or self.service_name
        return msgspec.structs.replace(
            self,
            service_name=target_svc,
            edition=edition if edition is not None else self.edition,
        )

    def session_attrs(self) -> OracleSessionAttrs:
        """Return the configured zero-RTT TTC session attributes."""
        return OracleSessionAttrs(
            client_identifier=self.client_identifier,
            module=self.module,
            action=self.action,
            ecid=self.ecid,
        )

    @classmethod
    def from_url(cls, url: str, **overrides: Any) -> Self:
        """Construct an `OracleConfig` from an `oracle://` URI."""
        kwargs: dict[str, Any] = {"dsn": url}
        if "://" in url:
            parsed = urlparse(url)
            if parsed.username and "user" not in overrides:
                kwargs["user"] = unquote(parsed.username)
            if parsed.password is not None and "password" not in overrides:
                kwargs["password"] = unquote(parsed.password)
            if parsed.hostname and "host" not in overrides:
                kwargs["host"] = parsed.hostname
            if parsed.port is not None and "port" not in overrides:
                kwargs["port"] = int(parsed.port)
            svc = parsed.path.lstrip("/")
            if svc and "service_name" not in overrides:
                kwargs["service_name"] = svc
        kwargs.update(overrides)
        return cls(**kwargs)

    def pool_key(self) -> tuple[Any, ...]:
        """Return the canonical shared-pool fingerprint tuple."""
        desc = self.connect_descriptor()
        return (
            "oracle",
            desc.host.lower(),
            int(desc.port),
            desc.service_name or desc.sid or "",
            self.user,
            self.proxy_user,
            self.session_timezone,
        )

    def to_client_kwargs(self) -> dict[str, Any]:
        """Build keyword arguments for `SyncOracleClient` and `AsyncOracleClient` from this configuration."""
        desc = self.connect_descriptor()
        service_name = desc.service_name or self.service_name or "FREEPDB1"
        wallet_location: str | None = str(self.wallet_path) if self.wallet_path is not None else None
        if wallet_location is None and isinstance(self.wallet_zip, (str, Path)):
            wallet_location = str(self.wallet_zip)
        connect_descriptor: str | None = None
        if (
            self.connect_descriptor_str is not None
            or self.topology is not None
            or (self.tns_alias is not None and wallet_location is None)
            or isinstance(self.wallet_zip, (bytes, bytearray))
        ):
            connect_descriptor = desc.to_tns_descriptor()
        dsn_arg: str | None = None
        if wallet_location is not None and self.tns_alias is not None:
            dsn_arg = self.tns_alias
        elif connect_descriptor is None and self.dsn and self.dsn != DEFAULT_ORACLE_DSN:
            dsn_arg = self.dsn
        token_opts = dict(self.token_auth_options) if self.token_auth_options is not None else None
        is_external = self.externalauth or self.auth_mode.strip().lower() == "external"
        effective_auth_mode = "external" if is_external else self.auth_mode
        effective_user: str | None = None if (is_external and self.user == "system") else (self.user or None)
        effective_password: str | None = None if (is_external and not self.password) else (self.password or None)
        effective_protocol = (self.protocol or desc.protocol).lower()
        effective_cert_dn = self.ssl_server_cert_dn if self.ssl_server_cert_dn is not None else desc.security_cert_dn
        effective_dn_match = (
            self.ssl_server_dn_match
            if self.ssl_server_dn_match is not None
            else (effective_cert_dn is not None or effective_protocol == "tcps")
        )
        connect_timeout = (
            float(self.tcp_connect_timeout)
            if self.tcp_connect_timeout is not None
            else (float(desc.transport_connect_timeout) if desc.transport_connect_timeout > 0 else 10.0)
        )
        stmtcachesize = max(0, int(self.statement_cache_size))
        return {
            "user": effective_user,
            "password": effective_password,
            "proxy_user": self.proxy_user,
            "session_timezone": self.session_timezone,
            "dsn": dsn_arg,
            "host": desc.host,
            "port": desc.port,
            "service_name": service_name,
            "sid": desc.sid,
            "tns_admin": self.tns_admin,
            "connect_descriptor": connect_descriptor,
            "protocol": effective_protocol,
            "ssl_server_dn_match": effective_dn_match,
            "ssl_server_cert_dn": effective_cert_dn,
            "tls_profile": self.tls_profile,
            "wallet_location": wallet_location,
            "wallet_password": self.wallet_password,
            "pem_cert_data": self.pem_cert_data,
            "cwallet_sso_data": bytes(self.wallet_zip) if isinstance(self.wallet_zip, (bytes, bytearray)) else None,
            "auth_mode": effective_auth_mode,
            "externalauth": is_external,
            "access_token": self.access_token,
            "token_auth_options": token_opts,
            "cclass": self.drcp.cclass,
            "purity": self.drcp.purity,
            "connection_tag": self.drcp.connection_tag,
            "stmtcachesize": stmtcachesize,
            "prefetchrows": self.driver_features.prefetchrows,
            "arraysize": self.driver_features.arraysize,
            "call_timeout_ms": None,
            "connect_timeout": connect_timeout,
            "enable_lowercase_column_names": self.driver_features.enable_lowercase_column_names,
            "client_identifier": self.client_identifier,
            "module": self.module,
            "action": self.action,
            "ecid": self.ecid,
            "enable_reset_relay": self.enable_reset_relay,
        }

    @classmethod
    def resolve_pool_kwargs(
        cls,
        config: "OracleConfig | None",
        overrides: Mapping[str, Any],
    ) -> "tuple[OracleConfig, dict[str, Any]]":
        """Resolve `OracleConfig` and native `_oracle` pool constructor keyword arguments."""
        config_fields = set(cls.__struct_fields__)
        cfg_overrides: dict[str, Any] = {k: v for k, v in overrides.items() if k in config_fields}
        if "min_size" in overrides and "pool_min_size" not in cfg_overrides:
            cfg_overrides["pool_min_size"] = int(overrides["min_size"])
        if "max_size" in overrides and "pool_max_size" not in cfg_overrides:
            cfg_overrides["pool_max_size"] = int(overrides["max_size"])
        if config is None:
            resolved_cfg = cls(**cfg_overrides)
        elif cfg_overrides:
            resolved_cfg = msgspec.structs.replace(config, **cfg_overrides)
        else:
            resolved_cfg = config

        kw = resolved_cfg.to_client_kwargs()
        acquire_timeout = (
            float(resolved_cfg.wait_timeout) / 1000.0
            if resolved_cfg.wait_timeout is not None and resolved_cfg.wait_timeout > 0
            else 30.0
        )
        max_lifetime = (
            float(resolved_cfg.max_lifetime_session)
            if resolved_cfg.max_lifetime_session is not None and resolved_cfg.max_lifetime_session > 0
            else 3600.0
        )
        idle_timeout = (
            float(resolved_cfg.timeout) if resolved_cfg.timeout is not None and resolved_cfg.timeout > 0 else 600.0
        )
        health_check_interval = (
            float(resolved_cfg.ping_interval)
            if resolved_cfg.ping_interval is not None and resolved_cfg.ping_interval >= 0
            else 30.0
        )
        kw.update(
            {
                "min_size": int(resolved_cfg.pool_min_size),
                "max_size": int(resolved_cfg.pool_max_size),
                "acquire_timeout": acquire_timeout,
                "reset_timeout": 10.0,
                "close_timeout": 30.0,
                "max_lifetime_seconds": max_lifetime,
                "idle_timeout_seconds": idle_timeout,
                "health_check_interval_seconds": health_check_interval,
            }
        )
        for k, v in overrides.items():
            if k in kw:
                kw[k] = v
        if "min_size" not in overrides and "max_size" in overrides and int(kw["max_size"]) >= 1:
            kw["min_size"] = min(int(kw["min_size"]), int(kw["max_size"]))
        return resolved_cfg, kw
