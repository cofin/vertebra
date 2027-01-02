"""Apache DataFusion session builder, native object-store, listing, lakehouse, and plan helpers."""

import os
import re
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any, Final, Literal, cast
from urllib.parse import unquote, urlparse

from vertebra.db.adapters.datafusion.config import DataFusionConfig, TableRegistration
from vertebra.db.adapters.datafusion.providers import LakeTableDataset
from vertebra.db.arrow import ArrowCursor
from vertebra.db.driver import NotSupportedError
from vertebra.storage import SyncObjectStore
from vertebra.storage.arrow import read_table_sync
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.module_loader import ensure_module, import_optional
from vertebra.utils.text import validate_identifier

__all__ = (
    "ARROW_STREAM_MEDIA_TYPE",
    "LAKE_FORMATS",
    "RELATIONAL_FORMATS",
    "REMOTE_OBJECT_STORE_SCHEMES",
    "DataFusionCore",
)

ARROW_STREAM_MEDIA_TYPE: Final[str] = "application/vnd.apache.arrow.stream"
REMOTE_OBJECT_STORE_SCHEMES: Final[tuple[str, ...]] = ("s3", "gs", "az", "r2", "oci")
NATIVE_OBJECT_STORE_SCHEMES: Final[tuple[str, ...]] = ("s3", "gs", "az", "r2", "http", "https", "file", "local")
LAKE_FORMATS: Final[frozenset[str]] = frozenset({"iceberg", "ducklake"})
RELATIONAL_FORMATS: Final[frozenset[str]] = frozenset(
    {"duckdb", "postgres", "oracle", "bigquery", "snowflake", "spanner"}
)
_TABLE_SCAN_RE: Final[re.Pattern[str]] = re.compile(r"TableScan:\s*([A-Za-z_][A-Za-z0-9_$#]*)")


class DataFusionCore:
    """Stateless session, Arrow coercion, native object-store, listing, lakehouse, and explain helpers."""

    @staticmethod
    def build_session_context(config: DataFusionConfig, *, datafusion_mod: Any = None) -> Any:
        """Build a configured ``datafusion.SessionContext`` from ``DataFusionConfig`` bounds."""
        mod = datafusion_mod if datafusion_mod is not None else ensure_module("datafusion", package="datafusion")
        session_config_cls = getattr(mod, "SessionConfig", None)
        runtime_builder_cls = getattr(mod, "RuntimeEnvBuilder", None)

        session_config: Any = None
        if callable(session_config_cls):
            cfg_obj = session_config_cls()
            with_target_partitions = getattr(cfg_obj, "with_target_partitions", None)
            if callable(with_target_partitions):
                cfg_obj = with_target_partitions(config.target_partitions)
            session_config = cfg_obj

        runtime_env: Any = None
        if callable(runtime_builder_cls):
            rt_obj = runtime_builder_cls()
            memory_bytes = config.memory_limit_mb * 1024 * 1024
            with_fair_spill_pool = getattr(rt_obj, "with_fair_spill_pool", None)
            if callable(with_fair_spill_pool):
                rt_obj = with_fair_spill_pool(memory_bytes)
            build_runtime = getattr(rt_obj, "build", None)
            if callable(build_runtime):
                rt_obj = build_runtime()
            runtime_env = rt_obj

        if session_config is not None and runtime_env is not None:
            return mod.SessionContext(session_config, runtime_env)
        if session_config is not None:
            return mod.SessionContext(session_config)
        return mod.SessionContext()

    @staticmethod
    def build_native_object_store(
        uri_or_prefix: str,
        *,
        options: Mapping[str, Any] | None = None,
        datafusion_mod: Any = None,
    ) -> tuple[str, str | None, Any]:
        """Construct a native ``datafusion.object_store`` backend returning ``(scheme, host, store)``."""
        cleaned = uri_or_prefix.strip()
        if not cleaned or "://" not in cleaned:
            msg = f"Object-store prefix {uri_or_prefix!r} must include a valid URI scheme"
            raise ImproperConfigurationError(msg)
        parsed = urlparse(cleaned)
        scheme = parsed.scheme.lower()
        if parsed.query or parsed.fragment:
            msg = f"Query and fragment components are not allowed in object-store prefix {uri_or_prefix!r}"
            raise ImproperConfigurationError(msg)
        if parsed.path:
            DataFusionCore._validate_store_key(uri_or_prefix, cleaned, parsed.path)
        mod = datafusion_mod if datafusion_mod is not None else ensure_module("datafusion", package="datafusion")
        obj_store_mod = getattr(mod, "object_store", None)
        if obj_store_mod is None:
            msg = "Installed datafusion package does not expose datafusion.object_store"
            raise NotSupportedError(msg)
        opts = dict(options or {})

        if scheme in {"s3", "r2"}:
            bucket = parsed.netloc
            if not bucket:
                msg = f"Object-store prefix {uri_or_prefix!r} is missing bucket name"
                raise ImproperConfigurationError(msg)
            s3_kwargs: dict[str, Any] = {}
            for key in (
                "region",
                "access_key_id",
                "secret_access_key",
                "session_token",
                "endpoint",
                "allow_http",
                "imdsv1_fallback",
            ):
                if key in opts and opts[key] is not None:
                    s3_kwargs[key] = opts[key]
            if scheme == "r2":
                if "endpoint" not in s3_kwargs and opts.get("account_id"):
                    s3_kwargs["endpoint"] = f"https://{opts['account_id']}.r2.cloudflarestorage.com"
                s3_kwargs.setdefault("region", "auto")
            return ("s3://", bucket, obj_store_mod.AmazonS3(bucket, **s3_kwargs))

        if scheme == "gs":
            bucket = parsed.netloc
            if not bucket:
                msg = f"Object-store prefix {uri_or_prefix!r} is missing bucket name"
                raise ImproperConfigurationError(msg)
            gs_kwargs: dict[str, Any] = {}
            sa_path = opts.get("service_account_path") or opts.get("service_account")
            if sa_path is not None:
                gs_kwargs["service_account_path"] = sa_path
            return ("gs://", bucket, obj_store_mod.GoogleCloud(bucket, **gs_kwargs))

        if scheme == "az":
            if not parsed.netloc:
                msg = f"Object-store prefix {uri_or_prefix!r} is missing Azure container or authority"
                raise ImproperConfigurationError(msg)
            if "@" in parsed.netloc:
                container, uri_account = parsed.netloc.split("@", 1)
            else:
                container, uri_account = parsed.netloc, None
            if not container.strip():
                msg = f"Object-store prefix {uri_or_prefix!r} is missing Azure container name"
                raise ImproperConfigurationError(msg)
            az_kwargs: dict[str, Any] = {}
            account = opts.get("account") or uri_account
            if account is not None:
                az_kwargs["account"] = account
            for key in (
                "access_key",
                "bearer_token",
                "client_id",
                "client_secret",
                "tenant_id",
                "sas_query_pairs",
                "use_emulator",
                "allow_http",
                "use_fabric_endpoint",
            ):
                if key in opts and opts[key] is not None:
                    az_kwargs[key] = opts[key]
            return ("az://", parsed.netloc, obj_store_mod.MicrosoftAzure(container, **az_kwargs))

        if scheme in {"http", "https"}:
            if not parsed.netloc:
                msg = f"HTTP object-store prefix {uri_or_prefix!r} is missing host"
                raise ImproperConfigurationError(msg)
            normalized_netloc = parsed.netloc.lower()
            origin = f"{scheme}://{normalized_netloc}"
            return (f"{scheme}://", normalized_netloc, obj_store_mod.Http(origin))

        if scheme in {"file", "local"}:
            DataFusionCore.resolve_local_path(cleaned)
            return ("file://", None, obj_store_mod.LocalFileSystem())

        msg = f"Unsupported native DataFusion object-store scheme {scheme!r} in {uri_or_prefix!r}"
        raise NotSupportedError(msg)

    @staticmethod
    def is_native_object_store(obj: Any) -> bool:
        """Return True when ``obj`` is a native ``datafusion.object_store`` backend."""
        datafusion_mod = import_optional("datafusion")
        if datafusion_mod is not None:
            obj_store_mod = getattr(datafusion_mod, "object_store", None)
            if obj_store_mod is not None:
                native_types = tuple(
                    cls
                    for cls in (
                        getattr(obj_store_mod, "AmazonS3", None),
                        getattr(obj_store_mod, "GoogleCloud", None),
                        getattr(obj_store_mod, "MicrosoftAzure", None),
                        getattr(obj_store_mod, "Http", None),
                        getattr(obj_store_mod, "LocalFileSystem", None),
                    )
                    if isinstance(cls, type)
                )
                if native_types and isinstance(obj, native_types):
                    return True
        mod_name = getattr(type(obj), "__module__", "")
        return mod_name == "datafusion.object_store" or mod_name.startswith("datafusion.object_store.")

    @staticmethod
    def coerce_arrow_table(table: Any) -> Any:
        """Normalize an ArrowCursor, PyArrow Table/RecordBatch, or `.to_pylist()` table into a `pyarrow.Table`."""
        pa = ensure_module("pyarrow", package="pyarrow")
        if isinstance(table, pa.Table):
            return table
        if isinstance(table, pa.RecordBatch):
            return pa.Table.from_batches([table])
        if isinstance(table, ArrowCursor):
            return table.to_pyarrow()
        to_pyarrow_fn = getattr(table, "to_pyarrow", None)
        if callable(to_pyarrow_fn):
            converted = to_pyarrow_fn()
            if isinstance(converted, pa.Table):
                return converted
            converted_pylist_fn = getattr(converted, "to_pylist", None)
            if callable(converted_pylist_fn):
                return pa.Table.from_pylist(list(cast("Any", converted_pylist_fn())))
        to_arrow_fn = getattr(table, "to_arrow", None)
        if callable(to_arrow_fn):
            converted_arrow = to_arrow_fn()
            if isinstance(converted_arrow, pa.Table):
                return converted_arrow
        to_pylist_fn = getattr(table, "to_pylist", None)
        if callable(to_pylist_fn):
            return pa.Table.from_pylist(list(cast("Any", to_pylist_fn())))
        msg = f"Unsupported table input for DataFusion registration: {type(table)!r}"
        raise TypeError(msg)

    @staticmethod
    def register_arrow_source(ctx: Any, name: str, arrow_table: Any) -> None:
        """Register an in-memory ``pyarrow.Table`` on a DataFusion ``SessionContext``."""
        from_arrow = getattr(ctx, "from_arrow", None)
        if callable(from_arrow):
            DataFusionCore._deregister_if_exists(ctx, name)
            from_arrow(arrow_table, name=name)
            return
        ctx.register_table(name, arrow_table)

    @staticmethod
    def register_dataset(ctx: Any, name: str, dataset: Any) -> None:
        """Register a PyArrow-compatible ``Dataset`` provider on ``ctx``."""
        if ctx is None:
            return
        DataFusionCore._deregister_if_exists(ctx, name)
        register_dataset_fn = getattr(ctx, "register_dataset", None)
        if callable(register_dataset_fn):
            register_dataset_fn(name, dataset)
            return
        arrow_table = dataset.scanner().to_table()
        DataFusionCore.register_arrow_source(ctx, name, arrow_table)

    @staticmethod
    def is_remote_object_store_uri(uri: str) -> bool:
        """Return True when ``uri`` uses a supported remote object-store scheme."""
        parsed = urlparse(uri.strip())
        return parsed.scheme.lower() in REMOTE_OBJECT_STORE_SCHEMES

    @staticmethod
    def split_object_store_uri(uri: str) -> tuple[str, str]:
        """Split a remote object-store URI into ``(base_url, key)``."""
        cleaned = uri.strip()
        if not cleaned or "://" not in cleaned:
            msg = f"Invalid object-store URI {uri!r}: expected '<scheme>://<bucket>/<key>'"
            raise ImproperConfigurationError(msg)
        parsed = urlparse(cleaned)
        scheme = parsed.scheme.lower()
        if not scheme:
            msg = f"Invalid object-store URI {uri!r}: missing scheme"
            raise ImproperConfigurationError(msg)
        if scheme not in REMOTE_OBJECT_STORE_SCHEMES:
            msg = f"Unsupported remote object-store URI scheme {scheme!r} in {uri!r}"
            raise NotSupportedError(msg)
        if not parsed.netloc:
            msg = f"Object-store URI {uri!r} is missing bucket or authority"
            raise ImproperConfigurationError(msg)
        key = parsed.path.lstrip("/")
        if not key:
            msg = f"Object-store URI {uri!r} is missing an object key"
            raise ImproperConfigurationError(msg)
        return f"{scheme}://{parsed.netloc}", key

    @staticmethod
    def normalize_store_prefix(prefix: str, *, allow_http: bool = False) -> str:
        """Normalize an object-store registration prefix for longest-prefix matching."""
        cleaned = prefix.strip()
        if not cleaned or "://" not in cleaned:
            msg = f"Object-store prefix {prefix!r} must include a valid URI scheme"
            raise ImproperConfigurationError(msg)
        parsed = urlparse(cleaned)
        scheme = parsed.scheme.lower()
        if not scheme:
            msg = f"Object-store prefix {prefix!r} must include a valid URI scheme"
            raise ImproperConfigurationError(msg)
        if parsed.query or parsed.fragment:
            msg = f"Query and fragment components are not allowed in object-store prefix {prefix!r}"
            raise ImproperConfigurationError(msg)
        if parsed.path:
            DataFusionCore._validate_store_key(prefix, cleaned, parsed.path)
        allowed_schemes = set(REMOTE_OBJECT_STORE_SCHEMES) | {"file", "local", "memory"}
        if allow_http:
            allowed_schemes |= {"http", "https"}
        if scheme not in allowed_schemes:
            msg = f"Unsupported object-store scheme {scheme!r} in prefix {prefix!r}"
            raise NotSupportedError(msg)
        if scheme in (*REMOTE_OBJECT_STORE_SCHEMES, "http", "https") and not parsed.netloc:
            msg = f"Object-store prefix {prefix!r} is missing bucket or authority"
            raise ImproperConfigurationError(msg)
        if scheme in {"file", "local"} and parsed.netloc and parsed.netloc.lower() != "localhost":
            msg = f"Unsupported non-local file URI host {parsed.netloc!r} in {prefix!r}"
            raise ImproperConfigurationError(msg)
        netloc = parsed.netloc.lower() if scheme in {"http", "https"} else parsed.netloc
        if not netloc and not parsed.path.strip("/"):
            return f"{scheme}://"
        if netloc:
            return f"{scheme}://{netloc}{parsed.path.rstrip('/')}"
        return f"{scheme}://{parsed.path.rstrip('/')}"

    @staticmethod
    def resolve_remote_store(
        uri: str,
        *,
        stores: Mapping[str, SyncObjectStore] | None = None,
        storage_options: Mapping[str, Any] | None = None,
    ) -> tuple[SyncObjectStore, str, bool]:
        """Resolve a remote URI to ``(store, key, is_ephemeral)`` using registered prefixes or a new store."""
        uri_base, full_key = DataFusionCore.split_object_store_uri(uri)
        normalized_uri = f"{uri_base}/{full_key}"
        best_prefix = ""
        best_store: SyncObjectStore | None = None
        for raw_prefix, candidate in (stores or {}).items():
            norm_prefix = DataFusionCore.normalize_store_prefix(raw_prefix)
            if normalized_uri.startswith(f"{norm_prefix}/") and len(norm_prefix) > len(best_prefix):
                best_prefix = norm_prefix
                best_store = candidate
        if best_store is not None:
            rel_key = normalized_uri[len(best_prefix) + 1 :]
            if not rel_key:
                msg = f"Object-store URI {uri!r} is missing an object key under {best_prefix!r}"
                raise ImproperConfigurationError(msg)
            return best_store, rel_key, False

        options: dict[str, str] | None = (
            {str(k): (str(v).lower() if isinstance(v, bool) else str(v)) for k, v in storage_options.items()}
            if storage_options
            else None
        )
        return SyncObjectStore(uri_base, options=options), full_key, True

    @staticmethod
    def validate_table_registration(
        registration: TableRegistration,
        *,
        native_stores: Mapping[str, Any] | None = None,
    ) -> None:
        """Validate source format and URI scheme before registration or lazy context initialization."""
        if registration.format not in ("parquet", "csv", "ndjson"):
            msg = f"Unsupported DataFusion source format {registration.format!r} for table {registration.name!r}"
            raise NotSupportedError(msg)
        cleaned_uri = registration.uri.strip()
        if not cleaned_uri:
            msg = f"Table {registration.name!r} URI must not be empty"
            raise ImproperConfigurationError(msg)
        if registration.table_partition_cols:
            DataFusionCore._resolve_partition_cols(registration.table_partition_cols)
        if "://" in cleaned_uri:
            parsed = urlparse(cleaned_uri)
            scheme = parsed.scheme.lower()
            if not scheme:
                msg = f"Invalid URI {registration.uri!r} for table {registration.name!r}"
                raise ImproperConfigurationError(msg)
            if scheme in NATIVE_OBJECT_STORE_SCHEMES or scheme in REMOTE_OBJECT_STORE_SCHEMES:
                DataFusionCore._validate_store_key(registration.name, cleaned_uri, parsed.path)
            if scheme in {"file", "local"}:
                DataFusionCore.resolve_local_path(cleaned_uri)
                DataFusionCore._match_native_store_prefix(cleaned_uri, native_stores)
                return
            if scheme in REMOTE_OBJECT_STORE_SCHEMES:
                DataFusionCore.split_object_store_uri(cleaned_uri)
                DataFusionCore._match_native_store_prefix(cleaned_uri, native_stores)
                return
            if scheme in {"http", "https"}:
                if DataFusionCore._match_native_store_prefix(cleaned_uri, native_stores) is not None:
                    return
                msg = (
                    f"Unsupported unregistered {scheme!r} URI for DataFusion table {registration.name!r}; "
                    "register an explicit Http object store first"
                )
                raise NotSupportedError(msg)
            msg = f"Unsupported URI scheme {scheme!r} for DataFusion table {registration.name!r}"
            raise NotSupportedError(msg)
        parsed = urlparse(cleaned_uri)
        if parsed.scheme and len(parsed.scheme) > 1:
            msg = f"Unsupported URI scheme {parsed.scheme.lower()!r} for DataFusion table {registration.name!r}"
            raise NotSupportedError(msg)

    @staticmethod
    def resolve_local_path(uri: str) -> str:
        """Convert a ``file://`` or ``local://`` URI or filesystem path into a normalized local path string."""
        parsed = urlparse(uri)
        scheme = parsed.scheme.lower()
        if scheme in {"file", "local"}:
            if parsed.netloc and parsed.netloc.lower() != "localhost":
                msg = f"Unsupported non-local file URI host {parsed.netloc!r} in {uri!r}"
                raise ImproperConfigurationError(msg)
            return str(Path(unquote(parsed.path)))
        if parsed.scheme and len(parsed.scheme) > 1:
            msg = f"Cannot resolve remote URI {uri!r} as a local filesystem path"
            raise NotSupportedError(msg)
        return uri

    @staticmethod
    def register_listing_source(
        ctx: Any,
        registration: TableRegistration,
        *,
        native_stores: Mapping[str, Any] | None = None,
        stores: Mapping[str, SyncObjectStore] | None = None,
        storage_options: Mapping[str, Any] | None = None,
    ) -> None:
        """Register a local or remote Parquet, CSV, or NDJSON source preferring native DataFusion scans."""
        DataFusionCore.validate_table_registration(registration, native_stores=native_stores)
        cleaned = registration.uri.strip()
        resolved_pa_cols = DataFusionCore._resolve_partition_cols(registration.table_partition_cols)

        native_match = DataFusionCore._match_native_store_prefix(cleaned, native_stores)
        sync_match_prefix = DataFusionCore._match_sync_store_prefix(cleaned, stores)

        if native_match is not None and (sync_match_prefix is None or len(native_match[0]) >= len(sync_match_prefix)):
            native_scheme = native_match[1][0]
            target_uri = DataFusionCore._rewrite_native_uri(cleaned, native_scheme)
            DataFusionCore._register_native_listing(
                ctx,
                registration,
                target_uri=target_uri,
                resolved_pa_cols=resolved_pa_cols,
            )
            return

        if DataFusionCore.is_remote_object_store_uri(cleaned):
            effective_options = (
                storage_options if storage_options is not None else (registration.storage_options or None)
            )
            store, key, ephemeral = DataFusionCore.resolve_remote_store(
                cleaned,
                stores=stores,
                storage_options=effective_options,
            )
            try:
                DataFusionCore.register_store_source(
                    ctx,
                    registration.name,
                    store,
                    key,
                    file_format=cast("Literal['parquet', 'csv', 'ndjson']", registration.format),
                )
            finally:
                if ephemeral:
                    store.close()
            return

        target = (
            DataFusionCore.resolve_local_path(cleaned)
            if urlparse(cleaned).scheme.lower() in {"file", "local"}
            else cleaned
        )
        local_reg = TableRegistration(
            name=registration.name,
            uri=target,
            format=registration.format,
            table_partition_cols=registration.table_partition_cols,
            file_extension=registration.file_extension,
        )
        DataFusionCore._register_local_path_source(ctx, local_reg, resolved_pa_cols=resolved_pa_cols)

    @staticmethod
    def register_file_source(
        ctx: Any,
        registration: TableRegistration,
        *,
        native_stores: Mapping[str, Any] | None = None,
        stores: Mapping[str, SyncObjectStore] | None = None,
        storage_options: Mapping[str, Any] | None = None,
    ) -> None:
        """Register a local or remote Parquet, CSV, or NDJSON source with the DataFusion ``SessionContext``."""
        DataFusionCore.register_listing_source(
            ctx,
            registration,
            native_stores=native_stores,
            stores=stores,
            storage_options=storage_options,
        )

    @staticmethod
    def open_lake_dataset(
        name: str,
        lake_table_or_reg: Any,
        *,
        snapshot_id: int | None = None,
    ) -> tuple[TableRegistration, LakeTableDataset, Any | None]:
        """Open a ``LakeTableDataset`` and return ``(registration, dataset, owned_catalog)``."""
        if isinstance(lake_table_or_reg, TableRegistration):
            if lake_table_or_reg.format not in LAKE_FORMATS:
                msg = f"Unsupported lakehouse format {lake_table_or_reg.format!r} for table {name!r}"
                raise NotSupportedError(msg)
            ensure_module("vertebra.db.lake._native", package="vertebra-core[lake]", extra="lake")
            lake_mod = ensure_module("vertebra.db.lake", package="vertebra-core[lake]", extra="lake")
            effective_snapshot = snapshot_id if snapshot_id is not None else lake_table_or_reg.snapshot_id
            opened_table, owned_catalog = DataFusionCore._open_lake_table_from_registration(lake_mod, lake_table_or_reg)
            try:
                dataset = LakeTableDataset(opened_table, snapshot_id=effective_snapshot)
            except BaseException:
                DataFusionCore._close_catalog(owned_catalog)
                raise
            reg = TableRegistration(
                name=name,
                uri=lake_table_or_reg.uri,
                format=lake_table_or_reg.format,
                storage_options=dict(lake_table_or_reg.storage_options),
                snapshot_id=effective_snapshot,
                source_table=lake_table_or_reg.source_table,
                catalog_uri=lake_table_or_reg.catalog_uri,
            )
            return reg, dataset, owned_catalog

        effective_snapshot = snapshot_id if snapshot_id is not None else getattr(lake_table_or_reg, "snapshot_id", None)
        raw_format = str(getattr(lake_table_or_reg, "format", "iceberg")).strip().lower()
        fmt: Literal["iceberg", "ducklake"] = "ducklake" if raw_format == "ducklake" else "iceberg"
        raw_uri = getattr(lake_table_or_reg, "uri", None) or getattr(lake_table_or_reg, "location", None)
        uri = str(raw_uri) if isinstance(raw_uri, str) and raw_uri.strip() else f"{fmt}://{name}"
        dataset = LakeTableDataset(lake_table_or_reg, snapshot_id=effective_snapshot)
        reg = TableRegistration(name=name, uri=uri, format=fmt, snapshot_id=effective_snapshot)
        return reg, dataset, None

    @staticmethod
    def register_lake_source(
        ctx: Any,
        name: str,
        lake_table_or_reg: Any,
        *,
        snapshot_id: int | None = None,
    ) -> TableRegistration:
        """Register an Iceberg or DuckLake table or ``TableRegistration`` on ``ctx`` via ``LakeTableDataset``."""
        reg, dataset, owned_catalog = DataFusionCore.open_lake_dataset(
            name,
            lake_table_or_reg,
            snapshot_id=snapshot_id,
        )
        try:
            DataFusionCore.register_dataset(ctx, name, dataset)
        except BaseException:
            DataFusionCore._close_catalog(owned_catalog)
            raise
        return reg

    @staticmethod
    def register_store_source(
        ctx: Any,
        name: str,
        store: SyncObjectStore,
        key: str,
        *,
        file_format: Literal["parquet", "csv", "ndjson"] = "parquet",
    ) -> tuple[TableRegistration, Any | None]:
        """Register a Parquet, CSV, or NDJSON object from a ``SyncObjectStore`` with the session context."""
        raw_format: object = file_format
        if raw_format not in ("parquet", "csv", "ndjson"):
            msg = f"Unsupported DataFusion source format {file_format!r} for table {name!r}"
            raise NotSupportedError(msg)
        cleaned_key = key.lstrip("/")
        if not cleaned_key:
            msg = f"Object key must not be empty for table {name!r}"
            raise ImproperConfigurationError(msg)
        decoded_key = DataFusionCore._validate_store_key(name, key, cleaned_key)
        base = store.url.rstrip("/")
        uri = f"{store.url}{cleaned_key}" if store.url.endswith("://") else f"{base}/{cleaned_key}"
        reg = TableRegistration(name=name, uri=uri, format=file_format)
        store_scheme = str(getattr(store, "scheme", "")).lower()
        url_scheme = urlparse(store.url).scheme.lower()
        if store_scheme in {"file", "local"} or url_scheme in {"file", "local"}:
            root_real = os.path.realpath(DataFusionCore.resolve_local_path(store.url))
            target_real = os.path.realpath(str(Path(root_real) / decoded_key))
            try:
                in_root = os.path.commonpath([root_real, target_real]) == root_real
            except ValueError:
                in_root = False
            if not in_root or target_real == root_real:
                msg = f"Path traversal outside storage root rejected for table {name!r}: {key!r}"
                raise ImproperConfigurationError(msg)
            if ctx is not None:
                local_reg = TableRegistration(name=name, uri=target_real, format=file_format)
                arrow_table = DataFusionCore._register_local_path_source(ctx, local_reg)
                return reg, arrow_table
            return reg, None

        pa = ensure_module("pyarrow", package="pyarrow")
        if file_format == "parquet":
            if callable(getattr(store, "open_reader", None)):
                arrow_table = read_table_sync(store, cleaned_key, file_format="parquet")
            else:
                pq = ensure_module("pyarrow.parquet", package="pyarrow")
                arrow_table = pq.read_table(pa.BufferReader(store.get(cleaned_key)))
        elif file_format == "csv":
            pa_csv = ensure_module("pyarrow.csv", package="pyarrow")
            arrow_table = pa_csv.read_csv(pa.BufferReader(store.get(cleaned_key)))
        else:
            pa_json = ensure_module("pyarrow.json", package="pyarrow")
            arrow_table = pa_json.read_json(pa.BufferReader(store.get(cleaned_key)))
        if ctx is not None:
            DataFusionCore.register_arrow_source(ctx, name, arrow_table)
        return reg, arrow_table

    @staticmethod
    def register_store_parquet(
        ctx: Any,
        name: str,
        store: SyncObjectStore,
        key: str,
    ) -> tuple[TableRegistration, Any | None]:
        """Register a Parquet object from a ``SyncObjectStore`` with the session context."""
        return DataFusionCore.register_store_source(
            ctx,
            name,
            store,
            key,
            file_format="parquet",
        )

    @staticmethod
    def format_explain_plan(
        ctx: Any,
        sql: str,
        *,
        mode: str = "in_process",
        media_type: str = ARROW_STREAM_MEDIA_TYPE,
        registered_tables: Mapping[str, TableRegistration] | None = None,
        param_values: Mapping[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Execute ``ctx.sql(sql)`` and extract logical and physical plan text from DataFusion."""
        df = ctx.sql(sql, param_values=dict(param_values)) if param_values else ctx.sql(sql)
        logical_plan = ""
        physical_plan = ""

        logical_fn = getattr(df, "logical_plan", None)
        if callable(logical_fn):
            lp_obj = logical_fn()
            display_fn = getattr(lp_obj, "display_indent", None)
            logical_plan = str(display_fn()) if callable(display_fn) else str(lp_obj)

        exec_fn = getattr(df, "execution_plan", None)
        if callable(exec_fn):
            pp_obj = exec_fn()
            display_fn = getattr(pp_obj, "display_indent", None)
            physical_plan = str(display_fn()) if callable(display_fn) else str(pp_obj)

        explain_fn = getattr(df, "explain", None)
        if (not logical_plan or not physical_plan) and callable(explain_fn):
            explain_out = explain_fn()
            if isinstance(explain_out, Mapping):
                if not logical_plan:
                    logical_plan = str(explain_out.get("logical_plan") or explain_out.get("plan") or "")
                if not physical_plan:
                    physical_plan = str(explain_out.get("physical_plan") or "")
            elif isinstance(explain_out, str) and not logical_plan:
                logical_plan = explain_out
            elif (
                explain_out is None
                and not logical_plan
                and not physical_plan
                and not sql.lstrip().upper().startswith("EXPLAIN")
            ):
                explain_df = (
                    ctx.sql(f"EXPLAIN {sql}", param_values=dict(param_values))
                    if param_values
                    else ctx.sql(f"EXPLAIN {sql}")
                )
                to_arrow = getattr(explain_df, "to_arrow_table", None)
                if callable(to_arrow):
                    explain_table = cast("Any", to_arrow())
                    for row in explain_table.to_pylist():
                        plan_type = str(row.get("plan_type", "")).lower()
                        plan_body = str(row.get("plan", ""))
                        if "logical" in plan_type and not logical_plan:
                            logical_plan = plan_body
                        elif "physical" in plan_type and not physical_plan:
                            physical_plan = plan_body

        combined_plan = "\n\n".join(part for part in (logical_plan, physical_plan) if part)
        referenced_tables = DataFusionCore._extract_referenced_tables(
            combined_plan,
            sql,
            registered_tables,
        )
        return {
            "mode": mode,
            "media_type": media_type,
            "logical_plan": logical_plan,
            "physical_plan": physical_plan,
            "plan": combined_plan,
            "referenced_tables": referenced_tables,
            "sql": sql,
        }

    @staticmethod
    def _deregister_if_exists(ctx: Any, name: str) -> None:
        table_exist = getattr(ctx, "table_exist", None)
        deregister_table = getattr(ctx, "deregister_table", None)
        if callable(table_exist) and callable(deregister_table) and table_exist(name):
            deregister_table(name)

    @staticmethod
    def _close_catalog(catalog: Any) -> None:
        close_fn = getattr(catalog, "close", None)
        if callable(close_fn):
            try:
                close_fn()
            except (RuntimeError, OSError, ValueError):
                return

    @staticmethod
    def _resolve_partition_cols(
        table_partition_cols: Sequence[tuple[Any, str | Any]] | None,
    ) -> list[tuple[str, Any]]:
        """Convert ``(column_name, type_name_or_pa_type)`` pairs into ``(column_name, pyarrow.DataType)``."""
        if not table_partition_cols:
            return []
        pa = ensure_module("pyarrow", package="pyarrow")
        type_map: dict[str, Any] = {
            "int8": pa.int8(),
            "tinyint": pa.int8(),
            "int16": pa.int16(),
            "smallint": pa.int16(),
            "int32": pa.int32(),
            "int": pa.int32(),
            "integer": pa.int32(),
            "int64": pa.int64(),
            "bigint": pa.int64(),
            "uint8": pa.uint8(),
            "uint16": pa.uint16(),
            "uint32": pa.uint32(),
            "uint64": pa.uint64(),
            "float16": pa.float16(),
            "float32": pa.float32(),
            "float": pa.float32(),
            "float64": pa.float64(),
            "double": pa.float64(),
            "bool": pa.bool_(),
            "boolean": pa.bool_(),
            "utf8": pa.string(),
            "string": pa.string(),
            "str": pa.string(),
            "varchar": pa.string(),
            "text": pa.string(),
            "large_utf8": pa.large_string(),
            "large_string": pa.large_string(),
            "binary": pa.binary(),
            "large_binary": pa.large_binary(),
            "date32": pa.date32(),
            "date": pa.date32(),
            "date64": pa.date64(),
            "timestamp": pa.timestamp("us"),
            "timestamp[s]": pa.timestamp("s"),
            "timestamp[ms]": pa.timestamp("ms"),
            "timestamp[us]": pa.timestamp("us"),
            "timestamp[ns]": pa.timestamp("ns"),
        }
        resolved: list[tuple[str, Any]] = []
        seen_names: set[str] = set()
        for col_name, raw_type in table_partition_cols:
            if not isinstance(col_name, str) or not col_name or not col_name.strip():
                msg = "Partition column name must be a non-empty string"
                raise ImproperConfigurationError(msg)
            validate_identifier(col_name, field_name="partition column", allow_dots=False)
            if col_name in seen_names:
                msg = f"Duplicate partition column name {col_name!r}"
                raise ImproperConfigurationError(msg)
            seen_names.add(col_name)
            if isinstance(raw_type, pa.DataType):
                resolved.append((col_name, raw_type))
                continue
            if isinstance(raw_type, str):
                normalized = raw_type.strip().lower()
                pa_type = type_map.get(normalized)
                if pa_type is not None:
                    resolved.append((col_name, pa_type))
                    continue
            msg = f"Unsupported partition column type {raw_type!r} for column {col_name!r}"
            raise ImproperConfigurationError(msg)
        return resolved

    @staticmethod
    def _open_lake_table_from_registration(lake_mod: Any, registration: TableRegistration) -> tuple[Any, Any | None]:
        table_name = registration.source_table or registration.name
        storage_opts = {str(k): str(v) for k, v in registration.storage_options.items()}
        if registration.format == "iceberg":
            cfg_cls: Any = getattr(lake_mod, "IcebergCatalogConfig", None)
            cat_cls: Any = getattr(lake_mod, "SyncLakeCatalog", None)
            if callable(cfg_cls) and callable(cat_cls):
                catalog_uri = registration.catalog_uri or ""
                if catalog_uri.lower().startswith(("http://", "https://")):
                    cfg = cfg_cls(
                        mode="rest",
                        uri=catalog_uri,
                        warehouse=registration.uri,
                        storage_options=storage_opts,
                    )
                else:
                    cfg = cfg_cls(
                        mode="storage",
                        warehouse=registration.catalog_uri or registration.uri,
                        storage_options=storage_opts,
                    )
                catalog: Any = cat_cls(cfg)
                try:
                    return catalog.load_table(table_name), catalog
                except BaseException:
                    DataFusionCore._close_catalog(catalog)
                    raise
        else:
            cfg_cls = getattr(lake_mod, "DuckLakeCatalogConfig", None)
            cat_cls = getattr(lake_mod, "SyncLakeCatalog", None)
            if callable(cfg_cls) and callable(cat_cls):
                cfg = cfg_cls(
                    data_path=registration.uri,
                    metadata_url=registration.catalog_uri or registration.uri,
                    storage_options=storage_opts,
                )
                catalog = cat_cls(cfg)
                try:
                    return catalog.load_table(table_name), catalog
                except BaseException:
                    DataFusionCore._close_catalog(catalog)
                    raise
        open_fn = getattr(lake_mod, "open_table", None)
        if callable(open_fn):
            return (
                open_fn(
                    registration.uri,
                    format=registration.format,
                    catalog_uri=registration.catalog_uri,
                    table=table_name,
                    storage_options=dict(registration.storage_options),
                ),
                None,
            )
        msg = f"vertebra.db.lake does not expose a compatible catalog loader for format {registration.format!r}"
        raise ImproperConfigurationError(msg)

    @staticmethod
    def _match_native_store_prefix(
        uri: str,
        native_stores: Mapping[str, Any] | None,
    ) -> tuple[str, tuple[str, str | None, Any]] | None:
        if not native_stores:
            return None
        parsed = urlparse(uri)
        scheme = parsed.scheme.lower()
        if not scheme:
            return None
        if scheme in NATIVE_OBJECT_STORE_SCHEMES:
            DataFusionCore._validate_store_key(uri, uri, parsed.path)

        best_prefix = ""
        best_entry: tuple[str, str | None, Any] | None = None

        if scheme in {"file", "local"}:
            target_local = DataFusionCore.resolve_local_path(uri)
            target_posix = Path(target_local).as_posix().rstrip("/") or "/"
            target_real = os.path.realpath(target_local)
            for raw_prefix, entry in native_stores.items():
                norm_prefix = DataFusionCore.normalize_store_prefix(raw_prefix, allow_http=True)
                prefix_scheme = urlparse(norm_prefix).scheme.lower()
                if prefix_scheme not in {"file", "local"}:
                    continue
                if norm_prefix in {"file://", "local://"}:
                    if len(norm_prefix) > len(best_prefix):
                        best_prefix = norm_prefix
                        best_entry = entry
                    continue
                prefix_local = DataFusionCore.resolve_local_path(norm_prefix)
                prefix_posix = Path(prefix_local).as_posix().rstrip("/") or "/"
                prefix_real = os.path.realpath(prefix_local)
                lexical_match = target_posix == prefix_posix or target_posix.startswith(f"{prefix_posix}/")
                try:
                    canonical_in = os.path.commonpath([prefix_real, target_real]) == prefix_real
                except ValueError:
                    canonical_in = False
                if lexical_match and not canonical_in:
                    msg = f"Path traversal outside storage root rejected for URI {uri!r}"
                    raise ImproperConfigurationError(msg)
                if canonical_in and len(norm_prefix) > len(best_prefix):
                    best_prefix = norm_prefix
                    best_entry = entry
        else:
            netloc = parsed.netloc.lower() if scheme in {"http", "https"} else parsed.netloc
            normalized_uri = f"{scheme}://{netloc}{parsed.path}" if netloc else f"{scheme}://{parsed.path}"
            for raw_prefix, entry in native_stores.items():
                norm_prefix = DataFusionCore.normalize_store_prefix(raw_prefix, allow_http=True)
                matches = (
                    normalized_uri == norm_prefix
                    or normalized_uri.startswith(f"{norm_prefix}/")
                    or (norm_prefix.endswith("://") and normalized_uri.startswith(norm_prefix))
                )
                if matches and len(norm_prefix) > len(best_prefix):
                    best_prefix = norm_prefix
                    best_entry = entry

        if best_entry is None:
            return None
        if parsed.query or parsed.fragment:
            msg = f"Query and fragment components are not allowed in native object-store URI {uri!r}"
            raise ImproperConfigurationError(msg)
        return best_prefix, best_entry

    @staticmethod
    def _match_sync_store_prefix(
        uri: str,
        stores: Mapping[str, SyncObjectStore] | None,
    ) -> str | None:
        if not stores:
            return None
        parsed = urlparse(uri)
        scheme = parsed.scheme.lower()
        if not scheme or not parsed.netloc:
            return None
        normalized_uri = f"{scheme}://{parsed.netloc}{parsed.path}"
        best_prefix = ""
        for raw_prefix in stores:
            norm_prefix = DataFusionCore.normalize_store_prefix(raw_prefix)
            if normalized_uri.startswith(f"{norm_prefix}/") and len(norm_prefix) > len(best_prefix):
                best_prefix = norm_prefix
        return best_prefix or None

    @staticmethod
    def _rewrite_native_uri(uri: str, target_scheme: str) -> str:
        parsed = urlparse(uri)
        scheme = parsed.scheme.lower()
        expected = target_scheme.rstrip(":/")
        if expected == "file" and scheme in {"file", "local"}:
            local_path = DataFusionCore.resolve_local_path(uri)
            posix_path = Path(local_path).as_posix()
            if Path(local_path).is_dir() and not posix_path.endswith("/"):
                posix_path = f"{posix_path}/"
            return f"file://{posix_path}"
        if scheme == "r2" and expected == "s3":
            return f"s3://{parsed.netloc}{parsed.path}"
        if scheme in {"http", "https"}:
            return f"{scheme}://{parsed.netloc.lower()}{parsed.path}"
        return uri

    @staticmethod
    def _register_native_listing(
        ctx: Any,
        registration: TableRegistration,
        *,
        target_uri: str,
        resolved_pa_cols: list[tuple[str, Any]],
    ) -> None:
        DataFusionCore._deregister_if_exists(ctx, registration.name)
        fmt = registration.format
        if fmt == "parquet":
            ext = registration.file_extension or ".parquet"
            register_listing = getattr(ctx, "register_listing_table", None)
            if callable(register_listing):
                register_listing(
                    registration.name,
                    target_uri,
                    table_partition_cols=resolved_pa_cols or None,
                    file_extension=ext,
                )
                return
            register_parquet = getattr(ctx, "register_parquet", None)
            if callable(register_parquet):
                register_parquet(registration.name, target_uri)
                return
            msg = f"SessionContext cannot register native Parquet listing source {target_uri!r}"
            raise NotSupportedError(msg)

        if fmt == "csv":
            ext = registration.file_extension or ".csv"
            register_csv = getattr(ctx, "register_csv", None)
            if not callable(register_csv):
                msg = f"SessionContext cannot register native CSV listing source {target_uri!r}"
                raise NotSupportedError(msg)
            datafusion_mod = import_optional("datafusion")
            csv_opts_cls = getattr(datafusion_mod, "CsvReadOptions", None) if datafusion_mod is not None else None
            if callable(csv_opts_cls):
                options = csv_opts_cls(
                    file_extension=ext,
                    table_partition_cols=resolved_pa_cols or None,
                )
                register_csv(registration.name, target_uri, options=options)
            else:
                register_csv(registration.name, target_uri, file_extension=ext)
            return

        ext = registration.file_extension or DataFusionCore._infer_json_extension(target_uri)
        register_json = getattr(ctx, "register_json", None)
        if not callable(register_json):
            msg = f"SessionContext cannot register native NDJSON listing source {target_uri!r}"
            raise NotSupportedError(msg)
        register_json(
            registration.name,
            target_uri,
            file_extension=ext,
            table_partition_cols=resolved_pa_cols or None,
        )

    @staticmethod
    def _register_local_path_source(
        ctx: Any,
        registration: TableRegistration,
        *,
        resolved_pa_cols: list[tuple[str, Any]] | None = None,
    ) -> Any | None:
        DataFusionCore._deregister_if_exists(ctx, registration.name)
        fmt = registration.format
        target = registration.uri
        pa_cols = (
            resolved_pa_cols
            if resolved_pa_cols is not None
            else DataFusionCore._resolve_partition_cols(registration.table_partition_cols)
        )
        target_path = Path(target)
        is_dir = target_path.is_dir()

        if fmt == "parquet":
            ext = registration.file_extension or ".parquet"
            register_listing = getattr(ctx, "register_listing_table", None)
            if callable(register_listing) and (is_dir or pa_cols or registration.file_extension is not None):
                register_listing(
                    registration.name,
                    target,
                    table_partition_cols=pa_cols or None,
                    file_extension=ext,
                )
                return None
            register_parquet = getattr(ctx, "register_parquet", None)
            if callable(register_parquet):
                register_parquet(registration.name, target)
                return None
            pq = ensure_module("pyarrow.parquet", package="pyarrow")
            arrow_table = pq.read_table(target)
            DataFusionCore.register_arrow_source(ctx, registration.name, arrow_table)
            return arrow_table

        if fmt == "csv":
            register_csv = getattr(ctx, "register_csv", None)
            if callable(register_csv):
                if is_dir or pa_cols or registration.file_extension is not None:
                    ext = registration.file_extension or ".csv"
                    datafusion_mod = import_optional("datafusion")
                    csv_opts_cls = (
                        getattr(datafusion_mod, "CsvReadOptions", None) if datafusion_mod is not None else None
                    )
                    if callable(csv_opts_cls):
                        options = csv_opts_cls(
                            file_extension=ext,
                            table_partition_cols=pa_cols or None,
                        )
                        register_csv(registration.name, target, options=options)
                        return None
                register_csv(registration.name, target)
                return None
            pa_csv = ensure_module("pyarrow.csv", package="pyarrow")
            arrow_table = pa_csv.read_csv(target)
            DataFusionCore.register_arrow_source(ctx, registration.name, arrow_table)
            return arrow_table

        register_json = getattr(ctx, "register_json", None)
        if callable(register_json):
            json_ext = registration.file_extension or DataFusionCore._infer_json_extension(target)
            if is_dir or pa_cols or registration.file_extension is not None:
                register_json(
                    registration.name,
                    target,
                    file_extension=json_ext,
                    table_partition_cols=pa_cols or None,
                )
                return None
            if json_ext and json_ext.lower() != ".json":
                try:
                    register_json(registration.name, target, file_extension=json_ext)
                except TypeError:
                    register_json(registration.name, target)
            else:
                register_json(registration.name, target)
            return None
        pa_json = ensure_module("pyarrow.json", package="pyarrow")
        arrow_table = pa_json.read_json(target)
        DataFusionCore.register_arrow_source(ctx, registration.name, arrow_table)
        return arrow_table

    @staticmethod
    def _infer_json_extension(target: str) -> str:
        valid_exts = {".ndjson", ".jsonl", ".json"}
        if "://" in target:
            parsed = urlparse(target)
            if parsed.scheme.lower() in {"file", "local"}:
                local_path = Path(DataFusionCore.resolve_local_path(target))
                if local_path.is_dir():
                    for child in local_path.rglob("*"):
                        if child.is_file() and child.suffix.lower() in valid_exts:
                            return child.suffix
                    return ".ndjson"
            url_path = parsed.path
            if not url_path or url_path.endswith("/"):
                return ".ndjson"
            suffix = Path(url_path).suffix
            return suffix if suffix.lower() in valid_exts else ".ndjson"
        path = Path(target)
        if path.is_dir():
            for child in path.rglob("*"):
                if child.is_file() and child.suffix.lower() in valid_exts:
                    return child.suffix
            return ".ndjson"
        suffix = path.suffix
        return suffix if suffix.lower() in valid_exts else ".json"

    @staticmethod
    def _validate_store_key(name: str, raw_key: str, cleaned_key: str) -> str:
        """Validate an object-store key against NUL bytes, backslashes, and parent traversal across URL-decoded forms."""
        candidate = cleaned_key
        first_decoded: str | None = None
        for _ in range(10):
            if "\x00" in candidate:
                msg = f"Object key for table {name!r} must not contain NUL bytes"
                raise ImproperConfigurationError(msg)
            if "\\" in candidate or ".." in re.split(r"[/\\]", candidate):
                msg = f"Path traversal outside storage root rejected for table {name!r}: {raw_key!r}"
                raise ImproperConfigurationError(msg)
            next_decoded = unquote(candidate)
            if first_decoded is None:
                first_decoded = next_decoded
            if next_decoded == candidate:
                break
            candidate = next_decoded
        if "\x00" in candidate:
            msg = f"Object key for table {name!r} must not contain NUL bytes"
            raise ImproperConfigurationError(msg)
        if "\\" in candidate or ".." in re.split(r"[/\\]", candidate):
            msg = f"Path traversal outside storage root rejected for table {name!r}: {raw_key!r}"
            raise ImproperConfigurationError(msg)
        return first_decoded if first_decoded is not None else cleaned_key

    @staticmethod
    def _extract_referenced_tables(
        plan_text: str,
        sql: str,
        registered_tables: Mapping[str, TableRegistration] | None,
    ) -> list[str]:
        """Extract referenced table names from planner ``TableScan`` output."""
        found: list[str] = []
        if plan_text:
            for match in _TABLE_SCAN_RE.findall(plan_text):
                if match not in found:
                    found.append(match)
            return found
        if registered_tables:
            for name in registered_tables:
                if re.search(rf"\b{re.escape(name)}\b", sql) and name not in found:
                    found.append(name)
        return found
