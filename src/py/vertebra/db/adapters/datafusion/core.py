"""Apache DataFusion session builder, source registration, and plan formatting helpers."""

import os
import re
from collections.abc import Mapping
from pathlib import Path
from typing import Any, Final, Literal, cast
from urllib.parse import unquote, urlparse

from vertebra.db.adapters.datafusion.config import DataFusionConfig, TableRegistration
from vertebra.db.arrow import ArrowCursor
from vertebra.db.driver import NotSupportedError
from vertebra.storage import SyncObjectStore
from vertebra.storage.arrow import read_table_sync
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.module_loader import ensure_module

__all__ = (
    "ARROW_STREAM_MEDIA_TYPE",
    "REMOTE_OBJECT_STORE_SCHEMES",
    "DataFusionCore",
)

ARROW_STREAM_MEDIA_TYPE: Final[str] = "application/vnd.apache.arrow.stream"
REMOTE_OBJECT_STORE_SCHEMES: Final[tuple[str, ...]] = ("s3", "gs", "az", "r2", "oci")


class DataFusionCore:
    """Stateless session, Arrow coercion, source registration, and explain helpers for DataFusion."""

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
    def coerce_arrow_table(table: Any) -> Any:
        """Normalize an ArrowCursor, PyArrow Table/RecordBatch, or `.to_pylist()` table into a `pyarrow.Table`."""
        pa = ensure_module("pyarrow", package="pyarrow", extra="arrow")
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
            table_exist = getattr(ctx, "table_exist", None)
            deregister_table = getattr(ctx, "deregister_table", None)
            if callable(table_exist) and callable(deregister_table) and table_exist(name):
                deregister_table(name)
            from_arrow(arrow_table, name=name)
            return
        ctx.register_table(name, arrow_table)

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
    def normalize_store_prefix(prefix: str) -> str:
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
        if scheme not in REMOTE_OBJECT_STORE_SCHEMES and scheme not in {"file", "local", "memory"}:
            msg = f"Unsupported object-store scheme {scheme!r} in prefix {prefix!r}"
            raise NotSupportedError(msg)
        if scheme in REMOTE_OBJECT_STORE_SCHEMES and not parsed.netloc:
            msg = f"Object-store prefix {prefix!r} is missing bucket or authority"
            raise ImproperConfigurationError(msg)
        if not parsed.netloc and not parsed.path.strip("/"):
            return f"{scheme}://"
        if parsed.netloc:
            return f"{scheme}://{parsed.netloc}{parsed.path.rstrip('/')}"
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
    def validate_table_registration(registration: TableRegistration) -> None:
        """Validate source format and URI scheme before registration or lazy context initialization."""
        if registration.format not in ("parquet", "csv", "ndjson"):
            msg = f"Unsupported DataFusion source format {registration.format!r} for table {registration.name!r}"
            raise NotSupportedError(msg)
        cleaned_uri = registration.uri.strip()
        if not cleaned_uri:
            msg = f"Table {registration.name!r} URI must not be empty"
            raise ImproperConfigurationError(msg)
        if "://" in cleaned_uri:
            parsed = urlparse(cleaned_uri)
            scheme = parsed.scheme.lower()
            if not scheme:
                msg = f"Invalid URI {registration.uri!r} for table {registration.name!r}"
                raise ImproperConfigurationError(msg)
            if scheme in {"file", "local"}:
                DataFusionCore.resolve_local_path(cleaned_uri)
                return
            if scheme in REMOTE_OBJECT_STORE_SCHEMES:
                DataFusionCore.split_object_store_uri(cleaned_uri)
                return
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
    def register_file_source(
        ctx: Any,
        registration: TableRegistration,
        *,
        stores: Mapping[str, SyncObjectStore] | None = None,
        storage_options: Mapping[str, Any] | None = None,
    ) -> None:
        """Register a local or remote Parquet, CSV, or NDJSON source with the DataFusion ``SessionContext``."""
        DataFusionCore.validate_table_registration(registration)
        if DataFusionCore.is_remote_object_store_uri(registration.uri):
            store, key, ephemeral = DataFusionCore.resolve_remote_store(
                registration.uri,
                stores=stores,
                storage_options=storage_options,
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

        cleaned = registration.uri.strip()
        target = (
            DataFusionCore.resolve_local_path(cleaned)
            if urlparse(cleaned).scheme.lower() in {"file", "local"}
            else cleaned
        )
        local_reg = TableRegistration(name=registration.name, uri=target, format=registration.format)
        DataFusionCore._register_local_path_source(ctx, local_reg)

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
        if file_format not in ("parquet", "csv", "ndjson"):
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
            target_real = os.path.realpath(os.path.join(root_real, decoded_key))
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

        pa = ensure_module("pyarrow", package="pyarrow", extra="arrow")
        if file_format == "parquet":
            if callable(getattr(store, "open_reader", None)):
                arrow_table = read_table_sync(store, cleaned_key, file_format="parquet")
            else:
                pq = ensure_module("pyarrow.parquet", package="pyarrow", extra="arrow")
                arrow_table = pq.read_table(pa.BufferReader(store.get(cleaned_key)))
        elif file_format == "csv":
            pa_csv = ensure_module("pyarrow.csv", package="pyarrow", extra="arrow")
            arrow_table = pa_csv.read_csv(pa.BufferReader(store.get(cleaned_key)))
        else:
            pa_json = ensure_module("pyarrow.json", package="pyarrow", extra="arrow")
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
    ) -> dict[str, Any]:
        """Execute ``ctx.sql(sql)`` and extract logical and physical plan text from DataFusion."""
        df = ctx.sql(sql)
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
                explain_df = ctx.sql(f"EXPLAIN {sql}")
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
    def _register_local_path_source(ctx: Any, registration: TableRegistration) -> Any | None:
        fmt = registration.format
        target = registration.uri
        if fmt == "parquet":
            register_parquet = getattr(ctx, "register_parquet", None)
            if callable(register_parquet):
                register_parquet(registration.name, target)
                return None
            pq = ensure_module("pyarrow.parquet", package="pyarrow", extra="arrow")
            arrow_table = pq.read_table(target)
            DataFusionCore.register_arrow_source(ctx, registration.name, arrow_table)
            return arrow_table

        if fmt == "csv":
            register_csv = getattr(ctx, "register_csv", None)
            if callable(register_csv):
                register_csv(registration.name, target)
                return None
            pa_csv = ensure_module("pyarrow.csv", package="pyarrow", extra="arrow")
            arrow_table = pa_csv.read_csv(target)
            DataFusionCore.register_arrow_source(ctx, registration.name, arrow_table)
            return arrow_table

        register_json = getattr(ctx, "register_json", None)
        if callable(register_json):
            suffix = Path(target).suffix
            if suffix and suffix.lower() != ".json":
                try:
                    register_json(registration.name, target, file_extension=suffix)
                except TypeError:
                    register_json(registration.name, target)
            else:
                register_json(registration.name, target)
            return None
        pa_json = ensure_module("pyarrow.json", package="pyarrow", extra="arrow")
        arrow_table = pa_json.read_json(target)
        DataFusionCore.register_arrow_source(ctx, registration.name, arrow_table)
        return arrow_table

    @staticmethod
    def _validate_store_key(name: str, raw_key: str, cleaned_key: str) -> str:
        """Validate an object-store key against NUL bytes and parent traversal across URL-decoded forms."""
        candidate = cleaned_key
        first_decoded: str | None = None
        for _ in range(10):
            if "\x00" in candidate:
                msg = f"Object key for table {name!r} must not contain NUL bytes"
                raise ImproperConfigurationError(msg)
            if ".." in re.split(r"[/\\]", candidate):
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
        if ".." in re.split(r"[/\\]", candidate):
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
        for match in _TABLE_SCAN_RE.findall(plan_text):
            if match not in found:
                found.append(match)
        if found:
            return found
        if registered_tables:
            search_haystack = plan_text or sql
            for name in registered_tables:
                if re.search(rf"\b{re.escape(name)}\b", search_haystack) and name not in found:
                    found.append(name)
        return found


_TABLE_SCAN_RE: Final[re.Pattern[str]] = re.compile(r"TableScan:\s*([A-Za-z_][A-Za-z0-9_]*)")
