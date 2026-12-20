"""Native Vertebra DI v3 service and filter dependency providers for Advanced Alchemy."""

import datetime as dt
import inspect
import re
from collections.abc import AsyncGenerator, Callable, Generator, Mapping, Sequence
from typing import TYPE_CHECKING, Annotated, Any, Literal, cast

from vertebra.framework.app import State
from vertebra.framework.di import DependencyKey, NamedDependency, Provider, Scope
from vertebra.framework.exceptions import ValidationException
from vertebra.framework.params import QueryParameter, SkipValidation
from vertebra.typing import ImproperConfigurationError, MissingDependencyError

try:
    from advanced_alchemy.config import SQLAlchemyAsyncConfig as BaseAsyncConfig
    from advanced_alchemy.config import SQLAlchemySyncConfig as BaseSyncConfig
    from advanced_alchemy.exceptions import InvalidCursorError
    from advanced_alchemy.filters import (
        BeforeAfterFilter,
        BooleanFilter,
        ChoicesFilter,
        CursorFilter,
        FilterSet,
        FilterTypes,
        InCollectionFilter,
        LimitOffsetFilter,
        NotInCollectionFilter,
        OrderByFilter,
        SearchFilter,
    )
    from advanced_alchemy.service import (
        Empty,
        EmptyType,
        ErrorMessages,
        LoadSpec,
        ServiceGroup,
        SQLAlchemyAsyncQueryService,
        SQLAlchemyAsyncRepositoryReadService,
        SQLAlchemySyncQueryService,
        SQLAlchemySyncRepositoryReadService,
    )
    from advanced_alchemy.utils.dependencies import (
        ChoiceField,
        CursorDefaults,
        CursorSettings,
        DependencyCache,
        FieldNameType,
        FilterConfig,
        FilterFieldSpec,
        FilterFieldsSpec,
        FilterOperator,
        aggregate_filter_values,
        build_order_by_filters,
        create_cursor_filter_provider,
        create_field_filter_provider,
        create_filterset_dependency,
        create_single_param_filter_provider,
        filter_cache_key,
        filter_field_group_slug,
        filter_parameter_type,
        group_filter_fields,
        normalize_choice_field_types,
        normalize_field_name_types,
        normalize_sort_field,
        normalize_sort_fields,
        resolve_cursor_settings,
        resolve_filter_aliases,
        resolve_filter_fields,
        resolve_pagination_bounds,
    )
    from advanced_alchemy.utils.text import camelize
    from sqlalchemy.ext.asyncio import AsyncSession
    from sqlalchemy.orm import Session
except ImportError as exc:
    raise MissingDependencyError(
        "advanced-alchemy",
        install_package="advanced-alchemy",
    ) from exc

if TYPE_CHECKING:
    from sqlalchemy import Select

type SortOrder = Literal["asc", "desc"]
type ServiceFilterSpec = FilterConfig | type[FilterSet[Any]] | Mapping[str, FilterConfig | type[FilterSet[Any]]]

__all__ = (
    "DEPENDENCY_DEFAULTS",
    "ChoiceField",
    "DependencyCache",
    "DependencyDefaults",
    "FieldNameType",
    "FilterConfig",
    "FilterFieldsSpec",
    "FilterOperator",
    "ServiceGroup",
    "create_filter_dependencies",
    "create_service_dependencies",
    "create_service_provider",
    "dep_cache",
)

_DEP_KEY_ATTRS: tuple[tuple[str, str], ...] = (
    ("FILTERS_DEPENDENCY_KEY", "filters_key"),
    ("CREATED_FILTER_DEPENDENCY_KEY", "created_filter_key"),
    ("ID_FILTER_DEPENDENCY_KEY", "id_filter_key"),
    ("LIMIT_OFFSET_FILTER_DEPENDENCY_KEY", "limit_offset_filter_key"),
    ("UPDATED_FILTER_DEPENDENCY_KEY", "updated_filter_key"),
    ("ORDER_BY_FILTER_DEPENDENCY_KEY", "order_by_filter_key"),
    ("SEARCH_FILTER_DEPENDENCY_KEY", "search_filter_key"),
    ("CURSOR_FILTER_DEPENDENCY_KEY", "cursor_filter_key"),
)
_CACHE_NAMESPACE = "vertebra.extensions.alchemy.providers"
_ASYNC_SERVICE_BASES: tuple[type[Any], ...] = (
    SQLAlchemyAsyncQueryService,
    SQLAlchemyAsyncRepositoryReadService,
)
_QUERY_SERVICE_BASES: tuple[type[Any], ...] = (
    SQLAlchemyAsyncQueryService,
    SQLAlchemySyncQueryService,
)
_SUPPORTED_SERVICE_BASES: tuple[type[Any], ...] = (
    SQLAlchemyAsyncRepositoryReadService,
    SQLAlchemySyncRepositoryReadService,
    SQLAlchemyAsyncQueryService,
    SQLAlchemySyncQueryService,
    ServiceGroup,
)


class DependencyDefaults:
    """Configurable dependency key names and pagination defaults for filter providers."""

    FILTERS_DEPENDENCY_KEY: str = "filters"
    CREATED_FILTER_DEPENDENCY_KEY: str = "created_filter"
    ID_FILTER_DEPENDENCY_KEY: str = "id_filter"
    LIMIT_OFFSET_FILTER_DEPENDENCY_KEY: str = "limit_offset_filter"
    UPDATED_FILTER_DEPENDENCY_KEY: str = "updated_filter"
    ORDER_BY_FILTER_DEPENDENCY_KEY: str = "order_by_filter"
    SEARCH_FILTER_DEPENDENCY_KEY: str = "search_filter"
    CURSOR_FILTER_DEPENDENCY_KEY: str = "cursor_filter"
    DEFAULT_PAGINATION_SIZE: int = 20
    prefix: str | None = None

    def __init__(
        self,
        filters_key: str | None = None,
        created_filter_key: str | None = None,
        id_filter_key: str | None = None,
        limit_offset_filter_key: str | None = None,
        updated_filter_key: str | None = None,
        order_by_filter_key: str | None = None,
        search_filter_key: str | None = None,
        default_pagination_size: int | None = None,
        prefix: str | None = None,
        cursor_filter_key: str | None = None,
    ) -> None:
        """Initialize dependency key defaults with optional namespace prefix."""
        if prefix is not None:
            self.prefix = prefix
        clean_prefix = self.prefix.rstrip("_") if self.prefix else ""
        prefix_clean = f"{clean_prefix}_" if clean_prefix else ""
        cls = type(self)
        explicit_keys: dict[str, str | None] = {
            "filters_key": filters_key,
            "created_filter_key": created_filter_key,
            "id_filter_key": id_filter_key,
            "limit_offset_filter_key": limit_offset_filter_key,
            "updated_filter_key": updated_filter_key,
            "order_by_filter_key": order_by_filter_key,
            "search_filter_key": search_filter_key,
            "cursor_filter_key": cursor_filter_key,
        }
        for attr, kwarg in _DEP_KEY_ATTRS:
            explicit_key = explicit_keys[kwarg]
            if explicit_key is not None or prefix_clean:
                base = explicit_key if explicit_key is not None else cast("str", getattr(cls, attr))
                object.__setattr__(self, attr, f"{prefix_clean}{base}" if prefix_clean else base)
        if default_pagination_size is not None:
            object.__setattr__(self, "DEFAULT_PAGINATION_SIZE", default_pagination_size)


DEPENDENCY_DEFAULTS = DependencyDefaults()
dep_cache = DependencyCache()


def create_service_provider(
    service_class: type[
        SQLAlchemyAsyncRepositoryReadService[Any, Any]
        | SQLAlchemySyncRepositoryReadService[Any, Any]
        | SQLAlchemyAsyncQueryService
        | SQLAlchemySyncQueryService
        | ServiceGroup
    ],
    *,
    statement: "Select[Any] | None" = None,
    error_messages: ErrorMessages | EmptyType | None = Empty,
    load: LoadSpec | None = None,
    execution_options: dict[str, Any] | None = None,
    uniquify: bool | None = None,
    count_with_window_function: bool | None = None,
    config: BaseAsyncConfig | BaseSyncConfig | None = None,
    key: DependencyKey | None = None,
    scope: Scope = "request",
    session_dependency_key: str | None = None,
) -> Provider:
    """Create a Vertebra DI v3 ``Provider`` for an Advanced Alchemy service or ``ServiceGroup``."""
    if not issubclass(service_class, _SUPPORTED_SERVICE_BASES):
        msg = (
            f"Unsupported service class {service_class!r}; expected an Advanced Alchemy repository, "
            "read, query service, or ServiceGroup subclass"
        )
        raise ImproperConfigurationError(msg)

    is_group = issubclass(service_class, ServiceGroup)
    if is_group and (statement is not None or load is not None):
        msg = (
            "Group-wide 'statement' and 'load' options are not supported for ServiceGroup; "
            "configure them on individual service classes."
        )
        raise ImproperConfigurationError(msg)

    is_query = issubclass(service_class, _QUERY_SERVICE_BASES)
    if is_query:
        repository_options: dict[str, Any] = {
            "statement": statement,
            "error_messages": None if error_messages is Empty else error_messages,
            "load": load,
            "execution_options": execution_options,
            "uniquify": uniquify,
            "count_with_window_function": count_with_window_function,
        }
        if unsupported := [f"'{name}'" for name, value in repository_options.items() if value is not None]:
            msg = f"Repository options {', '.join(unsupported)} are not supported for query services."
            raise ImproperConfigurationError(msg)

    resolved_session_key = (
        session_dependency_key
        if session_dependency_key is not None
        else str(getattr(config, "session_dependency_key", "db_session") if config is not None else "db_session")
    )
    is_async = _is_async_provider_target(service_class, config)
    common_kwargs: dict[str, Any] = {
        "config": config,
        "error_messages": error_messages,
        "execution_options": execution_options,
        "uniquify": uniquify,
        "count_with_window_function": count_with_window_function,
    }
    if not is_group and not is_query:
        common_kwargs["statement"] = statement
        common_kwargs["load"] = load

    svc_new = cast("Any", service_class).new

    def _enter_target(db_session: Any) -> Any:
        if is_query:
            return svc_new(session=db_session, config=config)
        return svc_new(session=db_session, **common_kwargs)

    session_cls: Any = AsyncSession if is_async else Session
    session_annotation: Any = cast("Any", NamedDependency)[cast("Any", SkipValidation)[session_cls | None]]
    return_annotation: Any = (
        cast("Any", AsyncGenerator)[service_class, None]
        if is_async
        else cast("Any", Generator)[service_class, None, None]
    )

    if is_async:

        async def _provide_service(*args: Any, **kwargs: Any) -> AsyncGenerator[Any, None]:
            db_session = args[0] if args else kwargs.get(resolved_session_key)
            async with _enter_target(db_session) as service:
                yield service

        provider_fn: Callable[..., Any] = _provide_service
    else:

        def _provide_service_sync(*args: Any, **kwargs: Any) -> Generator[Any, None, None]:
            db_session = args[0] if args else kwargs.get(resolved_session_key)
            with _enter_target(db_session) as service:
                yield service

        provider_fn = _provide_service_sync

    sig = _attach_params(
        provider_fn,
        [(resolved_session_key, inspect.Parameter.empty, session_annotation)],
        return_annotation,
    )
    return Provider(
        fn=provider_fn,
        key=key,
        scope=scope,
        sync_to_thread=None if is_async else False,
        signature=sig,
        return_type=service_class,
    )


def create_filter_dependencies(
    config: FilterConfig | type[FilterSet[Any]],
    dep_defaults: DependencyDefaults | None = None,
    *,
    model: type[Any] | None = None,
) -> dict[DependencyKey, Provider]:
    """Create Vertebra DI v3 filter ``Provider`` definitions from a ``FilterConfig`` or ``FilterSet`` subclass."""
    resolved_defaults = dep_defaults if dep_defaults is not None else DEPENDENCY_DEFAULTS
    prefix = getattr(resolved_defaults, "prefix", None)
    if isinstance(config, type):
        provider_fn = create_filterset_dependency(
            config,
            prefix=prefix,
            query_param_factory=_vertebra_query_param,
            request_annotation=State,
            cursor_defaults_getter=_cursor_defaults_from_state,
            error_factory=_filter_error_factory,
        )
        provider = _request_provider(resolved_defaults.FILTERS_DEPENDENCY_KEY, provider_fn)
        clean_prefix = prefix.strip() if isinstance(prefix, str) else ""
        if clean_prefix:
            provider = _scope_filter_provider(
                provider,
                _normalize_param_prefix(clean_prefix),
                key=resolved_defaults.FILTERS_DEPENDENCY_KEY,
            )
        return {resolved_defaults.FILTERS_DEPENDENCY_KEY: provider}

    aliases = resolve_filter_aliases(config, prefix=prefix, model=model)
    cache_key = filter_cache_key(_CACHE_NAMESPACE, config, resolved_defaults, aliases, model=model)
    cached = cast("dict[DependencyKey, Provider] | None", dep_cache.get_dependencies(cache_key))
    if cached is not None:
        return dict(cached)
    deps = _create_statement_filters(config, resolved_defaults, aliases=aliases, model=model)
    dep_cache.add_dependencies(cache_key, deps)
    return dict(deps)


def create_service_dependencies(
    service_class: type[
        SQLAlchemyAsyncRepositoryReadService[Any, Any]
        | SQLAlchemySyncRepositoryReadService[Any, Any]
        | SQLAlchemyAsyncQueryService
        | SQLAlchemySyncQueryService
        | ServiceGroup
    ],
    /,
    key: DependencyKey | None = None,
    *,
    statement: "Select[Any] | None" = None,
    config: BaseAsyncConfig | BaseSyncConfig | None = None,
    error_messages: ErrorMessages | EmptyType | None = Empty,
    load: LoadSpec | None = None,
    execution_options: dict[str, Any] | None = None,
    filters: ServiceFilterSpec | None = None,
    uniquify: bool | None = None,
    count_with_window_function: bool | None = None,
    dep_defaults: DependencyDefaults | None = None,
    scoped_filters: bool = False,
    scope: Scope = "request",
    session_dependency_key: str | None = None,
) -> dict[DependencyKey, Provider]:
    """Create a mapping of Vertebra DI v3 ``Provider`` entries for a service (or ``ServiceGroup``) and filters."""
    resolved_key: DependencyKey = key if key is not None else service_class
    svc_provider = create_service_provider(
        service_class,
        statement=statement,
        error_messages=error_messages,
        load=load,
        execution_options=execution_options,
        uniquify=uniquify,
        count_with_window_function=count_with_window_function,
        config=config,
        key=resolved_key,
        scope=scope,
        session_dependency_key=session_dependency_key,
    )
    deps: dict[DependencyKey, Provider] = {resolved_key: svc_provider}
    if not filters:
        return deps

    key_label = resolved_key if isinstance(resolved_key, str) else resolved_key.__name__
    if issubclass(service_class, ServiceGroup):
        deps.update(
            _create_service_group_filter_dependencies(service_class, key_label, filters, dep_defaults, scoped_filters)
        )
        return deps

    effective_defaults = _resolve_single_service_dep_defaults(key_label, dep_defaults, scoped_filters)
    if isinstance(filters, type):
        deps.update(create_filter_dependencies(filters, effective_defaults))
        return deps

    inferred_model = getattr(getattr(service_class, "repository_type", None), "model_type", None)
    deps.update(create_filter_dependencies(cast("FilterConfig", filters), effective_defaults, model=inferred_model))
    return deps


def _request_provider(
    key: DependencyKey,
    fn: Callable[..., Any],
    signature: inspect.Signature | None = None,
) -> Provider:
    """Construct a non-threaded request-scoped ``Provider`` with an explicit signature."""
    return Provider(
        fn=fn,
        key=key,
        scope="request",
        sync_to_thread=False,
        signature=signature if signature is not None else inspect.signature(fn),
    )


def _attach_params(
    fn: Callable[..., Any],
    params: Sequence[tuple[str, Any, Any]],
    return_annotation: Any,
) -> inspect.Signature:
    """Attach an evaluated ``inspect.Signature`` and ``__annotations__`` from ``(name, default, annotation)`` tuples."""
    parameters = [
        inspect.Parameter(name, inspect.Parameter.POSITIONAL_OR_KEYWORD, default=default, annotation=annotation)
        for name, default, annotation in params
    ]
    annotations = {name: annotation for name, _, annotation in params}
    sig = inspect.Signature(parameters=parameters, return_annotation=return_annotation)
    cast("Any", fn).__signature__ = sig
    fn.__annotations__ = {**annotations, "return": return_annotation}
    return sig


def _is_async_provider_target(
    service_class: type[Any],
    config: BaseAsyncConfig | BaseSyncConfig | None,
) -> bool:
    """Determine whether a service or ``ServiceGroup`` requires an async DI provider."""
    if issubclass(service_class, ServiceGroup):
        if (group_async := service_class.is_async_group()) is not None:
            return group_async
        return not isinstance(config, BaseSyncConfig)
    return issubclass(service_class, _ASYNC_SERVICE_BASES)


def _with_dep_defaults_prefix(dep_defaults: DependencyDefaults | None, prefix: str) -> DependencyDefaults:
    """Clone ``dep_defaults`` with a replacement namespace prefix."""
    if dep_defaults is None:
        return DependencyDefaults(prefix=prefix)
    old_prefix = f"{dep_defaults.prefix.rstrip('_')}_" if dep_defaults.prefix else ""
    kwargs: dict[str, Any] = {
        kwarg: cast("str", getattr(dep_defaults, attr)).removeprefix(old_prefix)
        for attr, kwarg in _DEP_KEY_ATTRS
        if attr != "CURSOR_FILTER_DEPENDENCY_KEY"
    }
    cursor_key = dep_defaults.CURSOR_FILTER_DEPENDENCY_KEY.removeprefix(old_prefix)
    if cursor_key != DependencyDefaults.CURSOR_FILTER_DEPENDENCY_KEY:
        kwargs["cursor_filter_key"] = cursor_key
    return type(dep_defaults)(
        default_pagination_size=dep_defaults.DEFAULT_PAGINATION_SIZE,
        prefix=prefix,
        **kwargs,
    )


def _resolve_single_service_dep_defaults(
    key: str,
    dep_defaults: DependencyDefaults | None,
    scoped_filters: bool,
) -> DependencyDefaults:
    """Resolve effective filter dependency defaults for a single service provider."""
    if dep_defaults is None:
        return DependencyDefaults(prefix=key) if scoped_filters else DEPENDENCY_DEFAULTS
    if scoped_filters and not getattr(dep_defaults, "prefix", None):
        return _with_dep_defaults_prefix(dep_defaults, key)
    return dep_defaults


def _create_service_group_filter_dependencies(
    service_class: type[ServiceGroup],
    key: str,
    filters: ServiceFilterSpec,
    dep_defaults: DependencyDefaults | None,
    scoped_filters: bool,
) -> dict[DependencyKey, Provider]:
    """Create scoped filter dependencies for each configured service member in a ``ServiceGroup``."""
    if not isinstance(filters, Mapping):
        msg = (
            f"ServiceGroup filters must map service attribute names to FilterConfig or FilterSet "
            f"entries on {service_class.__name__}."
        )
        raise ImproperConfigurationError(msg)
    group_fields = service_class.service_fields()
    base_prefix = ""
    if dep_defaults is not None and getattr(dep_defaults, "prefix", None):
        base_prefix = str(dep_defaults.prefix).rstrip("_")
    elif scoped_filters:
        base_prefix = key.rstrip("_")
    deps: dict[DependencyKey, Provider] = {}
    for attr_name, attr_filter_config in filters.items():
        if attr_name not in group_fields:
            msg = (
                f"Filter configuration key {attr_name!r} does not match any service attribute on "
                f"{service_class.__name__}."
            )
            raise ImproperConfigurationError(msg)
        if not attr_filter_config:
            continue
        scoped_prefix = f"{base_prefix}_{attr_name}" if base_prefix else attr_name
        attr_defaults = _with_dep_defaults_prefix(dep_defaults, scoped_prefix)
        if isinstance(attr_filter_config, type):
            deps.update(create_filter_dependencies(cast("type[FilterSet[Any]]", attr_filter_config), attr_defaults))
            continue
        model = getattr(getattr(group_fields[attr_name], "repository_type", None), "model_type", None)
        deps.update(create_filter_dependencies(cast("FilterConfig", attr_filter_config), attr_defaults, model=model))
    return deps


def _vertebra_query_param(alias: str, **kwargs: Any) -> QueryParameter:
    """Build a Vertebra ``QueryParameter`` marker for an Advanced Alchemy filter alias."""
    return QueryParameter(alias, **kwargs)


def _cursor_defaults_from_state(state: Any) -> CursorDefaults | None:
    """Resolve application-wide ``CursorDefaults`` from ``app.state``."""
    for mapping in (state, getattr(state, "state", None)):
        if isinstance(mapping, Mapping) and (plugin := mapping.get("alchemy_plugin")) is not None:
            return cast("CursorDefaults | None", getattr(plugin, "cursor_defaults", None))
    return None


def _filter_error_factory(exc: Exception, _field_alias: str = "") -> Exception:
    """Preserve ``InvalidCursorError`` for RFC 9457 handling and wrap other filter errors as ``ValidationException``."""
    return exc if isinstance(exc, InvalidCursorError) else ValidationException(detail=str(exc))


def _create_before_after_filter_provider(
    field_name: str,
    before_alias: str,
    after_alias: str,
) -> tuple[Callable[..., BeforeAfterFilter], inspect.Signature]:
    """Create a before/after datetime filter provider for ``created_at`` or ``updated_at``."""
    before_ann: Any = Annotated[dt.datetime | None, QueryParameter(before_alias)]
    after_ann: Any = Annotated[dt.datetime | None, QueryParameter(after_alias)]
    before_param = f"{field_name}_before"
    after_param = f"{field_name}_after"

    def _provide_before_after(**kwargs: Any) -> BeforeAfterFilter:
        return BeforeAfterFilter(field_name, kwargs.get(before_param), kwargs.get(after_param))

    _provide_before_after.__name__ = f"provide_{field_name}_filter"
    sig = _attach_params(
        _provide_before_after,
        [(before_param, None, before_ann), (after_param, None, after_ann)],
        BeforeAfterFilter,
    )
    return _provide_before_after, sig


def _create_order_by_provider(
    *,
    allowed_fields: frozenset[str] | None,
    default_field: str | None,
    sort_order_default: SortOrder = "desc",
    alias_for: Callable[[str], str] = camelize,
    nulls_default: Literal["first", "last"] | None = None,
) -> Callable[..., Any]:
    """Create a repeatable or single-field ``orderBy`` dependency provider."""
    sort_ann: Any = Annotated[SortOrder | None, QueryParameter(alias_for("sort_order"), title="Sort order")]
    if allowed_fields is not None:
        allowed_display = ", ".join(sorted(allowed_fields))
        order_ann: Any = Annotated[
            list[str] | None,
            QueryParameter(
                alias_for("order_by"),
                title="Order by fields",
                description=f"Repeatable sort fields (prefix '-' for descending). Allowed: {allowed_display}",
            ),
        ]

        def provide_order_by(field_name: Any = None, sort_order: Any = None) -> list[OrderByFilter]:
            try:
                return build_order_by_filters(
                    field_name,
                    sort_order,
                    allowed_fields=allowed_fields,
                    default_field=default_field,
                    default_order=sort_order_default,
                    nulls=nulls_default,
                )
            except ValueError as exc:
                raise ValidationException(detail=str(exc)) from exc

        _attach_params(
            provide_order_by, [("field_name", None, order_ann), ("sort_order", None, sort_ann)], list[OrderByFilter]
        )
        return provide_order_by

    resolved_default = default_field or ""
    single_ann: Any = Annotated[str | None, QueryParameter(alias_for("order_by"), title="Order by field")]

    def provide_single_order_by(
        field_name: Any = resolved_default,
        sort_order: Any = sort_order_default,
    ) -> OrderByFilter:
        return OrderByFilter(
            field_name=field_name if field_name is not None else resolved_default,
            sort_order=sort_order or sort_order_default,
            nulls=nulls_default,
        )

    _attach_params(
        provide_single_order_by,
        [("field_name", resolved_default, single_ann), ("sort_order", sort_order_default, sort_ann)],
        OrderByFilter,
    )
    return provide_single_order_by


def _create_cursor_provider(
    settings: CursorSettings,
    alias_for: Callable[[str], str],
    default_size: int,
    max_size: int | None,
    *,
    repeatable_order: bool,
) -> Callable[..., CursorFilter]:
    """Build a cursor pagination dependency callable using ``advanced_alchemy.utils.dependencies``."""
    return create_cursor_filter_provider(
        settings,
        alias_for,
        default_size,
        max_size,
        repeatable_order=repeatable_order,
        query_param_factory=_vertebra_query_param,
        request_annotation=State,
        cursor_defaults_getter=_cursor_defaults_from_state,
        error_factory=_filter_error_factory,
        sort_order_param_kwargs={"title": "Sort order"},
    )


def _create_statement_filters(
    config: FilterConfig,
    dep_defaults: DependencyDefaults = DEPENDENCY_DEFAULTS,
    *,
    include_aggregate: bool = True,
    aliases: dict[str, str] | None = None,
    model: type[Any] | None = None,
) -> dict[DependencyKey, Provider]:
    """Build individual and aggregate filter ``Provider`` definitions from ``FilterConfig``."""
    filters: dict[str, Provider] = {}
    prefix = getattr(dep_defaults, "prefix", None)
    clean_prefix = prefix.rstrip("_") if isinstance(prefix, str) else ""
    prefix_str = f"{clean_prefix}_" if clean_prefix else ""
    alias_for = (
        resolve_filter_aliases(config, prefix=clean_prefix or None, model=model) if aliases is None else aliases
    ).__getitem__

    def _add(dep_key: str, fn: Callable[..., Any], sig: inspect.Signature | None = None) -> None:
        filters[dep_key] = _request_provider(dep_key, fn, sig)

    def _add_single(
        dep_key: str,
        param_name: str,
        value_type: Any,
        alias_key: str,
        return_annotation: Any,
        builder: Callable[[Any], Any],
        provider_name: str,
    ) -> None:
        _add(
            dep_key,
            create_single_param_filter_provider(
                param_name=param_name,
                query_annotation=cast("Any", Annotated)[value_type, QueryParameter(alias_for(alias_key))],
                return_annotation=return_annotation,
                builder=builder,
                provider_name=provider_name,
            ),
        )

    if raw_id_filter := config.get("id_filter", False):
        id_item_type: Any = raw_id_filter if isinstance(raw_id_filter, type) else str
        _add_single(
            dep_defaults.ID_FILTER_DEPENDENCY_KEY,
            "ids",
            cast("Any", list)[id_item_type] | None,
            "ids",
            InCollectionFilter[Any],
            _make_collection_filter_builder(InCollectionFilter, config.get("id_field", "id"), allow_empty=True),
            "provide_id_filter",
        )

    for cfg_key, before_key, after_key, dep_key in (
        ("created_at", "created_before", "created_after", dep_defaults.CREATED_FILTER_DEPENDENCY_KEY),
        ("updated_at", "updated_before", "updated_after", dep_defaults.UPDATED_FILTER_DEPENDENCY_KEY),
    ):
        if config.get(cfg_key, False):
            ba_fn, ba_sig = _create_before_after_filter_provider(cfg_key, alias_for(before_key), alias_for(after_key))
            _add(dep_key, ba_fn, ba_sig)

    default_pagination_size, max_pagination_size = resolve_pagination_bounds(
        config,
        default_size=dep_defaults.DEFAULT_PAGINATION_SIZE,
    )
    if config.get("pagination_type") == "limit_offset":
        page_ann: Any = Annotated[int, QueryParameter(alias_for("current_page"), ge=1)]
        size_ann: Any = Annotated[int, QueryParameter(alias_for("page_size"), ge=1, le=max_pagination_size)]

        def provide_limit_offset_pagination(
            current_page: Any = 1,
            page_size: Any = default_pagination_size,
        ) -> LimitOffsetFilter:
            return LimitOffsetFilter(page_size, page_size * (current_page - 1))

        lo_sig = _attach_params(
            provide_limit_offset_pagination,
            [("current_page", 1, page_ann), ("page_size", default_pagination_size, size_ann)],
            LimitOffsetFilter,
        )
        _add(dep_defaults.LIMIT_OFFSET_FILTER_DEPENDENCY_KEY, provide_limit_offset_pagination, lo_sig)
    elif config.get("pagination_type") == "cursor":
        _add(
            dep_defaults.CURSOR_FILTER_DEPENDENCY_KEY,
            _create_cursor_provider(
                resolve_cursor_settings(config, model),
                alias_for,
                default_pagination_size,
                max_pagination_size,
                repeatable_order=bool(config.get("sort_fields")),
            ),
        )

    if search_fields := config.get("search"):
        parsed_field_names = set(search_fields.split(",")) if isinstance(search_fields, str) else set(search_fields)
        default_ignore_case = bool(config.get("search_ignore_case", False))
        escape_wildcards = bool(config.get("search_escape_wildcards", False))
        search_str_ann: Any = Annotated[str | None, QueryParameter(alias_for("search_string"), title="Field to search")]
        ignore_case_ann: Any = Annotated[
            bool | None,
            QueryParameter(alias_for("search_ignore_case"), title="Search should be case insensitive"),
        ]

        def provide_search_filter(
            search_string: Any = None,
            ignore_case: Any = default_ignore_case,
        ) -> SearchFilter | None:
            if search_string is None:
                return None
            return SearchFilter(
                field_name=parsed_field_names,
                value=search_string,
                ignore_case=bool(ignore_case),
                escape_wildcards=escape_wildcards,
            )

        search_sig = _attach_params(
            provide_search_filter,
            [("search_string", None, search_str_ann), ("ignore_case", default_ignore_case, ignore_case_ann)],
            SearchFilter | None,
        )
        _add(dep_defaults.SEARCH_FILTER_DEPENDENCY_KEY, provide_search_filter, search_sig)

    order_by_provided = config.get("pagination_type") != "cursor"
    if order_by_provided and (sort_fields_cfg := config.get("sort_fields")):
        allowed_sort_fields = frozenset(normalize_sort_fields(sort_fields_cfg, model=model))
        raw_default_sort = config.get("sort_field")
        default_sort_field = normalize_sort_field(raw_default_sort) if raw_default_sort else None
        if default_sort_field is not None and default_sort_field not in allowed_sort_fields:
            msg = f"Default sort_field {default_sort_field!r} must be included in sort_fields"
            raise ImproperConfigurationError(msg)
        _add(
            dep_defaults.ORDER_BY_FILTER_DEPENDENCY_KEY,
            _create_order_by_provider(
                allowed_fields=allowed_sort_fields,
                default_field=default_sort_field,
                sort_order_default=config.get("sort_order", "desc"),
                alias_for=alias_for,
                nulls_default=config.get("sort_nulls"),
            ),
        )
    elif order_by_provided and (sort_field := config.get("sort_field")):
        _add(
            dep_defaults.ORDER_BY_FILTER_DEPENDENCY_KEY,
            _create_order_by_provider(
                allowed_fields=None,
                default_field=normalize_sort_field(sort_field),
                sort_order_default=config.get("sort_order", "desc"),
                alias_for=alias_for,
                nulls_default=config.get("sort_nulls"),
            ),
        )

    for cfg_key, suffix, filter_cls in (
        ("not_in_fields", "not_in", NotInCollectionFilter),
        ("in_fields", "in", InCollectionFilter),
    ):
        if raw_fields := cast("Any", config.get(cfg_key)):
            for field_def in normalize_field_name_types(raw_fields):
                param_name = f"{field_def.name}_{suffix}"
                _add_single(
                    f"{prefix_str}{param_name}_filter",
                    param_name,
                    cast("Any", list)[field_def.type_hint] | None,
                    param_name,
                    cast("Any", filter_cls)[field_def.type_hint] | None,
                    _make_collection_filter_builder(filter_cls, field_def.name),
                    f"provide_{suffix}_filter_{field_def.name}",
                )

    if boolean_fields := config.get("boolean_fields"):
        for field_def in normalize_field_name_types(boolean_fields):
            _add_single(
                f"{prefix_str}{field_def.name}_boolean_filter",
                f"{field_def.name}_boolean",
                bool | None,
                field_def.name,
                BooleanFilter | None,
                _make_boolean_filter_builder(field_def.name),
                f"provide_boolean_filter_{field_def.name}",
            )

    if choice_fields := config.get("choice_fields"):
        for choice_def in normalize_choice_field_types(choice_fields):
            _add_single(
                f"{prefix_str}{choice_def.name}_choices_filter",
                f"{choice_def.name}_choices",
                cast("Any", list)[choice_def.type_hint] | None,
                choice_def.name,
                ChoicesFilter[Any] | None,
                _make_collection_filter_builder(ChoicesFilter, choice_def.name),
                f"provide_choices_filter_{choice_def.name}",
            )

    if filter_fields_cfg := config.get("filter_fields"):
        field_specs = resolve_filter_fields(filter_fields_cfg, model)
        field_ignore_case = bool(config["search_ignore_case"]) if "search_ignore_case" in config else True
        field_escape_wildcards = bool(config.get("search_escape_wildcards", False))

        def _vertebra_field_annotation(spec: FilterFieldSpec, alias: str) -> Any:
            return cast("Any", Annotated)[filter_parameter_type(spec), QueryParameter(alias)]

        for rel_path, local_field, group_specs in group_filter_fields(field_specs):
            group_slug = filter_field_group_slug(rel_path, local_field)
            _add(
                f"{prefix_str}field_{group_slug}_filter",
                create_field_filter_provider(
                    group_specs,
                    rel_path=rel_path,
                    alias_for=alias_for,
                    annotation_factory=_vertebra_field_annotation,
                    name=f"provide_field_filter_{group_slug}",
                    ignore_case=field_ignore_case,
                    escape_wildcards=field_escape_wildcards,
                ),
            )

    if clean_prefix and filters:
        param_prefix = _normalize_param_prefix(clean_prefix)
        filters = {
            dep_key: _scope_filter_provider(provider, param_prefix, key=dep_key)
            for dep_key, provider in filters.items()
        }

    if filters and include_aggregate:
        agg_fn, agg_sig = _create_filter_aggregate_function(dep_defaults, filters)
        _add(dep_defaults.FILTERS_DEPENDENCY_KEY, agg_fn, agg_sig)

    return cast("dict[DependencyKey, Provider]", filters)


def _make_collection_filter_builder(
    filter_cls: type[Any],
    field_name: str,
    *,
    allow_empty: bool = False,
) -> Callable[[Any], Any]:
    """Build a collection filter creator returning ``None`` on empty values unless ``allow_empty``."""

    def _build(values: Any) -> Any:
        return filter_cls(field_name=field_name, values=values) if (allow_empty or values) else None

    return _build


def _make_boolean_filter_builder(field_name: str) -> Callable[[Any], BooleanFilter | None]:
    """Build a boolean filter creator returning ``None`` when the parameter is omitted."""

    def _build(value: Any) -> BooleanFilter | None:
        return BooleanFilter(field_name=field_name, value=value) if value is not None else None

    return _build


def _normalize_param_prefix(clean_prefix: str) -> str:
    """Convert a namespace prefix into a safe Python identifier prefix."""
    ident = re.sub(r"\W+", "_", clean_prefix).strip("_")
    if ident and ident[0].isdigit():
        return f"p_{ident}_"
    return f"{ident}_" if ident else "scoped_"


def _scope_filter_provider(provider: Provider, param_prefix: str, *, key: DependencyKey) -> Provider:
    """Namespace a filter dependency callable's Python parameter names to avoid DI collisions."""
    dependency = provider.fn
    if dependency is None:
        return provider
    signature = provider.signature if provider.signature is not None else inspect.signature(dependency)
    annotations = getattr(dependency, "__annotations__", {})
    param_map: list[tuple[str, str]] = []
    parameters: list[inspect.Parameter] = []
    scoped_annotations: dict[str, Any] = {}
    for parameter in signature.parameters.values():
        scoped_name = parameter.name if parameter.name == "request" else f"{param_prefix}{parameter.name}"
        param_map.append((parameter.name, scoped_name))
        parameters.append(parameter.replace(name=scoped_name))
        if parameter.name in annotations:
            scoped_annotations[scoped_name] = annotations[parameter.name]
    if "return" in annotations:
        scoped_annotations["return"] = annotations["return"]

    def _scoped_dependency(**kwargs: Any) -> Any:
        return dependency(**{orig: kwargs[scoped] for orig, scoped in param_map})

    _scoped_dependency.__name__ = f"{param_prefix}{getattr(dependency, '__name__', 'filter')}"
    scoped_signature = inspect.Signature(parameters, return_annotation=signature.return_annotation)
    cast("Any", _scoped_dependency).__signature__ = scoped_signature
    _scoped_dependency.__annotations__ = scoped_annotations
    return Provider(
        fn=_scoped_dependency,
        key=key,
        scope=provider.scope,
        sync_to_thread=False,
        signature=scoped_signature,
    )


def _create_filter_aggregate_function(
    dep_defaults: DependencyDefaults,
    providers: dict[str, Provider],
) -> tuple[Callable[..., list[FilterTypes]], inspect.Signature]:
    """Build the combined ``filters`` provider callable and explicit signature."""
    keys = list(providers)
    pagination = dep_defaults.LIMIT_OFFSET_FILTER_DEPENDENCY_KEY
    updated = dep_defaults.UPDATED_FILTER_DEPENDENCY_KEY
    if pagination in keys and updated in keys:
        keys.remove(pagination)
        keys.insert(keys.index(updated), pagination)
    ordered_keys = tuple(keys)

    annotation: Any = cast("Any", NamedDependency)[cast("Any", SkipValidation)[Any]]
    parameters = [inspect.Parameter(key, inspect.Parameter.KEYWORD_ONLY, annotation=annotation) for key in ordered_keys]
    annotations = dict.fromkeys(ordered_keys, annotation)

    def _provide_filters(**kwargs: Any) -> list[FilterTypes]:
        return cast("list[FilterTypes]", aggregate_filter_values(kwargs.get(k) for k in ordered_keys))

    sig = inspect.Signature(parameters, return_annotation=list[FilterTypes])
    _provide_filters.__name__ = f"provide_{dep_defaults.FILTERS_DEPENDENCY_KEY}"
    cast("Any", _provide_filters).__signature__ = sig
    _provide_filters.__annotations__ = {**annotations, "return": list[FilterTypes]}
    return _provide_filters, sig
