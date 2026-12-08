"""Native Vertebra DI v3 service and filter dependency providers for Advanced Alchemy."""

from __future__ import annotations

import datetime as dt
import inspect
import re
from collections.abc import AsyncGenerator, Callable, Generator, Mapping
from typing import TYPE_CHECKING, Annotated, Any, Literal, cast

from vertebra.framework._app import State
from vertebra.framework._exceptions import ValidationException
from vertebra.framework.di import DependencyKey, NamedDependency, Provider, Scope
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
        SQLAlchemyAsyncRepositoryService,
        SQLAlchemySyncQueryService,
        SQLAlchemySyncRepositoryReadService,
        SQLAlchemySyncRepositoryService,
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
        has_prefix = bool(prefix_clean)
        cls = type(self)

        for attr, explicit_key in (
            ("FILTERS_DEPENDENCY_KEY", filters_key),
            ("CREATED_FILTER_DEPENDENCY_KEY", created_filter_key),
            ("ID_FILTER_DEPENDENCY_KEY", id_filter_key),
            ("LIMIT_OFFSET_FILTER_DEPENDENCY_KEY", limit_offset_filter_key),
            ("UPDATED_FILTER_DEPENDENCY_KEY", updated_filter_key),
            ("ORDER_BY_FILTER_DEPENDENCY_KEY", order_by_filter_key),
            ("SEARCH_FILTER_DEPENDENCY_KEY", search_filter_key),
            ("CURSOR_FILTER_DEPENDENCY_KEY", cursor_filter_key),
        ):
            if explicit_key is not None or has_prefix:
                base = explicit_key if explicit_key is not None else cast("str", getattr(cls, attr))
                object.__setattr__(self, attr, f"{prefix_clean}{base}" if has_prefix else base)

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
    statement: Select[Any] | None = None,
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

    if issubclass(service_class, (SQLAlchemyAsyncQueryService, SQLAlchemySyncQueryService)):
        repository_options: dict[str, Any] = {
            "statement": statement,
            "error_messages": None if error_messages is Empty else error_messages,
            "load": load,
            "execution_options": execution_options,
            "uniquify": uniquify,
            "count_with_window_function": count_with_window_function,
        }
        unsupported = [f"'{name}'" for name, value in repository_options.items() if value is not None]
        if unsupported:
            msg = f"Repository options {', '.join(unsupported)} are not supported for query services."
            raise ImproperConfigurationError(msg)

    resolved_session_key = (
        session_dependency_key
        if session_dependency_key is not None
        else str(getattr(config, "session_dependency_key", "db_session") if config is not None else "db_session")
    )
    is_async = _is_async_provider_target(service_class, config)

    def _enter_target(db_session: Any) -> Any:
        if is_group:
            group_cls = cast("type[ServiceGroup]", service_class)
            return group_cls.new(
                session=db_session,
                config=config,
                error_messages=error_messages,
                execution_options=execution_options,
                uniquify=uniquify,
                count_with_window_function=count_with_window_function,
            )
        if issubclass(service_class, SQLAlchemyAsyncQueryService):
            return service_class.new(
                session=db_session,
                config=cast("BaseAsyncConfig | None", config),
            )
        if issubclass(service_class, SQLAlchemySyncQueryService):
            return service_class.new(
                session=db_session,
                config=cast("BaseSyncConfig | None", config),
            )
        if is_async:
            async_svc_cls = cast("type[SQLAlchemyAsyncRepositoryService[Any, Any]]", service_class)
            return async_svc_cls.new(
                session=db_session,
                statement=statement,
                config=cast("BaseAsyncConfig | None", config),
                error_messages=error_messages,
                load=load,
                execution_options=execution_options,
                uniquify=uniquify,
                count_with_window_function=count_with_window_function,
            )
        sync_svc_cls = cast("type[SQLAlchemySyncRepositoryService[Any, Any]]", service_class)
        return sync_svc_cls.new(
            session=db_session,
            statement=statement,
            config=cast("BaseSyncConfig | None", config),
            error_messages=error_messages,
            load=load,
            execution_options=execution_options,
            uniquify=uniquify,
            count_with_window_function=count_with_window_function,
        )

    if is_async:
        session_annotation: Any = cast("Any", NamedDependency)[cast("Any", SkipValidation)[AsyncSession | None]]
        return_annotation: Any = cast("Any", AsyncGenerator)[service_class, None]

        async def _provide_service_async(*args: Any, **kwargs: Any) -> AsyncGenerator[Any, None]:
            db_session = args[0] if args else kwargs.get(resolved_session_key)
            async with _enter_target(db_session) as service:
                yield service

        sig = _attach_service_provider_signature(
            _provide_service_async,
            resolved_session_key,
            session_annotation,
            return_annotation,
        )
        return Provider(
            fn=_provide_service_async,
            key=key,
            scope=scope,
            signature=sig,
            return_type=service_class,
        )

    sync_session_annotation: Any = cast("Any", NamedDependency)[cast("Any", SkipValidation)[Session | None]]
    sync_return_annotation: Any = cast("Any", Generator)[service_class, None, None]

    def _provide_service_sync(*args: Any, **kwargs: Any) -> Generator[Any, None, None]:
        db_session = args[0] if args else kwargs.get(resolved_session_key)
        with _enter_target(db_session) as service:
            yield service

    sync_sig = _attach_service_provider_signature(
        _provide_service_sync,
        resolved_session_key,
        sync_session_annotation,
        sync_return_annotation,
    )
    return Provider(
        fn=_provide_service_sync,
        key=key,
        scope=scope,
        sync_to_thread=False,
        signature=sync_sig,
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
    if isinstance(config, type):
        provider_fn = _create_filterset_provider_fn(config, resolved_defaults)
        provider = Provider(
            fn=provider_fn,
            key=resolved_defaults.FILTERS_DEPENDENCY_KEY,
            scope="request",
            sync_to_thread=False,
            signature=inspect.signature(provider_fn),
        )
        prefix = getattr(resolved_defaults, "prefix", None)
        clean_prefix = prefix.strip() if isinstance(prefix, str) else ""
        if clean_prefix:
            provider = _scope_filter_provider(
                provider,
                _normalize_param_prefix(clean_prefix),
                key=resolved_defaults.FILTERS_DEPENDENCY_KEY,
            )
        return {resolved_defaults.FILTERS_DEPENDENCY_KEY: provider}

    prefix = getattr(resolved_defaults, "prefix", None)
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
    statement: Select[Any] | None = None,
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
            _create_service_group_filter_dependencies(
                service_class,
                key_label,
                filters,
                dep_defaults,
                scoped_filters,
            )
        )
        return deps

    effective_defaults = _resolve_single_service_dep_defaults(key_label, dep_defaults, scoped_filters)
    if isinstance(filters, type):
        deps.update(create_filter_dependencies(filters, effective_defaults))
        return deps

    filter_config = cast("FilterConfig", filters)
    inferred_model = getattr(getattr(service_class, "repository_type", None), "model_type", None)
    deps.update(create_filter_dependencies(filter_config, effective_defaults, model=inferred_model))
    return deps


_CACHE_NAMESPACE = "vertebra.extensions.alchemy.providers"
_ASYNC_SERVICE_BASES: tuple[type[Any], ...] = (
    SQLAlchemyAsyncQueryService,
    SQLAlchemyAsyncRepositoryReadService,
)
_SUPPORTED_SERVICE_BASES: tuple[type[Any], ...] = (
    SQLAlchemyAsyncRepositoryReadService,
    SQLAlchemySyncRepositoryReadService,
    SQLAlchemyAsyncQueryService,
    SQLAlchemySyncQueryService,
    ServiceGroup,
)


def _attach_service_provider_signature(
    provider: Callable[..., Any],
    session_dependency_key: str,
    param_annotation: Any,
    return_annotation: Any,
) -> inspect.Signature:
    """Attach an explicit signature and annotations to a service provider callable."""
    session_param = inspect.Parameter(
        name=session_dependency_key,
        kind=inspect.Parameter.POSITIONAL_OR_KEYWORD,
        annotation=param_annotation,
    )
    sig = inspect.Signature(
        parameters=[session_param],
        return_annotation=return_annotation,
    )
    cast("Any", provider).__signature__ = sig
    provider.__annotations__ = {
        session_dependency_key: param_annotation,
        "return": return_annotation,
    }
    return sig


def _is_async_provider_target(
    service_class: type[Any],
    config: BaseAsyncConfig | BaseSyncConfig | None,
) -> bool:
    """Determine whether a service or ``ServiceGroup`` requires an async DI provider."""
    if issubclass(service_class, ServiceGroup):
        group_async = service_class.is_async_group()
        if group_async is not None:
            return group_async
        if isinstance(config, BaseSyncConfig):
            return False
        if isinstance(config, BaseAsyncConfig):
            return True
        return True
    return issubclass(service_class, _ASYNC_SERVICE_BASES)


def _with_dep_defaults_prefix(
    dep_defaults: DependencyDefaults | None,
    prefix: str,
) -> DependencyDefaults:
    """Clone ``dep_defaults`` with a replacement namespace prefix."""
    if dep_defaults is None:
        return DependencyDefaults(prefix=prefix)
    cls = type(dep_defaults)
    old_prefix = f"{dep_defaults.prefix.rstrip('_')}_" if dep_defaults.prefix else ""
    cursor_key = dep_defaults.CURSOR_FILTER_DEPENDENCY_KEY.removeprefix(old_prefix)
    extra: dict[str, Any] = (
        {} if cursor_key == DependencyDefaults.CURSOR_FILTER_DEPENDENCY_KEY else {"cursor_filter_key": cursor_key}
    )
    return cls(
        filters_key=dep_defaults.FILTERS_DEPENDENCY_KEY.removeprefix(old_prefix),
        created_filter_key=dep_defaults.CREATED_FILTER_DEPENDENCY_KEY.removeprefix(old_prefix),
        id_filter_key=dep_defaults.ID_FILTER_DEPENDENCY_KEY.removeprefix(old_prefix),
        limit_offset_filter_key=dep_defaults.LIMIT_OFFSET_FILTER_DEPENDENCY_KEY.removeprefix(old_prefix),
        updated_filter_key=dep_defaults.UPDATED_FILTER_DEPENDENCY_KEY.removeprefix(old_prefix),
        order_by_filter_key=dep_defaults.ORDER_BY_FILTER_DEPENDENCY_KEY.removeprefix(old_prefix),
        search_filter_key=dep_defaults.SEARCH_FILTER_DEPENDENCY_KEY.removeprefix(old_prefix),
        default_pagination_size=dep_defaults.DEFAULT_PAGINATION_SIZE,
        prefix=prefix,
        **extra,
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
        member_class = group_fields[attr_name]
        model = getattr(getattr(member_class, "repository_type", None), "model_type", None)
        deps.update(create_filter_dependencies(cast("FilterConfig", attr_filter_config), attr_defaults, model=model))
    return deps


def _vertebra_query_param(alias: str, **kwargs: Any) -> QueryParameter:
    """Build a Vertebra ``QueryParameter`` marker for an Advanced Alchemy filter alias."""
    return QueryParameter(alias, **kwargs)


def _cursor_defaults_from_state(state: Any) -> CursorDefaults | None:
    """Resolve application-wide ``CursorDefaults`` from ``app.state``."""
    if isinstance(state, Mapping):
        plugin = state.get("alchemy_plugin")
        if plugin is not None:
            return cast("CursorDefaults | None", getattr(plugin, "cursor_defaults", None))
    nested_state = getattr(state, "state", None)
    if isinstance(nested_state, Mapping):
        plugin = nested_state.get("alchemy_plugin")
        if plugin is not None:
            return cast("CursorDefaults | None", getattr(plugin, "cursor_defaults", None))
    return None


def _filter_error_factory(exc: Exception) -> Exception:
    """Preserve ``InvalidCursorError`` for RFC 9457 handling and wrap other filter errors as ``ValidationException``."""
    if isinstance(exc, InvalidCursorError):
        return exc
    return ValidationException(detail=str(exc))


def _cursor_error_factory(exc: Exception, _field_alias: str) -> Exception:
    """Preserve ``InvalidCursorError`` and wrap invalid cursor sort errors as ``ValidationException``."""
    if isinstance(exc, InvalidCursorError):
        return exc
    return ValidationException(detail=str(exc))


def _create_filterset_provider_fn(
    filterset_type: type[FilterSet[Any]],
    dep_defaults: DependencyDefaults,
) -> Callable[..., list[FilterSet[Any]]]:
    """Build a signatured ``FilterSet`` provider callable using ``advanced_alchemy.utils.dependencies``."""
    return create_filterset_dependency(
        filterset_type,
        prefix=getattr(dep_defaults, "prefix", None),
        query_param_factory=_vertebra_query_param,
        request_annotation=State,
        cursor_defaults_getter=_cursor_defaults_from_state,
        error_factory=_filter_error_factory,
    )


def _attach_callable_signature(
    fn: Callable[..., Any],
    parameters: list[inspect.Parameter],
    annotations: dict[str, Any],
    return_annotation: Any,
) -> inspect.Signature:
    """Attach an evaluated ``inspect.Signature`` and ``__annotations__`` to a dynamically built provider."""
    sig = inspect.Signature(parameters=parameters, return_annotation=return_annotation)
    cast("Any", fn).__signature__ = sig
    fn.__annotations__ = {**annotations, "return": return_annotation}
    return sig


def _create_repeatable_order_by_filter_provider(
    allowed_fields: frozenset[str],
    default_field: str | None,
    sort_order_default: SortOrder = "desc",
    alias_for: Callable[[str], str] = camelize,
    nulls_default: Literal["first", "last"] | None = None,
) -> Callable[..., list[OrderByFilter]]:
    """Create a repeatable ``orderBy`` dependency provider validated against ``allowed_fields``."""
    allowed_display = ", ".join(sorted(allowed_fields))
    order_ann: Any = Annotated[
        list[str] | None,
        QueryParameter(
            alias_for("order_by"),
            title="Order by fields",
            description=f"Repeatable sort fields (prefix '-' for descending). Allowed: {allowed_display}",
        ),
    ]
    sort_ann: Any = Annotated[
        SortOrder | None,
        QueryParameter(alias_for("sort_order"), title="Sort order"),
    ]

    def provide_order_by(
        field_name: Any = None,
        sort_order: Any = None,
    ) -> list[OrderByFilter]:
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

    _attach_callable_signature(
        provide_order_by,
        [
            inspect.Parameter(
                "field_name",
                inspect.Parameter.POSITIONAL_OR_KEYWORD,
                default=None,
                annotation=order_ann,
            ),
            inspect.Parameter(
                "sort_order",
                inspect.Parameter.POSITIONAL_OR_KEYWORD,
                default=None,
                annotation=sort_ann,
            ),
        ],
        {"field_name": order_ann, "sort_order": sort_ann},
        list[OrderByFilter],
    )
    return provide_order_by


def _create_order_by_filter_provider(
    sort_field: str | set[str] | list[str],
    sort_order_default: SortOrder = "desc",
    alias_for: Callable[[str], str] = camelize,
    nulls_default: Literal["first", "last"] | None = None,
) -> Callable[..., OrderByFilter]:
    """Create a single-field ``orderBy`` dependency provider."""
    sort_field_default = normalize_sort_field(sort_field)
    order_ann: Any = Annotated[
        str | None,
        QueryParameter(alias_for("order_by"), title="Order by field"),
    ]
    sort_ann: Any = Annotated[
        SortOrder | None,
        QueryParameter(alias_for("sort_order"), title="Sort order"),
    ]

    def provide_order_by(
        field_name: Any = sort_field_default,
        sort_order: Any = sort_order_default,
    ) -> OrderByFilter:
        resolved_field = field_name if field_name is not None else sort_field_default
        return OrderByFilter(
            field_name=resolved_field,
            sort_order=sort_order or sort_order_default,
            nulls=nulls_default,
        )

    _attach_callable_signature(
        provide_order_by,
        [
            inspect.Parameter(
                "field_name",
                inspect.Parameter.POSITIONAL_OR_KEYWORD,
                default=sort_field_default,
                annotation=order_ann,
            ),
            inspect.Parameter(
                "sort_order",
                inspect.Parameter.POSITIONAL_OR_KEYWORD,
                default=sort_order_default,
                annotation=sort_ann,
            ),
        ],
        {"field_name": order_ann, "sort_order": sort_ann},
        OrderByFilter,
    )
    return provide_order_by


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
        error_factory=_cursor_error_factory,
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

    if raw_id_filter := config.get("id_filter", False):
        id_item_type: Any = raw_id_filter if isinstance(raw_id_filter, type) else str
        id_field_name = config.get("id_field", "id")
        id_provider_fn = create_single_param_filter_provider(
            param_name="ids",
            query_annotation=cast("Any", Annotated)[
                cast("Any", list)[id_item_type] | None,
                QueryParameter(alias_for("ids")),
            ],
            return_annotation=InCollectionFilter[Any],
            builder=_make_id_filter_builder(id_field_name),
            provider_name="provide_id_filter",
        )
        filters[dep_defaults.ID_FILTER_DEPENDENCY_KEY] = Provider(
            fn=id_provider_fn,
            key=dep_defaults.ID_FILTER_DEPENDENCY_KEY,
            scope="request",
            sync_to_thread=False,
            signature=inspect.signature(id_provider_fn),
        )

    if config.get("created_at", False):
        created_before_ann: Any = Annotated[dt.datetime | None, QueryParameter(alias_for("created_before"))]
        created_after_ann: Any = Annotated[dt.datetime | None, QueryParameter(alias_for("created_after"))]

        def provide_created_filter(
            created_at_before: Any = None,
            created_at_after: Any = None,
        ) -> BeforeAfterFilter:
            return BeforeAfterFilter("created_at", created_at_before, created_at_after)

        created_sig = _attach_callable_signature(
            provide_created_filter,
            [
                inspect.Parameter(
                    "created_at_before",
                    inspect.Parameter.POSITIONAL_OR_KEYWORD,
                    default=None,
                    annotation=created_before_ann,
                ),
                inspect.Parameter(
                    "created_at_after",
                    inspect.Parameter.POSITIONAL_OR_KEYWORD,
                    default=None,
                    annotation=created_after_ann,
                ),
            ],
            {"created_at_before": created_before_ann, "created_at_after": created_after_ann},
            BeforeAfterFilter,
        )
        filters[dep_defaults.CREATED_FILTER_DEPENDENCY_KEY] = Provider(
            fn=provide_created_filter,
            key=dep_defaults.CREATED_FILTER_DEPENDENCY_KEY,
            scope="request",
            sync_to_thread=False,
            signature=created_sig,
        )

    if config.get("updated_at", False):
        updated_before_ann: Any = Annotated[dt.datetime | None, QueryParameter(alias_for("updated_before"))]
        updated_after_ann: Any = Annotated[dt.datetime | None, QueryParameter(alias_for("updated_after"))]

        def provide_updated_filter(
            updated_at_before: Any = None,
            updated_at_after: Any = None,
        ) -> BeforeAfterFilter:
            return BeforeAfterFilter("updated_at", updated_at_before, updated_at_after)

        updated_sig = _attach_callable_signature(
            provide_updated_filter,
            [
                inspect.Parameter(
                    "updated_at_before",
                    inspect.Parameter.POSITIONAL_OR_KEYWORD,
                    default=None,
                    annotation=updated_before_ann,
                ),
                inspect.Parameter(
                    "updated_at_after",
                    inspect.Parameter.POSITIONAL_OR_KEYWORD,
                    default=None,
                    annotation=updated_after_ann,
                ),
            ],
            {"updated_at_before": updated_before_ann, "updated_at_after": updated_after_ann},
            BeforeAfterFilter,
        )
        filters[dep_defaults.UPDATED_FILTER_DEPENDENCY_KEY] = Provider(
            fn=provide_updated_filter,
            key=dep_defaults.UPDATED_FILTER_DEPENDENCY_KEY,
            scope="request",
            sync_to_thread=False,
            signature=updated_sig,
        )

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

        lo_sig = _attach_callable_signature(
            provide_limit_offset_pagination,
            [
                inspect.Parameter(
                    "current_page",
                    inspect.Parameter.POSITIONAL_OR_KEYWORD,
                    default=1,
                    annotation=page_ann,
                ),
                inspect.Parameter(
                    "page_size",
                    inspect.Parameter.POSITIONAL_OR_KEYWORD,
                    default=default_pagination_size,
                    annotation=size_ann,
                ),
            ],
            {"current_page": page_ann, "page_size": size_ann},
            LimitOffsetFilter,
        )
        filters[dep_defaults.LIMIT_OFFSET_FILTER_DEPENDENCY_KEY] = Provider(
            fn=provide_limit_offset_pagination,
            key=dep_defaults.LIMIT_OFFSET_FILTER_DEPENDENCY_KEY,
            scope="request",
            sync_to_thread=False,
            signature=lo_sig,
        )
    elif config.get("pagination_type") == "cursor":
        cursor_fn = _create_cursor_provider(
            resolve_cursor_settings(config, model),
            alias_for,
            default_pagination_size,
            max_pagination_size,
            repeatable_order=bool(config.get("sort_fields")),
        )
        filters[dep_defaults.CURSOR_FILTER_DEPENDENCY_KEY] = Provider(
            fn=cursor_fn,
            key=dep_defaults.CURSOR_FILTER_DEPENDENCY_KEY,
            scope="request",
            sync_to_thread=False,
            signature=inspect.signature(cursor_fn),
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

        search_sig = _attach_callable_signature(
            provide_search_filter,
            [
                inspect.Parameter(
                    "search_string",
                    inspect.Parameter.POSITIONAL_OR_KEYWORD,
                    default=None,
                    annotation=search_str_ann,
                ),
                inspect.Parameter(
                    "ignore_case",
                    inspect.Parameter.POSITIONAL_OR_KEYWORD,
                    default=default_ignore_case,
                    annotation=ignore_case_ann,
                ),
            ],
            {"search_string": search_str_ann, "ignore_case": ignore_case_ann},
            SearchFilter | None,
        )
        filters[dep_defaults.SEARCH_FILTER_DEPENDENCY_KEY] = Provider(
            fn=provide_search_filter,
            key=dep_defaults.SEARCH_FILTER_DEPENDENCY_KEY,
            scope="request",
            sync_to_thread=False,
            signature=search_sig,
        )

    order_by_provided = config.get("pagination_type") != "cursor"
    if order_by_provided and (sort_fields_cfg := config.get("sort_fields")):
        allowed_sort_fields = frozenset(normalize_sort_fields(sort_fields_cfg, model=model))
        raw_default_sort = config.get("sort_field")
        default_sort_field = normalize_sort_field(raw_default_sort) if raw_default_sort else None
        if default_sort_field is not None and default_sort_field not in allowed_sort_fields:
            msg = f"Default sort_field {default_sort_field!r} must be included in sort_fields"
            raise ImproperConfigurationError(msg)
        repeatable_order_fn = _create_repeatable_order_by_filter_provider(
            allowed_sort_fields,
            default_sort_field,
            config.get("sort_order", "desc"),
            alias_for,
            config.get("sort_nulls"),
        )
        filters[dep_defaults.ORDER_BY_FILTER_DEPENDENCY_KEY] = Provider(
            fn=repeatable_order_fn,
            key=dep_defaults.ORDER_BY_FILTER_DEPENDENCY_KEY,
            scope="request",
            sync_to_thread=False,
            signature=inspect.signature(repeatable_order_fn),
        )
    elif order_by_provided and (sort_field := config.get("sort_field")):
        single_order_fn = _create_order_by_filter_provider(
            sort_field,
            config.get("sort_order", "desc"),
            alias_for,
            config.get("sort_nulls"),
        )
        filters[dep_defaults.ORDER_BY_FILTER_DEPENDENCY_KEY] = Provider(
            fn=single_order_fn,
            key=dep_defaults.ORDER_BY_FILTER_DEPENDENCY_KEY,
            scope="request",
            sync_to_thread=False,
            signature=inspect.signature(single_order_fn),
        )

    if not_in_fields := config.get("not_in_fields"):
        for field_def in normalize_field_name_types(not_in_fields):
            param_name = f"{field_def.name}_not_in"
            not_in_fn = create_single_param_filter_provider(
                param_name=param_name,
                query_annotation=cast("Any", Annotated)[
                    cast("Any", list)[field_def.type_hint] | None,
                    QueryParameter(alias_for(param_name)),
                ],
                return_annotation=cast("Any", NotInCollectionFilter)[field_def.type_hint] | None,
                builder=_make_collection_filter_builder(NotInCollectionFilter, field_def.name),
                provider_name=f"provide_not_in_filter_{field_def.name}",
            )
            dep_key = f"{prefix_str}{field_def.name}_not_in_filter"
            filters[dep_key] = Provider(
                fn=not_in_fn,
                key=dep_key,
                scope="request",
                sync_to_thread=False,
                signature=inspect.signature(not_in_fn),
            )

    if in_fields := config.get("in_fields"):
        for field_def in normalize_field_name_types(in_fields):
            param_name = f"{field_def.name}_in"
            in_fn = create_single_param_filter_provider(
                param_name=param_name,
                query_annotation=cast("Any", Annotated)[
                    cast("Any", list)[field_def.type_hint] | None,
                    QueryParameter(alias_for(param_name)),
                ],
                return_annotation=cast("Any", InCollectionFilter)[field_def.type_hint] | None,
                builder=_make_collection_filter_builder(InCollectionFilter, field_def.name),
                provider_name=f"provide_in_filter_{field_def.name}",
            )
            dep_key = f"{prefix_str}{field_def.name}_in_filter"
            filters[dep_key] = Provider(
                fn=in_fn,
                key=dep_key,
                scope="request",
                sync_to_thread=False,
                signature=inspect.signature(in_fn),
            )

    if boolean_fields := config.get("boolean_fields"):
        for boolean_field_def in normalize_field_name_types(boolean_fields):
            boolean_fn = create_single_param_filter_provider(
                param_name=f"{boolean_field_def.name}_boolean",
                query_annotation=Annotated[bool | None, QueryParameter(alias_for(boolean_field_def.name))],
                return_annotation=BooleanFilter | None,
                builder=_make_boolean_filter_builder(boolean_field_def.name),
                provider_name=f"provide_boolean_filter_{boolean_field_def.name}",
            )
            dep_key = f"{prefix_str}{boolean_field_def.name}_boolean_filter"
            filters[dep_key] = Provider(
                fn=boolean_fn,
                key=dep_key,
                scope="request",
                sync_to_thread=False,
                signature=inspect.signature(boolean_fn),
            )

    if choice_fields := config.get("choice_fields"):
        for choice_field_def in normalize_choice_field_types(choice_fields):
            choices_fn = create_single_param_filter_provider(
                param_name=f"{choice_field_def.name}_choices",
                query_annotation=cast("Any", Annotated)[
                    cast("Any", list)[choice_field_def.type_hint] | None,
                    QueryParameter(alias_for(choice_field_def.name)),
                ],
                return_annotation=ChoicesFilter[Any] | None,
                builder=_make_collection_filter_builder(ChoicesFilter, choice_field_def.name),
                provider_name=f"provide_choices_filter_{choice_field_def.name}",
            )
            dep_key = f"{prefix_str}{choice_field_def.name}_choices_filter"
            filters[dep_key] = Provider(
                fn=choices_fn,
                key=dep_key,
                scope="request",
                sync_to_thread=False,
                signature=inspect.signature(choices_fn),
            )

    if filter_fields_cfg := config.get("filter_fields"):
        field_specs = resolve_filter_fields(filter_fields_cfg, model)
        field_ignore_case = bool(config["search_ignore_case"]) if "search_ignore_case" in config else True
        field_escape_wildcards = bool(config.get("search_escape_wildcards", False))

        def _vertebra_field_annotation(spec: FilterFieldSpec, alias: str) -> Any:
            return cast("Any", Annotated)[
                filter_parameter_type(spec),
                QueryParameter(alias),
            ]

        for rel_path, local_field, group_specs in group_filter_fields(field_specs):
            group_slug = filter_field_group_slug(rel_path, local_field)
            field_fn = create_field_filter_provider(
                group_specs,
                rel_path=rel_path,
                alias_for=alias_for,
                annotation_factory=_vertebra_field_annotation,
                name=f"provide_field_filter_{group_slug}",
                ignore_case=field_ignore_case,
                escape_wildcards=field_escape_wildcards,
            )
            dep_key = f"{prefix_str}field_{group_slug}_filter"
            filters[dep_key] = Provider(
                fn=field_fn,
                key=dep_key,
                scope="request",
                sync_to_thread=False,
                signature=inspect.signature(field_fn),
            )

    if clean_prefix and filters:
        param_prefix = _normalize_param_prefix(clean_prefix)
        filters = {
            dep_key: _scope_filter_provider(provider, param_prefix, key=dep_key)
            for dep_key, provider in filters.items()
        }

    if filters and include_aggregate:
        agg_fn, agg_sig = _create_filter_aggregate_function(dep_defaults, filters)
        filters[dep_defaults.FILTERS_DEPENDENCY_KEY] = Provider(
            fn=agg_fn,
            key=dep_defaults.FILTERS_DEPENDENCY_KEY,
            scope="request",
            sync_to_thread=False,
            signature=agg_sig,
        )

    return cast("dict[DependencyKey, Provider]", filters)


def _make_id_filter_builder(field_name: str) -> Callable[[Any], InCollectionFilter[Any]]:
    """Build an ``InCollectionFilter`` creator for ID filtering."""

    def _build(values: Any) -> InCollectionFilter[Any]:
        return InCollectionFilter(field_name=field_name, values=values)

    return _build


def _make_collection_filter_builder(filter_cls: type[Any], field_name: str) -> Callable[[Any], Any]:
    """Build a collection filter creator returning ``None`` when no values are provided."""

    def _build(values: Any) -> Any:
        return filter_cls(field_name=field_name, values=values) if values else None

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

    parameters: list[inspect.Parameter] = []
    annotations: dict[str, Any] = {}
    for key in ordered_keys:
        annotation: Any = cast("Any", NamedDependency)[cast("Any", SkipValidation)[Any]]
        parameters.append(inspect.Parameter(key, inspect.Parameter.KEYWORD_ONLY, annotation=annotation))
        annotations[key] = annotation

    def _provide_filters(**kwargs: Any) -> list[FilterTypes]:
        return cast("list[FilterTypes]", aggregate_filter_values(kwargs.get(k) for k in ordered_keys))

    sig = inspect.Signature(parameters, return_annotation=list[FilterTypes])
    _provide_filters.__name__ = f"provide_{dep_defaults.FILTERS_DEPENDENCY_KEY}"
    cast("Any", _provide_filters).__signature__ = sig
    _provide_filters.__annotations__ = {**annotations, "return": list[FilterTypes]}
    return _provide_filters, sig
