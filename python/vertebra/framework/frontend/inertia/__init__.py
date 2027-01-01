"""Inertia.js v3 protocol middleware, PRG state/redirect helpers, and response primitives.

Implements the full Inertia v3 protocol: request detection, version conflict
handling, partial reloads, deferred/merge/deep-merge/once/scroll/optional
prop types, session and signed sessionless PRG flash/errors state, 303 redirect
enforcement, page object construction, circuit-broken SSR integration with CSR
fallback, and struct alias preservation.
"""

from typing import TYPE_CHECKING

from vertebra.utils.module_loader import lazy_exports

if TYPE_CHECKING:
    from vertebra.framework.frontend.inertia._redirects import (
        InertiaBack,
        InertiaExternalRedirect,
        InertiaRedirect,
        InertiaRedirectMiddleware,
    )
    from vertebra.framework.frontend.inertia._runtime import (
        AsyncInertiaMiddleware,
        DeepMergeProp,
        DeferredProp,
        InertiaConfig,
        InertiaHttpResponse,
        InertiaPlugin,
        InertiaResponse,
        InertiaTypeGenConfig,
        MergeProp,
        OnceProp,
        OptionalProp,
        ScrollProp,
        SyncInertiaMiddleware,
        inertia,
    )
    from vertebra.framework.frontend.inertia._state import (
        MAX_SESSION_FLASH_MESSAGES,
        InertiaTransientState,
        RedirectStatePersistence,
        clear_history,
        consume_inertia_state,
        error,
        flash,
        persist_transient_state_for_redirect,
        share,
    )
    from vertebra.framework.frontend.ssr import (
        AsyncSSRClient,
        SSRResult,
        SyncSSRClient,
    )

__all__ = (
    "MAX_SESSION_FLASH_MESSAGES",
    "AsyncInertiaMiddleware",
    "AsyncSSRClient",
    "DeepMergeProp",
    "DeferredProp",
    "InertiaBack",
    "InertiaConfig",
    "InertiaExternalRedirect",
    "InertiaHttpResponse",
    "InertiaPlugin",
    "InertiaRedirect",
    "InertiaRedirectMiddleware",
    "InertiaResponse",
    "InertiaTransientState",
    "InertiaTypeGenConfig",
    "MergeProp",
    "OnceProp",
    "OptionalProp",
    "RedirectStatePersistence",
    "SSRResult",
    "ScrollProp",
    "SyncInertiaMiddleware",
    "SyncSSRClient",
    "clear_history",
    "consume_inertia_state",
    "error",
    "flash",
    "inertia",
    "persist_transient_state_for_redirect",
    "share",
)

_REDIRECTS_MODULE = "vertebra.framework.frontend.inertia._redirects"
_RUNTIME_MODULE = "vertebra.framework.frontend.inertia._runtime"
_SSR_MODULE = "vertebra.framework.frontend.ssr"
_STATE_MODULE = "vertebra.framework.frontend.inertia._state"
__getattr__, __dir__ = lazy_exports(
    __name__,
    __all__,
    {
        "AsyncInertiaMiddleware": (_RUNTIME_MODULE, "AsyncInertiaMiddleware"),
        "AsyncSSRClient": (_SSR_MODULE, "AsyncSSRClient"),
        "DeepMergeProp": (_RUNTIME_MODULE, "DeepMergeProp"),
        "DeferredProp": (_RUNTIME_MODULE, "DeferredProp"),
        "InertiaBack": (_REDIRECTS_MODULE, "InertiaBack"),
        "InertiaConfig": (_RUNTIME_MODULE, "InertiaConfig"),
        "InertiaExternalRedirect": (_REDIRECTS_MODULE, "InertiaExternalRedirect"),
        "InertiaHttpResponse": (_RUNTIME_MODULE, "InertiaHttpResponse"),
        "InertiaPlugin": (_RUNTIME_MODULE, "InertiaPlugin"),
        "InertiaRedirect": (_REDIRECTS_MODULE, "InertiaRedirect"),
        "InertiaRedirectMiddleware": (_REDIRECTS_MODULE, "InertiaRedirectMiddleware"),
        "InertiaResponse": (_RUNTIME_MODULE, "InertiaResponse"),
        "InertiaTransientState": (_STATE_MODULE, "InertiaTransientState"),
        "InertiaTypeGenConfig": (_RUNTIME_MODULE, "InertiaTypeGenConfig"),
        "MAX_SESSION_FLASH_MESSAGES": (_STATE_MODULE, "MAX_SESSION_FLASH_MESSAGES"),
        "MergeProp": (_RUNTIME_MODULE, "MergeProp"),
        "OnceProp": (_RUNTIME_MODULE, "OnceProp"),
        "OptionalProp": (_RUNTIME_MODULE, "OptionalProp"),
        "RedirectStatePersistence": (_STATE_MODULE, "RedirectStatePersistence"),
        "ScrollProp": (_RUNTIME_MODULE, "ScrollProp"),
        "SSRResult": (_SSR_MODULE, "SSRResult"),
        "SyncInertiaMiddleware": (_RUNTIME_MODULE, "SyncInertiaMiddleware"),
        "SyncSSRClient": (_SSR_MODULE, "SyncSSRClient"),
        "clear_history": (_STATE_MODULE, "clear_history"),
        "consume_inertia_state": (_STATE_MODULE, "consume_inertia_state"),
        "error": (_STATE_MODULE, "error"),
        "flash": (_STATE_MODULE, "flash"),
        "inertia": (_RUNTIME_MODULE, "inertia"),
        "persist_transient_state_for_redirect": (_STATE_MODULE, "persist_transient_state_for_redirect"),
        "share": (_STATE_MODULE, "share"),
    },
)
