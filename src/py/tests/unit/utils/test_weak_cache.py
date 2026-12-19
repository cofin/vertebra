"""Unit tests for cycle-free, re-entrancy-safe WeakIdentityCache and callable_cache_target."""

import gc
import io
import weakref

from vertebra.utils._weak_cache import WeakIdentityCache, callable_cache_target


class _WeakValue:
    """Weakrefable sentinel value used to verify immediate refcount release without cyclic GC."""


class _SlottedCallable:
    """Non-weakrefable callable without a ``__weakref__`` slot."""

    __slots__ = ()

    def __call__(self) -> None:
        return None


class _MethodHost:
    """Class providing bound methods that share ``__func__`` identity across instances."""

    def handle(self) -> None:
        return None


def test_weak_identity_cache_evicts_immediately_by_refcount_without_cyclic_gc() -> None:
    """Deleting a cached callable evicts its entry and releases value references while cyclic GC is disabled."""
    cache: WeakIdentityCache[str, _WeakValue] = WeakIdentityCache()
    was_enabled = gc.isenabled()
    gc.disable()
    try:

        def _ephemeral() -> None:
            return None

        val = _WeakValue()
        target_ref = weakref.ref(_ephemeral)
        val_ref = weakref.ref(val)
        key = (id(_ephemeral), "direct")

        assert cache.set(_ephemeral, "direct", val) is True
        assert cache.get(_ephemeral, "direct") is val
        assert key in cache
        assert len(cache) == 1

        del val
        assert val_ref() is not None

        del _ephemeral
        assert target_ref() is None
        assert key not in cache
        assert len(cache) == 0
        assert val_ref() is None
    finally:
        if was_enabled:
            gc.enable()


def test_weak_identity_cache_reentrant_eviction_and_lookup_do_not_deadlock() -> None:
    """Re-entrant cache access triggered from a finalizer while holding the cache lock completes without deadlock."""
    cache: WeakIdentityCache[str, object] = WeakIdentityCache()
    reentered: list[int] = []

    def _primary() -> None:
        return None

    def _secondary() -> None:
        return None

    class _ReentrantValue:
        def __init__(self, victim: object) -> None:
            self._victim: object | None = victim

        def __del__(self) -> None:
            self._victim = None
            reentered.append(len(cache))
            _ = cache.get(_primary, "tag")

    cache.set(_secondary, "tag", "alive")
    holder = _ReentrantValue(_secondary)
    del _secondary
    assert cache.set(_primary, "tag", holder) is True
    del holder

    assert cache.set(_primary, "tag", "replaced") is True
    assert reentered
    assert cache.get(_primary, "tag") == "replaced"
    assert len(cache) == 1


def test_callable_cache_target_handles_bound_builtin_and_nonweakrefable_callables() -> None:
    """callable_cache_target normalizes bound/builtin methods and WeakIdentityCache tolerates non-weakrefable targets."""
    cache: WeakIdentityCache[str, int] = WeakIdentityCache()
    computes = 0

    def _bump() -> int:
        nonlocal computes
        computes += 1
        return computes

    host_a = _MethodHost()
    host_b = _MethodHost()
    target_a, tag_a = callable_cache_target(host_a.handle)
    target_b, tag_b = callable_cache_target(host_b.handle)
    assert target_a is target_b
    assert tag_a == tag_b == "bound"
    assert cache.get_or_compute(target_a, tag_a, _bump) == 1
    assert cache.get_or_compute(target_b, tag_b, _bump) == 1
    assert computes == 1

    buf_a = io.BytesIO(b"a")
    buf_b = io.BytesIO(b"b")
    bt_a, btag_a = callable_cache_target(buf_a.read)
    bt_b, btag_b = callable_cache_target(buf_b.read)
    assert bt_a is bt_b is io.BytesIO
    assert btag_a == btag_b == "builtin:read"
    assert cache.get_or_compute(bt_a, btag_a, _bump) == 2
    assert cache.get_or_compute(bt_b, btag_b, _bump) == 2
    assert computes == 2

    slotted = _SlottedCallable()
    st, stag = callable_cache_target(slotted)
    assert cache.set(st, stag, 99) is False
    assert cache.get_or_compute(st, stag, _bump) == 3
    assert cache.get_or_compute(st, stag, _bump) == 4
