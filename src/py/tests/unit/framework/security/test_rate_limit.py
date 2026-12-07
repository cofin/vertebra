"""Unit tests for RateLimitGuard token buckets, eviction, and SecurityPlugin rate-limit enforcement."""

from __future__ import annotations

import time
from typing import Any

import pytest

from tests.unit.framework.security._security_doubles import _status_route
from vertebra._vertebra import Request
from vertebra.framework import TooManyRequestsException
from vertebra.framework._app import Vertebra
from vertebra.framework.security import RateLimitConfig, RateLimitGuard, SecurityConfig, SecurityPlugin


def test_rate_limit_guard_refills_up_to_capacity_over_real_time() -> None:
    """RateLimitGuard refills tokens at refill_rate and caps available tokens at capacity."""
    limiter = RateLimitGuard(capacity=2, refill_rate=50.0)
    assert [limiter.allow("client") for _ in range(3)] == [True, True, False]
    assert limiter.remaining("client") == 0
    assert limiter.reset_after("client") > 0.0
    time.sleep(0.06)
    assert limiter.remaining("client") == 2
    assert limiter.reset_after("client") == 0.0
    assert [limiter.allow("client") for _ in range(3)] == [True, True, False]


def _limited_route(rate_limit: RateLimitConfig, path: str = "/limited") -> Any:
    """Return the compiled spec of a GET route behind a SecurityPlugin rate limit with no plugin-level exclusions."""
    plugin = SecurityPlugin(SecurityConfig(rate_limit=rate_limit, exclude_paths=()))
    return _status_route(Vertebra(plugins=[plugin]), "GET", path)


def test_security_plugin_rate_limit_reports_seconds_until_next_token_and_keys_by_proxy_hop() -> None:
    """Exhaustion raises 429 with Retry-After set to the refill time of one token; another client is unaffected."""
    spec = _limited_route(RateLimitConfig(requests_per_window=2, window_seconds=45))
    first_client = Request.from_parts("GET", "/limited", b"", headers=[("x-forwarded-for", "203.0.113.7")])
    second_client = Request.from_parts("GET", "/limited", b"", headers=[("x-forwarded-for", "203.0.113.8")])
    assert [spec.invoker(first_client) for _ in range(2)] == [{"status": "ok"}] * 2
    with pytest.raises(TooManyRequestsException) as exc_info:
        spec.invoker(first_client)
    assert exc_info.value.status_code == 429
    assert exc_info.value.headers == {"Retry-After": "23"}
    assert spec.invoker(second_client) == {"status": "ok"}


def test_security_plugin_rate_limit_skips_limiter_excluded_paths() -> None:
    """Paths listed in RateLimitConfig.exclude_paths are never counted against the client."""
    rate_limit = RateLimitConfig(requests_per_window=1, window_seconds=60, exclude_paths=("/metrics",))
    spec = _limited_route(rate_limit, "/metrics")
    request = Request.from_parts("GET", "/metrics", b"", headers=[("x-forwarded-for", "203.0.113.7")])
    assert [spec.invoker(request) for _ in range(3)] == [{"status": "ok"}] * 3


@pytest.mark.parametrize(
    ("trusted_proxy_hops", "templates"),
    [
        pytest.param(1, [("x-forwarded-for", "198.51.100.{n}, 203.0.113.7")], id="leading-hop-rotated"),
        pytest.param(
            1,
            [("x-forwarded-for", "198.51.100.{n}"), ("x-forwarded-for", "203.0.113.7")],
            id="leading-field-line-rotated",
        ),
        pytest.param(2, [("x-forwarded-for", "198.51.100.{n}, 203.0.113.7, 10.0.0.1")], id="two-trusted-hops"),
        pytest.param(1, [("x-forwarded-for", "198.51.100.{n},, 203.0.113.7, ")], id="empty-hops-dropped"),
    ],
)
def test_security_plugin_rate_limit_ignores_hops_supplied_by_the_client(
    trusted_proxy_hops: int, templates: list[tuple[str, str]]
) -> None:
    """Rotating the forwarded-for entries a client prepends does not move its requests to another bucket."""
    rate_limit = RateLimitConfig(requests_per_window=2, window_seconds=60, trusted_proxy_hops=trusted_proxy_hops)
    spec = _limited_route(rate_limit)
    requests = [
        Request.from_parts("GET", "/limited", b"", headers=[(name, value.format(n=n)) for name, value in templates])
        for n in range(3)
    ]
    assert [spec.invoker(request) for request in requests[:2]] == [{"status": "ok"}] * 2
    with pytest.raises(TooManyRequestsException):
        spec.invoker(requests[2])


@pytest.mark.parametrize(
    ("rate_limit_kwargs", "templates"),
    [
        pytest.param({}, [], id="header-absent"),
        pytest.param({"key_header": None}, [("x-forwarded-for", "203.0.113.{n}")], id="key-header-disabled"),
        pytest.param({"trusted_proxy_hops": 2}, [("x-forwarded-for", "203.0.113.{n}")], id="fewer-hops-than-trusted"),
        pytest.param({}, [("x-forwarded-for", " , ")], id="only-empty-hops"),
    ],
)
def test_security_plugin_rate_limit_shares_one_bucket_without_a_usable_client_key(
    rate_limit_kwargs: dict[str, Any], templates: list[tuple[str, str]]
) -> None:
    """Requests with no trusted forwarded-for hop are all counted against a single bucket."""
    spec = _limited_route(RateLimitConfig(requests_per_window=2, window_seconds=60, **rate_limit_kwargs))
    requests = [
        Request.from_parts("GET", "/limited", b"", headers=[(name, value.format(n=n)) for name, value in templates])
        for n in range(3)
    ]
    assert [spec.invoker(request) for request in requests[:2]] == [{"status": "ok"}] * 2
    with pytest.raises(TooManyRequestsException):
        spec.invoker(requests[2])


def test_rate_limit_guard_capacity_and_refill_rate() -> None:
    """RateLimitGuard accepts positional or keyword capacity and refill_rate and delegates to native Rust."""
    guard = RateLimitGuard(2, 0.5)
    assert guard.capacity == 2
    assert guard.refill_rate == 0.5
    assert guard.max_keys == 65536
    assert not hasattr(guard, "_state")
    assert not hasattr(guard, "_lock")
    assert guard.remaining("client-1") == 2
    assert guard.reset_after("client-1") == 0.0
    assert guard.allow("client-1") is True
    assert guard.remaining("client-1") == 1
    assert guard.allow("client-1") is True
    assert guard.allow("client-1") is False
    assert guard.remaining("client-1") == 0
    wait_one = guard.reset_after("client-1")
    wait_two = guard.reset_after("client-1", tokens=2)
    assert 0.0 < wait_one <= 2.0
    assert wait_two > wait_one


def test_rate_limit_guard_refills_and_caps_at_capacity() -> None:
    """RateLimitGuard refills tokens over time in native Rust without exceeding capacity."""
    guard = RateLimitGuard(capacity=2, refill_rate=50.0)
    assert guard.allow("client-1") is True
    assert guard.allow("client-1") is True
    assert guard.allow("client-1") is False
    assert guard.remaining("client-1") == 0
    time.sleep(0.06)
    assert guard.remaining("client-1") == 2
    assert guard.reset_after("client-1") == 0.0
    assert [guard.allow("client-1") for _ in range(3)] == [True, True, False]


def test_rate_limit_guard_evicts_oldest_key_at_max_keys() -> None:
    """RateLimitGuard forwards max_keys to native Rust so keys beyond max_keys evict the oldest bucket."""
    guard = RateLimitGuard(capacity=1, refill_rate=0.0, max_keys=2)
    assert guard.max_keys == 2
    assert guard.allow("client-a") is True
    assert guard.remaining("client-a") == 0
    assert guard.reset_after("client-a") == float("inf")
    assert guard.allow("client-b") is True
    assert guard.remaining("client-b") == 0
    assert guard.allow("client-c") is True
    assert guard.remaining("client-c") == 0
    assert guard.remaining("client-a") == 1
    assert guard.allow("client-a") is True


def test_rate_limit_guard_rejects_non_positive_max_keys() -> None:
    """RateLimitGuard rejects max_keys values below one."""
    with pytest.raises(ValueError, match=r"RateLimitGuard\.max_keys must be at least 1"):
        RateLimitGuard(capacity=2, refill_rate=1.0, max_keys=0)
