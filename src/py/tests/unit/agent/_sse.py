"""SSE body helpers shared by the agent wire tests."""

from collections.abc import AsyncIterable, AsyncIterator

from vertebra._vertebra import TopicSubscription

__all__ = ("python_stream",)


def python_stream(body: bytes | AsyncIterable[bytes] | TopicSubscription | None) -> AsyncIterator[bytes]:
    """Return the async iterator of a Python SSE body.

    Args:
        body: A route or controller response body.

    Returns:
        The body's async byte iterator; an iterator body is returned as itself.

    Raises:
        AssertionError: If the body is missing, buffered bytes, or a hub ``TopicSubscription``.
    """
    assert body is not None and not isinstance(body, bytes | TopicSubscription)
    return aiter(body)
