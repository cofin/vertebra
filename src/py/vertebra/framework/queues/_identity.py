"""Deterministic SHA-256 task and argument uniqueness identity helpers."""

from __future__ import annotations

import hashlib
import math
from collections.abc import Mapping
from decimal import Decimal
from typing import TYPE_CHECKING, Any, Final

import msgspec

from vertebra.framework.queues.base import TaskIdentityError, TaskIdentityTooLargeError
from vertebra.utils.serializers import encode_json_sorted

if TYPE_CHECKING:
    import inspect

__all__ = (
    "DEFAULT_MAX_IDENTITY_BYTES",
    "arguments_identity",
    "task_identity",
)

DEFAULT_MAX_IDENTITY_BYTES: Final[int] = 65_536


def _validate_finite_floats(value: Any) -> None:
    if isinstance(value, float):
        if not math.isfinite(value):
            msg = f"Non-finite float value {value!r} is not valid JSON"
            raise ValueError(msg)
        return
    if isinstance(value, Decimal):
        if not value.is_finite():
            msg = f"Non-finite Decimal value {value!r} is not valid JSON"
            raise ValueError(msg)
        return
    if isinstance(value, Mapping):
        for key, item in value.items():
            _validate_finite_floats(key)
            _validate_finite_floats(item)
        return
    if isinstance(value, (list, tuple, set, frozenset)):
        for item in value:
            _validate_finite_floats(item)
        return
    if isinstance(value, msgspec.Struct):
        for field_name in value.__struct_fields__:
            _validate_finite_floats(getattr(value, field_name))


def task_identity(task_name: str) -> str:
    """Compute a deterministic SHA-256 identity key for task-level uniqueness."""
    digest = hashlib.sha256(task_name.encode("utf-8")).hexdigest()
    return f"vtb:u:v1:task:{digest}"


def arguments_identity(
    task_name: str,
    payload_signature: inspect.Signature,
    args: tuple[Any, ...],
    kwargs: Mapping[str, Any],
    *,
    max_bytes: int = DEFAULT_MAX_IDENTITY_BYTES,
) -> str:
    """Compute a deterministic SHA-256 identity key from normalized task payload arguments.

    Parameters excluded from ``payload_signature`` (such as DI-marked parameters, ``TaskEnvelope``,
    ``TaskExecutionContext``, and ``_task_context``) are ignored so identity depends strictly on
    caller-supplied business payload arguments.
    """
    bound = payload_signature.bind(*args, **kwargs)
    bound.apply_defaults()

    canonical_payload = {
        "task": task_name,
        "arguments": dict(bound.arguments),
    }
    try:
        _validate_finite_floats(canonical_payload)
        encoded = encode_json_sorted(canonical_payload)
    except (TypeError, ValueError, msgspec.EncodeError) as exc:
        msg = f"Task {task_name!r} arguments cannot be serialized for unique_by='arguments' identity: {exc}"
        raise TaskIdentityError(msg) from exc

    if len(encoded) > max_bytes:
        msg = f"Task {task_name!r} encoded identity payload size ({len(encoded)} bytes) exceeds max_bytes={max_bytes}"
        raise TaskIdentityTooLargeError(msg)

    digest = hashlib.sha256(encoded).hexdigest()
    return f"vtb:u:v1:arguments:{digest}"
