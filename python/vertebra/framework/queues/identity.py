"""Deterministic SHA-256 task and argument uniqueness identity helpers."""

import dataclasses
import hashlib
import math
import sys
from collections.abc import Mapping
from decimal import Decimal
from typing import TYPE_CHECKING, Any, Final

import msgspec

from vertebra import typing as vertebra_typing
from vertebra.framework.queues.base import TaskIdentityError, TaskIdentityTooLargeError
from vertebra.typing import PYDANTIC_INSTALLED
from vertebra.utils.serializers import encode_json_sorted
from vertebra.utils.type_guards import is_attrs_instance, is_dataclass_instance

if TYPE_CHECKING:
    import inspect

__all__ = (
    "DEFAULT_MAX_IDENTITY_BYTES",
    "arguments_identity",
    "task_identity",
)

DEFAULT_MAX_IDENTITY_BYTES: Final[int] = 65_536


def _normalize_identity_value(value: Any) -> Any:
    """Validate finite numeric values and normalize structured payloads for canonical hashing."""
    if value is None or isinstance(value, (bool, int, str)):
        return value
    if isinstance(value, float):
        if not math.isfinite(value):
            msg = f"Non-finite float value {value!r} is not valid JSON"
            raise ValueError(msg)
        return value
    if isinstance(value, Decimal):
        if not value.is_finite():
            msg = f"Non-finite Decimal value {value!r} is not valid JSON"
            raise ValueError(msg)
        return value
    if isinstance(value, Mapping):
        return {_normalize_identity_value(key): _normalize_identity_value(item) for key, item in value.items()}
    if isinstance(value, list):
        return [_normalize_identity_value(item) for item in value]
    if isinstance(value, tuple):
        return tuple(_normalize_identity_value(item) for item in value)
    if isinstance(value, (set, frozenset)):
        normalized_items = [_normalize_identity_value(item) for item in value]
        try:
            return set(normalized_items)
        except TypeError:
            return sorted(normalized_items, key=encode_json_sorted)
    if isinstance(value, msgspec.Struct):
        return {
            field_name: _normalize_identity_value(field_value)
            for field_name in value.__struct_fields__
            if (field_value := getattr(value, field_name)) is not msgspec.UNSET
        }
    pydantic_ser = getattr(type(value), "__pydantic_serializer__", None)
    if pydantic_ser is not None:
        return _normalize_identity_value(pydantic_ser.to_python(value))
    if is_dataclass_instance(value):
        return {
            field.name: _normalize_identity_value(getattr(value, field.name)) for field in dataclasses.fields(value)
        }
    if is_attrs_instance(value):
        return _normalize_identity_value(vertebra_typing.attrs_asdict(value, recurse=False))
    if sys.modules.get("pydantic") is not None and PYDANTIC_INSTALLED and isinstance(value, vertebra_typing.BaseModel):
        return _normalize_identity_value(value.model_dump())
    return value


def task_identity(task_name: str) -> str:
    """Compute a deterministic SHA-256 identity key for task-level uniqueness."""
    digest = hashlib.sha256(task_name.encode("utf-8")).hexdigest()
    return f"vtb:u:v1:task:{digest}"


def arguments_identity(
    task_name: str,
    payload_signature: "inspect.Signature",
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
        normalized_payload = _normalize_identity_value(canonical_payload)
        encoded = encode_json_sorted(normalized_payload)
    except (TypeError, ValueError, msgspec.EncodeError) as exc:
        msg = f"Task {task_name!r} arguments cannot be serialized for unique_by='arguments' identity: {exc}"
        raise TaskIdentityError(msg) from exc

    if len(encoded) > max_bytes:
        msg = f"Task {task_name!r} encoded identity payload size ({len(encoded)} bytes) exceeds max_bytes={max_bytes}"
        raise TaskIdentityTooLargeError(msg)

    digest = hashlib.sha256(encoded).hexdigest()
    return f"vtb:u:v1:arguments:{digest}"
