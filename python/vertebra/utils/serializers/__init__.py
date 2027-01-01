"""Serialization utilities for Vertebra."""

from typing import TYPE_CHECKING

from vertebra.utils.module_loader import lazy_exports
from vertebra.utils.serializers._json import (
    JSONSerializer,
    decode_json,
    decode_json_lines,
    encode_json,
    encode_json_bytes,
    encode_json_bytes_with_encoders,
    encode_json_into,
    encode_json_lines,
    encode_json_sorted,
    encode_jsonl,
    format_json,
    get_default_json_serializer,
    to_json_builtins,
)

if TYPE_CHECKING:
    from vertebra.typing import (
        BaseStruct,
        CamelizedBaseStruct,
        FrozenBaseStruct,
        FrozenCamelizedStruct,
    )
    from vertebra.utils.serializers._msgpack import (
        MsgPackSerializer,
        decode_msgpack,
        encode_msgpack_bytes,
        encode_msgpack_bytes_with_encoders,
        encode_msgpack_into,
        get_default_msgpack_serializer,
    )
    from vertebra.utils.serializers._schema import (
        normalize_fallback_value,
        resolve_uuid_utils_type,
        schema,
        schema_components,
    )
    from vertebra.utils.serializers._zero_copy import (
        GRPC_LPM_HEADER_LEN,
        TypeAdapterKind,
        TypeCodecPlan,
        TypeCodecRegistry,
        decode_grpc_frame,
        decode_grpc_frames,
        encode_grpc_frame_bytes,
        encode_grpc_frame_into,
        encode_json_into_arena,
        encode_msgpack_into_arena,
    )
    from vertebra.utils.serializers.pydantic import get_pydantic_type_adapter

__all__ = (
    "GRPC_LPM_HEADER_LEN",
    "BaseStruct",
    "CamelizedBaseStruct",
    "FrozenBaseStruct",
    "FrozenCamelizedStruct",
    "JSONSerializer",
    "MsgPackSerializer",
    "TypeAdapterKind",
    "TypeCodecPlan",
    "TypeCodecRegistry",
    "decode_grpc_frame",
    "decode_grpc_frames",
    "decode_json",
    "decode_json_lines",
    "decode_msgpack",
    "encode_grpc_frame_bytes",
    "encode_grpc_frame_into",
    "encode_json",
    "encode_json_bytes",
    "encode_json_bytes_with_encoders",
    "encode_json_into",
    "encode_json_into_arena",
    "encode_json_lines",
    "encode_json_sorted",
    "encode_jsonl",
    "encode_msgpack_bytes",
    "encode_msgpack_bytes_with_encoders",
    "encode_msgpack_into",
    "encode_msgpack_into_arena",
    "format_json",
    "get_default_json_serializer",
    "get_default_msgpack_serializer",
    "get_pydantic_type_adapter",
    "normalize_fallback_value",
    "resolve_uuid_utils_type",
    "schema",
    "schema_components",
    "to_json_builtins",
)

_MSGPACK_MODULE = "vertebra.utils.serializers._msgpack"
_PYDANTIC_MODULE = "vertebra.utils.serializers.pydantic"
_SCHEMA_MODULE = "vertebra.utils.serializers._schema"
_TYPING_MODULE = "vertebra.typing"
_ZERO_COPY_MODULE = "vertebra.utils.serializers._zero_copy"
__getattr__, __dir__ = lazy_exports(
    __name__,
    __all__,
    {
        "BaseStruct": (_TYPING_MODULE, "BaseStruct"),
        "CamelizedBaseStruct": (_TYPING_MODULE, "CamelizedBaseStruct"),
        "FrozenBaseStruct": (_TYPING_MODULE, "FrozenBaseStruct"),
        "FrozenCamelizedStruct": (_TYPING_MODULE, "FrozenCamelizedStruct"),
        "GRPC_LPM_HEADER_LEN": (_ZERO_COPY_MODULE, "GRPC_LPM_HEADER_LEN"),
        "MsgPackSerializer": (_MSGPACK_MODULE, "MsgPackSerializer"),
        "TypeAdapterKind": (_ZERO_COPY_MODULE, "TypeAdapterKind"),
        "TypeCodecPlan": (_ZERO_COPY_MODULE, "TypeCodecPlan"),
        "TypeCodecRegistry": (_ZERO_COPY_MODULE, "TypeCodecRegistry"),
        "decode_grpc_frame": (_ZERO_COPY_MODULE, "decode_grpc_frame"),
        "decode_grpc_frames": (_ZERO_COPY_MODULE, "decode_grpc_frames"),
        "decode_msgpack": (_MSGPACK_MODULE, "decode_msgpack"),
        "encode_grpc_frame_bytes": (_ZERO_COPY_MODULE, "encode_grpc_frame_bytes"),
        "encode_grpc_frame_into": (_ZERO_COPY_MODULE, "encode_grpc_frame_into"),
        "encode_json_into_arena": (_ZERO_COPY_MODULE, "encode_json_into_arena"),
        "encode_msgpack_bytes": (_MSGPACK_MODULE, "encode_msgpack_bytes"),
        "encode_msgpack_bytes_with_encoders": (_MSGPACK_MODULE, "encode_msgpack_bytes_with_encoders"),
        "encode_msgpack_into": (_MSGPACK_MODULE, "encode_msgpack_into"),
        "encode_msgpack_into_arena": (_ZERO_COPY_MODULE, "encode_msgpack_into_arena"),
        "get_default_msgpack_serializer": (_MSGPACK_MODULE, "get_default_msgpack_serializer"),
        "get_pydantic_type_adapter": (_PYDANTIC_MODULE, "get_pydantic_type_adapter"),
        "normalize_fallback_value": (_SCHEMA_MODULE, "normalize_fallback_value"),
        "resolve_uuid_utils_type": (_SCHEMA_MODULE, "resolve_uuid_utils_type"),
        "schema": (_SCHEMA_MODULE, "schema"),
        "schema_components": (_SCHEMA_MODULE, "schema_components"),
    },
)
