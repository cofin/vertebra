"""Unified Litestar v3 parameter, layer parameter, and body markers with startup msgspec.Struct validation."""

from typing import TYPE_CHECKING

from vertebra.framework.params._declaration import ParamDeclaration, extract_param_declaration
from vertebra.framework.params._layers import (
    LayerParameters,
    apply_layer_parameters,
    coerce_layer_parameters,
    merge_parameter_kwargs,
)
from vertebra.framework.params._markers import (
    Body,
    BodyKwarg,
    CookieParameter,
    FromCookie,
    FromHeader,
    FromPath,
    FromQuery,
    HeaderParameter,
    JSONBody,
    KwargDefinition,
    MsgPackBody,
    MultipartBody,
    ParamConflictError,
    ParameterKwarg,
    ParameterLocation,
    ParamKey,
    ParamValidationError,
    PathParameter,
    QueryParameter,
    RawBody,
    RequestBody,
    SkipValidation,
    URLEncodedBody,
)
from vertebra.framework.params._request import RequestParams, compile_request_params
from vertebra.utils.module_loader import lazy_exports

if TYPE_CHECKING:
    from vertebra.framework.params._multipart import UploadFile

__all__ = (
    "Body",
    "BodyKwarg",
    "CookieParameter",
    "FromCookie",
    "FromHeader",
    "FromPath",
    "FromQuery",
    "HeaderParameter",
    "JSONBody",
    "KwargDefinition",
    "LayerParameters",
    "MsgPackBody",
    "MultipartBody",
    "ParamConflictError",
    "ParamDeclaration",
    "ParamKey",
    "ParamValidationError",
    "ParameterKwarg",
    "ParameterLocation",
    "PathParameter",
    "QueryParameter",
    "RawBody",
    "RequestBody",
    "RequestParams",
    "SkipValidation",
    "URLEncodedBody",
    "UploadFile",
    "apply_layer_parameters",
    "coerce_layer_parameters",
    "compile_request_params",
    "extract_param_declaration",
    "merge_parameter_kwargs",
)

_LAZY_EXPORTS: dict[str, tuple[str, str]] = {
    "UploadFile": ("vertebra.framework.params._multipart", "UploadFile"),
}

__getattr__, __dir__ = lazy_exports(__name__, __all__, _LAZY_EXPORTS)
