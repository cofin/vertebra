"""Litestar v2/v3 compatible parameter, body, and dependency markers for route codegen."""

from vertebra.framework.di import (
    Dependency,
    NamedDependency,
    TypeDependency,
)
from vertebra.framework.params import (
    Body,
    BodyMarker,
    FromBody,
    FromCookie,
    FromHeader,
    FromPath,
    FromQuery,
    JSONBody,
    LocationMarker,
    MsgPackBody,
    MultipartBody,
    Parameter,
    ParameterLocation,
    ParameterMarker,
    SkipValidation,
    SkipValidationMarker,
    URLEncodedBody,
)

__all__ = (
    "Body",
    "BodyMarker",
    "Dependency",
    "FromBody",
    "FromCookie",
    "FromHeader",
    "FromPath",
    "FromQuery",
    "JSONBody",
    "LocationMarker",
    "MsgPackBody",
    "MultipartBody",
    "NamedDependency",
    "Parameter",
    "ParameterLocation",
    "ParameterMarker",
    "SkipValidation",
    "SkipValidationMarker",
    "TypeDependency",
    "URLEncodedBody",
)
