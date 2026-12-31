"""MCP deployment readiness validator for OAuth metadata, schemas, annotations, and UI links."""

import math
from collections.abc import Mapping, Sequence
from typing import TYPE_CHECKING, Any, Final, Literal
from urllib.parse import unquote, urlsplit

import msgspec

from vertebra.agent.core.schema import (
    ToolSpec,
    extract_a2ui_resource_uris,
    extract_ui_resource_uris,
    validate_tool_descriptions,
)
from vertebra.agent.mcp.auth import OpaqueTokenVerifier
from vertebra.agent.mcp.models import UI_MIME_TYPE
from vertebra.agent.mcp.service import MCPCore
from vertebra.utils.validation import contains_control_or_whitespace, validate_https_url

if TYPE_CHECKING:
    from vertebra.agent.mcp.routes import MCPBindingsConfig
    from vertebra.agent.mcp.server import MCPServer

__all__ = (
    "A2UI_MCP_EXTENSION",
    "A2UI_MIME_TYPE",
    "JSON_SCHEMA_2020_12_DIALECTS",
    "MCPValidationFinding",
    "MCPValidationReport",
    "MCPValidationSeverity",
    "validate_mcp_readiness",
)

type MCPValidationSeverity = Literal["error", "warning", "info"]

A2UI_MCP_EXTENSION: Final[str] = "org.a2ui/ui"
A2UI_MIME_TYPE: Final[str] = "application/a2ui+json"
JSON_SCHEMA_2020_12_DIALECTS: Final[frozenset[str]] = frozenset(
    {
        "https://json-schema.org/draft/2020-12/schema",
        "https://json-schema.org/draft/2020-12/schema#",
    }
)
_JSON_SCHEMA_TYPES: Final[frozenset[str]] = frozenset(
    {"object", "array", "string", "integer", "number", "boolean", "null"}
)
_UI_VISIBILITY_VALUES: Final[frozenset[str]] = frozenset({"model", "app"})
_NUMERIC_BOUND_KEYS: Final[tuple[str, ...]] = (
    "minimum",
    "maximum",
    "exclusiveMinimum",
    "exclusiveMaximum",
    "multipleOf",
)
_LENGTH_BOUND_KEYS: Final[tuple[str, ...]] = (
    "minLength",
    "maxLength",
    "minItems",
    "maxItems",
    "minProperties",
    "maxProperties",
)
_COMBINATOR_KEYS: Final[tuple[str, ...]] = ("anyOf", "oneOf", "allOf")


class MCPValidationFinding(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Single structured finding emitted by ``validate_mcp_readiness``."""

    code: str
    """Machine-readable finding identifier (for example ``oauth.invalid_resource``)."""
    severity: MCPValidationSeverity
    """Finding severity level (``"error"``, ``"warning"``, or ``"info"``)."""
    message: str
    """Human-readable explanation of the validation issue."""
    subject: str = ""
    """Optional component identifier such as tool name, resource URI, or config field."""
    hint: str | None = None
    """Optional remediation guidance."""

    def to_dict(self) -> dict[str, Any]:
        """Serialize this finding to a plain JSON-compatible dictionary."""
        payload: dict[str, Any] = {
            "code": self.code,
            "severity": self.severity,
            "message": self.message,
            "subject": self.subject,
        }
        if self.hint is not None:
            payload["hint"] = self.hint
        return payload


class MCPValidationReport(msgspec.Struct, frozen=True, kw_only=True):
    """Structured readiness report returned by ``validate_mcp_readiness``."""

    findings: tuple[MCPValidationFinding, ...] = ()
    """All findings collected across server identity, OAuth, schemas, annotations, and UI links."""
    server_name: str = ""
    """Configured MCP server name inspected during validation."""
    server_version: str = ""
    """Configured MCP server version inspected during validation."""

    @property
    def ok(self) -> bool:
        """Return True when the report contains zero error-severity findings."""
        return not any(finding.severity == "error" for finding in self.findings)

    @property
    def errors(self) -> tuple[MCPValidationFinding, ...]:
        """Return all error-severity findings in deterministic order."""
        return tuple(finding for finding in self.findings if finding.severity == "error")

    @property
    def warnings(self) -> tuple[MCPValidationFinding, ...]:
        """Return all warning-severity findings in deterministic order."""
        return tuple(finding for finding in self.findings if finding.severity == "warning")

    @property
    def infos(self) -> tuple[MCPValidationFinding, ...]:
        """Return all info-severity findings in deterministic order."""
        return tuple(finding for finding in self.findings if finding.severity == "info")

    def to_dict(self) -> dict[str, Any]:
        """Serialize this readiness report to a JSON-compatible dictionary."""
        return {
            "ok": self.ok,
            "server_name": self.server_name,
            "server_version": self.server_version,
            "error_count": len(self.errors),
            "warning_count": len(self.warnings),
            "findings": [finding.to_dict() for finding in self.findings],
        }


def validate_mcp_readiness(
    service: "MCPCore | MCPServer",
    *,
    bindings: "MCPBindingsConfig | None" = None,
) -> MCPValidationReport:
    """Audit an ``MCPCore`` or ``MCPServer`` for deployment readiness.

    Validates server identity metadata, RFC 9728 OAuth protected-resource metadata and
    HTTPS endpoint alignment, JSON Schema 2020-12 structural validity on tool schemas,
    tool description length bounds, behavioral annotations completeness, and ``ui://`` /
    ``a2ui://`` resource link integrity.

    Args:
        service: Active ``MCPCore`` engine or standalone ``MCPServer`` facade.
        bindings: Optional ``MCPBindingsConfig`` carrying OAuth authorization and server card
            bindings. When omitted on an ``MCPServer``, uses ``service.bindings``.

    Returns:
        An immutable ``MCPValidationReport`` aggregating all findings.
    """
    core, resolved_bindings = _unwrap_service_and_bindings(service, bindings)
    findings: list[MCPValidationFinding] = []
    specs = core.registry.list_specs(exposure="mcp")
    tool_names = {spec.name for spec in specs}

    _validate_server_identity(core, resolved_bindings, findings)
    _validate_oauth_metadata(core, resolved_bindings, tool_names, findings)
    _validate_tools_and_schemas(specs, findings)
    _validate_ui_and_a2ui_links(core, specs, findings)

    return MCPValidationReport(
        findings=tuple(findings),
        server_name=core.config.server_name,
        server_version=core.config.server_version,
    )


def _unwrap_service_and_bindings(
    service: "MCPCore | MCPServer",
    bindings: "MCPBindingsConfig | None",
) -> "tuple[MCPCore, MCPBindingsConfig | None]":
    if isinstance(service, MCPCore):
        return service, bindings
    resolved_bindings = bindings if bindings is not None else service.bindings
    return service.core, resolved_bindings


def _normalize_mime_type(value: str) -> str:
    return ";".join(part.strip().lower() for part in value.split(";") if part.strip())


def _validate_server_identity(
    core: MCPCore,
    bindings: "MCPBindingsConfig | None",
    findings: list[MCPValidationFinding],
) -> None:
    name = core.config.server_name
    version = core.config.server_version
    if not name.strip() or contains_control_or_whitespace(name):
        findings.append(
            MCPValidationFinding(
                code="server.invalid_name",
                severity="error",
                subject="serverInfo.name",
                message=f"Server name {name!r} must be a non-empty string without whitespace or control characters.",
                hint="Set MCPConfig(server_name=...) to a stable identifier for your service.",
            )
        )
    elif name == "vertebra-mcp":
        findings.append(
            MCPValidationFinding(
                code="server.default_name",
                severity="info",
                subject="serverInfo.name",
                message="Server is using the default server_name 'vertebra-mcp'.",
                hint="Set a domain-specific MCPConfig(server_name=...) before production deployment.",
            )
        )

    if not version.strip() or contains_control_or_whitespace(version):
        findings.append(
            MCPValidationFinding(
                code="server.invalid_version",
                severity="error",
                subject="serverInfo.version",
                message=f"Server version {version!r} must be a non-empty string without whitespace or control characters.",
                hint="Set MCPConfig(server_version=...) to a semantic version string.",
            )
        )

    if bindings is not None and bindings.server_card is not None:
        card = bindings.server_card
        if (card.name, card.version) != (name, version):
            findings.append(
                MCPValidationFinding(
                    code="server.card_identity_mismatch",
                    severity="error",
                    subject="server_card",
                    message=(
                        f"MCPServerCard identity ({card.name!r}, {card.version!r}) does not match "
                        f"serverInfo ({name!r}, {version!r})."
                    ),
                    hint="Align MCPServerCard.name and version with MCPConfig.server_name and server_version.",
                )
            )


def _validate_oauth_metadata(
    core: MCPCore,
    bindings: "MCPBindingsConfig | None",
    tool_names: set[str],
    findings: list[MCPValidationFinding],
) -> None:
    if bindings is None:
        return

    policy = bindings.authorization
    if policy is None:
        if bindings.resource_metadata_url is not None:
            _check_https_url(
                bindings.resource_metadata_url,
                code="oauth.invalid_resource_metadata_url",
                subject="bindings.resource_metadata_url",
                findings=findings,
            )
            findings.append(
                MCPValidationFinding(
                    code="oauth.metadata_url_without_policy",
                    severity="warning",
                    subject="bindings.resource_metadata_url",
                    message="resource_metadata_url is configured without an MCPAuthPolicy authorization binding.",
                    hint="Attach MCPBindingsConfig(authorization=MCPAuthPolicy(...)) to enforce OAuth verification.",
                )
            )
        if bindings.tool_scopes:
            _check_unknown_tool_scopes(bindings.tool_scopes, tool_names, findings)
        return

    resource = getattr(policy, "resource", "")
    resource_valid = _check_https_url(
        resource,
        code="oauth.invalid_resource",
        subject="authorization.resource",
        findings=findings,
    )
    resource_meta_url = getattr(policy, "resource_metadata_url", "")
    meta_url_valid = _check_https_url(
        resource_meta_url,
        code="oauth.invalid_resource_metadata_url",
        subject="authorization.resource_metadata_url",
        findings=findings,
    )

    if resource_valid and meta_url_valid and urlsplit(resource_meta_url).netloc != urlsplit(resource).netloc:
        findings.append(
            MCPValidationFinding(
                code="oauth.resource_metadata_origin_mismatch",
                severity="error",
                subject="authorization.resource_metadata_url",
                message=(
                    f"RFC 9728 resource_metadata_url {resource_meta_url!r} does not share origin with "
                    f"resource {resource!r}."
                ),
            )
        )

    metadata = getattr(policy, "metadata", None)
    if metadata is not None:
        for attr in ("issuer", "token_endpoint", "jwks_uri", "authorization_endpoint", "registration_endpoint"):
            endpoint = getattr(metadata, attr, None)
            if endpoint is not None:
                _check_https_url(
                    endpoint,
                    code="oauth.non_https_endpoint",
                    subject=f"authorization.metadata.{attr}",
                    findings=findings,
                )

    verifier = getattr(policy, "verifier", None)
    if isinstance(verifier, OpaqueTokenVerifier):
        _check_https_url(
            verifier.endpoint,
            code="oauth.non_https_endpoint",
            subject="authorization.verifier.endpoint",
            findings=findings,
        )
        if verifier.audiences is None:
            findings.append(
                MCPValidationFinding(
                    code="oauth.tokeninfo_missing_audience",
                    severity="warning",
                    subject="authorization.verifier.audiences",
                    message="Opaque token verifier does not declare an explicit audience restriction.",
                    hint="Pass audience=... to TokenInfoVerifier to reject tokens minted for other clients.",
                )
            )
        metadata_issuer = getattr(metadata, "issuer", None) if metadata is not None else None
        if verifier.issuer is not None and metadata_issuer and verifier.issuer != metadata_issuer:
            findings.append(
                MCPValidationFinding(
                    code="oauth.verifier_issuer_mismatch",
                    severity="error",
                    subject="authorization.verifier.issuer",
                    message=(
                        f"Opaque token verifier issuer {verifier.issuer!r} does not match "
                        f"metadata issuer {metadata_issuer!r}."
                    ),
                )
            )

    docs_getter = getattr(policy, "metadata_documents", None)
    docs = docs_getter() if callable(docs_getter) else {}
    rfc9728_doc = _find_rfc9728_document(docs)
    if rfc9728_doc is None:
        findings.append(
            MCPValidationFinding(
                code="oauth.missing_rfc9728_metadata",
                severity="error",
                subject="authorization.metadata_documents",
                message="Authorization policy does not publish an RFC 9728 protected-resource metadata document.",
            )
        )
    else:
        doc_resource = rfc9728_doc.get("resource")
        if doc_resource != resource:
            findings.append(
                MCPValidationFinding(
                    code="oauth.resource_mismatch",
                    severity="error",
                    subject="rfc9728.resource",
                    message=(
                        f"RFC 9728 protected-resource identifier {doc_resource!r} does not match "
                        f"configured authorization.resource {resource!r}."
                    ),
                )
            )
        auth_servers = rfc9728_doc.get("authorization_servers")
        if not isinstance(auth_servers, Sequence) or isinstance(auth_servers, (str, bytes)) or not auth_servers:
            findings.append(
                MCPValidationFinding(
                    code="oauth.invalid_authorization_server",
                    severity="error",
                    subject="rfc9728.authorization_servers",
                    message="RFC 9728 metadata must declare a non-empty list of HTTPS authorization_servers.",
                )
            )
        else:
            for idx, server_url in enumerate(auth_servers):
                _check_https_url(
                    server_url,
                    code="oauth.invalid_authorization_server",
                    subject=f"rfc9728.authorization_servers[{idx}]",
                    findings=findings,
                )
        bearer_methods = rfc9728_doc.get("bearer_methods_supported")
        if (
            isinstance(bearer_methods, Sequence)
            and not isinstance(bearer_methods, (str, bytes))
            and "header" not in bearer_methods
        ):
            findings.append(
                MCPValidationFinding(
                    code="oauth.bearer_method_header",
                    severity="warning",
                    subject="rfc9728.bearer_methods_supported",
                    message="RFC 9728 bearer_methods_supported does not advertise 'header'.",
                )
            )

    if resource_valid:
        resource_path = urlsplit(resource).path.rstrip("/") or "/"
        mcp_path = ("/" + core.config.path.strip("/")).rstrip("/") or "/"
        if resource_path != "/" and not resource_path.endswith(mcp_path):
            findings.append(
                MCPValidationFinding(
                    code="oauth.resource_path_mismatch",
                    severity="warning",
                    subject="authorization.resource",
                    message=(
                        f"Protected resource path {resource_path!r} does not end with configured "
                        f"MCP mount path {mcp_path!r}."
                    ),
                    hint="Align authorization.resource URL path with MCPConfig.path.",
                )
            )

    if bindings.resource_metadata_url is not None:
        override_valid = _check_https_url(
            bindings.resource_metadata_url,
            code="oauth.invalid_resource_metadata_url",
            subject="bindings.resource_metadata_url",
            findings=findings,
        )
        if override_valid and resource_valid:
            if urlsplit(bindings.resource_metadata_url).netloc != urlsplit(resource).netloc:
                findings.append(
                    MCPValidationFinding(
                        code="oauth.resource_metadata_origin_mismatch",
                        severity="error",
                        subject="bindings.resource_metadata_url",
                        message=(
                            f"MCPBindingsConfig.resource_metadata_url {bindings.resource_metadata_url!r} does not "
                            f"match authorization.resource origin {resource!r}."
                        ),
                    )
                )
            elif meta_url_valid and bindings.resource_metadata_url != resource_meta_url:
                findings.append(
                    MCPValidationFinding(
                        code="oauth.resource_metadata_path_mismatch",
                        severity="warning",
                        subject="bindings.resource_metadata_url",
                        message=(
                            f"MCPBindingsConfig.resource_metadata_url {bindings.resource_metadata_url!r} differs "
                            f"from policy metadata URL {resource_meta_url!r}."
                        ),
                    )
                )

    if bindings.server_card is not None and resource_valid:
        card_url = bindings.server_card.public_url
        if urlsplit(card_url).netloc != urlsplit(resource).netloc:
            findings.append(
                MCPValidationFinding(
                    code="oauth.server_card_resource_mismatch",
                    severity="error",
                    subject="server_card.public_url",
                    message=(
                        f"MCPServerCard public_url {card_url!r} origin does not align with "
                        f"OAuth resource identifier {resource!r}."
                    ),
                )
            )

    policy_tool_scopes = getattr(policy, "tool_scopes", None)
    if isinstance(policy_tool_scopes, Mapping):
        _check_unknown_tool_scopes(policy_tool_scopes, tool_names, findings)
    if bindings.tool_scopes:
        _check_unknown_tool_scopes(bindings.tool_scopes, tool_names, findings)


def _check_https_url(
    url: object,
    *,
    code: str,
    subject: str,
    findings: list[MCPValidationFinding],
) -> bool:
    try:
        validate_https_url(url, label=subject)
    except ValueError as exc:
        findings.append(
            MCPValidationFinding(
                code=code,
                severity="error",
                subject=subject,
                message=str(exc),
                hint="Use an absolute canonical https:// URL without credentials, query strings, or fragments.",
            )
        )
        return False
    return True


def _find_rfc9728_document(docs: Any) -> Mapping[str, Any] | None:
    if not isinstance(docs, Mapping):
        return None
    for path, document in docs.items():
        if isinstance(document, Mapping) and (
            "oauth-protected-resource" in str(path) or ("resource" in document and "authorization_servers" in document)
        ):
            return document
    return None


def _check_unknown_tool_scopes(
    tool_scopes: Mapping[str, Sequence[str]],
    tool_names: set[str],
    findings: list[MCPValidationFinding],
) -> None:
    findings.extend(
        MCPValidationFinding(
            code="oauth.unknown_tool_scope",
            severity="warning",
            subject=scoped_tool,
            message=f"Per-tool OAuth scopes configured for unregistered tool {scoped_tool!r}.",
        )
        for scoped_tool in sorted(tool_scopes)
        if scoped_tool not in tool_names
    )


def _validate_tools_and_schemas(
    specs: Sequence[ToolSpec],
    findings: list[MCPValidationFinding],
) -> None:
    findings.extend(
        MCPValidationFinding(
            code="tool.description_bounds",
            severity="error",
            subject=_extract_violation_subject(violation),
            message=violation,
            hint="Shorten tool or property descriptions to fit within MCP description bounds.",
        )
        for violation in validate_tool_descriptions(specs)
    )

    for spec in specs:
        if not spec.name.strip():
            findings.append(
                MCPValidationFinding(
                    code="tool.missing_name",
                    severity="error",
                    subject="(unnamed)",
                    message="Tool has an empty name.",
                )
            )
        if not spec.description.strip():
            findings.append(
                MCPValidationFinding(
                    code="tool.missing_description",
                    severity="warning",
                    subject=spec.name,
                    message=f"Tool {spec.name!r} has an empty description.",
                    hint="Provide a concise docstring or description explaining when models should call this tool.",
                )
            )

        _validate_json_schema_2020_12(
            spec.input_schema,
            root=spec.input_schema,
            subject=spec.name,
            pointer="inputSchema",
            require_root_object=True,
            findings=findings,
            visited_ids=set(),
        )
        if spec.output_schema is not None:
            _validate_json_schema_2020_12(
                spec.output_schema,
                root=spec.output_schema,
                subject=spec.name,
                pointer="outputSchema",
                require_root_object=False,
                findings=findings,
                visited_ids=set(),
            )

        _validate_tool_annotations(spec, findings)


def _extract_violation_subject(violation: str) -> str:
    prefix = "Tool '"
    if violation.startswith(prefix):
        end = violation.find("'", len(prefix))
        if end != -1:
            return violation[len(prefix) : end]
    return ""


def _validate_tool_annotations(spec: ToolSpec, findings: list[MCPValidationFinding]) -> None:
    ann = spec.annotations
    if ann.read_only is True and ann.destructive is True:
        findings.append(
            MCPValidationFinding(
                code="tool.contradictory_annotations",
                severity="error",
                subject=spec.name,
                message=f"Tool {spec.name!r} sets both readOnlyHint=True and destructiveHint=True.",
                hint="A read-only tool cannot be destructive; set destructive=False or read_only=False.",
            )
        )
    if ann.read_only is True and spec.requires_confirmation:
        findings.append(
            MCPValidationFinding(
                code="tool.readonly_requires_confirmation",
                severity="warning",
                subject=spec.name,
                message=f"Tool {spec.name!r} is marked readOnlyHint=True but also requires_confirmation=True.",
            )
        )
    if ann.read_only is None and ann.destructive is None and ann.idempotent is None and ann.open_world is None:
        findings.append(
            MCPValidationFinding(
                code="tool.missing_annotations",
                severity="warning",
                subject=spec.name,
                message=(
                    f"Tool {spec.name!r} does not declare MCP behavioral annotations "
                    "(readOnlyHint, destructiveHint, idempotentHint, openWorldHint)."
                ),
                hint="Attach ToolAnnotations(read_only=..., destructive=..., idempotent=..., open_world=...).",
            )
        )
        return

    if ann.read_only is None:
        findings.append(
            MCPValidationFinding(
                code="tool.incomplete_annotations",
                severity="warning",
                subject=spec.name,
                message=f"Tool {spec.name!r} sets partial annotations without declaring readOnlyHint.",
            )
        )
    elif ann.read_only is False and ann.destructive is None:
        findings.append(
            MCPValidationFinding(
                code="tool.incomplete_annotations",
                severity="warning",
                subject=spec.name,
                message=f"Mutating tool {spec.name!r} (readOnlyHint=False) should explicitly declare destructiveHint.",
            )
        )


def _validate_schema_header_keywords(
    node: Mapping[str, Any],
    *,
    root: Any,
    subject: str,
    pointer: str,
    require_root_object: bool,
    findings: list[MCPValidationFinding],
) -> None:
    if "$schema" in node:
        dialect = node["$schema"]
        if not isinstance(dialect, str) or not dialect.strip():
            findings.append(
                MCPValidationFinding(
                    code="schema.invalid_dialect",
                    severity="error",
                    subject=subject,
                    message=f"Tool {subject!r} {pointer}.$schema must be a non-empty string.",
                )
            )
        elif dialect not in JSON_SCHEMA_2020_12_DIALECTS:
            findings.append(
                MCPValidationFinding(
                    code="schema.non_2020_12_dialect",
                    severity="error",
                    subject=subject,
                    message=(
                        f"Tool {subject!r} {pointer} declares unsupported $schema dialect {dialect!r}; "
                        "expected JSON Schema 2020-12."
                    ),
                )
            )

    if "definitions" in node and "$defs" not in node:
        findings.append(
            MCPValidationFinding(
                code="schema.legacy_definitions",
                severity="warning",
                subject=subject,
                message=f"Tool {subject!r} {pointer} uses draft-07 'definitions' instead of JSON Schema 2020-12 '$defs'.",
            )
        )

    schema_type = node.get("type")
    if require_root_object and schema_type != "object":
        findings.append(
            MCPValidationFinding(
                code="schema.root_not_object",
                severity="error",
                subject=subject,
                message=(
                    f"Tool {subject!r} {pointer} root must declare type='object' for MCP compatibility "
                    f"(found {schema_type!r})."
                ),
            )
        )

    if schema_type is not None:
        if isinstance(schema_type, str):
            if schema_type not in _JSON_SCHEMA_TYPES:
                findings.append(
                    MCPValidationFinding(
                        code="schema.invalid_type_keyword",
                        severity="error",
                        subject=subject,
                        message=f"Tool {subject!r} {pointer}.type has unknown JSON Schema type {schema_type!r}.",
                    )
                )
        elif isinstance(schema_type, list) and schema_type:
            if any(not isinstance(item, str) or item not in _JSON_SCHEMA_TYPES for item in schema_type):
                findings.append(
                    MCPValidationFinding(
                        code="schema.invalid_type_keyword",
                        severity="error",
                        subject=subject,
                        message=f"Tool {subject!r} {pointer}.type list contains invalid JSON Schema type values.",
                    )
                )
        else:
            findings.append(
                MCPValidationFinding(
                    code="schema.invalid_type_keyword",
                    severity="error",
                    subject=subject,
                    message=f"Tool {subject!r} {pointer}.type must be a valid JSON Schema type string or non-empty list.",
                )
            )

    if "$ref" in node:
        ref_val = node["$ref"]
        if not isinstance(ref_val, str) or not ref_val.strip():
            findings.append(
                MCPValidationFinding(
                    code="schema.unresolved_ref",
                    severity="error",
                    subject=subject,
                    message=f"Tool {subject!r} {pointer}.$ref must be a non-empty string.",
                )
            )
        elif ref_val.startswith("#") and not _resolve_internal_ref(root, ref_val):
            findings.append(
                MCPValidationFinding(
                    code="schema.unresolved_ref",
                    severity="error",
                    subject=subject,
                    message=f"Tool {subject!r} {pointer} references missing internal target {ref_val!r}.",
                )
            )

    if "enum" in node:
        enum_val = node["enum"]
        if not isinstance(enum_val, list) or not enum_val:
            findings.append(
                MCPValidationFinding(
                    code="schema.invalid_enum",
                    severity="error",
                    subject=subject,
                    message=f"Tool {subject!r} {pointer}.enum must be a non-empty list.",
                )
            )


def _validate_schema_subnodes(
    node: Mapping[str, Any],
    *,
    root: Any,
    subject: str,
    pointer: str,
    findings: list[MCPValidationFinding],
    visited_ids: set[int],
) -> None:
    properties = node.get("properties")
    if "properties" in node:
        if not isinstance(properties, Mapping):
            findings.append(
                MCPValidationFinding(
                    code="schema.invalid_properties",
                    severity="error",
                    subject=subject,
                    message=f"Tool {subject!r} {pointer}.properties must be an object mapping.",
                )
            )
        else:
            for prop_name, prop_schema in properties.items():
                _validate_json_schema_2020_12(
                    prop_schema,
                    root=root,
                    subject=subject,
                    pointer=f"{pointer}.properties.{prop_name}",
                    require_root_object=False,
                    findings=findings,
                    visited_ids=visited_ids,
                )

    if "required" in node:
        req = node["required"]
        if (
            not isinstance(req, list)
            or any(not isinstance(item, str) or not item for item in req)
            or len(set(req)) != len(req)
        ):
            findings.append(
                MCPValidationFinding(
                    code="schema.invalid_required",
                    severity="error",
                    subject=subject,
                    message=f"Tool {subject!r} {pointer}.required must be a list of unique non-empty strings.",
                )
            )
        elif isinstance(properties, Mapping):
            missing_props = [item for item in req if item not in properties]
            if missing_props:
                severity: MCPValidationSeverity = "error" if node.get("additionalProperties") is False else "warning"
                findings.append(
                    MCPValidationFinding(
                        code="schema.required_property_undeclared",
                        severity=severity,
                        subject=subject,
                        message=(
                            f"Tool {subject!r} {pointer}.required references undeclared properties: "
                            f"{', '.join(missing_props)}."
                        ),
                    )
                )

    if "additionalProperties" in node:
        addl = node["additionalProperties"]
        if not isinstance(addl, (bool, Mapping)):
            findings.append(
                MCPValidationFinding(
                    code="schema.invalid_additional_properties",
                    severity="error",
                    subject=subject,
                    message=f"Tool {subject!r} {pointer}.additionalProperties must be a boolean or schema object.",
                )
            )
        elif isinstance(addl, Mapping):
            _validate_json_schema_2020_12(
                addl,
                root=root,
                subject=subject,
                pointer=f"{pointer}.additionalProperties",
                require_root_object=False,
                findings=findings,
                visited_ids=visited_ids,
            )

    if "items" in node:
        items_val = node["items"]
        if isinstance(items_val, list):
            findings.append(
                MCPValidationFinding(
                    code="schema.draft07_tuple_items",
                    severity="error",
                    subject=subject,
                    message=(
                        f"Tool {subject!r} {pointer}.items uses a draft-07 schema list; "
                        "use JSON Schema 2020-12 'prefixItems' for tuple validation."
                    ),
                )
            )
        else:
            _validate_json_schema_2020_12(
                items_val,
                root=root,
                subject=subject,
                pointer=f"{pointer}.items",
                require_root_object=False,
                findings=findings,
                visited_ids=visited_ids,
            )

    if "prefixItems" in node:
        prefix_val = node["prefixItems"]
        if not isinstance(prefix_val, list) or not prefix_val:
            findings.append(
                MCPValidationFinding(
                    code="schema.invalid_prefix_items",
                    severity="error",
                    subject=subject,
                    message=f"Tool {subject!r} {pointer}.prefixItems must be a non-empty list of schemas.",
                )
            )
        else:
            for idx, item_schema in enumerate(prefix_val):
                _validate_json_schema_2020_12(
                    item_schema,
                    root=root,
                    subject=subject,
                    pointer=f"{pointer}.prefixItems[{idx}]",
                    require_root_object=False,
                    findings=findings,
                    visited_ids=visited_ids,
                )

    for comb_key in _COMBINATOR_KEYS:
        if comb_key in node:
            branches = node[comb_key]
            if not isinstance(branches, list) or not branches:
                findings.append(
                    MCPValidationFinding(
                        code="schema.invalid_combinator",
                        severity="error",
                        subject=subject,
                        message=f"Tool {subject!r} {pointer}.{comb_key} must be a non-empty list of schemas.",
                    )
                )
            else:
                for idx, branch in enumerate(branches):
                    _validate_json_schema_2020_12(
                        branch,
                        root=root,
                        subject=subject,
                        pointer=f"{pointer}.{comb_key}[{idx}]",
                        require_root_object=False,
                        findings=findings,
                        visited_ids=visited_ids,
                    )

    for defs_key in ("$defs", "definitions"):
        defs_map = node.get(defs_key)
        if isinstance(defs_map, Mapping):
            for def_name, def_schema in defs_map.items():
                _validate_json_schema_2020_12(
                    def_schema,
                    root=root,
                    subject=subject,
                    pointer=f"{pointer}.{defs_key}.{def_name}",
                    require_root_object=False,
                    findings=findings,
                    visited_ids=visited_ids,
                )


def _validate_json_schema_2020_12(
    node: Any,
    *,
    root: Any,
    subject: str,
    pointer: str,
    require_root_object: bool,
    findings: list[MCPValidationFinding],
    visited_ids: set[int],
) -> None:
    if isinstance(node, bool):
        if require_root_object:
            findings.append(
                MCPValidationFinding(
                    code="schema.root_not_object",
                    severity="error",
                    subject=subject,
                    message=f"Tool {subject!r} {pointer} root must be a JSON Schema object with type='object'.",
                )
            )
        return

    if not isinstance(node, Mapping):
        findings.append(
            MCPValidationFinding(
                code="schema.invalid_type",
                severity="error",
                subject=subject,
                message=f"Tool {subject!r} {pointer} must be a JSON Schema mapping, got {type(node).__name__}.",
            )
        )
        return

    node_id = id(node)
    if node_id in visited_ids:
        return
    visited_ids.add(node_id)

    _validate_schema_header_keywords(
        node,
        root=root,
        subject=subject,
        pointer=pointer,
        require_root_object=require_root_object,
        findings=findings,
    )
    _validate_schema_bounds(node, subject=subject, pointer=pointer, findings=findings)
    _validate_schema_subnodes(
        node,
        root=root,
        subject=subject,
        pointer=pointer,
        findings=findings,
        visited_ids=visited_ids,
    )


def _validate_schema_bounds(
    node: Mapping[str, Any],
    *,
    subject: str,
    pointer: str,
    findings: list[MCPValidationFinding],
) -> None:
    for num_key in _NUMERIC_BOUND_KEYS:
        if num_key not in node:
            continue
        val = node[num_key]
        if (
            isinstance(val, bool)
            or not isinstance(val, (int, float))
            or (isinstance(val, float) and not math.isfinite(val))
        ):
            findings.append(
                MCPValidationFinding(
                    code="schema.invalid_numeric_bound",
                    severity="error",
                    subject=subject,
                    message=(
                        f"Tool {subject!r} {pointer}.{num_key} must be a finite number in JSON Schema 2020-12 "
                        f"(got {val!r})."
                    ),
                )
            )
        elif num_key == "multipleOf" and val <= 0:
            findings.append(
                MCPValidationFinding(
                    code="schema.invalid_numeric_bound",
                    severity="error",
                    subject=subject,
                    message=f"Tool {subject!r} {pointer}.multipleOf must be strictly positive.",
                )
            )

    if (
        "minimum" in node
        and "maximum" in node
        and not isinstance(node["minimum"], bool)
        and not isinstance(node["maximum"], bool)
        and isinstance(node["minimum"], (int, float))
        and isinstance(node["maximum"], (int, float))
        and (not isinstance(node["minimum"], float) or math.isfinite(node["minimum"]))
        and (not isinstance(node["maximum"], float) or math.isfinite(node["maximum"]))
        and node["minimum"] > node["maximum"]
    ):
        findings.append(
            MCPValidationFinding(
                code="schema.invalid_numeric_bound",
                severity="error",
                subject=subject,
                message=f"Tool {subject!r} {pointer} has minimum > maximum.",
            )
        )

    for len_key in _LENGTH_BOUND_KEYS:
        if len_key not in node:
            continue
        val = node[len_key]
        if isinstance(val, bool) or not isinstance(val, int) or val < 0:
            findings.append(
                MCPValidationFinding(
                    code="schema.invalid_length_bound",
                    severity="error",
                    subject=subject,
                    message=f"Tool {subject!r} {pointer}.{len_key} must be a non-negative integer.",
                )
            )

    for low_key, high_key in (("minLength", "maxLength"), ("minItems", "maxItems"), ("minProperties", "maxProperties")):
        low_val = node.get(low_key)
        high_val = node.get(high_key)
        if (
            not isinstance(low_val, bool)
            and not isinstance(high_val, bool)
            and isinstance(low_val, int)
            and isinstance(high_val, int)
            and low_val > high_val
        ):
            findings.append(
                MCPValidationFinding(
                    code="schema.invalid_length_bound",
                    severity="error",
                    subject=subject,
                    message=f"Tool {subject!r} {pointer} has {low_key} > {high_key}.",
                )
            )


def _resolve_internal_ref(root: Any, ref: str) -> bool:
    if ref == "#":
        return True
    if not ref.startswith("#/"):
        return False
    current: Any = root
    for raw_segment in ref[2:].split("/"):
        segment = unquote(raw_segment).replace("~1", "/").replace("~0", "~")
        if isinstance(current, Mapping) and segment in current:
            current = current[segment]
        elif isinstance(current, list) and segment.isdigit() and int(segment) < len(current):
            current = current[int(segment)]
        else:
            return False
    return True


def _validate_ui_and_a2ui_links(
    core: MCPCore,
    specs: Sequence[ToolSpec],
    findings: list[MCPValidationFinding],
) -> None:
    registry = core.registry
    raw_allowed = core.config.ui_mime_types
    allowed_ui_mimes = (
        {_normalize_mime_type(UI_MIME_TYPE)}
        if raw_allowed is None
        else {_normalize_mime_type(mime) for mime in raw_allowed if mime.strip()}
    )

    for res in registry.list_resources():
        if res.uri.startswith("ui://"):
            if _normalize_mime_type(res.mimeType) not in allowed_ui_mimes:
                findings.append(
                    MCPValidationFinding(
                        code="ui.invalid_mime_type",
                        severity="error",
                        subject=res.uri,
                        message=(
                            f"UI resource {res.uri!r} has disallowed mimeType {res.mimeType!r}; "
                            f"expected one of {sorted(allowed_ui_mimes) or ['(disabled)']}."
                        ),
                    )
                )
        elif res.uri.startswith("a2ui://") and _normalize_mime_type(res.mimeType) != A2UI_MIME_TYPE:
            findings.append(
                MCPValidationFinding(
                    code="a2ui.invalid_mime_type",
                    severity="error",
                    subject=res.uri,
                    message=(f"A2UI resource {res.uri!r} has mimeType {res.mimeType!r}; expected {A2UI_MIME_TYPE!r}."),
                )
            )

    for tmpl in registry.list_resource_templates():
        if tmpl.uriTemplate.startswith("ui://"):
            if _normalize_mime_type(tmpl.mimeType) not in allowed_ui_mimes:
                findings.append(
                    MCPValidationFinding(
                        code="ui.invalid_mime_type",
                        severity="error",
                        subject=tmpl.uriTemplate,
                        message=(
                            f"UI resource template {tmpl.uriTemplate!r} has disallowed mimeType {tmpl.mimeType!r}; "
                            f"expected one of {sorted(allowed_ui_mimes) or ['(disabled)']}."
                        ),
                    )
                )
        elif tmpl.uriTemplate.startswith("a2ui://") and _normalize_mime_type(tmpl.mimeType) != A2UI_MIME_TYPE:
            findings.append(
                MCPValidationFinding(
                    code="a2ui.invalid_mime_type",
                    severity="error",
                    subject=tmpl.uriTemplate,
                    message=(
                        f"A2UI resource template {tmpl.uriTemplate!r} has mimeType {tmpl.mimeType!r}; "
                        f"expected {A2UI_MIME_TYPE!r}."
                    ),
                )
            )

    for spec in specs:
        meta = spec.meta
        if not isinstance(meta, Mapping):
            continue

        ui_section = meta.get("ui")
        if isinstance(ui_section, Mapping) and "visibility" in ui_section:
            vis = ui_section["visibility"]
            if (
                not isinstance(vis, Sequence)
                or isinstance(vis, (str, bytes))
                or not vis
                or any(not isinstance(item, str) or item not in _UI_VISIBILITY_VALUES for item in vis)
            ):
                findings.append(
                    MCPValidationFinding(
                        code="ui.invalid_visibility",
                        severity="error",
                        subject=spec.name,
                        message=f"Tool {spec.name!r} specifies invalid MCP Apps ui.visibility {vis!r}.",
                    )
                )

        for raw_uri in extract_ui_resource_uris(meta):
            if not isinstance(raw_uri, str) or not raw_uri.startswith("ui://") or raw_uri == "ui://":
                findings.append(
                    MCPValidationFinding(
                        code="ui.invalid_resource_uri",
                        severity="error",
                        subject=spec.name,
                        message=f"Tool {spec.name!r} specifies invalid UI resourceUri {raw_uri!r}; expected 'ui://...'.",
                    )
                )
                continue
            target = _lookup_resource_or_template(registry, raw_uri)
            if target is None:
                findings.append(
                    MCPValidationFinding(
                        code="ui.missing_resource",
                        severity="error",
                        subject=spec.name,
                        message=f"Tool {spec.name!r} references missing UI resource {raw_uri!r}.",
                        hint=f"Register a static resource or template matching {raw_uri!r}.",
                    )
                )
            elif _normalize_mime_type(target.mimeType) not in allowed_ui_mimes:
                findings.append(
                    MCPValidationFinding(
                        code="ui.invalid_mime_type",
                        severity="error",
                        subject=spec.name,
                        message=(
                            f"UI resource {raw_uri!r} referenced by tool {spec.name!r} has disallowed "
                            f"mimeType {target.mimeType!r}."
                        ),
                    )
                )

        try:
            a2ui_uris = extract_a2ui_resource_uris(meta)
        except ValueError as exc:
            findings.append(
                MCPValidationFinding(
                    code="a2ui.invalid_resource_uri",
                    severity="error",
                    subject=spec.name,
                    message=f"Tool {spec.name!r} specifies invalid A2UI resourceUri: {exc}",
                )
            )
            continue

        for raw_a2ui_uri in a2ui_uris:
            target = _lookup_resource_or_template(registry, raw_a2ui_uri)
            if target is None:
                findings.append(
                    MCPValidationFinding(
                        code="a2ui.missing_resource",
                        severity="error",
                        subject=spec.name,
                        message=f"Tool {spec.name!r} references missing A2UI resource {raw_a2ui_uri!r}.",
                        hint=f"Register an A2UI resource matching {raw_a2ui_uri!r} with mimeType {A2UI_MIME_TYPE!r}.",
                    )
                )
            elif _normalize_mime_type(target.mimeType) != A2UI_MIME_TYPE:
                findings.append(
                    MCPValidationFinding(
                        code="a2ui.invalid_mime_type",
                        severity="error",
                        subject=spec.name,
                        message=(
                            f"A2UI resource {raw_a2ui_uri!r} referenced by tool {spec.name!r} has "
                            f"mimeType {target.mimeType!r}; expected {A2UI_MIME_TYPE!r}."
                        ),
                    )
                )


def _lookup_resource_or_template(registry: Any, uri: str) -> Any | None:
    target = registry.get_resource(uri)
    if target is not None:
        return target
    matched = registry.match_resource_template(uri)
    return matched[0] if matched is not None else None
