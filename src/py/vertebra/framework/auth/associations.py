"""Apple associated domains and Android Digital Asset Links."""

from __future__ import annotations

import re
from collections.abc import Callable
from typing import TYPE_CHECKING, Any

import msgspec

from vertebra._vertebra import Request
from vertebra.framework._plugins import InitPlugin
from vertebra.framework.di import Provider
from vertebra.server._discovery import DiscoveryDocument
from vertebra.utils.serializers import encode_json_bytes

if TYPE_CHECKING:
    from vertebra.framework import Vertebra
    from vertebra.framework._config import AppConfig

__all__ = (
    "AndroidAppAssociation",
    "AppAssociations",
    "AppAssociationsPlugin",
    "AppleAppAssociation",
    "mount_app_associations",
)

_TEAM_ID = re.compile(r"[A-Z0-9]{10}")
_BUNDLE_ID = re.compile(r"[A-Za-z0-9-]+(?:\.[A-Za-z0-9-]+)+")
_ANDROID_PACKAGE = re.compile(r"[A-Za-z][A-Za-z0-9_]*(?:\.[A-Za-z][A-Za-z0-9_]*)+")
_ASSOCIATION_HEADERS = (("Cache-Control", "public, max-age=300"),)
_FINGERPRINT = re.compile(r"(?:[\dA-Fa-f]{2}:){31}[\dA-Fa-f]{2}|[\dA-Fa-f]{64}", re.ASCII)


class AppleAppAssociation(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """An Apple application allowed to share credentials with this domain."""

    team_id: str
    bundle_id: str
    link_paths: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        if not _TEAM_ID.fullmatch(self.team_id):
            raise ValueError("An Apple Team ID must contain ten uppercase letters or digits")
        if not _BUNDLE_ID.fullmatch(self.bundle_id):
            raise ValueError("Invalid Apple bundle identifier")
        if any(
            not path.startswith("/") or path.startswith("//") or any(ord(char) < 32 for char in path)
            for path in self.link_paths
        ):
            raise ValueError("Apple universal link patterns must be absolute paths")

    @property
    def app_id(self) -> str:
        """Return the application identifier used by Apple association documents."""
        return f"{self.team_id}.{self.bundle_id}"


class AndroidAppAssociation(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """A package and its trusted Android signing certificates."""

    package_name: str
    sha256_cert_fingerprints: tuple[str, ...]
    get_login_credentials: bool = True
    handle_all_urls: bool = False

    def __post_init__(self) -> None:
        if not _ANDROID_PACKAGE.fullmatch(self.package_name):
            raise ValueError("Invalid Android application package name")
        if not self.get_login_credentials and not self.handle_all_urls:
            raise ValueError("An Android association requires at least one relation")
        if not self.sha256_cert_fingerprints or not all(
            _FINGERPRINT.fullmatch(value) for value in self.sha256_cert_fingerprints
        ):
            raise ValueError("Android associations require SHA-256 certificate fingerprints")
        fingerprints = tuple(dict.fromkeys(_normalize_fingerprint(item) for item in self.sha256_cert_fingerprints))
        msgspec.structs.force_setattr(self, "sha256_cert_fingerprints", fingerprints)


class AppAssociations(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Declare the application associations this HTTPS origin publishes."""

    apple: tuple[AppleAppAssociation, ...] = ()
    android: tuple[AndroidAppAssociation, ...] = ()

    def __post_init__(self) -> None:
        if len({item.app_id for item in self.apple}) != len(self.apple):
            raise ValueError("An Apple application identifier may appear once per association document")
        if len({item.package_name for item in self.android}) != len(self.android):
            raise ValueError("An Android package may appear once per association document")

    def apple_document(self) -> dict[str, Any]:
        """Build the Apple site association document for the configured applications."""
        document: dict[str, Any] = {"webcredentials": {"apps": [item.app_id for item in self.apple]}}
        links = [
            {"appIDs": [item.app_id], "components": [{"/": path} for path in item.link_paths]}
            for item in self.apple
            if item.link_paths
        ]
        if links:
            document["applinks"] = {"details": links}
        return document

    def android_document(self) -> list[dict[str, Any]]:
        """Build Digital Asset Links statements with the configured app permissions."""
        result: list[dict[str, Any]] = []
        for item in self.android:
            relations = []
            if item.handle_all_urls:
                relations.append("delegate_permission/common.handle_all_urls")
            if item.get_login_credentials:
                relations.append("delegate_permission/common.get_login_creds")
            result.append(
                {
                    "relation": relations,
                    "target": {
                        "namespace": "android_app",
                        "package_name": item.package_name,
                        "sha256_cert_fingerprints": item.sha256_cert_fingerprints,
                    },
                }
            )
        return result


class AppAssociationsPlugin(InitPlugin):
    """Init plugin publishing Apple and Android well-known association documents on a Vertebra app."""

    __slots__ = ("_associations", "_state_key")

    def __init__(
        self,
        associations: AppAssociations,
        *,
        state_key: str = "app_associations",
    ) -> None:
        """Initialize the plugin with validated Apple and Android association declarations."""
        self._associations = associations
        self._state_key = state_key

    @property
    def associations(self) -> AppAssociations:
        """Return the configured AppAssociations manifest."""
        return self._associations

    def on_app_init(self, app_config: AppConfig) -> AppConfig:
        """Register AppAssociations in state and DI and schedule well-known document publication."""
        app_config.state[self._state_key] = self._associations
        app_config.dependencies.setdefault(
            AppAssociations,
            Provider.value(self._associations, key=AppAssociations, scope="app"),
        )
        app_config.dependencies.setdefault(
            self._state_key,
            Provider.value(self._associations, key=self._state_key, scope="app"),
        )
        app_config.on_app_ready.append(self._mount_on_app)
        return app_config

    def _mount_on_app(self, app: Vertebra) -> None:
        """Mount sync well-known GET routes and publish ETag-enabled discovery documents on app."""
        _publish_association_documents(app, self._associations)


def mount_app_associations(app: Vertebra, associations: AppAssociations) -> None:
    """Publish the configured well-known JSON documents on a Vertebra application.

    Each document is registered as a sync route and published on the app, so the ingress serves
    it with its ETag when it runs.

    Raises:
        ValueError: If a GET route already serves one of the association paths.
    """
    _validate_association_conflicts(app, _build_association_bodies(associations))
    app.register(AppAssociationsPlugin(associations))


def _build_association_bodies(associations: AppAssociations) -> dict[str, bytes]:
    bodies: dict[str, bytes] = {}
    if associations.apple:
        bodies["/.well-known/apple-app-site-association"] = encode_json_bytes(associations.apple_document())
    if associations.android:
        bodies["/.well-known/assetlinks.json"] = encode_json_bytes(associations.android_document())
    return bodies


def _validate_association_conflicts(app: Vertebra, bodies: dict[str, bytes]) -> None:
    for route in app.handler_index.values():
        if route.method in {"GET", "ANY"} and route.path in bodies:
            raise ValueError(f"Application association path already registered: {route.path}")


def _publish_association_documents(app: Vertebra, associations: AppAssociations) -> None:
    bodies = _build_association_bodies(associations)
    _validate_association_conflicts(app, bodies)
    for path, body in bodies.items():
        document = DiscoveryDocument(path=path, body=body, headers=_ASSOCIATION_HEADERS)
        app.get(path)(_document_handler(document))
        app.publish_discovery_document(document)


def _document_handler(document: DiscoveryDocument) -> Callable[[Request], tuple[int, dict[str, str], bytes]]:
    def serve(request: Request) -> tuple[int, dict[str, str], bytes]:
        return document.response(request.method, request.headers.get("if-none-match") or "")

    return serve


def _normalize_fingerprint(value: str) -> str:
    characters = value.upper().replace(":", "")
    return ":".join(characters[index : index + 2] for index in range(0, len(characters), 2))
