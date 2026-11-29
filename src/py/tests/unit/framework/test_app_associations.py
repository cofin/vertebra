"""Verify opt-in native app association documents through registered App routes."""

import pytest

from vertebra._vertebra import Request
from vertebra.framework import App
from vertebra.framework.auth import (
    AndroidAppAssociation,
    AppAssociations,
    AppleAppAssociation,
    mount_app_associations,
)
from vertebra.server._dispatch import compile_handler_spec
from vertebra.utils.serializers import decode_json

APPLE_PATH = "/.well-known/apple-app-site-association"
ANDROID_PATH = "/.well-known/assetlinks.json"


@pytest.mark.anyio
async def test_native_app_associations_publish_exact_paths_and_documents() -> None:
    """Return well-known documents with JSON media type and no redirect."""
    app = App()
    assert not {APPLE_PATH, ANDROID_PATH}.intersection(info.path for info in app.handler_index.values())
    mount_app_associations(
        app,
        AppAssociations(
            apple=(
                AppleAppAssociation(
                    team_id="AB12CDE345", bundle_id="com.example.mobile", link_paths=("/signin/callback/*",)
                ),
            ),
            android=(
                AndroidAppAssociation(
                    package_name="com.example.mobile",
                    sha256_cert_fingerprints=("ab" * 32,),
                    handle_all_urls=True,
                ),
            ),
        ),
    )
    documents = {}
    for entry in app.handler_index.values():
        request = Request.from_parts("GET", entry.path, b"", handler_id=entry.handler_id)
        result = await compile_handler_spec(app._handlers[entry.handler_id]).invoker(request)
        status, headers, body = result
        assert status == 200 and isinstance(body, bytes)
        assert dict(headers)["Content-Type"] == "application/json"
        assert "Location" not in dict(headers)
        documents[entry.path] = decode_json(body)

    assert documents[APPLE_PATH]["webcredentials"] == {"apps": ["AB12CDE345.com.example.mobile"]}
    assert documents[APPLE_PATH]["applinks"]["details"] == [
        {"appIDs": ["AB12CDE345.com.example.mobile"], "components": [{"/": "/signin/callback/*"}]},
    ]
    assert documents[ANDROID_PATH] == [
        {
            "relation": ["delegate_permission/common.handle_all_urls", "delegate_permission/common.get_login_creds"],
            "target": {
                "namespace": "android_app",
                "package_name": "com.example.mobile",
                "sha256_cert_fingerprints": [":".join(["AB"] * 32)],
            },
        },
    ]


def test_native_apps_validate_config_and_keep_existing_route_on_conflict() -> None:
    """Reject malformed identifiers and accidental replacement of a discovery route."""
    with pytest.raises(ValueError, match="Apple Team ID"):
        AppleAppAssociation(team_id="wrong", bundle_id="com.example.mobile")
    with pytest.raises(ValueError, match="SHA-256"):
        AndroidAppAssociation(package_name="com.example.mobile", sha256_cert_fingerprints=("bad",))

    app = App()

    @app.get(APPLE_PATH)
    async def existing() -> str:
        return "Existing app association"

    with pytest.raises(ValueError, match="already registered"):
        mount_app_associations(
            app,
            AppAssociations(apple=(AppleAppAssociation(team_id="AB12CDE345", bundle_id="com.example.mobile"),)),
        )
    assert len(app.handler_index) == 1
