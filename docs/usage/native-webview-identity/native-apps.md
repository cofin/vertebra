# WebSocket Tokens & Native App Associations

Two pieces that native WebView and mobile clients need: origin checks and single-use tokens for WebSocket connections, and the well-known files that link an app to your domain.

## WebSocket Connect Tokens & Native Origins

For browser and native WebView real-time connections, share exact origins in
`WebViewOriginPolicy` — including custom native schemes via
`allowed_native_origins` (for example `myapp://localhost`) alongside `tauri`,
`capacitor`, and HTTPS `browser_origins`.

Issue short-lived, single-use connect tokens (`wsct.<id>.<secret>`) over an
authenticated HTTP route using `WebSocketConnectTokenService` or
`WebSocketConnectTokenIssuer`, then consume and validate the token, `Origin`,
`security_epoch`, and revocation state during the WebSocket handshake:

```python
from datetime import timedelta

from vertebra.framework.realtime_auth import WebViewOriginPolicy
from vertebra.framework.security import (
    MemoryWebSocketConnectTokenStore,
    WebSocketConnectTokenIssuer,
    WebSocketConnectTokenService,
    WebSocketSecurityConfig,
)

origin_policy = WebViewOriginPolicy(
    browser_origins=("https://app.example.com",),
    allowed_native_origins=("myapp://localhost",),
    tauri=True,
)
ws_store = MemoryWebSocketConnectTokenStore()
ws_config = WebSocketSecurityConfig(
    allowed_origins=origin_policy.browser_origins,
    allowed_native_origins=origin_policy.allowed_native_origins,
    connect_token_store=ws_store,
    connect_token_ttl=timedelta(seconds=30),
)
ws_tokens = WebSocketConnectTokenService(ws_config, store=ws_store)
ws_issuer = WebSocketConnectTokenIssuer(ws_config, store=ws_store)
```

## Publish native associations

Register `AppAssociationsPlugin` on the HTTPS app that serves the relying-party
domain. On native `Vertebra` apps, the plugin registers both sync routes and
ingress discovery documents with ETags for
`/.well-known/apple-app-site-association` and `/.well-known/assetlinks.json`.

```python
from vertebra import Vertebra
from vertebra.framework.auth import (
    AndroidAppAssociation,
    AppAssociations,
    AppAssociationsPlugin,
    AppleAppAssociation,
)

app = Vertebra(
    plugins=[
        AppAssociationsPlugin(
            AppAssociations(
                apple=(
                    AppleAppAssociation(
                        team_id="ABCDE12345",
                        bundle_id="com.example.inventory",
                        link_paths=("/oauth/*",),
                    ),
                ),
                android=(
                    AndroidAppAssociation(
                        package_name="com.example.inventory",
                        sha256_cert_fingerprints=("AA:" * 31 + "BB",),
                        handle_all_urls=True,
                    ),
                ),
            )
        ),
    ],
)
```

Add the `webcredentials:login.example.com` Associated Domains entitlement to the
Apple app. Configure `AndroidAppAssociation` with the package name and the
deployed signing certificate fingerprint. Its default relation shares
credentials. Enable `handle_all_urls` for verified Android links or configure
`link_paths` for Apple universal links when the native OAuth redirect uses them.
The association handlers serve the exact well-known paths over HTTPS with
`application/json`.
