# Passkeys, OAuth, and App Associations

Use `PasskeyPlugin`, `OAuthPlugin`, and `AppAssociationsPlugin` from
`vertebra.framework.auth` to register WebAuthn ceremonies, OAuth 2.1 / OIDC
authorization-code flows, and Apple / Android well-known association manifests
on `Vertebra(plugins=[...])`. All three plugins publish typed dependencies for
route handlers. `OAuthPlugin` closes its HTTP client on `Vertebra.shutdown()`.
`PasskeyPlugin` leaves the passkey store open, so close a store that holds
connections after the applications that share it have shut down.
Your application owns account linking, recovery, role assignment, and the
session cookie or token it issues.

Install the optional extras needed for WebAuthn and OIDC signature verification:

=== "uv"

    ```bash
    uv add "vertebra-core[passkeys,iap]"
    ```

=== "pip"

    ```bash
    pip install "vertebra-core[passkeys,iap]"
    ```

=== "pdm"

    ```bash
    pdm add "vertebra-core[passkeys,iap]"
    ```

=== "poetry"

    ```bash
    poetry add "vertebra-core[passkeys,iap]"
    ```

## Passkey registration and sign-in

Configure `PasskeyPlugin` with a relying-party domain and exact origins, then
inject `TypeDependency[PasskeyService]` into ceremony routes. A related HTTPS
origin can serve the browser ceremony. Android native credentials use
`android:apk-key-hash:` followed by the unpadded base64url encoding of the app
signing certificate's 32-byte SHA-256 fingerprint. Apple uses the associated
relying-party domain.

```python
import os

import msgspec

from vertebra import FromHeader, JSONBody, TypeDependency, Vertebra, post
from vertebra.framework.auth import (
    PasskeyAssertion,
    PasskeyAuthenticationStart,
    PasskeyConfig,
    PasskeyMemoryStore,
    PasskeyPlugin,
    PasskeyRegistrationCredential,
    PasskeyRegistrationStart,
    PasskeyService,
)
from vertebra.framework.security import (
    JWTAuthGuard,
    Principal,
    SecurityPlugin,
    requires_role,
)


class FinishRegistration(msgspec.Struct, rename="camel"):
    challenge_id: str
    credential: PasskeyRegistrationCredential


class FinishLogin(msgspec.Struct, rename="camel"):
    challenge_id: str
    credential: PasskeyAssertion


@post("/auth/passkeys/register/begin", guards=[requires_role("member")])
async def begin_register(
    principal: TypeDependency[Principal],
    passkeys: TypeDependency[PasskeyService],
    session_id: FromHeader[str],
) -> PasskeyRegistrationStart:
    return await passkeys.begin_registration(
        principal,
        "https://login.example.com",
        binding=session_id,
        user_name=principal.subject,
    )


@post("/auth/passkeys/register/finish", guards=[requires_role("member")])
async def finish_register(
    principal: TypeDependency[Principal],
    passkeys: TypeDependency[PasskeyService],
    session_id: FromHeader[str],
    body: JSONBody[FinishRegistration],
) -> dict[str, str]:
    record = await passkeys.finish_registration(
        body.challenge_id,
        body.credential,
        principal,
        binding=session_id,
    )
    return {"subject": record.subject, "deviceType": record.device_type}


@post("/auth/passkeys/login/begin")
async def begin_login(
    passkeys: TypeDependency[PasskeyService],
    login_tx: FromHeader[str],
) -> PasskeyAuthenticationStart:
    return await passkeys.begin_authentication(
        "https://login.example.com",
        binding=login_tx,
    )


@post("/auth/passkeys/login/finish")
async def finish_login(
    passkeys: TypeDependency[PasskeyService],
    login_tx: FromHeader[str],
    body: JSONBody[FinishLogin],
) -> dict[str, str]:
    verified = await passkeys.finish_authentication(
        body.challenge_id,
        body.credential,
        binding=login_tx,
    )
    return {"subject": verified.subject}


app = Vertebra(
    route_handlers=[begin_register, finish_register, begin_login, finish_login],
    plugins=[
        SecurityPlugin(
            jwt_auth=JWTAuthGuard(os.environ["APP_JWT_SECRET"]),
        ),
        PasskeyPlugin(
            PasskeyConfig(
                rp_id="login.example.com",
                rp_name="Inventory",
                origins=("https://login.example.com",),
            ),
            PasskeyMemoryStore(),
        ),
    ],
)
```

- Require an authenticated principal before calling
  `begin_registration(principal, origin, binding=..., user_name=...)`. Use the
  authenticated session as the binding. The handler returns the
  `PasskeyRegistrationStart`, which serializes as `challengeId` and
  `publicKey`. Decode the result of
  `navigator.credentials.create({publicKey: PublicKeyCredential.parseCreationOptionsFromJSON(options)})`
  as `PasskeyRegistrationCredential`. The browser posts it back together with
  the `challengeId`, and the handler passes both to `finish_registration` with
  the same trusted principal and binding.
- For sign-in, use an application-issued login transaction as the binding for
  `begin_authentication` and `finish_authentication`. The browser calls
  `navigator.credentials.get({publicKey: PublicKeyCredential.parseRequestOptionsFromJSON(options)})`
  and posts the credential's `toJSON()` result with the `challengeId`. Decode
  the credential as `PasskeyAssertion`. Issue the session for the verified
  principal returned by the service.
- Publish generic failures on the application routes. Set browser session
  cookies with `Secure`, `HttpOnly`, and a `SameSite` setting appropriate to the
  application. Use the same tenant context throughout each ceremony.

The service requires user verification and a discoverable credential. It
consumes each challenge once and validates the authenticator's counter. It
accepts zero counters for authenticators that do not maintain them. The
configured relying party, origin, transaction, and account all participate
in verification.

`PasskeyMemoryStore` serves tests and a single process. An application can
implement `PasskeyStore` on shared storage. Persist the random user handle
with a unique account key and reserve each relying-party credential ID once.
Use one SQL conditional delete returning the grant or an atomic key-value
operation to consume a matching, unexpired challenge. Persist changes to the
credential counter with a compare-and-set on its stored revision. A separate
read and delete leaves a replay window across workers.

## OAuth and OpenID Connect

Configure `OAuthPlugin` with your `OAuthProvider` definitions and session
issuer, then inject `TypeDependency[OAuthClient]` into login and callback
routes. Outbound discovery and token requests use the native HTTP client, and
`OAuthPlugin(..., http_client=...)` accepts any `AsyncHttpRequester`. Register
the allowed callback addresses with both the provider and `OAuthProvider`.
Google and custom OIDC use issuer discovery and JWKS. GitHub and Discord read
the authenticated provider profile. The Apple native profile uses the
provider's confidential HTTPS `form_post` callback.

```python
import os

from vertebra import FromHeader, TypeDependency, Vertebra, get
from vertebra._vertebra import Request
from vertebra.framework.auth import (
    MemoryOAuthTransactionStore,
    OAuthCallback,
    OAuthClient,
    OAuthContext,
    OAuthIdentity,
    OAuthPlugin,
    OAuthProvider,
)


def load_google_secret() -> str:
    return os.environ["GOOGLE_OAUTH_CLIENT_SECRET"]


async def issue_application_session(
    identity: OAuthIdentity,
    context: OAuthContext,
) -> dict[str, str]:
    return {
        "issuer": identity.issuer,
        "subject": identity.subject,
        "binding": context.binding,
    }


@get("/oauth/google/start")
async def start_google_oauth(
    oauth: TypeDependency[OAuthClient],
    login_tx: FromHeader[str],
) -> dict[str, str]:
    started = await oauth.begin(
        "google",
        OAuthContext(binding=login_tx),
        redirect_uri="https://login.example.com/oauth/google/callback",
    )
    return {"authorization_url": started.authorization_url}


@get("/oauth/google/callback")
async def finish_google_oauth(
    request: Request,
    oauth: TypeDependency[OAuthClient],
    login_tx: FromHeader[str],
) -> dict[str, str | None]:
    callback_url = (
        f"https://login.example.com{request.path}?{request.raw_query.decode()}"
    )
    completion = await oauth.complete(
        "google",
        OAuthCallback.parse(callback_url),
        OAuthContext(binding=login_tx),
    )
    return {"session": str(completion.session)}


app = Vertebra(
    route_handlers=[start_google_oauth, finish_google_oauth],
    plugins=[
        OAuthPlugin(
            {
                "google": OAuthProvider.google(
                    "registered-client-id",
                    ("https://login.example.com/oauth/google/callback",),
                    client_secret=load_google_secret,
                ),
            },
            issue_session=issue_application_session,
            store=MemoryOAuthTransactionStore(),
        ),
    ],
)
```

The session issuer receives the verified `OAuthIdentity` and the trusted
`OAuthContext`. Resolve accounts by `(identity.issuer, identity.subject)`,
assign local permissions, and issue the application's own cookie or token.
`OAuthPlugin` registers `oauth.aclose` on `Vertebra.shutdown()` automatically.

Call `oauth.begin("google", context, redirect_uri=...)` and redirect to its
authorization URL. Bind `context` to a trusted initiation transaction such as
a login session. Parse the actual registered callback address with
`OAuthCallback.parse(url)` and call `oauth.complete("google", callback, context)`.
Pass the raw form body to `OAuthCallback.parse(url, form=...)` when using Apple's
`form_post`. A browser app sets its session cookie from `completion.session`.

For a native app, launch authorization in the system browser. Use
`ASWebAuthenticationSession` on Apple platforms and prefer a registered HTTPS
app link. Configure an approved reverse-domain scheme or loopback callback
when the provider and application deployment require it. Pass an
`OAuthNativeRequest` with the registered app callback and a base64url SHA-256
challenge computed from the app's PKCE verifier. The provider callback
redirects to `completion.handoff_redirect` with an opaque one-use code. Send
that code, verifier, and original app redirect to your HTTPS exchange and
call `oauth.exchange_handoff` with the same trusted native login context.
Keep refresh credentials in application-managed native secret storage.

Use one shared `OAuthTransactionStore` per deployment. Verify the transaction
purpose, provider, and trusted context atomically when consuming authorization
state or a handoff. The in-memory implementation supports a single process.
Use a distinct browser callback for providers that cannot send an issuer
identifier in the authorization response.

## Publish native associations

Register `AppAssociationsPlugin` on the HTTPS app that serves the relying-party
domain. On native `Vertebra` apps, the plugin registers both sync routes and
Rust ingress discovery documents with ETags for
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

When OpenTelemetry is installed, the OAuth and passkey counters record
bounded ceremony and outcome labels. Callback bodies, tokens, and account
identity stay out of those measurements.

[WebAuthn Level 3](https://www.w3.org/TR/webauthn-3/) ·
[OAuth for Native Apps](https://www.rfc-editor.org/rfc/rfc8252) ·
[Apple associated domains](https://developer.apple.com/documentation/xcode/supporting-associated-domains) ·
[Android Credential Manager prerequisites](https://developer.android.com/identity/credential-manager/prerequisites)
