# Identity, Local Accounts, Passkeys & OAuth

Vertebra ships first-party authentication building blocks in
`vertebra.framework.security` and `vertebra.framework.auth`: bound
server-side auth sessions (`SessionAuthMechanism`), local password accounts
(`LocalAuthService`), RFC 6238 TOTP MFA (`MFAService`/`MFALoginService`),
scoped API keys (`APIKeyService`), WebAuthn passkeys (`PasskeyPlugin`),
OAuth 2.1 / OIDC ceremonies (`OAuthPlugin`) with encrypted provider token
vaults (`OAuthAccountService`), single-use WebSocket connect tokens
(`WebSocketConnectTokenService`), and Apple / Android well-known association
manifests (`AppAssociationsPlugin`). `OAuthPlugin` closes its HTTP client on
`Vertebra.shutdown()`. `PasskeyPlugin` leaves the passkey store open, so close
a store that holds connections after the applications that share it have shut
down. See [DI, Security & OpenAPI](framework-features.md) for layered `auth=`
policies, DI-in-Guards, CSRF, security headers, and rate limiting.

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

## First-Party Auth Sessions

Pair `SessionPlugin` (with HKDF-SHA256 signing and `fallback_secrets` key
rotation on `ServerSideSessionConfig`) with `SessionAuthMechanism` and
`SessionBindingConfig` to issue server-side authenticated sessions backed by
`MemorySessionStore`, `KVSessionStore`, or `SQLSpecSessionStore`. Each
session is bound to an independent proof-of-possession cookie
(`__Host-vtb-session-binding` by default) and validated against a
`SecurityEpochStore` so password resets or account revocations immediately
invalidate stale sessions.

```python
import os

from vertebra import ServerSideSessionConfig, SessionPlugin, Vertebra
from vertebra.framework.security import (
    MemorySecurityEpochStore,
    MemorySessionStore,
    SecurityConfig,
    SecurityPlugin,
    SessionAuthMechanism,
    SessionBindingConfig,
)
from vertebra.framework.stores import MemoryStore, StoresPlugin

binding = SessionBindingConfig(
    pepper=os.environ.get("SESSION_PEPPER", "0" * 32).encode(),
)
session_auth = SessionAuthMechanism(
    MemorySessionStore(),
    binding=binding,
    epoch_store=MemorySecurityEpochStore(),
)

app = Vertebra(
    plugins=[
        StoresPlugin({"sessions": MemoryStore()}),
        SessionPlugin(
            ServerSideSessionConfig(
                secret=os.environ.get("SESSION_SECRET", "current-secret"),
                fallback_secrets=(
                    os.environ.get("SESSION_SECRET_PREV", "previous-secret"),
                ),
                use_hkdf=True,
                store="sessions",
            )
        ),
        SecurityPlugin(
            SecurityConfig(
                mechanisms=(session_auth,),
                require_default=True,
            ),
        ),
    ],
)
```

Call `await session_auth.establish(request, account_id=..., response=...)`
after verifying credentials to mint the session record and binding cookie, and
`await session_auth.logout(request, response=...)` to revoke the session and
clear cookies.

## Refresh Tokens for Browser and Native Clients

`TokenPairService` pairs short-lived access JWTs from
`LocalAccessTokenIssuer` with single-use rotating refresh tokens from
`RefreshTokenService`. Pass it to `SecurityPlugin(token_pairs=...)` to register
`TokenPairService`, `RefreshTokenService`, and `RefreshTokenStore` for
dependency injection, and add `token_routes=TokenRouteConfig()` to serve
`POST /auth/refresh` and `POST /auth/logout`. Your login handler verifies
credentials, calls `issue_pair`, and hands the pair to
`deliver(pair, TokenDelivery.COOKIE | TokenDelivery.BEARER, request=...)`.
Cookie delivery sets both HttpOnly cookies and returns a
`CookieTokenResponse` holding only lifetimes, so page scripts never see a
token. Bearer delivery returns the full `TokenPair` for native clients.

```python
import os

from vertebra import Vertebra, post
from vertebra._vertebra import Request
from vertebra.framework import NotAuthorizedException
from vertebra.framework.auth.local import LocalAccessTokenIssuer
from vertebra.framework.security import (
    CookieTokenResponse,
    CsrfConfig,
    JWTAuthGuard,
    KeyRing,
    MemoryAccessTokenRevocationStore,
    MemoryRefreshTokenStore,
    MemorySecurityEpochStore,
    Principal,
    RefreshTokenService,
    SecurityConfig,
    SecurityPlugin,
    TokenCookieConfig,
    TokenDelivery,
    TokenPair,
    TokenPairService,
    TokenRouteConfig,
    public,
)

signing_key = os.environ.get("JWT_SIGNING_KEY", "dev-only-jwt-signing-key-32-bytes").encode()
issuer = "https://auth.example.com"
audience = "example-api"
epoch_store = MemorySecurityEpochStore()
revocation_store = MemoryAccessTokenRevocationStore()
token_cookies = TokenCookieConfig()

token_pairs = TokenPairService(
    LocalAccessTokenIssuer(KeyRing(signing_key), issuer=issuer, audience=audience),
    RefreshTokenService(MemoryRefreshTokenStore(), epoch_store=epoch_store),
    cookie_config=token_cookies,
    revocation_store=revocation_store,
)


@post("/auth/login", auth=public())
async def login(request: Request) -> TokenPair | CookieTokenResponse:
    principal = Principal(subject="user-123")
    pair = await token_pairs.issue_pair(principal)
    if not isinstance(pair, TokenPair):
        raise NotAuthorizedException("Sign-in failed")
    native = request.headers.get("x-client") == "native"
    delivery = TokenDelivery.BEARER if native else TokenDelivery.COOKIE
    return token_pairs.deliver(pair, delivery, request=request)


app = Vertebra(
    route_handlers=[login],
    plugins=[
        SecurityPlugin(
            SecurityConfig(
                csrf=CsrfConfig(secret=os.environ.get("CSRF_SECRET", "dev-only-csrf-secret")),
                token_cookies=token_cookies,
                revocation_store=revocation_store,
                epoch_store=epoch_store,
            ),
            jwt_auth=JWTAuthGuard(signing_key, issuer=issuer, audience=audience),
            token_pairs=token_pairs,
            token_routes=TokenRouteConfig(),
        )
    ],
)
```

`SecurityPlugin` checks the wiring at construction:

- `token_pairs.cookie_config` must equal `SecurityConfig.token_cookies`. With
  `token_routes`, this holds in both directions, so setting `token_cookies`
  without a service `cookie_config` is also an error.
- With `token_routes` and `token_cookies`, `CsrfConfig` is required. The
  refresh cookie path (`refresh_path`, else `path`) must path-match both
  endpoint paths, and the access cookie `path` must path-match the logout
  path, so the browser sends both cookies to logout.
- The service's revocation and epoch stores must be the stores the JWT
  verifiers read (`SecurityConfig.revocation_store`, else the verifier's own
  `revocation`, and `SecurityConfig.epoch_store`).

An application `POST` or `ANY` route at `refresh_path` or `logout_path`
raises `ImproperConfigurationError`, whether it is registered during or after
app construction.

Both endpoints are `public()` and use the `csrf_exempt_cookieless` route
option: a request carrying any security cookie needs a valid CSRF header, and
a native client posting only a JSON body needs none. The refresh endpoint reads
the token from a JSON `{"refresh_token": ...}` body first, then from the
refresh cookie, and answers in cookie mode when the request carries the refresh
cookie. A failure clears the token cookies only when the failing token came
from the refresh cookie, so a bad body token never wipes a valid cookie:

| Result | Status | Body | Notes |
| --- | --- | --- | --- |
| Rotated, Bearer delivery | 200 | `TokenPair` | `Cache-Control: no-store`, `Pragma: no-cache` |
| Rotated, cookie delivery | 200 | `CookieTokenResponse` | Same headers, plus rotated HttpOnly cookies |
| Malformed JSON or no token | 400 | `TokenErrorResponse(error="invalid_request")` | Cookies kept |
| `invalid` | 401 | `error="invalid_grant"`, `outcome="invalid"` | Cookies kept |
| `expired`, `replay_detected`, `revoked`, `epoch_mismatch` | 401 | `error="invalid_grant"` with the outcome | Cookies cleared when the token came from the cookie |
| Access-token issuance failed after rotation | 401 or 503 | `invalid_grant` or `temporarily_unavailable` | Family revoked; cookies cleared when the token came from the cookie |
| `rate_limited` | 429 | `error="rate_limited"` | `Retry-After` when known |
| `unavailable` | 503 | `error="temporarily_unavailable"` | `Retry-After` when known; cookies kept |

Every response carries `Cache-Control: no-store`. The logout endpoint reads
the Bearer header or access cookie, accepts a missing, expired, or forged
access token without an error and revokes the `jti` only of a token that
verifies. It revokes only the presented refresh token's family, clears token
cookies the request carried, and returns `204`. Other devices keep their
sessions. A store failure returns `503` and leaves cookies
in place so the client can retry. Outside the built-in endpoints,
`TokenPairService.end_session(refresh_token=..., principal=...)` performs the
same single-session logout.

Refresh tokens are single-use, so each client must refresh one request at a
time. When two tabs or two concurrent requests present the same refresh token,
the second one counts as a replay: the endpoint revokes the whole family,
bumps the subject's security epoch, and signs the user out on every device.
Route refreshes through one shared in-flight request (for example a single
promise shared across tabs with a `BroadcastChannel` or Web Lock) and retry
the original API call with the new access token.

A native client refreshes with a JSON body and no cookies:

```bash
curl -X POST https://api.example.com/auth/refresh \
  -H "content-type: application/json" \
  -d '{"refresh_token": "<refresh token>"}'
```

## Local Accounts, TOTP MFA & API Keys

Build first-party password accounts, email verification and recovery flows,
TOTP multi-factor authentication, and machine API keys without external
identity providers:

- **Local accounts & hashers**: `LocalAuthService` (and `LocalAuthPlugin`)
  coordinates registration, login, password changes, reauthentication, and
  logout. Use `ScryptPasswordHasher` (pure stdlib) or `Argon2PasswordHasher`
  (requires `argon2-cffi`), both with constant-work dummy verification and
  transparent parameter upgrades.
- **Purpose tokens**: `PurposeTokenCodec` generates and verifies
  purpose-scoped, single-use digests for verification, password reset, and
  invitations, emitting `NotificationCommand` records for your mail or queue
  transport.
- **RFC 6238 TOTP MFA**: `MFAService` encrypts TOTP secrets through a
  `SecretProtector` (`AESGCMSecretProtector`), generates provisioning URIs and
  peppered recovery codes, and pairs with `MFALoginService` to enforce second
  factors during login.
- **API keys**: `APIKeyService` mints reveal-once prefixed keys (`vtb_...`),
  verifies digest-only credentials, supports rotation and buffered usage
  recording, and integrates into `SecurityConfig(mechanisms=...)` via
  `create_api_key_mechanism`.

```python
import os

from vertebra import Vertebra
from vertebra.framework.auth import (
    APIKeyConfig,
    APIKeyService,
    Argon2PasswordHasher,
    LocalAuthConfig,
    LocalAuthPlugin,
    LocalAuthService,
    MemoryAccountStore,
    MemoryAPIKeyStore,
    MemoryMFALoginChallengeStore,
    MemoryMFAStore,
    MFALoginService,
    MFAService,
    PurposeTokenCodec,
    ScryptPasswordHasher,
    create_api_key_mechanism,
)
from vertebra.framework.security import (
    AESGCMSecretProtector,
    SecretProtectorKey,
    SecurityConfig,
    SecurityPlugin,
)

account_store = MemoryAccountStore()
key_bytes = os.environ.get("VAULT_KEY", "k" * 32).encode()[:32]
protector = AESGCMSecretProtector(
    SecretProtectorKey(key_version="v1", key=key_bytes),
)
token_codec = PurposeTokenCodec(
    pepper=os.environ.get("TOKEN_PEPPER", "p" * 32).encode(),
)
hasher: ScryptPasswordHasher | Argon2PasswordHasher = ScryptPasswordHasher()

local_auth = LocalAuthService(
    LocalAuthConfig(issuer="https://login.example.com"),
    accounts=account_store,
    credentials=account_store,
    hasher=hasher,
)
mfa = MFAService(MemoryMFAStore(), protector)
mfa_login = MFALoginService(
    MemoryMFALoginChallengeStore(),
    mfa,
    pepper=os.environ.get("MFA_PEPPER", "m" * 32).encode(),
)
api_keys = APIKeyService(
    APIKeyConfig(
        store=MemoryAPIKeyStore(),
        pepper=os.environ.get("API_KEY_PEPPER", "a" * 32).encode(),
    ),
)

app = Vertebra(
    plugins=[
        LocalAuthPlugin(local_auth),
        SecurityPlugin(
            SecurityConfig(
                mechanisms=(create_api_key_mechanism(api_keys),),
            ),
        ),
    ],
)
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
    MemoryPasskeyStore,
    PasskeyAssertion,
    PasskeyAuthenticationStart,
    PasskeyConfig,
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
            MemoryPasskeyStore(),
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

`MemoryPasskeyStore` serves tests and a single process. An application can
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

### OAuth Account Linking & Encrypted Token Vault

Use `OAuthAccountService` with an `AESGCMSecretProtector` (supporting key
rotation via `retained_keys`) to link external provider identities to local
accounts, prevent cross-account hijacking (`AccountLinkError`), block unlinking
a user's final login method, and retain encrypted OAuth access/refresh tokens
with single-flight refresh and provider revocation.

```python
import os

from vertebra.framework.auth import (
    MemoryOAuthAccountStore,
    OAuthAccountService,
)
from vertebra.framework.security import (
    AESGCMSecretProtector,
    SecretProtectorKey,
)

active_key = os.environ.get("OAUTH_VAULT_KEY", "v" * 32).encode()[:32]
protector = AESGCMSecretProtector(
    SecretProtectorKey(key_version="v1", key=active_key),
)
oauth_accounts = OAuthAccountService(
    MemoryOAuthAccountStore(),
    protector=protector,
)
```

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

When OpenTelemetry is installed, the OAuth and passkey counters record
bounded ceremony and outcome labels. Callback bodies, tokens, and account
identity stay out of those measurements.

[WebAuthn Level 3](https://www.w3.org/TR/webauthn-3/) ·
[OAuth for Native Apps](https://www.rfc-editor.org/rfc/rfc8252) ·
[Apple associated domains](https://developer.apple.com/documentation/xcode/supporting-associated-domains) ·
[Android Credential Manager prerequisites](https://developer.android.com/identity/credential-manager/prerequisites)
