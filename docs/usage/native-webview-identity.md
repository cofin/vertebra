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
`Vertebra.shutdown()`. `PasskeyPlugin` waits for in-flight passkey signup saves
on `Vertebra.shutdown()` and leaves the passkey store open, so close a store
that holds connections after the applications that share it have shut down. See [DI, Security & OpenAPI](framework-features.md) for layered `auth=`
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

### Passwordless passkey signup

`begin_signup` and `finish_signup` create an account and its first passkey in
one ceremony, for a user who has no account yet.

```python
from typing import Protocol

import msgspec

from vertebra import FromHeader, JSONBody, TypeDependency, post
from vertebra.framework.auth import (
    PasskeyCredential,
    PasskeyRegistrationCredential,
    PasskeyRegistrationStart,
    PasskeyService,
)
from vertebra.framework.security import Principal


class Accounts(Protocol):
    async def save_pending_signup(self, signup_tx: str, *, user_name: str) -> None: ...

    async def pending_user_name(self, signup_tx: str) -> str: ...

    async def insert(self, *, user_name: str, user_handle: bytes) -> str: ...

    async def delete(self, account_id: str) -> None: ...


class BeginSignup(msgspec.Struct, rename="camel"):
    user_name: str
    display_name: str | None = None


class FinishSignup(msgspec.Struct, rename="camel"):
    challenge_id: str
    credential: PasskeyRegistrationCredential


@post("/auth/passkeys/signup/begin")
async def begin_signup(
    passkeys: TypeDependency[PasskeyService],
    accounts: TypeDependency[Accounts],
    signup_tx: FromHeader[str],
    body: JSONBody[BeginSignup],
) -> PasskeyRegistrationStart:
    await accounts.save_pending_signup(signup_tx, user_name=body.user_name)
    return await passkeys.begin_signup(
        "https://login.example.com",
        binding=signup_tx,
        user_name=body.user_name,
        display_name=body.display_name,
    )


@post("/auth/passkeys/signup/finish")
async def finish_signup(
    passkeys: TypeDependency[PasskeyService],
    accounts: TypeDependency[Accounts],
    signup_tx: FromHeader[str],
    body: JSONBody[FinishSignup],
) -> dict[str, str]:
    user_name = await accounts.pending_user_name(signup_tx)

    async def create_account(user_handle: bytes, credential: PasskeyCredential) -> Principal:
        account_id = await accounts.insert(user_name=user_name, user_handle=user_handle)
        return Principal(subject=account_id)

    async def discard_account(principal: Principal) -> None:
        await accounts.delete(principal.subject)

    result = await passkeys.finish_signup(
        body.challenge_id,
        body.credential,
        binding=signup_tx,
        create_account=create_account,
        discard_account=discard_account,
    )
    return {"subject": result.principal.subject}
```

- No session exists yet, so bind both calls to an application-issued signup
  transaction, the same way sign-in uses a login transaction. Keep the
  requested user name with that transaction on the server, so the finish
  request reads it back instead of trusting the client to send it again.
- No account or credential exists until `finish_signup` succeeds. A cancelled
  browser prompt or a rejected attestation leaves nothing behind.
  `create_account` runs only after the attestation verifies and the credential
  ID is unused.
- When account and passkey rows share a database, run `create_account` and the
  store write in one transaction. When they live in separate backends, pass
  `discard_account`. `finish_signup` calls it to remove the new account when
  the principal is invalid or the store write fails, then raises the original
  error.
- Once `create_account` returns, the store write and `discard_account` finish
  even if the request task is cancelled, for example by a timeout or a client
  disconnect. `finish_signup` then re-raises the cancellation.
- The store write and `discard_account` run in a separate task that gets a
  copy of the request's context. Hand a shared transaction to the store as an
  object or through a context variable. State keyed on the current task,
  such as `async_scoped_session(scopefunc=asyncio.current_task)`, resolves to a
  different session inside that task.
- On `Vertebra.shutdown()`, `PasskeyPlugin` calls `PasskeyService.drain_signups()`,
  which waits for signup saves that are still running, including saves on other
  event-loop shards. A save still running after
  `PasskeyConfig(signup_drain_timeout_seconds=...)` (10 seconds by default) is
  logged at WARNING and cancelled, which runs `discard_account`. Call
  `drain_signups()` from your own shutdown hook when you build `PasskeyService`
  without the plugin.
- A cancelled save still depends on the store's atomicity, so a single
  transaction covering the account and passkey rows is the reliable pattern.
- Rate-limit both routes with `OperationRateLimitGuard.check`. Check
  `REGISTRATION` before `begin_signup` and `PASSKEY_REGISTER_VERIFY` before
  `finish_signup`.

### Passkey storage

`MemoryPasskeyStore` serves tests and a single process. An application can
implement `PasskeyStore` on shared storage. Persist the random user handle
with a unique account key and reserve each relying-party credential ID once.
Implement `add_signup_credential` as a single transaction or atomic operation
that binds the user handle and inserts the credential, and writes nothing when
either check fails. Use one SQL conditional delete returning the grant or an
atomic key-value operation to consume a matching, unexpired challenge. Persist
changes to the credential counter with a compare-and-set on its stored
revision. A separate read and delete leaves a replay window across workers.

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
