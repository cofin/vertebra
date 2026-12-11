# OAuth and OpenID Connect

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

## OAuth Account Linking & Encrypted Token Vault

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
