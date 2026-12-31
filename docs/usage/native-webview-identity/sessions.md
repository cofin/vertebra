# First-Party Auth Sessions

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

from vertebra.framework.sessions import ServerSideSessionConfig, SessionPlugin
from vertebra import Vertebra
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

from vertebra import Request, Vertebra, post
from vertebra.framework.exceptions import NotAuthorizedException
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

signing_key = os.environ.get(
    "JWT_SIGNING_KEY", "dev-only-jwt-signing-key-32-bytes"
).encode()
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
                csrf=CsrfConfig(
                    secret=os.environ.get("CSRF_SECRET", "dev-only-csrf-secret")
                ),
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

