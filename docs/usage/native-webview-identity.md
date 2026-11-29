# Passkeys and OAuth for native webviews

Use `vertebra.framework.auth.passkeys` for WebAuthn and
`vertebra.framework.auth.oauth` for the authorization-code flow. Both produce
Vertebra principals or verified identities. Your application owns account linking,
recovery, role assignment, and the session or token it issues.

## Passkey registration and sign-in

Install `vertebra-core[passkeys]` and configure a relying-party domain and exact
origins. A related HTTPS origin can serve the browser ceremony. Android native
credentials use `android:apk-key-hash:` followed by the unpadded base64url encoding
of the app signing certificate's 32-byte SHA-256 fingerprint. Apple uses the
associated relying-party domain.

```python
from vertebra.framework.auth.passkeys import (
    PasskeyConfig,
    PasskeyMemoryStore,
    PasskeyService,
)

passkeys = PasskeyService(
    PasskeyConfig(
        rp_id="login.example.com",
        rp_name="Inventory",
        origins=("https://login.example.com",),
    ),
    PasskeyMemoryStore(),
)
```

- Require an authenticated principal before calling
  `begin_registration(principal, origin, binding=..., user_name=...)`. Use the
  authenticated session as the binding. Send the returned `challengeId` and
  `publicKey` to the browser. Decode the result of
  `navigator.credentials.create({publicKey: PublicKeyCredential.parseCreationOptionsFromJSON(options)})`
  as `PasskeyRegistrationCredential` and pass it to `finish_registration` with the
  same trusted principal and binding.
- For sign-in, use an application-issued login transaction as the binding for
  `begin_authentication` and `finish_authentication`. The browser calls
  `navigator.credentials.get({publicKey: PublicKeyCredential.parseRequestOptionsFromJSON(options)})`
  and posts the credential's `toJSON()` result. Decode it as `PasskeyAssertion`.
  Issue the session for the verified principal returned by the service.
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

Install `vertebra-core[iap]` for OIDC signature verification. Requests use the
native HTTP client, and `OAuthClient(client=...)` accepts any `AsyncHttpRequester`. Register the allowed callback addresses with both the provider
and `OAuthProvider`. Google and custom OIDC use issuer discovery and JWKS.
GitHub and Discord read the authenticated provider profile. The Apple native
profile uses the provider's confidential HTTPS `form_post` callback.

```python
from vertebra.framework.auth.oauth import (
    MemoryOAuthTransactionStore,
    OAuthClient,
    OAuthProvider,
)

oauth = OAuthClient(
    {
        "google": OAuthProvider.google(
            "registered-client-id",
            ("https://login.example.com/oauth/google/callback",),
            client_secret=load_google_secret,
        ),
    },
    MemoryOAuthTransactionStore(),
    issue_application_session,
)
```

The session issuer receives the verified `OAuthIdentity` and the trusted
`OAuthContext`. Resolve accounts by `(identity.issuer, identity.subject)`,
assign local permissions, and issue the application's own cookie or token.
Close the client with `await oauth.aclose()` during application shutdown.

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

Mount `AppAssociations` on the HTTPS app that serves the relying-party domain.

```python
from vertebra.framework.auth import (
    AppleAppAssociation,
    AppAssociations,
    mount_app_associations,
)

mount_app_associations(
    app,
    AppAssociations(apple=(
        AppleAppAssociation(
            team_id="ABCDE12345", bundle_id="com.example.inventory",
        ),
    )),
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
