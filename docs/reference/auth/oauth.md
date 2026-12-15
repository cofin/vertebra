# OAuth 2.1, OpenID Connect & App Associations

`vertebra.framework.auth.oauth` runs OAuth 2.1 and OpenID Connect sign-in against external providers. `vertebra.framework.auth.associations` serves the Apple and Android well-known files that link native apps to your domain.

## OAuth 2.1 & OpenID Connect

::: vertebra.framework.auth.oauth.OAuthProvider
    options:
      heading_level: 4
      members: false
      summary: false

::: vertebra.framework.auth.oauth.OAuthContext
    options:
      heading_level: 4
      members: false
      summary: false

::: vertebra.framework.auth.oauth.OAuthIdentity
    options:
      heading_level: 4
      members: false
      summary: false

::: vertebra.framework.auth.oauth.OAuthCallback
    options:
      heading_level: 4
      members: false
      summary: false

::: vertebra.framework.auth.oauth.OAuthPlugin
    options:
      heading_level: 4
      members: false

::: vertebra.framework.auth.oauth.OAuthClient
    options:
      heading_level: 3
      members:
        - begin
        - complete
        - exchange_handoff
        - exchange_native_apple_identity
        - verify_apple_notification
        - refresh_token
        - revoke_token
        - aclose

## Sign in with Apple Helpers

`apple_client_secret` builds a rotating `ES256` client assertion from an Apple `.p8` private key, `OAuthProvider.apple` supports both Services ID web callbacks and native iOS Bundle ID `trusted_audiences`, `OAuthCallback.parse` captures first-login `form_post` `user` name and email payloads, and `verify_apple_notification` verifies signed Apple Server-to-Server notification JWTs.

::: vertebra.framework.auth.oauth.apple_client_secret
    options:
      heading_level: 4

::: vertebra.framework.auth.oauth.AppleNotificationEvent
    options:
      heading_level: 4
      members: false
      summary: false

::: vertebra.framework.auth.oauth.verify_apple_notification
    options:
      heading_level: 4

::: vertebra.framework.auth.oauth.verify_apple_notification_sync
    options:
      heading_level: 4

## Apple & Android App Associations

::: vertebra.framework.auth.associations.AppleAppAssociation
    options:
      heading_level: 4
      members: false
      summary: false

::: vertebra.framework.auth.associations.AndroidAppAssociation
    options:
      heading_level: 4
      members: false
      summary: false

::: vertebra.framework.auth.associations.AppAssociations
    options:
      heading_level: 4
      members: false

::: vertebra.framework.auth.associations.AppAssociationsPlugin
    options:
      heading_level: 4
      members: false
