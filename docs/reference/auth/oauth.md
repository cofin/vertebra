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
        - refresh_token
        - revoke_token
        - aclose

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
