# Local Accounts, TOTP MFA & API Keys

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
    LocalAccessTokenIssuer,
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
    KeyRing,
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

signing_key = os.environ.get("TOKEN_SIGNING_KEY", "s" * 32).encode()
token_issuer = LocalAccessTokenIssuer(
    KeyRing(signing_key),
    issuer="https://login.example.com",
    audience="api",
)
local_auth = LocalAuthService(
    LocalAuthConfig(),
    accounts=account_store,
    credentials=account_store,
    hasher=hasher,
    token_issuer=token_issuer,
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
