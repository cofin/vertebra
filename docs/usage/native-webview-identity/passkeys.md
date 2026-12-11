# Passkey registration and sign-in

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
