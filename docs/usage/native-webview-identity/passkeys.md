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

from vertebra import FromHeader, Vertebra, post
from vertebra.framework.params import JSONBody
from vertebra.di import TypeDependency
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

## Passwordless passkey signup

`begin_signup` and `finish_signup` create an account and its first passkey in
one ceremony, for a user who has no account yet.

```python
from typing import Protocol

import msgspec

from vertebra import FromHeader, post
from vertebra.framework.params import JSONBody
from vertebra.di import TypeDependency
from vertebra.framework.auth import (
    PasskeyCredential,
    PasskeyRegistrationCredential,
    PasskeyRegistrationStart,
    PasskeyService,
)
from vertebra.framework.security import Principal


class Accounts(Protocol):
    async def save_pending_signup(
        self, signup_tx: str, *, user_name: str
    ) -> None: ...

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

    async def create_account(
        user_handle: bytes, credential: PasskeyCredential
    ) -> Principal:
        account_id = await accounts.insert(
            user_name=user_name, user_handle=user_handle
        )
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

## Passkey storage

`MemoryPasskeyStore` serves tests and a single process. An application can
implement `PasskeyStore` on shared storage. Persist the random user handle
with a unique account key and reserve each relying-party credential ID once.
Implement `add_signup_credential` as a single transaction or atomic operation
that binds the user handle and inserts the credential, and writes nothing when
either check fails. Use one SQL conditional delete returning the grant or an
atomic key-value operation to consume a matching, unexpired challenge. Persist
changes to the credential counter with a compare-and-set on its stored
revision. A separate read and delete leaves a replay window across workers.
