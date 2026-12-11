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
