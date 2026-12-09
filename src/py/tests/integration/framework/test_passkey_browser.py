"""Exercise both WebAuthn ceremonies with Chrome's virtual platform authenticator."""

import asyncio
import json
import os
import socket
from pathlib import Path
from typing import Any, cast

import msgspec
import pytest
import uvicorn
from websockets.asyncio.client import connect

from vertebra._vertebra import AsyncHttpClient
from vertebra.framework.auth.passkeys import (
    MemoryPasskeyStore,
    PasskeyAssertion,
    PasskeyConfig,
    PasskeyRegistrationCredential,
    PasskeyService,
)
from vertebra.framework.security import Principal
from vertebra.utils.serializers import decode_json

_SCRIPT = """
(async () => {
    const read = async path => (await fetch(path)).json();
    const post = (path, credential) => fetch(path, {
        method: "POST", headers: {"Content-Type": "application/json"}, body: JSON.stringify(credential.toJSON()),
    });
    const registration = await read("/registration");
    const credential = await navigator.credentials.create({
        publicKey: PublicKeyCredential.parseCreationOptionsFromJSON(registration.publicKey),
    });
    const saved = await post(`/registration/${registration.challengeId}`, credential);
    const authentication = await read("/authentication");
    const assertion = await navigator.credentials.get({
        publicKey: PublicKeyCredential.parseRequestOptionsFromJSON(authentication.publicKey),
    });
    const signedIn = await post(`/authentication/${authentication.challengeId}`, assertion);
    return {secure: isSecureContext, registered: saved.status, login: signedIn.status, session: await signedIn.json()};
})()
"""


async def _command(websocket: Any, identifier: int, method: str, **params: Any) -> dict[str, Any]:
    await websocket.send(json.dumps({"id": identifier, "method": method, "params": params}))
    while True:
        message = json.loads(await websocket.recv())
        if message.get("id") == identifier:
            assert "error" not in message, message
            return cast("dict[str, Any]", message["result"])


@pytest.mark.anyio
async def test_browser_virtual_authenticator_signs_in(tmp_path: Path) -> None:
    """A real browser registers a resident credential and asserts it on secure localhost."""
    chrome = os.environ.get("VERTEBRA_CHROME_FOR_TESTING")
    if not chrome:
        pytest.skip("Set VERTEBRA_CHROME_FOR_TESTING to the Chrome executable")
    account = Principal(subject="passkey-browser", tenant_id="fixture")
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        port = listener.getsockname()[1]
        origin = f"http://localhost:{port}"
        service = PasskeyService(
            PasskeyConfig(rp_id="localhost", rp_name="Vertebra browser test", origins=(origin,)),
            MemoryPasskeyStore(),
        )

        async def app(scope: Any, receive: Any, send: Any) -> None:
            path = scope["path"]
            status = 200
            headers = [(b"content-type", b"application/json")]
            value: Any = {}
            if path == "/registration":
                value = await service.begin_registration(account, origin, binding="registration", user_name="browser")
            elif path == "/authentication":
                value = await service.begin_authentication(origin, binding="authentication", tenant_id="fixture")
            elif path.startswith("/registration/"):
                request = msgspec.json.decode((await receive())["body"], type=PasskeyRegistrationCredential)
                await service.finish_registration(path.rsplit("/", 1)[1], request, account, binding="registration")
                status = 201
            elif path.startswith("/authentication/"):
                assertion = msgspec.json.decode((await receive())["body"], type=PasskeyAssertion)
                principal = await service.finish_authentication(
                    path.rsplit("/", 1)[1], assertion, binding="authentication", tenant_id="fixture"
                )
                value = {"subject": principal.subject, "tenant": principal.tenant_id}
                headers.append((b"set-cookie", b"fixture=session; HttpOnly; Secure; SameSite=Lax; Path=/"))
            else:
                headers = [(b"content-type", b"text/html")]
            raw = (
                msgspec.json.encode(value) if path != "/" else b"<!doctype html><title>WebAuthn browser fixture</title>"
            )
            await send({"type": "http.response.start", "status": status, "headers": headers})
            await send({"type": "http.response.body", "body": raw})

        server = uvicorn.Server(uvicorn.Config(app, lifespan="off", log_level="error"))
        serving = asyncio.create_task(server.serve(sockets=[listener]))
        profile = tmp_path / "browser"
        process = await asyncio.create_subprocess_exec(
            chrome,
            "--headless",
            "--remote-debugging-port=0",
            f"--user-data-dir={profile}",
            "--no-first-run",
            "--disable-background-networking",
            "about:blank",
            stdout=asyncio.subprocess.DEVNULL,
            stderr=asyncio.subprocess.DEVNULL,
        )
        try:
            async with asyncio.timeout(25):
                endpoint = profile / "DevToolsActivePort"
                while not server.started or not endpoint.exists():
                    assert process.returncode is None
                    await asyncio.sleep(0.05)
                debugger_port = int(endpoint.read_text().splitlines()[0])
                target = await AsyncHttpClient(trust_env=False).request(
                    "PUT", f"http://127.0.0.1:{debugger_port}/json/new?{origin}"
                )
                target.raise_for_status()
                async with connect(decode_json(target.content)["webSocketDebuggerUrl"]) as ws:
                    await _command(ws, 1, "WebAuthn.enable")
                    await _command(
                        ws,
                        2,
                        "WebAuthn.addVirtualAuthenticator",
                        options={
                            "protocol": "ctap2",
                            "transport": "internal",
                            "hasResidentKey": True,
                            "hasUserVerification": True,
                            "isUserVerified": True,
                            "automaticPresenceSimulation": True,
                        },
                    )
                    while True:
                        ready = await _command(
                            ws, 3, "Runtime.evaluate", expression="document.readyState", returnByValue=True
                        )
                        if ready["result"]["value"] == "complete":
                            break
                        await asyncio.sleep(0.025)
                    result = await _command(
                        ws, 4, "Runtime.evaluate", expression=_SCRIPT, returnByValue=True, awaitPromise=True
                    )
                    assert "exceptionDetails" not in result, result
                    assert result["result"]["value"] == {
                        "secure": True,
                        "registered": 201,
                        "login": 200,
                        "session": {"subject": account.subject, "tenant": account.tenant_id},
                    }
                    cookie = await _command(ws, 5, "Network.getCookies", urls=[origin])
                    assert cookie["cookies"][0]["httpOnly"] and cookie["cookies"][0]["secure"]
        finally:
            if process.returncode is None:
                process.terminate()
            await process.wait()
            server.should_exit = True
            await serving
