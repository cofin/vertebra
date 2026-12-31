"""Server-rendered page hydrated by a LiveState WebSocket room."""

__all__ = ("CounterLive", "app", "counter_page", "room")

# --8<-- [start:example]
import os
import time
from collections.abc import Mapping
from hmac import compare_digest

from vertebra import Response, Vertebra, get
from vertebra.framework.realtime.auth import (
    LiveStatePlugin,
    LiveStateTicketMount,
    RealtimeSession,
    WebViewOriginPolicy,
)
from vertebra.framework.realtime.live import LiveState, LiveStateRoom, live_action
from vertebra.framework.security import Principal, SecurityContext
from vertebra.utils.serializers import encode_json


class CounterLive(LiveState, state_name="CounterLive"):
    """Server-owned counter synced to connected browsers over LiveState."""

    count: int = 0

    @live_action
    def increment(self) -> None:
        """Increment the shared counter."""
        self.count += 1


room = LiveStateRoom("counter", CounterLive())


async def authenticate(headers: Mapping[str, str]) -> RealtimeSession | None:
    """Validate the local demo bearer token before minting a connect ticket."""
    expected = os.environ.get("VERTEBRA_LIVE_TOKEN", "local-demo-token")
    authorization = headers.get("authorization") or ""
    scheme, _, token = authorization.partition(" ")
    if scheme.lower() != "bearer" or not compare_digest(token.encode(), expected.encode()):
        return None
    return RealtimeSession(Principal(subject="demo"), time.time() + 300.0)


async def resolve_room(context: SecurityContext, topic: str) -> LiveStateRoom | None:
    """Authorize authenticated callers to join the counter room."""
    if context.principal is not None and topic == "counter":
        return room
    return None


@get("/live")
def counter_page() -> Response:
    """Render the initial counter HTML on the server and hydrate with LiveStateClient."""
    snapshot = room.state.snapshot()
    initial_count = int(snapshot["count"])
    initial_json = encode_json(snapshot)
    html = f"""<!doctype html>
<html lang="en">
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Live counter</title>
<h1>Live counter</h1>
<p>Count: <output id="count" aria-live="polite">{initial_count}</output></p>
<button id="increment" type="button">Increment</button>
<script id="initial-state" type="application/json">{initial_json}</script>
<script type="module">
  import {{ HttpClient }} from "/__vertebra/client/index.js";
  import {{ LiveStateClient }} from "/__vertebra/client/live/index.js";

  const initial = JSON.parse(document.querySelector("#initial-state").textContent);
  const count = document.querySelector("#count");
  const button = document.querySelector("#increment");
  const http = new HttpClient({{
    baseURL: window.location.origin,
    allowInsecureLoopback: window.location.protocol === "http:",
    getAccessToken: () => "local-demo-token",
  }});
  const live = new LiveStateClient("CounterLive", initial);
  live.subscribe((state) => {{
    count.textContent = String(state.count);
  }});
  const wsProto = window.location.protocol === "https:" ? "wss:" : "ws:";
  live.connectTransport({{
    url: `${{wsProto}}//${{window.location.host}}/_live/counter`,
    topic: "counter",
    allowInsecureLoopback: window.location.protocol === "http:",
    ticket: {{ client: http, path: "/_live/ticket" }},
  }});
  button.addEventListener("click", () => {{
    live.callAction("increment");
  }});
</script>
</html>"""
    return Response(200, html.encode("utf-8"), headers=[("content-type", "text/html; charset=utf-8")])


mount = LiveStateTicketMount(
    audience="demo",
    origins=WebViewOriginPolicy(dev_origins=("http://127.0.0.1:8000", "http://localhost:8000")),
    authenticate=authenticate,
    resolve_room=resolve_room,
    allow_insecure_loopback=True,
)
app = Vertebra(
    route_handlers=[counter_page],
    plugins=[LiveStatePlugin(mount, prefix="/_live", rooms={"counter": room})],
)
# --8<-- [end:example]
