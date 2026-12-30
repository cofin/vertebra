import { describe, expect, it, vi } from "vitest";
import * as rootExports from "../src/index";
import {
  createRoutes,
  type ExtractRouteParams,
  interpolateRoutePath,
  type RouteParamsInput,
  type RouteRegistry,
  routeUrl,
  wsUrl,
} from "../src/router";

describe("interpolateRoutePath", () => {
  it("interpolates brace, typed, catch-all, and colon placeholders in a single pass", () => {
    expect(interpolateRoutePath("/users/{id}", { id: 42 })).toBe("/users/42");
    expect(interpolateRoutePath("/users/{id:int}/flags/{active:bool}", { id: 0, active: false })).toBe(
      "/users/0/flags/false",
    );
    expect(interpolateRoutePath("/prices/{amount:f64}", { amount: 19.95 })).toBe("/prices/19.95");
    expect(interpolateRoutePath("/files/{file:path}", { file: "docs/guide/intro.md" })).toBe(
      "/files/docs/guide/intro.md",
    );
    expect(interpolateRoutePath("/static/{*rest}", { rest: "assets/v1/logo.svg" })).toBe("/static/assets/v1/logo.svg");
    expect(interpolateRoutePath("/users/:id/posts/:post_id", { id: 7, post_id: "hello-world" })).toBe(
      "/users/7/posts/hello-world",
    );
    expect(interpolateRoutePath("/:a/:b", { a: "first", b: "second" })).toBe("/first/second");
    expect(interpolateRoutePath("users/{id}", { id: 1 })).toBe("/users/1");
    expect(interpolateRoutePath(":id", { id: 9 })).toBe("/9");
    expect(interpolateRoutePath("/items/v1:batch")).toBe("/items/v1:batch");
  });

  it("percent-encodes single-segment and catch-all segments without double substitution", () => {
    expect(interpolateRoutePath("/users/{id}", { id: "user 42/special#1" })).toBe("/users/user%2042%2Fspecial%231");
    expect(interpolateRoutePath("/items/{rate}", { rate: "100%" })).toBe("/items/100%25");
    expect(interpolateRoutePath("/files/{file:path}", { file: "docs/my guide/intro#1.md" })).toBe(
      "/files/docs/my%20guide/intro%231.md",
    );
    expect(interpolateRoutePath("/{a}/{b}", { a: "{b}", b: "literal" })).toBe("/%7Bb%7D/literal");
    expect(interpolateRoutePath("/items/{id}", { id: "v1..v2" })).toBe("/items/v1..v2");
    expect(interpolateRoutePath("/items/{id}", { id: "..hidden" })).toBe("/items/..hidden");
  });

  it("appends query parameters while skipping null and undefined", () => {
    expect(
      interpolateRoutePath(
        "/users/{id:int}",
        { id: 5 },
        { page: 0, active: false, q: "a b", empty: null, skip: undefined },
      ),
    ).toBe("/users/5?page=0&active=false&q=a%20b");
    expect(interpolateRoutePath("/users", undefined, { empty: null, skip: undefined })).toBe("/users");
  });

  it("throws when a required placeholder parameter is missing, undefined, null, or inherited", () => {
    expect(() => interpolateRoutePath("/users/{id}")).toThrow(/Missing required route parameter.*"id"/);
    expect(() => interpolateRoutePath("/users/{id:int}", {})).toThrow(/Missing required route parameter.*"id"/);
    expect(() => interpolateRoutePath("/users/:id", {})).toThrow(/Missing required route parameter.*"id"/);
    expect(() => interpolateRoutePath("/files/{*rest}", {})).toThrow(/Missing required route parameter.*"rest"/);
    expect(() => interpolateRoutePath("/users/{id}", { id: undefined as unknown as string })).toThrow(
      /Missing required route parameter.*"id"/,
    );
    expect(() => interpolateRoutePath("/users/{id}", { id: null as unknown as string })).toThrow(
      /Missing required route parameter.*"id"/,
    );
    expect(() => interpolateRoutePath("/items/{toString}", {})).toThrow(/Missing required route parameter.*"toString"/);
  });

  it("rejects dot-segment path traversal and empty values on single-segment placeholders", () => {
    const traversalInputs = [".", "..", "%2e", "%2E", "%2e%2e", "%2E%2E", ".%2e", "%2e.", ".%2E", "%2E."];
    for (const bad of traversalInputs) {
      expect(() => interpolateRoutePath("/users/{id}", { id: bad })).toThrow(/path traversal/i);
      expect(() => interpolateRoutePath("/users/{id:str}", { id: bad })).toThrow(/path traversal/i);
      expect(() => interpolateRoutePath("/users/:id", { id: bad })).toThrow(/path traversal/i);
    }

    expect(() => interpolateRoutePath("/users/{id}", { id: "" })).toThrow(/must not be empty/i);
    expect(() => interpolateRoutePath("/users/{id:str}", { id: "" })).toThrow(/must not be empty/i);
    expect(() => interpolateRoutePath("/users/:id", { id: "" })).toThrow(/must not be empty/i);
  });

  it("rejects traversal, percent-encoded slashes, and empty segments on catch-all :path and * placeholders", () => {
    const badPaths = [
      ".",
      "..",
      "docs/./intro.md",
      "docs/../secret.txt",
      "docs/%2e/intro.md",
      "docs/%2E/intro.md",
      "docs/%2e%2e/secret.txt",
      "docs/%2E%2E/secret.txt",
      "docs/.%2e/secret.txt",
      "docs/%2e./secret.txt",
      "docs/%2e%2e%2fsecret",
      "docs/%2E%2E%2Fsecret",
      "a/%2f/b",
      "a/%2F/b",
    ];
    for (const bad of badPaths) {
      expect(() => interpolateRoutePath("/files/{file:path}", { file: bad })).toThrow(/path traversal/i);
      expect(() => interpolateRoutePath("/files/{*rest}", { rest: bad })).toThrow(/path traversal/i);
    }

    const emptySegmentPaths = ["", "/docs/intro.md", "docs//intro.md", "docs/intro.md/"];
    for (const bad of emptySegmentPaths) {
      expect(() => interpolateRoutePath("/files/{file:path}", { file: bad })).toThrow(/empty segments/i);
      expect(() => interpolateRoutePath("/files/{*rest}", { rest: bad })).toThrow(/empty segments/i);
    }
  });
});

describe("routeUrl and wsUrl backward compatibility", () => {
  const httpRoutes = {
    "users.list": { method: "GET", path: "/users" },
    "users.get": { method: "GET", path: "/users/{id:int}" },
    "files.get": { method: "GET", path: "/files/{file:path}" },
  } as const satisfies RouteRegistry;

  const wsRoutes = {
    chat: { method: "WS", path: "/ws/rooms/{room_id}" },
  } as const satisfies RouteRegistry;

  it("builds HTTP and WebSocket URLs and preserves exact unknown-route errors", () => {
    expect(routeUrl(httpRoutes, "users.list")).toBe("/users");
    expect(routeUrl(httpRoutes, "users.get", { id: 42 }, { baseUrl: "https://api.test/", query: { full: true } })).toBe(
      "https://api.test/users/42?full=true",
    );
    expect(routeUrl(httpRoutes, "files.get", { file: "a/b/c.txt" })).toBe("/files/a/b/c.txt");
    expect(wsUrl(wsRoutes, "chat", { room_id: "lobby" }, { baseUrl: "http://localhost:8000/" })).toBe(
      "ws://localhost:8000/ws/rooms/lobby",
    );
    expect(wsUrl(wsRoutes, "chat", { room_id: "lobby" }, { baseUrl: "https://api.test", query: { token: "t1" } })).toBe(
      "wss://api.test/ws/rooms/lobby?token=t1",
    );

    expect(() => routeUrl(httpRoutes, "missing" as keyof typeof httpRoutes)).toThrow("Unknown route: missing");
    expect(() => wsUrl(wsRoutes, "missing_ws" as keyof typeof wsRoutes)).toThrow("Unknown WebSocket route: missing_ws");
    expect(() => routeUrl(httpRoutes, "toString" as keyof typeof httpRoutes)).toThrow("Unknown route: toString");
    expect(() => wsUrl(wsRoutes, "toString" as keyof typeof wsRoutes)).toThrow("Unknown WebSocket route: toString");
  });

  it("requires an explicit valid WebSocket baseUrl outside browsers and supports array query parameters", () => {
    expect(() => wsUrl(wsRoutes, "chat", { room_id: "lobby" })).toThrow(TypeError);
    expect(() => wsUrl(wsRoutes, "chat", { room_id: "lobby" }, { baseUrl: "/relative" })).toThrow(TypeError);
    expect(() => wsUrl(wsRoutes, "chat", { room_id: "lobby" }, { baseUrl: "https://user:pass@api.test" })).toThrow(
      TypeError,
    );
    expect(() => wsUrl(wsRoutes, "chat", { room_id: "lobby" }, { baseUrl: "ftp://api.test" })).toThrow(TypeError);

    expect(
      wsUrl(wsRoutes, "chat", { room_id: "lobby" }, { baseUrl: "wss://ws.test:9443/v1/", query: { tag: ["a", "b"] } }),
    ).toBe("wss://ws.test:9443/v1/ws/rooms/lobby?tag=a&tag=b");

    expect(routeUrl(httpRoutes, "users.list", undefined, { query: { tag: ["x", "y"], page: 2 } })).toBe(
      "/users?tag=x&tag=y&page=2",
    );

    const bound = createRoutes(httpRoutes, { websocketRoutes: wsRoutes });
    expect(() => bound.wsUrl("chat", { room_id: "lobby" })).toThrow(TypeError);
    expect(bound.route("users.list")).toBe("/users");
  });
});

describe("createRoutes", () => {
  const httpRoutes = {
    "users.list": { method: "GET", path: "/users" },
    "users.get": { method: "GET", path: "/users/{id:int}" },
    "items.show": {
      method: "GET",
      path: "/orgs/:org/items/{item_id:uuid}/price/{amount:float}/flag/{enabled:bool}/slug/{slug:str}",
    },
    "files.serve": { method: "GET", path: "/files/{file:path}" },
    "assets.serve": { method: "GET", path: "/assets/{*rest}" },
  } as const satisfies RouteRegistry;

  const wsRoutes = {
    "rooms.join": { method: "WS", path: "/ws/rooms/{room_id:str}" },
    "events.feed": { method: "WS", path: "/ws/events" },
  } as const satisfies RouteRegistry;

  it("re-exports createRoutes from root index", () => {
    expect(rootExports.createRoutes).toBe(createRoutes);
  });

  it("builds typed HTTP and WebSocket URLs with default baseUrl, per-call override, and query params", () => {
    const api = createRoutes(httpRoutes, {
      baseUrl: "https://api.example.com/",
      websocketRoutes: wsRoutes,
    });

    expect(api.routes).toBe(httpRoutes);
    expect(api.route("users.list")).toBe("https://api.example.com/users");
    expect(api.route("users.list", undefined, { query: { page: 2, active: true, omit: null } })).toBe(
      "https://api.example.com/users?page=2&active=true",
    );
    expect(api.route("users.list", {}, { baseUrl: "" })).toBe("/users");
    expect(api.route("users.get", { id: 42 })).toBe("https://api.example.com/users/42");
    expect(api.route("users.get", { id: 42 }, { baseUrl: "http://127.0.0.1:8000", query: { expand: "roles" } })).toBe(
      "http://127.0.0.1:8000/users/42?expand=roles",
    );
    expect(
      api.route("items.show", {
        org: "acme",
        item_id: "550e8400-e29b-41d4-a716-446655440000",
        amount: 12.5,
        enabled: true,
        slug: "widget",
      }),
    ).toBe(
      "https://api.example.com/orgs/acme/items/550e8400-e29b-41d4-a716-446655440000/price/12.5/flag/true/slug/widget",
    );
    expect(api.route("files.serve", { file: "docs/guide/intro.md" })).toBe(
      "https://api.example.com/files/docs/guide/intro.md",
    );
    expect(api.route("assets.serve", { rest: "img/logo.png" })).toBe("https://api.example.com/assets/img/logo.png");

    expect(api.wsUrl("rooms.join", { room_id: "general" })).toBe("wss://api.example.com/ws/rooms/general");
    expect(api.wsUrl("rooms.join", { room_id: "general" }, { baseUrl: "http://localhost:8000", query: { v: 2 } })).toBe(
      "ws://localhost:8000/ws/rooms/general?v=2",
    );
    expect(api.wsUrl("events.feed")).toBe("wss://api.example.com/ws/events");

    expect(() => api.route("files.serve", { file: "docs/../etc/passwd" })).toThrow(/path traversal/i);
    expect(() => api.wsUrl("missing" as keyof typeof wsRoutes)).toThrow("Unknown WebSocket route: missing");
    expect(() => (api.route as (name: string) => string)("toString")).toThrow("Unknown route: toString");
    expect(() => (api.wsUrl as (name: string) => string)("toString")).toThrow("Unknown WebSocket route: toString");

    const relativeApi = createRoutes({
      "posts.get": { method: "GET", path: "/tenants/{tenant:str}/posts/{id:int}" },
      "posts.list": { method: "GET", path: "/posts" },
    });
    expect(relativeApi.route("posts.list")).toBe("/posts");
    expect(relativeApi.route("posts.get", { tenant: "acme", id: 7 })).toBe("/tenants/acme/posts/7");
    expect(relativeApi.route("posts.get", { tenant: "acme", id: 7 }, { baseUrl: "https://override.test/" })).toBe(
      "https://override.test/tenants/acme/posts/7",
    );
  });

  it("works with empty const route registries and generic RouteRegistry under noUncheckedIndexedAccess", () => {
    const empty = {} as const;
    const emptyApi = createRoutes(empty, { baseUrl: "https://api.example.com" });
    expect(emptyApi.routes).toBe(empty);

    const dynamicRoutes: RouteRegistry = {
      "users.get": { method: "GET", path: "/users/{id}" },
      health: { method: "GET", path: "/health" },
    };
    const dynamicApi = createRoutes(dynamicRoutes, { baseUrl: "https://dynamic.test" });
    expect(dynamicApi.route("health")).toBe("https://dynamic.test/health");
    expect(dynamicApi.route("users.get", { id: 99 })).toBe("https://dynamic.test/users/99");
  });

  it("enforces compile-time ExtractRouteParams and RouteParamsInput contracts", () => {
    type IntParams = ExtractRouteParams<"/a/{i:int}/{j:i64}/{k:u64}/{f:float}/{d:f64}">;
    type BoolAndStrParams = ExtractRouteParams<"/b/{flag:bool}/{uid:uuid}/{s:str}/{t:string}/{p:path}/{*rest}">;
    type UntypedParams = ExtractRouteParams<"/c/{raw}/:colon">;
    type NoParams = RouteParamsInput<"/health">;

    const intSample: IntParams = { i: 1, j: 2, k: 3, f: 4.5, d: 6.7 };
    const boolAndStrSample: BoolAndStrParams = {
      flag: true,
      uid: "abc",
      s: "one",
      t: "two",
      p: "a/b",
      rest: "c/d",
    };
    const untypedSample: UntypedParams = { raw: "x", colon: 123 };
    const noParamsSample: NoParams = undefined;

    expect(intSample.i).toBe(1);
    expect(boolAndStrSample.flag).toBe(true);
    expect(untypedSample.colon).toBe(123);
    expect(noParamsSample).toBeUndefined();

    const api = createRoutes(httpRoutes, { websocketRoutes: wsRoutes });
    const _typeChecks = () => {
      // @ts-expect-error id must be a number for {id:int}
      api.route("users.get", { id: "not-a-number" });
      // @ts-expect-error required params cannot be omitted for /users/{id:int}
      api.route("users.get");
      // @ts-expect-error room_id must be a string for {room_id:str}
      api.wsUrl("rooms.join", { room_id: 123 });
    };
    expect(typeof _typeChecks).toBe("function");
  });

  it("resolves wsUrl from globalThis.location.origin when window is undefined", () => {
    vi.stubGlobal("window", undefined);
    vi.stubGlobal("location", { origin: "https://worker.example", href: "https://worker.example/sw.js" });
    try {
      const wsRoutes = { "rooms.join": { method: "WS", path: "/ws/rooms/{id:int}" } } as const;
      expect(wsUrl(wsRoutes, "rooms.join", { id: 7 })).toBe("wss://worker.example/ws/rooms/7");
    } finally {
      vi.unstubAllGlobals();
    }
  });
});
