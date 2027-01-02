import { describe, expect, it, vi } from "vitest";
import {
  ORDSClient as RootORDSClient,
  ORDSError as RootORDSError,
  encodeOrdsQbe as rootEncodeOrdsQbe,
} from "../src/index";
import { encodeOrdsQbe, ORDSClient, ORDSError } from "../src/ords/index";

describe("ORDSClient, QBE serialization, Arrow negotiation, and ORDSError", () => {
  it("encodes QBE objects and raw JSON strings consistently", () => {
    expect(encodeOrdsQbe).toBe(rootEncodeOrdsQbe);
    expect(ORDSClient).toBe(RootORDSClient);
    expect(ORDSError).toBe(RootORDSError);

    expect(encodeOrdsQbe({ status: "OPEN", amount: { $gt: 100 } })).toBe('{"status":"OPEN","amount":{"$gt":100}}');
    expect(encodeOrdsQbe('{"id":1}')).toBe('{"id":1}');
  });

  it("lists collections with QBE, pagination, orderBy, and auth headers", async () => {
    const fetchMock = vi.fn<typeof fetch>().mockResolvedValueOnce(
      new Response(
        JSON.stringify({
          items: [{ id: 1, name: "Order A" }],
          hasMore: true,
          limit: 10,
          offset: 20,
          count: 1,
          links: [
            { rel: "self", href: "https://db.example.com/ords/hr/orders/?offset=20&limit=10" },
            { rel: "next", href: "https://db.example.com/ords/hr/orders/?offset=30&limit=10" },
          ],
        }),
        { status: 200, headers: { "Content-Type": "application/json" } },
      ),
    );

    const client = new ORDSClient({
      baseUrl: "https://db.example.com/ords/hr/",
      getAuthHeaders: async () => ({ Authorization: "Bearer tok-1" }),
      fetch: fetchMock,
    });

    const page = await client.list<{ id: number; name: string }>("orders", {
      q: { status: "OPEN" },
      limit: 10,
      offset: 20,
      orderBy: "id:desc",
    });

    expect(page.items).toEqual([{ id: 1, name: "Order A" }]);
    expect(page.hasMore).toBe(true);
    expect(page.limit).toBe(10);
    expect(page.offset).toBe(20);
    expect(page.count).toBe(1);
    expect(page.links).toHaveLength(2);

    const [url, init] = fetchMock.mock.calls[0] ?? [];
    expect(String(url)).toContain("https://db.example.com/ords/hr/orders/?");
    expect(String(url)).toContain("q=%7B%22status%22%3A%22OPEN%22%7D");
    expect(String(url)).toContain("limit=10");
    expect(String(url)).toContain("offset=20");
    expect(String(url)).toContain("orderBy=id%3Adesc");
    expect((init?.headers as Record<string, string> | undefined)?.Authorization).toBe("Bearer tok-1");
  });

  it("supports get, create, update with If-Match ETag, remove with 204 or JSON body, and rejects invalid ETags", async () => {
    const fetchMock = vi
      .fn<typeof fetch>()
      .mockResolvedValueOnce(new Response(JSON.stringify({ id: 42, status: "OPEN" }), { status: 200 }))
      .mockResolvedValueOnce(new Response(JSON.stringify({ id: 43, status: "NEW" }), { status: 201 }))
      .mockResolvedValueOnce(new Response(JSON.stringify({ id: 42, status: "CLOSED" }), { status: 200 }))
      .mockResolvedValueOnce(new Response(null, { status: 204 }))
      .mockResolvedValueOnce(new Response(JSON.stringify({ deleted: true, id: 42 }), { status: 200 }))
      .mockResolvedValueOnce(new Response("   ", { status: 200 }));

    const client = new ORDSClient({ baseUrl: "https://db.example.com/ords/hr", fetch: fetchMock });

    expect(await client.get("ORDER_DV", 42)).toEqual({ id: 42, status: "OPEN" });
    expect(await client.create("ORDER_DV", { status: "NEW" })).toEqual({ id: 43, status: "NEW" });
    expect(await client.update("ORDER_DV", 42, { status: "CLOSED" }, { etag: '"etag-1"' })).toEqual({
      id: 42,
      status: "CLOSED",
    });
    expect(await client.remove("ORDER_DV", 42, { etag: '"etag-2"' })).toBeUndefined();
    expect(await client.remove<{ deleted: boolean; id: number }>("ORDER_DV", 42, { etag: '"etag-3"' })).toEqual({
      deleted: true,
      id: 42,
    });
    expect(await client.remove("ORDER_DV", 42)).toBeUndefined();

    expect(fetchMock.mock.calls[0]?.[0]).toBe("https://db.example.com/ords/hr/ORDER_DV/42");
    expect(fetchMock.mock.calls[1]?.[0]).toBe("https://db.example.com/ords/hr/ORDER_DV/");
    expect(fetchMock.mock.calls[1]?.[1]?.method).toBe("POST");
    expect((fetchMock.mock.calls[2]?.[1]?.headers as Record<string, string> | undefined)?.["If-Match"]).toBe(
      '"etag-1"',
    );
    expect(fetchMock.mock.calls[3]?.[1]?.method).toBe("DELETE");
    expect((fetchMock.mock.calls[3]?.[1]?.headers as Record<string, string> | undefined)?.["If-Match"]).toBe(
      '"etag-2"',
    );

    await expect(client.update("ORDER_DV", 42, { status: "X" }, { etag: "*" })).rejects.toThrow("non-wildcard ETag");
    await expect(client.remove("ORDER_DV", 42, { etag: "   " })).rejects.toThrow("non-wildcard ETag");
    await expect(client.update("ORDER_DV", 42, { status: "X" }, { etag: "bad\r\nheader" })).rejects.toThrow(
      "non-wildcard ETag",
    );
  });

  it("encodes special item IDs and collection segments while rejecting traversal and invalid identifiers", async () => {
    const fetchMock = vi
      .fn<typeof fetch>()
      .mockResolvedValueOnce(new Response(JSON.stringify({ id: "a/b c" }), { status: 200 }))
      .mockResolvedValueOnce(new Response(JSON.stringify({ id: "café 100%" }), { status: 200 }))
      .mockResolvedValueOnce(new Response(JSON.stringify({ id: 0 }), { status: 200 }));

    const client = new ORDSClient({ baseUrl: "https://db.example.com/ords/hr", fetch: fetchMock });

    await client.get("sales orders/v1", "a/b c");
    await client.get("ORDER_DV", "café 100%");
    await client.get("ORDER_DV", 0);

    expect(fetchMock.mock.calls[0]?.[0]).toBe("https://db.example.com/ords/hr/sales%20orders/v1/a%2Fb%20c");
    expect(fetchMock.mock.calls[1]?.[0]).toBe("https://db.example.com/ords/hr/ORDER_DV/caf%C3%A9%20100%25");
    expect(fetchMock.mock.calls[2]?.[0]).toBe("https://db.example.com/ords/hr/ORDER_DV/0");

    for (const badId of ["", ".", ".."]) {
      await expect(client.get("ORDER_DV", badId)).rejects.toThrow("Invalid ORDS item identifier");
    }
    for (const badPath of ["orders/../admin", "orders/./items", "orders//items", "..", "."]) {
      await expect(client.list(badPath)).rejects.toThrow("Invalid ORDS collection path");
    }
  });

  it("deduplicates headers case-insensitively and preserves explicit accept/etag/listArrow precedence", async () => {
    const arrowPayload = new Uint8Array([0xff, 0xff, 0xff, 0xff, 1, 2, 3, 4]);
    const fetchMock = vi
      .fn<typeof fetch>()
      .mockResolvedValueOnce(new Response(JSON.stringify({ items: [] }), { status: 200 }))
      .mockResolvedValueOnce(
        new Response(arrowPayload, {
          status: 200,
          headers: { "Content-Type": "application/vnd.apache.arrow.stream" },
        }),
      )
      .mockResolvedValueOnce(new Response(JSON.stringify({ ok: true }), { status: 200 }));

    const client = new ORDSClient({
      baseUrl: "https://db.example.com/ords/hr",
      headers: {
        accept: "application/json",
        authorization: "Bearer stale",
        "X-Client": "default",
      },
      getAuthHeaders: () => ({ Authorization: "Bearer fresh" }),
      fetch: fetchMock,
    });

    await client.list("orders", {
      accept: "application/vnd.custom+json",
      headers: { accept: "text/plain", "x-client": "override" },
    });
    const listHeaders = fetchMock.mock.calls[0]?.[1]?.headers as Record<string, string>;
    expect(listHeaders.Accept).toBe("application/vnd.custom+json");
    expect(listHeaders.accept).toBeUndefined();
    expect(listHeaders.Authorization).toBe("Bearer fresh");
    expect(listHeaders.authorization).toBeUndefined();
    expect(listHeaders["x-client"]).toBe("override");
    expect(listHeaders["X-Client"]).toBeUndefined();

    await client.listArrow("orders");
    const arrowHeaders = fetchMock.mock.calls[1]?.[1]?.headers as Record<string, string>;
    expect(arrowHeaders.Accept).toBe("application/vnd.apache.arrow.stream");
    expect(arrowHeaders.accept).toBeUndefined();

    await client.update("ORDER_DV", 1, { status: "OK" }, { etag: '"v2"', headers: { "if-match": '"v1"' } });
    const putHeaders = fetchMock.mock.calls[2]?.[1]?.headers as Record<string, string>;
    expect(putHeaders["If-Match"]).toBe('"v2"');
    expect(putHeaders["if-match"]).toBeUndefined();
  });

  it("negotiates Arrow IPC streams, reads pagination headers, and rejects mismatched Content-Type", async () => {
    const payload = new Uint8Array([0xff, 0xff, 0xff, 0xff, 1, 2, 3, 4]);
    const fetchMock = vi
      .fn<typeof fetch>()
      .mockResolvedValueOnce(
        new Response(payload, {
          status: 200,
          headers: {
            "Content-Type": "application/vnd.apache.arrow.stream; charset=binary",
            "X-ORDS-Has-More": "true",
            "X-ORDS-Limit": "50",
            "X-ORDS-Offset": "100",
            "X-ORDS-Count": "50",
          },
        }),
      )
      .mockResolvedValueOnce(
        new Response(JSON.stringify({ items: [] }), {
          status: 200,
          headers: { "Content-Type": "application/json" },
        }),
      );

    const client = new ORDSClient({ baseUrl: "https://db.example.com/ords/hr", fetch: fetchMock });
    const arrow = await client.listArrow("orders", { limit: 50, offset: 100 });
    expect(new Uint8Array(arrow.buffer)).toEqual(payload);
    expect(arrow.hasMore).toBe(true);
    expect(arrow.limit).toBe(50);
    expect(arrow.offset).toBe(100);
    expect(arrow.count).toBe(50);
    expect((fetchMock.mock.calls[0]?.[1]?.headers as Record<string, string> | undefined)?.Accept).toBe(
      "application/vnd.apache.arrow.stream",
    );

    await expect(client.listArrow("orders")).rejects.toThrow(ORDSError);
  });

  it("throws structured ORDSError on HTTP errors, Oracle o:errorCode, non-JSON errors, malformed JSON, and non-envelope list", async () => {
    const fetchMock = vi
      .fn<typeof fetch>()
      .mockResolvedValueOnce(
        new Response(JSON.stringify({ code: "ORDS-412", message: "ETag mismatch" }), {
          status: 412,
          headers: { "Content-Type": "application/problem+json", "X-Request-Id": "req-9" },
        }),
      )
      .mockResolvedValueOnce(
        new Response(JSON.stringify({ "o:errorCode": "ORA-00942", title: "Not found" }), {
          status: 404,
          headers: { "Content-Type": "application/problem+json" },
        }),
      )
      .mockResolvedValueOnce(new Response("<html>Bad Gateway</html>", { status: 502 }))
      .mockResolvedValueOnce(new Response("<html>not-json</html>", { status: 200 }))
      .mockResolvedValueOnce(new Response("not-json-delete", { status: 200 }))
      .mockResolvedValueOnce(new Response(JSON.stringify({ unexpected: true }), { status: 200 }));

    const client = new ORDSClient({ baseUrl: "https://db.example.com/ords/hr", fetch: fetchMock });

    let caught: unknown;
    try {
      await client.update("ORDER_DV", 7, { status: "CLOSED" }, { etag: "stale" });
    } catch (error) {
      caught = error;
    }
    expect(caught).toBeInstanceOf(ORDSError);
    const err = caught as ORDSError;
    expect(err.status).toBe(412);
    expect(err.method).toBe("PUT");
    expect(err.url).toBe("https://db.example.com/ords/hr/ORDER_DV/7");
    expect(err.errorCode).toBe("ORDS-412");
    expect(err.payload).toEqual({ code: "ORDS-412", message: "ETag mismatch" });
    expect(err.headers["x-request-id"]).toBe("req-9");

    await expect(client.get("ORDER_DV", 99)).rejects.toMatchObject({
      name: "ORDSError",
      status: 404,
      errorCode: "ORA-00942",
    });

    await expect(client.get("ORDER_DV", 100)).rejects.toMatchObject({
      name: "ORDSError",
      status: 502,
      payload: "<html>Bad Gateway</html>",
    });

    await expect(client.get("ORDER_DV", 101)).rejects.toMatchObject({
      name: "ORDSError",
      status: 200,
      payload: "<html>not-json</html>",
    });

    await expect(client.remove("ORDER_DV", 102)).rejects.toMatchObject({
      name: "ORDSError",
      status: 200,
      method: "DELETE",
      payload: "not-json-delete",
    });

    await expect(client.list("orders")).rejects.toMatchObject({
      name: "ORDSError",
      status: 200,
      message: "Invalid ORDS collection response envelope",
    });
  });

  it("forwards AbortSignal to fetch", async () => {
    const controller = new AbortController();
    const fetchMock = vi
      .fn<typeof fetch>()
      .mockResolvedValueOnce(new Response(JSON.stringify({ items: [] }), { status: 200 }));
    const client = new ORDSClient({ baseUrl: "https://db.example.com/ords/hr", fetch: fetchMock });

    await client.list("orders", { signal: controller.signal });
    expect(fetchMock.mock.calls[0]?.[1]?.signal).toBe(controller.signal);
  });
});
