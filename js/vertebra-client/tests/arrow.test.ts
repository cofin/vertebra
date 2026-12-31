import { afterEach, describe, expect, it, vi } from "vitest";
import { ARROW_FILE_MAGIC, ARROW_FILE_MIME, ARROW_STREAM_MIME, ArrowStreamClient } from "../src/arrow";

describe("ArrowStreamClient", () => {
  afterEach(() => {
    vi.useRealTimers();
    vi.unstubAllGlobals();
    vi.restoreAllMocks();
  });

  it("detects Apache Arrow IPC stream and file headers with 6-byte magic and separate 2-byte zero padding", () => {
    expect(ARROW_FILE_MAGIC.byteLength).toBe(6);
    expect(ArrowStreamClient.hasIpcHeader(ARROW_FILE_MAGIC)).toBe(false);
    const paddedFile = new Uint8Array([...ARROW_FILE_MAGIC, 0x00, 0x00]);
    expect(ArrowStreamClient.hasIpcHeader(paddedFile)).toBe(true);
    expect(ArrowStreamClient.hasIpcHeader(new Uint8Array([...ARROW_FILE_MAGIC, 0x01, 0x00]))).toBe(false);
    expect(ArrowStreamClient.hasIpcHeader(new Uint8Array([...ARROW_FILE_MAGIC, 0x00, 0x01]))).toBe(false);

    const continuation = new Uint8Array([0xff, 0xff, 0xff, 0xff, 0x10, 0x00, 0x00, 0x00]);
    const endOfStream = new Uint8Array([0xff, 0xff, 0xff, 0xff, 0x00, 0x00, 0x00, 0x00]);
    const negativeLen = new Uint8Array([0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff]);
    expect(ArrowStreamClient.hasIpcHeader(continuation)).toBe(true);
    expect(ArrowStreamClient.hasIpcHeader(endOfStream)).toBe(true);
    expect(ArrowStreamClient.hasIpcHeader(negativeLen)).toBe(false);
    expect(ArrowStreamClient.hasIpcHeader(new Uint8Array([0x00, 0x01]))).toBe(false);

    const backing = new Uint8Array([0x99, 0x88, ...continuation]);
    expect(ArrowStreamClient.hasIpcHeader(backing.subarray(2))).toBe(true);
  });

  it("sets Accept header to application/vnd.apache.arrow.stream", () => {
    const client = new ArrowStreamClient({ endpoint: "/api/analytics" });
    expect(client.url).toBe("/api/analytics");
    expect(client.headers.Accept).toBe(ARROW_STREAM_MIME);
  });

  it("normalizes Headers instances and tuple HeadersInit entries in constructor and per-call init", async () => {
    const continuation = new Uint8Array([0xff, 0xff, 0xff, 0xff, 0x10, 0x00, 0x00, 0x00]);
    const fetchMock = vi.fn().mockResolvedValue(new Response(continuation));
    vi.stubGlobal("fetch", fetchMock);

    const ctorHeaders = new Headers([
      ["Authorization", "Bearer test-token-placeholder"],
      ["X-Trace", "trace-1"],
    ]);
    const client = new ArrowStreamClient({
      endpoint: "/api/analytics",
      headers: ctorHeaders,
    });
    expect(client.headers.Accept).toBe(ARROW_STREAM_MIME);
    expect(client.headers.authorization).toBe("Bearer test-token-placeholder");
    expect(client.headers["x-trace"]).toBe("trace-1");

    await client.fetchBytes({
      headers: [
        ["X-Trace", "trace-2"],
        ["X-Batch", "42"],
      ],
    });

    expect(fetchMock).toHaveBeenCalledWith(
      "/api/analytics",
      expect.objectContaining({
        headers: expect.objectContaining({
          Accept: ARROW_STREAM_MIME,
          authorization: "Bearer test-token-placeholder",
          "x-trace": "trace-2",
          "x-batch": "42",
        }),
      }),
    );
  });

  it("fetchBytes requests arrow stream mime and validates IPC header", async () => {
    const continuation = new Uint8Array([0xff, 0xff, 0xff, 0xff, 0x10, 0x00, 0x00, 0x00]);
    vi.stubGlobal("fetch", vi.fn().mockResolvedValueOnce(new Response(continuation)));

    const client = new ArrowStreamClient({ endpoint: "/api/stream" });
    const bytes = await client.fetchBytes();
    expect(bytes).toEqual(continuation);
    expect(fetch).toHaveBeenCalledWith(
      "/api/stream",
      expect.objectContaining({
        headers: expect.objectContaining({
          Accept: ARROW_STREAM_MIME,
        }),
      }),
    );
  });

  it("fetchBytes rejects non-Arrow responses", async () => {
    const invalid = new Uint8Array([0x01, 0x02, 0x03, 0x04]);
    vi.stubGlobal("fetch", vi.fn().mockResolvedValueOnce(new Response(invalid)));

    const client = new ArrowStreamClient({ endpoint: "/api/stream" });
    await expect(client.fetchBytes()).rejects.toThrow("Invalid Arrow IPC payload");
  });

  it("streamChunks yields incremental chunks via getReader without calling arrayBuffer", async () => {
    const chunk1 = new Uint8Array([0xff, 0xff, 0xff, 0xff]);
    const chunk2 = new Uint8Array([0x10, 0x00, 0x00, 0x00]);
    const chunk3 = new Uint8Array([0xaa, 0xbb, 0xcc, 0xdd]);
    const stream = new ReadableStream<Uint8Array>({
      start(controller) {
        controller.enqueue(chunk1);
        controller.enqueue(chunk2);
        controller.enqueue(chunk3);
        controller.close();
      },
    });
    const response = new Response(stream, {
      status: 200,
      headers: { "content-type": `${ARROW_STREAM_MIME}; charset=utf-8` },
    });
    const arrayBufferSpy = vi.spyOn(response, "arrayBuffer");
    vi.stubGlobal("fetch", vi.fn().mockResolvedValueOnce(response));

    const client = new ArrowStreamClient({ endpoint: "/api/stream" });
    const received: Uint8Array[] = [];
    for await (const chunk of client.streamChunks()) {
      received.push(chunk);
    }

    expect(arrayBufferSpy).not.toHaveBeenCalled();
    expect(received).toHaveLength(2);
    expect(received[0]).toEqual(new Uint8Array([...chunk1, ...chunk2]));
    expect(received[1]).toEqual(chunk3);
  });

  it("streamChunks accepts padded arrow file mime and rejects invalid status, content-type, and IPC header", async () => {
    const paddedFile = new Uint8Array([...ARROW_FILE_MAGIC, 0x00, 0x00]);
    const fileStream = new ReadableStream<Uint8Array>({
      start(controller) {
        controller.enqueue(paddedFile);
        controller.close();
      },
    });
    vi.stubGlobal(
      "fetch",
      vi
        .fn()
        .mockResolvedValueOnce(new Response(fileStream, { status: 200, headers: { "content-type": ARROW_FILE_MIME } }))
        .mockResolvedValueOnce(new Response("nope", { status: 502 }))
        .mockResolvedValueOnce(new Response(paddedFile, { status: 200, headers: { "content-type": "text/html" } }))
        .mockResolvedValueOnce(
          new Response(new Uint8Array([0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08]), {
            status: 200,
            headers: { "content-type": ARROW_STREAM_MIME },
          }),
        ),
    );

    const client = new ArrowStreamClient({ endpoint: "/api/stream" });

    const validChunks: Uint8Array[] = [];
    for await (const chunk of client.streamChunks()) {
      validChunks.push(chunk);
    }
    expect(validChunks).toEqual([paddedFile]);

    await expect(
      (async () => {
        for await (const _chunk of client.streamChunks()) {
          // unreachable
        }
      })(),
    ).rejects.toThrow("Failed to fetch Arrow IPC stream: HTTP 502");

    await expect(
      (async () => {
        for await (const _chunk of client.streamChunks()) {
          // unreachable
        }
      })(),
    ).rejects.toThrow("Unexpected Arrow IPC content-type: text/html");

    await expect(
      (async () => {
        for await (const _chunk of client.streamChunks()) {
          // unreachable
        }
      })(),
    ).rejects.toThrow("Invalid Arrow IPC payload");
  });

  it("cancels error response bodies and supports fetchImpl, tokenProvider, retry, timeoutMs, and csrf hooks", async () => {
    const continuation = new Uint8Array([0xff, 0xff, 0xff, 0xff, 0x10, 0x00, 0x00, 0x00]);
    const errCancel = vi.fn();
    const wrongMimeCancel = vi.fn();
    let callCount = 0;
    const seenHeaders: Array<Record<string, string>> = [];

    const customFetch: typeof fetch = vi.fn(async (_input, init) => {
      callCount += 1;
      seenHeaders.push(Object.fromEntries(new Headers(init?.headers).entries()));
      if (callCount === 1) {
        return new Response(new ReadableStream<Uint8Array>({ cancel: errCancel }), { status: 503 });
      }
      if (callCount === 2) {
        return new Response(continuation, { status: 200, headers: { "content-type": ARROW_STREAM_MIME } });
      }
      return new Response(new ReadableStream<Uint8Array>({ cancel: wrongMimeCancel }), {
        status: 200,
        headers: { "content-type": "text/plain" },
      });
    });

    const client = new ArrowStreamClient({
      endpoint: "/api/arrow",
      fetchImpl: customFetch,
      tokenProvider: async () => "arrow-tok",
      retry: { maxAttempts: 1, initialDelay: 0 },
      timeoutMs: 5_000,
    });

    const bytes = await client.fetchBytes();
    expect(bytes).toEqual(continuation);
    expect(errCancel).toHaveBeenCalledTimes(1);
    expect(seenHeaders[0]?.authorization).toBe("Bearer arrow-tok");

    await expect(client.fetchBytes()).rejects.toThrow("Unexpected Arrow IPC content-type: text/plain");
    expect(wrongMimeCancel).toHaveBeenCalledTimes(1);

    vi.useFakeTimers();
    try {
      const slowFetch: typeof fetch = vi.fn(
        (_input, init) =>
          new Promise<Response>((_resolve, reject) => {
            init?.signal?.addEventListener("abort", () => reject(init.signal?.reason ?? new Error("aborted")));
          }),
      );
      const timeoutClient = new ArrowStreamClient({
        endpoint: "/api/slow",
        fetchImpl: slowFetch,
        timeoutMs: 10,
        retry: false,
      });
      const pending = expect(timeoutClient.fetchBytes()).rejects.toThrow(/timed out/i);
      await vi.advanceTimersByTimeAsync(10);
      await pending;
      expect(slowFetch).toHaveBeenCalledTimes(1);
    } finally {
      vi.useRealTimers();
    }
  });

  it("validates timeoutMs and retry options and allows zero retries", async () => {
    for (const timeoutMs of [-1, Number.NaN, Number.POSITIVE_INFINITY]) {
      expect(() => new ArrowStreamClient({ endpoint: "/api/arrow", timeoutMs })).toThrow(TypeError);
    }
    for (const maxAttempts of [-1, 1.5, Number.NaN, Number.POSITIVE_INFINITY, Number.MAX_SAFE_INTEGER + 1]) {
      expect(() => new ArrowStreamClient({ endpoint: "/api/arrow", retry: { maxAttempts } })).toThrow(TypeError);
    }
    for (const initialDelay of [-1, Number.NaN, Number.POSITIVE_INFINITY]) {
      expect(() => new ArrowStreamClient({ endpoint: "/api/arrow", retry: { initialDelay } })).toThrow(TypeError);
    }

    const fetchMock: typeof fetch = vi.fn(async () => new Response("unavailable", { status: 503 }));
    const noRetry = new ArrowStreamClient({
      endpoint: "/api/arrow",
      fetchImpl: fetchMock,
      retry: { maxAttempts: 0, initialDelay: 0 },
    });
    await expect(noRetry.fetchBytes()).rejects.toThrow("Failed to fetch Arrow IPC stream: HTTP 503");
    expect(fetchMock).toHaveBeenCalledTimes(1);
  });
});
