import { describe, expect, it, vi } from "vitest";
import { readSseEvents } from "../src/internal/sse_events";

describe("readSseEvents", () => {
  it("rejects failed HTTP status, missing body, or non-event-stream media type before callbacks and cancels unlocked body", async () => {
    const onEvent = vi.fn();

    const failedCancel = vi.fn();
    const failedBody = new ReadableStream<Uint8Array>({ cancel: failedCancel });
    const failedResp = new Response(failedBody, {
      status: 503,
      headers: { "content-type": "text/event-stream" },
    });
    await expect(readSseEvents(failedResp, onEvent)).rejects.toThrow(TypeError);
    expect(failedCancel).toHaveBeenCalledTimes(1);
    expect(onEvent).not.toHaveBeenCalled();

    const wrongMimeCancel = vi.fn();
    const wrongMimeBody = new ReadableStream<Uint8Array>({ cancel: wrongMimeCancel });
    const wrongMimeResp = new Response(wrongMimeBody, {
      status: 200,
      headers: { "content-type": "text/html; charset=utf-8" },
    });
    await expect(readSseEvents(wrongMimeResp, onEvent)).rejects.toThrow(TypeError);
    expect(wrongMimeCancel).toHaveBeenCalledTimes(1);
    expect(onEvent).not.toHaveBeenCalled();

    const noBodyResp = new Response(null, {
      status: 200,
      headers: { "content-type": "text/event-stream" },
    });
    await expect(readSseEvents(noBodyResp, onEvent)).rejects.toThrow(TypeError);
    expect(onEvent).not.toHaveBeenCalled();
  });

  it("accepts mixed-case text/event-stream with parameters, split UTF-8, multiline data, empty id reset, and pre-abort precedence", async () => {
    const preAborted = new AbortController();
    const reason = new Error("stop-first");
    preAborted.abort(reason);
    const cancelSpy = vi.fn();
    const abortedResp = new Response(new ReadableStream({ cancel: cancelSpy }), {
      status: 500,
      headers: { "content-type": "text/plain" },
    });
    await expect(readSseEvents(abortedResp, vi.fn(), { signal: preAborted.signal })).rejects.toBe(reason);
    expect(cancelSpy).toHaveBeenCalledTimes(1);

    const invalidLimitCancel = vi.fn();
    const invalidLimitResp = new Response(new ReadableStream({ cancel: invalidLimitCancel }), {
      status: 200,
      headers: { "content-type": "text/event-stream" },
    });
    await expect(
      readSseEvents(invalidLimitResp, vi.fn(), {
        signal: preAborted.signal,
        maxLineBytes: 0,
        maxEventBytes: -1,
      }),
    ).rejects.toBe(reason);
    expect(invalidLimitCancel).toHaveBeenCalledTimes(1);

    const bytes = new TextEncoder().encode("id: 1\ndata: café\ndata: line2\n\nid:\ndata: reset\n\n");
    const splitAt = 12;
    const stream = new ReadableStream<Uint8Array>({
      start(controller) {
        controller.enqueue(bytes.subarray(0, splitAt));
        controller.enqueue(bytes.subarray(splitAt));
        controller.close();
      },
    });
    const resp = new Response(stream, {
      status: 200,
      headers: { "content-type": "Text/Event-Stream; charset=utf-8" },
    });

    const events: Array<{ data: string; id?: string }> = [];
    const count = await readSseEvents(resp, (data, _name, meta) => {
      events.push({ data, id: meta.id });
      return undefined;
    });
    expect(count).toBe(2);
    expect(events).toEqual([
      { data: "café\nline2", id: "1" },
      { data: "reset", id: "" },
    ]);
  });

  it("parses chunked CRLF, CR, and LF boundaries split across chunks", async () => {
    const enc = new TextEncoder();
    const parts = ["event: ping\r", "\ndata: one\r", "\r", "data: two\r\ndata: three\r\n\r\n"];
    const stream = new ReadableStream<Uint8Array>({
      start(controller) {
        for (const p of parts) {
          controller.enqueue(enc.encode(p));
        }
        controller.close();
      },
    });
    const resp = new Response(stream, { status: 200, headers: { "content-type": "text/event-stream" } });
    const received: Array<{ event: string; data: string }> = [];
    const count = await readSseEvents(resp, (data, event) => {
      received.push({ event, data });
      return undefined;
    });
    expect(count).toBe(2);
    expect(received).toEqual([
      { event: "ping", data: "one" },
      { event: "", data: "two\nthree" },
    ]);
  });
  it.each(["\r", "\n", "\r\n"])("preserves large events and stops before subsequent data with %j", async (end) => {
    const data = `data: café${end}`;
    const response = new Response(`${data.repeat(32768)}${end}data: ignored${end}${end}`, {
      headers: { "content-type": "text/event-stream" },
    });
    const onEvent = vi.fn(async () => true);
    expect(await readSseEvents(response, onEvent)).toBe(1);
    expect(onEvent).toHaveBeenCalledExactlyOnceWith("café\n".repeat(32768).trimEnd(), "", {});
    expect(response.body?.locked).toBe(false);
  });

  it("enforces maxLineBytes across unterminated chunks, UTF-8 widths, and the default 4 MiB limit", async () => {
    const enc = new TextEncoder();
    const cancel = vi.fn();
    const openStream = new ReadableStream<Uint8Array>({
      start(controller) {
        controller.enqueue(enc.encode("data: 1234"));
        controller.enqueue(enc.encode("567"));
      },
      cancel,
    });
    const openResp = new Response(openStream, { headers: { "content-type": "text/event-stream" } });
    const onEvent = vi.fn();
    await expect(readSseEvents(openResp, onEvent, { maxLineBytes: 12 })).rejects.toThrow(
      new RangeError("Event stream line exceeds maxLineBytes (12)"),
    );
    expect(cancel).toHaveBeenCalledTimes(1);
    expect(openResp.body?.locked).toBe(false);
    expect(onEvent).not.toHaveBeenCalled();

    const samples: Array<[string, number]> = [
      ["café", 11],
      ["€", 9],
      ["😀", 10],
    ];
    for (const [payload, exactBytes] of samples) {
      const tooSmall = new Response(`data: ${payload}\r\n\r\n`, { headers: { "content-type": "text/event-stream" } });
      await expect(readSseEvents(tooSmall, vi.fn(), { maxLineBytes: exactBytes - 1 })).rejects.toThrow(
        new RangeError(`Event stream line exceeds maxLineBytes (${exactBytes - 1})`),
      );
      const exact = new Response(`data: ${payload}\r\n\r\n`, { headers: { "content-type": "text/event-stream" } });
      const received: string[] = [];
      await readSseEvents(
        exact,
        (data) => {
          received.push(data);
          return undefined;
        },
        { maxLineBytes: exactBytes },
      );
      expect(received).toEqual([payload]);
    }

    const splitBytes = enc.encode("data: 😀\n\n");
    const splitStream = new ReadableStream<Uint8Array>({
      start(controller) {
        controller.enqueue(splitBytes.subarray(0, 8));
        controller.enqueue(splitBytes.subarray(8));
        controller.close();
      },
    });
    await expect(
      readSseEvents(new Response(splitStream, { headers: { "content-type": "text/event-stream" } }), vi.fn(), {
        maxLineBytes: 9,
      }),
    ).rejects.toThrow(RangeError);

    const defaultCancel = vi.fn();
    const defaultResp = new Response(
      new ReadableStream<Uint8Array>({
        start(controller) {
          controller.enqueue(new Uint8Array(4 * 1024 * 1024 + 1).fill(0x61));
        },
        cancel: defaultCancel,
      }),
      { headers: { "content-type": "text/event-stream" } },
    );
    await expect(readSseEvents(defaultResp, vi.fn())).rejects.toThrow(
      new RangeError(`Event stream line exceeds maxLineBytes (${4 * 1024 * 1024})`),
    );
    expect(defaultCancel).toHaveBeenCalledTimes(1);
    expect(defaultResp.body?.locked).toBe(false);
  });

  it("enforces maxEventBytes across multiline data, empty data lines, comments, resets, and EOF carry", async () => {
    const enc = new TextEncoder();
    const cancel = vi.fn();
    const overResp = new Response(
      new ReadableStream<Uint8Array>({
        start(controller) {
          controller.enqueue(enc.encode("data: 12345\ndata: 6789\n"));
        },
        cancel,
      }),
      { headers: { "content-type": "text/event-stream" } },
    );
    const onEvent = vi.fn();
    await expect(readSseEvents(overResp, onEvent, { maxEventBytes: 9 })).rejects.toThrow(
      new RangeError("Event stream event exceeds maxEventBytes (9)"),
    );
    expect(cancel).toHaveBeenCalledTimes(1);
    expect(overResp.body?.locked).toBe(false);
    expect(onEvent).not.toHaveBeenCalled();

    const emptyLines = new Response("data:\ndata:\ndata:\ndata:\n\n", {
      headers: { "content-type": "text/event-stream" },
    });
    await expect(readSseEvents(emptyLines, vi.fn(), { maxEventBytes: 2 })).rejects.toThrow(RangeError);

    const consecutive = new Response(
      ": keepalive-comment-ignored\ndata: 12345\n: another-keepalive\ndata: 6789\n\ndata: 0123456789\n\ndata\n\n",
      { headers: { "content-type": "text/event-stream" } },
    );
    const received: string[] = [];
    const count = await readSseEvents(
      consecutive,
      (data) => {
        received.push(data);
        return undefined;
      },
      { maxEventBytes: 10 },
    );
    expect(count).toBe(3);
    expect(received).toEqual(["12345\n6789", "0123456789", ""]);

    const utf8Over = new Response("data:café\n\n", { headers: { "content-type": "text/event-stream" } });
    await expect(readSseEvents(utf8Over, vi.fn(), { maxEventBytes: 4 })).rejects.toThrow(RangeError);

    const eofCarry = new Response("data: 1234\ndata: 567", { headers: { "content-type": "text/event-stream" } });
    await expect(readSseEvents(eofCarry, vi.fn(), { maxEventBytes: 7, flushAtEnd: true })).rejects.toThrow(RangeError);
  });

  it.each([0, -1, 1.5, Number.NaN, Number.POSITIVE_INFINITY])(
    "rejects invalid byte limit %s and cancels unlocked body",
    async (invalid) => {
      for (const option of ["maxLineBytes", "maxEventBytes"] as const) {
        const cancel = vi.fn();
        const resp = new Response(new ReadableStream<Uint8Array>({ cancel }), {
          headers: { "content-type": "text/event-stream" },
        });
        await expect(readSseEvents(resp, vi.fn(), { [option]: invalid })).rejects.toThrow(RangeError);
        expect(cancel).toHaveBeenCalledTimes(1);
      }
    },
  );
});
