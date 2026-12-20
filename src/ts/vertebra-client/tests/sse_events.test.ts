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
});
