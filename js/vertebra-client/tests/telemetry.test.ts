import { describe, expect, it } from "vitest";
import { TraceContext } from "../src/telemetry";

describe("W3C Trace Context client propagation", () => {
  it("parses and formats valid traceparent headers", () => {
    const raw = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
    const parsed = TraceContext.parse(raw);
    expect(parsed).not.toBeNull();
    expect(parsed?.version).toBe("00");
    expect(parsed?.traceId).toBe("4bf92f3577b34da6a3ce929d0e0e4736");
    expect(parsed?.spanId).toBe("00f067aa0ba902b7");
    if (parsed) {
      expect(parsed.format()).toBe(raw);
      expect(TraceContext.format(parsed)).toBe(raw);
    }
  });

  it("injects child traceparent headers preserving traceId", () => {
    const parent = TraceContext.parse("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01");
    expect(parent).not.toBeNull();
    const headers = TraceContext.injectHeader({ Authorization: "Bearer tok" }, parent ?? undefined);
    const child = TraceContext.parse(headers.traceparent ?? "");
    expect(child?.traceId).toBe("4bf92f3577b34da6a3ce929d0e0e4736");
    expect(child?.spanId).not.toBe("00f067aa0ba902b7");
  });

  it("rejects invalid traceparent headers, accepts valid future versions, replaces mixed-case headers, and propagates tracestate (t25)", () => {
    for (const invalid of [
      "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01-extra",
      "ff-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
      "00-00000000000000000000000000000000-00f067aa0ba902b7-01",
      "00-4bf92f3577b34da6a3ce929d0e0e4736-0000000000000000-01",
      "00-4bf92f3577b34da6a3ce929d0e0e473z-00f067aa0ba902b7-01",
      "01-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01-",
    ]) {
      expect(TraceContext.parse(invalid)).toBeNull();
    }

    const future = TraceContext.parse(
      "01-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-03-ext1",
      "rojo=00f067aa0ba902b7",
    );
    expect(future).not.toBeNull();
    expect(future?.version).toBe("01");
    expect(future?.traceFlags).toBe(3);

    const inputHeaders = {
      TraceParent: "00-11111111111111111111111111111111-2222222222222222-00",
      TRACEPARENT: "00-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-bbbbbbbbbbbbbbbb-00",
      TraceState: "old=1",
      "X-Keep": "yes",
    };
    const snapshot = { ...inputHeaders };
    const injected = TraceContext.injectHeader(inputHeaders, future);

    // Input untouched, single lowercase traceparent + tracestate
    expect(inputHeaders).toEqual(snapshot);
    expect(Object.keys(injected).filter((k) => k.toLowerCase() === "traceparent")).toEqual(["traceparent"]);
    expect(Object.keys(injected).filter((k) => k.toLowerCase() === "tracestate")).toEqual(["tracestate"]);
    expect(injected["X-Keep"]).toBe("yes");
    expect(injected.tracestate).toBe("rojo=00f067aa0ba902b7");

    const child = TraceContext.parse(injected.traceparent ?? "");
    expect(child?.version).toBe("00");
    expect(child?.traceId).toBe("4bf92f3577b34da6a3ce929d0e0e4736");
    expect(child?.spanId).not.toBe("00f067aa0ba902b7");
    expect(child?.traceFlags).toBe(3);
  });

  it("formats child traceparent strings via TraceContext.formatChild without header object allocation", () => {
    const parent = TraceContext.parse("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01");
    const childHeader = TraceContext.formatChild(parent);
    const parsedChild = TraceContext.parse(childHeader);
    expect(parsedChild?.traceId).toBe("4bf92f3577b34da6a3ce929d0e0e4736");
    expect(parsedChild?.spanId).not.toBe("00f067aa0ba902b7");
    expect(parsedChild?.traceFlags).toBe(1);

    const rootHeader = TraceContext.formatChild(null);
    const parsedRoot = TraceContext.parse(rootHeader);
    expect(parsedRoot).not.toBeNull();
    expect(parsedRoot?.version).toBe("00");
  });
});
