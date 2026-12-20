import { describe, expect, it, vi } from "vitest";
import { createSequencedRunner, runTrackedMutation, toError } from "../src/internal/async_runner";

describe("internal/async_runner", () => {
  it("normalizes Error and non-Error values via toError", () => {
    const existing = new Error("boom");
    expect(toError(existing)).toBe(existing);
    expect(toError("plain failure").message).toBe("plain failure");
    expect(toError(42).message).toBe("42");
  });

  it("skips execution when createSequencedRunner is disabled", async () => {
    const fetchFn = vi.fn(async () => "ok");
    const onStart = vi.fn();
    const onSuccess = vi.fn();
    const onError = vi.fn();
    const onFinish = vi.fn();

    const run = createSequencedRunner(fetchFn, { onStart, onSuccess, onError, onFinish }, () => false);
    await run();

    expect(fetchFn).not.toHaveBeenCalled();
    expect(onStart).not.toHaveBeenCalled();
    expect(onSuccess).not.toHaveBeenCalled();
    expect(onError).not.toHaveBeenCalled();
    expect(onFinish).not.toHaveBeenCalled();
  });

  it("delivers success, error, and drops stale overlapping completions", async () => {
    const events: string[] = [];
    let resolveFirst!: (value: string) => void;
    let rejectSecond!: (reason: unknown) => void;
    let callCount = 0;

    const run = createSequencedRunner(
      () => {
        callCount += 1;
        if (callCount === 1) {
          return new Promise<string>((resolve) => {
            resolveFirst = resolve;
          });
        }
        if (callCount === 2) {
          return new Promise<string>((_resolve, reject) => {
            rejectSecond = reject;
          });
        }
        return Promise.resolve("latest");
      },
      {
        onStart: () => events.push("start"),
        onSuccess: (val) => events.push(`success:${val}`),
        onError: (err) => events.push(`error:${err.message}`),
        onFinish: () => events.push("finish"),
      },
    );

    const p1 = run();
    const p2 = run();
    const p3 = run();
    await p3;
    resolveFirst("stale-1");
    rejectSecond("stale-2");
    await Promise.all([p1, p2]);

    expect(events).toEqual(["start", "start", "start", "success:latest", "finish"]);

    const errorEvents: string[] = [];
    const failingRun = createSequencedRunner(
      async () => {
        throw "string-rejection";
      },
      {
        onStart: () => errorEvents.push("start"),
        onSuccess: () => errorEvents.push("success"),
        onError: (err) => errorEvents.push(`error:${err.message}`),
        onFinish: () => errorEvents.push("finish"),
      },
    );
    await failingRun();
    expect(errorEvents).toEqual(["start", "error:string-rejection", "finish"]);
  });

  it("tracks loading and error states in runTrackedMutation", async () => {
    const states: Array<[boolean, string | null]> = [];
    const onSuccess = vi.fn();

    const value = await runTrackedMutation(
      async () => 123,
      (loading, err) => states.push([loading, err?.message ?? null]),
      onSuccess,
    );
    expect(value).toBe(123);
    expect(onSuccess).toHaveBeenCalledTimes(1);
    expect(states).toEqual([
      [true, null],
      [false, null],
    ]);

    const errStates: Array<[boolean, string | null]> = [];
    await expect(
      runTrackedMutation(
        async () => {
          throw "mutation failed";
        },
        (loading, err) => errStates.push([loading, err?.message ?? null]),
      ),
    ).rejects.toBe("mutation failed");
    expect(errStates).toEqual([
      [true, null],
      [false, "mutation failed"],
    ]);
  });
});
