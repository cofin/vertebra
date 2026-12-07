import { vi } from "vitest";

export function utf8(text: string): Uint8Array {
  return new TextEncoder().encode(text);
}

export function eventStreamResponse(
  chunks: Uint8Array[],
  options: { open?: boolean; status?: number } = {},
): { response: Response; cancel: ReturnType<typeof vi.fn> } {
  const cancel = vi.fn();
  let next = 0;
  const body = new ReadableStream<Uint8Array>({
    pull(controller) {
      const chunk = chunks[next++];
      if (chunk) controller.enqueue(chunk);
      else if (!options.open) controller.close();
    },
    cancel,
  });
  const response = new Response(body, {
    status: options.status ?? 200,
    headers: { "content-type": "text/event-stream" },
  });
  return { response, cancel };
}
