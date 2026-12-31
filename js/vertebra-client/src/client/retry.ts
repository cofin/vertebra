/**
 * Compute exponential backoff with equal jitter: the result is in `[capped / 2, capped]`,
 * where `capped` is the exponential delay limited to `maxDelayMs`.
 */
export function computeBackoffDelay(attempt: number, baseDelayMs: number, maxDelayMs = 30_000): number {
  const capped = Math.min(baseDelayMs * 2 ** attempt, maxDelayMs);
  return capped / 2 + Math.random() * (capped / 2);
}
