import { computeBackoffDelay } from "../client/retry";

const DEFAULT_STABLE_AFTER_MS = 5000;

/** Count reconnect attempts and forget them only after a connection stays open for `stableAfterMs`. */
export class ReconnectScheduler {
  private attempts = 0;
  private timer: ReturnType<typeof setTimeout> | null = null;
  private stableTimer: ReturnType<typeof setTimeout> | null = null;

  constructor(
    private readonly maxAttempts: number,
    private readonly baseDelayMs: number,
    private readonly maxDelayMs: number,
    private readonly stableAfterMs = DEFAULT_STABLE_AFTER_MS,
  ) {}

  /** Schedule `onRetry` after the next backoff delay. Return false once the attempt limit is reached. */
  schedule(onRetry: () => void): boolean {
    this.clearRetryTimer();
    this.clearStableTimer();
    if (!(this.attempts < this.maxAttempts)) {
      return false;
    }
    const delay = computeBackoffDelay(this.attempts, this.baseDelayMs, this.maxDelayMs);
    this.attempts += 1;
    this.timer = setTimeout(() => {
      this.timer = null;
      onRetry();
    }, delay);
    return true;
  }

  /** Record that the connection opened; attempts return to zero once it stays open for the stable period. */
  opened(): void {
    this.clearRetryTimer();
    this.clearStableTimer();
    if (this.stableAfterMs <= 0) {
      this.attempts = 0;
      return;
    }
    this.stableTimer = setTimeout(() => {
      this.stableTimer = null;
      this.attempts = 0;
    }, this.stableAfterMs);
  }

  /** Record that the connection closed, keeping the attempt count. */
  closed(): void {
    this.clearStableTimer();
  }

  /** Clear both timers while retaining the current attempt count. */
  pause(): void {
    this.clearRetryTimer();
    this.clearStableTimer();
  }

  /** Clear both timers and forget every attempt. */
  cancel(): void {
    this.clearRetryTimer();
    this.clearStableTimer();
    this.attempts = 0;
  }

  private clearRetryTimer(): void {
    if (this.timer !== null) {
      clearTimeout(this.timer);
      this.timer = null;
    }
  }

  private clearStableTimer(): void {
    if (this.stableTimer !== null) {
      clearTimeout(this.stableTimer);
      this.stableTimer = null;
    }
  }
}
