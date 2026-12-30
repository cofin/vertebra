const HLC_WALL_MASK = 0x0000ffffffffffffn;

export class HybridLogicalClock {
  wallMs: bigint;
  logical: number;

  constructor(wallMs = 0n, logical = 0) {
    this.wallMs = wallMs & HLC_WALL_MASK;
    this.logical = logical & 0xffff;
  }

  pack(): bigint {
    return ((this.wallMs & HLC_WALL_MASK) << 16n) | BigInt(this.logical & 0xffff);
  }

  static unpack(packed: bigint): HybridLogicalClock {
    return new HybridLogicalClock((packed >> 16n) & HLC_WALL_MASK, Number(packed & 0xffffn));
  }

  tick(nowMs: bigint = BigInt(Date.now())): bigint {
    const clamped = nowMs & HLC_WALL_MASK;
    if (clamped > this.wallMs) {
      this.wallMs = clamped;
      this.logical = 0;
    } else {
      this.advanceLogical(this.logical + 1);
    }
    return this.pack();
  }

  receive(remotePacked: bigint, nowMs: bigint = BigInt(Date.now())): bigint {
    const remote = HybridLogicalClock.unpack(remotePacked);
    const clamped = nowMs & HLC_WALL_MASK;
    if (clamped > this.wallMs && clamped > remote.wallMs) {
      this.wallMs = clamped;
      this.logical = 0;
    } else if (this.wallMs === remote.wallMs) {
      this.advanceLogical(Math.max(this.logical, remote.logical) + 1);
    } else if (remote.wallMs > this.wallMs) {
      this.wallMs = remote.wallMs;
      this.advanceLogical(remote.logical + 1);
    } else {
      this.advanceLogical(this.logical + 1);
    }
    return this.pack();
  }

  private advanceLogical(nextLogical: number): void {
    if (nextLogical > 0xffff) {
      this.wallMs = (this.wallMs + 1n) & HLC_WALL_MASK;
      this.logical = 0;
    } else {
      this.logical = nextLogical;
    }
  }
}
