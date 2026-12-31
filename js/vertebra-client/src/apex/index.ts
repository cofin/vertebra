import { HybridLogicalClock } from "../internal/hlc";
import { isPlainObject } from "../internal/http";

export interface ApexItemHandle {
  getValue(): string;
  setValue(value: string, displayValue?: string, suppressChangeEvent?: boolean): void;
}

export interface ApexGlobalNamespace {
  item(itemName: string): ApexItemHandle;
  event?: {
    trigger(target: unknown, eventName: string, data?: unknown): void;
  };
}

export interface ApexRegionBridgeOptions {
  regionId: string;
  appId: number;
  pageId: number;
  sessionId: number;
  apexGlobal?: ApexGlobalNamespace;
}

export interface IslandDescriptor {
  tagName: string;
  componentName: string;
  regionId?: string;
  liveChannel?: string;
  boundItems?: string[];
  props: Record<string, unknown>;
}

export type ApexOfflineOperation = "set_item" | "row_upsert" | "row_delete" | "duality_patch";

export interface ApexOfflineMutationEntry {
  mutationId: string;
  regionId: string;
  operation: ApexOfflineOperation;
  hlcTimestamp: bigint | number;
  itemName?: string;
  value?: unknown;
  etag?: string;
}

export class ApexConflictError extends Error {
  readonly mutationId: string;
  readonly status: number;

  constructor(mutationId: string, status: number, message = `APEX mutation conflict (${status}) for ${mutationId}`) {
    super(message);
    this.name = "ApexConflictError";
    this.mutationId = mutationId;
    this.status = status;
  }
}

export class ApexOfflineOutbox {
  private readonly maxCapacity: number;
  private readonly queue = new Map<string, ApexOfflineMutationEntry>();
  private readonly clock = new HybridLogicalClock();
  private nextSeq = 0;
  private flushChain: Promise<unknown> = Promise.resolve();

  constructor(maxCapacity = 512) {
    this.maxCapacity = Math.max(1, maxCapacity);
  }

  get size(): number {
    return this.queue.size;
  }

  private nextHlc(nowMs?: number): bigint {
    return this.clock.tick(nowMs !== undefined ? BigInt(Math.trunc(nowMs)) : undefined);
  }

  private pushEntry(key: string, entry: ApexOfflineMutationEntry): ApexOfflineMutationEntry {
    if (this.queue.has(key)) {
      this.queue.delete(key);
    } else if (this.queue.size >= this.maxCapacity) {
      const oldest = this.queue.keys().next().value;
      if (oldest !== undefined) {
        this.queue.delete(oldest);
      }
    }
    this.queue.set(key, entry);
    return entry;
  }

  enqueueItemMutation(
    regionId: string,
    itemName: string,
    value: string,
    options?: { mutationId?: string; etag?: string; nowMs?: number },
  ): ApexOfflineMutationEntry {
    const hlcTimestamp = this.nextHlc(options?.nowMs);
    return this.pushEntry(`s:${regionId.length}:${regionId}:${itemName}`, {
      mutationId: options?.mutationId ?? `${regionId}:${itemName}:${hlcTimestamp}`,
      regionId,
      operation: "set_item",
      hlcTimestamp,
      itemName,
      value,
      ...(options?.etag !== undefined ? { etag: options.etag } : {}),
    });
  }

  enqueueRowMutation(
    regionId: string,
    operation: Exclude<ApexOfflineOperation, "set_item">,
    value: unknown,
    options?: { mutationId?: string; etag?: string; nowMs?: number },
  ): ApexOfflineMutationEntry {
    const hlcTimestamp = this.nextHlc(options?.nowMs);
    this.nextSeq += 1;
    return this.pushEntry(`r:${this.nextSeq}`, {
      mutationId: options?.mutationId ?? `${regionId}:${operation}:${hlcTimestamp}`,
      regionId,
      operation,
      hlcTimestamp,
      value,
      ...(options?.etag !== undefined ? { etag: options.etag } : {}),
    });
  }

  drain(): ApexOfflineMutationEntry[] {
    const entries = Array.from(this.queue.values());
    this.queue.clear();
    return entries;
  }

  flush(send: (entry: ApexOfflineMutationEntry) => Promise<number>): Promise<number> {
    const run = async (): Promise<number> => {
      const snapshot = Array.from(this.queue.entries());
      let accepted = 0;
      for (const [key, entry] of snapshot) {
        if (this.queue.get(key) !== entry) {
          continue;
        }
        const status = await send(entry);
        if (status >= 200 && status < 300) {
          if (this.queue.get(key) === entry) {
            this.queue.delete(key);
          }
          accepted += 1;
          continue;
        }
        if (status === 409 || status === 412) {
          throw new ApexConflictError(entry.mutationId, status);
        }
        break;
      }
      return accepted;
    };
    const next = this.flushChain.then(run, run);
    this.flushChain = next.catch(() => undefined);
    return next;
  }
}

export class ApexRegion {
  readonly regionId: string;
  readonly appId: number;
  readonly pageId: number;
  readonly sessionId: number;
  readonly outbox: ApexOfflineOutbox;
  private readonly apexGlobal?: ApexGlobalNamespace;
  private readonly boundItems = new Map<string, string>();

  constructor(options: ApexRegionBridgeOptions) {
    this.regionId = options.regionId;
    this.appId = options.appId;
    this.pageId = options.pageId;
    this.sessionId = options.sessionId;
    this.apexGlobal = options.apexGlobal;
    this.outbox = new ApexOfflineOutbox();
  }

  static parseIslands(html: string): IslandDescriptor[];
  static parseIslands(attrs: Record<string, string>): IslandDescriptor;
  static parseIslands(input: string | Record<string, string>): IslandDescriptor[] | IslandDescriptor {
    if (typeof input === "string") {
      return parseIslandsFromHtml(input);
    }
    return buildIslandDescriptor(
      input["data-component"] ?? input["data-island"],
      input["data-props"],
      input["data-region-id"],
      input["data-live-channel"],
      input["data-bound-items"],
    );
  }

  static dispatchDynamicAction(
    root: EventTarget,
    eventName: string,
    detail: Record<string, unknown>,
    apexGlobal?: ApexGlobalNamespace,
  ): boolean;
  static dispatchDynamicAction(
    eventName: string,
    payload: Record<string, unknown>,
    apexGlobal?: ApexGlobalNamespace,
  ): boolean;
  static dispatchDynamicAction(
    rootOrEventName: EventTarget | string,
    eventNameOrPayload: string | Record<string, unknown>,
    detailOrApexGlobal?: Record<string, unknown> | ApexGlobalNamespace,
    maybeApexGlobal?: ApexGlobalNamespace,
  ): boolean {
    if (typeof rootOrEventName === "string") {
      const eventName = rootOrEventName;
      const payload = (eventNameOrPayload as Record<string, unknown>) ?? {};
      const apexRef =
        (detailOrApexGlobal as ApexGlobalNamespace | undefined) ??
        ((globalThis as Record<string, unknown>).apex as ApexGlobalNamespace | undefined);
      if (apexRef?.event?.trigger) {
        apexRef.event.trigger(globalThis.document ?? globalThis, eventName, payload);
        return true;
      }
      return false;
    }

    const root = rootOrEventName;
    const eventName = eventNameOrPayload as string;
    const detail = (detailOrApexGlobal as Record<string, unknown>) ?? {};
    const apexRef =
      maybeApexGlobal ?? ((globalThis as Record<string, unknown>).apex as ApexGlobalNamespace | undefined);
    if (apexRef?.event?.trigger) {
      apexRef.event.trigger(root, eventName, detail);
      return true;
    }
    if (typeof root?.dispatchEvent === "function" && typeof CustomEvent === "function") {
      return root.dispatchEvent(new CustomEvent(eventName, { detail, bubbles: true }));
    }
    return false;
  }

  readPageItem(itemName: string): string {
    const apexRef =
      this.apexGlobal ?? ((globalThis as Record<string, unknown>).apex as ApexGlobalNamespace | undefined);
    if (apexRef) {
      return apexRef.item(itemName).getValue();
    }
    return this.boundItems.get(itemName) ?? "";
  }

  writePageItem(
    itemName: string,
    value: string,
    suppressChangeEvent = false,
    options?: { recordOffline?: boolean; etag?: string },
  ): void {
    this.boundItems.set(itemName, value);
    if (options?.recordOffline) {
      this.outbox.enqueueItemMutation(this.regionId, itemName, value, { etag: options.etag });
    }
    const apexRef =
      this.apexGlobal ?? ((globalThis as Record<string, unknown>).apex as ApexGlobalNamespace | undefined);
    if (apexRef) {
      apexRef.item(itemName).setValue(value, undefined, suppressChangeEvent);
    }
  }

  enqueueRowMutation(
    operation: Exclude<ApexOfflineOperation, "set_item">,
    value: unknown,
    options?: { mutationId?: string; etag?: string; nowMs?: number },
  ): ApexOfflineMutationEntry {
    return this.outbox.enqueueRowMutation(this.regionId, operation, value, options);
  }

  flush(send: (entry: ApexOfflineMutationEntry) => Promise<number>): Promise<number> {
    return this.outbox.flush(send);
  }

  triggerRegionEvent(eventName: string, data: Record<string, unknown> = {}): boolean {
    return ApexRegion.dispatchDynamicAction(
      eventName,
      {
        regionId: this.regionId,
        appId: this.appId,
        pageId: this.pageId,
        sessionId: this.sessionId,
        ...data,
      },
      this.apexGlobal,
    );
  }
}

const ISLAND_TAG_PREFIX_LEN = "<vertebra-island".length;
const ISLAND_TAG_FIND_RE = /<vertebra-island/gi;
const ISLAND_ATTR_RE = /([a-zA-Z0-9_-]+)\s*=\s*(?:"([^"]*)"|'([^']*)')/g;

function buildIslandDescriptor(
  component: string | undefined,
  rawProps: string | undefined,
  regionId: string | undefined,
  liveChannel: string | undefined,
  rawBoundItems: string | undefined,
): IslandDescriptor {
  let props: Record<string, unknown> = {};
  if (rawProps) {
    try {
      const decoded = rawProps.includes("&")
        ? rawProps
            .replaceAll("&quot;", '"')
            .replaceAll("&#x27;", "'")
            .replaceAll("&#39;", "'")
            .replaceAll("&lt;", "<")
            .replaceAll("&gt;", ">")
            .replaceAll("&amp;", "&")
        : rawProps;
      const parsed: unknown = JSON.parse(decoded);
      if (isPlainObject(parsed)) {
        props = parsed;
      }
    } catch {
      props = {};
    }
  }
  const descriptor: IslandDescriptor = {
    tagName: "vertebra-island",
    componentName: component ?? "default",
    props,
  };
  if (regionId) {
    descriptor.regionId = regionId;
  }
  if (liveChannel) {
    descriptor.liveChannel = liveChannel;
  }
  if (rawBoundItems) {
    descriptor.boundItems = rawBoundItems
      .split(",")
      .map((s) => s.trim())
      .filter(Boolean);
  }
  return descriptor;
}

function isTagNameBoundaryCode(code: number): boolean {
  return (
    Number.isNaN(code) ||
    code === 62 ||
    code === 47 ||
    code === 32 ||
    code === 9 ||
    code === 10 ||
    code === 13 ||
    code === 12
  );
}

function findOpeningTagEnd(html: string, start: number, len: number): number {
  let quote = 0;
  for (let i = start; i < len; i += 1) {
    const code = html.charCodeAt(i);
    if (quote !== 0) {
      if (code === quote) quote = 0;
    } else if (code === 34 || code === 39) {
      quote = code;
    } else if (code === 62) {
      return i;
    }
  }
  return -1;
}

function parseIslandAttrText(attrText: string): IslandDescriptor {
  let dataComponent: string | undefined;
  let dataIsland: string | undefined;
  let dataProps: string | undefined;
  let dataRegionId: string | undefined;
  let dataLiveChannel: string | undefined;
  let dataBoundItems: string | undefined;
  ISLAND_ATTR_RE.lastIndex = 0;
  let attrMatch = ISLAND_ATTR_RE.exec(attrText);
  while (attrMatch !== null) {
    const val = attrMatch[2] ?? attrMatch[3] ?? "";
    switch (attrMatch[1]) {
      case "data-component":
        dataComponent = val;
        break;
      case "data-island":
        dataIsland = val;
        break;
      case "data-props":
        dataProps = val;
        break;
      case "data-region-id":
        dataRegionId = val;
        break;
      case "data-live-channel":
        dataLiveChannel = val;
        break;
      case "data-bound-items":
        dataBoundItems = val;
        break;
    }
    attrMatch = ISLAND_ATTR_RE.exec(attrText);
  }
  return buildIslandDescriptor(dataComponent ?? dataIsland, dataProps, dataRegionId, dataLiveChannel, dataBoundItems);
}

function parseIslandsFromHtml(html: string): IslandDescriptor[] {
  ISLAND_TAG_FIND_RE.lastIndex = 0;
  let match = ISLAND_TAG_FIND_RE.exec(html);
  if (match === null) {
    return [];
  }
  const results: IslandDescriptor[] = [];
  const len = html.length;
  while (match !== null) {
    const afterName = match.index + ISLAND_TAG_PREFIX_LEN;
    if (!isTagNameBoundaryCode(html.charCodeAt(afterName))) {
      match = ISLAND_TAG_FIND_RE.exec(html);
      continue;
    }
    const end = findOpeningTagEnd(html, afterName, len);
    if (end === -1) break;
    results.push(parseIslandAttrText(html.slice(afterName, end)));
    ISLAND_TAG_FIND_RE.lastIndex = end + 1;
    match = ISLAND_TAG_FIND_RE.exec(html);
  }
  return results;
}
