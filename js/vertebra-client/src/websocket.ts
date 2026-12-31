import { assertNotAborted } from "./internal/abort";
import { IdempotencyTracker } from "./internal/lru_set";
import { ReconnectScheduler } from "./internal/reconnect";
import { WS_CLOSED, WS_CLOSING, WS_OPEN } from "./internal/socket";
import { LOOPBACK_HOSTS, toWebSocketProtocol } from "./internal/url";

export type WebSocketBinaryFrame = ArrayBuffer | ArrayBufferView<ArrayBuffer>;

/** Socket interface implemented by browser WebSockets and native adapters. */
export type WebSocketConnection = Pick<
  WebSocket,
  "readyState" | "protocol" | "binaryType" | "onopen" | "onclose" | "onerror" | "onmessage" | "send" | "close"
>;

export interface WebSocketConnectOptions {
  protocols?: string | string[];
  headers: Readonly<Record<string, string>>;
  signal: AbortSignal;
  redirect: "error";
}

/** Native adapter that must honor aborts and reject upgrade redirects. */
export type WebSocketConnector = (
  url: string,
  options: WebSocketConnectOptions,
) => WebSocketConnection | Promise<WebSocketConnection>;

export interface WebSocketClientOptions {
  protocols?: string | string[];
  heartbeatIntervalMs?: number;
  heartbeatTimeoutMs?: number;
  maxReconnectAttempts?: number;
  baseDelayMs?: number;
  maxDelayMs?: number;
  /** Time a connection must stay open before reconnect attempts reset. Defaults to 5 seconds; 0 resets on open. */
  stableConnectionMs?: number;
  /** Mint a one-use browser ticket per attempt. Return null to stop until explicitly reconnected. */
  getAuthTicket?: (signal: AbortSignal) => string | null | Promise<string | null>;
  /** Supply the current token to a native connector that supports Authorization headers. */
  getAccessToken?: (signal: AbortSignal) => string | null | Promise<string | null>;
  connectSocket?: WebSocketConnector;
  /** HTTP API origin authorized to receive credentials for this socket. */
  authOrigin?: string;
  allowInsecureLoopback?: boolean;
  /** Bound ticket acquisition and the upgrade together. Defaults to 30 seconds for browser and managed sockets. */
  connectTimeoutMs?: number;
  onConnectionChange?: (connected: boolean) => void;
  onAck?: (frame: PubSubWireFrame) => void;
  onError?: (error: unknown) => void;
  onClose?: (event: { code: number; reason: string }) => void;
  onReconnectExhausted?: () => void;
  /** Enable binary frame mode instead of the JSON PubSub protocol. */
  onBinaryMessage?: (frame: WebSocketBinaryFrame) => void;
  /** Build the binary-mode liveness probe, sent each quiet heartbeat interval. The server must answer it. */
  binaryHeartbeat?: () => WebSocketBinaryFrame;
}

export interface WebSocketSubscribeOptions {
  /** Open the connection automatically when subscribing to an idle socket. Defaults to true. */
  readonly autoConnect?: boolean;
  /** Close the connection automatically when the last subscription is removed. Defaults to true. */
  readonly autoClose?: boolean;
}

export interface PubSubWireFrame<T = unknown> {
  type: "subscribe" | "unsubscribe" | "publish" | "event" | "ping" | "pong" | "ack" | "error";
  topic?: string;
  channel?: string;
  channels?: string[];
  eventId?: string | number;
  lastEventId?: string | null;
  idempotencyKey?: string;
  data?: T;
}

type TopicCallback<T = unknown> = (data: T, frame: PubSubWireFrame<T>) => void;
interface ConnectionAttempt {
  controller: AbortController;
  timeout: ReturnType<typeof setTimeout> | null;
  frameDecodeQueue: Promise<void>;
  pendingFrameDecodes: number;
}

const DEFAULT_HEARTBEAT_INTERVAL_MS = 20_000;
const DEFAULT_HEARTBEAT_TIMEOUT_MS = 45_000;
const DEFAULT_MAX_RECONNECT_ATTEMPTS = 20;
const DEFAULT_BASE_DELAY_MS = 1000;
const DEFAULT_MAX_DELAY_MS = 30_000;
const DEFAULT_CONNECT_TIMEOUT_MS = 30_000;
const LIVESTATE_SUBPROTOCOL = "vertebra.livestate.v1";
const TICKET_SUBPROTOCOL_PREFIX = "wsct.";
const PREFIXED_TICKET_RE = /^wsct\.[A-Za-z0-9_-]+(?:\.[A-Za-z0-9_-]+)?$/;
const RAW_TICKET_RE = /^[A-Za-z0-9_-]{1,512}$/;

export class WebSocketClient {
  private readonly url: string;
  private readonly options: WebSocketClientOptions;
  private readonly heartbeatIntervalMs: number;
  private readonly heartbeatTimeoutMs: number;
  private readonly reconnect: ReconnectScheduler;

  private ws: WebSocketConnection | null = null;
  private attempt: ConnectionAttempt | null = null;
  private reconnectPending = false;
  private connected = false;
  private manuallyClosed = false;
  private negotiatedSubprotocol = "";
  private heartbeatIntervalTimer: ReturnType<typeof setInterval> | null = null;
  private heartbeatTimeoutTimer: ReturnType<typeof setTimeout> | null = null;
  private lastInboundAt = 0;

  private subscriptions = new Map<string, Set<TopicCallback>>();
  private lastEventIds = new Map<string, string>();
  private seenIdempotencyKeys = new IdempotencyTracker();

  constructor(url: string, options: WebSocketClientOptions = {}) {
    if (options.getAccessToken && (!options.connectSocket || !options.authOrigin || options.getAuthTicket)) {
      throw new TypeError("Native WebSocket bearer authentication requires a connector and API origin");
    }
    if (applicationProtocols(options.protocols).some((protocol) => protocol.startsWith(TICKET_SUBPROTOCOL_PREFIX))) {
      throw new TypeError("WebSocket ticket subprotocols are reserved");
    }
    if (
      options.connectTimeoutMs !== undefined &&
      (!Number.isFinite(options.connectTimeoutMs) || options.connectTimeoutMs <= 0)
    ) {
      throw new TypeError("WebSocket connection timeout must be finite and positive");
    }
    this.url = options.getAuthTicket || options.getAccessToken ? validateAuthTarget(url, options) : url;
    this.options = {
      ...options,
      protocols: Array.isArray(options.protocols) ? [...options.protocols] : options.protocols,
    };
    this.heartbeatIntervalMs = options.heartbeatIntervalMs ?? DEFAULT_HEARTBEAT_INTERVAL_MS;
    this.heartbeatTimeoutMs = options.heartbeatTimeoutMs ?? DEFAULT_HEARTBEAT_TIMEOUT_MS;
    this.reconnect = new ReconnectScheduler(
      options.maxReconnectAttempts ?? DEFAULT_MAX_RECONNECT_ATTEMPTS,
      options.baseDelayMs ?? DEFAULT_BASE_DELAY_MS,
      options.maxDelayMs ?? DEFAULT_MAX_DELAY_MS,
      options.stableConnectionMs,
    );
  }

  /** Return `true` if the WebSocket connection is currently open. */
  isConnected(): boolean {
    return this.connected;
  }

  /** Return the `Sec-WebSocket-Protocol` subprotocol selected by the server. */
  getNegotiatedSubprotocol(): string {
    return this.negotiatedSubprotocol;
  }

  /** Return the most recent `eventId` received for `topic`. */
  getLastEventId(topic: string): string | null {
    return this.lastEventIds.get(topic) ?? null;
  }

  /** Subscribe to `topic`. Lazy-connects on first subscription unless `autoConnect: false`, and returns an unsubscribe closure. */
  subscribe<T = unknown>(topic: string, callback: TopicCallback<T>, options?: WebSocketSubscribeOptions): () => void {
    if (this.options.onBinaryMessage) {
      throw new TypeError("Binary WebSocket connections operate on an explicitly bound route");
    }
    const autoConnect = options?.autoConnect ?? true;
    const autoClose = options?.autoClose ?? true;
    let subs = this.subscriptions.get(topic);
    const isNewTopic = !subs;
    if (!subs) {
      subs = new Set();
      this.subscriptions.set(topic, subs);
    }
    const wrapped: TopicCallback = (data, frame) => {
      callback(data as T, frame as PubSubWireFrame<T>);
    };
    subs.add(wrapped);

    if (!this.ws) {
      if (autoConnect) {
        this.connect();
      }
    } else if (this.connected && isNewTopic) {
      this.sendSubscribeFrame(topic);
    }

    return () => {
      const current = this.subscriptions.get(topic);
      if (!current) return;
      current.delete(wrapped);
      if (current.size === 0) {
        this.subscriptions.delete(topic);
        this.lastEventIds.delete(topic);
        if (this.connected) {
          this.sendFrame({ type: "unsubscribe", topic, channels: [topic] });
        }
      }
      if (autoClose && this.subscriptions.size === 0) {
        this.close();
      }
    };
  }

  /** Publish `data` to `topic` with an optional `idempotencyKey`. Return `false` when disconnected or in binary mode. */
  publish<T = unknown>(topic: string, data: T, idempotencyKey?: string): boolean {
    return this.sendFrame({
      type: "publish",
      topic,
      channel: topic,
      data,
      ...(idempotencyKey ? { idempotencyKey } : {}),
    });
  }

  /** Explicitly open the WebSocket connection. */
  connect(): void {
    if (!this.options.connectSocket && typeof WebSocket === "undefined") return;
    if (this.attempt || this.reconnectPending) return;

    this.manuallyClosed = false;
    const attempt: ConnectionAttempt = {
      controller: new AbortController(),
      timeout: null,
      frameDecodeQueue: Promise.resolve(),
      pendingFrameDecodes: 0,
    };
    this.attempt = attempt;
    const managed = this.options.getAuthTicket || this.options.connectSocket;
    const timeoutMs = this.options.connectTimeoutMs ?? DEFAULT_CONNECT_TIMEOUT_MS;
    attempt.timeout = setTimeout(() => this.failAttempt(attempt), timeoutMs);
    if (managed) {
      void this.openManaged(attempt)
        .then((socket) => {
          if (socket) this.attachSocket(attempt, socket);
          else this.endAttempt(attempt);
        })
        .catch((error: unknown) => {
          if (this.attempt === attempt) this.options.onError?.(error);
          this.failAttempt(attempt);
        });
      return;
    }
    try {
      this.attachSocket(attempt, this.openBrowserSocket(this.options.protocols));
    } catch (error) {
      this.options.onError?.(error);
      this.failAttempt(attempt);
    }
  }

  /** Send a binary frame on the active connection. Return false if disconnected. */
  sendBinary(frame: WebSocketBinaryFrame): boolean {
    const ws = this.ws;
    if (!this.connected || ws?.readyState !== WS_OPEN) return false;
    ws.send(frame);
    return true;
  }

  /** Close the WebSocket connection and stop reconnection and heartbeat timers. */
  close(): void {
    this.manuallyClosed = true;
    this.reconnect.cancel();
    this.reconnectPending = false;
    if (this.attempt) {
      this.endAttempt(this.attempt, 1000);
    }
  }

  private async openManaged(attempt: ConnectionAttempt): Promise<WebSocketConnection | null> {
    const { signal } = attempt.controller;
    let protocols = this.options.protocols;
    const headers: Record<string, string> = {};
    if (this.options.getAuthTicket) {
      const ticket = await this.options.getAuthTicket(signal);
      assertNotAborted(signal);
      if (ticket === null) return null;
      const ticketProtocol = formatTicketSubprotocol(ticket);
      if (ticketProtocol === null) {
        if (this.attempt === attempt) {
          this.options.onError?.(new TypeError("Invalid WebSocket auth ticket format"));
        }
        return null;
      }
      const accepted = applicationProtocols(protocols);
      if (!accepted.includes(LIVESTATE_SUBPROTOCOL)) accepted.push(LIVESTATE_SUBPROTOCOL);
      protocols = [...accepted, ticketProtocol];
    } else if (this.options.getAccessToken) {
      const token = await this.options.getAccessToken(signal);
      assertNotAborted(signal);
      if (token === null) return null;
      if (typeof token !== "string" || !token || !/^[A-Za-z0-9._~+/-]+=*$/.test(token)) {
        if (this.attempt === attempt) {
          this.options.onError?.(new TypeError("Invalid WebSocket access token format"));
        }
        return null;
      }
      headers.Authorization = `Bearer ${token}`;
    }
    if (this.options.connectSocket) {
      return this.options.connectSocket(this.url, { protocols, headers, signal, redirect: "error" });
    }
    return this.openBrowserSocket(protocols);
  }

  private openBrowserSocket(protocols?: string | string[]): WebSocket {
    return protocols === undefined ? new WebSocket(this.url) : new WebSocket(this.url, protocols);
  }

  private attachSocket(attempt: ConnectionAttempt, socket: WebSocketConnection): void {
    if (this.attempt !== attempt) {
      closeSocket(socket, 1000);
      return;
    }
    this.ws = socket;
    if (this.options.onBinaryMessage) socket.binaryType = "arraybuffer";
    const onOpen = () => {
      if (this.attempt !== attempt || this.connected) return;
      const protocol = socket.protocol;
      const invalidTicketProtocol =
        this.options.getAuthTicket &&
        protocol !== LIVESTATE_SUBPROTOCOL &&
        !applicationProtocols(this.options.protocols).includes(protocol);
      if (protocol.startsWith(TICKET_SUBPROTOCOL_PREFIX) || invalidTicketProtocol) {
        this.options.onError?.(new Error(`Invalid WebSocket negotiated subprotocol: ${protocol || "(none)"}`));
        this.endAttempt(attempt, 1000);
        return;
      }
      this.clearTimeout(attempt);
      this.reconnect.opened();
      this.negotiatedSubprotocol = protocol;
      this.connected = true;
      this.lastInboundAt = 0;
      if (this.options.onBinaryMessage) {
        if (this.options.binaryHeartbeat) this.startHeartbeat(attempt);
      } else {
        this.startHeartbeat(attempt);
        for (const topic of this.subscriptions.keys()) {
          this.sendSubscribeFrame(topic);
        }
      }
      this.options.onConnectionChange?.(true);
    };
    socket.onopen = onOpen;
    socket.onmessage = (event) => {
      if (this.attempt !== attempt || !this.connected) return;
      this.lastInboundAt = Date.now();
      if (this.heartbeatTimeoutTimer !== null) this.resetHeartbeatTimeout(attempt);
      if (this.options.onBinaryMessage) {
        this.handleBinaryFrame(attempt, event.data);
      } else {
        this.handleIncomingMessage(event.data);
      }
    };
    socket.onclose = (event) => {
      if (
        this.endAttempt(attempt, undefined, { code: event.code, reason: event.reason ?? "" }) &&
        event.code !== 1000 &&
        this.shouldAutoReconnect()
      ) {
        this.scheduleReconnect();
      }
    };
    socket.onerror = (event) => {
      if (this.attempt !== attempt) return;
      this.options.onError?.(event);
      this.failAttempt(attempt);
    };
    if (socket.readyState === WS_OPEN) onOpen();
    else if (socket.readyState === WS_CLOSED) this.failAttempt(attempt);
  }

  private handleBinaryFrame(attempt: ConnectionAttempt, data: unknown): void {
    const onBinaryMessage = this.options.onBinaryMessage;
    if (!onBinaryMessage) return;
    const isBuffer = data instanceof ArrayBuffer || ArrayBuffer.isView(data);
    const isBlob = typeof Blob !== "undefined" && data instanceof Blob;
    if (!isBuffer && !isBlob) return;
    if (!isBlob && attempt.pendingFrameDecodes === 0) {
      try {
        onBinaryMessage(data as WebSocketBinaryFrame);
      } catch (error) {
        this.options.onError?.(error);
      }
      return;
    }
    const run = async (): Promise<void> => {
      if (this.attempt !== attempt || !this.connected) return;
      if (isBlob) {
        let buffer: ArrayBuffer;
        try {
          buffer = await data.arrayBuffer();
        } catch (error) {
          if (this.attempt === attempt && this.connected) {
            this.options.onError?.(error);
          }
          return;
        }
        if (this.attempt !== attempt || !this.connected) return;
        try {
          onBinaryMessage(buffer);
        } catch (error) {
          this.options.onError?.(error);
        }
        return;
      }
      try {
        onBinaryMessage(data as WebSocketBinaryFrame);
      } catch (error) {
        this.options.onError?.(error);
      }
    };
    const chained = attempt.pendingFrameDecodes > 0 ? attempt.frameDecodeQueue.then(run) : run();
    attempt.pendingFrameDecodes += 1;
    attempt.frameDecodeQueue = chained.finally(() => {
      attempt.pendingFrameDecodes -= 1;
    });
  }

  private clearTimeout(attempt: ConnectionAttempt): void {
    if (attempt.timeout !== null) {
      clearTimeout(attempt.timeout);
      attempt.timeout = null;
    }
  }

  private endAttempt(
    attempt: ConnectionAttempt,
    closeCode?: number,
    closeEvent?: { code: number; reason: string },
  ): boolean {
    if (this.attempt !== attempt) return false;
    this.attempt = null;
    this.clearTimeout(attempt);
    this.reconnect.closed();
    this.stopHeartbeat();
    const socket = this.ws;
    this.ws = null;
    const wasConnected = this.connected;
    this.connected = false;
    this.negotiatedSubprotocol = "";
    if (socket) {
      socket.onopen = null;
      socket.onmessage = null;
      socket.onclose = null;
      socket.onerror = null;
      if (closeCode !== undefined) closeSocket(socket, closeCode);
    }
    attempt.controller.abort();
    if (wasConnected) this.options.onConnectionChange?.(false);
    if (closeEvent) {
      this.options.onClose?.(closeEvent);
    } else if (socket && closeCode !== undefined) {
      this.options.onClose?.({ code: closeCode, reason: "" });
    }
    return true;
  }

  private shouldAutoReconnect(): boolean {
    return Boolean(
      this.subscriptions.size > 0 ||
        this.options.onBinaryMessage ||
        this.options.getAuthTicket ||
        this.options.connectSocket,
    );
  }

  private failAttempt(attempt: ConnectionAttempt): void {
    if (this.endAttempt(attempt, 1000) && this.shouldAutoReconnect()) {
      this.scheduleReconnect();
    }
  }

  private scheduleReconnect(): void {
    if (this.manuallyClosed || this.attempt || this.reconnectPending) return;
    this.reconnectPending = this.reconnect.schedule(() => {
      this.reconnectPending = false;
      this.connect();
    });
    if (!this.reconnectPending) {
      this.options.onReconnectExhausted?.();
    }
  }

  private sendSubscribeFrame(topic: string): void {
    const lastEventId = this.lastEventIds.get(topic) ?? null;
    this.sendFrame({
      type: "subscribe",
      topic,
      channels: [topic],
      lastEventId,
    });
  }

  private sendFrame(frame: PubSubWireFrame): boolean {
    if (!this.connected || this.ws?.readyState !== WS_OPEN || this.options.onBinaryMessage) {
      return false;
    }
    this.ws.send(JSON.stringify(frame));
    return true;
  }

  private handleIncomingMessage(raw: unknown): void {
    if (typeof raw !== "string") return;
    let frame: PubSubWireFrame;
    try {
      frame = JSON.parse(raw) as PubSubWireFrame;
    } catch {
      return;
    }
    if (!frame || typeof frame !== "object" || typeof frame.type !== "string") return;

    if (frame.type === "ping") {
      this.sendFrame({ type: "pong" });
      return;
    }
    if (frame.type === "pong") {
      return;
    }
    if (frame.type === "ack") {
      try {
        this.options.onAck?.(frame);
      } catch (error) {
        this.options.onError?.(error);
      }
      return;
    }
    if (frame.type === "error") {
      this.options.onError?.(new Error("WebSocket server error", { cause: frame }));
      return;
    }

    if (this.seenIdempotencyKeys.isDuplicateKey(frame.idempotencyKey)) {
      return;
    }

    const topic = frame.topic ?? frame.channel;
    if (!topic) return;

    const callbacks = this.subscriptions.get(topic);
    if (!callbacks) return;

    if (frame.eventId !== undefined && frame.eventId !== null) {
      this.lastEventIds.set(topic, String(frame.eventId));
    }
    for (const cb of callbacks) {
      try {
        cb(frame.data, frame);
      } catch (error) {
        this.options.onError?.(error);
      }
    }
  }

  /** Start the liveness interval and timeout. Binary mode probes only after an interval with no inbound frame. */
  private startHeartbeat(attempt: ConnectionAttempt): void {
    this.stopHeartbeat();
    this.resetHeartbeatTimeout(attempt);
    const probe = this.options.onBinaryMessage ? this.options.binaryHeartbeat : undefined;
    let previousTickAt = Date.now();
    this.heartbeatIntervalTimer = setInterval(() => {
      const quiet = this.lastInboundAt < previousTickAt;
      previousTickAt = Date.now();
      if (!probe) {
        this.sendFrame({ type: "ping" });
        return;
      }
      if (!quiet || this.ws?.readyState !== WS_OPEN) return;
      try {
        this.sendBinary(probe());
      } catch {
        this.failAttempt(attempt);
      }
    }, this.heartbeatIntervalMs);
  }

  /** Restart the timeout that ends `attempt` locally with code 4000 and schedules a reconnect. */
  private resetHeartbeatTimeout(attempt: ConnectionAttempt): void {
    if (this.heartbeatTimeoutTimer !== null) {
      clearTimeout(this.heartbeatTimeoutTimer);
    }
    this.heartbeatTimeoutTimer = setTimeout(() => {
      this.heartbeatTimeoutTimer = null;
      if (this.endAttempt(attempt, 4000)) this.scheduleReconnect();
    }, this.heartbeatTimeoutMs);
  }

  private stopHeartbeat(): void {
    if (this.heartbeatIntervalTimer !== null) {
      clearInterval(this.heartbeatIntervalTimer);
      this.heartbeatIntervalTimer = null;
    }
    if (this.heartbeatTimeoutTimer !== null) {
      clearTimeout(this.heartbeatTimeoutTimer);
      this.heartbeatTimeoutTimer = null;
    }
  }
}

function formatTicketSubprotocol(ticket: unknown): string | null {
  if (typeof ticket !== "string" || ticket.length === 0 || ticket.length > 512) {
    return null;
  }
  if (ticket.startsWith(TICKET_SUBPROTOCOL_PREFIX)) {
    if (ticket.startsWith(`${TICKET_SUBPROTOCOL_PREFIX}${TICKET_SUBPROTOCOL_PREFIX}`)) {
      return null;
    }
    return PREFIXED_TICKET_RE.test(ticket) ? ticket : null;
  }
  return RAW_TICKET_RE.test(ticket) ? `${TICKET_SUBPROTOCOL_PREFIX}${ticket}` : null;
}

function applicationProtocols(protocols?: string | string[]): string[] {
  return typeof protocols === "string" ? [protocols] : (protocols?.slice() ?? []);
}

function validateAuthTarget(url: string, options: WebSocketClientOptions): string {
  const target = new URL(url, globalThis.location?.href);
  target.protocol = toWebSocketProtocol(target.protocol);
  const loopback = LOOPBACK_HOSTS.has(target.hostname);
  if (
    target.username ||
    target.password ||
    target.hash ||
    (target.protocol !== "wss:" && !(target.protocol === "ws:" && loopback && options.allowInsecureLoopback))
  ) {
    throw new TypeError("Authenticated WebSockets require WSS or explicitly enabled loopback WS");
  }
  const httpOrigin = `${target.protocol === "wss:" ? "https:" : "http:"}//${target.host}`;
  if (options.authOrigin !== undefined && new URL(options.authOrigin).origin !== httpOrigin) {
    throw new TypeError("Authenticated WebSockets require the configured HTTP API origin");
  }
  return target.href;
}

function closeSocket(socket: WebSocketConnection, code: number): void {
  if (socket.readyState === WS_CLOSING || socket.readyState === WS_CLOSED) return;
  try {
    socket.close(code);
  } catch {
    // The native adapter can race its own connection teardown.
  }
}
