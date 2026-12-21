import { rpcObject } from "../agent/json";
import {
  decodeSocketPayload,
  extractRpcError,
  isValidRequestId,
  normalizePermissionOutcome,
  parsePermissionRequest,
  parseSessionUpdate,
  requestKey,
} from "./parsers";
import {
  ACPClientError,
  type ACPFilesystemHandler,
  type ACPPermissionHandler,
  type ACPPermissionOutcome,
  type ACPProtocolErrorHandler,
  type ACPReadTextFileParams,
  type ACPSessionUpdate,
  type ACPTerminalCreateParams,
  type ACPTerminalHandler,
  type ACPUpdateHandler,
  JSONRPC_INTERNAL_ERROR,
  JSONRPC_INVALID_PARAMS,
  JSONRPC_INVALID_REQUEST,
  JSONRPC_METHOD_NOT_FOUND,
  JSONRPC_PARSE_ERROR,
  type PendingRequest,
  type RequestId,
} from "./types";

function isPromiseLike(value: unknown): value is PromiseLike<void> {
  return (
    value !== null &&
    (typeof value === "object" || typeof value === "function") &&
    typeof (value as { then?: unknown }).then === "function"
  );
}

export interface ReverseRpcHost {
  readonly isClosed: () => boolean;
  readonly takePending: (key: string) => PendingRequest | undefined;
  readonly sendSuccessReply: (id: RequestId, result: unknown) => void;
  readonly sendErrorReply: (id: RequestId | null, code: number, message: string, data?: unknown) => void;
  readonly getPermissionHandler: () => ACPPermissionHandler | null;
  readonly getFilesystemHandler: () => ACPFilesystemHandler | undefined;
  readonly getTerminalHandler: () => ACPTerminalHandler | undefined;
  readonly getUpdateHandlers: (sessionId: string) => readonly ACPUpdateHandler[];
  readonly onProtocolError?: ACPProtocolErrorHandler;
}

const MAX_PENDING_NOTIFICATIONS = 256;
const NOTIFICATION_WAIT_TIMEOUT_MS = 5_000;

export class ACPReverseRpcDispatcher {
  private frameDecodeQueue: Promise<void> = Promise.resolve();
  private pendingFrameDecodes = 0;
  private notificationChain: Promise<void> = Promise.resolve();
  private pendingSlots = 0;
  private unfinishedNotifications = 0;
  private generation = 0;
  private readonly activeTimers = new Set<ReturnType<typeof setTimeout>>();
  private readonly releaseWaiters = new Set<() => void>();

  constructor(private readonly host: ReverseRpcHost) {}

  reset(): void {
    this.generation += 1;
    for (const timer of this.activeTimers) {
      clearTimeout(timer);
    }
    this.activeTimers.clear();
    const waiters = Array.from(this.releaseWaiters);
    this.releaseWaiters.clear();
    for (const release of waiters) {
      release();
    }
    this.notificationChain = Promise.resolve();
    this.pendingSlots = 0;
    this.unfinishedNotifications = 0;
  }

  private waitBounded(barrier: Promise<void>, onTimeout?: () => void): Promise<void> {
    return new Promise<void>((resolve) => {
      let done = false;
      let timer: ReturnType<typeof setTimeout> | undefined;
      const finish = (): void => {
        if (done) return;
        done = true;
        if (timer !== undefined) {
          clearTimeout(timer);
          this.activeTimers.delete(timer);
          timer = undefined;
        }
        this.releaseWaiters.delete(finish);
        resolve();
      };
      this.releaseWaiters.add(finish);
      timer = setTimeout(() => {
        if (done) return;
        onTimeout?.();
        finish();
      }, NOTIFICATION_WAIT_TIMEOUT_MS);
      this.activeTimers.add(timer);
      void barrier.then(finish, finish);
    });
  }

  async waitForNotificationQueue(): Promise<void> {
    if (this.pendingSlots === 0) {
      return;
    }
    const barrier = this.notificationChain;
    await this.waitBounded(barrier);
  }

  reportProtocolError(code: number, message: string, replyId: RequestId | null = null): void {
    this.host.sendErrorReply(replyId, code, message);
    this.host.onProtocolError?.(new ACPClientError(message, { code }));
  }

  handleRawMessage(rawData: unknown): void {
    const isBlob = typeof Blob !== "undefined" && rawData instanceof Blob;
    if (!isBlob && this.pendingFrameDecodes === 0) {
      this.processDecodedPayload(decodeSocketPayload(rawData));
      return;
    }
    const run = async (): Promise<void> => {
      if (this.host.isClosed()) {
        return;
      }
      if (isBlob) {
        try {
          const buffer = await rawData.arrayBuffer();
          if (this.host.isClosed()) {
            return;
          }
          this.processDecodedPayload(decodeSocketPayload(buffer));
        } catch {
          if (!this.host.isClosed()) {
            this.reportProtocolError(JSONRPC_PARSE_ERROR, "Failed to decode binary Blob frame");
          }
        }
        return;
      }
      this.processDecodedPayload(decodeSocketPayload(rawData));
    };
    const chained = this.pendingFrameDecodes > 0 ? this.frameDecodeQueue.then(run, run) : run();
    this.pendingFrameDecodes += 1;
    this.frameDecodeQueue = chained
      .catch(() => undefined)
      .finally(() => {
        this.pendingFrameDecodes -= 1;
      });
  }

  processDecodedPayload(text: string | null): void {
    if (text === null) {
      this.reportProtocolError(JSONRPC_PARSE_ERROR, "Unsupported non-text ACP frame");
      return;
    }
    const trimmed = text.trim();
    if (!trimmed) {
      return;
    }

    let parsed: unknown;
    try {
      parsed = JSON.parse(trimmed);
    } catch {
      this.reportProtocolError(JSONRPC_PARSE_ERROR, "Parse error");
      return;
    }

    if (Array.isArray(parsed)) {
      this.reportProtocolError(JSONRPC_INVALID_REQUEST, "JSON-RPC batch requests are not supported by ACP");
      return;
    }
    if (!rpcObject(parsed)) {
      this.reportProtocolError(JSONRPC_INVALID_REQUEST, "Invalid Request");
      return;
    }
    if (parsed.jsonrpc !== undefined && parsed.jsonrpc !== "2.0") {
      this.reportProtocolError(JSONRPC_INVALID_REQUEST, "Invalid Request: unsupported jsonrpc version");
      return;
    }

    if (!("method" in parsed) && ("result" in parsed || "error" in parsed)) {
      this.handleInboundResponse(parsed);
      return;
    }

    this.handleInboundCallOrNotification(parsed);
  }

  private handleInboundResponse(frame: Record<string, unknown>): void {
    const rawId = frame.id;
    if (!isValidRequestId(rawId)) {
      if ("error" in frame && frame.error !== undefined) {
        this.host.onProtocolError?.(extractRpcError(frame.error));
      } else {
        this.host.onProtocolError?.(
          new ACPClientError("Invalid response: id must be a string or integer", { code: JSONRPC_INVALID_REQUEST }),
        );
      }
      return;
    }

    const key = requestKey(rawId);
    const gen = this.generation;
    const settle = () => {
      if (gen !== this.generation || this.host.isClosed()) {
        return;
      }
      const pending = this.host.takePending(key);
      if (!pending) {
        return;
      }
      if ("error" in frame && frame.error !== null && frame.error !== undefined) {
        pending.reject(extractRpcError(frame.error));
      } else {
        pending.resolve(frame.result);
      }
    };

    if (this.pendingSlots === 0) {
      settle();
    } else {
      const barrier = this.notificationChain;
      void this.waitBounded(barrier).then(settle);
    }
  }

  private handleInboundCallOrNotification(frame: Record<string, unknown>): void {
    const method = frame.method;
    const hasId = "id" in frame;
    const rawId = frame.id;

    if (hasId && !isValidRequestId(rawId)) {
      this.reportProtocolError(JSONRPC_INVALID_REQUEST, "Invalid Request: request id must be a string or integer");
      return;
    }

    const replyId: RequestId | null = hasId && isValidRequestId(rawId) ? rawId : null;

    if (typeof method !== "string" || method.length === 0) {
      this.reportProtocolError(JSONRPC_INVALID_REQUEST, "Invalid Request: missing method", replyId);
      return;
    }

    const rawParams = frame.params;
    let params: Record<string, unknown>;
    if (rawParams === undefined || rawParams === null) {
      params = {};
    } else if (rpcObject(rawParams)) {
      params = rawParams;
    } else {
      this.reportProtocolError(JSONRPC_INVALID_PARAMS, "Invalid params: expected JSON object", replyId);
      return;
    }

    if (replyId === null) {
      this.enqueueNotification(method, params);
      return;
    }

    void this.handleServerRequest(replyId, method, params);
  }

  private enqueueNotification(method: string, params: Record<string, unknown>): void {
    if (method !== "session/update") {
      return;
    }
    const sessionId = typeof params.sessionId === "string" ? params.sessionId : "";
    const update = parseSessionUpdate(params.update);
    if (!update) {
      return;
    }

    if (this.unfinishedNotifications >= MAX_PENDING_NOTIFICATIONS) {
      this.host.onProtocolError?.(
        new ACPClientError("ACP session/update notification queue limit exceeded", { code: JSONRPC_INTERNAL_ERROR }),
      );
      return;
    }

    if (this.pendingSlots === 0) {
      const pending = this.dispatchSessionUpdate(sessionId, update);
      if (!pending) {
        return;
      }
      this.unfinishedNotifications += 1;
      this.trackActiveNotification(pending);
      return;
    }

    this.unfinishedNotifications += 1;
    this.queueOrderedNotification(sessionId, update);
  }

  private trackActiveNotification(pending: Promise<void>): void {
    const gen = this.generation;
    this.pendingSlots += 1;
    const slot = this.waitBounded(pending, () => {
      if (gen === this.generation && !this.host.isClosed()) {
        this.host.onProtocolError?.(
          new ACPClientError("ACP session/update handler timed out", { code: JSONRPC_INTERNAL_ERROR }),
        );
      }
    }).finally(() => {
      if (gen === this.generation) {
        this.pendingSlots = Math.max(0, this.pendingSlots - 1);
      }
    });
    this.notificationChain = slot.catch(() => undefined);
    void pending.then(
      () => {
        if (gen === this.generation) {
          this.unfinishedNotifications = Math.max(0, this.unfinishedNotifications - 1);
        }
      },
      () => {
        if (gen === this.generation) {
          this.unfinishedNotifications = Math.max(0, this.unfinishedNotifications - 1);
        }
      },
    );
  }

  private queueOrderedNotification(sessionId: string, update: ACPSessionUpdate): void {
    const gen = this.generation;
    const prev = this.notificationChain;
    this.pendingSlots += 1;
    let releaseSlot!: () => void;
    const slot = new Promise<void>((resolve) => {
      releaseSlot = resolve;
    });
    this.notificationChain = slot.catch(() => undefined);

    let slotReleased = false;
    const finishSlot = (): void => {
      if (slotReleased) return;
      slotReleased = true;
      this.releaseWaiters.delete(finishSlot);
      if (gen === this.generation) {
        this.pendingSlots = Math.max(0, this.pendingSlots - 1);
      }
      releaseSlot();
    };
    this.releaseWaiters.add(finishSlot);

    const runQueued = (): void => {
      if (gen !== this.generation || this.host.isClosed()) {
        finishSlot();
        return;
      }
      let pending: void | Promise<void>;
      try {
        pending = this.dispatchSessionUpdate(sessionId, update);
      } catch (error) {
        this.reportUpdateHandlerError(error);
        if (gen === this.generation) {
          this.unfinishedNotifications = Math.max(0, this.unfinishedNotifications - 1);
        }
        finishSlot();
        return;
      }
      if (!pending) {
        if (gen === this.generation) {
          this.unfinishedNotifications = Math.max(0, this.unfinishedNotifications - 1);
        }
        finishSlot();
        return;
      }
      void this.waitBounded(pending, () => {
        if (gen === this.generation && !this.host.isClosed()) {
          this.host.onProtocolError?.(
            new ACPClientError("ACP session/update handler timed out", { code: JSONRPC_INTERNAL_ERROR }),
          );
        }
      }).then(finishSlot, finishSlot);
      void pending.then(
        () => {
          if (gen === this.generation) {
            this.unfinishedNotifications = Math.max(0, this.unfinishedNotifications - 1);
          }
        },
        () => {
          if (gen === this.generation) {
            this.unfinishedNotifications = Math.max(0, this.unfinishedNotifications - 1);
          }
        },
      );
    };
    void prev.then(runQueued, runQueued);
  }

  private dispatchSessionUpdate(sessionId: string, update: ACPSessionUpdate): void | Promise<void> {
    const handlers = this.host.getUpdateHandlers(sessionId);
    for (let i = 0; i < handlers.length; i++) {
      const handler = handlers[i];
      if (!handler) continue;
      try {
        const outcome = handler(update, sessionId);
        if (isPromiseLike(outcome)) {
          return Promise.resolve(outcome)
            .catch((error: unknown) => this.reportUpdateHandlerError(error))
            .then(() => this.runRemainingHandlersAsync(handlers, i + 1, sessionId, update));
        }
      } catch (error) {
        this.reportUpdateHandlerError(error);
      }
    }
  }

  private async runRemainingHandlersAsync(
    handlers: readonly ACPUpdateHandler[],
    start: number,
    sessionId: string,
    update: ACPSessionUpdate,
  ): Promise<void> {
    for (let i = start; i < handlers.length; i++) {
      try {
        await handlers[i]?.(update, sessionId);
      } catch (error) {
        this.reportUpdateHandlerError(error);
      }
    }
  }

  private reportUpdateHandlerError(error: unknown): void {
    const failure =
      error instanceof ACPClientError
        ? error
        : new ACPClientError(error instanceof Error ? error.message : String(error), { code: JSONRPC_INTERNAL_ERROR });
    this.host.onProtocolError?.(failure);
  }

  private async handleServerRequest(id: RequestId, method: string, params: Record<string, unknown>): Promise<void> {
    switch (method) {
      case "session/request_permission":
        await this.handlePermissionRequest(id, params);
        return;
      case "fs/read_text_file":
        await this.handleReadTextFile(id, params);
        return;
      case "fs/write_text_file":
        await this.handleWriteTextFile(id, params);
        return;
      case "terminal/create":
        await this.handleTerminalCreate(id, params);
        return;
      case "terminal/output":
      case "terminal/wait_for_exit":
      case "terminal/kill":
      case "terminal/release":
        await this.handleTerminalCommand(id, method, params);
        return;
      default:
        this.host.sendErrorReply(id, JSONRPC_METHOD_NOT_FOUND, `Unsupported client RPC method: ${method}`);
    }
  }

  private async handlePermissionRequest(id: RequestId, params: Record<string, unknown>): Promise<void> {
    const request = parsePermissionRequest(params);
    if (!request) {
      this.host.sendErrorReply(id, JSONRPC_INVALID_PARAMS, "Invalid session/request_permission params");
      return;
    }

    let outcome: ACPPermissionOutcome = { outcome: "cancelled" };
    const permissionHandler = this.host.getPermissionHandler();
    if (permissionHandler) {
      try {
        const result = await permissionHandler(request);
        outcome = normalizePermissionOutcome(result);
      } catch {
        outcome = { outcome: "cancelled" };
      }
    }

    const wireOutcome: Record<string, unknown> = { outcome: outcome.outcome };
    if (outcome.outcome === "selected" && outcome.optionId) {
      wireOutcome.optionId = outcome.optionId;
    }
    this.host.sendSuccessReply(id, { outcome: wireOutcome });
  }

  private async runClientRpc(id: RequestId, execute: () => Promise<unknown>): Promise<void> {
    try {
      const result = await execute();
      this.host.sendSuccessReply(id, result);
    } catch (error) {
      const code = error instanceof ACPClientError && error.code !== undefined ? error.code : JSONRPC_INTERNAL_ERROR;
      const message = error instanceof Error ? error.message : String(error);
      this.host.sendErrorReply(id, code, message, error instanceof ACPClientError ? error.data : undefined);
    }
  }

  private async handleReadTextFile(id: RequestId, params: Record<string, unknown>): Promise<void> {
    const handler = this.host.getFilesystemHandler();
    const readTextFile = handler?.readTextFile;
    if (!handler || typeof readTextFile !== "function") {
      this.host.sendErrorReply(id, JSONRPC_METHOD_NOT_FOUND, "Unsupported client RPC method: fs/read_text_file");
      return;
    }
    if (typeof params.path !== "string" || params.path.length === 0) {
      this.host.sendErrorReply(
        id,
        JSONRPC_INVALID_PARAMS,
        "Invalid fs/read_text_file params: path must be a non-empty string",
      );
      return;
    }
    if (
      params.line !== undefined &&
      params.line !== null &&
      (typeof params.line !== "number" || !Number.isInteger(params.line))
    ) {
      this.host.sendErrorReply(id, JSONRPC_INVALID_PARAMS, "Invalid fs/read_text_file params: line must be an integer");
      return;
    }
    if (
      params.limit !== undefined &&
      params.limit !== null &&
      (typeof params.limit !== "number" || !Number.isInteger(params.limit))
    ) {
      this.host.sendErrorReply(
        id,
        JSONRPC_INVALID_PARAMS,
        "Invalid fs/read_text_file params: limit must be an integer",
      );
      return;
    }
    const readParams: ACPReadTextFileParams = {
      sessionId: typeof params.sessionId === "string" ? params.sessionId : "",
      path: params.path,
    };
    if (typeof params.line === "number") {
      readParams.line = params.line;
    }
    if (typeof params.limit === "number") {
      readParams.limit = params.limit;
    }
    await this.runClientRpc(id, async () => {
      const outcome = await readTextFile.call(handler, readParams);
      const content = typeof outcome === "string" ? outcome : outcome.content;
      return { content };
    });
  }

  private async handleWriteTextFile(id: RequestId, params: Record<string, unknown>): Promise<void> {
    const handler = this.host.getFilesystemHandler();
    if (!handler || typeof handler.writeTextFile !== "function") {
      this.host.sendErrorReply(id, JSONRPC_METHOD_NOT_FOUND, "Unsupported client RPC method: fs/write_text_file");
      return;
    }
    if (typeof params.path !== "string" || params.path.length === 0 || typeof params.content !== "string") {
      this.host.sendErrorReply(id, JSONRPC_INVALID_PARAMS, "Invalid fs/write_text_file params");
      return;
    }
    const writeTextFile = handler.writeTextFile;
    const sessionId = typeof params.sessionId === "string" ? params.sessionId : "";
    const path = params.path;
    const content = params.content;
    await this.runClientRpc(id, async () => {
      await writeTextFile.call(handler, { sessionId, path, content });
      return {};
    });
  }

  private async handleTerminalCreate(id: RequestId, params: Record<string, unknown>): Promise<void> {
    const handler = this.host.getTerminalHandler();
    if (!handler || typeof handler.create !== "function") {
      this.host.sendErrorReply(id, JSONRPC_METHOD_NOT_FOUND, "Unsupported client RPC method: terminal/create");
      return;
    }
    if (typeof params.command !== "string" || params.command.length === 0) {
      this.host.sendErrorReply(
        id,
        JSONRPC_INVALID_PARAMS,
        "Invalid terminal/create params: command must be a non-empty string",
      );
      return;
    }
    if (params.args !== undefined && params.args !== null && !Array.isArray(params.args)) {
      this.host.sendErrorReply(id, JSONRPC_INVALID_PARAMS, "Invalid terminal/create params: args must be an array");
      return;
    }
    const createParams: ACPTerminalCreateParams = {
      sessionId: typeof params.sessionId === "string" ? params.sessionId : "",
      command: params.command,
    };
    if (Array.isArray(params.args)) {
      createParams.args = params.args.map((entry) => String(entry));
    }
    if (typeof params.cwd === "string") {
      createParams.cwd = params.cwd;
    }
    if (Array.isArray(params.env)) {
      createParams.env = params.env.filter(
        (entry): entry is { name: string; value: string } =>
          rpcObject(entry) && typeof entry.name === "string" && typeof entry.value === "string",
      );
    }
    if (typeof params.outputByteLimit === "number" && Number.isInteger(params.outputByteLimit)) {
      createParams.outputByteLimit = params.outputByteLimit;
    }
    const create = handler.create;
    await this.runClientRpc(id, async () => {
      const created = await create.call(handler, createParams);
      const terminalId = typeof created === "string" ? created : created.terminalId;
      return { terminalId };
    });
  }

  private async handleTerminalCommand(
    id: RequestId,
    method: "terminal/output" | "terminal/wait_for_exit" | "terminal/kill" | "terminal/release",
    params: Record<string, unknown>,
  ): Promise<void> {
    const handler = this.host.getTerminalHandler();
    const invoke = this.resolveTerminalInvoker(handler, method);
    if (!invoke) {
      this.host.sendErrorReply(id, JSONRPC_METHOD_NOT_FOUND, `Unsupported client RPC method: ${method}`);
      return;
    }
    if (typeof params.terminalId !== "string" || params.terminalId.length === 0) {
      this.host.sendErrorReply(
        id,
        JSONRPC_INVALID_PARAMS,
        `Invalid ${method} params: terminalId must be a non-empty string`,
      );
      return;
    }
    const callParams = {
      sessionId: typeof params.sessionId === "string" ? params.sessionId : "",
      terminalId: params.terminalId,
    };
    await this.runClientRpc(id, async () => {
      const outcome = await invoke(callParams);
      return outcome === undefined ? {} : outcome;
    });
  }

  private resolveTerminalInvoker(
    handler: ACPTerminalHandler | undefined,
    method: "terminal/output" | "terminal/wait_for_exit" | "terminal/kill" | "terminal/release",
  ): ((callParams: { sessionId: string; terminalId: string }) => unknown) | null {
    if (!handler) {
      return null;
    }
    switch (method) {
      case "terminal/output": {
        const fn = handler.output;
        return typeof fn === "function" ? (callParams) => fn.call(handler, callParams) : null;
      }
      case "terminal/wait_for_exit": {
        const fn = handler.waitForExit;
        return typeof fn === "function" ? (callParams) => fn.call(handler, callParams) : null;
      }
      case "terminal/kill": {
        const fn = handler.kill;
        return typeof fn === "function" ? (callParams) => fn.call(handler, callParams) : null;
      }
      case "terminal/release": {
        const fn = handler.release;
        return typeof fn === "function" ? (callParams) => fn.call(handler, callParams) : null;
      }
    }
  }
}
