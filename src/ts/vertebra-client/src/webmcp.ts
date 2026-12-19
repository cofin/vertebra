import { MCPClient, MCPClientError, type MCPClientOptions } from "./agent/index";
import { MCP_CONFIRMATION_REQUIRED_CODE, MCP_CONFIRMATION_TOKEN_META_KEY } from "./agent/mcp_protocol";
import { type CsrfFetchOptions, csrfFetch } from "./csrf";
import {
  assertNotAborted,
  combineSignals,
  forwardAbort,
  isRequestCompatibleSignal,
  raceWithAbort,
} from "./internal/abort";
import { isSingleSlashRelative } from "./internal/url";

export type WebMCPConfirmationMode = "auto" | "client" | "server";

export interface WebMCPToolDescriptor {
  name: string;
  title?: string;
  description: string;
  inputSchema: Record<string, unknown>;
  outputSchema?: Record<string, unknown>;
  endpoint?: string;
  requiresConfirmation?: boolean;
  annotations?: Record<string, unknown>;
}

export interface WebMCPManifest {
  protocolVersion: string;
  mcpEndpoint: string;
  confirmationEndpoint?: string | null;
  tools: WebMCPToolDescriptor[];
}

export interface WebMCPConfirmationRequest {
  readonly tool: WebMCPToolDescriptor;
  readonly args: Record<string, unknown>;
  readonly confirmationToken?: string;
  readonly reason?: string;
  readonly signal: AbortSignal;
  readonly requestUserInteraction?: BrowserModelContextExecuteOptions["requestUserInteraction"];
}

/** Thrown when the user, or a missing confirmation UI, declines a WebMCP tool call. */
export class WebMCPConfirmationDeclinedError extends Error {
  readonly tool: string;
  readonly confirmationToken?: string;

  constructor(tool: string, confirmationToken?: string) {
    super(`WebMCP tool call '${tool}' cancelled: user confirmation declined`);
    this.name = "WebMCPConfirmationDeclinedError";
    this.tool = tool;
    this.confirmationToken = confirmationToken;
  }
}

export type WebMCPConfirmationHandler = (request: WebMCPConfirmationRequest) => boolean | Promise<boolean>;

export interface WebMCPConfirmationDecisionContext {
  readonly token: string;
  readonly decision: "approve" | "reject";
  readonly tool: WebMCPToolDescriptor;
  readonly args: Record<string, unknown>;
  readonly endpoint: string;
  readonly signal?: AbortSignal;
  readonly reason?: string;
}

export type WebMCPConfirmationApprover = (context: WebMCPConfirmationDecisionContext) => void | Promise<void>;

export interface BrowserModelContextExecuteOptions {
  signal?: AbortSignal;
  requestUserInteraction?: (callback: () => Promise<boolean> | boolean) => Promise<boolean>;
}

export interface BrowserModelContextTool {
  name: string;
  title?: string;
  description: string;
  inputSchema: Record<string, unknown>;
  outputSchema?: Record<string, unknown>;
  annotations?: Record<string, unknown>;
  execute: (args: Record<string, unknown>, options?: BrowserModelContextExecuteOptions) => Promise<unknown>;
}

export interface BrowserModelContextRegisterOptions {
  signal?: AbortSignal;
}

export interface BrowserModelContext {
  registerTool?: (tool: BrowserModelContextTool, options?: BrowserModelContextRegisterOptions) => void | Promise<void>;
  unregisterTool?: (name: string) => void | Promise<void>;
}

export interface RegisterWebMCPOptions {
  manifestUrl?: string;
  fetchImpl?: typeof fetch;
  modelContext?: BrowserModelContext | null;
  headers?: Record<string, string>;
  trustedOrigins?: readonly string[];
  signal?: AbortSignal;
  onConfirm?: WebMCPConfirmationHandler;
  confirmationEndpoint?: string;
  confirmationMode?: WebMCPConfirmationMode;
  csrf?: CsrfFetchOptions | false;
  approveConfirmation?: WebMCPConfirmationApprover;
  mode?: MCPClientOptions["mode"];
  tokenProvider?: MCPClientOptions["tokenProvider"];
  credentials?: MCPClientOptions["credentials"];
  clientCapabilities?: MCPClientOptions["clientCapabilities"];
  inputHandlers?: MCPClientOptions["inputHandlers"];
}

export interface WebMCPRegistrationError {
  name: string;
  error: unknown;
}

export interface WebMCPRegistrationHandle {
  tools: BrowserModelContextTool[];
  errors: WebMCPRegistrationError[];
  dispose: () => void;
}

const DEFAULT_CONFIRMATION_ENDPOINT = "/agent/confirmations/{token}";
const VALID_CONFIRMATION_MODES: ReadonlySet<string> = new Set(["auto", "client", "server"]);
const activeContextRegistrations = new WeakMap<BrowserModelContext, Map<string, AbortController>>();

function resolveConfirmationMode(mode: WebMCPConfirmationMode | undefined): WebMCPConfirmationMode {
  const resolved = mode ?? "auto";
  if (typeof resolved !== "string" || !VALID_CONFIRMATION_MODES.has(resolved)) {
    throw new TypeError(
      `Invalid WebMCP confirmationMode '${String(resolved)}'; expected 'auto', 'client', or 'server'`,
    );
  }
  return resolved as WebMCPConfirmationMode;
}

function getBrowserModelContext(explicit?: BrowserModelContext | null): BrowserModelContext | null {
  if (explicit !== undefined) {
    return explicit;
  }
  const globalRecord = globalThis as Record<string, unknown>;
  const doc = globalRecord.document as { modelContext?: BrowserModelContext } | undefined;
  if (doc !== undefined && doc !== null && typeof doc === "object" && "modelContext" in doc && doc.modelContext) {
    return doc.modelContext;
  }
  if (typeof navigator !== "undefined" && "modelContext" in navigator) {
    return (navigator as unknown as { modelContext?: BrowserModelContext }).modelContext ?? null;
  }
  return null;
}

async function fetchWithCrossRealmSignal(
  fetchFn: typeof fetch,
  input: RequestInfo | URL,
  init: RequestInit,
  signal?: AbortSignal,
): Promise<Response> {
  assertNotAborted(signal);
  if (signal !== undefined && fetchFn === globalThis.fetch && !isRequestCompatibleSignal(signal)) {
    const { signal: _omitted, ...initWithoutSignal } = init;
    return raceWithAbort(fetchFn(input, initWithoutSignal), signal);
  }
  const resolvedInit: RequestInit = signal !== undefined ? { ...init, signal } : init;
  if (signal !== undefined && !isRequestCompatibleSignal(signal)) {
    return raceWithAbort(fetchFn(input, resolvedInit), signal);
  }
  return fetchFn(input, resolvedInit);
}

function isWebMCPManifest(value: WebMCPManifest | RegisterWebMCPOptions | undefined): value is WebMCPManifest {
  return value !== undefined && "tools" in value && Array.isArray((value as WebMCPManifest).tools);
}

function getGlobalLocationOrigin(): { readonly origin: string; readonly href: string } | null {
  if (typeof globalThis.location !== "object" || globalThis.location === null) {
    return null;
  }
  const { origin, href } = globalThis.location;
  if (typeof href === "string" && href !== "") {
    const parsedHref = parseHttpUrl(href);
    if (parsedHref !== null) {
      return { origin: parsedHref.origin, href: parsedHref.href };
    }
  }
  if (typeof origin === "string" && origin !== "" && origin !== "null") {
    const parsedOrigin = parseHttpUrl(origin);
    if (parsedOrigin !== null) {
      return { origin: parsedOrigin.origin, href: parsedOrigin.href };
    }
  }
  return null;
}

function parseHttpUrl(value: string): URL | null {
  try {
    const parsed = new URL(value);
    return parsed.protocol === "http:" || parsed.protocol === "https:" ? parsed : null;
  } catch {
    return null;
  }
}

function resolveHttpEndpoint(endpoint: string, locationInfo: { readonly href: string } | null): URL | null {
  const direct = parseHttpUrl(endpoint);
  if (direct !== null) {
    return direct;
  }
  if (locationInfo === null) {
    return null;
  }
  try {
    const resolved = new URL(endpoint, locationInfo.href);
    return resolved.protocol === "http:" || resolved.protocol === "https:" ? resolved : null;
  } catch {
    return null;
  }
}

interface ConfirmationEndpoint {
  readonly template: string;
  readonly source: "option" | "manifest" | "default";
  readonly manifestBase: URL | null;
}

function resolveConfirmationEndpoint(
  option: string | undefined,
  manifest: WebMCPManifest,
  manifestBase: URL | null,
): ConfirmationEndpoint {
  if (option !== undefined) {
    return { template: option, source: "option", manifestBase: null };
  }
  const advertised = manifest.confirmationEndpoint;
  if (typeof advertised === "string" && advertised.trim() !== "") {
    return { template: advertised, source: "manifest", manifestBase };
  }
  return { template: DEFAULT_CONFIRMATION_ENDPOINT, source: "default", manifestBase: null };
}

function resolveManifestConfirmationUrl(expanded: string, manifestBase: URL | null, resolvedMcp: URL | null): string {
  const reference = manifestBase ?? resolvedMcp;
  if (reference === null) {
    if (isSingleSlashRelative(expanded)) {
      return expanded;
    }
    throw new MCPClientError(
      `Refusing to post WebMCP confirmation to manifest-advertised endpoint '${expanded}' without a manifest or MCP endpoint origin to verify it against; configure confirmationEndpoint explicitly`,
    );
  }
  let resolved: URL;
  try {
    resolved = new URL(expanded, reference);
  } catch {
    throw new MCPClientError(`Invalid manifest-advertised WebMCP confirmation endpoint '${expanded}'`);
  }
  if (resolved.origin !== reference.origin) {
    throw new MCPClientError(
      `Refusing to post WebMCP confirmation to manifest-advertised origin '${resolved.origin}' outside '${reference.origin}'; configure confirmationEndpoint explicitly`,
    );
  }
  return resolved.href;
}

function resolveConfirmationUrl(endpoint: ConfirmationEndpoint, token: string, mcpEndpoint: string): string {
  const { template } = endpoint;
  const encodedToken = encodeURIComponent(token);
  const expanded = template.includes("{token}")
    ? template.replaceAll("{token}", encodedToken)
    : `${template.replace(/\/+$/, "")}/${encodedToken}`;

  if (endpoint.source === "manifest") {
    const resolvedMcp = resolveHttpEndpoint(mcpEndpoint, getGlobalLocationOrigin());
    return resolveManifestConfirmationUrl(expanded, endpoint.manifestBase, resolvedMcp);
  }
  if (parseHttpUrl(expanded) !== null) {
    return expanded;
  }
  const locationInfo = getGlobalLocationOrigin();
  const resolvedMcp = resolveHttpEndpoint(mcpEndpoint, locationInfo);
  if (locationInfo !== null) {
    if (endpoint.source === "default" && resolvedMcp !== null && resolvedMcp.origin !== locationInfo.origin) {
      throw new MCPClientError(
        `Refusing to post default WebMCP confirmation to page origin '${locationInfo.origin}' for cross-origin MCP endpoint '${resolvedMcp.origin}'; configure confirmationEndpoint explicitly`,
      );
    }
    return expanded;
  }
  if (resolvedMcp !== null) {
    return new URL(expanded, resolvedMcp).href;
  }
  return expanded;
}

function extractConfirmationChallenge(error: unknown): { readonly token: string; readonly reason: string } | null {
  if (!(error instanceof MCPClientError) || error.code !== MCP_CONFIRMATION_REQUIRED_CODE) {
    return null;
  }
  const data = error.data;
  if (typeof data !== "object" || data === null) {
    return null;
  }
  const token = (data as Record<string, unknown>).confirmationToken;
  if (typeof token !== "string" || token.trim() === "") {
    return null;
  }
  return { token, reason: error.message };
}

async function resolveConfirmation(
  descriptor: WebMCPToolDescriptor,
  args: Record<string, unknown>,
  callSignal: AbortSignal,
  onConfirm?: WebMCPConfirmationHandler,
  execOptions?: BrowserModelContextExecuteOptions,
  challenge?: { readonly confirmationToken?: string; readonly reason?: string },
): Promise<boolean> {
  if (onConfirm) {
    const requestUserInteraction = execOptions?.requestUserInteraction;
    const request: WebMCPConfirmationRequest = {
      tool: descriptor,
      args,
      signal: callSignal,
      ...(typeof requestUserInteraction === "function" ? { requestUserInteraction } : {}),
      ...(challenge?.confirmationToken !== undefined ? { confirmationToken: challenge.confirmationToken } : {}),
      ...(challenge?.reason !== undefined ? { reason: challenge.reason } : {}),
    };
    return Boolean(await onConfirm(request));
  }
  const confirmFn = typeof globalThis.confirm === "function" ? globalThis.confirm : null;
  if (!confirmFn) {
    return false;
  }
  const promptMessage = `Allow tool '${descriptor.title ?? descriptor.name}' to execute?`;
  if (typeof execOptions?.requestUserInteraction === "function") {
    return Boolean(await execOptions.requestUserInteraction(() => confirmFn(promptMessage)));
  }
  return Boolean(confirmFn(promptMessage));
}

interface CandidateWebMCPTool {
  tool: BrowserModelContextTool;
  controller: AbortController;
}

interface ExecuteToolContext {
  readonly descriptor: WebMCPToolDescriptor;
  readonly endpoint: string;
  readonly toolSignal: AbortSignal;
  readonly resolvedOptions: RegisterWebMCPOptions;
  readonly confirmationMode: WebMCPConfirmationMode;
  readonly fetchFn: typeof fetch;
  readonly clientFor: (endpoint: string) => MCPClient;
  readonly sendsHeaders: (endpoint: URL) => boolean;
  readonly confirmationEndpoint: ConfirmationEndpoint;
}

type SharedToolContext = Omit<ExecuteToolContext, "descriptor" | "endpoint" | "toolSignal">;

function isPlainObject(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function validateToolDescriptor(raw: unknown, seenNames: Set<string>): WebMCPToolDescriptor {
  if (!isPlainObject(raw)) {
    throw new TypeError("WebMCP tool descriptor must be an object");
  }
  if (typeof raw.name !== "string" || raw.name.trim() === "") {
    throw new TypeError("WebMCP tool descriptor requires a non-blank name");
  }
  if (seenNames.has(raw.name)) {
    throw new TypeError(`Duplicate WebMCP tool name: '${raw.name}'`);
  }
  seenNames.add(raw.name);
  if (typeof raw.description !== "string") {
    throw new TypeError(`WebMCP tool '${raw.name}' requires a string description`);
  }
  if (!isPlainObject(raw.inputSchema)) {
    throw new TypeError(`WebMCP tool '${raw.name}' requires an object inputSchema`);
  }
  if (raw.title !== undefined && typeof raw.title !== "string") {
    throw new TypeError(`WebMCP tool '${raw.name}' title must be a string`);
  }
  if (raw.outputSchema !== undefined && !isPlainObject(raw.outputSchema)) {
    throw new TypeError(`WebMCP tool '${raw.name}' outputSchema must be an object`);
  }
  if (raw.endpoint !== undefined && (typeof raw.endpoint !== "string" || raw.endpoint.trim() === "")) {
    throw new TypeError(`WebMCP tool '${raw.name}' endpoint must be a non-blank string`);
  }
  if (raw.requiresConfirmation !== undefined && typeof raw.requiresConfirmation !== "boolean") {
    throw new TypeError(`WebMCP tool '${raw.name}' requiresConfirmation must be a boolean`);
  }
  if (raw.annotations !== undefined && !isPlainObject(raw.annotations)) {
    throw new TypeError(`WebMCP tool '${raw.name}' annotations must be an object`);
  }
  return raw as unknown as WebMCPToolDescriptor;
}

function validateWebMCPManifest(raw: unknown): WebMCPManifest {
  if (!isPlainObject(raw)) {
    throw new TypeError("WebMCP manifest must be an object");
  }
  if (typeof raw.protocolVersion !== "string" || raw.protocolVersion.trim() === "") {
    throw new TypeError("WebMCP manifest requires a non-blank protocolVersion");
  }
  if (typeof raw.mcpEndpoint !== "string" || raw.mcpEndpoint.trim() === "") {
    throw new TypeError("WebMCP manifest requires a non-blank mcpEndpoint");
  }
  if (
    raw.confirmationEndpoint !== undefined &&
    raw.confirmationEndpoint !== null &&
    typeof raw.confirmationEndpoint !== "string"
  ) {
    throw new TypeError("WebMCP manifest confirmationEndpoint must be a string or null");
  }
  if (!Array.isArray(raw.tools)) {
    throw new TypeError("WebMCP manifest requires a tools array");
  }
  const seenNames = new Set<string>();
  const tools = raw.tools.map((entry) => validateToolDescriptor(entry, seenNames));
  return {
    protocolVersion: raw.protocolVersion,
    mcpEndpoint: raw.mcpEndpoint,
    ...(raw.confirmationEndpoint !== undefined ? { confirmationEndpoint: raw.confirmationEndpoint } : {}),
    tools,
  };
}

async function loadWebMCPManifest(
  manifestOrOptions: WebMCPManifest | RegisterWebMCPOptions | undefined,
  resolvedOptions: RegisterWebMCPOptions,
  fetchFn: typeof fetch,
): Promise<{ readonly manifest: WebMCPManifest; readonly manifestBase: URL | null }> {
  if (isWebMCPManifest(manifestOrOptions)) {
    return { manifest: validateWebMCPManifest(manifestOrOptions), manifestBase: null };
  }
  const url = resolvedOptions.manifestUrl ?? "/.well-known/webmcp.json";
  const resp = await fetchWithCrossRealmSignal(
    fetchFn,
    url,
    {
      method: "GET",
      headers: { Accept: "application/json", ...(resolvedOptions.headers ?? {}) },
    },
    resolvedOptions.signal,
  );
  if (!resp.ok) {
    throw new Error(`Failed to fetch WebMCP manifest from ${url}: HTTP ${resp.status}`);
  }
  const rawManifest: unknown = await resp.json();
  return {
    manifest: validateWebMCPManifest(rawManifest),
    manifestBase: resolveHttpEndpoint(url, getGlobalLocationOrigin()),
  };
}

function createHeaderTrust(
  manifestBase: URL | null,
  trustedOrigins: readonly string[] | undefined,
): (endpoint: URL) => boolean {
  const trusted = new Set<string>();
  const baseOrigin = manifestBase?.origin ?? getGlobalLocationOrigin()?.origin;
  if (baseOrigin !== undefined) {
    trusted.add(baseOrigin);
  }
  for (const origin of trustedOrigins ?? []) {
    const parsed = parseHttpUrl(origin);
    if (parsed !== null) {
      trusted.add(parsed.origin);
    }
  }
  return (endpoint) => trusted.has(endpoint.origin);
}

function createMcpClientResolver(
  resolvedOptions: RegisterWebMCPOptions,
  fetchFn: typeof fetch,
  sendsHeaders: (endpoint: URL) => boolean,
): { clientFor: (endpoint: string) => MCPClient; clear: () => void } {
  const clients = new Map<string, MCPClient>();
  const clientFor = (endpoint: string): MCPClient => {
    const resolvedUrl = new URL(endpoint, globalThis.location?.href);
    const resolved = resolvedUrl.href;
    let client = clients.get(resolved);
    if (!client) {
      const trusted = sendsHeaders(resolvedUrl);
      client = new MCPClient({
        endpoint: resolved,
        mode: resolvedOptions.mode,
        credentials: resolvedOptions.credentials,
        headers: trusted ? resolvedOptions.headers : undefined,
        tokenProvider: trusted ? resolvedOptions.tokenProvider : undefined,
        clientCapabilities: resolvedOptions.clientCapabilities,
        inputHandlers: resolvedOptions.inputHandlers,
        transport: async (request, signal) => {
          const body = request.body ? await request.text() : undefined;
          const activeSignal = signal ?? request.signal;
          if (resolvedOptions.csrf === false) {
            return fetchWithCrossRealmSignal(
              fetchFn,
              request.url,
              {
                method: request.method,
                headers: request.headers,
                credentials: request.credentials,
                redirect: request.redirect,
                body,
              },
              activeSignal,
            );
          }
          const csrfOpts = resolvedOptions.csrf ?? {};
          return csrfFetch(request.url, {
            ...csrfOpts,
            fetch: csrfOpts.fetch ?? fetchFn,
            method: request.method,
            headers: request.headers,
            credentials: request.credentials,
            redirect: request.redirect,
            body,
            signal: activeSignal,
          });
        },
      });
      clients.set(resolved, client);
    }
    return client;
  };
  return {
    clientFor,
    clear: () => {
      for (const client of clients.values()) {
        void client.close().catch(() => undefined);
      }
      clients.clear();
    },
  };
}

async function submitConfirmationDecision(
  ctx: ExecuteToolContext,
  token: string,
  decision: "approve" | "reject",
  normalizedArgs: Record<string, unknown>,
  callSignal: AbortSignal,
  reason?: string,
): Promise<void> {
  assertNotAborted(callSignal);
  const confirmationUrl = resolveConfirmationUrl(ctx.confirmationEndpoint, token, ctx.endpoint);

  if (ctx.resolvedOptions.approveConfirmation) {
    await ctx.resolvedOptions.approveConfirmation({
      token,
      decision,
      tool: ctx.descriptor,
      args: normalizedArgs,
      endpoint: confirmationUrl,
      signal: callSignal,
      ...(reason !== undefined ? { reason } : {}),
    });
    return;
  }

  const resolvedConfirmationUrl = resolveHttpEndpoint(confirmationUrl, getGlobalLocationOrigin());
  const includeCallerHeaders =
    resolvedConfirmationUrl !== null
      ? ctx.sendsHeaders(resolvedConfirmationUrl)
      : isSingleSlashRelative(confirmationUrl);
  const headers: Record<string, string> = {
    "Content-Type": "application/json",
    Accept: "application/json",
    ...(includeCallerHeaders ? (ctx.resolvedOptions.headers ?? {}) : {}),
  };
  const body = JSON.stringify({ decision });

  let response: Response;
  if (ctx.resolvedOptions.csrf === false) {
    response = await raceWithAbort(
      fetchWithCrossRealmSignal(ctx.fetchFn, confirmationUrl, { method: "POST", headers, body }, callSignal),
      callSignal,
    );
  } else {
    const csrfOptions = ctx.resolvedOptions.csrf ?? {};
    response = await raceWithAbort(
      csrfFetch(confirmationUrl, {
        ...csrfOptions,
        fetch: csrfOptions.fetch ?? ctx.fetchFn,
        method: "POST",
        headers,
        body,
        signal: callSignal,
      }),
      callSignal,
    );
  }

  if (decision === "approve" && !response.ok) {
    throw new MCPClientError(`Failed to submit WebMCP confirmation decision: HTTP ${response.status}`, {
      status: response.status,
    });
  }
}

async function handleConfirmationChallenge(
  ctx: ExecuteToolContext,
  client: MCPClient,
  normalizedArgs: Record<string, unknown>,
  callSignal: AbortSignal,
  alreadyConfirmed: boolean,
  challenge: { readonly token: string; readonly reason: string },
  execOptions?: BrowserModelContextExecuteOptions,
): Promise<unknown> {
  let approved = alreadyConfirmed;
  if (!approved) {
    approved = await resolveConfirmation(
      ctx.descriptor,
      normalizedArgs,
      callSignal,
      ctx.resolvedOptions.onConfirm,
      execOptions,
      { confirmationToken: challenge.token, reason: challenge.reason },
    );
  }

  if (!approved) {
    try {
      await submitConfirmationDecision(ctx, challenge.token, "reject", normalizedArgs, callSignal, challenge.reason);
    } catch {
      // Best-effort reject notification; cancellation error takes precedence
    }
    throw new WebMCPConfirmationDeclinedError(ctx.descriptor.name, challenge.token);
  }

  await submitConfirmationDecision(ctx, challenge.token, "approve", normalizedArgs, callSignal, challenge.reason);

  return client.callTool(ctx.descriptor.name, normalizedArgs, {
    inputSchema: ctx.descriptor.inputSchema,
    signal: callSignal,
    meta: { [MCP_CONFIRMATION_TOKEN_META_KEY]: challenge.token },
  });
}

async function executeCandidateTool(
  ctx: ExecuteToolContext,
  args: Record<string, unknown>,
  execOptions?: BrowserModelContextExecuteOptions,
): Promise<unknown> {
  const normalizedArgs = args ?? {};
  const { signal: callSignal, cleanup } = combineSignals(ctx.toolSignal, execOptions?.signal);

  try {
    assertNotAborted(callSignal);
    let alreadyConfirmed = false;
    if (ctx.confirmationMode !== "server" && ctx.descriptor.requiresConfirmation === true) {
      const approved = await resolveConfirmation(
        ctx.descriptor,
        normalizedArgs,
        callSignal,
        ctx.resolvedOptions.onConfirm,
        execOptions,
      );
      if (!approved) {
        throw new WebMCPConfirmationDeclinedError(ctx.descriptor.name);
      }
      alreadyConfirmed = true;
    }

    const client = ctx.clientFor(ctx.endpoint);
    try {
      return await client.callTool(ctx.descriptor.name, normalizedArgs, {
        inputSchema: ctx.descriptor.inputSchema,
        signal: callSignal,
      });
    } catch (error) {
      if (ctx.confirmationMode === "client") {
        throw error;
      }
      const challenge = extractConfirmationChallenge(error);
      if (challenge === null) {
        throw error;
      }
      return await handleConfirmationChallenge(
        ctx,
        client,
        normalizedArgs,
        callSignal,
        alreadyConfirmed,
        challenge,
        execOptions,
      );
    }
  } finally {
    cleanup?.();
  }
}

function resolveManifestEndpoint(endpoint: string, manifestBase: URL | null): string {
  if (manifestBase === null) {
    return endpoint;
  }
  try {
    return new URL(endpoint, manifestBase).href;
  } catch {
    return endpoint;
  }
}

function buildCandidateTool(
  descriptor: WebMCPToolDescriptor,
  endpoint: string,
  handleSignal: AbortSignal,
  shared: SharedToolContext,
): CandidateWebMCPTool {
  const toolController = new AbortController();
  forwardAbort(handleSignal, toolController);

  const execCtx: ExecuteToolContext = {
    ...shared,
    descriptor,
    endpoint,
    toolSignal: toolController.signal,
  };

  const tool: BrowserModelContextTool = {
    name: descriptor.name,
    ...(descriptor.title !== undefined ? { title: descriptor.title } : {}),
    description: descriptor.description,
    inputSchema: descriptor.inputSchema,
    ...(descriptor.outputSchema !== undefined ? { outputSchema: descriptor.outputSchema } : {}),
    ...(descriptor.annotations ? { annotations: descriptor.annotations } : {}),
    execute: (args: Record<string, unknown>, execOptions?: BrowserModelContextExecuteOptions): Promise<unknown> =>
      executeCandidateTool(execCtx, args, execOptions),
  };
  return { tool, controller: toolController };
}

async function unregisterPreviousTool(
  ctx: BrowserModelContext,
  ctxMap: Map<string, AbortController>,
  toolName: string,
): Promise<void> {
  const previous = ctxMap.get(toolName);
  if (!previous) {
    return;
  }
  previous.abort();
  ctxMap.delete(toolName);
  if (typeof ctx.unregisterTool === "function") {
    try {
      await ctx.unregisterTool(toolName);
    } catch {
      // Ignore cleanup failure during HMR replacement
    }
  }
}

async function registerToolsInContext(
  ctx: BrowserModelContext | null,
  candidateTools: CandidateWebMCPTool[],
): Promise<{
  registeredTools: BrowserModelContextTool[];
  ownedControllers: Map<string, AbortController>;
  errors: WebMCPRegistrationError[];
}> {
  const registeredTools: BrowserModelContextTool[] = [];
  const ownedControllers = new Map<string, AbortController>();
  const errors: WebMCPRegistrationError[] = [];

  if (!ctx || typeof ctx.registerTool !== "function") {
    return {
      registeredTools: candidateTools.map(({ tool }) => tool),
      ownedControllers,
      errors,
    };
  }

  let ctxMap = activeContextRegistrations.get(ctx);
  if (!ctxMap) {
    ctxMap = new Map<string, AbortController>();
    activeContextRegistrations.set(ctx, ctxMap);
  }

  for (const { tool, controller } of candidateTools) {
    await unregisterPreviousTool(ctx, ctxMap, tool.name);
    if (controller.signal.aborted) {
      continue;
    }

    try {
      await ctx.registerTool(tool, { signal: controller.signal });
      ctxMap.set(tool.name, controller);
      ownedControllers.set(tool.name, controller);
      registeredTools.push(tool);
    } catch (err) {
      controller.abort();
      errors.push({ name: tool.name, error: err });
    }
  }

  return { registeredTools, ownedControllers, errors };
}

function unregisterOwnedTools(
  ctx: BrowserModelContext,
  registeredTools: BrowserModelContextTool[],
  ownedControllers: Map<string, AbortController>,
  errors: WebMCPRegistrationError[],
): void {
  const ctxMap = activeContextRegistrations.get(ctx);
  for (const tool of registeredTools) {
    const owned = ownedControllers.get(tool.name);
    if (!owned || ctxMap?.get(tool.name) !== owned) {
      continue;
    }
    ctxMap.delete(tool.name);
    if (typeof ctx.unregisterTool === "function") {
      try {
        const result = ctx.unregisterTool(tool.name);
        if (result && typeof (result as PromiseLike<void>).then === "function") {
          void Promise.resolve(result).catch((error: unknown) => {
            errors.push({ name: tool.name, error });
          });
        }
      } catch (error: unknown) {
        errors.push({ name: tool.name, error });
      }
    }
  }
}

/**
 * Register server-exposed MCP tools (`/.well-known/webmcp.json` or an explicit `WebMCPManifest`)
 * with the browser's W3C WebMCP `document.modelContext` or `navigator.modelContext` API.
 */
export async function registerWebMCPTools(
  manifestOrOptions?: WebMCPManifest | RegisterWebMCPOptions,
  options?: RegisterWebMCPOptions,
): Promise<WebMCPRegistrationHandle> {
  const hasManifest = isWebMCPManifest(manifestOrOptions);
  const resolvedOptions: RegisterWebMCPOptions =
    (hasManifest ? options : (manifestOrOptions as RegisterWebMCPOptions | undefined)) ?? {};
  const confirmationMode = resolveConfirmationMode(resolvedOptions.confirmationMode);
  const fetchFn = resolvedOptions.fetchImpl ?? globalThis.fetch;
  const { manifest, manifestBase } = await loadWebMCPManifest(manifestOrOptions, resolvedOptions, fetchFn);

  const handleController = new AbortController();
  const cleanupHandleAbort = resolvedOptions.signal
    ? forwardAbort(resolvedOptions.signal, handleController)
    : undefined;

  const defaultEndpoint = manifest.mcpEndpoint || "/mcp";
  const sendsHeaders = createHeaderTrust(manifestBase, resolvedOptions.trustedOrigins);
  const { clientFor, clear: clearClients } = createMcpClientResolver(resolvedOptions, fetchFn, sendsHeaders);
  const shared: SharedToolContext = {
    resolvedOptions,
    confirmationMode,
    fetchFn,
    clientFor,
    sendsHeaders,
    confirmationEndpoint: resolveConfirmationEndpoint(resolvedOptions.confirmationEndpoint, manifest, manifestBase),
  };
  const candidateTools = manifest.tools.map((descriptor) =>
    buildCandidateTool(
      descriptor,
      resolveManifestEndpoint(descriptor.endpoint || defaultEndpoint, manifestBase),
      handleController.signal,
      shared,
    ),
  );

  const ctx = getBrowserModelContext(resolvedOptions.modelContext);
  let registration: Awaited<ReturnType<typeof registerToolsInContext>>;
  try {
    registration = await registerToolsInContext(ctx, candidateTools);
  } catch (err) {
    cleanupHandleAbort?.();
    throw err;
  }
  const { registeredTools, ownedControllers, errors } = registration;

  let cleanupDisposeListener: (() => void) | undefined;
  let disposed = false;
  const dispose = (): void => {
    if (disposed) {
      return;
    }
    disposed = true;
    cleanupHandleAbort?.();
    cleanupDisposeListener?.();
    handleController.abort();
    clearClients();
    if (ctx) {
      unregisterOwnedTools(ctx, registeredTools, ownedControllers, errors);
    }
  };

  if (resolvedOptions.signal) {
    if (resolvedOptions.signal.aborted) {
      dispose();
    } else {
      resolvedOptions.signal.addEventListener("abort", dispose, { once: true });
      cleanupDisposeListener = () => {
        resolvedOptions.signal?.removeEventListener("abort", dispose);
      };
    }
  }

  return {
    tools: registeredTools,
    errors,
    dispose,
  };
}
