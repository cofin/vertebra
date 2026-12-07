import { McpClient, type McpClientOptions } from "./agent/index";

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
  tools: WebMCPToolDescriptor[];
}

export interface WebMCPConfirmationRequest {
  readonly tool: WebMCPToolDescriptor;
  readonly args: Record<string, unknown>;
}

export type WebMCPConfirmationHandler = (request: WebMCPConfirmationRequest) => boolean | Promise<boolean>;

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
  signal?: AbortSignal;
  onConfirm?: WebMCPConfirmationHandler;
  clientCapabilities?: McpClientOptions["clientCapabilities"];
  inputHandlers?: McpClientOptions["inputHandlers"];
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

const activeContextRegistrations = new WeakMap<BrowserModelContext, Map<string, AbortController>>();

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

function forwardAbort(source: AbortSignal, target: AbortController): void {
  if (source.aborted) {
    target.abort(source.reason);
  } else {
    source.addEventListener("abort", () => target.abort(source.reason), { once: true });
  }
}

function isWebMCPManifest(value: WebMCPManifest | RegisterWebMCPOptions | undefined): value is WebMCPManifest {
  return value !== undefined && "tools" in value && Array.isArray((value as WebMCPManifest).tools);
}

async function resolveConfirmation(
  descriptor: WebMCPToolDescriptor,
  args: Record<string, unknown>,
  onConfirm?: WebMCPConfirmationHandler,
  execOptions?: BrowserModelContextExecuteOptions,
): Promise<boolean> {
  if (onConfirm) {
    return Boolean(await onConfirm({ tool: descriptor, args }));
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

async function loadWebMCPManifest(
  manifestOrOptions: WebMCPManifest | RegisterWebMCPOptions | undefined,
  resolvedOptions: RegisterWebMCPOptions,
  fetchFn: typeof fetch,
): Promise<WebMCPManifest> {
  if (isWebMCPManifest(manifestOrOptions)) {
    return manifestOrOptions;
  }
  const url = resolvedOptions.manifestUrl ?? "/.well-known/webmcp.json";
  const resp = await fetchFn(url, {
    method: "GET",
    headers: { Accept: "application/json", ...(resolvedOptions.headers ?? {}) },
    ...(resolvedOptions.signal ? { signal: resolvedOptions.signal } : {}),
  });
  if (!resp.ok) {
    throw new Error(`Failed to fetch WebMCP manifest from ${url}: HTTP ${resp.status}`);
  }
  return (await resp.json()) as WebMCPManifest;
}

function createMcpClientResolver(
  resolvedOptions: RegisterWebMCPOptions,
  fetchFn: typeof fetch,
): { clientFor: (endpoint: string) => McpClient; clear: () => void } {
  const clients = new Map<string, McpClient>();
  const clientFor = (endpoint: string): McpClient => {
    const resolved = new URL(endpoint, globalThis.location?.href).href;
    let client = clients.get(resolved);
    if (!client) {
      client = new McpClient({
        endpoint: resolved,
        headers: resolvedOptions.headers,
        clientCapabilities: resolvedOptions.clientCapabilities,
        inputHandlers: resolvedOptions.inputHandlers,
        transport: async (request) =>
          fetchFn(request.url, {
            method: request.method,
            headers: request.headers,
            body: request.body ? await request.text() : undefined,
            signal: request.signal,
          }),
      });
      clients.set(resolved, client);
    }
    return client;
  };
  return { clientFor, clear: () => clients.clear() };
}

function buildCandidateTool(
  descriptor: WebMCPToolDescriptor,
  defaultEndpoint: string,
  handleSignal: AbortSignal,
  resolvedOptions: RegisterWebMCPOptions,
  clientFor: (endpoint: string) => McpClient,
): CandidateWebMCPTool {
  const endpoint = descriptor.endpoint || defaultEndpoint;
  const toolController = new AbortController();
  forwardAbort(handleSignal, toolController);

  const tool: BrowserModelContextTool = {
    name: descriptor.name,
    ...(descriptor.title !== undefined ? { title: descriptor.title } : {}),
    description: descriptor.description,
    inputSchema: descriptor.inputSchema,
    ...(descriptor.outputSchema !== undefined ? { outputSchema: descriptor.outputSchema } : {}),
    ...(descriptor.annotations ? { annotations: descriptor.annotations } : {}),
    execute: async (
      args: Record<string, unknown>,
      execOptions?: BrowserModelContextExecuteOptions,
    ): Promise<unknown> => {
      const normalizedArgs = args ?? {};
      if (descriptor.requiresConfirmation === true) {
        const approved = await resolveConfirmation(descriptor, normalizedArgs, resolvedOptions.onConfirm, execOptions);
        if (!approved) {
          throw new Error(`WebMCP tool call '${descriptor.name}' cancelled: user confirmation declined`);
        }
      }
      const activeSignal = execOptions?.signal ?? toolController.signal;
      return clientFor(endpoint).callTool(descriptor.name, normalizedArgs, {
        inputSchema: descriptor.inputSchema,
        signal: activeSignal,
      });
    },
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
        void ctx.unregisterTool(tool.name);
      } catch {
        // Ignore unregister errors on disposal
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
  const fetchFn = resolvedOptions.fetchImpl ?? globalThis.fetch;
  const manifest = await loadWebMCPManifest(manifestOrOptions, resolvedOptions, fetchFn);

  const handleController = new AbortController();
  if (resolvedOptions.signal) {
    forwardAbort(resolvedOptions.signal, handleController);
  }

  const defaultEndpoint = manifest.mcpEndpoint || "/mcp";
  const { clientFor, clear: clearClients } = createMcpClientResolver(resolvedOptions, fetchFn);
  const candidateTools = manifest.tools.map((descriptor) =>
    buildCandidateTool(descriptor, defaultEndpoint, handleController.signal, resolvedOptions, clientFor),
  );

  const ctx = getBrowserModelContext(resolvedOptions.modelContext);
  const { registeredTools, ownedControllers, errors } = await registerToolsInContext(ctx, candidateTools);

  let disposed = false;
  const dispose = (): void => {
    if (disposed) {
      return;
    }
    disposed = true;
    handleController.abort();
    clearClients();
    if (ctx) {
      unregisterOwnedTools(ctx, registeredTools, ownedControllers);
    }
  };

  if (resolvedOptions.signal) {
    if (resolvedOptions.signal.aborted) {
      dispose();
    } else {
      resolvedOptions.signal.addEventListener("abort", dispose, { once: true });
    }
  }

  return {
    tools: registeredTools,
    errors,
    dispose,
  };
}
