import { randomBytes, timingSafeEqual } from "node:crypto";
import { chmod, mkdir, rm } from "node:fs/promises";
import { createServer, type IncomingMessage, type Server, type ServerResponse } from "node:http";
import { join } from "node:path";
import type { Duplex } from "node:stream";
import { INPUT_LIMITS } from "@openbot/contracts/input-limits";
import type { AgentEvent } from "@openbot/contracts/ipc";
import {
  type AgentDefaults,
  type AgentModelOption,
  type AgentSummary,
  agentAutomationAllowed,
  isAgentModel,
  isAgentProvider,
  isProviderAccountId,
  isReasoningEffort,
  type QueueDelivery,
  type Routine,
  type RoutineRun,
  type UpdateAgentInput,
} from "@openbot/contracts/ipc";
import { type DynamicRecord, isDynamicRecord, isNumber, isString } from "@openbot/contracts/runtime-values";
import { ContextResetBusyError } from "@openbot/contracts/team-protocol/context-reset-v1";
import { sourceText } from "@openbot/i18n/source";
import { createOpenBotLogger, type LogValue, registerSecretValue, toLogValue } from "@openbot/logging";
import { RoutineInputError } from "@openbot/team-client/routine-schedule";
import { Effect, Exit, Schema, Scope, Semaphore } from "effect";
import { type RawData, WebSocket, WebSocketServer } from "ws";
import { AgentSettingsRefused } from "../backend/agent/agent-settings-refused";
import { ForbiddenAttentionAnswer, InactiveAttentionRequest } from "../backend/agent/inactive-attention-request";
import {
  type ModelRequest,
  type ProviderStatusRow,
  requestedRuntime,
  requireRunnableChange,
} from "../backend/agent/model-tools";
import {
  type AgentFraming,
  type BridgeEvent,
  OPENBOT_FORK_BRIDGE_PROTOCOL,
  OPENBOT_FORK_BRIDGE_REVISION,
  type OpenBotForkBridge,
} from "../backend/agent/openbot-fork-bridge";
import type { AgentLifecycleFailed, AgentService } from "../backend/agent-service";
import { writeFileAtomically } from "../backend/atomic-json-file";
import {
  AUTOMATION_HEADERS_FILE,
  AUTOMATION_PROTOCOL_FILE,
  AUTOMATION_TOKEN_FILE,
  AUTOMATION_URL_FILE,
} from "../backend/automation-command";
import { causeHelpers, runCauseEffect } from "../backend/effect-boundary";
import { readBodyWithin } from "./http-body";
import { listenLoopback } from "./listen-loopback";
import { HttpError } from "./team-api/http-error";
import { approvalDecision, promptAnswers } from "./team-api/request-helpers";

const logger = createOpenBotLogger("automation");

const HOUR_MS = 60 * 60 * 1000;
const BODY_LIMIT_BYTES = 32 * 1024;
const BRIDGE_EVENT_PATH = "/v1/events";
const RUN_PATH = /^\/v1\/agents\/([^/]+)\/routines\/([^/]+)\/run$/;
const AGENT_PATH =
  /^\/v1\/agents\/([^/]+)\/(messages|pending|settings|framing|context\/clear|deliveries\/([^/]+)|prompts\/([^/]+)\/answer|approvals\/([^/]+)\/respond)$/;
const ENDED_DELIVERY_STATUSES: ReadonlySet<QueueDelivery["status"]> = new Set([
  "completed",
  "failed",
  "interrupted",
  "cancelled",
]);

class AutomationServerFailed extends Schema.TaggedError<AutomationServerFailed>()("AutomationServerFailed", {
  cause: Schema.Defect(),
}) {}

const { io: automationIO, rewrap: toAutomationServerFailed } = causeHelpers(AutomationServerFailed);

export type UpdatedAgent = Pick<
  AgentSummary,
  "id" | "name" | "provider" | "model" | "reasoningEffort" | "providerAccountId"
>;

export interface AutomationServerOptions {
  root: string;
  listAgents: () => readonly Pick<
    AgentSummary,
    "id" | "name" | "allowAutomation" | "provider" | "model" | "reasoningEffort"
  >[];
  agentDefaults: () => AgentDefaults;
  listModels: () => AgentModelOption[];
  providerStatuses: () => readonly ProviderStatusRow[];
  listRoutines: (agentId: string) => readonly Pick<Routine, "id" | "name" | "active">[];
  runRoutine: (input: {
    agentId: string;
    routineId: string;
    payload: string;
    waitId?: string;
  }) => Effect.Effect<Pick<RoutineRun, "id" | "deliveryId">, AgentLifecycleFailed>;
  now?: () => number;
  sendMessage: (
    input: Parameters<AgentService["sendMessage"]>[0],
    framing?: AgentFraming,
  ) => ReturnType<AgentService["sendMessage"]>;
  messageIsRetry: (input: Parameters<AgentService["sendMessage"]>[0]) => boolean;
  getLocalAttention: AgentService["getLocalAttention"];
  respondToLocalAttention: AgentService["respondToLocalAttention"];
  delivery: (deliveryId: string) => Pick<QueueDelivery, "recipientAgentId" | "status" | "turnId" | "error"> | null;
  turnAnswer: (agentId: string, turnId: string) => string | null;
  updateAgent: (input: UpdateAgentInput) => Effect.Effect<UpdatedAgent, { readonly cause: unknown }>;
  clearAgentContext: (agentId: string) => Effect.Effect<void, { readonly cause: unknown }>;
  marketplace: () => { plugins: unknown[]; servers: unknown[] };
  bridge: OpenBotForkBridge;
}

export class AutomationServer {
  readonly #options: AutomationServerOptions;
  readonly #bridge: OpenBotForkBridge;
  readonly #now: () => number;
  readonly #runs = new Map<string, number[]>();
  #server: Server | null = null;
  #port = 0;
  #token: Buffer = Buffer.alloc(0);
  readonly #lock = Semaphore.makeUnsafe(1);
  readonly #scope = Scope.makeUnsafe();
  #stopped = false;
  #filesClean = false;
  #webSockets: WebSocketServer | null = null;
  #bridgeUnsubscribe: (() => void) | null = null;
  #upgradeListener: ((request: IncomingMessage, socket: Duplex, head: Buffer) => void) | null = null;
  readonly #subscriptions = new WeakMap<WebSocket, ReadonlySet<string> | null>();

  constructor(options: AutomationServerOptions) {
    this.#options = options;
    this.#bridge = options.bridge;
    this.#now = options.now ?? Date.now;
  }

  readonly sync = Effect.fn("AutomationServer.sync")(function* (this: AutomationServer) {
    yield* this.#step(
      Effect.suspend(() => {
        const wanted =
          !this.#stopped &&
          this.#options.listAgents().some((agent) => agentAutomationAllowed(agent, this.#options.agentDefaults()));
        if (wanted && !this.#server) return this.#start();
        if (!wanted) return this.#close();
        return Effect.void;
      }),
    );
  }).bind(this);

  readonly requestSync = Effect.fn("AutomationServer.requestSync")(function* (this: AutomationServer) {
    yield* Effect.forkIn(this.sync(), this.#scope, { startImmediately: true });
  }).bind(this);

  readonly removeStaleFiles = Effect.fn("AutomationServer.removeStaleFiles")(function* (this: AutomationServer) {
    yield* this.#step(this.#close());
  }).bind(this);

  readonly stop = Effect.fn("AutomationServer.stop")(function* (this: AutomationServer) {
    this.#stopped = true;
    yield* Scope.close(this.#scope, Exit.void);
    yield* this.#step(this.#close());
  }).bind(this);

  #step(step: Effect.Effect<void, AutomationServerFailed>): Effect.Effect<void> {
    return this.#lock.withPermit(
      step.pipe(
        Effect.catch((error) =>
          Effect.sync(() => logger.warn("The automation server could not change state.", error.cause)),
        ),
        Effect.uninterruptible,
      ),
    );
  }

  observeEvent(event: AgentEvent): void {
    if (event.type === "queue-changed") {
      for (const delivery of event.snapshot.deliveries) {
        if (ENDED_DELIVERY_STATUSES.has(delivery.status)) this.#bridge.forgetDeliveries([delivery.id]);
        this.#bridge.publish("delivery.changed", event.snapshot.agentId, {
          deliveryId: delivery.id,
          ...this.#deliveryResult(event.snapshot.agentId, delivery.id),
        });
      }
      this.#bridge.publish("attention.changed", event.snapshot.agentId, this.#pendingResult(event.snapshot.agentId));
      return;
    }
    if (
      event.type === "prompt" ||
      event.type === "approval" ||
      event.type === "agent-input-resolved" ||
      event.type === "browser-takeover-requested" ||
      event.type === "browser-takeover-resolved"
    ) {
      const agentId =
        event.type === "approval"
          ? event.approval.agentId
          : event.type === "browser-takeover-requested"
            ? event.request.agentId
            : event.agentId;
      this.#bridge.publish("attention.changed", agentId, this.#pendingResult(agentId));
      return;
    }
    if (event.type === "agents-changed" || event.type === "agent-session-settings-changed") {
      const agentId = event.type === "agent-session-settings-changed" ? event.agentId : null;
      this.#bridge.publish("agent.changed", agentId, agentId ? { agentId } : this.#publicAgents());
      return;
    }
    if (event.type === "status") this.#bridge.publish("engine.status", null, this.#status());
  }

  readonly #start = Effect.fn("AutomationServer.start")(function* (this: AutomationServer) {
    const token = randomBytes(32).toString("base64url");
    registerSecretValue(token);
    const server = createServer((request, response) => void this.#handle(request, response));
    const webSockets = new WebSocketServer({ noServer: true, maxPayload: BODY_LIMIT_BYTES });
    const upgradeListener = (request: IncomingMessage, socket: Duplex, head: Buffer) =>
      this.#upgrade(request, socket, head, webSockets);
    server.on("upgrade", upgradeListener);
    const port = yield* automationIO(() =>
      listenLoopback(server, () => new Error("Unable to bind the automation server.")),
    );
    this.#server = server;
    this.#webSockets = webSockets;
    this.#upgradeListener = upgradeListener;
    this.#port = port;
    this.#token = Buffer.from(token);
    this.#filesClean = false;
    const { root } = this.#options;
    yield* Effect.gen(function* () {
      yield* automationIO(() => mkdir(root, { recursive: true, mode: 0o700 }));
      if (process.platform !== "win32") yield* automationIO(() => chmod(root, 0o700));
      yield* writeAutomationFile(join(root, AUTOMATION_TOKEN_FILE), token);
      yield* writeAutomationFile(join(root, AUTOMATION_HEADERS_FILE), `Authorization: Bearer ${token}\n`);
      yield* writeAutomationFile(join(root, AUTOMATION_URL_FILE), `http://127.0.0.1:${port}`);
      yield* writeAutomationFile(join(root, AUTOMATION_PROTOCOL_FILE), OPENBOT_FORK_BRIDGE_PROTOCOL);
    }).pipe(Effect.catch((error) => Effect.andThen(this.#close(), Effect.fail(error))));
    this.#bridgeUnsubscribe = this.#bridge.subscribe((event) => this.#broadcast(event));
    this.#bridge.publish("engine.status", null, this.#status());
    logger.info(`The automation server listens on port ${this.#port}.`);
  }).bind(this);

  readonly #close = Effect.fn("AutomationServer.close")(function* (this: AutomationServer) {
    const server = this.#server;
    if (!server && this.#filesClean) return;
    const webSockets = this.#webSockets;
    const upgradeListener = this.#upgradeListener;
    this.#bridgeUnsubscribe?.();
    this.#bridgeUnsubscribe = null;
    for (const client of webSockets?.clients ?? []) client.terminate();
    webSockets?.close();
    this.#server = null;
    this.#webSockets = null;
    this.#upgradeListener = null;
    this.#token = Buffer.alloc(0);
    this.#runs.clear();
    const { root } = this.#options;
    yield* automationIO(() =>
      Promise.all(
        [AUTOMATION_URL_FILE, AUTOMATION_TOKEN_FILE, AUTOMATION_HEADERS_FILE, AUTOMATION_PROTOCOL_FILE].map((name) =>
          rm(join(root, name), { force: true }),
        ),
      ),
    );
    this.#filesClean = true;
    if (!server) return;
    if (upgradeListener) server.off("upgrade", upgradeListener);
    server.closeAllConnections();
    yield* Effect.callback<void>((resume) => {
      server.close(() => resume(Effect.void));
    });
    logger.info("The automation server stopped.");
  }).bind(this);

  async #handle(request: IncomingMessage, response: ServerResponse): Promise<void> {
    try {
      if (request.headers.host !== `127.0.0.1:${this.#port}` || request.headers.origin !== undefined) {
        return sendError(response, 403, "The local bridge refused this request.", false);
      }
      if (!this.#authorized(request.headers.authorization))
        return sendError(response, 401, "The bearer token is missing or invalid.", false);
      const path = new URL(request.url ?? "/", "http://127.0.0.1").pathname;
      if (path === "/v1/status") {
        if (request.method !== "GET") return sendError(response, 405, "The method is not allowed.", false);
        return send(response, 200, this.#status());
      }
      if (path === "/v1/marketplace") {
        if (request.method !== "GET") return sendError(response, 405, "The method is not allowed.", false);
        return send(response, 200, this.#options.marketplace());
      }
      if (path === "/v1/agents") {
        if (request.method !== "GET") return sendError(response, 405, "The method is not allowed.", false);
        return send(response, 200, this.#listAgents());
      }
      const agentMatch = AGENT_PATH.exec(path);
      if (agentMatch?.[1] && agentMatch[2]) {
        const agentId = decodePathPart(agentMatch[1]);
        if (agentId === null) return sendError(response, 404, "The resource was not found.", false);
        await this.#agentRequest(
          request,
          response,
          agentId,
          agentMatch[2],
          agentMatch[3] ?? agentMatch[4] ?? agentMatch[5],
        );
        return;
      }
      const match = RUN_PATH.exec(path);
      if (!match?.[1] || !match[2]) return sendError(response, 404, "The resource was not found.", false);
      if (request.method !== "POST") return sendError(response, 405, "The method is not allowed.", false);
      const agentId = decodePathPart(match[1]);
      const routineId = decodePathPart(match[2]);
      if (agentId === null || routineId === null) return sendError(response, 404, "The resource was not found.", false);
      await this.#run(request, response, agentId, routineId);
    } catch (error) {
      if (error instanceof HttpError) return sendError(response, error.status, error.message);
      if (error instanceof InactiveAttentionRequest) return sendError(response, 409, error.message);
      if (error instanceof ForbiddenAttentionAnswer) return sendError(response, 403, error.message, false);
      if (error instanceof AgentSettingsRefused) return sendError(response, 409, error.message, true);
      if (error instanceof ContextResetBusyError) return sendError(response, 409, error.message, true);
      logger.warn("An automation request failed.", error);
      if (!response.headersSent) sendError(response, 500, "internal error", false);
    }
  }

  async #agentRequest(
    request: IncomingMessage,
    response: ServerResponse,
    agentId: string,
    route: string,
    encodedRequestId: string | undefined,
  ): Promise<void> {
    this.#requireAgent(agentId);
    if (route.startsWith("deliveries/")) {
      if (request.method !== "GET") return sendError(response, 405, "The method is not allowed.", false);
      const deliveryId = encodedRequestId === undefined ? null : decodePathPart(encodedRequestId);
      if (!deliveryId) return sendError(response, 404, "The delivery was not found.", false);
      return send(response, 200, this.#deliveryResult(agentId, deliveryId));
    }
    if (route === "pending") {
      if (request.method !== "GET") return sendError(response, 405, "The method is not allowed.", false);
      return send(response, 200, this.#pendingResult(agentId));
    }
    if (route === "framing") {
      if (request.method !== "PUT") return sendError(response, 405, "The method is not allowed.", false);
      const framing = parseFraming(await readJson(request));
      const revision = this.#bridge.setAgentFraming(agentId, framing);
      this.#bridge.publish("agent.changed", agentId, { agentId, framingRevision: revision });
      return send(response, 200, { revision, agentId });
    }
    if (request.method !== "POST") return sendError(response, 405, "The method is not allowed.", false);
    if (route === "context/clear") {
      await runCauseEffect(this.#options.clearAgentContext(agentId));
      logger.info(`A local script started a new chat with agent ${agentId}.`);
      return send(response, 200, { ok: true });
    }
    const value = await readJson(request);
    const agent = this.#requireAgent(agentId);
    if (route === "settings") {
      const { runtime, providerAccountId } = settingsRequest(value);
      const requested = requestedRuntime(agent, runtime, this.#options.listModels());
      requireRunnableChange(agent, requested, this.#options.providerStatuses());
      const input: UpdateAgentInput = {
        agentId,
        ...requested,
        ...(providerAccountId === undefined ? {} : { providerAccountId }),
      };
      const updated = await runCauseEffect(this.#options.updateAgent(input));
      logger.info(`A local script changed the settings of agent ${agentId}.`);
      return send(response, 200, {
        id: updated.id,
        name: updated.name,
        provider: updated.provider,
        model: updated.model,
        reasoningEffort: updated.reasoningEffort,
        providerAccountId: updated.providerAccountId ?? null,
      });
    }
    if (route === "messages") {
      const text = requiredString(value, "text", INPUT_LIMITS.messageText);
      const clientMessageId = requiredString(value, "clientMessageId", INPUT_LIMITS.identifier);
      const framing = value.framing === undefined ? undefined : parseFraming(value.framing);
      const extra = Object.keys(value).filter((key) => !["text", "clientMessageId", "framing"].includes(key));
      if (extra.length > 0) throw new HttpError(400, `${extra[0]} is not accepted here.`);
      const input = { agentId, text, clientMessageId: `automation:${clientMessageId}` };
      const now = this.#options.messageIsRetry(input) ? null : this.#takeSlot(agentId);
      try {
        const receipt = await runCauseEffect(this.#options.sendMessage(input, framing));
        this.#bridge.setDeliveryFraming(
          receipt.deliveries.map((delivery) => delivery.id),
          agentId,
          framing,
        );
        return send(response, 202, receipt);
      } catch (error) {
        if (now !== null) this.#releaseSlot(agentId, now);
        throw error;
      }
    }
    const requestId = encodedRequestId === undefined ? null : decodePathPart(encodedRequestId);
    if (!requestId || requestId.length > INPUT_LIMITS.identifier) throw new HttpError(400, "requestId is invalid.");
    const input = route.startsWith("prompts/")
      ? { kind: "prompt" as const, requestId, answers: promptAnswers(value.answers) }
      : { kind: "approval" as const, requestId, decision: approvalDecision(value.decision) };
    await runCauseEffect(this.#options.respondToLocalAttention(agentId, input));
    send(response, 200, { ok: true });
  }

  #deliveryResult(agentId: string, deliveryId: string) {
    const delivery = this.#options.delivery(deliveryId);
    if (!delivery || delivery.recipientAgentId !== agentId) throw new HttpError(404, "not found");
    const ended = ENDED_DELIVERY_STATUSES.has(delivery.status);
    return {
      id: deliveryId,
      status: delivery.status,
      turnId: delivery.turnId,
      error: delivery.error,
      answer: ended && delivery.turnId ? this.#options.turnAnswer(agentId, delivery.turnId) : null,
    };
  }

  #requireAgent(agentId: string, routine = false) {
    const agent = this.#options.listAgents().find((candidate) => candidate.id === agentId);
    if (!agent) throw new HttpError(404, "not found");
    if (!agentAutomationAllowed(agent, this.#options.agentDefaults()))
      throw new HttpError(
        403,
        routine ? sourceText("error.agent.automationOff") : sourceText("error.agent.localScriptsOff"),
      );
    return agent;
  }

  async #run(request: IncomingMessage, response: ServerResponse, agentId: string, routineId: string): Promise<void> {
    const value = await readJson(request);
    const payload = value.payload ?? "";
    if (!isString(payload)) return sendError(response, 400, "The payload must be a string.", false);
    const waitId = value.waitId;
    if (waitId !== undefined && (!isString(waitId) || !waitId || waitId.length > INPUT_LIMITS.identifier))
      return sendError(response, 400, "waitId must be a wait ID.", false);
    if (payload.length > INPUT_LIMITS.automationPayload) {
      const error = sourceText("error.agent.automationPayloadTooLong", { limit: INPUT_LIMITS.automationPayload });
      return sendError(response, 413, error, false);
    }
    this.#requireAgent(agentId, true);
    if (!this.#options.listRoutines(agentId).some((routine) => routine.id === routineId)) {
      return sendError(response, 404, sourceText("error.backend.routineGone"), false);
    }
    const now = this.#takeSlot(agentId, true);
    let run: Pick<RoutineRun, "id" | "deliveryId">;
    try {
      run = await runCauseEffect(
        this.#options.runRoutine({ agentId, routineId, payload, ...(waitId === undefined ? {} : { waitId }) }),
      );
    } catch (error) {
      this.#releaseSlot(agentId, now);
      if (error instanceof RoutineInputError) return sendError(response, 409, error.message);
      throw error;
    }
    logger.info(`A local script ran routine ${routineId} of agent ${agentId}.`);
    send(response, 202, { runId: run.id, deliveryId: run.deliveryId });
  }

  #takeSlot(agentId: string, routine = false): number {
    const now = this.#now();
    const recent = (this.#runs.get(agentId) ?? []).filter((time) => now - time < HOUR_MS);
    this.#runs.set(agentId, recent);
    const limit = this.#options.agentDefaults().automationRunsPerHour;
    if (recent.length >= limit) {
      const params = { limit };
      throw new HttpError(
        429,
        routine
          ? sourceText("error.agent.automationRateLimited", params)
          : sourceText("error.agent.localScriptsRateLimited", params),
      );
    }
    recent.push(now);
    return now;
  }

  #listAgents() {
    return this.#options
      .listAgents()
      .filter((agent) => agentAutomationAllowed(agent, this.#options.agentDefaults()))
      .map((agent) => ({
        id: agent.id,
        name: agent.name,
        routines: this.#options
          .listRoutines(agent.id)
          .map((routine) => ({ id: routine.id, name: routine.name, active: routine.active })),
      }));
  }

  #publicAgents() {
    return this.#listAgents().map(({ id, name }) => ({ id, name }));
  }

  #pendingResult(agentId: string) {
    const pending = this.#options.getLocalAttention(agentId);
    return {
      prompts: pending.prompts.map((prompt) => ({
        ...prompt,
        requestId: prompt.requestId,
        requiresOpenBot: prompt.requiresOpenBot,
        requiresEngineUi: prompt.requiresOpenBot,
        questions: prompt.requiresOpenBot
          ? []
          : prompt.questions.map(({ id, header, question, options }) => ({ id, header, question, options })),
      })),
      approvals: pending.approvals.map((approval) => ({
        ...approval,
        requestId: approval.requestId,
        kind: approval.kind,
        command: approval.command,
        workingDirectory: approval.cwd,
        reason: approval.reason,
        grantRoot: approval.grantRoot,
        permissionsJson: approval.permissions === null ? null : JSON.stringify(approval.permissions),
      })),
      browserTakeovers: pending.browserTakeovers,
      handoffs: pending.browserTakeovers.map((request) => ({
        requestId: request.requestId,
        kind: "browser",
      })),
    };
  }

  #status() {
    return {
      protocol: OPENBOT_FORK_BRIDGE_PROTOCOL,
      engineId: "openbot",
      available: true,
      detail: null,
      revision: OPENBOT_FORK_BRIDGE_REVISION,
      capabilities: [
        "messaging",
        "delivery_tracking",
        "prompt_answers",
        "approvals",
        "model_settings",
        "clear_context",
        "prompt_overrides",
        "events",
        "mcp_marketplace",
      ],
    };
  }

  #releaseSlot(agentId: string, time: number): void {
    const runs = this.#runs.get(agentId);
    const index = runs?.indexOf(time) ?? -1;
    if (runs && index >= 0) runs.splice(index, 1);
  }

  #authorized(header: string | undefined): boolean {
    if (!header?.startsWith("Bearer ") || this.#token.length === 0) return false;
    const candidate = Buffer.from(header.slice(7));
    return candidate.length === this.#token.length && timingSafeEqual(candidate, this.#token);
  }

  #upgrade(request: IncomingMessage, socket: Duplex, head: Buffer, webSockets: WebSocketServer): void {
    const path = new URL(request.url ?? "/", "http://127.0.0.1").pathname;
    if (path !== BRIDGE_EVENT_PATH) {
      refuseUpgrade(socket, 404, "Not Found");
      return;
    }
    if (request.headers.host !== `127.0.0.1:${this.#port}` || request.headers.origin !== undefined) {
      refuseUpgrade(socket, 403, "Forbidden");
      return;
    }
    if (!this.#authorized(request.headers.authorization)) {
      refuseUpgrade(socket, 401, "Unauthorized");
      return;
    }
    webSockets.handleUpgrade(request, socket, head, (client) => this.#connectWebSocket(client));
  }

  #connectWebSocket(client: WebSocket): void {
    let receivedSubscribe = false;
    client.on("message", (raw) => {
      if (receivedSubscribe) {
        sendSocket(client, { type: "error", error: { code: "invalid_request", message: "Already subscribed." } });
        client.close(1008, "Already subscribed");
        return;
      }
      const subscribe = parseSubscribe(raw);
      if (!subscribe) {
        sendSocket(client, { type: "error", error: { code: "invalid_request", message: "Invalid subscribe frame." } });
        client.close(1008, "Invalid subscribe frame");
        return;
      }
      receivedSubscribe = true;
      const allowed = new Set(this.#publicAgents().map((agent) => agent.id));
      const requested = subscribe.agentIds.filter((id) => allowed.has(id));
      const agentIds = subscribe.agentIds.length === 0 ? null : new Set(requested);
      this.#subscriptions.set(client, agentIds);
      sendSocket(client, {
        type: "subscribed",
        revision: OPENBOT_FORK_BRIDGE_REVISION,
        lastSequence: this.#bridge.lastSequence(),
      });
      const first = this.#bridge.firstSequence();
      if (first !== null && subscribe.resumeAfter < first - 1) {
        sendSocket(client, { type: "reset", reason: "history-expired" });
        return;
      }
      for (const event of this.#bridge.eventsAfter(subscribe.resumeAfter))
        if (this.#eventAllowed(event, agentIds)) sendSocket(client, event);
    });
    client.on("error", () => client.terminate());
  }

  #broadcast(event: BridgeEvent): void {
    for (const client of this.#webSockets?.clients ?? []) {
      const agentIds = this.#subscriptions.get(client);
      if (agentIds === undefined || !this.#eventAllowed(event, agentIds)) continue;
      sendSocket(client, event);
    }
  }

  #eventAllowed(event: BridgeEvent, agentIds: ReadonlySet<string> | null): boolean {
    if (event.agentId === null) return true;
    if (!this.#publicAgents().some((agent) => agent.id === event.agentId)) return false;
    return agentIds === null || agentIds.has(event.agentId);
  }
}

function writeAutomationFile(path: string, content: string): Effect.Effect<void, AutomationServerFailed> {
  return writeFileAtomically(path, content).pipe(toAutomationServerFailed);
}

function decodePathPart(value: string): string | null {
  try {
    return decodeURIComponent(value);
  } catch {
    return null;
  }
}

async function readBody(request: IncomingMessage): Promise<string | null> {
  const body = await readBodyWithin(request, BODY_LIMIT_BYTES);
  return body === null ? null : body.toString("utf8");
}

const ROUTING_ID_KEYS: ReadonlySet<string> = new Set([
  "id",
  "agentId",
  "recipientAgentId",
  "threadId",
  "turnId",
  "requestId",
  "messageId",
  "deliveryId",
  "runId",
  "providerAccountId",
]);

function send(response: ServerResponse, status: number, body: unknown): void {
  response.writeHead(status, { "content-type": "application/json", "cache-control": "no-store" });
  response.end(JSON.stringify(responseValue(body)));
}

function sendError(response: ServerResponse, status: number, message: string, retryable?: boolean): void {
  const retry = retryable ?? (status === 429 || status === 503);
  send(response, status, {
    error: {
      code: bridgeErrorCode(status),
      message,
      retryable: retry,
      retryAfterSeconds: null,
    },
  });
}

function bridgeErrorCode(
  status: number,
):
  | "invalid_request"
  | "unauthorized"
  | "forbidden"
  | "not_found"
  | "method_not_allowed"
  | "conflict"
  | "payload_too_large"
  | "rate_limited"
  | "unavailable" {
  if (status === 400 || status === 422 || status === 415) return "invalid_request";
  if (status === 401) return "unauthorized";
  if (status === 403) return "forbidden";
  if (status === 404) return "not_found";
  if (status === 405) return "method_not_allowed";
  if (status === 409) return "conflict";
  if (status === 413) return "payload_too_large";
  if (status === 429) return "rate_limited";
  return "unavailable";
}

function responseValue(value: unknown, key?: string): LogValue {
  if (key !== undefined && ROUTING_ID_KEYS.has(key) && isString(value)) return value;
  if (Array.isArray(value)) return value.map((entry) => responseValue(entry));
  if (isDynamicRecord(value))
    return Object.fromEntries(Object.entries(value).map(([name, entry]) => [name, responseValue(entry, name)]));
  return toLogValue(value);
}

async function readJson(request: IncomingMessage): Promise<DynamicRecord> {
  if (request.headers["content-type"]?.split(";", 1)[0]?.trim() !== "application/json") {
    throw new HttpError(415, "Content-Type must be application/json.");
  }
  const body = await readBody(request);
  if (body === null) throw new HttpError(413, "The request body is too large.");
  let value: unknown;
  try {
    value = body.length === 0 ? {} : JSON.parse(body);
  } catch {
    throw new HttpError(400, "The request body is not JSON.");
  }
  if (!isDynamicRecord(value)) throw new HttpError(400, "The request body must be an object.");
  return value;
}

function settingsRequest(value: DynamicRecord): {
  runtime: ModelRequest;
  providerAccountId: UpdateAgentInput["providerAccountId"];
} {
  const { provider, model, reasoningEffort, providerAccountId, ...rest } = value;
  if (Object.keys(rest).length > 0) throw new HttpError(400, `${Object.keys(rest)[0]} cannot be changed here.`);
  if (provider !== undefined && !isAgentProvider(provider)) throw new HttpError(400, "provider is invalid.");
  if (model !== undefined && !isAgentModel(model)) throw new HttpError(400, "model is invalid.");
  if (reasoningEffort !== undefined && !isReasoningEffort(reasoningEffort))
    throw new HttpError(400, "reasoningEffort is invalid.");
  if (providerAccountId !== undefined && providerAccountId !== null && !isProviderAccountId(providerAccountId))
    throw new HttpError(400, "providerAccountId is invalid.");
  if (provider === undefined && model === undefined && reasoningEffort === undefined && providerAccountId === undefined)
    throw new HttpError(400, "Send provider, model, reasoningEffort or providerAccountId.");
  return { runtime: { provider, model, reasoningEffort }, providerAccountId };
}

function requiredString(value: DynamicRecord, key: string, limit: number): string {
  const text = value[key];
  if (!isString(text) || !text.trim() || text.length > limit) throw new HttpError(400, `${key} is invalid.`);
  return text;
}

function parseFraming(value: unknown): AgentFraming {
  if (!isDynamicRecord(value)) throw new HttpError(400, "framing must be an object.");
  const extra = Object.keys(value).filter((key) => !["systemPrompt", "role", "instructions"].includes(key));
  if (extra.length > 0) throw new HttpError(400, `${extra[0]} is not accepted in framing.`);
  if (!isString(value.systemPrompt)) throw new HttpError(400, "systemPrompt is required in framing.");
  const role = optionalFramingString(value.role, "role");
  const instructions = optionalFramingString(value.instructions, "instructions");
  if (value.systemPrompt.length > INPUT_LIMITS.messageText)
    throw new HttpError(400, "systemPrompt is too long in framing.");
  return {
    systemPrompt: value.systemPrompt,
    ...(role ? { role } : {}),
    ...(instructions ? { instructions } : {}),
  };
}

function optionalFramingString(value: unknown, key: string): string | undefined {
  if (value === undefined || value === null) return undefined;
  if (!isString(value) || value.length > INPUT_LIMITS.messageText)
    throw new HttpError(400, `${key} is invalid in framing.`);
  return value;
}

function parseSubscribe(raw: RawData): { resumeAfter: number; agentIds: string[] } | null {
  let value: unknown;
  try {
    value = JSON.parse(raw.toString());
  } catch {
    return null;
  }
  if (!isDynamicRecord(value) || value.type !== "subscribe" || value.protocol !== OPENBOT_FORK_BRIDGE_PROTOCOL)
    return null;
  const resumeAfter = value.resumeAfter ?? 0;
  const agentIds = value.agentIds;
  if (
    !isNumber(resumeAfter) ||
    !Number.isSafeInteger(resumeAfter) ||
    resumeAfter < 0 ||
    !Array.isArray(agentIds) ||
    !agentIds.every((id) => isString(id) && id.length > 0 && id.length <= INPUT_LIMITS.identifier && id === id.trim())
  )
    return null;
  const ids: string[] = [];
  for (const id of agentIds) {
    if (!isString(id)) return null;
    ids.push(id);
  }
  return { resumeAfter, agentIds: ids };
}

function sendSocket(client: WebSocket, value: unknown): void {
  if (client.readyState === WebSocket.OPEN) client.send(JSON.stringify(responseValue(value)));
}

function refuseUpgrade(socket: Duplex, status: number, reason: string): void {
  socket.write(`HTTP/1.1 ${status} ${reason}\r\nConnection: close\r\nContent-Length: 0\r\n\r\n`);
  socket.destroy();
}
